/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.broker.rabbitmq.blocking;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryDelayHandler;
import com.rabbitmq.client.RecoveryListener;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.Field;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A delivery callback amqp-client runs after the source's channel shut down starts no attempt, and the recovered
 * channel's copy of the same message is handled and acknowledged.
 * <p>
 * The client runs every consumer callback of a connection on the executor given to
 * {@link ConnectionFactory#setSharedExecutor}, as a task that takes the next callbacks of one channel. The test holds
 * that task until the connection's shutdown listeners have run, and with a shutdown timeout of zero the client waits
 * for a held callback of a closed channel instead of discarding it. The recovery waits in the connection's
 * {@link RecoveryDelayHandler}, which the client asks before it tells the recovery listeners a recovery started, until
 * the test has checked that the held callback started no attempt. Only the checks made at shutdown can refuse it then,
 * since the cutoff a recovery start raises is not there yet.
 * <p>
 * Its own container, since {@code rabbitmqctl close_all_connections} closes every connection on the broker. The queue
 * is a quorum queue, the kind production uses.
 */
@Testcontainers
class RabbitMqCloudEventSourceLateCallbackAfterShutdownTest {

    private static final String TYPE = "org.occurrent.test.LateCallback";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private final GatedConsumerExecutor consumerExecutor = new GatedConsumerExecutor();
    private final RecoveryGate recoveryGate = new RecoveryGate();
    private final List<String> attempted = new CopyOnWriteArrayList<>();
    private String exchange;
    private String queue;

    @BeforeEach
    void declareExchangeAndQuorumQueue() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", false, false, null);
            channel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueBind(queue, exchange, TYPE);
        }
    }

    @AfterEach
    void releaseConsumerExecutorAndDeleteQueue() throws Exception {
        recoveryGate.open();
        consumerExecutor.releaseAll();
        consumerExecutor.shutdownNow();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDelete(queue);
            channel.exchangeDelete(exchange);
        }
    }

    /**
     * RabbitMQ put d0 back on the queue when the connection closed, so an acknowledgement from the dead channel can't
     * reach it and the recovered channel delivers d0 again. An attempt before the recovery would apply d0 a second time.
     */
    @Test
    void a_delivery_callback_the_client_runs_after_its_channel_shut_down_starts_no_attempt_and_the_recovered_copy_is_applied_and_acknowledged() throws Exception {
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> attempted.add(cloudEvent.getId()));
        try (Connection connection = recoveringConnectionFactory().newConnection();
             RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection, model, queue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(50))
                     .build()) {
            AtomicInteger recoveryStarts = countRecoveryStarts(connection);
            CountDownLatch shutDown = new CountDownLatch(1);
            connection.addShutdownListener(cause -> shutDown.countDown());
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(attempted).containsExactly("warm-up"));
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);
            // The handler records warm-up before the source acknowledges it, and a close before the acknowledgement
            // reaches the broker would put warm-up back on the queue
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(worker(source).isIdle()).isTrue();
                assertThat(ready()).isZero();
                assertThat(unacknowledged()).isZero();
            });

            Gate lateDelivery = consumerExecutor.holdNext();
            publish("d0");
            try {
                try {
                    assertThat(lateDelivery.awaitEntered()).isTrue();
                    forceCloseAllConnections();
                    // The client runs the shutdown listeners of every channel before the connection's own
                    assertThat(shutDown.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).isTrue();
                } finally {
                    lateDelivery.release();
                }
                assertThat(lateDelivery.awaitRan()).isTrue();
                // Idle once the handed over delivery was dropped or its attempt finished
                await().atMost(TIMEOUT).until(() -> worker(source).isIdle());

                assertThat(recoveryGate.awaitWaiting()).as("the recovery is waiting for the test").isTrue();
                assertThat(recoveryStarts.get()).as("recoveries started while the late callback ran").isZero();
                assertThat(attempted).as("attempts before the recovery").containsExactly("warm-up");
            } finally {
                recoveryGate.open();
            }

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(attempted).containsExactly("warm-up", "d0"));
            publish("d1");
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(attempted).containsExactly("warm-up", "d0", "d1");
                assertThat(ready()).isZero();
                assertThat(unacknowledged()).isZero();
            });
        }
    }

    private ConnectionFactory recoveringConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(true);
        connectionFactory.setRecoveryDelayHandler(recoveryGate);
        connectionFactory.setSharedExecutor(consumerExecutor);
        connectionFactory.setShutdownTimeout(0);
        return connectionFactory;
    }

    private static AtomicInteger countRecoveryStarts(Connection connection) {
        AtomicInteger started = new AtomicInteger();
        ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
                started.incrementAndGet();
            }
        });
        return started;
    }

    private static RabbitMqDeliveryWorker worker(RabbitMqCloudEventSource source) throws ReflectiveOperationException {
        Field worker = RabbitMqCloudEventSource.class.getDeclaredField("worker");
        worker.setAccessible(true);
        return (RabbitMqDeliveryWorker) worker.get(source);
    }

    private void publish(String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(TYPE)
                .withDataContentType("text/plain")
                .withData(id.getBytes(StandardCharsets.UTF_8))
                .build();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TYPE, RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()),
                    RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private long ready() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getMessageCount();
        }
    }

    private int unacknowledged() throws Exception {
        ExecResult result = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "list_queues", "--quiet", "--no-table-headers", "name", "messages_unacknowledged");
        if (result.getExitCode() != 0) {
            throw new AssertionError("rabbitmqctl list_queues exited with " + result.getExitCode() + ", stderr: " + result.getStderr());
        }
        return result.getStdout().lines()
                .map(line -> line.trim().split("\\s+"))
                .filter(columns -> columns.length == 2 && columns[0].equals(queue))
                .mapToInt(columns -> Integer.parseInt(columns[1]))
                .findFirst()
                .orElseThrow(() -> new AssertionError("queue " + queue + " missing from " + result.getStdout()));
    }

    private static void forceCloseAllConnections() throws Exception {
        ExecResult result = rabbitMQContainer.execInContainer("rabbitmqctl", "close_all_connections", "forced-by-late-callback-test");
        if (result.getExitCode() != 0) {
            throw new AssertionError("rabbitmqctl close_all_connections exited with " + result.getExitCode()
                    + ", stdout: " + result.getStdout() + ", stderr: " + result.getStderr());
        }
    }

    private static ConnectionFactory plainConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(false);
        return connectionFactory;
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }

    /**
     * The client's consumer executor, which can hold the next task the client hands it.
     */
    private static final class GatedConsumerExecutor extends ThreadPoolExecutor {

        private final AtomicReference<Gate> next = new AtomicReference<>();
        private final List<Gate> gates = new CopyOnWriteArrayList<>();
        private final AtomicInteger unfinished = new AtomicInteger();

        private GatedConsumerExecutor() {
            super(4, 4, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        }

        // The client hands this executor a task when a channel with no callbacks waiting gets one, and every later
        // callback of that channel waits behind it
        private Gate holdNext() {
            Gate gate = new Gate();
            gates.add(gate);
            next.set(gate);
            return gate;
        }

        private int unfinished() {
            return unfinished.get();
        }

        private void releaseAll() {
            gates.forEach(Gate::release);
        }

        @Override
        public void execute(Runnable command) {
            Gate gate = next.getAndSet(null);
            unfinished.incrementAndGet();
            try {
                super.execute(() -> {
                    try {
                        if (gate == null) {
                            command.run();
                        } else {
                            gate.run(command);
                        }
                    } finally {
                        unfinished.decrementAndGet();
                    }
                });
            } catch (RuntimeException e) {
                unfinished.decrementAndGet();
                throw e;
            }
        }
    }

    /**
     * Holds a recovery until the test opens it. The client asks for the delay before it tells the recovery listeners a
     * recovery started.
     */
    private static final class RecoveryGate implements RecoveryDelayHandler {
        private static final long DELAY_BETWEEN_FAILED_ATTEMPTS_MILLIS = 100;

        private final CountDownLatch waiting = new CountDownLatch(1);
        private final CountDownLatch open = new CountDownLatch(1);

        @Override
        public long getDelay(int recoveryAttempts) {
            waiting.countDown();
            try {
                // Stops waiting after the timeout even if the test never opens it, so no client thread stays blocked
                open.await(2, TimeUnit.MINUTES);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return recoveryAttempts == 0 ? 0 : DELAY_BETWEEN_FAILED_ATTEMPTS_MILLIS;
        }

        private boolean awaitWaiting() throws InterruptedException {
            return waiting.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }

        private void open() {
            open.countDown();
        }
    }

    private static final class Gate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch ran = new CountDownLatch(1);

        private void run(Runnable command) {
            entered.countDown();
            try {
                // Stops waiting after the timeout even if the test never releases it
                release.await(2, TimeUnit.MINUTES);
                command.run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                ran.countDown();
            }
        }

        private boolean awaitEntered() throws InterruptedException {
            return entered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }

        private void release() {
            release.countDown();
        }

        private boolean awaitRan() throws InterruptedException {
            return ran.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }
    }
}
