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
import com.rabbitmq.client.RecoveryListener;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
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

/**
 * Drives the order in which amqp-client calls a consumer back, with RabbitMQ and the client's own
 * {@code AutorecoveringConnection} and {@code AutorecoveringChannel}.
 * <p>
 * The client runs every consumer callback of a connection on the executor given to
 * {@link ConnectionFactory#setSharedExecutor}, as a task that takes the next callbacks of one channel. A recovered
 * connection gets the same executor. {@link GatedConsumerExecutor#holdNext()} holds the next such task until the test
 * releases it, so the callbacks of one channel generation wait while the other generation goes on. With a shutdown
 * timeout of zero the client waits for the held callbacks of a closed channel instead of discarding them, and with a
 * short one it discards them.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker. The test
 * publishes and inspects the queue on short-lived connections of its own.
 */
@Testcontainers
public abstract class RabbitMqClientCallbackOrderTestSupport {

    protected static final String TYPE = "org.occurrent.test.CallbackOrder";
    protected static final Duration POLL_INTERVAL = Duration.ofMillis(50);
    protected static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    protected final GatedConsumerExecutor consumerExecutor = new GatedConsumerExecutor();
    protected String exchange;
    protected String queue;

    @BeforeEach
    protected void declareExchangeAndQuorumQueue() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            // Not auto delete, so deleting the queue keeps the exchange to bind the declared queue to again
            channel.exchangeDeclare(exchange, "topic", false, false, null);
        }
        declareQueue();
    }

    @AfterEach
    protected void releaseConsumerExecutor() throws Exception {
        consumerExecutor.releaseAll();
        consumerExecutor.shutdownNow();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDelete(queue);
            channel.exchangeDelete(exchange);
        }
    }

    /**
     * Declares {@link #queue} as a quorum queue bound to {@link #exchange}, also after a test deleted it.
     */
    protected void declareQueue() throws Exception {
        declareQueue(Map.of());
    }

    /**
     * Like {@link #declareQueue()}, with {@code arguments} added to the quorum queue's, such as
     * {@code x-delivery-limit}. Delete the queue first if the test already declared it.
     */
    protected void declareQueue(Map<String, Object> arguments) throws Exception {
        Map<String, Object> queueArguments = new HashMap<>(arguments);
        queueArguments.put("x-queue-type", "quorum");
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDeclare(queue, true, false, false, queueArguments);
            channel.queueBind(queue, exchange, TYPE);
        }
    }

    /**
     * Deleting the queue makes the broker send {@code basic.cancel} to its consumer and keeps the channel open, the
     * same callback RabbitMQ 4.3 sends when a quorum queue consumer outlives {@code consumer_timeout}.
     */
    protected void deleteQueue() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDelete(queue);
        }
    }

    /**
     * A factory for the source's connection, with automatic recovery and the gated consumer executor.
     *
     * @param shutdownTimeoutMillis How long the client waits for the callbacks of a closed channel before it discards
     *                              the ones not yet run, 0 to wait for them.
     */
    protected ConnectionFactory recoveringConnectionFactory(boolean topologyRecovery, int shutdownTimeoutMillis) throws Exception {
        return recoveringConnectionFactory(topologyRecovery, shutdownTimeoutMillis, Duration.ofMillis(500));
    }

    /**
     * Like {@link #recoveringConnectionFactory(boolean, int)}, with the client waiting {@code recoveryDelay} after a
     * connection drop, once every shutdown listener has run, before it starts the recovery.
     */
    protected ConnectionFactory recoveringConnectionFactory(boolean topologyRecovery, int shutdownTimeoutMillis, Duration recoveryDelay) throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(topologyRecovery);
        connectionFactory.setNetworkRecoveryInterval(recoveryDelay.toMillis());
        connectionFactory.setSharedExecutor(consumerExecutor);
        connectionFactory.setShutdownTimeout(shutdownTimeoutMillis);
        return connectionFactory;
    }

    /**
     * Counts the recoveries of {@code connection} the client reports as finished. Register it after building the source,
     * so it runs after the source's own listener.
     */
    protected static AtomicInteger countRecoveries(Connection connection) {
        AtomicInteger recovered = new AtomicInteger();
        ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
                recovered.incrementAndGet();
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }
        });
        return recovered;
    }

    /**
     * Counts the recoveries of {@code connection} the client has started.
     */
    protected static AtomicInteger countRecoveryStarts(Connection connection) {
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

    /**
     * Counts down once {@code connection} has shut down. The client runs the shutdown listeners of every channel on a
     * connection before the connection's own, so by then the source's channel listener has run too.
     */
    protected static CountDownLatch awaitableShutdown(Connection connection) {
        CountDownLatch shutDown = new CountDownLatch(1);
        connection.addShutdownListener(cause -> shutDown.countDown());
        return shutDown;
    }

    protected void publish(String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(TYPE)
                .withDataContentType("text/plain")
                .withData(id.getBytes(StandardCharsets.UTF_8))
                .withExtension("streamid", "stream-1")
                .build();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TYPE, RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()),
                    RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    protected int consumerCount() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getConsumerCount();
        }
    }

    protected long ready() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getMessageCount();
        }
    }

    protected int unacknowledged() throws Exception {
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

    protected void forceCloseAllConnections() throws Exception {
        ExecResult result = rabbitMQContainer.execInContainer("rabbitmqctl", "close_all_connections", "forced-by-callback-order-test");
        if (result.getExitCode() != 0) {
            throw new AssertionError("rabbitmqctl close_all_connections exited with " + result.getExitCode()
                    + ", stdout: " + result.getStdout() + ", stderr: " + result.getStderr());
        }
    }

    protected static ConnectionFactory plainConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(false);
        return connectionFactory;
    }

    protected static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }

    /**
     * The client's consumer executor, which can hold the next task the client hands it.
     */
    public static final class GatedConsumerExecutor extends ThreadPoolExecutor {

        private final AtomicReference<Gate> next = new AtomicReference<>();
        private final List<Gate> gates = new CopyOnWriteArrayList<>();
        private final AtomicInteger unfinished = new AtomicInteger();

        GatedConsumerExecutor() {
            super(4, 4, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        }

        /**
         * Holds the next task the client hands this executor until {@link Gate#release()}. The client hands it a task
         * when a channel with no callbacks waiting gets one, and every later callback of that channel waits behind it.
         */
        public Gate holdNext() {
            Gate gate = new Gate();
            gates.add(gate);
            next.set(gate);
            return gate;
        }

        /**
         * How many tasks the client handed this executor that have not finished, held ones included.
         */
        public int unfinished() {
            return unfinished.get();
        }

        void releaseAll() {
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

    public static final class Gate {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch ran = new CountDownLatch(1);

        private void run(Runnable command) {
            entered.countDown();
            try {
                // The executor stops waiting after the timeout even if the test never releases it
                release.await(2, TimeUnit.MINUTES);
                command.run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                ran.countDown();
            }
        }

        /**
         * Whether the client handed the executor the task this gate holds.
         */
        public boolean awaitEntered() throws InterruptedException {
            return entered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }

        public void release() {
            release.countDown();
        }

        /**
         * Whether the callbacks the held task took have run.
         */
        public boolean awaitRan() throws InterruptedException {
            return ran.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }
    }
}
