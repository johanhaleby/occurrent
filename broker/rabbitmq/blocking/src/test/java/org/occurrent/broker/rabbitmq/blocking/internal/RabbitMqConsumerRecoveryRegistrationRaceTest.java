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

package org.occurrent.broker.rabbitmq.blocking.internal;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.TopologyRecoveryException;
import com.rabbitmq.client.impl.DefaultExceptionHandler;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import com.rabbitmq.client.impl.recovery.TopologyRecoveryFilter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.awaitility.Awaitility.await;

/**
 * Exercises connection recovery during registration on a quorum queue with topology recovery enabled.
 */
@Testcontainers
class RabbitMqConsumerRecoveryRegistrationRaceTest {

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private static final int ATTEMPT_TO_REUSE_CONSUMER_TAG = 530;

    private final AtomicInteger recoveriesStarted = new AtomicInteger();
    private final AtomicInteger recoveriesFinished = new AtomicInteger();
    private final List<TopologyRecoveryException> topologyRecoveryFailures = new CopyOnWriteArrayList<>();
    private final List<Integer> connectionCloseCodes = new CopyOnWriteArrayList<>();
    private final AtomicReference<String> consumerTag = new AtomicReference<>();
    private AutorecoveringConnection connection;
    private Channel sourceChannel;
    private Channel publishChannel;
    private String queue;
    private RabbitMqConsumerRecovery recovery;
    private final AtomicInteger consumersSeenByReplay = new AtomicInteger();

    @BeforeEach
    void connectAndDeclareQuorumQueue() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryFilter(new TopologyRecoveryFilter() {
            @Override
            public boolean filterConsumer(RecordedConsumer consumer) {
                if (consumer.getQueue().equals(queue)) {
                    consumersSeenByReplay.incrementAndGet();
                }
                return true;
            }
        });
        connectionFactory.setNetworkRecoveryInterval(500);
        connectionFactory.setExceptionHandler(new DefaultExceptionHandler() {
            @Override
            public void handleTopologyRecoveryException(com.rabbitmq.client.Connection conn, Channel ch, TopologyRecoveryException exception) {
                topologyRecoveryFailures.add(exception);
            }
        });
        connection = (AutorecoveringConnection) connectionFactory.newConnection();
        connection.addShutdownListener(cause -> {
            if (cause.getReason() instanceof AMQP.Connection.Close close) {
                connectionCloseCodes.add(close.getReplyCode());
            }
        });
        queue = "test-queue-" + UUID.randomUUID();
        publishChannel = connection.createChannel();
        publishChannel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
        sourceChannel = connection.createChannel();
        recovery = new RabbitMqConsumerRecovery(consumerTag, queue, LoggerFactory.getLogger(RabbitMqConsumerRecoveryRegistrationRaceTest.class));
        recovery.attachTo(connection, sourceChannel);
        connection.addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
                recoveriesStarted.incrementAndGet();
            }

            @Override
            public void handleRecovery(Recoverable recoverable) {
                recoveriesFinished.incrementAndGet();
            }
        });
    }

    @AfterEach
    void closeConnection() throws Exception {
        recovery.detach();
        recovery.forgetConsumer(sourceChannel);
        connection.close();
    }

    @Test
    void a_registration_a_connection_drop_starts_a_recovery_under_fails_at_once_and_the_recovery_runs_once_without_waiting_for_it_or_registering_a_tag_twice() throws Exception {
        Throwable registrationFailure = catchRegistrationFailureWhileConnectionDrops();

        awaitRecoveryFinished();
        // The registration made after the recovery started either failed on the dead channel, or succeeded on the
        // recovered one and was retired. This is the poll cancelling what is retired before it registers again.
        await().atMost(Duration.ofSeconds(15)).until(() -> recovery.cancelRetired(sourceChannel));
        List<String> received = new CopyOnWriteArrayList<>();
        recovery.consume(() -> recovery.register(sourceChannel, collecting(received)));
        publishChannel.basicPublish("", queue, com.rabbitmq.client.MessageProperties.PERSISTENT_BASIC, "hello".getBytes(StandardCharsets.UTF_8));
        await().atMost(Duration.ofSeconds(15)).until(() -> !received.isEmpty());
        await().atMost(Duration.ofSeconds(15)).until(() -> publishChannel.consumerCount(queue) == 1);

        assertAll(
                () -> assertThat(registrationFailure).satisfiesAnyOf(
                        failure -> assertThat(failure).isNull(),
                        failure -> assertThat(failure).isInstanceOfAny(com.rabbitmq.client.ShutdownSignalException.class, IOException.class)),
                () -> assertThat(recoveriesStarted).hasValue(1),
                () -> assertThat(recoveriesFinished).hasValue(1),
                () -> assertThat(topologyRecoveryFailures).isEmpty(),
                () -> assertThat(connectionCloseCodes).doesNotContain(ATTEMPT_TO_REUSE_CONSUMER_TAG),
                () -> assertThat(consumerTag.get()).isNotNull(),
                () -> assertThat(received).containsExactly("hello"));
    }

    @Test
    void a_registration_that_lands_on_the_recovered_channel_while_topology_recovery_is_paused_is_not_registered_again_by_it() throws Exception {
        CountDownLatch registrationAtItsLastStep = new CountDownLatch(1);
        CountDownLatch registrationMayProceed = new CountDownLatch(1);
        CountDownLatch topologyRecoveryPaused = new CountDownLatch(1);
        CountDownLatch topologyRecoveryMayProceed = new CountDownLatch(1);
        List<String> received = new CopyOnWriteArrayList<>();
        AtomicReference<String> registeredTag = new AtomicReference<>();
        Channel delegateBeforeRecovery = ((AutorecoveringChannel) sourceChannel).getDelegate();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> registration = executor.submit(() -> {
                recovery.consume(() -> {
                    registrationAtItsLastStep.countDown();
                    awaitOrFail(registrationMayProceed, "the test to let the registration proceed");
                    String tag = recovery.register(sourceChannel, collecting(received));
                    registeredTag.set(tag);
                    return tag;
                });
                return null;
            });
            awaitOrFail(registrationAtItsLastStep, "the registration to reach its last step");
            // Added after the source's own listener, so the source's handleRecoveryStarted has returned when this pauses
            connection.addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                }

                @Override
                public void handleTopologyRecoveryStarted(Recoverable recoverable) {
                    topologyRecoveryPaused.countDown();
                    awaitOrFail(topologyRecoveryMayProceed, "the test to let topology recovery proceed");
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                }
            });
            forceCloseAllConnectionsOrFail();
            awaitOrFail(topologyRecoveryPaused, "topology recovery to start");
            Channel delegateWhilePaused = ((AutorecoveringChannel) sourceChannel).getDelegate();
            assertThat(delegateWhilePaused)
                    .as("the client has swapped in the recovered channel before topology recovery starts")
                    .isNotSameAs(delegateBeforeRecovery);
            assertThat(delegateWhilePaused.isOpen()).as("the recovered channel is open").isTrue();
            assertThat(brokerConsumerCount()).as("consumers before the registration").isZero();

            registrationMayProceed.countDown();
            registration.get(30, TimeUnit.SECONDS);
            assertThat(connection.getRecordedConsumers()).containsKey(registeredTag.get());
            assertThat(brokerConsumerCount()).as("consumers once the registration reached the replacement channel").isOne();
            topologyRecoveryMayProceed.countDown();
            await().atMost(Duration.ofSeconds(30)).until(() -> recoveriesFinished.get() > 0);

            assertAll(
                    () -> assertThat(topologyRecoveryFailures).as("topology recovery failures").isEmpty(),
                    () -> assertThat(connectionCloseCodes).as("connection close codes").doesNotContain(ATTEMPT_TO_REUSE_CONSUMER_TAG),
                    () -> assertThat(connection.isOpen()).as("the recovered connection is still open").isTrue(),
                    () -> assertThat(brokerConsumerCount()).as("consumers after topology recovery").isOne(),
                    () -> assertThat(recoveriesStarted).as("recoveries started").hasValue(1),
                    () -> assertThat(((AutorecoveringChannel) sourceChannel).getDelegate()).isSameAs(delegateWhilePaused),
                    () -> assertThat(registeredTag.get()).as("the tag the registration returned").isNotNull(),
                    () -> assertThat(consumerTag.get()).as("the source tag after overlapping recovery").isNull(),
                    () -> assertThat(consumersSeenByReplay).as("consumer records visited by topology replay").hasValue(1));

            assertThat(recovery.cancelRetired(sourceChannel)).isTrue();
            assertThat(connection.getRecordedConsumers()).doesNotContainKey(registeredTag.get());
            assertThat(brokerConsumerCount()).as("consumers once the poll cancels the retired tag").isZero();
            recovery.consume(() -> recovery.register(sourceChannel, collecting(received)));
            publishChannel.basicPublish("", queue, com.rabbitmq.client.MessageProperties.PERSISTENT_BASIC, "hello".getBytes(StandardCharsets.UTF_8));
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).containsExactly("hello"));
            assertThat(brokerConsumerCount()).as("consumers after the poll registers again").isOne();
        } finally {
            registrationMayProceed.countDown();
            topologyRecoveryMayProceed.countDown();
            executor.shutdownNow();
        }
    }

    private int brokerConsumerCount() throws Exception {
        ConnectionFactory observerFactory = new ConnectionFactory();
        observerFactory.setUri(rabbitMQContainer.getAmqpUrl());
        try (com.rabbitmq.client.Connection observer = observerFactory.newConnection(); Channel observerChannel = observer.createChannel()) {
            return observerChannel.queueDeclarePassive(queue).getConsumerCount();
        }
    }

    private static void awaitOrFail(CountDownLatch latch, String waitingFor) {
        try {
            assertThat(latch.await(30, TimeUnit.SECONDS)).as("waited 30 seconds for %s", waitingFor).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private Throwable catchRegistrationFailureWhileConnectionDrops() {
        AtomicBoolean recoveryStartedDuringRegistration = new AtomicBoolean();
        Throwable failure = catchThrowable(() -> recovery.consume(() -> {
            forceCloseAllConnectionsOrFail();
            // The test's own listener comes after the source's in the client's list, so it is called only once the
            // source's handleRecoveryStarted has returned
            await().atMost(Duration.ofSeconds(30)).until(() -> recoveriesStarted.get() > 0);
            recoveryStartedDuringRegistration.set(true);
            return recovery.register(sourceChannel, collecting(new CopyOnWriteArrayList<>()));
        }));
        assertThat(recoveryStartedDuringRegistration)
                .as("the recovery starts, and the source's handleRecoveryStarted returns, while the registration is in flight")
                .isTrue();
        return failure;
    }

    private void awaitRecoveryFinished() {
        await().atMost(Duration.ofSeconds(30)).until(() -> recoveriesFinished.get() > 0 && connection.isOpen());
    }

    private Consumer collecting(List<String> received) {
        return new DefaultConsumer(sourceChannel) {
            @Override
            public void handleDelivery(String tag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                received.add(new String(body, StandardCharsets.UTF_8));
                getChannel().basicAck(envelope.getDeliveryTag(), false);
            }
        };
    }

    private static void forceCloseAllConnectionsOrFail() throws IOException {
        Container.ExecResult closeResult;
        try {
            closeResult = rabbitMQContainer.execInContainer(
                    "rabbitmqctl", "close_all_connections", "forced-by-registration-race-test");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections must succeed for this test to force the recovery it exists "
                        + "to exercise; stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }
}
