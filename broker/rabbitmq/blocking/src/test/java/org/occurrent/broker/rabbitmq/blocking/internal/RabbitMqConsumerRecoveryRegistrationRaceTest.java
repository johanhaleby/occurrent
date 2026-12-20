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
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.awaitility.Awaitility.await;

/**
 * A recovery that starts while the source registers its consumer waits for the registration, against RabbitMQ in
 * Testcontainers with a quorum queue and topology recovery on. The connection is forced down from inside the registration, and the
 * client's recovery thread then blocks in {@code handleRecoveryStarted} on the lock the registration holds. The
 * {@code basicConsume} the registration makes next runs on a channel the client has already shut down, so it fails at
 * once instead of hanging. The recovery then runs once, and registers nothing a second time, which the broker would
 * answer with a 530 close of the connection. The next registration is made on the recovered channel and receives a
 * message.
 * <p>
 * Fails outright, rather than skipping quietly, when {@code close_all_connections} reports a non-zero exit code.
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

    @BeforeEach
    void connectAndDeclareQuorumQueue() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(true);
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
        queue = "test-queue-" + UUID.randomUUID();
        publishChannel = connection.createChannel();
        publishChannel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
        sourceChannel = connection.createChannel();
        recovery = new RabbitMqConsumerRecovery(consumerTag, queue, LoggerFactory.getLogger(RabbitMqConsumerRecoveryRegistrationRaceTest.class));
        recovery.attachTo(connection, sourceChannel);
    }

    @AfterEach
    void closeConnection() throws Exception {
        recovery.detach();
        connection.close();
    }

    @Test
    void a_registration_a_connection_drop_starts_a_recovery_under_fails_at_once_and_the_recovery_runs_once_without_registering_a_tag_twice() throws Exception {
        Throwable registrationFailure = catchRegistrationFailureWhileConnectionDrops();

        awaitRecoveryFinished();
        List<String> received = new CopyOnWriteArrayList<>();
        recovery.consume(() -> sourceChannel.basicConsume(queue, false, collecting(received)));
        publishChannel.basicPublish("", queue, com.rabbitmq.client.MessageProperties.PERSISTENT_BASIC, "hello".getBytes(StandardCharsets.UTF_8));
        await().atMost(Duration.ofSeconds(15)).until(() -> !received.isEmpty());

        assertAll(
                () -> assertThat(registrationFailure).isInstanceOfAny(com.rabbitmq.client.ShutdownSignalException.class, IOException.class),
                () -> assertThat(recoveriesStarted).hasValue(1),
                () -> assertThat(recoveriesFinished).hasValue(1),
                () -> assertThat(topologyRecoveryFailures).isEmpty(),
                () -> assertThat(connectionCloseCodes).doesNotContain(ATTEMPT_TO_REUSE_CONSUMER_TAG),
                () -> assertThat(consumerTag.get()).isNotNull(),
                () -> assertThat(received).containsExactly("hello"));
    }

    private Throwable catchRegistrationFailureWhileConnectionDrops() {
        AtomicBoolean recoveryWaitedForRegistration = new AtomicBoolean();
        Throwable failure = catchThrowable(() -> recovery.consume(() -> {
            forceCloseAllConnectionsOrFail();
            // A recovery that did not wait has already started by the time this ends, so it is not left to time out
            await().atMost(Duration.ofSeconds(30)).until(() -> recoveryThreadBlockedOnTheLock() || recoveriesStarted.get() > 0);
            recoveryWaitedForRegistration.set(recoveryThreadBlockedOnTheLock());
            return sourceChannel.basicConsume(queue, false, collecting(new CopyOnWriteArrayList<>()));
        }));
        assertThat(recoveryWaitedForRegistration)
                .as("the recovery thread waits in handleRecoveryStarted for the registration in flight")
                .isTrue();
        return failure;
    }

    private void awaitRecoveryFinished() {
        await().atMost(Duration.ofSeconds(30)).until(() -> recoveriesFinished.get() > 0 && connection.isOpen());
    }

    private static boolean recoveryThreadBlockedOnTheLock() {
        return Thread.getAllStackTraces().entrySet().stream()
                .filter(entry -> entry.getKey().getState() == Thread.State.BLOCKED)
                .anyMatch(entry -> java.util.Arrays.stream(entry.getValue())
                        .anyMatch(frame -> frame.getClassName().startsWith(RabbitMqConsumerRecovery.class.getName() + "$Registration")
                                && frame.getMethodName().equals("handleRecoveryStarted")));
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
