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
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A delivery the client calls back after a recovery, which came from the channel that closed, is dropped by its tag,
 * and one the recovered channel sent is not. The client numbers the deliveries of the recovered channel after the last
 * tag of the closed one.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqDeliveryWorkerTagCutoffTest {

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private final RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("tag-cutoff-worker", "queue", LoggerFactory.getLogger(RabbitMqDeliveryWorkerTagCutoffTest.class));

    private String queue;

    @BeforeEach
    void declareQuorumQueue() throws Exception {
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
        }
    }

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(2));
    }

    @Test
    void a_tag_the_closed_channel_issued_is_dropped_after_a_recovery_and_a_tag_of_the_recovered_channel_runs() throws Exception {
        // Given
        ConnectionFactory recovering = plainConnectionFactory();
        recovering.setAutomaticRecoveryEnabled(true);
        recovering.setTopologyRecoveryEnabled(true);
        recovering.setNetworkRecoveryInterval(500);
        try (Connection connection = recovering.newConnection()) {
            CountDownLatch recovered = new CountDownLatch(1);
            ((AutorecoveringConnection) connection).addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                    recovered.countDown();
                }
            });
            Channel channel = connection.createChannel();
            assertThat(channel).as("the client's own channel").isInstanceOf(AutorecoveringChannel.class);
            worker.discardOnShutdown(channel);
            List<Long> receivedTags = new CopyOnWriteArrayList<>();
            channel.basicConsume(queue, false, (consumerTag, delivery) -> receivedTags.add(delivery.getEnvelope().getDeliveryTag()), consumerTag -> {
            });
            publish("the-message");
            await().atMost(Duration.ofSeconds(15)).until(() -> receivedTags.size() == 1);
            long tagOfTheClosedChannel = receivedTags.get(0);

            // When
            forceCloseAllConnectionsOrFail();
            assertThat(recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
            await().atMost(Duration.ofSeconds(15)).until(() -> receivedTags.size() == 2);
            long tagOfTheRecoveredChannel = receivedTags.get(1);
            AtomicBoolean closedChannelsDeliveryRan = new AtomicBoolean();
            CountDownLatch recoveredChannelsDeliveryRan = new CountDownLatch(1);
            worker.submit(tagOfTheClosedChannel, () -> closedChannelsDeliveryRan.set(true));
            worker.submit(tagOfTheRecoveredChannel, recoveredChannelsDeliveryRan::countDown);

            // Then
            assertThat(tagOfTheRecoveredChannel).as("tag of the recovered channel").isGreaterThan(tagOfTheClosedChannel);
            assertThat(recoveredChannelsDeliveryRan.await(5, TimeUnit.SECONDS)).as("the recovered channel's delivery ran").isTrue();
            assertThat(closedChannelsDeliveryRan).as("the closed channel's delivery ran").isFalse();
        }
    }

    private void publish(String id) throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish("", queue, null, id.getBytes(StandardCharsets.UTF_8));
        }
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-tag-cutoff-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections, stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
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
}
