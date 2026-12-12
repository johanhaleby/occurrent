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
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.TopologyRecoveryException;
import com.rabbitmq.client.impl.DefaultExceptionHandler;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A delivery on the recovered channel to the consumer topology recovery registered again, whose
 * {@code basic.consume-ok} came after the channel's RPC timeout with a message already on the queue, leaves the
 * connection up for a sibling source on it. The source closes the recovered channel, which puts the message back, and
 * registers its consumer on a new channel, which gets the message.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqCloudEventSourceUnconfirmedReplayDeliveryTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final Duration POLL_INTERVAL = Duration.ofMillis(50);
    private static final int NETWORK_RECOVERY_INTERVAL_MILLIS = 1000;
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private String exchange;
    private String siblingQueue;
    private String targetQueue;
    private RabbitMqTargetQueueTraffic traffic;

    @BeforeEach
    void declareExchangeAndQuorumQueues() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        siblingQueue = "test-queue-sibling-" + UUID.randomUUID();
        targetQueue = "test-queue-target-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", true, false, null);
            channel.queueDeclare(siblingQueue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueDeclare(targetQueue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueBind(siblingQueue, exchange, TYPE);
        }
        traffic = new RabbitMqTargetQueueTraffic(targetQueue);
    }

    @AfterEach
    void releaseReader() {
        traffic.release();
    }

    @Test
    void a_delivery_to_a_replayed_consumer_whose_consume_ok_came_late_leaves_the_connection_up_for_a_sibling_and_reaches_the_source_on_a_new_channel() throws Exception {
        // Given
        AtomicReference<Channel> probe = new AtomicReference<>();
        AtomicReference<Throwable> publishFailure = new AtomicReference<>();
        AtomicBoolean firstTopologyRecovery = new AtomicBoolean(true);
        BlockingQueue<String> siblingReceived = new LinkedBlockingQueue<>();
        BlockingQueue<String> targetReceived = new LinkedBlockingQueue<>();
        List<ShutdownSignalException> connectionShutdowns = new CopyOnWriteArrayList<>();
        ConnectionFactory connectionFactory = traffic.connectionFactory(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(true);
        connectionFactory.setNetworkRecoveryInterval(NETWORK_RECOVERY_INTERVAL_MILLIS);
        connectionFactory.setExceptionHandler(new DefaultExceptionHandler() {
            @Override
            public void handleTopologyRecoveryException(Connection conn, Channel ch, TopologyRecoveryException exception) {
                if (traffic.heldConsumeOk()) {
                    traffic.releaseHeldConsumeOk(probe.get(), siblingQueue);
                }
                super.handleTopologyRecoveryException(conn, ch, exception);
            }
        });

        try (Connection connection = connectionFactory.newConnection()) {
            probe.set(connection.createChannel());
            // Added before either source's listener, so the message is on the queue and the hold armed before any replay
            ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                }

                @Override
                public void handleTopologyRecoveryStarted(Recoverable recoverable) {
                    if (!firstTopologyRecovery.compareAndSet(true, false)) {
                        return;
                    }
                    try {
                        publishToTarget("queued");
                    } catch (Throwable e) {
                        publishFailure.set(e);
                    }
                    traffic.holdNextConsumeOk();
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                }
            });

            try (RabbitMqCloudEventSource ignoredSibling = RabbitMqCloudEventSource.builder(connection, recordingModel(siblingReceived), siblingQueue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                await().atMost(TIMEOUT).until(() -> consumers(siblingQueue) == 1);
                try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection, recordingModel(targetReceived), targetQueue)
                        .declareTopology(false)
                        .pollInterval(POLL_INTERVAL)
                        .build()) {
                    await().atMost(TIMEOUT).until(() -> consumers(targetQueue) == 1);
                    connection.addShutdownListener(connectionShutdowns::add);

                    // When
                    forceCloseAllConnectionsOrFail();

                    // Then
                    String receivedBySource = targetReceived.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    publish("after");
                    String receivedBySibling = siblingReceived.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                    awaitQuietly(() -> ready(targetQueue) == 0 && consumers(targetQueue) == 1);
                    assertAll(
                            () -> assertThat(publishFailure.get()).as("publish to the source's queue before the replay").isNull(),
                            () -> assertThat(traffic.heldConsumeOk()).as("replayed consume-ok held past the RPC timeout").isTrue(),
                            () -> assertThat(connectionShutdowns).as("connection shutdowns, the forced one only").hasSize(1),
                            () -> assertThat(receivedBySibling).as("received by the sibling").isEqualTo("after"),
                            () -> assertThat(receivedBySource).as("received by the source").isEqualTo("queued"),
                            () -> assertThat(targetReceived).as("received by the source after the queued message").isEmpty(),
                            () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN),
                            () -> assertThat(ready(targetQueue)).as("messages ready on the source's queue").isZero(),
                            () -> assertThat(consumers(targetQueue)).as("consumers on the source's queue").isOne()
                    );
                }
            }
        }
    }

    private void publishToTarget(String id) throws Exception {
        CloudEvent cloudEvent = cloudEvent(id);
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish("", targetQueue, RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private void publish(String id) throws Exception {
        CloudEvent cloudEvent = cloudEvent(id);
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TYPE, RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private long ready(String queue) throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getMessageCount();
        }
    }

    private long consumers(String queue) throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getConsumerCount();
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(TYPE)
                .withExtension("streamid", "stream-1")
                .build();
    }

    private static PushSubscriptionModel recordingModel(BlockingQueue<String> received) {
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> received.add(cloudEvent.getId()));
        return model;
    }

    // Returns at the timeout too, so the assertions after it report what went wrong
    private static void awaitQuietly(Callable<Boolean> condition) {
        try {
            await().atMost(TIMEOUT).until(condition);
        } catch (ConditionTimeoutException ignored) {
            // See above
        }
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-unconfirmed-replay-delivery-test");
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
