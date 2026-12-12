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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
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
 * A connection recovery of the client's own {@code AutorecoveringConnection} while the source holds its head, on a
 * quorum queue, with topology recovery on and off. Once the connection has recovered the source handles every message
 * in the order it was published, the held one again, and nothing stays unacknowledged or ready.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqCloudEventSourceRecoveryWhileHeadIsHeldTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final List<String> BEFORE_THE_RECOVERY = List.of("m0", "m1", "m2");
    private static final String AFTER_THE_RECOVERY = "m3";
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    // Long enough that the handler returns, and the source acknowledges, while the connection is still down
    private static final int NETWORK_RECOVERY_INTERVAL_MILLIS = 3000;

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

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

    @ParameterizedTest(name = "topology recovery {0}")
    @ValueSource(booleans = {true, false})
    void a_recovery_while_the_head_is_held_after_its_acknowledgement_failed_handles_every_message_in_order(boolean topologyRecovery) throws Exception {
        // Given
        List<String> handled = new CopyOnWriteArrayList<>();
        AtomicBoolean firstAttemptOfTheHead = new AtomicBoolean(true);
        AtomicBoolean handlerReturnedWhileTheConnectionWasDown = new AtomicBoolean();
        CountDownLatch headHandledOnce = new CountDownLatch(1);
        CountDownLatch recovered = new CountDownLatch(1);

        try (Connection connection = recoveringConnectionFactory(topologyRecovery).newConnection()) {
            ((AutorecoveringConnection) connection).addRecoveryListener(recoveryEnd(recovered));
            PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
            model.subscribe("proj", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
                if (cloudEvent.getId().equals("m0") && firstAttemptOfTheHead.compareAndSet(true, false)) {
                    // The connection drops while the handler runs, so the acknowledgement after it fails
                    forceCloseAllConnectionsOrFail();
                    await().atMost(Duration.ofSeconds(15)).until(() -> !connection.isOpen());
                    handlerReturnedWhileTheConnectionWasDown.set(recovered.getCount() == 1);
                    handled.add(cloudEvent.getId());
                    headHandledOnce.countDown();
                    return;
                }
                handled.add(cloudEvent.getId());
            });

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection, model, queue)
                    .declareTopology(false)
                    .prefetchCount(10)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                for (String id : BEFORE_THE_RECOVERY) {
                    publish(id);
                }

                // When
                assertThat(headHandledOnce.await(30, TimeUnit.SECONDS)).as("the head was handled once").isTrue();
                assertThat(recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                publish(AFTER_THE_RECOVERY);

                // Then
                assertThat(handlerReturnedWhileTheConnectionWasDown).as("the handler returned before the recovery ended").isTrue();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                        assertThat(handled).as("messages handled").containsExactly("m0", "m0", "m1", "m2", "m3"));
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    assertThat(handled).as("messages handled").hasSize(5);
                    assertThat(queueCount("messages_unacknowledged")).as("unacknowledged messages").isZero();
                    assertThat(queueCount("messages_ready")).as("ready messages").isZero();
                    assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED);
                });
            }
        }
    }

    @ParameterizedTest(name = "topology recovery {0}")
    @ValueSource(booleans = {true, false})
    void a_recovery_while_the_head_is_held_by_a_failing_handler_handles_every_message_in_order(boolean topologyRecovery) throws Exception {
        // Given
        AtomicBoolean headFails = new AtomicBoolean(true);
        CountDownLatch headFailed = new CountDownLatch(1);
        List<String> attempted = new CopyOnWriteArrayList<>();
        List<String> handled = new CopyOnWriteArrayList<>();
        CountDownLatch recovered = new CountDownLatch(1);

        try (Connection connection = recoveringConnectionFactory(topologyRecovery).newConnection()) {
            ((AutorecoveringConnection) connection).addRecoveryListener(recoveryEnd(recovered));
            PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
            model.subscribe("proj", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
                attempted.add(cloudEvent.getId());
                if (cloudEvent.getId().equals("m0") && headFails.get()) {
                    headFailed.countDown();
                    throw new IllegalStateException("expected, the head fails until the connection has recovered");
                }
                handled.add(cloudEvent.getId());
            });

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection, model, queue)
                    .declareTopology(false)
                    .prefetchCount(10)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                for (String id : BEFORE_THE_RECOVERY) {
                    publish(id);
                }
                assertThat(headFailed.await(30, TimeUnit.SECONDS)).as("the head failed").isTrue();

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                headFails.set(false);
                publish(AFTER_THE_RECOVERY);

                // Then
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                        assertThat(handled).as("messages handled").containsExactly("m0", "m1", "m2", "m3"));
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    assertThat(handled).as("messages handled").hasSize(4);
                    assertThat(queueCount("messages_unacknowledged")).as("unacknowledged messages").isZero();
                    assertThat(queueCount("messages_ready")).as("ready messages").isZero();
                    assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED);
                });
                assertThat(attempted).as("nothing after the head was attempted before the head succeeded")
                        .filteredOn(id -> !id.equals("m0")).containsExactly("m1", "m2", "m3");
                assertThat(attempted.lastIndexOf("m0")).as("last attempt of the head").isLessThan(attempted.indexOf("m1"));
            }
        }
    }

    private static RecoveryListener recoveryEnd(CountDownLatch recovered) {
        return new RecoveryListener() {
            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }

            @Override
            public void handleRecovery(Recoverable recoverable) {
                recovered.countDown();
            }
        };
    }

    private static ConnectionFactory recoveringConnectionFactory(boolean topologyRecovery) throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(topologyRecovery);
        connectionFactory.setNetworkRecoveryInterval(NETWORK_RECOVERY_INTERVAL_MILLIS);
        return connectionFactory;
    }

    private int queueCount(String column) throws Exception {
        Container.ExecResult result = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "list_queues", "--quiet", "--no-table-headers", "name", column);
        assertThat(result.getExitCode()).as("rabbitmqctl list_queues, stderr: %s", result.getStderr()).isZero();
        return result.getStdout().lines()
                .map(line -> line.trim().split("\\s+"))
                .filter(columns -> columns.length == 2 && columns[0].equals(queue))
                .mapToInt(columns -> Integer.parseInt(columns[1]))
                .findFirst()
                .orElseThrow(() -> new AssertionError("queue " + queue + " missing from " + result.getStdout()));
    }

    private void publish(String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(TYPE)
                .withExtension("streamid", "stream-1")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TYPE, properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private static void forceCloseAllConnectionsOrFail() {
        Container.ExecResult closeResult;
        try {
            closeResult = rabbitMQContainer.execInContainer(
                    "rabbitmqctl", "close_all_connections", "forced-by-recovery-while-head-is-held-test");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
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
