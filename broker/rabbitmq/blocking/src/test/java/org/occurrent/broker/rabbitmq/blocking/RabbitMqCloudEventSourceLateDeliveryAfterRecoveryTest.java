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

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Command;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.TrafficListener;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A source on the client's own {@code AutorecoveringConnection} with topology recovery on, consuming a quorum queue on
 * the client's own {@code AutorecoveringChannel}. The connection recovers while the source holds a failing delivery and
 * while the client still has deliveries from the closed channel to call the consumer back with. The recovered consumer
 * goes on delivering, every message is handled once and acknowledged, and nothing is rejected or lost.
 * <p>
 * The client calls consumers back on an executor this test pauses, so the deliveries from the closed channel reach the
 * consumer only after the recovery.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqCloudEventSourceLateDeliveryAfterRecoveryTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final String HELD = "held";
    private static final List<String> BUFFERED = List.of("buffered-1", "buffered-2");
    private static final String AFTER_THE_RECOVERY = "after-the-recovery";
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private final PausableExecutor consumerCallbacks = new PausableExecutor();
    private final AtomicInteger inboundDeliveries = new AtomicInteger();
    private final AtomicInteger outboundRejections = new AtomicInteger();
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
    void stopConsumerCallbacks() {
        consumerCallbacks.resume();
        consumerCallbacks.shutdownNow();
    }

    @Test
    void a_recovery_while_a_delivery_is_held_and_the_closed_channel_still_has_deliveries_for_the_consumer_handles_every_message_once() throws Exception {
        // Given
        AtomicBoolean heldDeliveryFails = new AtomicBoolean(true);
        CountDownLatch heldDeliveryAttempted = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
            if (cloudEvent.getId().equals(HELD) && heldDeliveryFails.get()) {
                heldDeliveryAttempted.countDown();
                throw new IllegalStateException("expected, the held delivery fails until the connection has recovered");
            }
            handled.add(cloudEvent.getId());
        });

        try (Connection connection = recoveringConnectionFactory().newConnection()) {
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
            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection, model, queue)
                    .declareTopology(false)
                    .prefetchCount(10)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                publish(HELD);
                assertThat(heldDeliveryAttempted.await(30, TimeUnit.SECONDS)).as("the held delivery was attempted").isTrue();
                consumerCallbacks.pause();
                for (String id : BUFFERED) {
                    publish(id);
                }
                await("the client received the buffered deliveries").atMost(Duration.ofSeconds(15))
                        .until(() -> inboundDeliveries.get() == 1 + BUFFERED.size());

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                heldDeliveryFails.set(false);
                consumerCallbacks.resume();
                publish(AFTER_THE_RECOVERY);

                // Then
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                        assertThat(handled).as("messages handled").containsExactlyInAnyOrder(HELD, BUFFERED.get(0), BUFFERED.get(1), AFTER_THE_RECOVERY));
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    assertThat(handled).as("messages handled").hasSize(4);
                    assertThat(queueCount("messages_unacknowledged")).as("unacknowledged messages").isZero();
                    assertThat(queueCount("messages_ready")).as("ready messages").isZero();
                    assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED);
                });
                assertThat(outboundRejections).as("basic.nack and basic.reject the client sent").hasValue(0);
            }
        }
    }

    private ConnectionFactory recoveringConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(true);
        connectionFactory.setNetworkRecoveryInterval(500);
        connectionFactory.setSharedExecutor(consumerCallbacks);
        connectionFactory.setTrafficListener(new TrafficListener() {
            @Override
            public void write(Command outboundCommand) {
                if (outboundCommand.getMethod() instanceof AMQP.Basic.Nack || outboundCommand.getMethod() instanceof AMQP.Basic.Reject) {
                    outboundRejections.incrementAndGet();
                }
            }

            @Override
            public void read(Command inboundCommand) {
                if (inboundCommand.getMethod() instanceof AMQP.Basic.Deliver) {
                    inboundDeliveries.incrementAndGet();
                }
            }
        });
        return connectionFactory;
    }

    /**
     * Runs the client's consumer callbacks, and holds every one that starts while it is paused until it resumes.
     */
    private static final class PausableExecutor extends ThreadPoolExecutor {
        private final AtomicReference<CountDownLatch> gate = new AtomicReference<>(new CountDownLatch(0));

        PausableExecutor() {
            super(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>());
        }

        void pause() {
            gate.set(new CountDownLatch(1));
        }

        void resume() {
            gate.get().countDown();
        }

        @Override
        protected void beforeExecute(Thread thread, Runnable runnable) {
            try {
                gate.get().await(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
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

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-late-delivery-after-recovery-test");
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
