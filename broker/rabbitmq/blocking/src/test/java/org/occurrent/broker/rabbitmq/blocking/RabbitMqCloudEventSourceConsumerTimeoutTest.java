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
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A handler failing for longer than the broker's {@code consumer_timeout} does not make RabbitMQ close the source's
 * channel. With {@link org.occurrent.broker.api.blocking.DeliveryFailurePolicy#REDELIVER} the source returns the
 * delivery to the broker before the timeout and takes a fresh one, so no delivery tag is held unacknowledged for that
 * long.
 * <p>
 * Its own container with a {@code consumer_timeout} of three seconds, checked every 100 ms, on a quorum queue.
 */
@Testcontainers
class RabbitMqCloudEventSourceConsumerTimeoutTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final Duration CONSUMER_TIMEOUT = Duration.ofSeconds(3);

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion())
            .withEnv("RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS", "-rabbit consumer_timeout " + CONSUMER_TIMEOUT.toMillis() + " -rabbit channel_tick_interval 100");

    private String exchange;
    private String queue;

    @BeforeEach
    void declareScratchExchangeAndQuorumQueue() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = connection(); Channel channel = admin.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", false, true, null);
            channel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueBind(queue, exchange, TYPE);
        }
    }

    @Test
    void the_broker_closes_the_channel_of_a_consumer_holding_a_delivery_unacknowledged_past_the_timeout() throws Exception {
        publish("held");
        AtomicReference<ShutdownSignalException> shutdown = new AtomicReference<>();

        try (Connection consumerConnection = connection()) {
            Channel channel = consumerConnection.createChannel();
            channel.addShutdownListener(shutdown::set);
            channel.basicConsume(queue, false, new DefaultConsumer(channel) {
                @Override
                public void handleDelivery(String consumerTag, Envelope envelope, BasicProperties properties, byte[] body) {
                    // Never acknowledges
                }
            });

            await().atMost(CONSUMER_TIMEOUT.multipliedBy(4)).untilAsserted(() -> assertThat(shutdown.get()).isNotNull());
            assertThat(shutdown.get().getMessage()).contains("PRECONDITION_FAILED").contains("timed out");
        }
    }

    @Test
    void a_handler_failing_for_longer_than_the_consumer_timeout_is_still_applied_and_the_source_keeps_consuming() throws Exception {
        int brokerLogBefore = rabbitMQContainer.getLogs().length();
        long firstAttempt = System.nanoTime();
        List<String> handled = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            if (cloudEvent.getId().equals("slow") && System.nanoTime() - firstAttempt < CONSUMER_TIMEOUT.multipliedBy(2).toNanos() + Duration.ofSeconds(1).toNanos()) {
                throw new IllegalStateException("fails for longer than the broker's consumer timeout");
            }
            handled.add(cloudEvent.getId());
        });

        try (Connection sourceConnection = connection();
             RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(100))
                     .localRetryWindow(Duration.ofSeconds(1))
                     .build()) {
            publish("slow");

            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(handled).containsExactly("slow"));
            publish("after");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).containsExactly("slow", "after"));
            assertThat(rabbitMQContainer.getLogs().substring(brokerLogBefore)).as("broker log since the test started").doesNotContain("delivery acknowledgement");
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        }
    }

    @Test
    void a_window_held_past_the_local_retry_window_at_prefetch_three_goes_back_whole_and_is_applied_in_order_with_the_channel_open() throws Exception {
        int brokerLogBefore = rabbitMQContainer.getLogs().length();
        AtomicLong firstE1Attempt = new AtomicLong();
        List<String> applied = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            if (cloudEvent.getId().equals("e1")) {
                firstE1Attempt.compareAndSet(0, System.nanoTime());
                if (System.nanoTime() - firstE1Attempt.get() < Duration.ofSeconds(7).toNanos()) {
                    throw new IllegalStateException("fails for longer than the broker's consumer timeout");
                }
            }
            applied.add(cloudEvent.getId());
        });
        List<Attempt> attempts = new CopyOnWriteArrayList<>();
        RabbitMqInboundMapper recordingMapper = (properties, body) -> {
            CloudEvent cloudEvent = RabbitMqInboundMapper.cloudEventHeaders().toCloudEvent(properties, body);
            attempts.add(new Attempt(cloudEvent.getId(), properties.getHeaders() == null ? null : properties.getHeaders().get("x-delivery-count")));
            return cloudEvent;
        };
        for (String id : List.of("e1", "e2", "e3", "e4")) {
            publish(id);
        }

        try (Connection sourceConnection = connection();
             RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(100))
                     .prefetchCount(3)
                     .localRetryWindow(Duration.ofSeconds(1))
                     .inboundMapper(recordingMapper)
                     .build()) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(applied).hasSize(4));

            assertThat(applied).as("applied").containsExactly("e1", "e2", "e3", "e4");
            assertThat(attempts.stream().filter(attempt -> attempt.id().equals("e2")).toList()).as("attempts at e2")
                    .singleElement().extracting(Attempt::deliveryCount).as("x-delivery-count of e2, which went back with e1")
                    .isInstanceOfSatisfying(Number.class, count -> assertThat(count.longValue()).isGreaterThanOrEqualTo(1));
            assertThat(rabbitMQContainer.getLogs().substring(brokerLogBefore)).as("broker log since the test started").doesNotContain("delivery acknowledgement");
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        }
    }

    @Test
    void with_the_local_retry_window_off_and_a_queue_consumer_timeout_above_the_failures_a_delivery_is_never_returned_and_the_channel_stays_open() throws Exception {
        String longTimeoutQueue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = connection(); Channel channel = admin.createChannel()) {
            channel.queueDeclare(longTimeoutQueue, true, false, false, Map.of("x-queue-type", "quorum", "x-consumer-timeout", 60_000));
            channel.queueBind(longTimeoutQueue, exchange, TYPE);
        }
        int brokerLogBefore = rabbitMQContainer.getLogs().length();
        AtomicLong firstE1Attempt = new AtomicLong();
        List<String> applied = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            firstE1Attempt.compareAndSet(0, System.nanoTime());
            if (System.nanoTime() - firstE1Attempt.get() < Duration.ofSeconds(10).toNanos()) {
                throw new IllegalStateException("fails for longer than the broker's global consumer timeout");
            }
            applied.add(cloudEvent.getId());
        });
        List<Attempt> attempts = new CopyOnWriteArrayList<>();
        RabbitMqInboundMapper recordingMapper = (properties, body) -> {
            CloudEvent cloudEvent = RabbitMqInboundMapper.cloudEventHeaders().toCloudEvent(properties, body);
            attempts.add(new Attempt(cloudEvent.getId(), properties.getHeaders() == null ? null : properties.getHeaders().get("x-delivery-count")));
            return cloudEvent;
        };
        publish("e1");

        try (Connection sourceConnection = connection();
             RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, longTimeoutQueue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(100))
                     .localRetryWindow(Duration.ZERO)
                     .inboundMapper(recordingMapper)
                     .build()) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(applied).containsExactly("e1"));

            assertThat(attempts).as("attempts at e1").hasSizeGreaterThan(1).extracting(Attempt::deliveryCount)
                    .as("x-delivery-count of every attempt at e1, the broker never got it back").containsOnlyNulls();
            assertThat(rabbitMQContainer.getLogs().substring(brokerLogBefore)).as("broker log since the test started").doesNotContain("delivery acknowledgement");
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        } finally {
            try (Connection admin = connection(); Channel channel = admin.createChannel()) {
                channel.queueDelete(longTimeoutQueue);
            }
        }
    }

    private record Attempt(String id, Object deliveryCount) {
    }

    private void publish(String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType(TYPE).build();
        try (Connection admin = connection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TYPE, RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private static Connection connection() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(false);
        return connectionFactory.newConnection();
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }
}
