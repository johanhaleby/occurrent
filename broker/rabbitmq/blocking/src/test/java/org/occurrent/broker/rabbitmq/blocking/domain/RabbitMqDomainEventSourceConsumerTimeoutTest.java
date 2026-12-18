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


package org.occurrent.broker.rabbitmq.blocking.domain;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInboundMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A view failing for longer than the broker's {@code consumer_timeout} does not make RabbitMQ close the source's
 * channel. With {@link org.occurrent.broker.api.blocking.DeliveryFailurePolicy#REDELIVER} the source returns the
 * delivery to the broker before the timeout and takes a fresh one. This is the domain-feed twin of
 * {@code RabbitMqCloudEventSourceConsumerTimeoutTest}, which also shows that the broker closes the channel of a
 * consumer holding a delivery that long.
 * <p>
 * Its own container with a {@code consumer_timeout} of three seconds, checked every 100 ms, on a quorum queue.
 */
@Testcontainers
class RabbitMqDomainEventSourceConsumerTimeoutTest {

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
            channel.queueBind(queue, exchange, TestOrderPlaced.class.getName());
        }
    }

    @Test
    void a_view_failing_for_longer_than_the_consumer_timeout_is_still_applied_and_the_source_keeps_consuming() throws Exception {
        int brokerLogBefore = rabbitMQContainer.getLogs().length();
        long firstAttempt = System.nanoTime();
        List<TestOrderPlaced> handled = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> {
            if (event.orderId().equals("slow") && System.nanoTime() - firstAttempt < CONSUMER_TIMEOUT.multipliedBy(2).toNanos() + Duration.ofSeconds(1).toNanos()) {
                throw new IllegalStateException("fails for longer than the broker's consumer timeout");
            }
            handled.add(event);
        }, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");

        try (Connection sourceConnection = connection();
             RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(sourceConnection, feed, queue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(100))
                     .localRetryWindow(Duration.ofSeconds(1))
                     .build()) {
            publish("slow");

            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(handled).containsExactly(new TestOrderPlaced("slow")));
            publish("after");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).containsExactly(new TestOrderPlaced("slow"), new TestOrderPlaced("after")));
            assertThat(rabbitMQContainer.getLogs().substring(brokerLogBefore)).as("broker log since the test started").doesNotContain("delivery acknowledgement");
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        }
    }

    @Test
    void a_window_held_past_the_local_retry_window_at_prefetch_three_goes_back_whole_and_is_applied_in_order_with_the_channel_open() throws Exception {
        int brokerLogBefore = rabbitMQContainer.getLogs().length();
        AtomicLong firstE1Attempt = new AtomicLong();
        List<String> applied = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> {
            if (event.orderId().equals("e1")) {
                firstE1Attempt.compareAndSet(0, System.nanoTime());
                if (System.nanoTime() - firstE1Attempt.get() < Duration.ofSeconds(7).toNanos()) {
                    throw new IllegalStateException("fails for longer than the broker's consumer timeout");
                }
            }
            applied.add(event.orderId());
        }, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");
        List<Attempt> attempts = new CopyOnWriteArrayList<>();
        RabbitMqInboundMapper recordingMapper = (properties, body) -> {
            CloudEvent cloudEvent = RabbitMqInboundMapper.cloudEventHeaders().toCloudEvent(properties, body);
            attempts.add(new Attempt(new String(body, StandardCharsets.UTF_8), properties.getHeaders() == null ? null : properties.getHeaders().get("x-delivery-count")));
            return cloudEvent;
        };
        for (String orderId : List.of("e1", "e2", "e3", "e4")) {
            publish(orderId);
        }

        try (Connection sourceConnection = connection();
             RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(sourceConnection, feed, queue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(100))
                     .prefetchCount(3)
                     .localRetryWindow(Duration.ofSeconds(1))
                     .inboundMapper(recordingMapper)
                     .build()) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(applied).hasSize(4));

            assertThat(applied).as("applied").containsExactly("e1", "e2", "e3", "e4");
            assertThat(attempts.stream().filter(attempt -> attempt.orderId().equals("e2")).toList()).as("attempts at e2")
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
            channel.queueBind(longTimeoutQueue, exchange, TestOrderPlaced.class.getName());
        }
        int brokerLogBefore = rabbitMQContainer.getLogs().length();
        AtomicLong firstE1Attempt = new AtomicLong();
        List<String> applied = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> {
            firstE1Attempt.compareAndSet(0, System.nanoTime());
            if (System.nanoTime() - firstE1Attempt.get() < Duration.ofSeconds(10).toNanos()) {
                throw new IllegalStateException("fails for longer than the broker's global consumer timeout");
            }
            applied.add(event.orderId());
        }, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");
        List<Attempt> attempts = new CopyOnWriteArrayList<>();
        RabbitMqInboundMapper recordingMapper = (properties, body) -> {
            CloudEvent cloudEvent = RabbitMqInboundMapper.cloudEventHeaders().toCloudEvent(properties, body);
            attempts.add(new Attempt(new String(body, StandardCharsets.UTF_8), properties.getHeaders() == null ? null : properties.getHeaders().get("x-delivery-count")));
            return cloudEvent;
        };
        publish("e1");

        try (Connection sourceConnection = connection();
             RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(sourceConnection, feed, longTimeoutQueue)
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

    private record Attempt(String orderId, Object deliveryCount) {
    }

    private void publish(String orderId) throws Exception {
        CloudEvent cloudEvent = new TestOrderPlacedConverter().toCloudEvent(new TestOrderPlaced(orderId));
        try (Connection admin = connection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TestOrderPlaced.class.getName(), RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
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

    private record TestOrderPlaced(String orderId) {
    }

    private static final class TestOrderPlacedConverter implements CloudEventConverter<TestOrderPlaced> {

        @Override
        public CloudEvent toCloudEvent(TestOrderPlaced domainEvent) {
            return CloudEventBuilder.v1()
                    .withId(UUID.randomUUID().toString())
                    .withSource(URI.create("urn:test"))
                    .withType(TestOrderPlaced.class.getName())
                    .withDataContentType("text/plain")
                    .withData(domainEvent.orderId().getBytes(StandardCharsets.UTF_8))
                    .build();
        }

        @Override
        public TestOrderPlaced toDomainEvent(CloudEvent cloudEvent) {
            byte[] data = cloudEvent.getData() == null ? new byte[0] : cloudEvent.getData().toBytes();
            return new TestOrderPlaced(new String(data, StandardCharsets.UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends TestOrderPlaced> type) {
            return TestOrderPlaced.class.getName();
        }
    }
}
