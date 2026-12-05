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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSink;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqTestSupport;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqTopicExchangeDestinationResolver;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A feed whose catch-up is asked for before its source is built still gets an event that was stored and published
 * before the source's queue was bound (ADR 189). The broker delivers a message only to the queues bound when it is
 * published, so the queue never receives it, and the only way it reaches the projection is that the replay reads the
 * store after the bind.
 * <p>
 * A second queue is bound to the event's routing key, since the sink publishes {@code mandatory} and fails an event
 * no queue matches.
 */
class RabbitMqDomainEventSourceCatchUpBeforeBindTest extends RabbitMqTestSupport {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(50);

    private final TestOrderPlacedConverter converter = new TestOrderPlacedConverter();

    @Test
    void an_event_published_before_the_queue_was_bound_reaches_a_catch_up_asked_for_before_the_source_was_built() throws Exception {
        // Given
        String otherQueue = adminChannel.queueDeclare().getQueue();
        adminChannel.queueBind(otherQueue, exchange, TestOrderPlaced.class.getName());
        InMemoryEventStore store = new InMemoryEventStore();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(store, converter, TestOrderPlaced::orderId);
        List<TestOrderPlaced> handled = new CopyOnWriteArrayList<>();
        feed.register("proj", handled::add, Filter.type(TestOrderPlaced.class.getName()));
        Thread catchUp = new Thread(() -> feed.catchUp("proj"), "domain-catch-up");
        catchUp.start();
        // The event is written once the catch-up either waits for the live feed or has read the empty store
        await().atMost(Duration.ofSeconds(10)).until(() -> !catchUp.isAlive() || isWaitingForTheLiveFeed(catchUp));
        TestOrderPlaced event = new TestOrderPlaced("E");
        store.write("s1", converter.toCloudEvents(List.of(event)));
        RabbitMqTopicExchangeDestinationResolver resolver = new RabbitMqTopicExchangeDestinationResolver(exchange, ReflectionCloudEventTypeMapper.qualified());
        try (RabbitMqCloudEventSink cloudEventSink = RabbitMqCloudEventSink.builder(connection(), resolver).build()) {
            RabbitMqDomainEventSink.using(cloudEventSink, converter).publish(event);
        }

        // When
        try (RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(connection(), feed, "source-queue-" + UUID.randomUUID())
                .resolver(resolver)
                .pollInterval(POLL_INTERVAL)
                .build()) {

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).as("events the projection received").containsExactly(event));
        } finally {
            feed.stopCatchUp();
            catchUp.join(Duration.ofSeconds(10));
        }
    }

    private static boolean isWaitingForTheLiveFeed(Thread thread) {
        return Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("awaitPass"));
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
