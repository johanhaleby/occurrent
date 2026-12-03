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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A catch-up subscribed before its source is built still gets an event that was stored and published before the source's
 * queue was bound (ADR 189). The broker delivers a message only to the queues bound when it is published, so the
 * queue never receives it, and the only way it reaches the handler is that the replay reads the store after the bind.
 * <p>
 * A second queue is bound to the event's routing key, since the sink publishes {@code mandatory} and fails an event
 * no queue matches.
 */
class RabbitMqCloudEventSourceCatchUpBeforeBindTest extends RabbitMqTestSupport {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(50);
    // How long the replay must be seen not to have read before the source is built
    private static final Duration HOLDS_FOR = Duration.ofMillis(300);

    @Test
    void an_event_published_before_the_queue_was_bound_reaches_a_catch_up_subscribed_before_the_source_was_built() throws Exception {
        // Given
        String otherQueue = adminChannel.queueDeclare().getQueue();
        adminChannel.queueBind(otherQueue, exchange, OrderPlaced.class.getName());
        PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing());
        InMemoryEventStore store = new InMemoryEventStore();
        ReadCountingReader reader = new ReadCountingReader(store);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, liveFeed, null);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> handled.add(ce.getId()));
        // The event is written only after the replay has had the time to read the store, so a replay that did not wait
        // would read it empty
        await().during(HOLDS_FOR).atMost(HOLDS_FOR.plusSeconds(10)).untilAsserted(() -> assertThat(reader.reads()).as("reads of the event store before the source was built").isZero());
        CloudEvent event = cloudEvent("E");
        store.write("s1", List.of(event));
        RabbitMqTopicExchangeDestinationResolver resolver = new RabbitMqTopicExchangeDestinationResolver(exchange, ReflectionCloudEventTypeMapper.qualified());
        try (RabbitMqCloudEventSink sink = RabbitMqCloudEventSink.builder(connection(), resolver).build()) {
            sink.publish(event);
        }

        // When
        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), liveFeed, "source-queue-" + UUID.randomUUID())
                .resolver(resolver)
                .pollInterval(POLL_INTERVAL)
                .build()) {

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).as("events the handler received").containsExactly("E"));
        } finally {
            model.shutdown();
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType(OrderPlaced.class.getName())
                .withExtension("streamid", "s1")
                .build();
    }

    private static final class OrderPlaced {
    }

    private static final class ReadCountingReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        private final AtomicInteger reads = new AtomicInteger();

        ReadCountingReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        int reads() {
            return reads.get();
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            reads.incrementAndGet();
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }
}
