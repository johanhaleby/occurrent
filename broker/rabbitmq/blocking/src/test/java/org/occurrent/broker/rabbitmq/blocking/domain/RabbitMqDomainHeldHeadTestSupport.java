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
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * The domain-source side of {@link RabbitMqHeldHeadTestSupport}. The domain event contains the published event's data,
 * which the tests publish as the event id, so a handler can tell the messages apart.
 */
abstract class RabbitMqDomainHeldHeadTestSupport extends RabbitMqHeldHeadTestSupport {

    protected record Placed(String id) {
    }

    /**
     * A feed with one live projection named {@code proj} over {@code view}.
     */
    protected static DomainEventFeed<Placed> liveFeed(MaterializedView<Placed> view) {
        return liveFeed(new InMemoryEventStore(), view);
    }

    /**
     * Like {@link #liveFeed(MaterializedView)}, over a store the test can write to, so a later {@code catchUp("proj")}
     * has something to replay and the feed is not ready for live delivery while it does.
     */
    protected static DomainEventFeed<Placed> liveFeed(InMemoryEventStore store, MaterializedView<Placed> view) {
        DomainEventFeed<Placed> feed = registeredFeed(store, view);
        feed.goLive("proj");
        return feed;
    }

    /**
     * A feed with the projection registered and not live, so a source on it consumes nothing until the test calls
     * {@code goLive("proj")}.
     */
    protected static DomainEventFeed<Placed> registeredFeed(InMemoryEventStore store, MaterializedView<Placed> view) {
        DomainEventFeed<Placed> feed = new DomainEventFeed<>(store, new PlacedConverter(), Placed::id);
        feed.register("proj", view, Filter.type(TYPE));
        return feed;
    }

    private static final class PlacedConverter implements CloudEventConverter<Placed> {

        @Override
        public CloudEvent toCloudEvent(Placed domainEvent) {
            return CloudEventBuilder.v1()
                    .withId(UUID.randomUUID().toString())
                    .withSource(URI.create("urn:test"))
                    .withType(TYPE)
                    .withDataContentType("text/plain")
                    .withData(domainEvent.id().getBytes(StandardCharsets.UTF_8))
                    .build();
        }

        @Override
        public Placed toDomainEvent(CloudEvent cloudEvent) {
            byte[] data = cloudEvent.getData() == null ? new byte[0] : cloudEvent.getData().toBytes();
            return new Placed(new String(data, StandardCharsets.UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends Placed> type) {
            return TYPE;
        }
    }
}
