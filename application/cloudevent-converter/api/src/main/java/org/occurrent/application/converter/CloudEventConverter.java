/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.application.converter;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * A cloud event converter interface that is used by Occurrent application services
 * to convert to and from domain events.
 *
 * @param <T> The type of your domain event
 */
public interface CloudEventConverter<T> {

    /**
     * Convert a domain event into a cloud event
     *
     * @param domainEvent The domain event to convert
     * @return The {@link CloudEvent} instance, converted from the domain event.
     */
    CloudEvent toCloudEvent(T domainEvent);

    /**
     * Convert a cloud event to a domain event
     *
     * @param cloudEvent The cloud event to convert
     * @return The domain event instance, converted from the cloud event.
     */
    T toDomainEvent(CloudEvent cloudEvent);

    /**
     * Get the cloud event type from a Java class.
     * <p>
     * It must return the type {@link #toCloudEvent(Object)} writes for an event of that class. Filters, queries and DCB
     * criteria built from a class read by the type this returns, so an event written under another type is never read
     * by them, and both {@code GenericDcbApplicationService} implementations refuse to append it.
     *
     * @param type The java class that represents a specific domain event type
     * @return The cloud event type of the domain event (cannot be {@code null})
     */
    String getCloudEventType(Class<? extends T> type);

    /**
     * Get the cloud event type from a Java instance.
     * <p>
     * By default it returns what {@link #getCloudEventType(Class)} returns for the event's class. A read built from a
     * class, such as a derived filter, a subscription or a DCB criterion, sees an event only when
     * {@link #toCloudEvent(Object)} writes that same type. An override that returns another type for some events, next
     * to a {@code toCloudEvent} that writes what this method returns, writes those events under a type no such read
     * names. Both {@code GenericDcbApplicationService}
     * implementations refuse to append an event whose written type differs from what {@link #getCloudEventType(Class)}
     * returns for its class, and write none of the events of that append.
     *
     * @param event An instance of a domain event
     * @return The cloud event type of the domain event (cannot be {@code null})
     */
    default String getCloudEventType(T event) {
        Objects.requireNonNull(event, "Domain event cannot be null");
        //noinspection unchecked
        return getCloudEventType((Class<T>) event.getClass());
    }

    /**
     * Convert domain events into cloud events.
     * The reason for implementing this method is to allow adding things such as correlation id
     * that should be the same for all events written together.
     *
     * @param events The domain events to convert to cloud events, or {@code null} to convert no events
     * @return A list of cloud events.
     */
    default List<CloudEvent> toCloudEvents(@Nullable List<T> events) {
        List<T> list = events == null ? List.of() : events;
        return list.stream().map(this::toCloudEvent).toList();
    }

    /**
     * Convert a stream of cloud events into a stream of domain events.
     * Typically, you only need to implement {@link #toDomainEvent(CloudEvent)}.
     *
     * @param events The cloud events to convert to domain events, or {@code null} to convert no events
     * @return A stream of domain events.
     */
    default Stream<T> toDomainEvents(@Nullable Stream<CloudEvent> events) {
        Stream<CloudEvent> stream = events == null ? Stream.empty() : events;
        return stream.map(this::toDomainEvent);
    }
}
