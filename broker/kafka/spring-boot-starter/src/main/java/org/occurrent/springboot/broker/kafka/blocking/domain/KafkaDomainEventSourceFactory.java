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

package org.occurrent.springboot.broker.kafka.blocking.domain;

import org.occurrent.broker.kafka.blocking.domain.KafkaDomainEventSource;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;

/**
 * Builds a {@link KafkaDomainEventSource.Builder} pre-seeded with this application's {@code bootstrap.servers},
 * resolver and {@code occurrent.broker.kafka.source.*} defaults, the domain-level twin of
 * {@code KafkaCloudEventSourceFactory}. A source is inherently per-consumer, one consumer group per projection or
 * saga per ADR 90, so this is a factory rather than a single auto-configured source bean.
 * <p>
 * Build every source on one feed in a {@code @Bean} method that isn't {@code @Lazy}, so that each is built before a
 * catch-up on the feed starts. A source built after a catch-up on its feed started reading the event store, in an
 * {@code ApplicationRunner} for example, fails its {@code build()} with an {@code IllegalStateException}.
 * <p>
 * <strong>The returned builder's {@link KafkaDomainEventSource#close()} is the caller's to call once the consumer
 * is done with it.</strong> The source this builds is not a Spring bean, so nothing in the application context
 * closes it.
 */
public interface KafkaDomainEventSourceFactory {

    /**
     * @param groupId This consumer's Kafka {@code group.id}, one per projection or saga per ADR 90.
     * @param feed    The feed this source calls {@code acceptOrDeferCloudEvent(...)} on.
     */
    <E> KafkaDomainEventSource.Builder<E> forGroup(String groupId, DomainEventFeed<E> feed);
}
