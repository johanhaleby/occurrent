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

package org.occurrent.springboot.broker.rabbitmq.blocking.domain;

import org.occurrent.broker.rabbitmq.blocking.domain.RabbitMqDomainEventSource;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;

/**
 * Builds a {@link RabbitMqDomainEventSource.Builder} pre-seeded with this application's connection, resolver and
 * {@code occurrent.broker.rabbitmq.source.*} defaults, the domain-level twin of
 * {@code RabbitMqCloudEventSourceFactory}. A source is inherently per-consumer, one queue per projection or saga
 * per ADR 90, so this is a factory rather than a single auto-configured source bean.
 * <p>
 * {@code catchUp} and {@code catchUpAll} on the feed don't read the event store until {@code build()} on the returned
 * builder has declared the queue and its bindings, and they wait on the calling thread until then. A
 * {@code @Projection} on the feed that would wait for its catch-up and finds {@code build()} hasn't run yet catches
 * up in the background instead and logs a warning that names it. Build the source before {@code goLive} is called on
 * the feed. Build every source on one feed in a {@code @Bean} method that isn't {@code @Lazy}, so that each is built
 * before a catch-up on the feed starts. A source built after a catch-up on its feed started reading the event store,
 * in an {@code ApplicationRunner} for example, fails its {@code build()} with an {@code IllegalStateException}. With
 * {@code occurrent.broker.rabbitmq.source.declare-topology} set to {@code false}, whoever owns the topology creates the
 * queue and its bindings before the source is built, and {@code build()} fails when the queue is missing. The Topology
 * paragraph of {@code RabbitMqCloudEventSource} says what is lost otherwise.
 * <p>
 * <strong>The returned builder's {@link RabbitMqDomainEventSource#close()} is the caller's to call once the
 * consumer is done with it.</strong> The source this builds is not a Spring bean, so nothing in the application
 * context closes it.
 */
public interface RabbitMqDomainEventSourceFactory {

    /**
     * @param queue The queue this source consumes from, and declares unless
     *              {@code occurrent.broker.rabbitmq.source.declare-topology} is {@code false}.
     * @param feed  The feed this source calls {@code acceptOrDeferCloudEvent(...)} on.
     */
    <E> RabbitMqDomainEventSource.Builder<E> forQueue(String queue, DomainEventFeed<E> feed);
}
