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

package org.occurrent.example.broker.rabbitmq;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Closing a bootstrap folds every close failure after the first into the first as a suppressed exception. A throwable
 * cannot suppress itself, so two closes that throw one shared instance must leave that instance as the failure rather
 * than replace it with the {@code IllegalArgumentException} that self-suppression throws. No containers are started.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqBootstrapCloseFailureTest {

    @Test
    void the_cloud_event_level_bootstrap_does_not_throw_when_a_shared_close_failure_is_collected_twice() {
        RuntimeException shared = new IllegalStateException("shared close failure");

        assertThatCode(() -> RabbitMqCloudEventLevelBootstrap.collectFailure(shared, shared)).doesNotThrowAnyException();
    }

    @Test
    void the_cloud_event_level_bootstrap_returns_a_shared_close_failure_collected_twice() {
        RuntimeException shared = new IllegalStateException("shared close failure");
        AtomicReference<RuntimeException> collected = new AtomicReference<>();

        catchThrowable(() -> collected.set(RabbitMqCloudEventLevelBootstrap.collectFailure(shared, shared)));

        assertThat(collected.get()).isSameAs(shared);
    }

    @Test
    void the_cloud_event_level_bootstrap_attaches_no_suppressed_exception_to_a_shared_close_failure_collected_twice() {
        RuntimeException shared = new IllegalStateException("shared close failure");

        catchThrowable(() -> RabbitMqCloudEventLevelBootstrap.collectFailure(shared, shared));

        assertThat(shared.getSuppressed()).isEmpty();
    }

    @Test
    void the_cloud_event_level_bootstrap_suppresses_a_different_later_close_failure_on_the_first() {
        RuntimeException first = new IllegalStateException("first close failure");
        RuntimeException other = new IllegalStateException("other close failure");

        RuntimeException collected = RabbitMqCloudEventLevelBootstrap.collectFailure(first, other);

        assertThat(collected).isSameAs(first);
        assertThat(collected.getSuppressed()).containsExactly(other);
    }

    @Test
    void the_domain_event_level_bootstrap_does_not_throw_when_a_shared_close_failure_is_collected_twice() {
        RuntimeException shared = new IllegalStateException("shared close failure");

        assertThatCode(() -> RabbitMqDomainEventLevelBootstrap.collectFailure(shared, shared)).doesNotThrowAnyException();
    }

    @Test
    void the_domain_event_level_bootstrap_returns_a_shared_close_failure_collected_twice() {
        RuntimeException shared = new IllegalStateException("shared close failure");
        AtomicReference<RuntimeException> collected = new AtomicReference<>();

        catchThrowable(() -> collected.set(RabbitMqDomainEventLevelBootstrap.collectFailure(shared, shared)));

        assertThat(collected.get()).isSameAs(shared);
    }

    @Test
    void the_domain_event_level_bootstrap_attaches_no_suppressed_exception_to_a_shared_close_failure_collected_twice() {
        RuntimeException shared = new IllegalStateException("shared close failure");

        catchThrowable(() -> RabbitMqDomainEventLevelBootstrap.collectFailure(shared, shared));

        assertThat(shared.getSuppressed()).isEmpty();
    }

    @Test
    void the_domain_event_level_bootstrap_suppresses_a_different_later_close_failure_on_the_first() {
        RuntimeException first = new IllegalStateException("first close failure");
        RuntimeException other = new IllegalStateException("other close failure");

        RuntimeException collected = RabbitMqDomainEventLevelBootstrap.collectFailure(first, other);

        assertThat(collected).isSameAs(first);
        assertThat(collected.getSuppressed()).containsExactly(other);
    }
}
