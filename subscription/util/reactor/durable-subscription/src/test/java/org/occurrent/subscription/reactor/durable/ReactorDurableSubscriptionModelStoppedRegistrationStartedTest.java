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

package org.occurrent.subscription.reactor.durable;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The handle returned by a subscribe made while the model is stopped completes {@link Subscription#waitUntilStarted()}
 * once the subscription is later started.
 */
@DisplayName("ReactorDurableSubscriptionModelStoppedRegistrationStarted")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelStoppedRegistrationStartedTest {

    private static final String SUBSCRIPTION_ID = "someSubscription";
    private static final Duration TIMEOUT = Duration.ofSeconds(3);

    static Stream<Named<StartAt>> startPositions() {
        return Stream.of(
                Named.of("the model default", StartAt.subscriptionModelDefault()),
                Named.of("a dynamic checkpoint", StartAt.dynamic(() -> StartAt.checkpoint(new StringBasedCheckpoint("stored")))));
    }

    @Nested
    @DisplayName("when the wrapped model does not manage named subscriptions")
    class When_the_wrapped_model_does_not_manage_named_subscriptions {

        @ParameterizedTest
        @MethodSource("org.occurrent.subscription.reactor.durable.ReactorDurableSubscriptionModelStoppedRegistrationStartedTest#startPositions")
        void starting_the_model_completes_the_wait_of_the_handle_from_subscribe(StartAt startAt) {
            // Given
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel("global"), new InMemoryCheckpointStorage());
            model.stop();
            Subscription handle = model.subscribe(SUBSCRIPTION_ID, null, startAt, __ -> Mono.empty());

            // When
            model.start();
            handle.waitUntilStarted().block(TIMEOUT);

            // Then
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
        }

        @ParameterizedTest
        @MethodSource("org.occurrent.subscription.reactor.durable.ReactorDurableSubscriptionModelStoppedRegistrationStartedTest#startPositions")
        void resuming_the_subscription_completes_the_wait_of_the_handle_from_subscribe(StartAt startAt) {
            // Given
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel("global"), new InMemoryCheckpointStorage());
            model.stop();
            Subscription handle = model.subscribe(SUBSCRIPTION_ID, null, startAt, __ -> Mono.empty());

            // When
            model.resumeSubscription(SUBSCRIPTION_ID);
            handle.waitUntilStarted().block(TIMEOUT);

            // Then
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
        }
    }

    @Nested
    @DisplayName("when the wrapped model manages named subscriptions")
    class When_the_wrapped_model_manages_named_subscriptions {

        @ParameterizedTest
        @MethodSource("org.occurrent.subscription.reactor.durable.ReactorDurableSubscriptionModelStoppedRegistrationStartedTest#startPositions")
        void starting_the_model_completes_the_wait_of_the_handle_from_subscribe(StartAt startAt) {
            // Given
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(stoppableNamedModel(), new InMemoryCheckpointStorage());
            model.stop();
            Subscription handle = model.subscribe(SUBSCRIPTION_ID, null, startAt, __ -> Mono.empty());

            // When
            model.start();
            handle.waitUntilStarted().block(TIMEOUT);

            // Then
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
        }

        @ParameterizedTest
        @MethodSource("org.occurrent.subscription.reactor.durable.ReactorDurableSubscriptionModelStoppedRegistrationStartedTest#startPositions")
        void resuming_the_subscription_completes_the_wait_of_the_handle_from_subscribe(StartAt startAt) {
            // Given
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(stoppableNamedModel(), new InMemoryCheckpointStorage());
            model.stop();
            Subscription handle = model.subscribe(SUBSCRIPTION_ID, null, startAt, __ -> Mono.empty());

            // When
            model.resumeSubscription(SUBSCRIPTION_ID);
            handle.waitUntilStarted().block(TIMEOUT);

            // Then
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
        }
    }

    // A named model whose handles complete their wait only once it is started or the subscription is resumed
    private static NamedRecordingSubscriptionModel stoppableNamedModel() {
        Sinks.Empty<Void> started = Sinks.empty();
        return new NamedRecordingSubscriptionModel("global") {
            @Override
            public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt,
                                          Function<CloudEvent, Mono<Void>> action) {
                super.subscribe(subscriptionId, filter, startAt, action);
                return handle(subscriptionId);
            }

            @Override
            public void stop() {
                running = false;
            }

            @Override
            public void start(boolean resumeSubscriptionsAutomatically) {
                running = true;
                if (resumeSubscriptionsAutomatically) {
                    started.tryEmitEmpty();
                }
            }

            @Override
            public Subscription resumeSubscription(String subscriptionId) {
                running = true;
                started.tryEmitEmpty();
                return handle(subscriptionId);
            }

            private Subscription handle(String subscriptionId) {
                return new Subscription() {
                    @Override
                    public String id() {
                        return subscriptionId;
                    }

                    @Override
                    public Mono<Void> waitUntilStarted() {
                        return started.asMono();
                    }
                };
            }
        };
    }
}
