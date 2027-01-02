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
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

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

        @Test
        @Timeout(30)
        void a_callback_that_blocks_on_the_wait_of_a_handle_does_not_hold_back_the_events_of_any_subscription() throws Exception {
            // Given
            RecordingSubscriptionModel delegate = new RecordingSubscriptionModel("global");
            Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
            delegate.events = written.asFlux();
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(delegate, new InMemoryCheckpointStorage());
            model.stop();
            List<String> delivered = new CopyOnWriteArrayList<>();
            CountDownLatch callbackEntered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            // Both handles block since the order in which a start opens the feeds is unspecified
            for (String subscriptionId : List.of("first", "second")) {
                model.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), __ -> Mono.fromRunnable(() -> delivered.add(subscriptionId)))
                        .waitUntilStarted()
                        .subscribe(null, null, () -> block(callbackEntered, release));
            }

            CompletableFuture<Void> start = null;
            try {
                // When
                start = CompletableFuture.runAsync(model::start);
                assertThat(callbackEntered.await(TIMEOUT.toMillis(), MILLISECONDS)).as("whether a callback was reached").isTrue();
                written.tryEmitNext(event());

                // Then
                await().atMost(TIMEOUT).untilAsserted(() ->
                        assertThat(delivered).as("subscriptions that received the event while a callback blocks").containsExactlyInAnyOrder("first", "second"));
            } finally {
                release.countDown();
                if (start != null) {
                    start.get(TIMEOUT.toMillis(), MILLISECONDS);
                }
            }
        }

        @Test
        @Timeout(30)
        void a_callback_that_blocks_on_the_failed_wait_of_a_handle_does_not_hold_back_the_events_of_the_other_subscription() throws Exception {
            // Given
            RecordingSubscriptionModel delegate = new RecordingSubscriptionModel("global");
            Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
            delegate.events = written.asFlux();
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(delegate, new InMemoryCheckpointStorage());
            model.stop();
            List<String> delivered = new CopyOnWriteArrayList<>();
            AtomicReference<String> askedFirst = new AtomicReference<>();
            CountDownLatch callbackEntered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            for (String subscriptionId : List.of("first", "second")) {
                StartAt startAt = StartAt.dynamic(() -> {
                    if (askedFirst.compareAndSet(null, subscriptionId)) {
                        throw new IllegalStateException("storage is unreachable");
                    }
                    return StartAt.checkpoint(new StringBasedCheckpoint("stored"));
                });
                model.subscribe(subscriptionId, null, startAt, __ -> Mono.fromRunnable(() -> delivered.add(subscriptionId)))
                        .waitUntilStarted()
                        .subscribe(null, __ -> block(callbackEntered, release));
            }

            CompletableFuture<Void> start = null;
            try {
                // When
                start = CompletableFuture.runAsync(model::start);
                assertThat(callbackEntered.await(TIMEOUT.toMillis(), MILLISECONDS)).as("whether the error callback was reached").isTrue();
                written.tryEmitNext(event());

                // Then
                String startedOne = "first".equals(askedFirst.get()) ? "second" : "first";
                await().atMost(TIMEOUT).untilAsserted(() ->
                        assertThat(delivered).as("subscriptions that received the event while the error callback blocks").containsExactly(startedOne));
            } finally {
                release.countDown();
                if (start != null) {
                    start.get(TIMEOUT.toMillis(), MILLISECONDS);
                }
            }
        }

        @Test
        @Timeout(30)
        void callbacks_that_block_on_the_waits_of_many_handles_do_not_hold_back_the_pause_resume_delivery_and_checkpoint_of_another_subscription() throws Exception {
            // Given
            RecordingSubscriptionModel delegate = new RecordingSubscriptionModel("global");
            Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
            delegate.events = written.asFlux();
            InMemoryCheckpointStorage checkpointStorage = new InMemoryCheckpointStorage();
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(delegate, checkpointStorage);
            List<String> delivered = new CopyOnWriteArrayList<>();
            model.subscribe("unrelated", null, StartAt.subscriptionModelDefault(), __ -> Mono.fromRunnable(() -> delivered.add("unrelated")))
                    .waitUntilStarted()
                    .block(TIMEOUT);
            // As many blocked callbacks as boundedElastic has workers at most
            int blockedCallbacks = Schedulers.DEFAULT_BOUNDED_ELASTIC_SIZE;
            List<String> callbackThreads = new CopyOnWriteArrayList<>();
            CountDownLatch callbacksEntered = new CountDownLatch(blockedCallbacks);
            CountDownLatch release = new CountDownLatch(1);

            try {
                for (int i = 0; i < blockedCallbacks; i++) {
                    model.subscribe("blocked" + i, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty())
                            .waitUntilStarted()
                            .subscribe(null, null, () -> {
                                callbackThreads.add(Thread.currentThread().getName());
                                block(callbacksEntered, release);
                            });
                }
                assertThat(callbacksEntered.await(TIMEOUT.toMillis(), MILLISECONDS)).as("whether every callback was reached").isTrue();

                // When
                model.pauseSubscription("unrelated");
                model.resumeSubscription("unrelated");
                written.tryEmitNext(event());

                // Then
                await().atMost(TIMEOUT).untilAsserted(() ->
                        assertThat(delivered).as("events the unrelated subscription received while the callbacks block").containsExactly("unrelated"));
                await().atMost(TIMEOUT).untilAsserted(() ->
                        assertThat(checkpointStorage.read("unrelated").map(checkpoint -> checkpoint.asString()).block(TIMEOUT))
                                .as("checkpoint the unrelated subscription saved while the callbacks block").isEqualTo("1"));
                assertThat(callbackThreads).as("threads the callbacks run on").noneMatch(name -> name.startsWith("boundedElastic"));
            } finally {
                release.countDown();
            }
        }

        @Test
        @Timeout(30)
        void callbacks_that_block_on_the_waits_ended_by_a_shutdown_do_not_hold_back_another_model() throws Exception {
            // Given
            RecordingSubscriptionModel unrelatedDelegate = new RecordingSubscriptionModel("global");
            Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
            unrelatedDelegate.events = written.asFlux();
            InMemoryCheckpointStorage checkpointStorage = new InMemoryCheckpointStorage();
            ReactorDurableSubscriptionModel unrelatedModel = new ReactorDurableSubscriptionModel(unrelatedDelegate, checkpointStorage);
            List<String> delivered = new CopyOnWriteArrayList<>();
            unrelatedModel.subscribe("unrelated", null, StartAt.subscriptionModelDefault(), __ -> Mono.fromRunnable(() -> delivered.add("unrelated")))
                    .waitUntilStarted()
                    .block(TIMEOUT);

            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel("global"), new InMemoryCheckpointStorage());
            model.stop();
            int subscriptions = 4;
            int observersPerHandle = 3;
            int callbacks = subscriptions * observersPerHandle;
            List<Throwable> errors = new CopyOnWriteArrayList<>();
            List<Boolean> ranOnVirtualThread = new CopyOnWriteArrayList<>();
            CountDownLatch callbacksEntered = new CountDownLatch(callbacks);
            CountDownLatch release = new CountDownLatch(1);

            try {
                for (int i = 0; i < subscriptions; i++) {
                    Subscription handle = model.subscribe("blocked" + i, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty());
                    for (int observer = 0; observer < observersPerHandle; observer++) {
                        handle.waitUntilStarted().subscribe(null, error -> {
                            errors.add(error);
                            ranOnVirtualThread.add(Thread.currentThread().isVirtual());
                            block(callbacksEntered, release);
                        });
                    }
                }

                // When
                model.shutdown();
                assertThat(callbacksEntered.await(TIMEOUT.toMillis(), MILLISECONDS)).as("whether every error callback was reached").isTrue();
                unrelatedModel.pauseSubscription("unrelated");
                unrelatedModel.resumeSubscription("unrelated");
                written.tryEmitNext(event());

                // Then
                await().atMost(TIMEOUT).untilAsserted(() ->
                        assertThat(delivered).as("events the unrelated subscription received while the callbacks block").containsExactly("unrelated"));
                await().atMost(TIMEOUT).untilAsserted(() ->
                        assertThat(checkpointStorage.read("unrelated").map(checkpoint -> checkpoint.asString()).block(TIMEOUT))
                                .as("checkpoint the unrelated subscription saved while the callbacks block").isEqualTo("1"));
                assertThat(errors).as("errors the callbacks received").hasSize(callbacks).allMatch(SubscriptionModelShutdownException.class::isInstance);
                assertThat(ranOnVirtualThread).as("whether each callback ran on a virtual thread").hasSize(callbacks).containsOnly(Runtime.version().feature() >= 24);
            } finally {
                release.countDown();
            }
        }

        @Test
        @Timeout(30)
        void dynamic_start_positions_that_block_inside_synchronized_on_more_threads_than_processors_do_not_hold_back_another_subscription() throws Exception {
            // Given
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel("global"), new InMemoryCheckpointStorage());
            // One more than the carrier threads that run virtual threads by default
            int blockedSubscriptions = Runtime.getRuntime().availableProcessors() + 1;
            List<Boolean> ranOnVirtualThread = new CopyOnWriteArrayList<>();
            CountDownLatch suppliersEntered = new CountDownLatch(blockedSubscriptions);
            CountDownLatch release = new CountDownLatch(1);

            try {
                for (int i = 0; i < blockedSubscriptions; i++) {
                    Object monitor = new Object();
                    StartAt blocking = StartAt.dynamic(() -> {
                        ranOnVirtualThread.add(Thread.currentThread().isVirtual());
                        synchronized (monitor) {
                            suppliersEntered.countDown();
                            try {
                                // Longer than the two waits of the test together, so no supplier returns before the unrelated wait ends
                                release.await(5, SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                        return StartAt.checkpoint(new StringBasedCheckpoint("stored"));
                    });
                    model.subscribe("blocked" + i, null, blocking, __ -> Mono.empty());
                }
                // Asserted after the unrelated wait, since a failure here would hide whether the unrelated subscription starts
                boolean allSuppliersEntered = suppliersEntered.await(1, SECONDS);

                // When
                Subscription unrelated = model.subscribe("unrelated", null, StartAt.dynamic(() -> {
                    ranOnVirtualThread.add(Thread.currentThread().isVirtual());
                    return StartAt.checkpoint(new StringBasedCheckpoint("stored"));
                }), __ -> Mono.empty());

                // Then
                assertThatCode(() -> unrelated.waitUntilStarted().block(Duration.ofSeconds(3)))
                        .as("wait of the unrelated subscription while the other start position suppliers block inside synchronized")
                        .doesNotThrowAnyException();
                assertThat(model.isRunning("unrelated")).as("whether the unrelated subscription is running").isTrue();
                assertThat(allSuppliersEntered).as("whether every blocking start position supplier was entered").isTrue();
                assertThat(ranOnVirtualThread).as("whether each start position supplier ran on a virtual thread")
                        .containsOnly(Runtime.version().feature() >= 24);
            } finally {
                release.countDown();
                model.shutdown();
            }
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

    // Holds the calling thread until released, with a bound so that a failed test leaves no thread behind
    private static void block(CountDownLatch entered, CountDownLatch release) {
        entered.countDown();
        try {
            release.await(20, SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static CloudEvent event() {
        CloudEvent event = CloudEventBuilder.v1().withId("1").withSource(URI.create("urn:test")).withType("Something").build();
        return new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint("1"));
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
