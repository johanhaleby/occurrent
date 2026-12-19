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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A start(true) holds the pause of a paused replay, the caller pauses it again, and a second start(true) holds that
 * newer pause while the first start's hold is out of date and still outstanding. The second start runs inside the
 * wrapped start of the first, so it gets past the start lock the first one holds. The replay finishes while the second
 * start holds the pause, and once that start succeeded the replay hands over even though the first start still runs.
 */
@DisplayName("ReactorCatchupOutOfDateHoldHandOver")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupOutOfDateHoldHandOverTest {

    private static final String SUBSCRIPTION_ID = "sub";
    private static final Duration DEADLINE = Duration.ofSeconds(10);
    private static final Duration OUTER_START_DEADLINE = DEADLINE.multipliedBy(3);

    @Test
    void a_replay_that_finished_while_a_start_held_the_newer_pause_hands_over_once_that_start_succeeded_while_the_start_holding_the_older_pause_still_runs() throws InterruptedException {
        // Given
        ReleasableReader reader = new ReleasableReader();
        WrappedModel wrapped = new WrappedModel(reader);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        wrapped.nestedStart = () -> catchup.start(true);
        List<String> delivered = new CopyOnWriteArrayList<>();
        catchup.subscribe(SUBSCRIPTION_ID, StreamSubscriptionFilter.filter(Filter.all()),
                StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.fromRunnable(() -> delivered.add(cloudEvent.getId())));
        catchup.pauseSubscription(SUBSCRIPTION_ID);

        AtomicReference<@Nullable Throwable> outerFailure = new AtomicReference<>();
        Thread outer = new Thread(() -> run(() -> catchup.start(true), outerFailure), "outer-start");
        outer.start();
        awaitLatch(wrapped.outerStartInside, "the outer start never reached the wrapped start");
        catchup.pauseSubscription(SUBSCRIPTION_ID);

        try {
            // When
            wrapped.runNestedStart.countDown();
            awaitLatch(wrapped.nestedStartReturned, "the nested start never returned");

            // Then
            await().atMost(DEADLINE).untilAsserted(() ->
                    assertThat(wrapped.subscribeCalls).as("live subscribes once the start holding the newer pause succeeded").containsExactly(SUBSCRIPTION_ID));
            wrapped.deliverLive("live-1");
            assertAll(
                    () -> assertThat(wrapped.nestedFailure.get()).as("failure of the nested start").isNull(),
                    () -> assertThat(outer.isAlive()).as("outer start still running").isTrue(),
                    () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("isPaused(sub) once the replay handed over").isFalse(),
                    () -> assertThat(delivered).as("live events delivered once the replay handed over").containsExactly("live-1")
            );
        } finally {
            wrapped.finishOuterStart.countDown();
            outer.join(OUTER_START_DEADLINE.toMillis());
        }
        assertAll(
                () -> assertThat(outer.isAlive()).as("outer start still running once released").isFalse(),
                () -> assertThat(outerFailure.get()).as("failure of the outer start").isNull()
        );
    }

    private static void run(Runnable start, AtomicReference<@Nullable Throwable> failure) {
        try {
            start.run();
        } catch (Throwable t) {
            failure.set(t);
        }
    }

    private static void awaitLatch(CountDownLatch latch, String failure) throws InterruptedException {
        if (!latch.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new AssertionError(failure);
        }
    }

    // Empty until release(), so the replay is in flight until then and hands over at once after
    private static final class ReleasableReader implements UnscopedPositionOrderedReader {
        private final Sinks.Empty<Void> released = Sinks.empty();

        void release() {
            released.tryEmitEmpty();
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return released.asMono().thenMany(Flux.empty());
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.just(10L);
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    // The first start(..) waits for runNestedStart, runs nestedStart, then waits for finishOuterStart. The nested
    // start(..) releases the reader, so the replay finishes while that start holds the pause.
    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        static final Checkpoint TOKEN = new StringBasedCheckpoint("token");
        final ReleasableReader reader;
        final CountDownLatch outerStartInside = new CountDownLatch(1);
        final CountDownLatch runNestedStart = new CountDownLatch(1);
        final CountDownLatch nestedStartReturned = new CountDownLatch(1);
        final CountDownLatch finishOuterStart = new CountDownLatch(1);
        final AtomicReference<@Nullable Throwable> nestedFailure = new AtomicReference<>();
        final AtomicInteger starts = new AtomicInteger();
        final List<String> subscribeCalls = new CopyOnWriteArrayList<>();
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        final ConcurrentHashMap<String, Function<CloudEvent, Mono<Void>>> actions = new ConcurrentHashMap<>();
        volatile @Nullable Runnable nestedStart;

        WrappedModel(ReleasableReader reader) {
            this.reader = reader;
        }

        void deliverLive(String eventId) {
            // Stamped with a position past the replayed head, as the catch-up delivers only a live event with a position
            CloudEvent event = OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId(eventId).withSource(URI.create("urn:test")).withType("live").build(), 11);
            actions.forEach((subscriptionId, action) -> {
                if (!paused.contains(subscriptionId)) {
                    action.apply(event).block(DEADLINE);
                }
            });
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.just(TOKEN);
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return Mono.just(TOKEN);
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            subscribeCalls.add(subscriptionId);
            actions.put(subscriptionId, action);
            return handle(subscriptionId);
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            subscribeCalls.remove(subscriptionId);
            actions.remove(subscriptionId);
            return Mono.empty();
        }

        @Override
        public void stop() {
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            if (starts.incrementAndGet() > 1) {
                reader.release();
                return;
            }
            outerStartInside.countDown();
            awaitInside(runNestedStart, DEADLINE, "the nested start was never let run");
            try {
                requireNonNull(nestedStart).run();
            } catch (Throwable t) {
                nestedFailure.set(t);
            }
            nestedStartReturned.countDown();
            awaitInside(finishOuterStart, OUTER_START_DEADLINE, "the outer start was never let finish");
        }

        private static void awaitInside(CountDownLatch latch, Duration deadline, String failure) {
            try {
                if (!latch.await(deadline.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new AssertionError(failure);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return subscribeCalls.contains(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            if (!subscribeCalls.contains(subscriptionId)) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            paused.remove(subscriptionId);
            return handle(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            if (!subscribeCalls.contains(subscriptionId)) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            paused.add(subscriptionId);
        }

        private static Subscription handle(String subscriptionId) {
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public Mono<Void> waitUntilStarted() {
                    return Mono.empty();
                }
            };
        }
    }
}
