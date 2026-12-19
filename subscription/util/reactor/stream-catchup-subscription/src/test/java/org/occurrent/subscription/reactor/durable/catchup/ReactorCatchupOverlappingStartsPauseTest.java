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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Two start(true) calls overlap while a replay is paused. The first holds the pause it found, a second pause comes
 * while it is in the wrapped start, and the second start holds that one. The first start succeeding must not resume
 * the second pause, so when the second start fails the subscription is still paused once the replay hands over.
 */
@DisplayName("ReactorCatchupOverlappingStartsPause")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupOverlappingStartsPauseTest {

    private static final String SUBSCRIPTION_ID = "sub";
    private static final Duration DEADLINE = Duration.ofSeconds(10);

    @Test
    void a_pause_asked_for_while_a_start_runs_holds_at_the_handover_when_the_start_holding_it_fails_after_the_other_succeeded() throws InterruptedException {
        // Given
        WrappedModel wrapped = new WrappedModel();
        ReleasableReader reader = new ReleasableReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        Subscription subscription = catchup.subscribe(SUBSCRIPTION_ID, StreamSubscriptionFilter.filter(Filter.all()),
                StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.fromRunnable(() -> delivered.add(cloudEvent.getId())));
        catchup.pauseSubscription(SUBSCRIPTION_ID);

        AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();
        Thread first = new Thread(() -> run(() -> catchup.start(true), firstFailure), "first-start");
        first.start();
        awaitLatch(wrapped.firstStartInside, "the first start never reached the wrapped start");

        catchup.pauseSubscription(SUBSCRIPTION_ID);

        AtomicReference<@Nullable Throwable> secondFailure = new AtomicReference<>();
        Thread second = new Thread(() -> run(() -> catchup.start(true), secondFailure), "second-start");
        second.start();
        await().atMost(DEADLINE).until(() -> second.getState() == Thread.State.BLOCKED || second.getState() == Thread.State.WAITING);

        // When
        wrapped.releaseFirstStart.countDown();
        first.join(DEADLINE.toMillis());
        second.join(DEADLINE.toMillis());
        reader.release();
        subscription.waitUntilStarted().block(DEADLINE);
        wrapped.deliverLive("live-1");

        // Then
        assertAll(
                () -> assertThat(first.isAlive()).as("first start still running").isFalse(),
                () -> assertThat(second.isAlive()).as("second start still running").isFalse(),
                () -> assertThat(firstFailure.get()).as("failure of the first start").isNull(),
                () -> assertThat(secondFailure.get()).as("failure of the second start").hasMessage(WrappedModel.START_FAILED),
                () -> assertThat(wrapped.subscribeCalls).as("live subscribes at the handover").containsExactly(SUBSCRIPTION_ID),
                () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("isPaused(sub) once the replay handed over").isTrue(),
                () -> assertThat(delivered).as("live events delivered once the replay handed over").isEmpty()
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

    // The first start(..) waits inside until releaseFirstStart, every later start(..) throws
    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        static final String START_FAILED = "the wrapped model failed to start";
        static final Checkpoint TOKEN = new StringBasedCheckpoint("token");
        final CountDownLatch firstStartInside = new CountDownLatch(1);
        final CountDownLatch releaseFirstStart = new CountDownLatch(1);
        final AtomicInteger starts = new AtomicInteger();
        final List<String> subscribeCalls = new CopyOnWriteArrayList<>();
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        final ConcurrentHashMap<String, Function<CloudEvent, Mono<Void>>> actions = new ConcurrentHashMap<>();

        // Delivers to every subscription this model runs and does not hold paused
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
            paused.remove(subscriptionId);
            return Mono.empty();
        }

        @Override
        public void stop() {
            paused.addAll(subscribeCalls);
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            if (starts.incrementAndGet() > 1) {
                throw new IllegalStateException(START_FAILED);
            }
            firstStartInside.countDown();
            try {
                if (!releaseFirstStart.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new AssertionError("the first start was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            if (resumeSubscriptionsAutomatically) {
                paused.clear();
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
