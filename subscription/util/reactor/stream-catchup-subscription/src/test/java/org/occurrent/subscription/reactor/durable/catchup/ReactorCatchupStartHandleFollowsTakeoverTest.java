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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.reactor.durable.catchup.ReactorCatchupSubscriptionIdsThrowTest.awaitNoReplayInFlight;

// What a handle of a subscribe, or of a resume that runs a replay, answers from waitUntilStarted() once a takeover
// replays the subscription again because the wrapped model lost the live start it was handed over at
class ReactorCatchupStartHandleFollowsTakeoverTest {
    private static final String ID = "sub";
    private static final Duration DEADLINE = Duration.ofSeconds(10);
    private static final Duration SETTLE = Duration.ofMillis(500);

    private final ScriptedReader reader = new ScriptedReader();
    private final StartReportingModel wrapped = new StartReportingModel();
    private final ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);

    @AfterEach
    void shutdown() {
        catchup.shutdown();
    }

    @Test
    void a_wait_asked_during_a_takeover_stays_pending_until_the_wrapped_model_started_what_the_takeover_handed_over() {
        // Given a subscription whose start completed
        wrapped.reportsStartsLate = true;
        Subscription subscription = subscribeAndHandOver();
        wrapped.reportStarted(0);
        subscription.waitUntilStarted().block(DEADLINE);

        // When the wrapped model loses the live start, and a wait is asked for during the takeover
        Sinks.Empty<Void> reads = loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();
        boolean pendingDuringTheReplay = !waiter.isDone();
        letTheReplayRun(reads);
        boolean pendingAfterTheHandover = !waiter.isDone();
        int opens = wrapped.starts.size();
        wrapped.reportStarted(1);

        // Then
        assertAll(
                () -> assertThat(pendingDuringTheReplay).as("whether the wait was pending during the takeover replay").isTrue(),
                () -> assertThat(opens).as("how many times the wrapped model opened the subscription").isEqualTo(2),
                () -> assertThat(pendingAfterTheHandover).as("whether the wait was pending until the wrapped model started the takeover").isTrue(),
                () -> assertThat(waiter).succeedsWithin(DEADLINE)
        );
    }

    @Test
    void a_wait_under_way_moves_to_the_takeover_and_ignores_that_the_wrapped_model_then_fails_the_first_start() {
        // Given a wait under way on a subscription whose start the wrapped model has not reported
        wrapped.reportsStartsLate = true;
        Subscription subscription = subscribeAndHandOver();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();

        // When the takeover is registered and the wrapped model fails the first start as paused
        Sinks.Empty<Void> reads = loseTheLiveStartWithReadsBlocked();
        wrapped.reportStartFailed(0, new IllegalStateException("paused before it started"));
        boolean pendingAfterTheFirstStartFailed = !waiter.isDone();
        letTheReplayRun(reads);
        wrapped.reportStarted(1);

        // Then
        assertAll(
                () -> assertThat(pendingAfterTheFirstStartFailed).as("whether the wait was pending once the first start failed").isTrue(),
                () -> assertThat(waiter).succeedsWithin(DEADLINE)
        );
    }

    @Test
    void a_wait_fails_with_the_failure_of_the_takeover_replay() {
        // Given a subscription whose start completed, and a takeover in flight
        Subscription subscription = subscribeAndHandOver();
        subscription.waitUntilStarted().block(DEADLINE);
        Sinks.Empty<Void> reads = loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();

        // When
        reads.tryEmitError(new IllegalStateException("the takeover's read fails"));

        // Then
        assertThat(waiter).failsWithin(DEADLINE).withThrowableThat().havingRootCause().withMessage("the takeover's read fails");
    }

    @Test
    void a_wait_fails_when_the_wrapped_model_fails_to_start_what_the_takeover_handed_over() {
        // Given a subscription whose start completed, and a takeover in flight
        wrapped.reportsStartsLate = true;
        Subscription subscription = subscribeAndHandOver();
        wrapped.reportStarted(0);
        subscription.waitUntilStarted().block(DEADLINE);
        Sinks.Empty<Void> reads = loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();

        // When
        letTheReplayRun(reads);
        wrapped.reportStartFailed(1, new IllegalStateException("the wrapped model fails the takeover's start"));

        // Then
        assertThat(waiter).failsWithin(DEADLINE).withThrowableThat().havingRootCause().withMessage("the wrapped model fails the takeover's start");
    }

    @Test
    void a_wait_fails_when_the_takeover_is_cancelled() {
        // Given a subscription whose start completed, and a takeover in flight
        Subscription subscription = subscribeAndHandOver();
        subscription.waitUntilStarted().block(DEADLINE);
        loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();

        // When
        catchup.cancelSubscription(ID).block(DEADLINE);

        // Then
        assertThat(waiter).failsWithin(DEADLINE).withThrowableThat().havingRootCause().withMessageContaining("was cancelled before it started");
    }

    @Test
    void a_wait_waits_while_the_takeover_is_paused_and_completes_once_it_is_resumed() {
        // Given a subscription whose start completed, and a takeover in flight
        Subscription subscription = subscribeAndHandOver();
        subscription.waitUntilStarted().block(DEADLINE);
        Sinks.Empty<Void> reads = loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();

        // When the takeover is paused, the reader reads again, and the subscription is resumed later
        catchup.pauseSubscription(ID);
        reads.tryEmitEmpty();
        reader.readsAgain();
        Throwable whilePaused = catchThrowable(() -> waiter.get(SETTLE.toMillis(), TimeUnit.MILLISECONDS));
        catchup.resumeSubscription(ID);

        // Then
        assertAll(
                () -> assertThat(whilePaused).as("what a bounded wait while paused throws").isInstanceOf(TimeoutException.class),
                () -> assertThat(waiter).succeedsWithin(DEADLINE)
        );
    }

    @Test
    void a_wait_fails_when_the_takeover_cannot_replay_without_skipping_events() {
        // Given a subscription that started above the beginning
        Subscription subscription = catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()),
                StartAt.checkpoint(GlobalCheckpoint.of(2, new StringBasedCheckpoint("held live start"), 2, 3)), cloudEvent -> Mono.empty());
        awaitNoReplayInFlight(catchup);
        subscription.waitUntilStarted().block(DEADLINE);

        // When the wrapped model loses the live start, so the takeover replay cannot run
        wrapped.losesTheHistoryFrom(ID, wrapped.positionOf(ID));
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();

        // Then
        assertThat(waiter).failsWithin(DEADLINE).withThrowableThat().havingRootCause()
                .isInstanceOf(CatchupCannotResumeException.class).withMessageContaining("again from position 2");
    }

    @Test
    void a_wait_moved_to_a_takeover_moves_on_to_the_takeover_of_that_takeover() {
        // Given a wait under way on a takeover that handed over, whose start the wrapped model has not reported
        wrapped.reportsStartsLate = true;
        Subscription subscription = subscribeAndHandOver();
        wrapped.reportStarted(0);
        subscription.waitUntilStarted().block(DEADLINE);
        Sinks.Empty<Void> firstReads = loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();
        letTheReplayRun(firstReads);

        // When the wrapped model loses that live start too, fails the first takeover's start, and the second takeover fails
        Sinks.Empty<Void> secondReads = loseTheLiveStartWithReadsBlocked();
        wrapped.reportStartFailed(1, new IllegalStateException("the first takeover's start fails"));
        boolean pendingDuringTheSecondTakeover = !waiter.isDone();
        secondReads.tryEmitError(new IllegalStateException("the second takeover's read fails"));

        // Then
        assertAll(
                () -> assertThat(pendingDuringTheSecondTakeover).as("whether the wait was pending during the second takeover").isTrue(),
                () -> assertThat(waiter).failsWithin(DEADLINE).withThrowableThat().havingRootCause().withMessage("the second takeover's read fails")
        );
    }

    @Test
    void the_handle_of_a_resume_that_ran_a_replay_follows_a_takeover() {
        // Given the handle of a resume of a replay, which went live
        Sinks.Empty<Void> replayReads = reader.blockReads();
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty());
        catchup.pauseSubscription(ID);
        Subscription resumed = catchup.resumeSubscription(ID);
        letTheReplayRun(replayReads);
        resumed.waitUntilStarted().block(DEADLINE);

        // When the wrapped model loses the live start
        Sinks.Empty<Void> reads = loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = resumed.waitUntilStarted().toFuture();
        boolean pendingDuringTheTakeover = !waiter.isDone();
        letTheReplayRun(reads);

        // Then
        assertAll(
                () -> assertThat(pendingDuringTheTakeover).as("whether the wait was pending during the takeover").isTrue(),
                () -> assertThat(waiter).succeedsWithin(DEADLINE)
        );
    }

    @Test
    void a_wait_fails_when_pausing_the_subscription_that_went_live_as_asked_for_during_the_replay_throws() {
        // Given a pause asked for during a replay with no event to hold, and a wrapped model that refuses to pause
        reader.nextReadHasNoEvents();
        Sinks.Empty<Void> reads = reader.blockReads();
        Subscription subscription = catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.empty());
        catchup.pauseSubscription(ID);
        wrapped.pauseThrows = new IllegalStateException("the wrapped pause throws");

        // When
        letTheReplayRun(reads);
        Throwable started = catchThrowable(() -> subscription.waitUntilStarted().block(DEADLINE));

        // Then
        assertAll(
                () -> assertThat(started).as("what the wait throws").isSameAs(wrapped.pauseThrows),
                () -> assertThat(wrapped.pausesThatThrew).as("how many pauses the wrapped model refused").hasValue(1),
                () -> assertThat(wrapped.heldIds()).as("the ids the wrapped model holds").contains(ID)
        );
    }

    @Test
    void a_wait_fails_when_the_model_is_shut_down_while_the_takeover_is_in_flight() {
        // Given a subscription whose start completed, and a takeover in flight
        Subscription subscription = subscribeAndHandOver();
        subscription.waitUntilStarted().block(DEADLINE);
        loseTheLiveStartWithReadsBlocked();
        CompletableFuture<Void> waiter = subscription.waitUntilStarted().toFuture();

        // When
        catchup.shutdown();

        // Then
        assertThat(waiter).failsWithin(DEADLINE).withThrowableThat().havingRootCause().isInstanceOf(SubscriptionModelShutdownException.class);
    }

    private Subscription subscribeAndHandOver() {
        Subscription subscription = catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.empty());
        awaitNoReplayInFlight(catchup);
        return subscription;
    }

    // Returns what lets the takeover replay read again
    private Sinks.Empty<Void> loseTheLiveStartWithReadsBlocked() {
        Sinks.Empty<Void> reads = reader.blockReads();
        wrapped.losesTheHistoryFrom(ID, wrapped.positionOf(ID));
        assertThat(catchup.isCatchingUp(ID)).as("whether a takeover replay is registered").isTrue();
        return reads;
    }

    private void letTheReplayRun(Sinks.Empty<Void> reads) {
        reader.readsAgain();
        reads.tryEmitEmpty();
        awaitNoReplayInFlight(catchup);
    }

    // Reports each start when the test says so, if reportsStartsLate, and can refuse a pause
    private static final class StartReportingModel extends IntrospectableLosingLiveStartModel {
        volatile boolean reportsStartsLate;
        volatile @Nullable RuntimeException pauseThrows;
        final AtomicInteger pausesThatThrew = new AtomicInteger();
        // One for each time the model opened a subscription, in order
        final List<Sinks.Empty<Void>> starts = new CopyOnWriteArrayList<>();

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            return reportingItsStart(super.subscribe(subscriptionId, filter, startAt, action));
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return reportingItsStart(super.resumeSubscription(subscriptionId, startAt));
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            RuntimeException failure = pauseThrows;
            if (failure != null) {
                pausesThatThrew.incrementAndGet();
                throw failure;
            }
            super.pauseSubscription(subscriptionId);
        }

        void reportStarted(int open) {
            starts.get(open).tryEmitEmpty();
        }

        void reportStartFailed(int open, RuntimeException failure) {
            starts.get(open).tryEmitError(failure);
        }

        private Subscription reportingItsStart(Subscription subscription) {
            Sinks.Empty<Void> started = Sinks.empty();
            starts.add(started);
            if (!reportsStartsLate) {
                started.tryEmitEmpty();
            }
            return new Subscription() {
                @Override
                public String id() {
                    return subscription.id();
                }

                @Override
                public Mono<Void> waitUntilStarted() {
                    return started.asMono();
                }
            };
        }
    }
}
