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
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.reactor.RepositionableSubscriptions;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.RunBoundHistoryLossListener;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("ReactorCatchupCrossRouteStart")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupCrossRouteStartTest {

    private static final String AGNOSTIC = "agnostic-routed";
    private static final String STREAM = "stream-routed";

    private final RunningSubscriptionModel wrapped = new RunningSubscriptionModel();
    private final OneEventReader reader = new OneEventReader();
    private final ReactorCatchupSubscriptionModel catchup = new ReactorCatchupSubscriptionModel(wrapped, reader, Filter.all());

    @Test
    void an_agnostic_report_whose_run_the_stream_routes_start_replaced_takes_nothing_over_when_both_report_and_commit_come_during_that_start() {
        // Given
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        Run run = new Run();
        HistoryLossHandling.TakeOver[] takeOver = new HistoryLossHandling.TakeOver[1];
        wrapped.beforeTheNextStart = () -> {
            takeOver[0] = report(AGNOSTIC, run);
            wrapped.pauseSubscription(AGNOSTIC);
            run.open = false;
        };
        wrapped.afterTheNextStart = () -> takeOver[0].afterPause().run();
        Sinks.Empty<Void> reads = reader.blockReads();
        int readsBeforeTheStart = reader.reads.get();

        // When
        catchup.start(true);

        // Then
        assertNothingTakenOver(AGNOSTIC, readsBeforeTheStart);
        reads.tryEmitEmpty();
    }

    @Test
    void an_agnostic_proposal_held_before_the_start_takes_nothing_over_when_the_stream_routes_start_replaces_its_run_and_the_commit_comes_during_it() {
        // Given
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(AGNOSTIC, run);
        wrapped.beforeTheNextStart = () -> {
            wrapped.pauseSubscription(AGNOSTIC);
            run.open = false;
        };
        wrapped.afterTheNextStart = () -> takeOver.afterPause().run();
        Sinks.Empty<Void> reads = reader.blockReads();
        int readsBeforeTheStart = reader.reads.get();

        // When
        catchup.start(true);

        // Then
        assertNothingTakenOver(AGNOSTIC, readsBeforeTheStart);
        reads.tryEmitEmpty();
    }

    @Test
    void a_stream_report_whose_run_the_agnostic_routes_start_replaced_takes_nothing_over_when_report_and_commit_come_after_the_stream_routes_own_start() {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        Run run = new Run();
        HistoryLossHandling.TakeOver[] takeOver = new HistoryLossHandling.TakeOver[1];
        wrapped.beforeTheNextStart = () -> {
            wrapped.beforeTheNextStart = () -> {
                takeOver[0] = report(STREAM, run);
                wrapped.pauseSubscription(STREAM);
                run.open = false;
            };
            wrapped.afterTheNextStart = () -> takeOver[0].afterPause().run();
        };
        Sinks.Empty<Void> reads = reader.blockReads();
        int readsBeforeTheStart = reader.reads.get();

        // When
        catchup.start(true);

        // Then
        assertThat(takeOver[0]).as("the report during the agnostic route's wrapped start").isNotNull();
        assertNothingTakenOver(STREAM, readsBeforeTheStart);
        reads.tryEmitEmpty();
    }

    @Test
    void a_stream_report_whose_run_the_stream_routes_own_start_replaced_takes_nothing_over() {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        Run run = new Run();
        HistoryLossHandling.TakeOver[] takeOver = new HistoryLossHandling.TakeOver[1];
        wrapped.beforeTheNextStart = () -> {
            takeOver[0] = report(STREAM, run);
            wrapped.pauseSubscription(STREAM);
            run.open = false;
        };
        wrapped.afterTheNextStart = () -> takeOver[0].afterPause().run();
        Sinks.Empty<Void> reads = reader.blockReads();
        int readsBeforeTheStart = reader.reads.get();

        // When
        catchup.start(true);

        // Then
        assertNothingTakenOver(STREAM, readsBeforeTheStart);
        reads.tryEmitEmpty();
    }

    @Test
    void an_agnostic_takeover_committed_after_every_wrapped_start_returned_applies_at_once_while_the_stream_routes_takeover_launch_holds_the_start() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        Sinks.Empty<Void> reads = reader.blockReads();
        HeldThread launch = reader.blockTheNextCallingThread();
        wrapped.beforeTheNextStart = () -> wrapped.afterTheNextStart = () -> report(STREAM, new Run()).afterPause().run();
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> {
            try {
                catchup.start(true);
            } catch (Throwable e) {
                startFailure.set(e);
            }
        });
        starting.start();
        boolean startHeldInTheStreamLaunch = launch.entered().await(10, TimeUnit.SECONDS);
        boolean streamCatchingUp = catchup.isCatchingUp(STREAM);

        // When
        report(AGNOSTIC, new Run()).afterPause().run();
        boolean agnosticCatchingUp = catchup.isCatchingUp(AGNOSTIC);

        launch.released().countDown();
        starting.join(TimeUnit.SECONDS.toMillis(10));
        reads.tryEmitEmpty();

        // Then
        assertAll(
                () -> assertThat(startHeldInTheStreamLaunch).as("whether a read held the start").isTrue(),
                () -> assertThat(streamCatchingUp).as("whether the stream takeover replay is in flight while the start is held").isTrue(),
                () -> assertThat(agnosticCatchingUp).as("whether the agnostic takeover replay is in flight while the start is held").isTrue(),
                () -> assertThat(starting.isAlive()).as("whether the start is still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("what the start threw").isNull());
    }

    @Test
    void an_agnostic_takeover_reported_and_committed_during_the_last_wrapped_start_applies_while_the_stream_routes_takeover_launch_holds_the_start() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        Sinks.Empty<Void> reads = reader.blockReads();
        HeldThread launch = reader.blockTheNextCallingThread();
        wrapped.beforeTheNextStart = () -> wrapped.afterTheNextStart = () -> {
            report(STREAM, new Run()).afterPause().run();
            report(AGNOSTIC, new Run()).afterPause().run();
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> {
            try {
                catchup.start(true);
            } catch (Throwable e) {
                startFailure.set(e);
            }
        });
        boolean startHeldInALaunch;
        boolean agnosticCatchingUp;

        // When
        try {
            starting.start();
            startHeldInALaunch = launch.entered().await(10, TimeUnit.SECONDS);
            agnosticCatchingUp = catchup.isCatchingUp(AGNOSTIC);
        } finally {
            launch.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            reads.tryEmitEmpty();
        }

        // Then
        assertAll(
                () -> assertThat(startHeldInALaunch).as("whether a read held the start").isTrue(),
                () -> assertThat(agnosticCatchingUp).as("whether the agnostic takeover replay is in flight while the start is held").isTrue(),
                () -> assertThat(starting.isAlive()).as("whether the start is still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("what the start threw").isNull());
    }

    @Test
    void an_agnostic_takeover_reported_during_the_last_wrapped_start_and_committed_while_the_stream_routes_takeover_launch_holds_the_start_applies_at_once() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        Sinks.Empty<Void> reads = reader.blockReads();
        HeldThread launch = reader.blockTheNextCallingThread();
        AtomicReference<HistoryLossHandling.@Nullable TakeOver> agnosticTakeOver = new AtomicReference<>();
        wrapped.beforeTheNextStart = () -> wrapped.afterTheNextStart = () -> {
            report(STREAM, new Run()).afterPause().run();
            agnosticTakeOver.set(report(AGNOSTIC, new Run()));
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> {
            try {
                catchup.start(true);
            } catch (Throwable e) {
                startFailure.set(e);
            }
        });
        boolean startHeldInTheStreamLaunch;
        boolean agnosticReportedDuringTheStart;
        boolean agnosticCatchingUp;

        // When
        try {
            starting.start();
            startHeldInTheStreamLaunch = launch.entered().await(10, TimeUnit.SECONDS);
            HistoryLossHandling.@Nullable TakeOver takeOver = agnosticTakeOver.get();
            agnosticReportedDuringTheStart = takeOver != null;
            if (takeOver != null) {
                takeOver.afterPause().run();
            }
            agnosticCatchingUp = catchup.isCatchingUp(AGNOSTIC);
        } finally {
            launch.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            reads.tryEmitEmpty();
        }

        // Then
        assertAll(
                () -> assertThat(startHeldInTheStreamLaunch).as("whether a read held the start").isTrue(),
                () -> assertThat(agnosticReportedDuringTheStart).as("whether the agnostic loss was reported during the start").isTrue(),
                () -> assertThat(agnosticCatchingUp).as("whether the agnostic takeover replay is in flight while the start is held").isTrue(),
                () -> assertThat(starting.isAlive()).as("whether the start is still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("what the start threw").isNull());
    }

    @Test
    void a_start_that_fails_in_the_stream_routes_wrapped_start_keeps_the_pause_asked_for_an_agnostic_takeover_waiting_for_its_commit() {
        // Given
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(AGNOSTIC, run);
        wrapped.pauseSubscription(AGNOSTIC);
        catchup.pauseSubscription(AGNOSTIC);
        wrapped.beforeTheNextStart = () -> {
            throw new IllegalStateException("start failed");
        };
        Throwable startFailure = catchThrowable(() -> catchup.start(true));

        // When
        takeOver.afterPause().run();

        // Then
        assertAll(
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isCatchingUp(AGNOSTIC)).as("whether the takeover replay is still in flight").isFalse(),
                () -> assertThat(wrapped.resumedAt).as("where the takeover replay handed over").isNotEmpty(),
                () -> assertThat(wrapped.isPaused(AGNOSTIC)).as("whether the wrapped model holds the subscription paused").isTrue());
    }

    @Test
    void a_pause_asked_for_an_agnostic_takeover_waiting_for_its_commit_holds_the_takeover_replay() {
        // Given
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        HistoryLossHandling.TakeOver takeOver = report(AGNOSTIC, new Run());
        wrapped.pauseSubscription(AGNOSTIC);
        catchup.pauseSubscription(AGNOSTIC);

        // When
        takeOver.afterPause().run();

        // Then
        assertAll(
                () -> assertThat(catchup.isCatchingUp(AGNOSTIC)).as("whether the takeover replay is still in flight").isFalse(),
                () -> assertThat(wrapped.resumedAt).as("where the takeover replay handed over").isNotEmpty(),
                () -> assertThat(wrapped.isPaused(AGNOSTIC)).as("whether the wrapped model holds the subscription paused").isTrue());
    }

    @Test
    void a_pause_asked_for_during_a_replay_that_hands_over_during_a_start_that_fails_holds_the_takeover_proposed_during_that_start_paused() {
        // Given
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        boolean pausedDuringTheReplay = catchup.isPaused(STREAM);
        AtomicBoolean handedOverUnpausedDuringTheStart = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            handedOverUnpausedDuringTheStart.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            Run run = new Run();
            HistoryLossHandling.TakeOver takeOver = report(STREAM, run);
            wrapped.pauseSubscription(STREAM);
            run.open = false;
            takeOver.afterPause().run();
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        CallerView seen = resumeOnceTheTakeoverIsDecided(STREAM);

        // Then
        assertAll(
                () -> assertThat(pausedDuringTheReplay).as("whether the pause during the replay held the subscription paused").isTrue(),
                () -> assertThat(handedOverUnpausedDuringTheStart).as("whether the replay handed over unpaused during the start").isTrue());
        assertPausedUntilTheResume(startFailure, seen);
    }

    @Test
    void a_pause_the_wrapped_model_refused_for_a_proposed_takeover_holds_that_takeover_paused_when_it_is_committed_during_a_start_that_fails() {
        // Given
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        HistoryLossHandling.TakeOver takeOver = report(STREAM, new Run());
        wrapped.pauseSubscription(STREAM);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(STREAM));
        AtomicBoolean commitWaitedForTheStart = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            takeOver.afterPause().run();
            commitWaitedForTheStart.set(!catchup.isCatchingUp(STREAM) && wrapped.resumedAt.isEmpty());
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        CallerView seen = resumeOnceTheTakeoverIsDecided(STREAM);

        // Then
        assertAll(
                () -> assertThat(pause).as("what the pause refused by the wrapped model threw").isNull(),
                () -> assertThat(commitWaitedForTheStart).as("whether the commit during the start waited for its end").isTrue());
        assertPausedUntilTheResume(startFailure, seen);
    }

    @Test
    void a_pause_the_wrapped_model_refused_for_a_proposed_takeover_holds_that_takeover_paused_when_it_is_committed_after_a_start_that_failed() {
        // Given
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        HistoryLossHandling.TakeOver takeOver = report(STREAM, new Run());
        wrapped.pauseSubscription(STREAM);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(STREAM));
        wrapped.beforeTheNextStart = () -> {
            throw new IllegalStateException("start failed");
        };
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        boolean takenOverBeforeTheCommit = catchup.isCatchingUp(STREAM) || !wrapped.resumedAt.isEmpty();

        // When
        takeOver.afterPause().run();
        CallerView seen = resumeOnceTheTakeoverIsDecided(STREAM);

        // Then
        assertAll(
                () -> assertThat(pause).as("what the pause refused by the wrapped model threw").isNull(),
                () -> assertThat(takenOverBeforeTheCommit).as("whether anything was taken over before the commit").isFalse());
        assertPausedUntilTheResume(startFailure, seen);
    }

    @Test
    void a_subscription_subscribed_under_the_id_of_a_paused_replay_cancelled_during_a_start_that_fails_keeps_running() {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        AtomicBoolean firstHandedOverUnpaused = new AtomicBoolean();
        AtomicBoolean secondHandedOverRunning = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            firstHandedOverUnpaused.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            catchup.cancelSubscription(STREAM).block(Duration.ofSeconds(10));
            Subscription second = catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
            second.waitUntilStarted().block(Duration.ofSeconds(10));
            secondHandedOverRunning.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));

        // Then
        assertAll(
                () -> assertThat(firstHandedOverUnpaused).as("whether the first replay handed over unpaused during the start").isTrue(),
                () -> assertThat(secondHandedOverRunning).as("whether the second subscription handed over running during the start").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the second subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the second subscription runs after the start failed").isTrue());
    }

    @Test
    void a_subscription_resumed_after_a_pause_its_replay_applied_on_handing_over_during_a_start_that_fails_keeps_running() {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        AtomicReference<@Nullable Throwable> pauseDuringTheStart = new AtomicReference<>();
        AtomicBoolean handedOverPaused = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> resumeDuringTheStart = new AtomicReference<>();
        AtomicBoolean runningAfterTheResume = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            pauseDuringTheStart.set(catchThrowable(() -> catchup.pauseSubscription(STREAM)));
            reads.tryEmitEmpty();
            handedOverPaused.set(!catchup.isCatchingUp(STREAM) && wrapped.isPaused(STREAM));
            resumeDuringTheStart.set(catchThrowable(() -> catchup.resumeSubscription(STREAM)));
            runningAfterTheResume.set(wrapped.isRunning(STREAM));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));

        // Then
        assertAll(
                () -> assertThat(pauseDuringTheStart.get()).as("what the pause during the start threw").isNull(),
                () -> assertThat(handedOverPaused).as("whether the replay handed over paused during the start").isTrue(),
                () -> assertThat(resumeDuringTheStart.get()).as("what the resume during the start threw").isNull(),
                () -> assertThat(runningAfterTheResume).as("whether the subscription ran after the resume during the start").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isTrue());
    }

    @Test
    void a_subscription_the_wrapped_model_paused_after_its_replay_handed_over_during_a_start_that_fails_keeps_running_once_resumed_during_that_start() {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        AtomicBoolean handedOverRunning = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> resumeDuringTheStart = new AtomicReference<>();
        AtomicBoolean runningAfterTheResume = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            handedOverRunning.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            wrapped.pauseSubscription(STREAM);
            resumeDuringTheStart.set(catchThrowable(() -> catchup.resumeSubscription(STREAM)));
            runningAfterTheResume.set(wrapped.isRunning(STREAM));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));

        // Then
        assertAll(
                () -> assertThat(handedOverRunning).as("whether the replay handed over running during the start").isTrue(),
                () -> assertThat(resumeDuringTheStart.get()).as("what the resume during the start threw").isNull(),
                () -> assertThat(runningAfterTheResume).as("whether the subscription ran after the resume during the start").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isTrue());
    }

    @Test
    void a_subscription_subscribed_under_the_id_of_a_replay_cancelled_while_a_start_that_failed_pauses_that_replay_again_keeps_running() throws InterruptedException {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        HeldThread pauseAgain = wrapped.holdTheNextPause();
        AtomicBoolean firstHandedOverRunning = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            firstHandedOverRunning.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            throw new IllegalStateException("start failed");
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> startFailure.set(catchThrowable(() -> catchup.start(true))));
        AtomicReference<@Nullable Throwable> resubscribeFailure = new AtomicReference<>();
        Thread resubscribing = new Thread(() -> resubscribeFailure.set(catchThrowable(() -> {
            catchup.cancelSubscription(STREAM).block(Duration.ofSeconds(10));
            catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty())
                    .waitUntilStarted().block(Duration.ofSeconds(10));
        })));
        boolean pauseAgainHeld;

        // When
        try {
            starting.start();
            pauseAgainHeld = pauseAgain.entered().await(10, TimeUnit.SECONDS);
            resubscribing.start();
            awaitEndOrWaitOnALockOf(resubscribing, starting);
        } finally {
            pauseAgain.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            resubscribing.join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        assertAll(
                () -> assertThat(firstHandedOverRunning).as("whether the first replay handed over running during the start").isTrue(),
                () -> assertThat(pauseAgainHeld).as("whether the start that failed paused the subscription again").isTrue(),
                () -> assertThat(startFailure.get()).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(resubscribeFailure.get()).as("what the cancel and the subscribe threw").isNull(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the second subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the second subscription runs after the start failed").isTrue());
    }

    @Test
    void a_subscription_subscribed_under_the_id_of_a_replay_that_handed_over_paused_while_a_start_that_fails_waited_to_clear_its_pause_keeps_running() throws Exception {
        // Given
        GatedMap<String, Object> owned = gateTheOwnersOfTheStreamRoute();
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        HeldThread pauseOnHandingOver = wrapped.holdTheNextPause();
        Thread handingOver = new Thread(reads::tryEmitEmpty);
        wrapped.beforeTheNextStart = () -> {
            throw new IllegalStateException("start failed");
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> startFailure.set(catchThrowable(() -> catchup.start(true))));
        AtomicReference<@Nullable Throwable> resubscribeFailure = new AtomicReference<>();
        Thread resubscribing = new Thread(() -> resubscribeFailure.set(catchThrowable(() -> {
            catchup.cancelSubscription(STREAM).block(Duration.ofSeconds(10));
            catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty())
                    .waitUntilStarted().block(Duration.ofSeconds(10));
        })));
        boolean handOverHeldInItsPause;
        boolean startWaitedForTheReplaysState;
        boolean firstHandedOverPaused = false;
        @Nullable HeldThread ownerRead = null;

        // When
        try {
            handingOver.start();
            handOverHeldInItsPause = pauseOnHandingOver.entered().await(10, TimeUnit.SECONDS);
            Object stateOfTheFirstReplay = catchingUpStateOf(STREAM);
            starting.start();
            startWaitedForTheReplaysState = awaitBlockedOnACatchupStateOf(starting, handingOver);
            if (startWaitedForTheReplaysState) {
                ownerRead = owned.holdTheNextGetOf(starting, stateOfTheFirstReplay);
                pauseOnHandingOver.released().countDown();
                awaitEnteredOrEnd(ownerRead, starting);
                firstHandedOverPaused = !catchup.isCatchingUp(STREAM) && wrapped.isPaused(STREAM);
                resubscribing.start();
                awaitEndOrWaitOnALockOf(resubscribing, starting);
            }
        } finally {
            pauseOnHandingOver.released().countDown();
            if (ownerRead != null) {
                ownerRead.released().countDown();
            }
            starting.join(TimeUnit.SECONDS.toMillis(10));
            resubscribing.join(TimeUnit.SECONDS.toMillis(10));
            handingOver.join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        boolean heldInItsPause = handOverHeldInItsPause;
        boolean waitedForTheState = startWaitedForTheReplaysState;
        boolean handedOverPaused = firstHandedOverPaused;
        assertAll(
                () -> assertThat(heldInItsPause).as("whether the first replay's handover was held in its pause").isTrue(),
                () -> assertThat(waitedForTheState).as("whether the start waited for the first replay's state").isTrue(),
                () -> assertThat(handedOverPaused).as("whether the first replay handed over paused").isTrue(),
                () -> assertThat(resubscribeFailure.get()).as("what the cancel and the subscribe threw").isNull(),
                () -> assertThat(startFailure.get()).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the second subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the second subscription runs after the start failed").isTrue());
    }

    @Test
    void a_proposed_takeover_resumed_while_a_start_that_fails_drops_its_pause_keeps_running() throws Exception {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        catchup.stop();
        report(STREAM, new Run());
        catchup.pauseSubscription(STREAM);
        SubscriptionModel streamRoute = streamRoute();
        HeldThread resumeBeforeItsIdLock = wrapped.holdTheNextIsPaused();
        HeldThread pauseAgain = wrapped.holdTheNextPause();
        HeldThread resumeStartingTheModel = HeldThread.notEntered();
        wrapped.beforeTheNextStart = () -> {
            wrapped.beforeTheNextStart = resumeStartingTheModel::hold;
            resumeBeforeItsIdLock.released().countDown();
            throw new IllegalStateException("start failed");
        };
        AtomicReference<@Nullable Throwable> resumeFailure = new AtomicReference<>();
        Thread resuming = new Thread(() -> resumeFailure.set(catchThrowable(() -> streamRoute.resumeSubscription(STREAM))));
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> startFailure.set(catchThrowable(() -> catchup.start(true))));
        boolean resumeHeld;
        boolean pauseAgainHeld;
        boolean resumeHeldStartingTheModel;

        // When
        try {
            resuming.start();
            resumeHeld = resumeBeforeItsIdLock.entered().await(10, TimeUnit.SECONDS);
            starting.start();
            pauseAgainHeld = pauseAgain.entered().await(10, TimeUnit.SECONDS);
            resumeHeldStartingTheModel = resumeStartingTheModel.entered().await(10, TimeUnit.SECONDS);
            resumeStartingTheModel.released().countDown();
            awaitEndOrWaitOnALockOf(resuming, starting);
        } finally {
            resumeBeforeItsIdLock.released().countDown();
            resumeStartingTheModel.released().countDown();
            pauseAgain.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            resuming.join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        assertAll(
                () -> assertThat(resumeHeld).as("whether the resume was held before the lock of the id").isTrue(),
                () -> assertThat(pauseAgainHeld).as("whether the start that failed paused the subscription again").isTrue(),
                () -> assertThat(resumeHeldStartingTheModel).as("whether the resume was held starting the model while the start paused the subscription again").isTrue(),
                () -> assertThat(startFailure.get()).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(resumeFailure.get()).as("what the resume threw").isNull(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isTrue());
    }

    @Test
    void a_replay_that_handed_over_during_a_start_that_fails_keeps_running_when_a_resume_is_on_its_way_to_the_wrapped_model() throws InterruptedException {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        HeldThread resumeReturn = wrapped.holdTheNextResumeReturn();
        AtomicReference<@Nullable Throwable> resumeFailure = new AtomicReference<>();
        Thread resuming = new Thread(() -> resumeFailure.set(catchThrowable(() -> catchup.resumeSubscription(STREAM))));
        AtomicBoolean handedOverRunning = new AtomicBoolean();
        AtomicBoolean resumeHeldReturning = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            handedOverRunning.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            wrapped.pauseSubscription(STREAM);
            resuming.start();
            try {
                resumeHeldReturning.set(resumeReturn.entered().await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("start failed");
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> startFailure.set(catchThrowable(() -> catchup.start(true))));
        boolean startEnded;

        // When
        try {
            starting.start();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            startEnded = !starting.isAlive();
        } finally {
            resumeReturn.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            resuming.join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        assertAll(
                () -> assertThat(handedOverRunning).as("whether the replay handed over running during the start").isTrue(),
                () -> assertThat(resumeHeldReturning).as("whether the resume was held returning from the wrapped model during the start").isTrue(),
                () -> assertThat(startEnded).as("whether the start ended while the resume was on its way to the wrapped model").isTrue(),
                () -> assertThat(startFailure.get()).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(resumeFailure.get()).as("what the resume threw").isNull(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isTrue());
    }

    @Test
    void a_paused_replay_whose_resume_was_refused_during_a_start_that_fails_stays_paused_once_it_handed_over_during_that_start() {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        AtomicReference<@Nullable Throwable> resumeDuringTheStart = new AtomicReference<>();
        AtomicBoolean handedOverRunning = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            resumeDuringTheStart.set(catchThrowable(() -> catchup.resumeSubscription(STREAM)));
            reads.tryEmitEmpty();
            handedOverRunning.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));

        // Then
        assertAll(
                () -> assertThat(resumeDuringTheStart.get()).as("what the resume during the start threw").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(handedOverRunning).as("whether the replay handed over running during the start").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isTrue(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isFalse());
    }

    @Test
    void a_paused_replay_that_handed_over_during_a_start_that_fails_stays_paused_when_a_resume_under_way_in_the_wrapped_model_is_refused_as_already_running() throws InterruptedException {
        // Given
        wrapped.refusesToResumeWhatItRuns = true;
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        HeldThread resumeInTheWrappedModel = wrapped.holdTheNextResume();
        AtomicReference<@Nullable Throwable> resumeFailure = new AtomicReference<>();
        Thread resuming = new Thread(() -> resumeFailure.set(catchThrowable(() -> catchup.resumeSubscription(STREAM))));
        AtomicBoolean handedOverRunning = new AtomicBoolean();
        AtomicBoolean resumeHeldInTheWrappedModel = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            handedOverRunning.set(!catchup.isCatchingUp(STREAM) && wrapped.isRunning(STREAM));
            resuming.start();
            try {
                resumeHeldInTheWrappedModel.set(resumeInTheWrappedModel.entered().await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("start failed");
        };
        Throwable startFailure = catchThrowable(() -> catchup.start(true));

        // When
        resumeInTheWrappedModel.released().countDown();
        resuming.join(TimeUnit.SECONDS.toMillis(10));

        // Then
        assertAll(
                () -> assertThat(handedOverRunning).as("whether the replay handed over running during the start").isTrue(),
                () -> assertThat(resumeHeldInTheWrappedModel).as("whether the resume reached the wrapped model during the start").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(resuming.isAlive()).as("whether the resume is still under way").isFalse(),
                () -> assertThat(resumeFailure.get()).as("what the resume threw").isInstanceOf(SubscriptionAlreadyRunningException.class));
        assertAll(
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the refused resume").isTrue(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the refused resume").isFalse());
    }

    @Test
    void a_subscription_that_a_later_start_resumed_keeps_running_when_a_resume_under_way_from_an_earlier_failed_start_is_refused_as_already_running() throws InterruptedException {
        // Given
        wrapped.refusesToResumeWhatItRuns = true;
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        HeldThread resumeInTheWrappedModel = wrapped.holdTheNextResume();
        AtomicReference<@Nullable Throwable> resumeFailure = new AtomicReference<>();
        Thread resuming = new Thread(() -> resumeFailure.set(catchThrowable(() -> catchup.resumeSubscription(STREAM))));
        AtomicBoolean resumeHeldInTheWrappedModel = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            resuming.start();
            try {
                resumeHeldInTheWrappedModel.set(resumeInTheWrappedModel.entered().await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("start failed");
        };
        Throwable failedStart = catchThrowable(() -> catchup.start(true));
        Throwable laterStart = catchThrowable(() -> catchup.start(true));
        boolean runningAfterTheLaterStart = catchup.isRunning(STREAM);

        // When
        resumeInTheWrappedModel.released().countDown();
        resuming.join(TimeUnit.SECONDS.toMillis(10));

        // Then
        assertAll(
                () -> assertThat(runningAfterTheLaterStart).as("whether the subscription ran after the later start").isTrue(),
                () -> assertThat(resumeHeldInTheWrappedModel).as("whether the resume reached the wrapped model during the failed start").isTrue(),
                () -> assertThat(failedStart).as("what the failed start threw").hasMessage("start failed"),
                () -> assertThat(laterStart).as("what the later start threw").isNull(),
                () -> assertThat(resuming.isAlive()).as("whether the resume is still under way").isFalse(),
                () -> assertThat(resumeFailure.get()).as("what the resume threw").isInstanceOf(SubscriptionAlreadyRunningException.class));
        assertAll(
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the refused resume").isTrue(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the refused resume").isFalse());
    }

    @Test
    void a_subscription_that_a_later_start_resumed_keeps_running_when_a_resume_from_an_earlier_failed_start_is_refused_as_already_running_and_ends_before_that_start_returns() throws InterruptedException {
        // Given
        wrapped.refusesToResumeWhatItRuns = true;
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        report(AGNOSTIC, new Run());
        wrapped.pauseSubscription(AGNOSTIC);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(AGNOSTIC));
        HeldThread resumeInTheWrappedModel = wrapped.holdTheNextResume();
        AtomicReference<@Nullable Throwable> resumeFailure = new AtomicReference<>();
        Thread resuming = new Thread(() -> resumeFailure.set(catchThrowable(() -> catchup.resumeSubscription(AGNOSTIC))));
        AtomicBoolean resumeHeldInTheWrappedModel = new AtomicBoolean();
        // The wrapped start of the agnostic route throws, since that route clears the pause of the agnostic id. It is the
        // last route to start, so no later wrapped start reopens the id.
        wrapped.beforeTheNextStart = () -> wrapped.beforeTheNextStart = () -> {
            resuming.start();
            try {
                resumeHeldInTheWrappedModel.set(resumeInTheWrappedModel.entered().await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("start failed");
        };
        Throwable failedStart = catchThrowable(() -> catchup.start(true));
        HeldThread insideTheLaterStart = HeldThread.notEntered();
        wrapped.afterTheNextStart = () -> wrapped.afterTheNextStart = () -> {
            insideTheLaterStart.entered().countDown();
            try {
                insideTheLaterStart.released().await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        AtomicReference<@Nullable Throwable> laterStartFailure = new AtomicReference<>();
        Thread laterStarting = new Thread(() -> laterStartFailure.set(catchThrowable(() -> catchup.start(true))));
        laterStarting.start();
        boolean laterStartHeldInTheWrappedModel = insideTheLaterStart.entered().await(10, TimeUnit.SECONDS);

        // When
        resumeInTheWrappedModel.released().countDown();
        resuming.join(TimeUnit.SECONDS.toMillis(10));
        boolean resumeEndedBeforeTheLaterStartReturned = !resuming.isAlive() && laterStarting.isAlive();
        insideTheLaterStart.released().countDown();
        laterStarting.join(TimeUnit.SECONDS.toMillis(10));

        // Then
        assertAll(
                () -> assertThat(pause).as("what the pause asked for the proposed takeover threw").isNull(),
                () -> assertThat(resumeHeldInTheWrappedModel).as("whether the resume reached the wrapped model during the failed start").isTrue(),
                () -> assertThat(failedStart).as("what the failed start threw").hasMessage("start failed"),
                () -> assertThat(laterStartHeldInTheWrappedModel).as("whether the later start reached the wrapped start").isTrue(),
                () -> assertThat(resumeEndedBeforeTheLaterStartReturned).as("whether the resume ended while the later start was in the wrapped start").isTrue(),
                () -> assertThat(laterStarting.isAlive()).as("whether the later start is still under way").isFalse(),
                () -> assertThat(laterStartFailure.get()).as("what the later start threw").isNull(),
                () -> assertThat(resumeFailure.get()).as("what the resume threw").isInstanceOf(SubscriptionAlreadyRunningException.class));
        assertAll(
                () -> assertThat(catchup.isRunning(AGNOSTIC)).as("whether the subscription runs after the later start returned").isTrue(),
                () -> assertThat(catchup.isPaused(AGNOSTIC)).as("whether the subscription is paused after the later start returned").isFalse());
    }

    @Test
    void a_replay_that_a_later_start_resumed_hands_over_running_when_the_start_before_it_failed_while_the_later_start_waited_for_the_wrapped_start() throws InterruptedException {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        HeldThread laterStartInTheWrappedModel = HeldThread.notEntered();
        AtomicReference<@Nullable Throwable> laterStartFailure = new AtomicReference<>();
        Thread laterStarting = new Thread(() -> laterStartFailure.set(catchThrowable(() -> catchup.start(true))));
        // The later start scans the ids and waits for the wrapped start of the stream route, which then fails
        wrapped.beforeTheNextStart = () -> {
            Thread failing = Thread.currentThread();
            wrapped.beforeTheNextStart = laterStartInTheWrappedModel::hold;
            laterStarting.start();
            try {
                awaitEndOrWaitOnALockOf(laterStarting, failing);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("start failed");
        };
        Throwable failedStart = catchThrowable(() -> catchup.start(true));
        boolean laterStartHeldInTheWrappedModel = laterStartInTheWrappedModel.entered().await(10, TimeUnit.SECONDS);

        // When
        laterStartInTheWrappedModel.released().countDown();
        laterStarting.join(TimeUnit.SECONDS.toMillis(10));
        reads.tryEmitEmpty();

        // Then
        assertAll(
                () -> assertThat(failedStart).as("what the failed start threw").hasMessage("start failed"),
                () -> assertThat(laterStartHeldInTheWrappedModel).as("whether the later start reached the wrapped start").isTrue(),
                () -> assertThat(laterStarting.isAlive()).as("whether the later start is still under way").isFalse(),
                () -> assertThat(laterStartFailure.get()).as("what the later start threw").isNull(),
                () -> assertThat(catchup.isCatchingUp(STREAM)).as("whether the replay is still in flight").isFalse());
        assertAll(
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the replay handed over").isTrue(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the replay handed over").isFalse());
    }

    @Test
    void a_subscription_that_a_later_start_resumed_keeps_running_when_the_start_before_it_failed_and_its_pause_reaches_the_wrapped_model_after_the_later_start_reopened_the_id() throws InterruptedException {
        // Given
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        report(AGNOSTIC, new Run());
        wrapped.pauseSubscription(AGNOSTIC);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(AGNOSTIC));
        HeldThread pauseAgain = wrapped.holdTheNextPause();
        HeldThread laterStartInTheWrappedModel = HeldThread.notEntered();
        AtomicReference<@Nullable Throwable> laterStartFailure = new AtomicReference<>();
        Thread laterStarting = new Thread(() -> laterStartFailure.set(catchThrowable(() -> catchup.start(true))));
        // The wrapped start of the agnostic route, the last route to start, fails while the later start waits for it.
        // The later start is held in that route's wrapped start too, so no later wrapped start reopens the id.
        wrapped.beforeTheNextStart = () -> wrapped.beforeTheNextStart = () -> {
            Thread failing = Thread.currentThread();
            wrapped.beforeTheNextStart = () -> wrapped.beforeTheNextStart = laterStartInTheWrappedModel::hold;
            laterStarting.start();
            try {
                awaitEndOrWaitOnALockOf(laterStarting, failing);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            throw new IllegalStateException("start failed");
        };
        AtomicReference<@Nullable Throwable> failedStart = new AtomicReference<>();
        Thread failingStart = new Thread(() -> failedStart.set(catchThrowable(() -> catchup.start(true))));
        failingStart.start();
        awaitEnteredOrEnd(pauseAgain, failingStart);
        boolean laterStartHeldInTheWrappedModel = laterStartInTheWrappedModel.entered().await(10, TimeUnit.SECONDS);

        // When
        laterStartInTheWrappedModel.released().countDown();
        awaitEndOrWaitOnALockOf(laterStarting, failingStart);
        pauseAgain.released().countDown();
        failingStart.join(TimeUnit.SECONDS.toMillis(10));
        laterStarting.join(TimeUnit.SECONDS.toMillis(10));

        // Then
        assertAll(
                () -> assertThat(pause).as("what the pause asked for the proposed takeover threw").isNull(),
                () -> assertThat(failedStart.get()).as("what the failed start threw").hasMessage("start failed"),
                () -> assertThat(laterStartHeldInTheWrappedModel).as("whether the later start reached the wrapped start").isTrue(),
                () -> assertThat(failingStart.isAlive()).as("whether the failed start is still under way").isFalse(),
                () -> assertThat(laterStarting.isAlive()).as("whether the later start is still under way").isFalse(),
                () -> assertThat(laterStartFailure.get()).as("what the later start threw").isNull());
        assertAll(
                () -> assertThat(catchup.isRunning(AGNOSTIC)).as("whether the subscription runs after the later start returned").isTrue(),
                () -> assertThat(catchup.isPaused(AGNOSTIC)).as("whether the subscription is paused after the later start returned").isFalse());
    }

    private SubscriptionModel streamRoute() throws ReflectiveOperationException {
        Field route = ReactorCatchupSubscriptionModel.class.getDeclaredField("streamCatchupSubscriptionModel");
        route.setAccessible(true);
        return (SubscriptionModel) requireNonNull(route.get(catchup));
    }

    // Replaces the owners of the ids the stream route holds with a map that can hold a read, before anything is owned
    private GatedMap<String, Object> gateTheOwnersOfTheStreamRoute() throws ReflectiveOperationException {
        NamedCatchupSupport support = ((ReactorStreamCatchupSubscriptionModel) streamRoute()).namedSubscriptions;
        Field owned = NamedCatchupSupport.class.getDeclaredField("owned");
        owned.setAccessible(true);
        GatedMap<String, Object> gated = new GatedMap<>();
        owned.set(support, gated);
        return gated;
    }

    // The replay in flight that the stream route holds for id
    private Object catchingUpStateOf(String id) throws ReflectiveOperationException {
        NamedCatchupSupport support = ((ReactorStreamCatchupSubscriptionModel) streamRoute()).namedSubscriptions;
        Field catchingUp = NamedCatchupSupport.class.getDeclaredField("catchingUp");
        catchingUp.setAccessible(true);
        return requireNonNull(((Map<?, ?>) requireNonNull(catchingUp.get(support))).get(id), () -> "No replay of " + id + " is in flight");
    }

    // Returns once held was entered, thread ended, or after ten seconds
    private static void awaitEnteredOrEnd(HeldThread held, Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (held.entered().getCount() > 0 && thread.isAlive() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
    }

    // Returns once thread ended, waits for a lock that holder owns, or after five seconds
    private static void awaitEndOrWaitOnALockOf(Thread thread, Thread holder) throws InterruptedException {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.isAlive() && System.nanoTime() < deadline) {
            ThreadInfo info = threads.getThreadInfo(thread.getId());
            if (info != null && info.getLockOwnerId() == holder.getId()) {
                return;
            }
            Thread.sleep(5);
        }
    }

    // Whether thread came to wait for the monitor of a catch-up state that holder holds, within ten seconds
    private static boolean awaitBlockedOnACatchupStateOf(Thread thread, Thread holder) throws InterruptedException {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (thread.isAlive() && System.nanoTime() < deadline) {
            ThreadInfo info = threads.getThreadInfo(thread.getId());
            if (info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == holder.getId()
                    && info.getLockInfo() != null && info.getLockInfo().getClassName().endsWith("$CatchupState")) {
                return true;
            }
            Thread.sleep(5);
        }
        return false;
    }

    private void subscribeHandedOver(String id, SubscriptionFilter filter) {
        Subscription subscription = catchup.subscribe(id, filter, StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        StepVerifier.create(subscription.waitUntilStarted()).expectComplete().verify(Duration.ofSeconds(10));
        assertThat(wrapped.isRunning(id)).as("whether the replay handed %s over", id).isTrue();
    }

    private HistoryLossHandling.TakeOver report(String id, Run run) {
        wrapped.latestRuns.put(id, run);
        Checkpoint liveStart = wrapped.positionOf(id);
        for (RunBoundHistoryLossListener listener : wrapped.runBound) {
            if (listener.handleHistoryLoss(id, liveStart, run) instanceof HistoryLossHandling.TakeOver takeOver) {
                return takeOver;
            }
        }
        throw new AssertionError("No listener took over the loss of " + id + " at " + liveStart);
    }

    // What the caller sees of a subscription once its takeover was decided, and once the caller resumed it
    private record CallerView(boolean takenOver, boolean catchingUp, boolean paused, boolean running, @Nullable Throwable resumeFailure, boolean runningAfterTheResume) {
    }

    private CallerView resumeOnceTheTakeoverIsDecided(String id) {
        boolean takenOver = !wrapped.resumedAt.isEmpty();
        boolean catchingUp = catchup.isCatchingUp(id);
        boolean paused = catchup.isPaused(id);
        boolean running = catchup.isRunning(id);
        Throwable resumeFailure = catchThrowable(() -> catchup.resumeSubscription(id));
        return new CallerView(takenOver, catchingUp, paused, running, resumeFailure, catchup.isRunning(id));
    }

    private static void assertPausedUntilTheResume(Throwable startFailure, CallerView seen) {
        assertAll(
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(seen.takenOver()).as("whether the takeover replay handed over").isTrue(),
                () -> assertThat(seen.catchingUp()).as("whether the takeover replay was still in flight before the resume").isFalse(),
                () -> assertThat(seen.paused()).as("whether the subscription was paused before the resume").isTrue(),
                () -> assertThat(seen.running()).as("whether the subscription ran before the resume").isFalse(),
                () -> assertThat(seen.resumeFailure()).as("what the resume threw").isNull(),
                () -> assertThat(seen.runningAfterTheResume()).as("whether the subscription runs after the resume").isTrue());
    }

    private void assertNothingTakenOver(String id, int readsBeforeTheStart) {
        assertAll(
                () -> assertThat(catchup.isCatchingUp(id)).as("whether a replay of %s is in flight", id).isFalse(),
                () -> assertThat(reader.reads).as("the reads started since the start").hasValue(readsBeforeTheStart),
                () -> assertThat(wrapped.isRunning(id)).as("whether the wrapped model runs %s", id).isTrue(),
                () -> assertThat(wrapped.resumedAt).as("where a takeover replay handed over").isEmpty());
    }

    private static final class Run implements NativeRun {
        volatile boolean open = true;

        @Override
        public boolean isOpen() {
            return open;
        }
    }

    // Holds named subscriptions, keeps the run it opened last for each, and a start(true) resumes every paused one in a
    // new run. The hooks run once each, around the next wrapped start, and are cleared before they run.
    private static final class RunningSubscriptionModel implements CheckpointAwareSubscriptionModel, SubscriptionModel, HistoryLossReportingSubscriptions, RepositionableSubscriptions, NativeRuns {
        final Set<String> subscribed = ConcurrentHashMap.newKeySet();
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        final Map<String, Checkpoint> liveStarts = new ConcurrentHashMap<>();
        final Map<String, NativeRun> latestRuns = new ConcurrentHashMap<>();
        final List<RunBoundHistoryLossListener> runBound = new CopyOnWriteArrayList<>();
        final List<String> resumedAt = new CopyOnWriteArrayList<>();
        volatile Runnable beforeTheNextStart = () -> {
        };
        volatile Runnable afterTheNextStart = () -> {
        };
        // pauseSubscription(id) throws SubscriptionNotRunningException for a subscription it holds paused, as
        // ReactorMongoSubscriptionModel does
        volatile boolean refusesToPauseWhatItHoldsPaused;
        // resumeSubscription(id) throws SubscriptionAlreadyRunningException for a subscription it runs, as
        // ReactorMongoSubscriptionModel does
        volatile boolean refusesToResumeWhatItRuns;
        private final AtomicReference<@Nullable HeldThread> nextResumeHeld = new AtomicReference<>();
        private final AtomicReference<@Nullable HeldThread> nextPauseHeld = new AtomicReference<>();
        private final AtomicReference<@Nullable HeldThread> nextIsPausedHeld = new AtomicReference<>();
        private final AtomicReference<@Nullable HeldThread> nextResumeReturnHeld = new AtomicReference<>();

        // Holds the next resumeSubscription(id) once it resumed the subscription, before it returns
        HeldThread holdTheNextResumeReturn() {
            return HeldThread.holdTheNextCall(nextResumeReturnHeld);
        }

        // Holds the next resumeSubscription(id) before it reads anything
        HeldThread holdTheNextResume() {
            return HeldThread.holdTheNextCall(nextResumeHeld);
        }

        HeldThread holdTheNextPause() {
            return HeldThread.holdTheNextCall(nextPauseHeld);
        }

        HeldThread holdTheNextIsPaused() {
            return HeldThread.holdTheNextCall(nextIsPausedHeld);
        }

        Checkpoint positionOf(String id) {
            Checkpoint liveStart = liveStarts.get(id);
            if (liveStart == null) {
                throw new AssertionError("No live start was handed over for " + id);
            }
            return liveStart;
        }

        @Override
        public @Nullable NativeRun latestRun(String subscriptionId) {
            return latestRuns.get(subscriptionId);
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
            if (listener instanceof RunBoundHistoryLossListener listenerOfRuns) {
                runBound.add(listenerOfRuns);
            }
        }

        @Override
        public void removeHistoryLossListener(HistoryLossListener listener) {
            runBound.remove(listener);
        }

        @Override
        public Flux<CloudEvent> subscribeFailingIfStartLost(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Flux<CloudEvent> subscribeFailingOnHistoryLoss(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.just(new StringBasedCheckpoint("token"));
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return globalCheckpoint();
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            if (!(startAt instanceof StartAt.StartAtCheckpoint atCheckpoint)) {
                throw new AssertionError("Expected the replay to hand over at a checkpoint, but was " + startAt.getClass().getName() + ": " + startAt);
            }
            liveStarts.put(subscriptionId, atCheckpoint.checkpoint);
            subscribed.add(subscriptionId);
            latestRuns.put(subscriptionId, new Run());
            return handle(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            resumedAt.add(subscriptionId + "@" + startAt);
            return resumeSubscription(subscriptionId);
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            subscribed.remove(subscriptionId);
            paused.remove(subscriptionId);
            return Mono.empty();
        }

        @Override
        public void stop() {
            paused.addAll(subscribed);
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            Runnable before = beforeTheNextStart;
            Runnable after = afterTheNextStart;
            beforeTheNextStart = () -> {
            };
            afterTheNextStart = () -> {
            };
            before.run();
            if (resumeSubscriptionsAutomatically) {
                for (String id : paused) {
                    paused.remove(id);
                    latestRuns.put(id, new Run());
                }
            }
            after.run();
        }

        @Override
        public void shutdown() {
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return subscribed.contains(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            HeldThread.holdIfAsked(nextIsPausedHeld);
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            HeldThread.holdIfAsked(nextResumeHeld);
            if (!subscribed.contains(subscriptionId)) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            if (refusesToResumeWhatItRuns && !paused.contains(subscriptionId)) {
                throw new SubscriptionAlreadyRunningException(subscriptionId);
            }
            paused.remove(subscriptionId);
            latestRuns.put(subscriptionId, new Run());
            HeldThread.holdIfAsked(nextResumeReturnHeld);
            return handle(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            HeldThread.holdIfAsked(nextPauseHeld);
            if (!paused.add(subscriptionId) && refusesToPauseWhatItHoldsPaused) {
                throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
            }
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

    // Answers one event at position 1. Once blockReads() was called, each read counts and waits for the returned sink.
    // Once blockTheNextCallingThread() was called, the next read call holds the thread that makes it until the test
    // releases it.
    private static final class OneEventReader implements PositionOrderedReader, CatchupReads {
        final AtomicInteger reads = new AtomicInteger();
        private volatile Mono<Void> readsWaitFor = Mono.empty();
        private final AtomicReference<@Nullable HeldThread> nextCallHeld = new AtomicReference<>();

        Sinks.Empty<Void> blockReads() {
            Sinks.Empty<Void> held = Sinks.empty();
            readsWaitFor = held.asMono();
            return held;
        }

        HeldThread blockTheNextCallingThread() {
            return HeldThread.holdTheNextCall(nextCallHeld);
        }

        private void holdTheCallingThreadIfAsked() {
            HeldThread.holdIfAsked(nextCallHeld);
        }

        @Override
        public Mono<CatchupReadScope> openCatchupReadScope(@Nullable String notBefore) {
            return CatchupReads.unscoped(this).openCatchupReadScope(notBefore);
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            holdTheCallingThreadIfAsked();
            long from = range.afterPosition().orElse(0L) + 1;
            long to = Math.min(range.upToPosition().orElse(1L), 1L);
            Flux<CloudEvent> events = from > to ? Flux.empty() : Flux.just(CloudEventBuilder.v1().withId("e1").withSource(URI.create("urn:test")).withType("type").build());
            return readsWaitFor.thenMany(events);
        }

        @Override
        public Mono<Long> currentPosition() {
            reads.incrementAndGet();
            holdTheCallingThreadIfAsked();
            return readsWaitFor.then(Mono.just(1L));
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    private record HeldThread(CountDownLatch entered, CountDownLatch released) {

        static HeldThread notEntered() {
            return new HeldThread(new CountDownLatch(1), new CountDownLatch(1));
        }

        static HeldThread holdTheNextCall(AtomicReference<@Nullable HeldThread> nextCallHeld) {
            HeldThread held = notEntered();
            nextCallHeld.set(held);
            return held;
        }

        static void holdIfAsked(AtomicReference<@Nullable HeldThread> nextCallHeld) {
            HeldThread held = nextCallHeld.getAndSet(null);
            if (held != null) {
                held.hold();
            }
        }

        void hold() {
            entered.countDown();
            try {
                if (!released.await(10, TimeUnit.SECONDS)) {
                    throw new AssertionError("The held call was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    // Holds the next get(..) that the gated thread makes while it holds the monitor, until the test releases it
    private static final class GatedMap<K, V> extends ConcurrentHashMap<K, V> {
        private final AtomicReference<@Nullable HeldThread> nextGetHeld = new AtomicReference<>();
        private volatile @Nullable Thread gated;
        private volatile Object monitor = new Object();

        HeldThread holdTheNextGetOf(Thread caller, Object holdingTheMonitorOf) {
            gated = caller;
            monitor = holdingTheMonitorOf;
            return HeldThread.holdTheNextCall(nextGetHeld);
        }

        @Override
        public @Nullable V get(Object key) {
            if (Thread.currentThread() == gated && Thread.holdsLock(monitor)) {
                HeldThread.holdIfAsked(nextGetHeld);
            }
            return super.get(key);
        }
    }
}
