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
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            if (!subscribed.contains(subscriptionId)) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            paused.remove(subscriptionId);
            latestRuns.put(subscriptionId, new Run());
            return handle(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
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
            HeldThread held = new HeldThread(new CountDownLatch(1), new CountDownLatch(1));
            nextCallHeld.set(held);
            return held;
        }

        private void holdTheCallingThreadIfAsked() {
            HeldThread held = nextCallHeld.getAndSet(null);
            if (held == null) {
                return;
            }
            held.entered().countDown();
            try {
                if (!held.released().await(10, TimeUnit.SECONDS)) {
                    throw new AssertionError("The held read was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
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
    }
}
