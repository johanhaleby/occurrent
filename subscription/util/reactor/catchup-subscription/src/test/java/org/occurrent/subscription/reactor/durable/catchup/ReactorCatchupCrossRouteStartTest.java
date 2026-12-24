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
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.CatchupListener;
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
import reactor.core.scheduler.Schedulers;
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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("ReactorCatchupCrossRouteStart")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupCrossRouteStartTest {

    private static final String AGNOSTIC = "agnostic-routed";
    private static final String STREAM = "stream-routed";

    private final RunningSubscriptionModel wrapped = new RunningSubscriptionModel();
    private final OneEventReader reader = new OneEventReader();
    // Each event the action of a subscription subscribeHandedOver made received, as id:event
    private final List<String> received = new CopyOnWriteArrayList<>();
    // Each id whose replay read its history since recordTheHistoryReadsOf(id)
    private final Set<String> historiesRead = ConcurrentHashMap.newKeySet();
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
    void an_agnostic_takeover_committed_after_every_wrapped_start_returned_applies_at_once_while_the_stream_routes_takeover_replay_is_held_in_its_read() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        recordTheHistoryReadsOf(AGNOSTIC);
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
        boolean streamReadHeld = launch.entered().await(10, TimeUnit.SECONDS);
        boolean streamCatchingUp = catchup.isCatchingUp(STREAM);

        // When
        report(AGNOSTIC, new Run()).afterPause().run();
        boolean agnosticCatchingUp = catchup.isCatchingUp(AGNOSTIC);

        launch.released().countDown();
        starting.join(TimeUnit.SECONDS.toMillis(10));
        reads.tryEmitEmpty();
        boolean agnosticHistoryRead = awaitTheHistoryReadOf(AGNOSTIC);

        // Then
        assertAll(
                () -> assertThat(streamReadHeld).as("whether the read of the stream takeover replay was held").isTrue(),
                () -> assertThat(streamCatchingUp).as("whether the stream takeover replay is in flight while its read is held").isTrue(),
                () -> assertThat(agnosticCatchingUp).as("whether the agnostic takeover replay is in flight while the read of the stream takeover replay is held").isTrue(),
                () -> assertThat(agnosticHistoryRead).as("whether the agnostic takeover replay read the history").isTrue(),
                () -> assertThat(starting.isAlive()).as("whether the start is still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("what the start threw").isNull());
    }

    @Test
    void an_agnostic_takeover_reported_and_committed_during_the_last_wrapped_start_applies_while_a_takeover_replay_of_that_start_is_held_in_its_read() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        recordTheHistoryReadsOf(AGNOSTIC);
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
        boolean aReadHeld;
        boolean agnosticCatchingUp;

        // When
        try {
            starting.start();
            aReadHeld = launch.entered().await(10, TimeUnit.SECONDS);
            agnosticCatchingUp = catchup.isCatchingUp(AGNOSTIC);
        } finally {
            launch.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            reads.tryEmitEmpty();
        }
        boolean agnosticHistoryRead = awaitTheHistoryReadOf(AGNOSTIC);

        // Then
        assertAll(
                () -> assertThat(aReadHeld).as("whether the read of a takeover replay was held").isTrue(),
                () -> assertThat(agnosticCatchingUp).as("whether the agnostic takeover replay is in flight while the read of a takeover replay is held").isTrue(),
                () -> assertThat(agnosticHistoryRead).as("whether the agnostic takeover replay read the history").isTrue(),
                () -> assertThat(starting.isAlive()).as("whether the start is still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("what the start threw").isNull());
    }

    @Test
    void an_agnostic_takeover_reported_during_the_last_wrapped_start_and_committed_while_the_stream_routes_takeover_replay_is_held_in_its_read_applies_at_once() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        recordTheHistoryReadsOf(AGNOSTIC);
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
        boolean streamReadHeld;
        boolean agnosticReportedDuringTheStart;
        boolean agnosticCatchingUp;

        // When
        try {
            starting.start();
            streamReadHeld = launch.entered().await(10, TimeUnit.SECONDS);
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
        boolean agnosticHistoryRead = awaitTheHistoryReadOf(AGNOSTIC);

        // Then
        assertAll(
                () -> assertThat(streamReadHeld).as("whether the read of the stream takeover replay was held").isTrue(),
                () -> assertThat(agnosticReportedDuringTheStart).as("whether the agnostic loss was reported during the start").isTrue(),
                () -> assertThat(agnosticCatchingUp).as("whether the agnostic takeover replay is in flight while the read of the stream takeover replay is held").isTrue(),
                () -> assertThat(agnosticHistoryRead).as("whether the agnostic takeover replay read the history").isTrue(),
                () -> assertThat(starting.isAlive()).as("whether the start is still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("what the start threw").isNull());
    }

    @Test
    void a_stream_takeover_committed_during_the_last_wrapped_start_reads_while_the_agnostic_routes_decision_after_that_start_waits_for_the_latest_run() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        Sinks.Empty<Void> reads = reader.blockReads();
        HeldThread agnosticLookup = HeldThread.notEntered();
        wrapped.beforeTheNextStart = () -> wrapped.afterTheNextStart = () -> {
            report(STREAM, new Run()).afterPause().run();
            report(AGNOSTIC, new Run());
            wrapped.holdTheNextLatestRunOf(AGNOSTIC, agnosticLookup);
        };
        int readsBeforeTheStart = reader.reads.get();
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> {
            try {
                catchup.start(true);
            } catch (Throwable e) {
                startFailure.set(e);
            }
        });
        boolean agnosticLookupHeld;
        boolean streamReadWhileTheAgnosticLookupIsHeld;

        // When
        try {
            starting.start();
            agnosticLookupHeld = agnosticLookup.entered().await(10, TimeUnit.SECONDS);
            streamReadWhileTheAgnosticLookupIsHeld = awaitAReadAfter(readsBeforeTheStart);
        } finally {
            agnosticLookup.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            reads.tryEmitEmpty();
        }

        // Then
        assertAll(
                () -> assertThat(agnosticLookupHeld).as("whether the agnostic route's decision was held as it asked for the latest run").isTrue(),
                () -> assertThat(streamReadWhileTheAgnosticLookupIsHeld).as("whether the stream takeover replay read while the agnostic route's decision waits for the latest run").isTrue(),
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
        Before before = beforeTheTakeover();

        // When
        takeOver.afterPause().run();
        CallerView seen = resumeOnceTheTakeoverIsDecided(AGNOSTIC);

        // Then
        assertThat(startFailure).as("what the start threw").hasMessage("start failed");
        assertParkedUntilTheResume(before, seen);
    }

    @Test
    void a_pause_asked_for_an_agnostic_takeover_waiting_for_its_commit_keeps_the_takeover_replay_parked_until_a_resume() {
        // Given
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        HistoryLossHandling.TakeOver takeOver = report(AGNOSTIC, new Run());
        wrapped.pauseSubscription(AGNOSTIC);
        catchup.pauseSubscription(AGNOSTIC);
        Before before = beforeTheTakeover();

        // When
        takeOver.afterPause().run();
        CallerView seen = resumeOnceTheTakeoverIsDecided(AGNOSTIC);

        // Then
        assertParkedUntilTheResume(before, seen);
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

        Before before = beforeTheTakeover();

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        CallerView seen = resumeOnceTheTakeoverIsDecided(STREAM);

        // Then
        assertAll(
                () -> assertThat(pause).as("what the pause refused by the wrapped model threw").isNull(),
                () -> assertThat(commitWaitedForTheStart).as("whether the commit during the start waited for its end").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"));
        assertParkedUntilTheResume(before, seen);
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
        Before before = beforeTheTakeover();

        // When
        takeOver.afterPause().run();
        CallerView seen = resumeOnceTheTakeoverIsDecided(STREAM);

        // Then
        assertAll(
                () -> assertThat(pause).as("what the pause refused by the wrapped model threw").isNull(),
                () -> assertThat(takenOverBeforeTheCommit).as("whether anything was taken over before the commit").isFalse(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"));
        assertParkedUntilTheResume(before, seen);
    }

    @Test
    void a_subscription_subscribed_under_the_id_of_a_paused_replay_cancelled_during_a_start_that_fails_keeps_running() {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        AtomicBoolean firstWaitedToHandOver = new AtomicBoolean();
        AtomicBoolean secondHandedOverRunning = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            firstWaitedToHandOver.set(catchup.isCatchingUp(STREAM) && !wrapped.subscribed.contains(STREAM));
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
                () -> assertThat(firstWaitedToHandOver).as("whether the first replay finished and waited to hand over during the start").isTrue(),
                () -> assertThat(secondHandedOverRunning).as("whether the second subscription handed over running during the start").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the second subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the second subscription runs after the start failed").isTrue());
    }

    @Test
    void a_subscription_resumed_during_a_start_that_fails_after_a_pause_its_finished_replay_found_hands_over_running_once_the_start_ended() {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        AtomicReference<@Nullable Throwable> pauseDuringTheStart = new AtomicReference<>();
        AtomicBoolean waitedForTheStart = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> resumeDuringTheStart = new AtomicReference<>();
        wrapped.beforeTheNextStart = () -> {
            pauseDuringTheStart.set(catchThrowable(() -> catchup.pauseSubscription(STREAM)));
            reads.tryEmitEmpty();
            waitedForTheStart.set(catchup.isCatchingUp(STREAM) && !wrapped.subscribed.contains(STREAM));
            resumeDuringTheStart.set(catchThrowable(() -> catchup.resumeSubscription(STREAM)));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        await("the replay handed over").atMost(Duration.ofSeconds(10)).until(() -> !catchup.isCatchingUp(STREAM));

        // Then
        assertAll(
                () -> assertThat(pauseDuringTheStart.get()).as("what the pause during the start threw").isNull(),
                () -> assertThat(waitedForTheStart).as("whether the finished replay waited for the start to hand over").isTrue(),
                () -> assertThat(resumeDuringTheStart.get()).as("what the resume during the start threw").isNull(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(wrapped.isRunning(STREAM)).as("whether the wrapped model runs the subscription after the start failed").isTrue(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isTrue());
    }

    @Test
    void a_subscription_subscribed_under_the_id_of_a_replay_cancelled_while_a_start_that_failed_hands_that_replay_over_paused_keeps_running() throws InterruptedException {
        // Given a replay with no event to deliver, so the pause doesn't keep it from handing over
        reader.eventId = null;
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        HeldThread pauseOnHandingOver = wrapped.holdTheNextPause();
        AtomicBoolean firstWaitedToHandOver = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            firstWaitedToHandOver.set(catchup.isCatchingUp(STREAM) && !wrapped.subscribed.contains(STREAM));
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

        // When
        try {
            starting.start();
            handOverHeldInItsPause = pauseOnHandingOver.entered().await(10, TimeUnit.SECONDS);
            resubscribing.start();
            awaitEndOrWaitOnALockOf(resubscribing, starting);
        } finally {
            pauseOnHandingOver.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            resubscribing.join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        assertAll(
                () -> assertThat(firstWaitedToHandOver).as("whether the first replay finished and waited to hand over during the start").isTrue(),
                () -> assertThat(handOverHeldInItsPause).as("whether the start that failed handed the first replay over paused").isTrue(),
                () -> assertThat(startFailure.get()).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(resubscribeFailure.get()).as("what the cancel and the subscribe threw").isNull(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the second subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the second subscription runs after the start failed").isTrue());
    }

    @Test
    void a_subscription_subscribed_under_the_id_of_a_replay_that_handed_over_paused_while_a_start_that_fails_waited_to_clear_its_pause_keeps_running() throws Exception {
        // Given a replay with no event to deliver, so the pause doesn't keep it from handing over
        GatedMap<String, Object> owned = gateTheOwnersOfTheStreamRoute();
        reader.eventId = null;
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
    void a_proposed_takeover_resumed_while_a_start_that_fails_holds_its_pause_keeps_running() throws Exception {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        catchup.stop();
        report(STREAM, new Run());
        catchup.pauseSubscription(STREAM);
        SubscriptionModel streamRoute = streamRoute();
        HeldThread resumeBeforeItsIdLock = wrapped.holdTheNextIsPaused();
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
        boolean resumeHeldStartingTheModel;

        // When
        try {
            resuming.start();
            resumeHeld = resumeBeforeItsIdLock.entered().await(10, TimeUnit.SECONDS);
            starting.start();
            resumeHeldStartingTheModel = resumeStartingTheModel.entered().await(10, TimeUnit.SECONDS);
            resumeStartingTheModel.released().countDown();
            awaitEndOrWaitOnALockOf(resuming, starting);
        } finally {
            resumeBeforeItsIdLock.released().countDown();
            resumeStartingTheModel.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(10));
            resuming.join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        assertAll(
                () -> assertThat(resumeHeld).as("whether the resume was held before the lock of the id").isTrue(),
                () -> assertThat(resumeHeldStartingTheModel).as("whether the resume was held starting the model once the start failed").isTrue(),
                () -> assertThat(startFailure.get()).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(resumeFailure.get()).as("what the resume threw").isNull(),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isFalse(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isTrue());
    }

    @Test
    void a_paused_replay_whose_resume_was_refused_during_a_start_that_fails_stays_paused_once_it_finished_during_that_start() {
        // Given
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> Mono.empty());
        catchup.pauseSubscription(STREAM);
        AtomicReference<@Nullable Throwable> resumeDuringTheStart = new AtomicReference<>();
        AtomicBoolean waitedToHandOver = new AtomicBoolean();
        wrapped.beforeTheNextStart = () -> {
            resumeDuringTheStart.set(catchThrowable(() -> catchup.resumeSubscription(STREAM)));
            reads.tryEmitEmpty();
            waitedToHandOver.set(catchup.isCatchingUp(STREAM) && !wrapped.subscribed.contains(STREAM));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));

        // Then
        assertAll(
                () -> assertThat(resumeDuringTheStart.get()).as("what the resume during the start threw").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(waitedToHandOver).as("whether the replay finished and waited to hand over during the start").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(catchup.isPaused(STREAM)).as("whether the subscription is paused after the start failed").isTrue(),
                () -> assertThat(catchup.isRunning(STREAM)).as("whether the subscription runs after the start failed").isFalse());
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
    void a_resume_of_a_handed_over_subscription_returns_while_a_pause_of_it_is_in_the_wrapped_model() throws InterruptedException {
        // Given
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        HeldThread pauseInTheWrappedModel = wrapped.holdTheNextPause();
        AtomicReference<@Nullable Throwable> pauseFailure = new AtomicReference<>();
        Thread pausing = new Thread(() -> pauseFailure.set(catchThrowable(() -> catchup.pauseSubscription(STREAM))));
        Thread resuming = new Thread(() -> catchThrowable(() -> catchup.resumeSubscription(STREAM)));
        boolean pauseHeldInTheWrappedModel;
        boolean resumeReturnedDuringThePause;

        // When
        try {
            pausing.start();
            pauseHeldInTheWrappedModel = pauseInTheWrappedModel.entered().await(10, TimeUnit.SECONDS);
            resuming.start();
            awaitEndOrWaitOnALockOf(resuming, pausing);
            // A wrapped pause that waits for caller code resuming the id deadlocks under the lock of the id
            resumeReturnedDuringThePause = !resuming.isAlive();
        } finally {
            pauseInTheWrappedModel.released().countDown();
            pausing.join(TimeUnit.SECONDS.toMillis(10));
            resuming.join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        assertAll(
                () -> assertThat(pauseHeldInTheWrappedModel).as("whether the pause was held in the wrapped model").isTrue(),
                () -> assertThat(resumeReturnedDuringThePause).as("whether the resume returned while the pause was in the wrapped model").isTrue(),
                () -> assertThat(pauseFailure.get()).as("what the pause threw").isNull());
    }

    @Test
    void a_replay_paused_before_a_start_that_fails_runs_no_live_action_once_it_finished_during_that_start() {
        // Given a replay with no event to deliver, so the pause doesn't keep it from finishing
        reader.eventId = null;
        List<String> received = new CopyOnWriteArrayList<>();
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> Mono.fromRunnable(() -> received.add(event.getId())));
        catchup.pauseSubscription(STREAM);
        AtomicReference<List<String>> receivedWhenTheStartThrew = new AtomicReference<>(List.of());
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            wrapped.emitLive(STREAM, liveEvent("live during the start"));
            receivedWhenTheStartThrew.set(List.copyOf(received));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        boolean pausedAfterTheStart = catchup.isPaused(STREAM);
        await("the replay handed over").atMost(Duration.ofSeconds(10)).until(() -> !catchup.isCatchingUp(STREAM));
        wrapped.emitLive(STREAM, liveEvent("live while paused"));
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(STREAM));
        wrapped.emitLive(STREAM, liveEvent("live after the resume"));

        // Then
        assertAll(
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(receivedWhenTheStartThrew.get()).as("the events the action received by the time the start threw").doesNotContain("live during the start"),
                () -> assertThat(pausedAfterTheStart).as("whether the subscription is paused after the start failed").isTrue(),
                () -> assertThat(resume).as("what the resume threw").isNull(),
                () -> assertThat(received).as("the events the action received once resumed").contains("live after the resume").doesNotContain("live during the start", "live while paused"));
    }

    @Test
    void a_takeover_replay_paused_before_a_start_that_fails_runs_no_live_action_once_it_finished_during_that_start() {
        // Given
        List<String> received = new CopyOnWriteArrayList<>();
        Subscription subscription = catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> Mono.fromRunnable(() -> received.add(event.getId())));
        StepVerifier.create(subscription.waitUntilStarted()).expectComplete().verify(Duration.ofSeconds(10));
        HistoryLossHandling.TakeOver takeOver = report(STREAM, new Run());
        wrapped.pauseSubscription(STREAM);
        Sinks.Empty<Void> reads = reader.blockReads();
        // A paused takeover replay with an event to deliver holds it and doesn't finish
        reader.eventId = null;
        takeOver.afterPause().run();
        catchup.pauseSubscription(STREAM);
        boolean takeOverInFlight = catchup.isCatchingUp(STREAM);
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            wrapped.emitLive(STREAM, liveEvent("live during the start"));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        await("the takeover replay handed over").atMost(Duration.ofSeconds(10)).until(() -> !wrapped.resumedAt.isEmpty() && !catchup.isCatchingUp(STREAM));
        assertThat(received).as("the events the action received once the takeover replay handed over").doesNotContain("live during the start");
        boolean pausedAfterTheStart = catchup.isPaused(STREAM);
        wrapped.emitLive(STREAM, liveEvent("live while paused"));
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(STREAM));
        wrapped.emitLive(STREAM, liveEvent("live after the resume"));

        // Then
        assertAll(
                () -> assertThat(takeOverInFlight).as("whether the takeover replay was in flight when the pause came").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(pausedAfterTheStart).as("whether the subscription is paused after the start failed").isTrue(),
                () -> assertThat(resume).as("what the resume threw").isNull(),
                () -> assertThat(received).as("the events the action received once resumed").contains("live after the resume").doesNotContain("live during the start", "live while paused"));
    }

    @Test
    void a_takeover_replay_paused_before_a_start_that_fails_holds_its_event_until_the_resume() {
        // Given
        List<String> received = new CopyOnWriteArrayList<>();
        Subscription subscription = catchup.subscribe(STREAM, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> Mono.fromRunnable(() -> received.add(event.getId())));
        StepVerifier.create(subscription.waitUntilStarted()).expectComplete().verify(Duration.ofSeconds(10));
        HistoryLossHandling.TakeOver takeOver = report(STREAM, new Run());
        wrapped.pauseSubscription(STREAM);
        Sinks.Empty<Void> reads = reader.blockReads();
        reader.eventId = "e2";
        takeOver.afterPause().run();
        catchup.pauseSubscription(STREAM);
        AtomicReference<List<String>> readWhenTheStartThrew = new AtomicReference<>(List.of());
        AtomicReference<List<String>> receivedWhenTheStartThrew = new AtomicReference<>(List.of());
        wrapped.beforeTheNextStart = () -> {
            reads.tryEmitEmpty();
            readWhenTheStartThrew.set(List.copyOf(reader.answered));
            receivedWhenTheStartThrew.set(List.copyOf(received));
            throw new IllegalStateException("start failed");
        };

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        List<String> receivedAfterTheStartThrew = List.copyOf(received);
        boolean replayingAfterTheStartThrew = catchup.isCatchingUp(STREAM);
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(STREAM));
        await("the takeover replay handed over").atMost(Duration.ofSeconds(10)).until(() -> !wrapped.resumedAt.isEmpty() && !catchup.isCatchingUp(STREAM));

        // Then
        assertAll(
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"),
                () -> assertThat(readWhenTheStartThrew.get()).as("the events the reads had answered by the time the start threw").containsExactly("e1", "e2"),
                () -> assertThat(receivedWhenTheStartThrew.get()).as("the events the action received by the time the start threw").containsExactly("e1"),
                () -> assertThat(receivedAfterTheStartThrew).as("the events the action received once the start had thrown").containsExactly("e1"),
                () -> assertThat(replayingAfterTheStartThrew).as("whether the takeover replay was still in flight once the start had thrown").isTrue(),
                () -> assertThat(resume).as("what the resume threw").isNull(),
                () -> assertThat(received).as("the events the action received once resumed").containsExactly("e1", "e2"));
    }

    @Test
    void a_pause_asked_for_a_proposed_takeover_holds_the_takeover_proposed_again_by_the_run_a_start_that_fails_reopened_paused() {
        // Given
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()));
        Run run = new Run();
        report(STREAM, run);
        wrapped.pauseSubscription(STREAM);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(STREAM));
        AtomicBoolean reopened = new AtomicBoolean();
        // The wrapped start resumes every subscription it holds paused in a new run, which reports the loss again
        wrapped.afterTheNextStart = () -> {
            reopened.set(wrapped.latestRuns.get(STREAM) != run && wrapped.isRunning(STREAM));
            HistoryLossHandling.TakeOver takeOver = report(STREAM, new Run());
            wrapped.pauseSubscription(STREAM);
            takeOver.afterPause().run();
            throw new IllegalStateException("start failed");
        };

        Before before = beforeTheTakeover();

        // When
        Throwable startFailure = catchThrowable(() -> catchup.start(true));
        CallerView seen = resumeOnceTheTakeoverIsDecided(STREAM);

        // Then
        assertAll(
                () -> assertThat(pause).as("what the pause refused by the wrapped model threw").isNull(),
                () -> assertThat(reopened).as("whether the start reopened the subscription in a new run").isTrue(),
                () -> assertThat(startFailure).as("what the start threw").hasMessage("start failed"));
        assertParkedUntilTheResume(before, seen);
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

    @Test
    void a_resume_routed_to_the_stream_route_before_the_agnostic_route_subscribed_the_id_takes_nothing_over_when_that_route_reports_the_loss_of_the_run_the_resume_replaced() throws Exception {
        // Given
        GatedMap<String, Object> owned = gateTheOwnersOfTheStreamRoute();
        HeldThread resumeInTheWrappedModel = wrapped.holdTheNextResume();
        HeldResume resume = resumeHeldAtTheOwnersOfTheStreamRoute(owned, AGNOSTIC);
        boolean resumeHeldInTheWrappedModel;
        Sinks.Empty<Void> reads;
        int readsBeforeTheResume;

        // When
        try {
            subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
            reads = reader.blockReads();
            readsBeforeTheResume = reader.reads.get();
            resume.ownerRead().released().countDown();
            resumeHeldInTheWrappedModel = resumeInTheWrappedModel.entered().await(10, TimeUnit.SECONDS);
            Run run = new Run();
            HistoryLossHandling.TakeOver takeOver = report(AGNOSTIC, run);
            wrapped.pauseSubscription(AGNOSTIC);
            run.open = false;
            resumeInTheWrappedModel.released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
            takeOver.afterPause().run();
        } finally {
            resume.ownerRead().released().countDown();
            resumeInTheWrappedModel.released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        boolean heldInTheWrappedModel = resumeHeldInTheWrappedModel;
        assertAll(
                () -> assertThat(resume.heldAtTheOwners()).as("whether the resume was held at the owners of the stream route").isTrue(),
                () -> assertThat(heldInTheWrappedModel).as("whether the resume reached the wrapped model").isTrue(),
                () -> assertThat(resume.failure().get()).as("what the resume threw").isNull());
        assertNothingTakenOver(AGNOSTIC, readsBeforeTheResume);
        reads.tryEmitEmpty();
    }

    @Test
    void a_resume_routed_to_the_stream_route_before_the_agnostic_route_subscribed_the_id_is_refused_once_that_route_recorded_the_loss_of_its_history() throws Exception {
        // Given
        GatedMap<String, Object> owned = gateTheOwnersOfTheStreamRoute();
        HeldResume resume = resumeHeldAtTheOwnersOfTheStreamRoute(owned, AGNOSTIC);

        // When
        try {
            subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
            // At no position a replay of the agnostic route started from, so the loss is recorded
            HistoryLossHandling.TakeOver loss = reportAt(AGNOSTIC, new StringBasedCheckpoint("lost-elsewhere"), new Run());
            wrapped.pauseSubscription(AGNOSTIC);
            loss.afterPause().run();
            resume.ownerRead().released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
        } finally {
            resume.ownerRead().released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
        }

        // Then
        assertAll(
                () -> assertThat(resume.heldAtTheOwners()).as("whether the resume was held at the owners of the stream route").isTrue(),
                () -> assertThat(resume.failure().get()).as("what the resume threw").isInstanceOf(CatchupCannotResumeException.class),
                () -> assertThat(wrapped.isPaused(AGNOSTIC)).as("whether the wrapped model holds the subscription paused after the resume").isTrue());
    }

    @Test
    void a_resume_routed_to_the_stream_route_before_the_agnostic_route_subscribed_the_id_runs_the_takeover_that_route_was_asked_for() throws Exception {
        // Given
        GatedMap<String, Object> owned = gateTheOwnersOfTheStreamRoute();
        HeldResume resume = resumeHeldAtTheOwnersOfTheStreamRoute(owned, AGNOSTIC);
        boolean takenOverBeforeTheResume;
        Before before;

        // When
        try {
            subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
            // Reported while the wrapped model holds the subscription paused, so the commit only asks for the takeover
            wrapped.pauseSubscription(AGNOSTIC);
            report(AGNOSTIC, new Run()).afterPause().run();
            takenOverBeforeTheResume = catchup.isCatchingUp(AGNOSTIC) || !wrapped.resumedAt.isEmpty();
            before = beforeTheTakeover();
            resume.ownerRead().released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
        } finally {
            resume.ownerRead().released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
        }
        boolean takenOver = awaitTheTakeoverHandedOver(AGNOSTIC);

        // Then
        boolean takenOverBefore = takenOverBeforeTheResume;
        Before beforeTheResume = before;
        assertAll(
                () -> assertThat(resume.heldAtTheOwners()).as("whether the resume was held at the owners of the stream route").isTrue(),
                () -> assertThat(takenOverBefore).as("whether anything was taken over before the resume").isFalse(),
                () -> assertThat(resume.failure().get()).as("what the resume threw").isNull(),
                () -> assertThat(takenOver).as("whether the takeover replay handed over once resumed").isTrue(),
                () -> assertThat(received).as("events the action received once resumed").hasSizeGreaterThan(beforeTheResume.received().size()),
                () -> assertThat(catchup.isRunning(AGNOSTIC)).as("whether the subscription runs after the resume").isTrue());
    }

    @Test
    void a_resume_routed_to_the_stream_route_before_the_agnostic_route_subscribed_the_id_clears_the_pause_asked_there_while_a_takeover_was_proposed() throws Exception {
        // Given
        GatedMap<String, Object> owned = gateTheOwnersOfTheStreamRoute();
        HeldResume resume = resumeHeldAtTheOwnersOfTheStreamRoute(owned, AGNOSTIC);

        // When
        try {
            subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
            // The run closed, so the resume doesn't apply the proposal and goes to the wrapped model
            Run run = new Run();
            report(AGNOSTIC, run);
            wrapped.pauseSubscription(AGNOSTIC);
            run.open = false;
            catchup.pauseSubscription(AGNOSTIC);
            resume.ownerRead().released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
            HistoryLossHandling.TakeOver takeOver = report(AGNOSTIC, new Run());
            wrapped.pauseSubscription(AGNOSTIC);
            takeOver.afterPause().run();
        } finally {
            resume.ownerRead().released().countDown();
            resume.thread().join(TimeUnit.SECONDS.toMillis(10));
        }
        boolean takenOver = awaitTheTakeoverHandedOver(AGNOSTIC);

        // Then
        assertAll(
                () -> assertThat(resume.heldAtTheOwners()).as("whether the resume was held at the owners of the stream route").isTrue(),
                () -> assertThat(resume.failure().get()).as("what the resume threw").isNull(),
                () -> assertThat(takenOver).as("whether the takeover of the loss reported after the resume handed over").isTrue(),
                () -> assertThat(catchup.isPaused(AGNOSTIC)).as("whether the subscription is paused after the takeover").isFalse(),
                () -> assertThat(catchup.isRunning(AGNOSTIC)).as("whether the subscription runs after the takeover").isTrue());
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

    // A resume of id on a thread of its own, started and held at its first read of owned, once the composition looked up
    // the route of id
    private record HeldResume(Thread thread, HeldThread ownerRead, boolean heldAtTheOwners, AtomicReference<@Nullable Throwable> failure) {
    }

    private HeldResume resumeHeldAtTheOwnersOfTheStreamRoute(GatedMap<String, Object> owned, String id) throws InterruptedException {
        // Held under a monitor of its own, since the gate holds only a read made under a monitor
        Object monitor = new Object();
        AtomicReference<@Nullable Throwable> failure = new AtomicReference<>();
        Thread resuming = new Thread(() -> failure.set(catchThrowable(() -> {
            synchronized (monitor) {
                catchup.resumeSubscription(id);
            }
        })));
        HeldThread ownerRead = owned.holdTheNextGetOf(resuming, monitor);
        resuming.start();
        return new HeldResume(resuming, ownerRead, ownerRead.entered().await(10, TimeUnit.SECONDS), failure);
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

    @Test
    void a_takeover_whose_launch_bounded_elastic_refused_as_a_start_returned_is_launched_once_by_the_next_start() {
        // Given a handed over subscription whose takeover commits during the last wrapped start, and a boundedElastic that
        // refuses the launch of the takeover
        subscribeHandedOver(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()));
        wrapped.beforeTheNextStart = () -> wrapped.afterTheNextStart = () -> {
            HistoryLossHandling.TakeOver takeOver = report(AGNOSTIC, new Run());
            wrapped.pauseSubscription(AGNOSTIC);
            takeOver.afterPause().run();
        };
        startAndRefuseTheLaunchOfTheTakeOver(AGNOSTIC);

        // When the model is started again
        Throwable thrownByTheNextStart = catchThrowable(() -> catchup.start(true));

        // Then the takeover replays the history once and the subscription goes live
        assertAll(
                () -> assertThat(thrownByTheNextStart).as("thrown by the next start").isNull(),
                () -> await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> assertThat(received)
                        .as("events received, the history once by the subscribe and once by the takeover")
                        .containsExactly(AGNOSTIC + ":e1", AGNOSTIC + ":e1")),
                () -> assertThat(catchup.isRunning(AGNOSTIC)).as("running").isTrue()
        );
        wrapped.emitLive(AGNOSTIC, liveEvent("live"));
        assertThat(received).as("the subscription delivers what is written after the takeover").endsWith(AGNOSTIC + ":e1", AGNOSTIC + ":live");
    }

    @Test
    void a_takeover_whose_launch_bounded_elastic_refused_is_launched_off_the_thread_of_the_next_start_which_launches_a_parked_replay_of_another_route_while_that_takeover_blocks() throws InterruptedException {
        // Given a handed over subscription of the stream route, whose routes launch before the agnostic route's, and a
        // takeover of it whose launch boundedElastic refused
        AtomicReference<@Nullable HeldThread> nextActionHeld = new AtomicReference<>();
        AtomicReference<@Nullable Thread> takeOverThread = new AtomicReference<>();
        subscribeHandedOver(STREAM, StreamSubscriptionFilter.filter(Filter.all()), () -> {
            if (nextActionHeld.get() != null) {
                takeOverThread.set(Thread.currentThread());
                HeldThread.holdIfAsked(nextActionHeld);
            }
        });
        wrapped.beforeTheNextStart = () -> wrapped.afterTheNextStart = () -> {
            HistoryLossHandling.TakeOver takeOver = report(STREAM, new Run());
            wrapped.pauseSubscription(STREAM);
            takeOver.afterPause().run();
        };
        startAndRefuseTheLaunchOfTheTakeOver(STREAM);

        // And a replay of the agnostic route that a stop() parked while its reads wait
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(AGNOSTIC, AgnosticSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> received.add(AGNOSTIC + ":" + cloudEvent.getId())));
        catchup.stop();
        reads.tryEmitEmpty();

        // And an action of the takeover that holds the thread that calls it
        HeldThread takeOverHeld = HeldThread.holdTheNextCall(nextActionHeld);
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = new Thread(() -> startFailure.set(catchThrowable(() -> catchup.start(true))), "start");

        try {
            // When the model is started again, and the takeover replay blocks
            starting.start();
            boolean takeOverCalledItsAction = takeOverHeld.entered().await(10, TimeUnit.SECONDS);
            // Shorter than a held call waits for its release, so the takeover is still held when this is read
            starting.join(TimeUnit.SECONDS.toMillis(5));
            boolean startReturnedWhileTheTakeOverBlocks = !starting.isAlive();

            // Then the start returned and the replay of the agnostic route delivers while the takeover still blocks
            assertAll(
                    () -> assertThat(takeOverCalledItsAction).as("whether the takeover replay called its action").isTrue(),
                    () -> assertThat(startReturnedWhileTheTakeOverBlocks).as("whether the start returned while the takeover replay blocks in its action").isTrue(),
                    () -> await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> assertThat(received)
                            .as("events received while the takeover replay blocks").contains(AGNOSTIC + ":e1")),
                    () -> assertThat(takeOverThread.get()).as("thread the takeover replay ran on").isNotSameAs(starting)
            );

            // And the takeover replays the history once and the subscription goes live
            takeOverHeld.released().countDown();
            await().atMost(Duration.ofSeconds(10)).until(() -> !catchup.isCatchingUp(STREAM));
            wrapped.emitLive(STREAM, liveEvent("live"));
            assertAll(
                    () -> assertThat(received).filteredOn(event -> event.startsWith(STREAM)).as("events of the stream subscription")
                            .containsExactly(STREAM + ":e1", STREAM + ":e1", STREAM + ":live"),
                    () -> assertThat(catchup.isRunning(STREAM)).as("running").isTrue()
            );
        } finally {
            takeOverHeld.released().countDown();
            starting.join(TimeUnit.SECONDS.toMillis(30));
        }
        assertThat(startFailure.get()).as("what the start threw").isNull();
    }

    // Refuses the first task this thread hands to boundedElastic from NamedCatchupSupport.launchOffThisThread, which is
    // the launch of the takeover, the only replay the start launches
    private void startAndRefuseTheLaunchOfTheTakeOver(String id) {
        String hook = ReactorCatchupCrossRouteStartTest.class.getName();
        Thread caller = Thread.currentThread();
        AtomicInteger refused = new AtomicInteger();
        Throwable thrownByTheStart;
        Schedulers.onScheduleHook(hook, task -> {
            if (Thread.currentThread() == caller && isLaunchOffThisThread() && refused.compareAndSet(0, 1)) {
                throw new RejectedExecutionException("boundedElastic refuses the launch");
            }
            return task;
        });
        try {
            thrownByTheStart = catchThrowable(() -> catchup.start(true));
        } finally {
            Schedulers.resetOnScheduleHook(hook);
        }
        assertThat(refused).as("launches boundedElastic refused").hasValue(1);
        assertThat(thrownByTheStart).as("thrown by the start whose launch was refused").isInstanceOf(RejectedExecutionException.class);
        assertThat(received).as("events received before the retry").containsExactly(id + ":e1");
    }

    private static boolean isLaunchOffThisThread() {
        return StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE).walk(frames -> frames
                .anyMatch(frame -> frame.getDeclaringClass() == NamedCatchupSupport.class && frame.getMethodName().equals("launchOffThisThread")));
    }

    // At a position after the one event the reader answers, which the live action takes as live
    private static CloudEvent liveEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").withExtension(OccurrentCloudEventExtension.POSITION, 2L).build();
    }

    private void subscribeHandedOver(String id, SubscriptionFilter filter) {
        subscribeHandedOver(id, filter, () -> {
        });
    }

    // Runs beforeEachEvent on the thread that calls the action, before it records the event
    private void subscribeHandedOver(String id, SubscriptionFilter filter, Runnable beforeEachEvent) {
        Subscription subscription = catchup.subscribe(id, filter, StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> {
                    beforeEachEvent.run();
                    received.add(id + ":" + cloudEvent.getId());
                }));
        StepVerifier.create(subscription.waitUntilStarted()).expectComplete().verify(Duration.ofSeconds(10));
        assertThat(wrapped.isRunning(id)).as("whether the replay handed %s over", id).isTrue();
    }

    private void recordTheHistoryReadsOf(String id) {
        catchup.listenForCatchup(id, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
                historiesRead.add(id);
            }
        });
    }

    private boolean awaitTheHistoryReadOf(String id) {
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> historiesRead.contains(id));
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    // Within less than a held call waits for its release, so the holder is still held when this answers false
    private boolean awaitAReadAfter(int readsBefore) {
        try {
            await().atMost(Duration.ofSeconds(5)).until(() -> reader.reads.get() > readsBefore);
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    private HistoryLossHandling.TakeOver report(String id, Run run) {
        return reportAt(id, wrapped.positionOf(id), run);
    }

    private HistoryLossHandling.TakeOver reportAt(String id, Checkpoint lostFrom, Run run) {
        wrapped.latestRuns.put(id, run);
        for (RunBoundHistoryLossListener listener : wrapped.runBound) {
            if (listener.handleHistoryLoss(id, lostFrom, run) instanceof HistoryLossHandling.TakeOver takeOver) {
                return takeOver;
            }
        }
        throw new AssertionError("No listener took over the loss of " + id + " at " + lostFrom);
    }

    // The reads and the action calls before the takeover was committed
    private record Before(int reads, List<String> received) {
    }

    private Before beforeTheTakeover() {
        return new Before(reader.reads.get(), List.copyOf(received));
    }

    // What the caller sees of a subscription once its takeover was decided, and once the caller resumed it
    private record CallerView(boolean takenOver, int reads, List<String> received, boolean paused, boolean running, boolean wrappedPaused,
                              @Nullable Throwable resumeFailure, boolean takenOverAfterTheResume, List<String> receivedAfterTheResume, boolean runningAfterTheResume) {
    }

    private CallerView resumeOnceTheTakeoverIsDecided(String id) {
        boolean takenOver = !wrapped.resumedAt.isEmpty();
        int reads = reader.reads.get();
        List<String> receivedBeforeTheResume = List.copyOf(received);
        boolean paused = catchup.isPaused(id);
        boolean running = catchup.isRunning(id);
        boolean wrappedPaused = wrapped.isPaused(id);
        Throwable resumeFailure = catchThrowable(() -> catchup.resumeSubscription(id));
        boolean takenOverAfterTheResume = resumeFailure == null && awaitTheTakeoverHandedOver(id);
        return new CallerView(takenOver, reads, receivedBeforeTheResume, paused, running, wrappedPaused, resumeFailure,
                takenOverAfterTheResume, List.copyOf(received), catchup.isRunning(id));
    }

    private boolean awaitTheTakeoverHandedOver(String id) {
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> wrapped.resumedAt.size() == 1 && !catchup.isCatchingUp(id));
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    // The takeover stays parked and paused until the resume, then replays and hands over
    private static void assertParkedUntilTheResume(Before before, CallerView seen) {
        assertAll(
                () -> assertThat(seen.takenOver()).as("whether the takeover replay handed over before the resume").isFalse(),
                () -> assertThat(seen.reads()).as("reads of the takeover replay before the resume").isEqualTo(before.reads()),
                () -> assertThat(seen.received()).as("events the action received before the resume").isEqualTo(before.received()),
                () -> assertThat(seen.paused()).as("whether the subscription was paused before the resume").isTrue(),
                () -> assertThat(seen.running()).as("whether the subscription ran before the resume").isFalse(),
                () -> assertThat(seen.wrappedPaused()).as("whether the wrapped model held the subscription paused before the resume").isTrue(),
                () -> assertThat(seen.resumeFailure()).as("what the resume threw").isNull(),
                () -> assertThat(seen.takenOverAfterTheResume()).as("whether the takeover replay handed over once resumed").isTrue(),
                () -> assertThat(seen.receivedAfterTheResume()).as("events the action received once resumed").hasSizeGreaterThan(before.received().size()),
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
        // The action each subscribe handed over, which emitLive(..) runs
        final Map<String, Function<CloudEvent, Mono<Void>>> actions = new ConcurrentHashMap<>();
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
        private final AtomicReference<@Nullable HeldThread> nextLatestRunHeld = new AtomicReference<>();
        private volatile @Nullable String latestRunHeldFor;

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

        // Holds the next latestRun(id) of the id in held before it answers
        void holdTheNextLatestRunOf(String id, HeldThread held) {
            latestRunHeldFor = id;
            nextLatestRunHeld.set(held);
        }

        // Hands a live event to the action of id, as a wrapped model does only for a subscription it runs
        void emitLive(String id, CloudEvent event) {
            Function<CloudEvent, Mono<Void>> action = actions.get(id);
            if (action != null && isRunning(id)) {
                action.apply(event).subscribe();
            }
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
            if (subscriptionId.equals(latestRunHeldFor)) {
                HeldThread.holdIfAsked(nextLatestRunHeld);
            }
            return latestRuns.get(subscriptionId);
        }

        @Override
        public boolean pauseRun(String subscriptionId, NativeRun run) {
            HeldThread.holdIfAsked(nextPauseHeld);
            if (latestRuns.get(subscriptionId) != run || !run.isOpen() || !isRunning(subscriptionId)) {
                return false;
            }
            paused.add(subscriptionId);
            return true;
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
            actions.put(subscriptionId, action);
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
            actions.remove(subscriptionId);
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

    // Answers one event at position 1, with the id in eventId, or no event while that is null. Once blockReads() was
    // called, each read counts and waits for the returned sink. Once blockTheNextCallingThread() was called, the next
    // read call holds the thread that makes it until the test releases it.
    private static final class OneEventReader implements PositionOrderedReader, CatchupReads {
        final AtomicInteger reads = new AtomicInteger();
        final List<String> answered = new CopyOnWriteArrayList<>();
        volatile @Nullable String eventId = "e1";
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
            String id = eventId;
            Flux<CloudEvent> events = from > to || id == null ? Flux.empty() : Flux.just(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").build());
            return readsWaitFor.thenMany(events.doOnNext(event -> answered.add(event.getId())));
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
