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

import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.RunBoundHistoryLossListener;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.awaitility.Awaitility.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.reactor.durable.catchup.ReactorCatchupSubscriptionIdsThrowTest.awaitNoReplayInFlight;

/**
 * A history-loss report that names the run of the wrapped model that lost the live start a replay handed over at. The
 * report changes nothing in the catch-up, and what the wrapped model runs once it paused that run takes the loss over
 * only if no resume, pause, cancel or later report came first.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupRunBoundHistoryLossTest {
    private static final String ID = "sub";

    private final ScriptedReader reader = new ScriptedReader();
    private final List<String> delivered = new CopyOnWriteArrayList<>();
    private final List<Object> catchupsStarted = new CopyOnWriteArrayList<>();
    private RunReportingModel wrapped;
    private ReactorStreamCatchupSubscriptionModel catchup;
    private Checkpoint liveStart;

    @BeforeEach
    void handOverToTheWrappedModel() {
        wrapped = new RunReportingModel();
        catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        catchup.listenForCatchup(ID, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                catchupsStarted.add(episode);
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        subscribeAndAwaitTheHandover();
    }

    private void subscribeAndAwaitTheHandover() {
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
                    delivered.add(cloudEvent.getId());
                    return Mono.empty();
                })
                .waitUntilStarted().block(Duration.ofSeconds(5));
        awaitNoReplayInFlight(catchup);
        liveStart = wrapped.positionOf(ID);
    }

    @AfterEach
    void shutdown() {
        catchup.shutdown();
    }

    @Test
    void a_report_of_an_open_run_changes_nothing_until_what_runs_after_the_pause_takes_the_loss_over() {
        // Given a run that is open
        Run run = new Run();

        // When it reports the loss of the live start the replay handed over at
        HistoryLossHandling.TakeOver takeOver = report(run);
        boolean catchingUpAfterTheReport = catchup.isCatchingUp(ID);
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();

        // Then only what runs after the pause starts a replay that takes the subscription over
        assertAll(
                () -> assertThat(catchingUpAfterTheReport).as("whether a replay of the id is in flight after the report").isFalse(),
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight after the pause").isTrue()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_late_report_of_a_run_a_pause_and_a_resume_closed_takes_nothing_over() {
        // Given a subscription paused and resumed, so the run that read before the pause is closed
        catchup.pauseSubscription(ID);
        catchup.resumeSubscription(ID);
        Run closed = new Run();
        closed.open = false;

        // When that closed run reports the loss of the live start, and what it answers runs after a pause
        HistoryLossHandling.TakeOver takeOver = report(closed);
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();

        // Then the catch-up starts no replay, and the subscription runs on in the wrapped model
        assertAll(
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse(),
                () -> assertThat(wrapped.resumedWhereItWasHeld).as("how many times the wrapped model resumed the subscription where it held it").hasValue(1),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_resume_after_the_wrapped_model_paused_the_reporting_run_goes_to_the_wrapped_model_and_the_takeover_is_dropped() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;

        // When the subscription is resumed before what runs after that pause
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();

        // Then the wrapped model resumes where it held the subscription, and no replay reads the history again
        assertAll(
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(wrapped.resumedWhereItWasHeld).as("how many times the wrapped model resumed the subscription where it held it").hasValue(1),
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_resume_that_the_wrapped_model_refuses_before_it_reopens_the_paused_reporting_run_leaves_the_takeover_to_what_runs_after_the_pause() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;

        // And a wrapped model whose next resume throws before it reopens anything
        IllegalStateException refusal = new IllegalStateException("The wrapped model refuses the resume");
        wrapped.beforeTheNextResume = () -> {
            throw refusal;
        };

        // When the subscription is resumed before what runs after that pause
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();

        // Then the run the wrapped model paused is still the one it holds the subscription at, so a replay takes it over
        assertAll(
                () -> assertThat(resume).as("what the resume throws").isSameAs(refusal),
                () -> assertThat(wrapped.resumedWhereItWasHeld).as("how many times the wrapped model resumed the subscription where it held it").hasValue(0),
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isTrue()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_resume_that_the_wrapped_model_refuses_throws_that_refusal_with_the_failure_of_the_decision_after_it_suppressed() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover
        Run run = new Run();
        report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;

        // And a wrapped model whose next resume throws before it reopens anything, after which the latest run of the
        // subscription cannot be told
        IllegalStateException refusal = new IllegalStateException("The wrapped model refuses the resume");
        IllegalStateException decisionFailure = new IllegalStateException("latest run unknown");
        wrapped.beforeTheNextResume = () -> {
            wrapped.latestRunThrows = decisionFailure;
            throw refusal;
        };

        // When the subscription is resumed
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        wrapped.latestRunThrows = null;

        // Then the resume throws the refusal of the wrapped model, with the failure of the decision after it suppressed
        assertAll(
                () -> assertThat(resume).as("what the resume throws").isSameAs(refusal),
                () -> assertThat(refusal.getSuppressed()).as("what the refusal suppressed").containsExactly(decisionFailure)
        );
    }

    @Test
    void a_cancel_before_what_runs_after_the_pause_leaves_nothing_to_take_over() {
        // Given a report of an open run
        HistoryLossHandling.TakeOver takeOver = report(new Run());

        // When the subscription is cancelled before what runs after the pause
        catchup.cancelSubscription(ID).block(Duration.ofSeconds(5));
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();

        // Then no replay starts
        assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse();
        reads.tryEmitEmpty();
    }

    @Test
    void a_later_report_replaces_the_takeover_an_earlier_report_proposed() {
        // Given two reports of the loss of the live start, from two open runs
        HistoryLossHandling.TakeOver earlier = report(new Run());
        HistoryLossHandling.TakeOver later = report(new Run());
        Sinks.Empty<Void> reads = reader.blockReads();

        // When what the earlier one answered runs after a pause, and then what the later one answered
        earlier.afterPause().run();
        boolean catchingUpAfterTheEarlier = catchup.isCatchingUp(ID);
        later.afterPause().run();

        // Then only the later one starts a replay
        assertAll(
                () -> assertThat(catchingUpAfterTheEarlier).as("whether a replay of the id is in flight after the earlier report's pause").isFalse(),
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight after the later report's pause").isTrue()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_pause_the_wrapped_model_refuses_while_the_takeover_waits_holds_that_takeover_paused_until_a_resume() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        wrapped.refusesToPauseWhatItHoldsPaused = true;

        // When the subscription is paused through the catch-up before what runs after the wrapped model's pause, and
        // that then runs
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));
        List<String> deliveredBeforeTheTakeover = List.copyOf(delivered);
        int replaysBeforeTheTakeover = catchupsStarted.size();
        takeOver.afterPause().run();
        Paused beforeTheResume = pausedTakeOver(deliveredBeforeTheTakeover, replaysBeforeTheTakeover);
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        awaitNoReplayInFlight(catchup);

        // Then the takeover stays parked and paused, calling the action for nothing, and once resumed replays and hands
        // over away from the lost live start
        assertAll(
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> beforeTheResume.verify(),
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(catchupsStarted).as("replays launched after the resume").hasSize(replaysBeforeTheTakeover + 1),
                () -> assertThat(delivered).as("events the action received after the resume").hasSizeGreaterThan(deliveredBeforeTheTakeover.size()),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_pause_the_wrapped_model_refused_while_the_takeover_waits_keeps_the_takeover_committed_during_a_start_that_fails_parked_and_paused_until_a_resume() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        report(run);
        wrapped.pauseSubscription(ID);
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        wrapped.startResumesPausedSubscriptions = true;
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));

        // When a start reopens the subscription in a new run, which reports the loss and has the takeover committed, and
        // then throws, so the takeover is decided as the start ends
        AtomicBoolean reopened = new AtomicBoolean();
        wrapped.afterTheNextStart = () -> {
            Run reopenedIn = (Run) requireNonNull(wrapped.latestRuns.get(ID));
            reopened.set(reopenedIn != run && wrapped.isRunning(ID));
            HistoryLossHandling.TakeOver takeOver = report(reopenedIn);
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
            throw new IllegalStateException("start failed");
        };
        List<String> deliveredBeforeTheTakeover = List.copyOf(delivered);
        int replaysBeforeTheTakeover = catchupsStarted.size();
        Throwable start = catchThrowable(() -> catchup.start(true));
        Paused beforeTheResume = pausedTakeOver(deliveredBeforeTheTakeover, replaysBeforeTheTakeover);
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        awaitNoReplayInFlight(catchup);

        // Then the takeover stays parked and paused, calling the action for nothing, and once resumed replays and hands
        // over away from the lost live start
        assertAll(
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(reopened).as("whether the start reopened the subscription in a new run").isTrue(),
                () -> assertThat(start).as("what the start throws").hasMessage("start failed"),
                () -> beforeTheResume.verify(),
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(catchupsStarted).as("replays launched after the resume").hasSize(replaysBeforeTheTakeover + 1),
                () -> assertThat(delivered).as("events the action received after the resume").hasSizeGreaterThan(deliveredBeforeTheTakeover.size()),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_takeover_committed_after_a_failed_start_of_a_subscription_paused_while_the_takeover_was_proposed_calls_the_action_for_no_event_until_a_resume() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));

        // When a start throws before the wrapped model reopens anything, and what runs after the wrapped model's pause
        // then runs
        IllegalStateException refusal = new IllegalStateException("start failed");
        wrapped.beforeTheNextStart = () -> {
            throw refusal;
        };
        Throwable start = catchThrowable(() -> catchup.start(true));
        List<String> deliveredBeforeTheTakeover = List.copyOf(delivered);
        int replaysBeforeTheTakeover = catchupsStarted.size();
        takeOver.afterPause().run();
        Paused beforeTheResume = pausedTakeOver(deliveredBeforeTheTakeover, replaysBeforeTheTakeover);
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        awaitNoReplayInFlight(catchup);

        // Then the takeover stays parked and paused, calling the action for nothing, and once resumed replays and hands
        // over away from the lost live start
        assertAll(
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(start).as("what the start throws").isSameAs(refusal),
                () -> beforeTheResume.verify(),
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(catchupsStarted).as("replays launched after the resume").hasSize(replaysBeforeTheTakeover + 1),
                () -> assertThat(delivered).as("events the action received after the resume").hasSizeGreaterThan(deliveredBeforeTheTakeover.size()),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_start_that_resumes_every_subscription_drops_a_pause_the_wrapped_model_refused_while_the_takeover_waits_so_the_takeover_proposed_during_that_start_runs() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        report(run);
        wrapped.pauseSubscription(ID);
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        wrapped.startResumesPausedSubscriptions = true;
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));

        // When a start reopens the subscription in a new run, which reports the loss and has the takeover committed
        AtomicBoolean reopened = new AtomicBoolean();
        wrapped.afterTheNextStart = () -> {
            Run reopenedIn = (Run) requireNonNull(wrapped.latestRuns.get(ID));
            reopened.set(reopenedIn != run && wrapped.isRunning(ID));
            HistoryLossHandling.TakeOver takeOver = report(reopenedIn);
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
        };
        Throwable start = catchThrowable(() -> catchup.start(true));
        awaitNoReplayInFlight(catchup);

        // Then the takeover hands over away from the lost live start and runs, as the start resumed the subscription
        assertAll(
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(reopened).as("whether the start reopened the subscription in a new run").isTrue(),
                () -> assertThat(start).as("what the start throws").isNull(),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_start_that_fails_after_an_overlapping_start_reopened_the_subscription_it_found_paused_runs_the_takeover_the_reopened_run_proposed() throws InterruptedException {
        // Given a subscription the caller paused in the run it was opened in
        Run pausedIn = new Run();
        wrapped.latestRuns.put(ID, pausedIn);
        wrapped.startResumesPausedSubscriptions = true;
        catchup.pauseSubscription(ID);

        // and a first start held in its wrapped start before that reopens the subscription, and a second start that
        // finds the subscription paused and waits for the first, whose wrapped start has the run the first reopened
        // report the loss and throws without reopening anything
        IllegalStateException refusal = new IllegalStateException("start failed");
        AtomicBoolean reportedByTheReopenedRun = new AtomicBoolean();
        CountDownLatch firstStartInside = new CountDownLatch(1);
        CountDownLatch releaseFirstStart = new CountDownLatch(1);
        wrapped.beforeTheNextStart = () -> {
            wrapped.beforeTheNextStart = () -> {
                Run reopenedIn = (Run) requireNonNull(wrapped.latestRuns.get(ID));
                reportedByTheReopenedRun.set(reopenedIn != pausedIn && wrapped.isRunning(ID));
                HistoryLossHandling.TakeOver takeOver = report(reopenedIn);
                wrapped.pauseSubscription(ID);
                takeOver.afterPause().run();
                throw refusal;
            };
            firstStartInside.countDown();
            awaitLatch(releaseFirstStart, "the first start was never released");
        };
        AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();
        Thread first = startOnAThreadOfItsOwn("first-start", firstFailure);
        awaitLatch(firstStartInside, "the first start never reached its wrapped start");
        boolean pausedAsTheSecondStartBegins = wrapped.isPaused(ID);
        AtomicReference<@Nullable Throwable> secondFailure = new AtomicReference<>();
        Thread second = startOnAThreadOfItsOwn("second-start", secondFailure);
        boolean secondWaitsForTheFirst = awaitBlockedBy(second, first);

        // When the first start reopens the subscription and returns, and the second start then fails
        releaseFirstStart.countDown();
        first.join(TimeUnit.SECONDS.toMillis(10));
        second.join(TimeUnit.SECONDS.toMillis(10));
        boolean takenOver = awaitTheTakeoverHandedOver();

        // Then the takeover runs with no resume, as the first start resumed the pause the second start found
        assertAll(
                () -> assertThat(pausedAsTheSecondStartBegins).as("whether the wrapped model held the subscription paused as the second start began").isTrue(),
                () -> assertThat(secondWaitsForTheFirst).as("whether the second start waited for the wrapped start of the first").isTrue(),
                () -> assertThat(first.isAlive()).as("whether the first start still runs").isFalse(),
                () -> assertThat(second.isAlive()).as("whether the second start still runs").isFalse(),
                () -> assertThat(firstFailure.get()).as("what the first start throws").isNull(),
                () -> assertThat(secondFailure.get()).as("what the second start throws").isSameAs(refusal),
                () -> assertThat(reportedByTheReopenedRun).as("whether the run the first start reopened reported the loss").isTrue(),
                () -> assertThat(takenOver).as("whether the takeover replay handed over without a resume").isTrue(),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_start_that_fails_after_a_resume_reopened_the_subscription_it_found_paused_runs_the_takeover_the_reopened_run_proposed() throws InterruptedException {
        // Given a subscription the caller paused in the run it was opened in
        Run pausedIn = new Run();
        wrapped.latestRuns.put(ID, pausedIn);
        catchup.pauseSubscription(ID);

        // and a start that finds the subscription paused, held in its wrapped start, which then has the subscription's
        // current run report the loss and throws without reopening anything
        IllegalStateException refusal = new IllegalStateException("start failed");
        AtomicBoolean reportedByTheResumedRun = new AtomicBoolean();
        CountDownLatch startInside = new CountDownLatch(1);
        CountDownLatch releaseStart = new CountDownLatch(1);
        wrapped.beforeTheNextStart = () -> {
            startInside.countDown();
            awaitLatch(releaseStart, "the start was never released");
            Run reportingRun = (Run) requireNonNull(wrapped.latestRuns.get(ID));
            reportedByTheResumedRun.set(reportingRun != pausedIn && wrapped.isRunning(ID));
            HistoryLossHandling.TakeOver takeOver = report(reportingRun);
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
            throw refusal;
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread starting = startOnAThreadOfItsOwn("start", startFailure);
        awaitLatch(startInside, "the start never reached its wrapped start");

        // When the caller resumes the subscription while the start is under way, and the start then fails
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        releaseStart.countDown();
        starting.join(TimeUnit.SECONDS.toMillis(10));
        boolean takenOver = awaitTheTakeoverHandedOver();

        // Then the takeover runs with no further resume, as the caller's resume lifted the pause the start found
        assertAll(
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(starting.isAlive()).as("whether the start still runs").isFalse(),
                () -> assertThat(startFailure.get()).as("what the start throws").isSameAs(refusal),
                () -> assertThat(reportedByTheResumedRun).as("whether the run the resume reopened reported the loss").isTrue(),
                () -> assertThat(takenOver).as("whether the takeover replay handed over without a further resume").isTrue(),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_start_that_fails_keeps_the_takeover_paused_when_the_subscription_was_paused_again_after_an_overlapping_start_reopened_it() throws InterruptedException {
        // Given a subscription the caller paused in the run it was opened in
        Run pausedIn = new Run();
        wrapped.latestRuns.put(ID, pausedIn);
        wrapped.startResumesPausedSubscriptions = true;
        catchup.pauseSubscription(ID);

        // and a first start held in its wrapped start once that reopened the subscription, which the caller then pauses
        // again, and a second start that finds that pause and waits for the first, whose wrapped start reopens the
        // subscription, has the run it opened report the loss and throws
        IllegalStateException refusal = new IllegalStateException("start failed");
        AtomicReference<@Nullable NativeRun> reopenedByTheFirst = new AtomicReference<>();
        AtomicBoolean reportedByTheRunTheSecondReopened = new AtomicBoolean();
        CountDownLatch firstStartReopened = new CountDownLatch(1);
        CountDownLatch releaseFirstStart = new CountDownLatch(1);
        wrapped.beforeTheNextStart = () -> wrapped.afterTheNextStart = () -> {
            Run reopenedIn = (Run) requireNonNull(wrapped.latestRuns.get(ID));
            reportedByTheRunTheSecondReopened.set(reopenedIn != reopenedByTheFirst.get() && wrapped.isRunning(ID));
            HistoryLossHandling.TakeOver takeOver = report(reopenedIn);
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
            throw refusal;
        };
        wrapped.afterTheNextStart = () -> {
            reopenedByTheFirst.set(wrapped.latestRuns.get(ID));
            firstStartReopened.countDown();
            awaitLatch(releaseFirstStart, "the first start was never released");
        };
        AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();
        Thread first = startOnAThreadOfItsOwn("first-start", firstFailure);
        awaitLatch(firstStartReopened, "the first start never reopened the subscription");
        boolean reopenedInANewRun = wrapped.isRunning(ID) && reopenedByTheFirst.get() != pausedIn;
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));
        boolean pausedInTheReopenedRun = wrapped.isPaused(ID) && wrapped.latestRuns.get(ID) == reopenedByTheFirst.get();
        AtomicReference<@Nullable Throwable> secondFailure = new AtomicReference<>();
        Thread second = startOnAThreadOfItsOwn("second-start", secondFailure);
        boolean secondWaitsForTheFirst = awaitBlockedBy(second, first);
        List<String> deliveredBeforeTheTakeover = List.copyOf(delivered);
        int replaysBeforeTheTakeover = catchupsStarted.size();

        // When the first start returns, and the second start then fails
        releaseFirstStart.countDown();
        first.join(TimeUnit.SECONDS.toMillis(10));
        second.join(TimeUnit.SECONDS.toMillis(10));
        Paused beforeTheResume = pausedTakeOver(deliveredBeforeTheTakeover, replaysBeforeTheTakeover);
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        awaitNoReplayInFlight(catchup);

        // Then the takeover stays parked and paused, as the pause asked after the first start reopened the subscription
        // was still in force when the second start reopened it, and once resumed replays and hands over
        assertAll(
                () -> assertThat(reopenedInANewRun).as("whether the first start reopened the subscription in a new run").isTrue(),
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(pausedInTheReopenedRun).as("whether the wrapped model held the run the first start reopened paused").isTrue(),
                () -> assertThat(secondWaitsForTheFirst).as("whether the second start waited for the wrapped start of the first").isTrue(),
                () -> assertThat(first.isAlive()).as("whether the first start still runs").isFalse(),
                () -> assertThat(second.isAlive()).as("whether the second start still runs").isFalse(),
                () -> assertThat(firstFailure.get()).as("what the first start throws").isNull(),
                () -> assertThat(secondFailure.get()).as("what the second start throws").isSameAs(refusal),
                () -> assertThat(reportedByTheRunTheSecondReopened).as("whether the run the second start reopened reported the loss").isTrue(),
                () -> beforeTheResume.verify(),
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(catchupsStarted).as("replays launched after the resume").hasSize(replaysBeforeTheTakeover + 1),
                () -> assertThat(delivered).as("events the action received after the resume").hasSizeGreaterThan(deliveredBeforeTheTakeover.size()),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_start_that_fails_after_an_overlapping_start_reopened_the_subscription_while_it_read_the_pause_it_found_runs_the_takeover_the_reopened_run_proposed() throws InterruptedException {
        // Given a subscription the caller paused in the run it was opened in
        Run pausedIn = new Run();
        wrapped.latestRuns.put(ID, pausedIn);
        wrapped.startResumesPausedSubscriptions = true;
        catchup.pauseSubscription(ID);

        // and a first start held in its wrapped start before that reopens the subscription, and a second start held once
        // it read that pause, whose wrapped start throws without reopening anything
        IllegalStateException refusal = new IllegalStateException("start failed");
        AtomicReference<@Nullable Run> reopenedByTheFirst = new AtomicReference<>();
        AtomicBoolean pausedAsTheSecondReadIt = new AtomicBoolean();
        CountDownLatch firstStartInside = new CountDownLatch(1);
        CountDownLatch releaseFirstStart = new CountDownLatch(1);
        CountDownLatch firstStartReopened = new CountDownLatch(1);
        CountDownLatch secondStartReadThePause = new CountDownLatch(1);
        CountDownLatch releaseSecondStart = new CountDownLatch(1);
        wrapped.beforeTheNextStart = () -> {
            wrapped.beforeTheNextStart = () -> {
                throw refusal;
            };
            firstStartInside.countDown();
            awaitLatch(releaseFirstStart, "the first start was never released");
        };
        wrapped.afterTheNextStart = () -> {
            Run reopenedIn = (Run) requireNonNull(wrapped.latestRuns.get(ID));
            reopenedByTheFirst.set(reopenedIn);
            firstStartReopened.countDown();
            HistoryLossHandling.TakeOver takeOver = report(reopenedIn);
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
        };
        wrapped.whenAskedWhetherPaused = paused -> {
            if (Thread.currentThread().getName().equals("second-start") && secondStartReadThePause.getCount() > 0) {
                pausedAsTheSecondReadIt.set(paused);
                secondStartReadThePause.countDown();
                awaitLatch(releaseSecondStart, "the second start was never released");
            }
        };
        AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();
        Thread first = startOnAThreadOfItsOwn("first-start", firstFailure);
        awaitLatch(firstStartInside, "the first start never reached its wrapped start");
        AtomicReference<@Nullable Throwable> secondFailure = new AtomicReference<>();
        Thread second = startOnAThreadOfItsOwn("second-start", secondFailure);
        awaitLatch(secondStartReadThePause, "the second start never read the pause");
        List<String> deliveredBeforeTheTakeover = List.copyOf(delivered);
        int replaysBeforeTheTakeover = catchupsStarted.size();

        // When the first start reopens the subscription before the second reads the run it found paused, has the run it
        // opened report the loss and pause, and returns, and the second start then fails
        releaseFirstStart.countDown();
        awaitLatch(firstStartReopened, "the first start never reopened the subscription");
        releaseSecondStart.countDown();
        first.join(TimeUnit.SECONDS.toMillis(10));
        second.join(TimeUnit.SECONDS.toMillis(10));
        boolean takenOver = awaitTheTakeoverHandedOver();

        // Then the takeover runs with no resume, as the pause the second start found was in the run the first start
        // replaced, and the pause of the reopened run came from the loss it reported
        assertAll(
                () -> assertThat(pausedAsTheSecondReadIt).as("whether the second start read the subscription paused").isTrue(),
                () -> assertThat(reopenedByTheFirst.get()).as("the run the first start reopened the subscription in").isNotNull().isNotSameAs(pausedIn),
                () -> assertThat(first.isAlive()).as("whether the first start still runs").isFalse(),
                () -> assertThat(second.isAlive()).as("whether the second start still runs").isFalse(),
                () -> assertThat(firstFailure.get()).as("what the first start throws").isNull(),
                () -> assertThat(secondFailure.get()).as("what the second start throws").isSameAs(refusal),
                () -> assertThat(takenOver).as("whether the takeover replay handed over without a resume").isTrue(),
                () -> assertThat(catchupsStarted).as("replays launched without a resume").hasSize(replaysBeforeTheTakeover + 1),
                () -> assertThat(delivered).as("events the action received without a resume").hasSizeGreaterThan(deliveredBeforeTheTakeover.size()),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_resume_after_a_pause_the_wrapped_model_refused_while_the_takeover_waits_drops_that_pause_so_the_takeover_the_reopened_run_proposes_runs() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));

        // When the subscription is resumed, which reopens it in a new run, and that run reports the loss and has the
        // takeover committed
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        Run reopenedIn = (Run) requireNonNull(wrapped.latestRuns.get(ID));
        boolean reopened = reopenedIn != run && wrapped.isRunning(ID);
        HistoryLossHandling.TakeOver takeOver = report(reopenedIn);
        wrapped.pauseSubscription(ID);
        takeOver.afterPause().run();
        awaitNoReplayInFlight(catchup);

        // Then the takeover hands over away from the lost live start and runs, as the resume dropped the pause
        assertAll(
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(reopened).as("whether the resume reopened the subscription in a new run").isTrue(),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_resume_the_wrapped_model_refuses_after_a_pause_it_refused_while_the_takeover_waits_leaves_that_pause_holding_the_takeover_paused_until_a_resume() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));

        // When a resume the wrapped model refuses before it reopens anything comes before what runs after that pause,
        // and that then runs
        IllegalStateException refusal = new IllegalStateException("The wrapped model refuses the resume");
        wrapped.beforeTheNextResume = () -> {
            throw refusal;
        };
        Throwable refusedResume = catchThrowable(() -> catchup.resumeSubscription(ID));
        List<String> deliveredBeforeTheTakeover = List.copyOf(delivered);
        int replaysBeforeTheTakeover = catchupsStarted.size();
        takeOver.afterPause().run();
        Paused beforeTheResume = pausedTakeOver(deliveredBeforeTheTakeover, replaysBeforeTheTakeover);
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID));
        awaitNoReplayInFlight(catchup);

        // Then the takeover stays parked and paused, calling the action for nothing, and once resumed replays and hands
        // over away from the lost live start
        assertAll(
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(refusedResume).as("what the refused resume throws").isSameAs(refusal),
                () -> beforeTheResume.verify(),
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(catchupsStarted).as("replays launched after the resume").hasSize(replaysBeforeTheTakeover + 1),
                () -> assertThat(delivered).as("events the action received after the resume").hasSizeGreaterThan(deliveredBeforeTheTakeover.size()),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_start_that_resumes_every_subscription_drops_a_pause_the_wrapped_model_refused_while_the_takeover_waits_after_a_resume_it_refused_during_that_start() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        wrapped.startResumesPausedSubscriptions = true;
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));

        // When a start comes, during which a resume the wrapped model refuses before it reopens anything comes, and the
        // start then reopens the subscription in a new run, which reports the loss and has the takeover committed
        IllegalStateException refusal = new IllegalStateException("The wrapped model refuses the resume");
        AtomicReference<Throwable> refusedResume = new AtomicReference<>();
        wrapped.beforeTheNextStart = () -> {
            wrapped.beforeTheNextResume = () -> {
                throw refusal;
            };
            refusedResume.set(catchThrowable(() -> catchup.resumeSubscription(ID)));
        };
        AtomicBoolean reopened = new AtomicBoolean();
        wrapped.afterTheNextStart = () -> {
            Run reopenedIn = (Run) requireNonNull(wrapped.latestRuns.get(ID));
            reopened.set(reopenedIn != run && wrapped.isRunning(ID));
            HistoryLossHandling.TakeOver takeOver = report(reopenedIn);
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
        };
        Throwable start = catchThrowable(() -> catchup.start(true));
        awaitNoReplayInFlight(catchup);

        // Then the takeover hands over away from the lost live start and runs, as the start resumed the subscription
        assertAll(
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(refusedResume.get()).as("what the resume during the start throws").isSameAs(refusal),
                () -> assertThat(reopened).as("whether the start reopened the subscription in a new run").isTrue(),
                () -> assertThat(start).as("what the start throws").isNull(),
                () -> assertThat(wrapped.resumedAt).as("where the takeover handed over").hasSize(1).doesNotContain(liveStart),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue()
        );
    }

    @Test
    void a_restart_drops_the_takeover_a_pause_the_wrapped_model_refused_held_paused() {
        // Given a report of an open run, which the wrapped model then pauses for the takeover and refuses a pause of
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        wrapped.startResumesPausedSubscriptions = true;
        catchup.pauseSubscription(ID);

        // When the subscription is stopped and started again, and what runs after the wrapped model's pause runs
        catchup.stop();
        catchup.start(true);
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();

        // Then the stale takeover pauses nothing again and starts no replay
        assertAll(
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue(),
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_second_resume_after_the_reporting_run_closed_keeps_the_takeover_a_first_resume_applied() {
        // Given a report of an open run, and a first resume that applies the proposed takeover and finds its replay in flight
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        Throwable firstResume = catchThrowable(() -> catchup.resumeSubscription(ID));

        // And the wrapped model then paused the reporting run, which is closed, and a second resume came before what runs after that pause
        wrapped.pauseSubscription(ID);
        run.open = false;
        Throwable secondResume = catchThrowable(() -> catchup.resumeSubscription(ID));
        takeOver.afterPause().run();

        // Then the takeover replay the first resume registered runs once and hands the subscription back to live delivery
        assertAll(
                () -> assertThat(firstResume).as("what the first resume throws").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(secondResume).as("what the second resume throws").isInstanceOf(SubscriptionAlreadyRunningException.class)
        );
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(wrapped.resumedAt).as("where the takeover replays handed over").hasSize(1).doesNotContain(liveStart));
        awaitNoReplayInFlight(catchup);
        wrapped.deliver(OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId("after").withSource(URI.create("urn:test")).withType("type").build(), reader.head + 1));
        assertAll(
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue(),
                () -> assertThat(delivered).as("which events reached the action").contains("after")
        );
    }

    @Test
    void a_start_runs_once_the_takeover_a_resume_applied_and_a_pause_held_as_it_closed_the_reporting_run() {
        // Given a report of an open run
        Run run = new Run();
        report(run);
        wrapped.startResumesPausedSubscriptions = true;

        // And a pause that found no replay of the id in flight, which reaches the wrapped model only once a resume applied
        // the takeover, and then closes the reporting run, so the wrapped model never runs what it answered after the pause
        AtomicReference<Throwable> resume = new AtomicReference<>();
        wrapped.beforeTheNextPause = () -> {
            resume.set(catchThrowable(() -> catchup.resumeSubscription(ID)));
            run.open = false;
        };
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));
        int catchupsBeforeTheStart = catchupsStarted.size();

        // When the model is started, resuming every subscription
        catchup.start(true);
        int catchupsTheStartLaunched = catchupsStarted.size() - catchupsBeforeTheStart;

        // Then the takeover replay the resume registered runs once and hands the subscription back to live delivery
        assertAll(
                () -> assertThat(resume.get()).as("what the resume throws").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(catchupsTheStartLaunched).as("how many replays the start launched").isEqualTo(1)
        );
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(wrapped.resumedAt).as("where the takeover replays handed over").hasSize(1).doesNotContain(liveStart));
        awaitNoReplayInFlight(catchup);
        wrapped.deliver(OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId("after").withSource(URI.create("urn:test")).withType("type").build(), reader.head + 1));
        assertAll(
                () -> assertThat(catchupsStarted).as("the replays started since the start").hasSize(catchupsBeforeTheStart + 1),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue(),
                () -> assertThat(delivered).as("which events reached the action").contains("after")
        );
    }

    @Test
    void a_start_after_one_that_threw_runs_once_the_takeover_a_resume_applied_and_a_pause_held_as_it_closed_the_reporting_run() {
        // Given a report of an open run
        Run run = new Run();
        report(run);
        wrapped.startResumesPausedSubscriptions = true;

        // And a pause that found no replay of the id in flight, which reaches the wrapped model only once a resume applied
        // the takeover, and then closes the reporting run, so the wrapped model never runs what it answered after the pause
        AtomicReference<Throwable> resume = new AtomicReference<>();
        wrapped.beforeTheNextPause = () -> {
            resume.set(catchThrowable(() -> catchup.resumeSubscription(ID)));
            run.open = false;
        };
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));
        int catchupsBeforeTheStarts = catchupsStarted.size();

        // When the model is started, resuming every subscription, in a wrapped model whose first start throws, and is
        // then started again
        IllegalStateException refusal = new IllegalStateException("start refused");
        wrapped.beforeTheNextStart = () -> {
            throw refusal;
        };
        Throwable firstStart = catchThrowable(() -> catchup.start(true));
        catchup.start(true);
        int catchupsTheStartsLaunched = catchupsStarted.size() - catchupsBeforeTheStarts;

        // Then the takeover replay the resume registered runs once the second start ends and hands the subscription back
        // to live delivery
        assertAll(
                () -> assertThat(resume.get()).as("what the resume throws").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(firstStart).as("what the first start throws").isSameAs(refusal),
                () -> assertThat(catchupsTheStartsLaunched).as("how many replays the starts launched").isEqualTo(1)
        );
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(wrapped.resumedAt).as("where the takeover replays handed over").hasSize(1).doesNotContain(liveStart));
        awaitNoReplayInFlight(catchup);
        wrapped.deliver(OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId("after").withSource(URI.create("urn:test")).withType("type").build(), reader.head + 1));
        assertAll(
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs").isTrue(),
                () -> assertThat(delivered).as("which events reached the action").contains("after")
        );
    }

    @Test
    void a_report_whose_run_a_start_replaced_takes_nothing_over_when_what_runs_after_the_pause_comes_during_that_start() {
        // Given a report of an open run
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.startResumesPausedSubscriptions = true;

        // And a wrapped model that pauses and closes the reporting run as it starts, reopens the subscription in a run
        // that replaces it, and only then runs what it answered after the pause
        wrapped.beforeTheNextStart = () -> {
            wrapped.pauseSubscription(ID);
            run.open = false;
        };
        wrapped.afterTheNextStart = () -> takeOver.afterPause().run();
        Sinks.Empty<Void> reads = reader.blockReads();
        int catchupsBeforeTheStart = catchupsStarted.size();

        // When the model is started, resuming every subscription
        catchup.start(true);

        // Then no replay takes the loss over, and the run that replaced the reporting one reads on uninterrupted
        assertAll(
                () -> assertThat(catchupsStarted).as("the replays started since the start").hasSize(catchupsBeforeTheStart),
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse(),
                () -> assertThat(wrapped.isRunning(ID)).as("whether the wrapped model runs the subscription").isTrue(),
                () -> assertThat(wrapped.resumedAt).as("where a takeover replay handed over").isEmpty()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_report_whose_run_a_start_replaced_takes_nothing_over_when_a_pause_closes_the_replacing_run_before_the_start_ends() {
        // Given a report of an open run
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.startResumesPausedSubscriptions = true;

        // And a wrapped model that pauses and closes the reporting run as it starts, runs what it answered after the
        // pause, reopens the subscription in a run that replaces it, and pauses the subscription again, closing that run,
        // before the start ends
        wrapped.beforeTheNextStart = () -> {
            wrapped.pauseSubscription(ID);
            run.open = false;
            takeOver.afterPause().run();
        };
        wrapped.afterTheNextStart = () -> wrapped.pauseSubscription(ID);
        Sinks.Empty<Void> reads = reader.blockReads();
        int catchupsBeforeTheStart = catchupsStarted.size();

        // When the model is started, resuming every subscription
        catchup.start(true);

        // Then no replay takes the loss over, and the proposal for the closed run commits nothing
        assertAll(
                () -> assertThat(catchupsStarted).as("the replays started since the start").hasSize(catchupsBeforeTheStart),
                () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse(),
                () -> assertThat(wrapped.resumedAt).as("where a takeover replay handed over").isEmpty()
        );
        reads.tryEmitEmpty();
    }

    @Test
    void a_report_whose_run_a_start_replaced_takes_nothing_over_when_a_resume_comes_while_the_start_reopens_the_subscription() {
        // Given a report of an open run
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.startResumesPausedSubscriptions = true;

        // And a wrapped model that stalls as it starts, while a resume of the subscription comes on another thread and the
        // reporting run is still open, and only then pauses and closes that run, runs what it answered after the pause, and
        // reopens the subscription in a run that replaces it, which reports no loss
        AtomicReference<Throwable> resume = new AtomicReference<>();
        AtomicReference<Boolean> catchingUpAfterTheResume = new AtomicReference<>();
        wrapped.beforeTheNextStart = () -> {
            CompletableFuture.runAsync(() -> {
                resume.set(catchThrowable(() -> catchup.resumeSubscription(ID)));
                catchingUpAfterTheResume.set(catchup.isCatchingUp(ID));
            }).orTimeout(5, TimeUnit.SECONDS).join();
            wrapped.pauseSubscription(ID);
            run.open = false;
            takeOver.afterPause().run();
        };
        Sinks.Empty<Void> reads = reader.blockReads();
        int catchupsBeforeTheStart = catchupsStarted.size();

        // When the model is started, resuming every subscription, and the subscription is then paused and resumed
        catchup.start(true);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));
        Throwable resumeAfterThePause = catchThrowable(() -> catchup.resumeSubscription(ID));

        // Then the resume that came during the start launched no replay, and the report of the replaced run takes nothing
        // over, so the last resume goes to the wrapped model, where the replacing run held the subscription
        try {
            assertAll(
                    () -> assertThat(resume.get()).as("what the resume during the start throws").isInstanceOf(SubscriptionAlreadyRunningException.class),
                    () -> assertThat(catchingUpAfterTheResume.get()).as("whether a replay of the id was in flight after the resume during the start").isFalse(),
                    () -> assertThat(pause).as("what the pause throws").isNull(),
                    () -> assertThat(resumeAfterThePause).as("what the resume after the pause throws").isNull(),
                    () -> assertThat(catchupsStarted).as("the replays started since the start").hasSize(catchupsBeforeTheStart),
                    () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse(),
                    () -> assertThat(wrapped.resumedWhereItWasHeld).as("how many times the wrapped model resumed the subscription where it held it").hasValue(1),
                    () -> assertThat(wrapped.resumedAt).as("where a takeover replay handed over").isEmpty(),
                    () -> assertThat(wrapped.isRunning(ID)).as("whether the wrapped model runs the subscription").isTrue()
            );
        } finally {
            reads.tryEmitEmpty();
        }
    }

    @Test
    void a_report_whose_run_a_start_replaced_takes_nothing_over_when_a_resume_of_the_cancelled_registration_returns_during_that_start() {
        // Given a resume of the paused subscription that stalls inside the wrapped model on another thread
        catchup.pauseSubscription(ID);
        CompletableFuture<Void> resumeEntered = new CompletableFuture<>();
        CompletableFuture<Void> resumeReleased = new CompletableFuture<>();
        wrapped.beforeTheNextResume = () -> {
            resumeEntered.complete(null);
            resumeReleased.orTimeout(5, TimeUnit.SECONDS).join();
        };
        AtomicReference<Throwable> staleResume = new AtomicReference<>();
        CompletableFuture<Void> staleResumeReturned = CompletableFuture.runAsync(() -> staleResume.set(catchThrowable(() -> catchup.resumeSubscription(ID))));
        resumeEntered.orTimeout(5, TimeUnit.SECONDS).join();

        // And the subscription cancelled and subscribed again meanwhile
        catchup.cancelSubscription(ID).block(Duration.ofSeconds(5));
        subscribeAndAwaitTheHandover();

        // And a wrapped model that, as it starts, takes a report of the new registration's open run, lets the stalled
        // resume return, then pauses and closes the reporting run, runs what it answered after the pause, and reopens the
        // subscription in a run that replaces it
        Run run = new Run();
        wrapped.startResumesPausedSubscriptions = true;
        wrapped.beforeTheNextStart = () -> {
            HistoryLossHandling.TakeOver takeOver = report(run);
            resumeReleased.complete(null);
            staleResumeReturned.orTimeout(5, TimeUnit.SECONDS).join();
            wrapped.pauseSubscription(ID);
            run.open = false;
            takeOver.afterPause().run();
        };
        Sinks.Empty<Void> reads = reader.blockReads();
        int catchupsBeforeTheStart = catchupsStarted.size();

        // When the model is started, resuming every subscription
        catchup.start(true);

        // Then the stalled resume reopened nothing, no replay takes the loss over, and the run that replaced the
        // reporting one reads on uninterrupted
        try {
            assertAll(
                    () -> assertThat(staleResume.get()).as("what the stalled resume throws").isInstanceOf(SubscriptionAlreadyRunningException.class),
                    () -> assertThat(catchupsStarted).as("the replays started since the start").hasSize(catchupsBeforeTheStart),
                    () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse(),
                    () -> assertThat(wrapped.isRunning(ID)).as("whether the wrapped model runs the subscription").isTrue(),
                    () -> assertThat(wrapped.resumedAt).as("where a takeover replay handed over").isEmpty()
            );
        } finally {
            reads.tryEmitEmpty();
        }
    }

    @Test
    void a_report_of_a_registration_put_in_while_a_start_reopens_the_subscription_takes_nothing_over_once_that_start_replaced_its_run() {
        // Given a wrapped model that, as it starts, waits for the subscription to be cancelled and subscribed again on
        // another thread, takes a report of the new registration's open run, then pauses and closes that run
        Run run = new Run();
        AtomicReference<HistoryLossHandling.TakeOver> takeOver = new AtomicReference<>();
        AtomicReference<Sinks.Empty<Void>> reads = new AtomicReference<>();
        AtomicReference<Integer> catchupsBeforeTheReport = new AtomicReference<>();
        wrapped.startResumesPausedSubscriptions = true;
        wrapped.beforeTheNextStart = () -> {
            CompletableFuture.runAsync(() -> {
                catchup.cancelSubscription(ID).block(Duration.ofSeconds(5));
                subscribeAndAwaitTheHandover();
            }).orTimeout(5, TimeUnit.SECONDS).join();
            reads.set(reader.blockReads());
            catchupsBeforeTheReport.set(catchupsStarted.size());
            takeOver.set(report(run));
            wrapped.pauseSubscription(ID);
            run.open = false;
        };

        // And that reopens the subscription in a run that replaces the reporting one, and only then runs what it answered
        // after the pause
        wrapped.afterTheNextStart = () -> takeOver.get().afterPause().run();

        // When the model is started, resuming every subscription
        catchup.start(true);

        // Then no replay takes the loss over, and the run that replaced the reporting one reads on uninterrupted
        try {
            assertAll(
                    () -> assertThat(catchupsStarted).as("the replays started since the report").hasSize(catchupsBeforeTheReport.get()),
                    () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse(),
                    () -> assertThat(wrapped.isRunning(ID)).as("whether the wrapped model runs the subscription").isTrue(),
                    () -> assertThat(wrapped.resumedAt).as("where a takeover replay handed over").isEmpty()
            );
        } finally {
            Sinks.Empty<Void> blocked = reads.get();
            if (blocked != null) {
                blocked.tryEmitEmpty();
            }
        }
    }

    @Test
    void a_report_of_a_registration_put_in_while_a_start_reopens_an_id_it_found_no_owner_of_takes_nothing_over_once_that_start_replaced_its_run() {
        // Given a subscription cancelled before the start, so the start finds no owner of the id
        catchup.cancelSubscription(ID).block(Duration.ofSeconds(5));

        // And a wrapped model that, as it starts, waits for the subscription to be subscribed again on another thread,
        // takes a report of the new registration's open run, then pauses and closes that run
        Run run = new Run();
        AtomicReference<HistoryLossHandling.TakeOver> takeOver = new AtomicReference<>();
        AtomicReference<Sinks.Empty<Void>> reads = new AtomicReference<>();
        AtomicReference<Integer> catchupsBeforeTheReport = new AtomicReference<>();
        wrapped.startResumesPausedSubscriptions = true;
        wrapped.beforeTheNextStart = () -> {
            CompletableFuture.runAsync(this::subscribeAndAwaitTheHandover).orTimeout(5, TimeUnit.SECONDS).join();
            reads.set(reader.blockReads());
            catchupsBeforeTheReport.set(catchupsStarted.size());
            takeOver.set(report(run));
            wrapped.pauseSubscription(ID);
            run.open = false;
        };

        // And that reopens the subscription in a run that replaces the reporting one, and only then runs what it answered
        // after the pause
        wrapped.afterTheNextStart = () -> takeOver.get().afterPause().run();

        // When the model is started, resuming every subscription
        catchup.start(true);

        // Then no replay takes the loss over, and the run that replaced the reporting one reads on uninterrupted
        try {
            assertAll(
                    () -> assertThat(catchupsStarted).as("the replays started since the report").hasSize(catchupsBeforeTheReport.get()),
                    () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight").isFalse(),
                    () -> assertThat(wrapped.isRunning(ID)).as("whether the wrapped model runs the subscription").isTrue(),
                    () -> assertThat(wrapped.resumedAt).as("where a takeover replay handed over").isEmpty()
            );
        } finally {
            Sinks.Empty<Void> blocked = reads.get();
            if (blocked != null) {
                blocked.tryEmitEmpty();
            }
        }
    }

    @Test
    void a_start_that_throws_after_a_pause_and_a_resume_of_a_replay_in_flight_leaves_that_replay_to_hand_over_running() {
        // Given a takeover replay in flight, whose reads wait, and a pause of the subscription during it
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();
        boolean catchingUpBeforeThePause = catchup.isCatchingUp(ID);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));

        // And a wrapped model whose start throws once the subscription was paused and resumed again during it
        AtomicReference<Throwable> pauseDuringTheStart = new AtomicReference<>();
        AtomicReference<Throwable> resumeDuringTheStart = new AtomicReference<>();
        IllegalStateException refusal = new IllegalStateException("start refused");
        wrapped.beforeTheNextStart = () -> {
            pauseDuringTheStart.set(catchThrowable(() -> catchup.pauseSubscription(ID)));
            resumeDuringTheStart.set(catchThrowable(() -> catchup.resumeSubscription(ID)));
            throw refusal;
        };

        // When the model is started, resuming every subscription, and the replay then reads on and hands over
        Throwable start = catchThrowable(() -> catchup.start(true));
        reads.tryEmitEmpty();
        awaitNoReplayInFlight(catchup);
        wrapped.deliver(OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId("after").withSource(URI.create("urn:test")).withType("type").build(), reader.head + 1));

        // Then the replay hands over to a subscription that runs, since the resume undid the pause the start cleared
        assertAll(
                () -> assertThat(catchingUpBeforeThePause).as("whether a replay of the id is in flight before the pause").isTrue(),
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(pauseDuringTheStart.get()).as("what the pause during the start throws").isNull(),
                () -> assertThat(resumeDuringTheStart.get()).as("what the resume during the start throws").isNull(),
                () -> assertThat(start).as("what the start throws").isSameAs(refusal),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                () -> assertThat(wrapped.isRunning(ID)).as("whether the wrapped model runs the subscription").isTrue(),
                () -> assertThat(delivered).as("which events reached the action").contains("after")
        );
    }

    @Test
    void a_pause_asked_during_a_start_that_reopens_and_then_throws_holds_the_subscription_whose_replay_hands_over_during_that_start_paused_until_a_resume() {
        verifiesAPauseAskedDuringAStartHoldsTheSubscriptionItsReplayHandsOverDuringThatStartPaused(true);
    }

    @Test
    void a_pause_asked_during_a_start_that_reopens_and_then_returns_holds_the_subscription_whose_replay_hands_over_during_that_start_paused_until_a_resume() {
        verifiesAPauseAskedDuringAStartHoldsTheSubscriptionItsReplayHandsOverDuringThatStartPaused(false);
    }

    private void verifiesAPauseAskedDuringAStartHoldsTheSubscriptionItsReplayHandsOverDuringThatStartPaused(boolean startThrows) {
        // Given a replay of another subscription in flight with no pause, whose reads wait
        String other = "other";
        List<String> otherReceived = new CopyOnWriteArrayList<>();
        Sinks.Empty<Void> reads = reader.blockReads();
        AtomicReference<Throwable> pauseDuringTheStart = new AtomicReference<>();
        catchup.subscribe(other, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            otherReceived.add(cloudEvent.getId());
            // A pause asked for while the last replayed event is handled leaves the replay no event to hold, so it
            // hands over paused
            if (cloudEvent.getId().equals("e3")) {
                pauseDuringTheStart.set(catchThrowable(() -> catchup.pauseSubscription(other)));
            }
            return Mono.empty();
        });
        boolean catchingUpBeforeTheStart = catchup.isCatchingUp(other);

        // And a wrapped start during which its replay reads on and the caller pauses it, and which then reopens what
        // the wrapped model holds paused
        wrapped.startResumesPausedSubscriptions = true;
        wrapped.beforeTheNextStart = () -> reads.tryEmitEmpty();
        IllegalStateException refusal = new IllegalStateException("start failed");
        if (startThrows) {
            wrapped.afterTheNextStart = () -> {
                throw refusal;
            };
        }

        // When the model is started, resuming every subscription, and a live event comes once the replay handed over
        Throwable start = catchThrowable(() -> catchup.start(true));
        await().atMost(Duration.ofSeconds(10)).until(() -> !catchup.isCatchingUp(other));
        wrapped.deliver(OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId("live").withSource(URI.create("urn:test")).withType("type").build(), reader.head + 1));
        boolean pausedBeforeTheResume = catchup.isPaused(other);
        boolean wrappedPausedBeforeTheResume = wrapped.isPaused(other);
        List<String> receivedBeforeTheResume = List.copyOf(otherReceived);
        Throwable resume = catchThrowable(() -> catchup.resumeSubscription(other));
        wrapped.deliver(OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId("after").withSource(URI.create("urn:test")).withType("type").build(), reader.head + 2));

        // Then the subscription stays paused and its action gets no live event until the resume
        assertAll(
                () -> assertThat(catchingUpBeforeTheStart).as("whether a replay of " + other + " is in flight before the start").isTrue(),
                () -> assertThat(pauseDuringTheStart.get()).as("what the pause during the start throws").isNull(),
                () -> assertThat(start).as("what the start throws").isSameAs(startThrows ? refusal : null),
                () -> assertThat(pausedBeforeTheResume).as("whether " + other + " is paused before the resume").isTrue(),
                () -> assertThat(wrappedPausedBeforeTheResume).as("whether the wrapped model holds " + other + " paused before the resume").isTrue(),
                () -> assertThat(receivedBeforeTheResume).as("events the action of " + other + " received before the resume").containsExactly("e1", "e2", "e3"),
                () -> assertThat(resume).as("what the resume throws").isNull(),
                () -> assertThat(otherReceived).as("events the action of " + other + " received").containsExactly("e1", "e2", "e3", "after")
        );
    }

    @Test
    void a_report_after_a_start_that_threw_as_it_found_the_subscriptions_to_reopen_takes_the_loss_over() {
        // Given two subscriptions, each with a report of an open run
        String other = "other";
        Checkpoint otherLiveStart = subscribeAndAwaitTheHandover(other);
        Run run = new Run();
        Run otherRun = new Run();
        report(ID, liveStart, run);
        report(other, otherLiveStart, otherRun);

        // And runs of which the first the start asks whether it is open answers, and the second throws
        AtomicInteger asks = new AtomicInteger();
        AtomicReference<@Nullable String> answeredFirst = new AtomicReference<>();
        Function<String, Runnable> answersFirstThenThrows = subscriptionId -> () -> {
            int ask = asks.getAndIncrement();
            if (ask == 0) {
                answeredFirst.set(subscriptionId);
            } else if (ask == 1) {
                throw new IllegalStateException("run of " + subscriptionId + " unknown");
            }
        };
        run.whenAsked = answersFirstThenThrows.apply(ID);
        otherRun.whenAsked = answersFirstThenThrows.apply(other);

        // When the model is started, resuming every subscription, and the subscription whose run answered then reports
        // an open run, which the wrapped model pauses before it runs what it answered after the pause
        catchThrowable(() -> catchup.start(true));
        String answered = answeredFirst.get() == null ? ID : requireNonNull(answeredFirst.get());
        Checkpoint answeredLiveStart = answered.equals(ID) ? liveStart : otherLiveStart;
        Sinks.Empty<Void> reads = reader.blockReads();
        HistoryLossHandling.TakeOver takeOver = report(answered, answeredLiveStart, new Run());
        wrapped.pauseSubscription(answered);
        takeOver.afterPause().run();

        // Then a replay takes the loss over
        try {
            assertThat(catchup.isCatchingUp(answered)).as("whether a replay of " + answered + " is in flight after the pause").isTrue();
        } finally {
            reads.tryEmitEmpty();
        }
    }

    @Test
    void a_report_after_a_start_that_threw_as_it_decided_what_waited_for_it_takes_the_loss_over() {
        // Given two subscriptions, each with a report of an open run
        String other = "other";
        Checkpoint otherLiveStart = subscribeAndAwaitTheHandover(other);
        report(ID, liveStart, new Run());
        report(other, otherLiveStart, new Run());

        // And a wrapped model that, once started, throws as the latest run of the first subscription is asked for
        wrapped.afterTheNextStart = () -> wrapped.latestRunThrowsOnce.set(true);

        // When the model is started, resuming every subscription, and the subscription decided second then reports an
        // open run, which the wrapped model pauses before it runs what it answered after the pause
        catchThrowable(() -> catchup.start(true));
        wrapped.latestRunThrowsOnce.set(false);
        String undecided = ID.equals(wrapped.latestRunThrewFor.get()) ? other : ID;
        Checkpoint undecidedLiveStart = undecided.equals(ID) ? liveStart : otherLiveStart;
        Sinks.Empty<Void> reads = reader.blockReads();
        HistoryLossHandling.TakeOver takeOver = report(undecided, undecidedLiveStart, new Run());
        wrapped.pauseSubscription(undecided);
        takeOver.afterPause().run();

        // Then a replay takes the loss over
        try {
            assertThat(catchup.isCatchingUp(undecided)).as("whether a replay of " + undecided + " is in flight after the pause").isTrue();
        } finally {
            reads.tryEmitEmpty();
        }
    }

    @Test
    void a_report_after_a_start_of_a_stopped_model_that_threw_and_a_start_after_it_takes_the_loss_over() {
        // Given a stopped model, whose next wrapped start throws
        catchup.stop();
        IllegalStateException refusal = new IllegalStateException("start refused");
        wrapped.beforeTheNextStart = () -> {
            throw refusal;
        };

        // When the model is started, resuming every subscription, and started again once that start threw, and then a
        // report of an open run comes, which the wrapped model pauses before it runs what it answered after the pause
        Throwable firstStart = catchThrowable(() -> catchup.start(true));
        catchup.start(true);
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();

        // Then a replay takes the loss over
        try {
            assertAll(
                    () -> assertThat(firstStart).as("what the first start throws").isSameAs(refusal),
                    () -> assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight after the pause").isTrue()
            );
        } finally {
            reads.tryEmitEmpty();
        }
    }

    @Test
    void a_start_that_throws_after_a_resume_it_refused_during_it_still_leaves_the_pause_it_cleared_set_again() {
        // Given a takeover replay in flight, whose reads wait, and a pause of the subscription during it
        Run run = new Run();
        HistoryLossHandling.TakeOver takeOver = report(run);
        wrapped.pauseSubscription(ID);
        run.open = false;
        Sinks.Empty<Void> reads = reader.blockReads();
        takeOver.afterPause().run();
        boolean catchingUpBeforeThePause = catchup.isCatchingUp(ID);
        Throwable pause = catchThrowable(() -> catchup.pauseSubscription(ID));
        List<String> deliveredBeforeTheReads = List.copyOf(delivered);

        // And a wrapped model whose start throws once the subscription was resumed during it, which the replay in flight refuses
        AtomicReference<Throwable> resumeDuringTheStart = new AtomicReference<>();
        IllegalStateException refusal = new IllegalStateException("start refused");
        wrapped.beforeTheNextStart = () -> {
            resumeDuringTheStart.set(catchThrowable(() -> catchup.resumeSubscription(ID)));
            throw refusal;
        };

        // When the model is started, resuming every subscription, the replay then reads on, and the subscription is resumed
        Throwable start = catchThrowable(() -> catchup.start(true));
        boolean pausedAfterTheStart = catchup.isPaused(ID);
        reads.tryEmitEmpty();
        boolean catchingUpAfterTheReads = catchup.isCatchingUp(ID);
        boolean pausedAfterTheReads = catchup.isPaused(ID);
        boolean wrappedRunningAfterTheReads = wrapped.isRunning(ID);
        List<String> deliveredWhilePaused = List.copyOf(delivered);
        catchup.resumeSubscription(ID);
        awaitNoReplayInFlight(catchup);

        // Then the pause the start cleared is set again, since the refused resume changed nothing, and the replay is held until the resume
        assertAll(
                () -> assertThat(catchingUpBeforeThePause).as("whether a replay of the id is in flight before the pause").isTrue(),
                () -> assertThat(pause).as("what the pause throws").isNull(),
                () -> assertThat(resumeDuringTheStart.get()).as("what the resume during the start throws").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(start).as("what the start throws").isSameAs(refusal),
                () -> assertThat(pausedAfterTheStart).as("whether the subscription is paused after the start threw").isTrue(),
                () -> assertThat(catchingUpAfterTheReads).as("whether the replay is held in flight").isTrue(),
                () -> assertThat(pausedAfterTheReads).as("whether the subscription is paused once the replay has read").isTrue(),
                () -> assertThat(wrappedRunningAfterTheReads).as("whether the wrapped model runs the paused subscription").isFalse(),
                () -> assertThat(deliveredWhilePaused).as("events the action received before the resume").isEqualTo(deliveredBeforeTheReads),
                () -> assertThat(delivered).as("events the action received in all").containsExactly("e1", "e2", "e3", "e1", "e2", "e3"),
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused after the resume").isFalse(),
                () -> assertThat(wrapped.isRunning(ID)).as("whether the wrapped model runs the subscription after the resume").isTrue()
        );
    }

    @Test
    void a_start_that_throws_stays_the_exception_it_throws_when_the_decisions_after_it_fail_with_one_exception() {
        // Given three subscriptions, each with a report of an open run
        String other = "other";
        String third = "third";
        Checkpoint otherLiveStart = subscribeAndAwaitTheHandover(other);
        Checkpoint thirdLiveStart = subscribeAndAwaitTheHandover(third);
        report(ID, liveStart, new Run());
        report(other, otherLiveStart, new Run());
        report(third, thirdLiveStart, new Run());

        // And a wrapped model that throws one exception whenever it is asked for the latest run of a subscription
        IllegalStateException decisionFailure = new IllegalStateException("latest run unknown");
        wrapped.latestRunAskedFor.clear();
        wrapped.latestRunThrows = decisionFailure;

        // And a wrapped model whose start throws
        IllegalStateException refusal = new IllegalStateException("start refused");
        wrapped.beforeTheNextStart = () -> {
            throw refusal;
        };

        // When the model is started, resuming every subscription
        Throwable start = catchThrowable(() -> catchup.start(true));
        wrapped.latestRunThrows = null;

        // Then the start throws the exception of the wrapped start, with the failure of the decisions suppressed once, and every proposal was decided
        assertAll(
                () -> assertThat(start).as("what the start throws").isSameAs(refusal),
                () -> assertThat(start.getSuppressed()).as("what the start suppressed").containsExactly(decisionFailure),
                () -> assertThat(wrapped.latestRunAskedFor).as("the subscriptions whose proposal was decided").contains(ID, other, third)
        );
    }

    @Test
    void a_start_that_threw_as_it_decided_one_takeover_that_waited_for_it_launches_the_takeover_of_the_other_subscription() {
        // Given two subscriptions, each with a report of an open run
        String other = "other";
        Checkpoint otherLiveStart = subscribeAndAwaitTheHandover(other);
        HistoryLossHandling.TakeOver takeOver = report(ID, liveStart, new Run());
        HistoryLossHandling.TakeOver otherTakeOver = report(other, otherLiveStart, new Run());

        // And a wrapped model that, as it starts, pauses each reporting run and runs what it answered after the pause, and
        // that, once started, throws as the latest run of the first subscription decided is asked for
        AtomicReference<Sinks.Empty<Void>> reads = new AtomicReference<>();
        wrapped.beforeTheNextStart = () -> {
            reads.set(reader.blockReads());
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
            wrapped.pauseSubscription(other);
            otherTakeOver.afterPause().run();
        };
        wrapped.afterTheNextStart = () -> wrapped.latestRunThrowsOnce.set(true);

        // When the model is started, resuming every subscription
        catchThrowable(() -> catchup.start(true));
        String decidedFirst = wrapped.latestRunThrewFor.get();
        String decidedSecond = ID.equals(decidedFirst) ? other : ID;

        // Then the takeover of the subscription decided second launches as the start ends
        try {
            assertAll(
                    () -> assertThat(decidedFirst).as("the subscription whose latest run the end of the start asked for first").isIn(ID, other),
                    () -> assertThat(catchup.isCatchingUp(decidedSecond)).as("whether a replay of " + decidedSecond + " is in flight after the start").isTrue()
            );
        } finally {
            Sinks.Empty<Void> blocked = reads.get();
            if (blocked != null) {
                blocked.tryEmitEmpty();
            }
        }
    }

    @Test
    void a_takeover_whose_commit_came_during_a_start_launches_with_no_further_call_once_the_lookup_that_threw_as_the_start_ended_answers_again() {
        // Given a report of an open run
        HistoryLossHandling.TakeOver takeOver = report(new Run());

        // And a wrapped model that, as it starts, pauses the reporting run and runs what it answered after the pause, and
        // that, once started, throws as the latest run of the subscription is asked for
        AtomicReference<Sinks.Empty<Void>> reads = new AtomicReference<>();
        wrapped.beforeTheNextStart = () -> {
            reads.set(reader.blockReads());
            wrapped.pauseSubscription(ID);
            takeOver.afterPause().run();
        };
        wrapped.afterTheNextStart = () -> wrapped.latestRunThrowsOnce.set(true);

        // When the model is started, resuming every subscription
        Throwable start = catchThrowable(() -> catchup.start(true));

        // Then a replay takes the loss over once the latest run is known again
        try {
            assertAll(
                    () -> assertThat(start).as("what the start throws").isInstanceOf(IllegalStateException.class),
                    () -> assertThat(wrapped.latestRunThrewFor.get()).as("the subscription whose latest run the end of the start asked for").isEqualTo(ID),
                    () -> await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                            assertThat(catchup.isCatchingUp(ID)).as("whether a replay of the id is in flight after the start").isTrue())
            );
        } finally {
            Sinks.Empty<Void> blocked = reads.get();
            if (blocked != null) {
                blocked.tryEmitEmpty();
            }
        }
    }

    private HistoryLossHandling.TakeOver report(Run run) {
        wrapped.latestRuns.put(ID, run);
        HistoryLossHandling handling = requireNonNull(wrapped.runBound).handleHistoryLoss(ID, liveStart, run);
        assertThat(handling).as("what the catch-up answers the report").isInstanceOf(HistoryLossHandling.TakeOver.class);
        return (HistoryLossHandling.TakeOver) handling;
    }

    // A start(true) on a thread of its own, already started, that keeps what the start throws in failure
    private Thread startOnAThreadOfItsOwn(String name, AtomicReference<@Nullable Throwable> failure) {
        Thread starting = new Thread(() -> failure.set(catchThrowable(() -> catchup.start(true))), name);
        starting.start();
        return starting;
    }

    // Whether waiting came to wait for a monitor that holder holds, within ten seconds
    private static boolean awaitBlockedBy(Thread waiting, Thread holder) {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> {
                ThreadInfo info = threads.getThreadInfo(waiting.getId());
                return info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == holder.getId();
            });
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    private static void awaitLatch(CountDownLatch latch, String failure) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError(failure);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    // Whether a takeover replay handed ID over within ten seconds
    private boolean awaitTheTakeoverHandedOver() {
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> wrapped.resumedAt.size() == 1 && !catchup.isCatchingUp(ID));
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    // What a takeover of ID that the caller paused while it was proposed has done by now
    private Paused pausedTakeOver(List<String> deliveredBeforeTheTakeover, int replaysBeforeTheTakeover) {
        return new Paused(catchup.isPaused(ID), wrapped.isPaused(ID), List.copyOf(delivered), deliveredBeforeTheTakeover,
                catchupsStarted.size(), replaysBeforeTheTakeover, List.copyOf(wrapped.resumedAt));
    }

    private record Paused(boolean paused, boolean wrappedPaused, List<String> delivered, List<String> deliveredBeforeTheTakeover,
                          int replays, int replaysBeforeTheTakeover, List<Checkpoint> handedOverAt) {
        void verify() {
            assertAll(
                    () -> assertThat(paused).as("whether the subscription is paused before the resume").isTrue(),
                    () -> assertThat(wrappedPaused).as("whether the wrapped model holds the subscription paused before the resume").isTrue(),
                    () -> assertThat(replays).as("replays launched before the resume").isEqualTo(replaysBeforeTheTakeover),
                    () -> assertThat(delivered).as("events the action received before the resume").isEqualTo(deliveredBeforeTheTakeover),
                    () -> assertThat(handedOverAt).as("where the takeover handed over before the resume").isEmpty()
            );
        }
    }

    // Subscribes another id and answers the live start its replay handed over at
    private Checkpoint subscribeAndAwaitTheHandover(String subscriptionId) {
        catchup.subscribe(subscriptionId, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty())
                .waitUntilStarted().block(Duration.ofSeconds(5));
        awaitNoReplayInFlight(catchup);
        return wrapped.positionOf(subscriptionId);
    }

    private HistoryLossHandling.TakeOver report(String subscriptionId, Checkpoint lostFrom, Run run) {
        wrapped.latestRuns.put(subscriptionId, run);
        HistoryLossHandling handling = requireNonNull(wrapped.runBound).handleHistoryLoss(subscriptionId, lostFrom, run);
        assertThat(handling).as("what the catch-up answers the report of " + subscriptionId).isInstanceOf(HistoryLossHandling.TakeOver.class);
        return (HistoryLossHandling.TakeOver) handling;
    }

    private static final class Run implements NativeRun {
        volatile boolean open = true;
        // Run each time the catch-up asks whether the run is open, before it is answered
        volatile Runnable whenAsked = () -> {
        };

        @Override
        public boolean isOpen() {
            whenAsked.run();
            return open;
        }
    }

    // Keeps the listener the catch-up adds, so a test reports a loss for a run of its choosing
    private static final class RunReportingModel extends IntrospectableLosingLiveStartModel implements NativeRuns {
        volatile @Nullable RunBoundHistoryLossListener runBound;
        // The run each subscription was last opened in, which every reopen replaces
        final Map<String, NativeRun> latestRuns = new ConcurrentHashMap<>();
        // Run once each, on the thread of the next start(..), before and after it resumes what it holds paused
        volatile Runnable beforeTheNextStart = () -> {
        };
        volatile Runnable afterTheNextStart = () -> {
        };

        // Once set, the next ask for a latest run throws, and this keeps the id it was asked for
        final AtomicBoolean latestRunThrowsOnce = new AtomicBoolean();
        final AtomicReference<@Nullable String> latestRunThrewFor = new AtomicReference<>();

        // Thrown on every ask for a latest run while set, and each id asked for is kept
        volatile @Nullable RuntimeException latestRunThrows;
        final List<String> latestRunAskedFor = new CopyOnWriteArrayList<>();

        @Override
        public @Nullable NativeRun latestRun(String subscriptionId) {
            latestRunAskedFor.add(subscriptionId);
            RuntimeException failure = latestRunThrows;
            if (failure != null) {
                throw failure;
            }
            if (latestRunThrowsOnce.compareAndSet(true, false)) {
                latestRunThrewFor.set(subscriptionId);
                throw new IllegalStateException("latest run of " + subscriptionId + " unknown");
            }
            return latestRuns.get(subscriptionId);
        }

        // Run on the thread of every ask whether a subscription is paused, with the answer, before it is answered
        volatile Consumer<Boolean> whenAskedWhetherPaused = paused -> {
        };

        @Override
        public boolean isPaused(String subscriptionId) {
            boolean paused = super.isPaused(subscriptionId);
            whenAskedWhetherPaused.accept(paused);
            return paused;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            Subscription resumed = super.resumeSubscription(subscriptionId);
            latestRuns.put(subscriptionId, new Run());
            return resumed;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            Subscription resumed = super.resumeSubscription(subscriptionId, startAt);
            latestRuns.put(subscriptionId, new Run());
            return resumed;
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
            super.addHistoryLossListener(listener);
            if (listener instanceof RunBoundHistoryLossListener runBoundListener) {
                runBound = runBoundListener;
            }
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
            List<String> pausedBeforeTheStart = latestRuns.keySet().stream().filter(this::isPaused).toList();
            super.start(resumeSubscriptionsAutomatically);
            pausedBeforeTheStart.stream().filter(this::isRunning).forEach(id -> latestRuns.put(id, new Run()));
            after.run();
        }
    }
}
