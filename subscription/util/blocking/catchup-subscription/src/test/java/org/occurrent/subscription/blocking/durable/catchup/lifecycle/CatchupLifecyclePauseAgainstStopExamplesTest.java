package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import net.jqwik.api.Example;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.InterleavingRunner.Run;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Kind;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Scenario;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;

class CatchupLifecyclePauseAgainstStopExamplesTest {

    private static final String OK = "ok";
    private static final String NOT_RUNNING = SubscriptionNotRunningException.class.getSimpleName();
    private static final String UNKNOWN = UnknownSubscriptionException.class.getSimpleName();
    private static final String INJECTED = CatchupLifecycleSpec.INJECTED;

    private static Run plainRun() {
        return new Run(new Scenario(false, 0, 0, List.of(List.of())));
    }

    private static String execute(Run run, Kind kind, String id) {
        return InterleavingRunner.execute(run, LifecycleCall.of(kind, id));
    }

    private static void subscribeWithTheReplayHeldInFlight(Run run, String id) throws InterruptedException {
        run.history.gate = new CountDownLatch(1);
        assertThat(execute(run, Kind.SUBSCRIBE, id)).isEqualTo(OK);
        assertThat(run.history.queried.await(5, TimeUnit.SECONDS)).as("the replay of " + id + " is in flight").isTrue();
    }

    private static void releaseAndClose(Run run) {
        run.history.gate.countDown();
        InterleavingRunner.quiesce(run);
        run.model.shutdown();
    }

    @Example
    void a_pause_that_follows_a_stop_which_parked_a_subscribe_started_replay_is_refused_and_the_subscription_reads_paused() throws Exception {
        Run run = plainRun();
        try {
            subscribeWithTheReplayHeldInFlight(run, "a");
            assertThat(execute(run, Kind.STOP, null)).isEqualTo(OK);
            assertThat(execute(run, Kind.PAUSE, "a")).isEqualTo(NOT_RUNNING);
            assertThat(run.model.isPaused("a")).isTrue();
            assertThat(run.model.isRunning("a")).isFalse();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_of_a_subscription_that_was_subscribed_on_a_stopped_model_is_refused_and_the_subscription_reads_paused() {
        Run run = plainRun();
        try {
            assertThat(execute(run, Kind.STOP, null)).isEqualTo(OK);
            assertThat(execute(run, Kind.SUBSCRIBE, "a")).isEqualTo(OK);
            assertThat(execute(run, Kind.PAUSE, "a")).isEqualTo(NOT_RUNNING);
            InterleavingRunner.quiesce(run);
            assertThat(run.model.isPaused("a")).isTrue();
            assertThat(run.model.isRunning("a")).isFalse();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_of_a_subscribe_started_replay_that_is_followed_by_a_stop_succeeds_and_the_subscription_reads_paused() throws Exception {
        Run run = plainRun();
        try {
            subscribeWithTheReplayHeldInFlight(run, "b");
            assertThat(execute(run, Kind.PAUSE, "b")).isEqualTo(OK);
            assertThat(execute(run, Kind.STOP, null)).isEqualTo(OK);
            assertThat(run.model.isPaused("b")).isTrue();
            assertThat(run.model.isRunning("b")).isFalse();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_of_a_subscription_subscribed_on_a_stopped_model_while_a_start_false_that_fails_before_it_took_effect_runs_is_refused() throws Exception {
        assertAPauseWhileAFailingStartRunsIsRefused(false);
    }

    @Example
    void a_pause_of_a_subscription_subscribed_on_a_stopped_composite_model_while_a_start_false_that_fails_before_it_took_effect_runs_is_refused() throws Exception {
        assertAPauseWhileAFailingStartRunsIsRefused(true);
    }

    // A start whose live start fails before it took effect leaves the model stopped as if it never happened (ADR 177), so
    // the subscribe parks the replay as on a stopped model and the pause finds it parked
    private static void assertAPauseWhileAFailingStartRunsIsRefused(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        CountDownLatch liveStartReached = new CountDownLatch(1);
        CountDownLatch releaseLiveStart = new CountDownLatch(1);
        CompletableFuture<String> start = new CompletableFuture<>();
        try {
            // Given a stopped model and a start(false) held inside the live start, which then fails before it took effect
            assertThat(execute(run, Kind.STOP, null)).isEqualTo(OK);
            run.live.beforeStart = () -> {
                liveStartReached.countDown();
                awaitQuietly(releaseLiveStart);
            };
            Thread.ofPlatform().start(() -> start.complete(InterleavingRunner.execute(run, new LifecycleCall(Kind.START_FALSE, null, StartFailure.BEFORE_EFFECT))));
            assertThat(liveStartReached.await(5, TimeUnit.SECONDS)).as("the start reached the live start").isTrue();
            assertThat(execute(run, Kind.SUBSCRIBE, "a")).isEqualTo(OK);

            // When a is paused while the start is still held, and the start then fails
            String pause = execute(run, Kind.PAUSE, "a");
            releaseLiveStart.countDown();

            // Then the start failed and the pause is refused, as for a subscription subscribed on a stopped model
            assertThat(start.get(10, TimeUnit.SECONDS)).as("what the start gave").isEqualTo(INJECTED);
            assertThat(pause).as("what the pause of a gave while the failing start ran").isEqualTo(NOT_RUNNING);
            InterleavingRunner.quiesce(run);
            assertThat(run.model.isRunning()).as("whether the model runs").isFalse();
            assertThat(run.model.isPaused("a")).as("whether a reads paused").isTrue();
        } finally {
            releaseLiveStart.countDown();
            start.get(10, TimeUnit.SECONDS);
            releaseAndClose(run);
        }
    }

    @Example
    void a_resume_of_a_paused_subscription_made_from_inside_the_live_start_of_a_stopped_model_does_not_start_the_live_model_a_second_time() throws Exception {
        assertAResumeFromInsideTheLiveStartDoesNotStartTheLiveModelAgain(false);
    }

    @Example
    void a_resume_of_a_paused_subscription_made_from_inside_the_live_start_of_a_stopped_composite_model_does_not_start_the_live_model_a_second_time() throws Exception {
        assertAResumeFromInsideTheLiveStartDoesNotStartTheLiveModelAgain(true);
    }

    private static void assertAResumeFromInsideTheLiveStartDoesNotStartTheLiveModelAgain(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        AtomicInteger liveStarts = new AtomicInteger();
        AtomicBoolean resumed = new AtomicBoolean();
        AtomicReference<Throwable> resumeThrew = new AtomicReference<>();
        try {
            // Given a paused subscription on a stopped model, and a live start that resumes it once, from inside the start
            assertThat(execute(run, Kind.SUBSCRIBE, "a")).isEqualTo(OK);
            InterleavingRunner.quiesce(run);
            assertThat(execute(run, Kind.PAUSE, "a")).isEqualTo(OK);
            assertThat(execute(run, Kind.STOP, null)).isEqualTo(OK);
            run.live.beforeStart = () -> {
                liveStarts.incrementAndGet();
                if (resumed.compareAndSet(false, true)) {
                    try {
                        run.model.resumeSubscription("a");
                    } catch (Throwable e) {
                        resumeThrew.set(e);
                    }
                }
            };

            // When the model is started
            run.model.start(false);
            InterleavingRunner.quiesce(run);

            // Then the live model got exactly one start
            assertThat(resumed).as("whether the live start resumed the subscription").isTrue();
            assertThat(resumeThrew.get()).as("what the resume from inside the live start threw").isNull();
            assertThat(liveStarts.get()).as("the number of times the live model was started").isEqualTo(1);
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_model_runs_the_replay_once_the_start_returns() throws Exception {
        assertAResumeOfAParkedReplayFromInsideTheLiveStartRunsTheReplay(false);
    }

    @Example
    void a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_composite_model_runs_the_replay_once_the_start_returns() throws Exception {
        assertAResumeOfAParkedReplayFromInsideTheLiveStartRunsTheReplay(true);
    }

    private static void assertAResumeOfAParkedReplayFromInsideTheLiveStartRunsTheReplay(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        AtomicBoolean resumed = new AtomicBoolean();
        AtomicReference<Throwable> resumeThrew = new AtomicReference<>();
        try {
            // Given a subscription whose replay is parked because it was subscribed on a stopped model, and a live start that resumes it once
            assertThat(execute(run, Kind.STOP, null)).isEqualTo(OK);
            assertThat(execute(run, Kind.SUBSCRIBE, "a")).isEqualTo(OK);
            InterleavingRunner.quiesce(run);
            assertThat(run.monitor.currentGeneration("a")).as("the generation subscribed on the stopped model").isNotNull();
            assertThat(run.monitor.currentGeneration("a").received).as("what the parked replay delivered before the start").isEmpty();
            run.live.beforeStart = () -> {
                if (resumed.compareAndSet(false, true)) {
                    try {
                        run.model.resumeSubscription("a");
                    } catch (Throwable e) {
                        resumeThrew.set(e);
                    }
                }
            };

            // When the model is started and an event is written afterwards
            run.model.start(false);
            boolean handedOver = awaitRunningInTheLiveModel(run, "a");
            run.live.publish(GatedHistory.cloudEvent("L"));
            List<String> received = awaitReceivedAtLeast(run, "a", 3);

            // Then the resume went through and the replay delivers the history, hands over and gets the written event
            assertThat(resumed).as("whether the live start resumed the subscription").isTrue();
            assertThat(resumeThrew.get()).as("what the resume from inside the live start threw").isNull();
            assertThat(received).as("what the subscription received once the start returned").containsExactly("1", "2", "L");
            assertThat(handedOver).as("whether the replay handed over to the live model").isTrue();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_that_follows_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_model_keeps_the_subscription_paused_once_the_start_returns() throws Exception {
        assertAPauseAfterAResumeFromInsideTheLiveStartKeepsTheSubscriptionPaused(false);
    }

    @Example
    void a_pause_that_follows_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_composite_model_keeps_the_subscription_paused_once_the_start_returns() throws Exception {
        assertAPauseAfterAResumeFromInsideTheLiveStartKeepsTheSubscriptionPaused(true);
    }

    private static void assertAPauseAfterAResumeFromInsideTheLiveStartKeepsTheSubscriptionPaused(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it and then pauses it
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            List<Throwable> thrown = insideTheNextLiveStart(run,
                    () -> run.model.resumeSubscription("a"),
                    () -> run.model.pauseSubscription("a"));

            // When the model is started and an event is written afterwards
            startAndWriteAnEvent(run);

            // Then the subscription is still paused and its action got nothing
            assertThat(parked.received).as("what the paused subscription received once the start returned, the calls inside the live start threw " + thrown).isEmpty();
            assertThat(run.model.isPaused("a")).as("whether a reads paused once the start returned, the calls inside the live start threw " + thrown).isTrue();
            assertThat(thrown).as("what the calls inside the live start threw").isEmpty();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_subscribe_of_the_same_id_after_a_cancel_that_followed_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_model_stays_parked_once_the_start_returns() throws Exception {
        assertAReplacementSubscribedAfterACancelFromInsideTheLiveStartStaysParked(false);
    }

    @Example
    void a_subscribe_of_the_same_id_after_a_cancel_that_followed_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_composite_model_stays_parked_once_the_start_returns() throws Exception {
        assertAReplacementSubscribedAfterACancelFromInsideTheLiveStartStaysParked(true);
    }

    private static void assertAReplacementSubscribedAfterACancelFromInsideTheLiveStartStaysParked(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it, cancels it and subscribes the same id with a new action
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            ExclusiveAction.Generation replacement = run.monitor.newGeneration("a");
            List<Throwable> thrown = insideTheNextLiveStart(run,
                    () -> run.model.resumeSubscription("a"),
                    () -> run.model.cancelSubscription("a"),
                    () -> run.model.subscribe("a", StartAtTime.beginningOfTime(), run.monitor.actionOf(replacement)));

            // When the model is started and an event is written afterwards
            startAndWriteAnEvent(run);

            // Then neither the cancelled subscription nor its replacement got an event
            assertThat(replacement.received).as("what the replacement received once the start returned, the calls inside the live start threw " + thrown).isEmpty();
            assertThat(parked.received).as("what the cancelled subscription received once the start returned, the calls inside the live start threw " + thrown).isEmpty();
            assertThat(run.live.isRunning("a")).as("whether a runs in the live model once the start returned").isFalse();
            assertThat(thrown).as("what the calls inside the live start threw").isEmpty();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_stop_and_a_nested_start_that_follow_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_model_leave_the_replay_parked_once_the_starts_return() throws Exception {
        assertAStopAndANestedStartAfterAResumeFromInsideTheLiveStartLeaveTheReplayParked(false);
    }

    @Example
    void a_stop_and_a_nested_start_that_follow_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_composite_model_leave_the_replay_parked_once_the_starts_return() throws Exception {
        assertAStopAndANestedStartAfterAResumeFromInsideTheLiveStartLeaveTheReplayParked(true);
    }

    private static void assertAStopAndANestedStartAfterAResumeFromInsideTheLiveStartLeaveTheReplayParked(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it, stops the model and starts it again with start(false)
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            List<Throwable> thrown = insideTheNextLiveStart(run,
                    () -> run.model.resumeSubscription("a"),
                    run.model::stop,
                    () -> run.model.start(false));

            // When the model is started and an event is written afterwards
            startAndWriteAnEvent(run);

            // Then the replay stayed parked
            assertThat(parked.received).as("what the subscription received once both starts returned, the calls inside the live start threw " + thrown).isEmpty();
            assertThat(run.live.isRunning("a")).as("whether a runs in the live model once both starts returned").isFalse();
            assertThat(thrown).as("what the calls inside the live start threw").isEmpty();
        } finally {
            releaseAndClose(run);
        }
    }

    // CatchupSubscriptionModel has no stopReplay() or resumeReplay(), so only the standalone model is reachable here
    @Example
    void a_stop_of_the_replays_and_a_resume_of_the_replays_that_follow_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_model_leave_the_replay_parked_once_the_start_returns() throws Exception {
        Run run = new Run(new Scenario(false, 0, 0, List.of(List.of())));
        StreamCatchupSubscriptionModel model = (StreamCatchupSubscriptionModel) run.model;
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it, stops the replays and lets the next replay run
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            List<Throwable> thrown = insideTheNextLiveStart(run,
                    () -> model.resumeSubscription("a"),
                    model::stopReplay,
                    model::resumeReplay);

            // When the model is started and an event is written afterwards
            startAndWriteAnEvent(run);

            // Then the replay stayed parked
            assertThat(parked.received).as("what the subscription received once the start returned, the calls inside the live start threw " + thrown).isEmpty();
            assertThat(run.live.isRunning("a")).as("whether a runs in the live model once the start returned").isFalse();
            assertThat(thrown).as("what the calls inside the live start threw").isEmpty();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_nested_start_true_that_follows_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_model_runs_the_replay_once_the_start_returns() throws Exception {
        assertANestedStartTrueAfterAResumeFromInsideTheLiveStartRunsTheReplay(false);
    }

    @Example
    void a_nested_start_true_that_follows_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_stopped_composite_model_runs_the_replay_once_the_start_returns() throws Exception {
        assertANestedStartTrueAfterAResumeFromInsideTheLiveStartRunsTheReplay(true);
    }

    private static void assertANestedStartTrueAfterAResumeFromInsideTheLiveStartRunsTheReplay(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it and then starts the model with start(true)
            aSubscriptionParkedOnAStoppedModel(run, "a");
            List<Throwable> thrown = insideTheNextLiveStart(run,
                    () -> run.model.resumeSubscription("a"),
                    () -> run.model.start(true));

            // When the model is started and an event is written afterwards
            run.model.start(false);
            boolean handedOver = awaitRunningInTheLiveModel(run, "a");
            run.live.publish(GatedHistory.cloudEvent("L"));
            List<String> received = awaitReceivedAtLeast(run, "a", 3);

            // Then the replay delivers the history, hands over and gets the written event
            assertThat(thrown).as("what the calls inside the live start threw").isEmpty();
            assertThat(received).as("what the subscription received once the start returned").containsExactly("1", "2", "L");
            assertThat(handedOver).as("whether the replay handed over to the live model").isTrue();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_after_a_start_that_failed_before_it_took_effect_and_whose_live_start_resumed_a_parked_replay_is_refused_as_for_any_parked_replay() throws Exception {
        assertAPauseAfterAFailedStartWhoseLiveStartResumedAParkedReplayIsRefused(false);
    }

    @Example
    void a_pause_after_a_start_of_a_composite_model_that_failed_before_it_took_effect_and_whose_live_start_resumed_a_parked_replay_is_refused_as_for_any_parked_replay() throws Exception {
        assertAPauseAfterAFailedStartWhoseLiveStartResumedAParkedReplayIsRefused(true);
    }

    private static void assertAPauseAfterAFailedStartWhoseLiveStartResumedAParkedReplayIsRefused(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it and then fails before it took effect
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            List<Throwable> thrown = insideTheNextLiveStart(run, () -> run.model.resumeSubscription("a"));

            // When the start fails and a is paused afterwards
            String start = InterleavingRunner.execute(run, new LifecycleCall(Kind.START_FALSE, null, StartFailure.BEFORE_EFFECT));
            String pause = execute(run, Kind.PAUSE, "a");
            InterleavingRunner.quiesce(run);

            // Then the start failed, the pause is refused as for any parked replay and the subscription got nothing
            assertThat(start).as("what the start gave").isEqualTo(INJECTED);
            assertThat(pause).as("what the pause of a gave after the failed start, the calls inside the live start threw " + thrown).isEqualTo(NOT_RUNNING);
            assertThat(parked.received).as("what the subscription received, the calls inside the live start threw " + thrown).isEmpty();
            assertThat(run.model.isRunning()).as("whether the model runs").isFalse();
        } finally {
            releaseAndClose(run);
        }
    }

    private static ExclusiveAction.Generation aSubscriptionParkedOnAStoppedModel(Run run, String id) {
        assertThat(execute(run, Kind.STOP, null)).isEqualTo(OK);
        assertThat(execute(run, Kind.SUBSCRIBE, id)).isEqualTo(OK);
        InterleavingRunner.quiesce(run);
        ExclusiveAction.Generation parked = run.monitor.currentGeneration(id);
        assertThat(parked).as("the generation subscribed on the stopped model").isNotNull();
        assertThat(parked.received).as("what the parked replay delivered before the start").isEmpty();
        return parked;
    }

    /** Runs the steps in order on the thread of the next live start, once, and gives what each of them threw */
    private static List<Throwable> insideTheNextLiveStart(Run run, Runnable... steps) {
        List<Throwable> thrown = new CopyOnWriteArrayList<>();
        AtomicBoolean entered = new AtomicBoolean();
        run.live.beforeStart = () -> {
            if (entered.compareAndSet(false, true)) {
                for (Runnable step : steps) {
                    try {
                        step.run();
                    } catch (Throwable e) {
                        thrown.add(e);
                    }
                }
            }
        };
        return thrown;
    }

    private static void startAndWriteAnEvent(Run run) {
        run.model.start(false);
        InterleavingRunner.quiesce(run);
        run.live.publish(GatedHistory.cloudEvent("L"));
        InterleavingRunner.quiesce(run);
    }

    private static boolean awaitRunningInTheLiveModel(Run run, String id) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline && !run.live.isRunning(id)) {
            LockSupport.parkNanos(5_000_000);
        }
        return run.live.isRunning(id);
    }

    private static List<String> awaitReceivedAtLeast(Run run, String id, int count) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        List<String> received = List.of();
        while (System.nanoTime() < deadline) {
            ExclusiveAction.Generation generation = run.monitor.currentGeneration(id);
            received = generation == null ? List.of() : List.copyOf(generation.received);
            if (received.size() >= count) {
                break;
            }
            LockSupport.parkNanos(5_000_000);
        }
        return received;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Example
    void a_pause_of_a_subscription_that_was_never_subscribed_is_unknown() {
        Run run = plainRun();
        try {
            assertThat(execute(run, Kind.PAUSE, "b")).isEqualTo(UNKNOWN);
            assertThat(run.model.isPaused("b")).isFalse();
            assertThat(run.model.isRunning("b")).isFalse();
        } finally {
            releaseAndClose(run);
        }
    }
}
