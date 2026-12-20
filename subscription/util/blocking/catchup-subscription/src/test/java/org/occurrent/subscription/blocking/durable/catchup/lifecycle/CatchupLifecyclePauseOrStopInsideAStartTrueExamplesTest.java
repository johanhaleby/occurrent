package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import net.jqwik.api.Example;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.TimeBasedCheckpoint;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.ControllableLiveModel.InjectedStartFailure;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.InterleavingRunner.Run;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Kind;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Scenario;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A start(true) leaves paused or parked a subscription that a pause made while its live start ran kept paused, and
 * every parked replay once a stop() came since it began, as a start(false) does in
 * {@link CatchupLifecyclePauseAgainstStopExamplesTest}. It asks the live model's start(..) to resume nothing. A start(true)
 * on a running model whose live start throws before it takes effect resumes nothing the live model holds paused.
 */
class CatchupLifecyclePauseOrStopInsideAStartTrueExamplesTest {

    private static final String OK = "ok";

    @Example
    void a_pause_that_follows_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_start_true_on_a_stopped_model_keeps_the_subscription_paused_once_the_start_returns() {
        assertAPauseAfterAResumeFromInsideTheLiveStartKeepsTheSubscriptionPaused(false);
    }

    @Example
    void a_pause_that_follows_a_resume_of_a_parked_replay_made_from_inside_the_live_start_of_a_start_true_on_a_stopped_composite_model_keeps_the_subscription_paused_once_the_start_returns() {
        assertAPauseAfterAResumeFromInsideTheLiveStartKeepsTheSubscriptionPaused(true);
    }

    private static void assertAPauseAfterAResumeFromInsideTheLiveStartKeepsTheSubscriptionPaused(boolean composite) {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it and then pauses it
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            InsideTheLiveStart inside = insideTheNextLiveStart(run.live,
                    () -> run.model.resumeSubscription("a"),
                    () -> run.model.pauseSubscription("a"));

            // When the model is started with start(true) and an event is written afterwards
            startResumingAutomaticallyAndWriteAnEvent(run);

            // Then the subscription is still paused and its action got nothing
            assertTheStepsRanInsideTheLiveStartOfThisThread(inside);
            assertThat(parked.received).as("what the paused subscription received once the start returned").isEmpty();
            assertThat(run.model.isPaused("a")).as("whether a reads paused once the start returned").isTrue();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_from_another_thread_that_returns_while_the_live_start_of_a_start_true_on_a_stopped_model_runs_after_it_resumed_a_parked_replay_keeps_the_subscription_paused() {
        assertAPauseFromAnotherThreadWhileTheLiveStartRunsKeepsTheSubscriptionPaused(false);
    }

    @Example
    void a_pause_from_another_thread_that_returns_while_the_live_start_of_a_start_true_on_a_stopped_composite_model_runs_after_it_resumed_a_parked_replay_keeps_the_subscription_paused() {
        assertAPauseFromAnotherThreadWhileTheLiveStartRunsKeepsTheSubscriptionPaused(true);
    }

    private static void assertAPauseFromAnotherThreadWhileTheLiveStartRunsKeepsTheSubscriptionPaused(boolean composite) {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        AtomicReference<String> pause = new AtomicReference<>("not made");
        AtomicInteger receivedWhenThePauseReturned = new AtomicInteger(-1);
        AtomicBoolean pauseReturnedInsideTheLiveStart = new AtomicBoolean();
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that resumes it and waits
            // for a pause made on another thread to return
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            InsideTheLiveStart inside = insideTheNextLiveStart(run.live,
                    () -> run.model.resumeSubscription("a"),
                    () -> {
                        CountDownLatch pauseReturned = new CountDownLatch(1);
                        Thread.ofPlatform().start(() -> {
                            pause.set(outcomeOf(() -> run.model.pauseSubscription("a")));
                            receivedWhenThePauseReturned.set(parked.received.size());
                            pauseReturned.countDown();
                        });
                        pauseReturnedInsideTheLiveStart.set(awaitQuietly(pauseReturned));
                    });

            // When the model is started with start(true) and an event is written afterwards
            startResumingAutomaticallyAndWriteAnEvent(run);

            // Then the subscription got nothing after the pause returned and is still paused
            assertTheStepsRanInsideTheLiveStartOfThisThread(inside);
            assertThat(pauseReturnedInsideTheLiveStart).as("whether the pause returned while the live start ran").isTrue();
            assertThat(pause.get()).as("what the pause made on another thread gave").isEqualTo(OK);
            assertThat(parked.received.subList(receivedWhenThePauseReturned.get(), parked.received.size())).as("what the subscription received after the pause returned").isEmpty();
            assertThat(run.model.isPaused("a")).as("whether a reads paused once the start returned").isTrue();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_stop_and_a_nested_start_false_made_from_inside_the_live_start_of_a_start_true_on_a_stopped_model_leave_a_parked_replay_parked_once_the_starts_return() {
        assertAStopAndANestedStartFromInsideTheLiveStartLeaveTheReplayParked(false);
    }

    @Example
    void a_stop_and_a_nested_start_false_made_from_inside_the_live_start_of_a_start_true_on_a_stopped_composite_model_leave_a_parked_replay_parked_once_the_starts_return() {
        assertAStopAndANestedStartFromInsideTheLiveStartLeaveTheReplayParked(true);
    }

    private static void assertAStopAndANestedStartFromInsideTheLiveStartLeaveTheReplayParked(boolean composite) {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a subscription whose replay is parked on a stopped model, and a live start that stops the model and starts it again with start(false)
            ExclusiveAction.Generation parked = aSubscriptionParkedOnAStoppedModel(run, "a");
            InsideTheLiveStart inside = insideTheNextLiveStart(run.live,
                    run.model::stop,
                    () -> run.model.start(false));

            // When the model is started with start(true) and an event is written afterwards
            startResumingAutomaticallyAndWriteAnEvent(run);

            // Then the replay stayed parked
            assertTheStepsRanInsideTheLiveStartOfThisThread(inside);
            assertThat(parked.received).as("what the subscription received once both starts returned").isEmpty();
            assertThat(run.live.isRunning("a")).as("whether a runs in the live model once both starts returned").isFalse();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_made_from_inside_the_live_start_of_a_start_true_on_a_running_model_while_the_replay_is_in_flight_keeps_the_subscription_paused_once_the_start_returns() throws Exception {
        assertAPauseOfAReplayInFlightFromInsideTheLiveStartKeepsTheSubscriptionPaused(false);
    }

    @Example
    void a_pause_made_from_inside_the_live_start_of_a_start_true_on_a_running_composite_model_while_the_replay_is_in_flight_keeps_the_subscription_paused_once_the_start_returns() throws Exception {
        assertAPauseOfAReplayInFlightFromInsideTheLiveStartKeepsTheSubscriptionPaused(true);
    }

    private static void assertAPauseOfAReplayInFlightFromInsideTheLiveStartKeepsTheSubscriptionPaused(boolean composite) throws Exception {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        run.history.gate = new CountDownLatch(1);
        try {
            // Given a running model whose subscription's replay is held in the history, and a live start that pauses it
            assertThat(InterleavingRunner.execute(run, LifecycleCall.of(Kind.SUBSCRIBE, "a"))).isEqualTo(OK);
            assertThat(run.history.queried.await(5, TimeUnit.SECONDS)).as("the replay of a is in flight").isTrue();
            ExclusiveAction.Generation replaying = Objects.requireNonNull(run.monitor.currentGeneration("a"));
            InsideTheLiveStart inside = insideTheNextLiveStart(run.live, () -> run.model.pauseSubscription("a"));

            // When the model is started with start(true), the history then lets the replay go, and an event is written afterwards
            run.model.start(true);
            run.history.gate.countDown();
            InterleavingRunner.quiesce(run);
            run.live.publish(cloudEvent("L"));
            InterleavingRunner.quiesce(run);

            // Then the subscription got nothing after the pause and is still paused
            assertTheStepsRanInsideTheLiveStartOfThisThread(inside);
            assertThat(replaying.received).as("what the subscription received after the pause").isEmpty();
            assertThat(run.model.isPaused("a")).as("whether a reads paused once the start returned").isTrue();
        } finally {
            releaseAndClose(run);
        }
    }

    @Example
    void a_pause_that_follows_a_resume_made_from_inside_the_live_start_of_a_start_true_after_a_stop_of_a_handed_over_subscription_keeps_the_subscription_paused() {
        assertAPauseAfterAResumeOfAHandedOverSubscriptionFromInsideTheLiveStartKeepsItPaused(false);
    }

    @Example
    void a_pause_that_follows_a_resume_made_from_inside_the_live_start_of_a_start_true_after_a_stop_of_a_handed_over_subscription_of_a_composite_model_keeps_the_subscription_paused() {
        assertAPauseAfterAResumeOfAHandedOverSubscriptionFromInsideTheLiveStartKeepsItPaused(true);
    }

    private static void assertAPauseAfterAResumeOfAHandedOverSubscriptionFromInsideTheLiveStartKeepsItPaused(boolean composite) {
        OverARecordingLiveModel models = new OverARecordingLiveModel(composite, true);
        try {
            // Given a subscription handed over to the live model, a stored position that makes a resume of it replay, a
            // stopped model, and a live start that resumes the subscription and then pauses it
            models.subscribeAndAwaitTheHandover();
            models.storage.save(ID, TimeBasedCheckpoint.beginningOfTime());
            models.model.stop();
            InsideTheLiveStart inside = insideTheNextLiveStart(models.live,
                    () -> models.model.resumeSubscription(ID),
                    () -> models.model.pauseSubscription(ID));

            // When the model is started with start(true) and an event is written afterwards
            models.model.start(true);
            models.live.publish(cloudEvent("L"));
            models.awaitNoReplay();

            // Then the subscription got nothing after the pause and is still paused
            assertTheStepsRanInsideTheLiveStartOfThisThread(inside);
            assertThat(models.received).as("what the subscription received, the first two by the replay before the handover").containsExactly("1", "2");
            assertThat(models.model.isPaused(ID)).as("whether the subscription reads paused once the start returned").isTrue();
        } finally {
            models.model.shutdown();
        }
    }

    @Example
    void a_pause_made_from_inside_the_live_start_of_a_start_true_on_a_running_model_of_a_subscription_the_live_model_runs_keeps_it_paused_and_the_live_model_is_asked_to_resume_nothing() {
        assertAPauseOfALiveSubscriptionFromInsideTheLiveStartKeepsItPaused(false);
    }

    @Example
    void a_pause_made_from_inside_the_live_start_of_a_start_true_on_a_running_composite_model_of_a_subscription_the_live_model_runs_keeps_it_paused_and_the_live_model_is_asked_to_resume_nothing() {
        assertAPauseOfALiveSubscriptionFromInsideTheLiveStartKeepsItPaused(true);
    }

    private static void assertAPauseOfALiveSubscriptionFromInsideTheLiveStartKeepsItPaused(boolean composite) {
        OverARecordingLiveModel models = new OverARecordingLiveModel(composite, false);
        try {
            // Given a running model whose subscription runs in the live model, and a live start that pauses it
            models.subscribeAndAwaitTheHandover();
            models.liveStartsAskedToResume.clear();
            InsideTheLiveStart inside = insideTheNextLiveStart(models.live, () -> models.model.pauseSubscription(ID));

            // When the model is started with start(true) and an event is written afterwards
            models.model.start(true);
            models.live.publish(cloudEvent("L"));

            // Then the subscription got nothing after the pause, is still paused, and the live start was asked to resume nothing
            assertTheStepsRanInsideTheLiveStartOfThisThread(inside);
            assertThat(models.received).as("what the subscription received, the first two by the replay before the handover").containsExactly("1", "2");
            assertThat(models.model.isPaused(ID)).as("whether the subscription reads paused once the start returned").isTrue();
            assertThat(models.liveStartsAskedToResume).as("what each live start was asked to resume automatically").containsExactly(false);
        } finally {
            models.model.shutdown();
        }
    }

    @Example
    void a_start_true_on_a_running_model_whose_live_start_fails_before_taking_effect_resumes_a_subscription_the_live_model_holds_paused() {
        assertAStartWhoseLiveStartFailsBeforeTakingEffectResumesTheSubscription(false);
    }

    @Example
    void a_start_true_on_a_running_composite_model_whose_live_start_fails_before_taking_effect_resumes_a_subscription_the_live_model_holds_paused() {
        assertAStartWhoseLiveStartFailsBeforeTakingEffectResumesTheSubscription(true);
    }

    private static void assertAStartWhoseLiveStartFailsBeforeTakingEffectResumesTheSubscription(boolean composite) {
        Run run = new Run(new Scenario(composite, 0, 0, List.of(List.of())));
        try {
            // Given a running model whose subscription was handed over to the live model and then paused
            assertThat(InterleavingRunner.execute(run, LifecycleCall.of(Kind.SUBSCRIBE, "a"))).isEqualTo(OK);
            InterleavingRunner.quiesce(run);
            ExclusiveAction.Generation handedOver = Objects.requireNonNull(run.monitor.currentGeneration("a"));
            assertThat(InterleavingRunner.execute(run, LifecycleCall.of(Kind.PAUSE, "a"))).isEqualTo(OK);
            int receivedBeforeTheStart = handedOver.received.size();

            // When the model is started with start(true), the live model's start throws before it takes effect, and an event is written afterwards
            String start = InterleavingRunner.execute(run, new LifecycleCall(Kind.START_TRUE, null, StartFailure.BEFORE_EFFECT));
            InterleavingRunner.quiesce(run);
            run.live.publish(cloudEvent("L"));
            InterleavingRunner.quiesce(run);

            // Then the subscription is resumed as after a start that returned, since the failed start may have taken effect, and its action got the event
            assertThat(start).as("what the start gave").isEqualTo(InjectedStartFailure.class.getSimpleName());
            assertThat(run.live.running).as("whether the live model still runs").isTrue();
            assertThat(handedOver.received.subList(receivedBeforeTheStart, handedOver.received.size())).as("what the resumed subscription received once the start threw").containsExactly("L");
            assertThat(run.model.isPaused("a")).as("whether a reads paused once the start threw").isFalse();
        } finally {
            releaseAndClose(run);
        }
    }

    private static final String ID = "s";

    private static ExclusiveAction.Generation aSubscriptionParkedOnAStoppedModel(Run run, String id) {
        assertThat(InterleavingRunner.execute(run, LifecycleCall.of(Kind.STOP, null))).isEqualTo(OK);
        assertThat(InterleavingRunner.execute(run, LifecycleCall.of(Kind.SUBSCRIBE, id))).isEqualTo(OK);
        InterleavingRunner.quiesce(run);
        ExclusiveAction.Generation parked = Objects.requireNonNull(run.monitor.currentGeneration(id));
        assertThat(parked.received).as("what the parked replay delivered before the start").isEmpty();
        return parked;
    }

    private static void startResumingAutomaticallyAndWriteAnEvent(Run run) {
        run.model.start(true);
        InterleavingRunner.quiesce(run);
        run.live.publish(cloudEvent("L"));
        InterleavingRunner.quiesce(run);
    }

    private static void releaseAndClose(Run run) {
        run.history.gate.countDown();
        InterleavingRunner.quiesce(run);
        run.model.shutdown();
    }

    // The thread the first live start ran the steps on, and what they threw
    private static final class InsideTheLiveStart {
        final AtomicReference<@Nullable Thread> ranOn = new AtomicReference<>();
        final List<Throwable> thrown = new CopyOnWriteArrayList<>();
    }

    private static InsideTheLiveStart insideTheNextLiveStart(ControllableLiveModel live, Runnable... steps) {
        InsideTheLiveStart inside = new InsideTheLiveStart();
        AtomicBoolean ran = new AtomicBoolean();
        live.beforeStart = () -> {
            if (ran.compareAndSet(false, true)) {
                inside.ranOn.set(Thread.currentThread());
                for (Runnable step : steps) {
                    try {
                        step.run();
                    } catch (Throwable e) {
                        inside.thrown.add(e);
                    }
                }
            }
        };
        return inside;
    }

    private static void assertTheStepsRanInsideTheLiveStartOfThisThread(InsideTheLiveStart inside) {
        assertThat(inside.ranOn.get()).as("the thread whose live start ran the steps").isSameAs(Thread.currentThread());
        assertThat(inside.thrown).as("what the steps inside the live start threw").isEmpty();
    }

    private static String outcomeOf(Runnable call) {
        try {
            call.run();
            return OK;
        } catch (Throwable e) {
            return e.getClass().getSimpleName();
        }
    }

    private static boolean awaitQuietly(CountDownLatch latch) {
        try {
            return latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // A catch-up model over a live model that records what each of its starts was asked to resume automatically, with
    // checkpoint storage when storing
    private static final class OverARecordingLiveModel {
        final ControllableLiveModel live = new ControllableLiveModel();
        final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
        final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        final List<Boolean> liveStartsAskedToResume = new CopyOnWriteArrayList<>();
        final List<String> received = new CopyOnWriteArrayList<>();
        final SubscriptionModel model;

        OverARecordingLiveModel(boolean composite, boolean storing) {
            CheckpointAwareSubscriptionModel recording = (CheckpointAwareSubscriptionModel) Proxy.newProxyInstance(ControllableLiveModel.class.getClassLoader(),
                    ControllableLiveModel.class.getInterfaces(), (proxy, method, args) -> {
                        if (method.getName().equals("start") && args != null && args.length == 1) {
                            liveStartsAskedToResume.add((Boolean) args[0]);
                        }
                        try {
                            return method.invoke(live, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
            CatchupSubscriptionModelConfig config = storing ? new CatchupSubscriptionModelConfig(1000, useCheckpointStorage(storage)) : new CatchupSubscriptionModelConfig(1000);
            model = composite ? new CatchupSubscriptionModel(recording, history, config) : new StreamCatchupSubscriptionModel(recording, history, config);
        }

        void subscribeAndAwaitTheHandover() {
            model.subscribe(ID, StartAtTime.beginningOfTime(), event -> received.add(event.getId()));
            assertThat(awaitUpTo5Seconds(() -> received.size() == 2 && live.isRunning(ID))).as("whether the replay delivered the history and handed over to the live model").isTrue();
        }

        // As InterleavingRunner.quiesce, until no replay reads the history or catches up for three reads in a row
        void awaitNoReplay() {
            int quiet = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (quiet < 3 && System.nanoTime() < deadline) {
                quiet = history.readsInFlight.get() == 0 && !((ReplayAwareSubscriptions) model).isCatchingUp(ID) ? quiet + 1 : 0;
                LockSupport.parkNanos(3_000_000);
            }
        }

        private static boolean awaitUpTo5Seconds(BooleanSupplier condition) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
                LockSupport.parkNanos(1_000_000);
            }
            return condition.getAsBoolean();
        }
    }
}
