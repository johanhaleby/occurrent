package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import net.jqwik.api.Example;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.InterleavingRunner.Run;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Kind;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Scenario;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;

import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;

class CatchupLifecycleExamplesTest {

    private static Run plainRun() {
        return new Run(new Scenario(false, 0, 0, List.of(List.of())));
    }

    private static LifecycleCall call(Kind kind, String id) {
        return LifecycleCall.of(kind, id);
    }

    @Example
    void a_second_pause_during_a_subscribe_started_replay_is_refused() throws Exception {
        Run run = plainRun();
        try {
            run.history.gate = new CountDownLatch(1);
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            assertThat(run.history.queried.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(InterleavingRunner.execute(run, call(Kind.PAUSE, "a"))).isEqualTo("ok");
            assertThat(InterleavingRunner.execute(run, call(Kind.PAUSE, "a"))).isEqualTo(SubscriptionNotRunningException.class.getSimpleName());
            run.history.gate.countDown();
            InterleavingRunner.quiesce(run);
            assertThat(run.model.isPaused("a")).as("whether the refused second pause left the original pause in place").isTrue();
        } finally {
            run.history.gate.countDown();
            InterleavingRunner.quiesce(run);
            run.model.shutdown();
        }
    }

    @Example
    void no_event_is_delivered_to_the_action_once_a_pause_during_a_subscribe_started_replay_has_returned() throws Exception {
        Run run = plainRun();
        try {
            run.history.gate = new CountDownLatch(1);
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            assertThat(run.history.queried.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(InterleavingRunner.execute(run, call(Kind.PAUSE, "a"))).isEqualTo("ok");
            run.history.gate.countDown();
            InterleavingRunner.quiesce(run);
            assertThat(run.monitor.s2Violations).isEmpty();
        } finally {
            run.history.gate.countDown();
            run.model.shutdown();
        }
    }

    private static void awaitReceived(ExclusiveAction.Generation generation, int distinct) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline && generation.received.stream().distinct().count() < distinct) {
            LockSupport.parkNanos(5_000_000);
        }
    }

    @Example
    void a_resume_after_a_pause_during_a_subscribe_started_replay_delivers_the_whole_history_and_nothing_before_it() throws Exception {
        Run run = plainRun();
        try {
            run.history.gate = new CountDownLatch(1);
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            assertThat(run.history.queried.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(InterleavingRunner.execute(run, call(Kind.PAUSE, "a"))).isEqualTo("ok");
            ExclusiveAction.Generation generation = run.monitor.currentGeneration("a");
            assertThat(generation).isNotNull();
            run.history.gate.countDown();
            InterleavingRunner.quiesce(run);
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
            assertThat(generation.received).as("events delivered between the pause returning and the resume being made").isEmpty();

            assertThat(InterleavingRunner.execute(run, call(Kind.RESUME, "a"))).isEqualTo("ok");
            awaitReceived(generation, 2);
            InterleavingRunner.quiesce(run);
            assertThat(generation.received).as("events delivered after the resume").contains("1", "2");
            assertThat(run.monitor.s1Violations).isEmpty();
            assertThat(run.monitor.s2Violations).isEmpty();
        } finally {
            run.history.gate.countDown();
            run.model.shutdown();
        }
    }

    @Example
    void a_pause_from_inside_the_action_of_a_replay_returns_at_once_and_holds_the_replay_until_a_resume() throws Exception {
        Run run = plainRun();
        List<String> delivered = new CopyOnWriteArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        AtomicBoolean pauseFromTheAction = new AtomicBoolean(true);
        AtomicLong pauseNanos = new AtomicLong(-1);
        AtomicReference<Throwable> pauseFailure = new AtomicReference<>();
        CountDownLatch pauseReturned = new CountDownLatch(1);
        try {
            run.model.subscribe("a", StartAtTime.beginningOfTime(), event -> {
                calls.incrementAndGet();
                delivered.add(event.getId());
                if (pauseFromTheAction.compareAndSet(true, false)) {
                    long started = System.nanoTime();
                    try {
                        run.model.pauseSubscription("a");
                    } catch (Throwable e) {
                        pauseFailure.set(e);
                    } finally {
                        pauseNanos.set(System.nanoTime() - started);
                        pauseReturned.countDown();
                    }
                }
            });
            assertThat(pauseReturned.await(5, TimeUnit.SECONDS)).as("the pause made from inside the action returned").isTrue();
            assertThat(pauseFailure.get()).isNull();
            assertThat(Duration.ofNanos(pauseNanos.get())).as("time the pause from inside its own action took").isLessThan(Duration.ofMillis(500));
            int callsWhenThePauseReturned = calls.get();
            assertThat(callsWhenThePauseReturned).isEqualTo(1);
            InterleavingRunner.quiesce(run);
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
            assertThat(calls.get()).as("action calls started after the pause returned").isEqualTo(callsWhenThePauseReturned);
            assertThat(run.model.isPaused("a")).isTrue();

            run.model.resumeSubscription("a");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline && !delivered.containsAll(List.of("1", "2"))) {
                LockSupport.parkNanos(5_000_000);
            }
            assertThat(delivered).as("events delivered after the resume").contains("1", "2");
        } finally {
            run.model.shutdown();
        }
    }

    @Example
    void a_start_without_resume_leaves_a_pause_made_during_a_subscribe_started_replay_in_place_and_start_with_resume_runs_it() throws Exception {
        Run run = plainRun();
        try {
            run.history.gate = new CountDownLatch(1);
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            assertThat(run.history.queried.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(InterleavingRunner.execute(run, call(Kind.PAUSE, "a"))).isEqualTo("ok");
            ExclusiveAction.Generation generation = run.monitor.currentGeneration("a");
            assertThat(generation).isNotNull();
            run.history.gate.countDown();
            InterleavingRunner.quiesce(run);
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
            assertThat(generation.received).as("events delivered between the pause returning and the stop").isEmpty();
            assertThat(InterleavingRunner.execute(run, call(Kind.STOP, "a"))).isEqualTo("ok");
            assertThat(InterleavingRunner.execute(run, call(Kind.START_FALSE, null))).isEqualTo("ok");
            InterleavingRunner.quiesce(run);
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(200));
            assertThat(run.model.isPaused("a")).as("whether a start without resume left a paused").isTrue();
            assertThat(generation.received).as("events delivered before a start with resume").isEmpty();

            assertThat(InterleavingRunner.execute(run, call(Kind.START_TRUE, null))).isEqualTo("ok");
            awaitReceived(generation, 2);
            InterleavingRunner.quiesce(run);
            assertThat(generation.received).as("events delivered after the start with resume").contains("1", "2");
            assertThat(run.monitor.s1Violations).isEmpty();
            assertThat(run.monitor.s2Violations).isEmpty();
        } finally {
            run.history.gate.countDown();
            run.model.shutdown();
        }
    }

    @Example
    void a_cancel_ends_the_replays_again_that_a_lost_live_start_asks_for() throws Exception {
        Run run = plainRun();
        AtomicInteger checks = new AtomicInteger();
        CountDownLatch insideTheFirstCheck = new CountDownLatch(1);
        CountDownLatch cancelReturned = new CountDownLatch(1);
        run.live.canResume = checkpoint -> {
            checks.incrementAndGet();
            insideTheFirstCheck.countDown();
            try {
                cancelReturned.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return false;
        };
        try {
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            assertThat(insideTheFirstCheck.await(5, TimeUnit.SECONDS)).as("the replay is inside canResume when the cancel is made").isTrue();
            assertThat(InterleavingRunner.execute(run, call(Kind.CANCEL, "a"))).isEqualTo("ok");
            cancelReturned.countDown();
            InterleavingRunner.quiesce(run);
            assertThat(checks.get()).as("checks, where more than the one made before the cancel returned is a replay again that ran after it").isEqualTo(1);
            assertThat(run.monitor.s2Violations).isEmpty();
            assertThat(run.model.isRunning("a") || run.model.isPaused("a")).isFalse();
        } finally {
            cancelReturned.countDown();
            run.model.shutdown();
        }
    }

    @Example
    void a_subscribe_after_a_cancel_of_the_same_id_in_one_thread_is_known_at_the_end() {
        Scenario scenario = new Scenario(false, 0, 0, List.of(List.of(call(Kind.CANCEL, "a"), call(Kind.SUBSCRIBE, "a")), List.of(call(Kind.SUBSCRIBE, "b"))));
        Run run = InterleavingRunner.run(scenario, false);
        assertThat(run.outcomes.get(0)).as(run.toString()).containsExactly("ok", "ok");
        assertThat(run.knownAtTheEnd).as("a is subscribed after its only cancel returned").contains("a");
    }

    @Example
    void a_start_that_throws_after_it_took_effect_does_not_park_a_later_subscribe() {
        Run run = plainRun();
        try {
            assertThat(InterleavingRunner.execute(run, call(Kind.STOP, "a"))).isEqualTo("ok");
            assertThat(InterleavingRunner.execute(run, new LifecycleCall(Kind.START_TRUE, null, StartFailure.AFTER_EFFECT))).isEqualTo("InjectedStartFailure");
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            InterleavingRunner.quiesce(run);
            assertThat(run.model.isRunning("a")).isTrue();
        } finally {
            run.model.shutdown();
        }
    }

    @Example
    void a_resume_after_a_start_that_failed_before_it_took_effect_starts_the_model_and_the_replay() {
        Run run = plainRun();
        try {
            assertThat(InterleavingRunner.execute(run, call(Kind.STOP, "a"))).isEqualTo("ok");
            assertThat(InterleavingRunner.execute(run, new LifecycleCall(Kind.START_FALSE, null, StartFailure.BEFORE_EFFECT))).isEqualTo("InjectedStartFailure");
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            assertThat(InterleavingRunner.execute(run, call(Kind.RESUME, "a"))).isEqualTo("ok");
            InterleavingRunner.quiesce(run);
            assertThat(run.model.isRunning()).isTrue();
            assertThat(run.model.isRunning("a")).isTrue();
            assertThat(run.monitor.currentGeneration("a").received).containsExactly("1", "2");
        } finally {
            run.model.shutdown();
        }
    }

    @Example
    void a_resume_that_follows_a_stop_leaves_the_model_started_when_the_subscribe_it_resumes_overlaps_the_stop() {
        int unexplained = 0;
        for (int i = 0; i < 500; i++) {
            Scenario scenario = new Scenario(false, 0, 0, List.of(List.of(call(Kind.SUBSCRIBE, "b")), List.of(call(Kind.STOP, null), call(Kind.RESUME, "b"))));
            Run run = InterleavingRunner.run(scenario, false);
            if (!CatchupLifecycleSpec.accepts(scenario, run.outcomes, run.timing(), run.observed, InterleavingRunner.IDS)) {
                unexplained++;
            }
        }
        assertThat(unexplained).isZero();
    }

    @Example
    void a_start_true_that_throws_before_it_took_effect_in_a_model_whose_live_model_already_runs_runs_the_parked_replay_as_the_reference_model_says() {
        List<LifecycleCall> script = List.of(call(Kind.STOP, null), call(Kind.SUBSCRIBE, "a"), call(Kind.START_FALSE, null), new LifecycleCall(Kind.START_TRUE, null, StartFailure.BEFORE_EFFECT));
        CatchupLifecyclePropertyTest.assertSerialScriptGivesWhatTheReferenceModelGives(false, script);
        CatchupLifecyclePropertyTest.assertSerialScriptGivesWhatTheReferenceModelGives(true, script);
    }

    @Example
    void a_start_true_that_throws_after_it_took_effect_runs_the_parked_replay_again() throws Exception {
        Run run = plainRun();
        try {
            run.history.gate = new CountDownLatch(1);
            assertThat(InterleavingRunner.execute(run, call(Kind.SUBSCRIBE, "a"))).isEqualTo("ok");
            assertThat(run.history.queried.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(InterleavingRunner.execute(run, call(Kind.STOP, null))).isEqualTo("ok");
            run.history.gate.countDown();
            InterleavingRunner.quiesce(run);
            assertThat(run.model.isRunning("a")).isFalse();
            assertThat(InterleavingRunner.execute(run, new LifecycleCall(Kind.START_TRUE, null, StartFailure.AFTER_EFFECT))).isEqualTo("InjectedStartFailure");
            InterleavingRunner.quiesce(run);
            assertThat(run.model.isRunning()).isTrue();
            assertThat(run.model.isRunning("a")).as("the parked replay of a runs again").isTrue();
        } finally {
            run.history.gate.countDown();
            run.model.shutdown();
        }
    }
}
