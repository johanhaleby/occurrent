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

package org.occurrent.subscription.api.blocking.internal;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.CatchupThenLiveOptions;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.fail;

/**
 * A catch-up called from inside the code of one handover on another, issue #1605. Each such call is only asked for,
 * reads no marker, and runs once the thread has left the code of every handover, so two handovers whose code calls
 * into each other cannot wait for each other.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverCrossHandoverLifecycleTest {

    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "cross-handover");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        executor.shutdownNow();
    }

    @Test
    void two_live_folds_that_catch_up_each_others_handover_both_complete_and_both_catch_ups_replay() throws Exception {
        List<String> logOfA = new CopyOnWriteArrayList<>();
        List<String> logOfB = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CyclicBarrier bothFolding = new CyclicBarrier(2);
        RecordingSource historyOfA = new RecordingSource(List.of("HA"), false);
        RecordingSource historyOfB = new RecordingSource(List.of("HB"), false);
        AtomicReference<BlockingHandover<String, String>> a = new AtomicReference<>();
        AtomicReference<BlockingHandover<String, String>> b = new AtomicReference<>();
        List<Boolean> answers = new CopyOnWriteArrayList<>();
        a.set(handover("A", payload -> {
            logOfA.add(payload);
            if (payload.equals("A1")) {
                await(bothFolding);
                answers.add(b.get().catchUp(historyOfB));
            }
        }, askRunners));
        b.set(handover("B", payload -> {
            logOfB.add(payload);
            if (payload.equals("B1")) {
                await(bothFolding);
                answers.add(a.get().catchUp(historyOfA));
            }
        }, askRunners));
        goLive(a.get());
        goLive(b.get());

        Future<?> feedingA = executor.submit(() -> a.get().accept("A1"));
        Future<?> feedingB = executor.submit(() -> b.get().accept("B1"));

        assertThat(feedingA).as("A's live fold while it catches up B").succeedsWithin(Duration.ofSeconds(5));
        assertThat(feedingB).as("B's live fold while it catches up A").succeedsWithin(Duration.ofSeconds(5));
        assertThat(answers).as("what the catch-ups from the folds returned").containsExactly(true, true);
        joinAll(askRunners, 2);
        assertThat(historyOfA.replays).as("replays of A's history").hasValue(1);
        assertThat(historyOfB.replays).as("replays of B's history").hasValue(1);
        assertThat(logOfA).containsExactly("A1", "HA");
        assertThat(logOfB).containsExactly("B1", "HB");
        assertThat(a.get().isReadyForLiveDelivery()).isTrue();
        assertThat(b.get().isReadyForLiveDelivery()).isTrue();
    }

    @Test
    void two_replay_folds_that_take_each_others_handover_live_both_complete() throws Exception {
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CyclicBarrier bothReplaying = new CyclicBarrier(2);
        RecordingSource goLiveOfA = new RecordingSource(List.of(), true);
        RecordingSource goLiveOfB = new RecordingSource(List.of(), true);
        AtomicReference<BlockingHandover<String, String>> a = new AtomicReference<>();
        AtomicReference<BlockingHandover<String, String>> b = new AtomicReference<>();
        List<Boolean> answers = new CopyOnWriteArrayList<>();
        a.set(handover("A", payload -> {
            if (payload.equals("HA")) {
                await(bothReplaying);
                answers.add(b.get().catchUp(goLiveOfB));
            }
        }, askRunners));
        b.set(handover("B", payload -> {
            if (payload.equals("HB")) {
                await(bothReplaying);
                answers.add(a.get().catchUp(goLiveOfA));
            }
        }, askRunners));

        Future<Boolean> catchingUpA = executor.submit(() -> a.get().catchUp(new RecordingSource(List.of("HA"), false)));
        Future<Boolean> catchingUpB = executor.submit(() -> b.get().catchUp(new RecordingSource(List.of("HB"), false)));

        assertThat(catchingUpA).as("A's catch-up while its replay fold takes B live").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        assertThat(catchingUpB).as("B's catch-up while its replay fold takes A live").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        assertThat(answers).as("what the catch-ups from the replay folds returned").containsExactly(true, true);
        joinAll(askRunners, 2);
        assertThat(goLiveOfA.lookups).as("marker lookups of the catch-up asked on A").hasValue(1);
        assertThat(goLiveOfB.lookups).as("marker lookups of the catch-up asked on B").hasValue(1);
        assertThat(a.get().isReadyForLiveDelivery()).isTrue();
        assertThat(b.get().isReadyForLiveDelivery()).isTrue();
    }

    // A's fold delivers to B, and B's fold catches A up. The thread is inside the code of both while it asks, and still
    // inside A's once B's call has returned, so nothing of A's catch-up runs until the outer call into A returns. It
    // runs on that thread before that call returns.
    @Test
    void a_catch_up_asked_on_a_handover_from_a_fold_nested_inside_its_own_runs_once_the_outer_call_into_it_returns() {
        List<String> logOfA = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        RecordingSource historyOfA = new RecordingSource(List.of("HA"), false);
        AtomicReference<BlockingHandover<String, String>> a = new AtomicReference<>();
        AtomicReference<BlockingHandover<String, String>> b = new AtomicReference<>();
        AtomicReference<Boolean> answer = new AtomicReference<>();
        AtomicInteger lookupsInsideB = new AtomicInteger(-1);
        AtomicInteger lookupsBackInsideA = new AtomicInteger(-1);
        AtomicInteger replaysBackInsideA = new AtomicInteger(-1);
        a.set(handover("A", payload -> {
            logOfA.add(payload);
            if (payload.equals("A1")) {
                b.get().accept("B1");
                lookupsBackInsideA.set(historyOfA.lookups.get());
                replaysBackInsideA.set(historyOfA.replays.get());
            }
        }, askRunners));
        b.set(handover("B", payload -> {
            if (payload.equals("B1")) {
                answer.set(a.get().catchUp(historyOfA));
                lookupsInsideB.set(historyOfA.lookups.get());
            }
        }, askRunners));
        goLive(a.get());
        goLive(b.get());
        AtomicReference<Thread> feedingThread = new AtomicReference<>();

        Future<?> feeding = executor.submit(() -> {
            feedingThread.set(Thread.currentThread());
            a.get().accept("A1");
        });

        assertThat(feeding).as("the outer call into A").succeedsWithin(Duration.ofSeconds(5));
        assertThat(answer.get()).as("what the catch-up from B's fold returned").isTrue();
        assertThat(lookupsInsideB).as("marker lookups of A's catch-up when it returned inside B's fold").hasValue(0);
        assertThat(lookupsBackInsideA).as("marker lookups of A's catch-up back inside A's fold").hasValue(0);
        assertThat(replaysBackInsideA).as("replays of A's catch-up back inside A's fold").hasValue(0);
        assertThat(askRunners).as("threads started for an ask").isEmpty();
        assertThat(historyOfA.replays).as("replays of A's catch-up when the outer call returned").hasValue(1);
        assertThat(historyOfA.replayThreads).as("threads that replayed A's history").containsExactly(feedingThread.get());
        assertThat(logOfA).containsExactly("A1", "HA");
    }

    // A fold holds a lock that the target's running replay needs, and takes the target live from inside that lock. The
    // call returns without reading the marker or waiting for that replay, which can then take the lock.
    @ParameterizedTest(name = "history {0}")
    @ValueSource(strings = {"none, as goLive", "marked as caught up"})
    void a_catch_up_that_finds_the_marker_written_from_a_fold_holding_a_lock_the_target_s_replay_needs_returns_before_reading_the_marker(String history) throws Exception {
        List<String> logOfTarget = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        ReentrantLock foreignLock = new ReentrantLock();
        CountDownLatch holdsLock = new CountDownLatch(1);
        CountDownLatch replayFolding = new CountDownLatch(1);
        AtomicBoolean lockTakenByTheReplayFold = new AtomicBoolean();
        RecordingSource caughtUp = new RecordingSource(history.startsWith("none") ? List.of() : List.of("M1"), true);
        AtomicReference<Boolean> answer = new AtomicReference<>();
        AtomicInteger lookupsWhenItReturned = new AtomicInteger(-1);
        BlockingHandover<String, String> target = handover("target", payload -> {
            logOfTarget.add(payload);
            if (payload.equals("H1")) {
                replayFolding.countDown();
                awaitLatch(holdsLock);
                lockTakenByTheReplayFold.set(acquiredWithin5Seconds(foreignLock));
                if (lockTakenByTheReplayFold.get()) {
                    foreignLock.unlock();
                }
            }
        }, askRunners);
        BlockingHandover<String, String> caller = handover("caller", payload -> {
            foreignLock.lock();
            try {
                holdsLock.countDown();
                awaitLatch(replayFolding);
                awaitQueuedOn(foreignLock);
                answer.set(target.catchUp(caughtUp));
                lookupsWhenItReturned.set(caughtUp.lookups.get());
            } finally {
                foreignLock.unlock();
            }
        }, askRunners);
        goLive(caller);

        Future<Boolean> replaying = executor.submit(() -> target.catchUp(new RecordingSource(List.of("H1"), false)));
        Future<?> feeding = executor.submit(() -> caller.accept("C1"));

        assertThat(feeding).as("the fold that holds the lock").succeedsWithin(Duration.ofSeconds(5));
        assertThat(answer.get()).as("what the catch-up from the fold returned").isTrue();
        assertThat(lookupsWhenItReturned).as("marker lookups when the catch-up from the fold returned").hasValue(0);
        assertThat(replaying).as("the target's replay").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        assertThat(lockTakenByTheReplayFold).as("the replay fold took the lock").isTrue();
        joinAll(askRunners, 1);
        assertThat(caughtUp.lookups).as("marker lookups once the ask ran").hasValue(1);
        assertThat(caughtUp.replays).as("replays of a history found caught up").hasValue(0);
        assertThat(target.isReadyForLiveDelivery()).isTrue();
        assertThat(logOfTarget).containsExactly("H1");
    }

    // The stop comes after the fold asked and before the thread started for the ask runs, so the ask is stale. It
    // reads nothing, replays nothing and leaves the target stopped.
    @Test
    void a_stop_after_a_catch_up_was_asked_from_another_handover_and_before_its_run_starts_leaves_the_target_stopped() {
        List<String> logOfTarget = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        RecordingSource historyOfTarget = new RecordingSource(List.of("H1"), false);
        AtomicReference<BlockingHandover<String, String>> target = new AtomicReference<>();
        target.set(new BlockingHandover<>(logOfTarget::add, payload -> payload, CatchupThenLiveOptions.defaults(), "target", null, thread -> {
            target.get().stopIfNotCatchingUp();
            askRunners.add(thread);
            thread.start();
        }));
        BlockingHandover<String, String> caller = handover("caller", payload -> target.get().catchUp(historyOfTarget), askRunners);
        goLive(caller);

        feedWithin5Seconds(caller, "C1");

        joinAll(askRunners, 1);
        assertThat(historyOfTarget.lookups).as("marker lookups of the stale ask").hasValue(0);
        assertThat(historyOfTarget.replays).as("replays of the stale ask").hasValue(0);
        assertThat(historyOfTarget.marks).as("markers the stale ask wrote").hasValue(0);
        assertThat(target.get().isReadyForLiveDelivery()).as("target live").isFalse();
        assertThat(target.get().acceptReportingDelivery("P1")).as("a payload fed to the stopped target is kept").isFalse();
        assertThat(logOfTarget).isEmpty();
    }

    // The ask finds the marker written and waits for the target's running replay. The target is stopped while it waits,
    // the way a feed stops it, so once the replay has stopped the ask is stale. It does not drain or revive the target.
    @Test
    void a_stop_while_an_asked_catch_up_that_finds_the_marker_written_waits_for_a_replay_leaves_the_target_stopped() throws Exception {
        List<String> logOfTarget = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch replayFolding = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CountDownLatch lookedUp = new CountDownLatch(1);
        AtomicBoolean keepReplaying = new AtomicBoolean(true);
        RecordingSource running = new RecordingSource(List.of("R1", "R2"), false);
        running.keepReplaying = keepReplaying::get;
        RecordingSource caughtUp = new RecordingSource(List.of(), true);
        caughtUp.onLookup = lookedUp::countDown;
        BlockingHandover<String, String> target = handover("target", payload -> {
            logOfTarget.add(payload);
            if (payload.equals("R1")) {
                replayFolding.countDown();
                awaitLatch(releaseReplay);
            }
        }, askRunners);
        BlockingHandover<String, String> caller = handover("caller", payload -> target.catchUp(caughtUp), askRunners);
        goLive(caller);
        Future<Boolean> replaying = executor.submit(() -> target.catchUp(running));
        awaitLatch(replayFolding);

        try {
            feedWithin5Seconds(caller, "C1");
            awaitLatch(lookedUp);
            assertThat(askRunners).as("threads started for the ask").hasSize(1);
            awaitWaiting(askRunners.get(0));
            keepReplaying.set(false);
            target.stopIfNotCatchingUp();
        } finally {
            releaseReplay.countDown();
        }

        assertThat(replaying).as("the stopped replay").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(false);
        joinAll(askRunners, 1);
        assertThat(caughtUp.historyDone).as("drains of the stale ask").hasValue(0);
        assertThat(target.isReadyForLiveDelivery()).as("target live").isFalse();
        assertThat(target.acceptReportingDelivery("P1")).as("a payload fed to the stopped target is kept").isFalse();
        assertThat(logOfTarget).containsExactly("R1");
    }

    // The same with something to replay, so the ask waits for the replay turn rather than for the end of the replay.
    @Test
    void a_stop_while_an_asked_replay_waits_for_its_turn_replays_and_marks_nothing() throws Exception {
        List<String> logOfTarget = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch replayFolding = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CountDownLatch lookedUp = new CountDownLatch(1);
        AtomicBoolean keepReplaying = new AtomicBoolean(true);
        RecordingSource running = new RecordingSource(List.of("R1", "R2"), false);
        running.keepReplaying = keepReplaying::get;
        RecordingSource asked = new RecordingSource(List.of("A1", "A2"), false);
        asked.onLookup = lookedUp::countDown;
        BlockingHandover<String, String> target = handover("target", payload -> {
            logOfTarget.add(payload);
            if (payload.equals("R1")) {
                replayFolding.countDown();
                awaitLatch(releaseReplay);
            }
        }, askRunners);
        BlockingHandover<String, String> caller = handover("caller", payload -> target.catchUp(asked), askRunners);
        goLive(caller);
        Future<Boolean> replaying = executor.submit(() -> target.catchUp(running));
        awaitLatch(replayFolding);

        try {
            feedWithin5Seconds(caller, "C1");
            awaitLatch(lookedUp);
            assertThat(askRunners).as("threads started for the ask").hasSize(1);
            awaitWaiting(askRunners.get(0));
            keepReplaying.set(false);
            target.stopIfNotCatchingUp();
        } finally {
            releaseReplay.countDown();
        }

        assertThat(replaying).as("the stopped replay").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(false);
        joinAll(askRunners, 1);
        assertThat(asked.marks).as("markers the stale ask wrote").hasValue(0);
        assertThat(target.isReadyForLiveDelivery()).as("target live").isFalse();
        assertThat(logOfTarget).as("folds, none of them from the stale ask").containsExactly("R1");
    }

    // The stop reaches the asked run while it waits for the replay turn, after its one marker lookup. The run ends
    // there without reading the marker a second time, which would fail the target, and the replay that held the turn
    // still takes the target live.
    @Test
    void a_stop_while_an_asked_replay_waits_for_its_turn_does_not_fail_the_target_and_leaves_the_replay_that_holds_the_turn_to_take_it_live() throws Exception {
        List<String> logOfTarget = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch replayFolding = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CountDownLatch lookedUp = new CountDownLatch(1);
        AtomicInteger lookupsOfAsked = new AtomicInteger();
        RecordingSource running = new RecordingSource(List.of("R1", "R2"), false);
        RecordingSource asked = new RecordingSource(List.of("A1", "A2"), false);
        asked.onLookup = () -> {
            if (lookupsOfAsked.incrementAndGet() > 1) {
                throw new RuntimeException("the asked run read the marker a second time");
            }
            lookedUp.countDown();
        };
        BlockingHandover<String, String> target = handover("target", payload -> {
            logOfTarget.add(payload);
            if (payload.equals("R1")) {
                replayFolding.countDown();
                awaitLatch(releaseReplay);
            }
        }, askRunners);
        BlockingHandover<String, String> caller = handover("caller", payload -> target.catchUp(asked), askRunners);
        goLive(caller);
        Future<Boolean> replaying = executor.submit(() -> target.catchUp(running));
        awaitLatch(replayFolding);

        try {
            feedWithin5Seconds(caller, "C1");
            awaitLatch(lookedUp);
            assertThat(askRunners).as("threads started for the ask").hasSize(1);
            awaitWaiting(askRunners.get(0));
            target.stopIfNotCatchingUp();
        } finally {
            releaseReplay.countDown();
        }

        assertThat(replaying).as("the replay that held the turn").succeedsWithin(Duration.ofSeconds(5));
        joinAll(askRunners, 1);
        assertThat(target.refusesPermanently()).as("target failed").isFalse();
        assertThat(lookupsOfAsked).as("marker lookups of the stale ask").hasValue(1);
        assertThat(asked.replays).as("replays of the stale ask").hasValue(0);
        assertThat(asked.marks).as("markers the stale ask wrote").hasValue(0);
        assertThat(logOfTarget).as("folds, none of them from the stale ask").doesNotContain("A1", "A2");
        assertThat(target.isReadyForLiveDelivery()).as("target live").isTrue();
        assertThat(target.acceptIfLive("P1")).as("a live payload fed to the target").isTrue();
        assertThat(logOfTarget).endsWith("P1");
    }

    // The replay a fold asked for on another handover fails where it runs, on a thread of its own. The call that fed the
    // fold returns normally, and the target records the failure.
    @Test
    void a_catch_up_asked_from_another_handover_that_fails_is_recorded_on_the_target_and_not_thrown_to_the_call_that_fed_the_fold() {
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        RecordingSource failing = new RecordingSource(List.of("H1"), false);
        failing.replayFailure = new IllegalStateException("deferred replay failed");
        BlockingHandover<String, String> target = handover("target", payload -> {
        }, askRunners);
        BlockingHandover<String, String> caller = handover("caller", payload -> target.catchUp(failing), askRunners);
        goLive(caller);

        Future<?> feeding = executor.submit(() -> caller.accept("C1"));

        assertThat(feeding).as("the call that fed the fold, returning normally").succeedsWithin(Duration.ofSeconds(5));
        joinAll(askRunners, 1);
        assertThat(failing.replays).as("replays of the asked catch-up").hasValue(1);
        assertThat(target.refusesPermanently()).as("target refuses for good").isTrue();
        assertThat(catchThrowable(target::throwIfRefusesPermanently)).as("what the target throws for a later payload")
                .hasStackTraceContaining("deferred replay failed");
        assertThat(caller.refusesPermanently()).as("caller refuses for good").isFalse();
    }

    // A's fold asks for a replay of A's history, which holds open, and a catch-up of B that has nothing to replay. B does
    // not wait for A's replay.
    @Test
    void a_replay_on_one_handover_does_not_hold_up_a_catch_up_asked_on_another_from_the_same_live_fold() throws Exception {
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch releaseReplayOfA = new CountDownLatch(1);
        RecordingSource historyOfA = new RecordingSource(List.of(), false);
        historyOfA.holdAfterHistory = releaseReplayOfA;
        RecordingSource goLiveOfB = new RecordingSource(List.of(), true);
        AtomicReference<BlockingHandover<String, String>> a = new AtomicReference<>();
        AtomicReference<BlockingHandover<String, String>> b = new AtomicReference<>();
        a.set(handover("A", payload -> {
            a.get().catchUp(historyOfA);
            b.get().catchUp(goLiveOfB);
        }, askRunners));
        b.set(handover("B", payload -> {
        }, askRunners));
        goLive(a.get());

        Future<?> feeding = executor.submit(() -> a.get().accept("A1"));

        try {
            awaitLatch(historyOfA.holding);
            awaitTrue(() -> b.get().isReadyForLiveDelivery(), "B live while A's replay is held");
            assertThat(a.get().isReadyForLiveDelivery()).as("A live while its replay is held").isFalse();
        } finally {
            releaseReplayOfA.countDown();
        }

        assertThat(feeding).as("the call that fed A's fold").succeedsWithin(Duration.ofSeconds(5));
        awaitTrue(() -> a.get().isReadyForLiveDelivery(), "A live once its replay ended");
        assertThat(historyOfA.replays).as("replays of A's history").hasValue(1);
        assertThat(goLiveOfB.lookups).as("marker lookups of the catch-up asked on B").hasValue(1);
    }

    // The same when the ask on B comes from a fold of A's replay.
    @Test
    void a_replay_on_one_handover_does_not_hold_up_a_catch_up_asked_on_another_from_a_fold_of_that_replay() throws Exception {
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch releaseReplayOfA = new CountDownLatch(1);
        RecordingSource historyOfA = new RecordingSource(List.of("HA"), false);
        historyOfA.holdAfterHistory = releaseReplayOfA;
        RecordingSource goLiveOfB = new RecordingSource(List.of(), true);
        AtomicReference<BlockingHandover<String, String>> a = new AtomicReference<>();
        AtomicReference<BlockingHandover<String, String>> b = new AtomicReference<>();
        a.set(handover("A", payload -> b.get().catchUp(goLiveOfB), askRunners));
        b.set(handover("B", payload -> {
        }, askRunners));

        Future<Boolean> replaying = executor.submit(() -> a.get().catchUp(historyOfA));

        try {
            awaitLatch(historyOfA.holding);
            awaitTrue(() -> b.get().isReadyForLiveDelivery(), "B live while A's replay is held");
            assertThat(replaying).as("A's catch-up while its history read is held").isNotDone();
        } finally {
            releaseReplayOfA.countDown();
        }

        assertThat(replaying).as("A's catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        assertThat(a.get().isReadyForLiveDelivery()).isTrue();
        assertThat(goLiveOfB.lookups).as("marker lookups of the catch-up asked on B").hasValue(1);
    }

    // A's replay folds a payload by delivering to B, and B's fold catches B up. Leaving B's fold and A's is what lets
    // that catch-up run, so it has run before A's replay reads on.
    @Test
    void a_catch_up_asked_from_a_fold_nested_inside_a_replay_fold_runs_when_that_fold_ends_not_when_the_replay_does() throws Exception {
        List<String> logOfB = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch releaseReplayOfA = new CountDownLatch(1);
        RecordingSource historyOfA = new RecordingSource(List.of("HA"), false);
        historyOfA.holdAfterHistory = releaseReplayOfA;
        RecordingSource historyOfB = new RecordingSource(List.of("HB"), false);
        AtomicReference<BlockingHandover<String, String>> a = new AtomicReference<>();
        AtomicReference<BlockingHandover<String, String>> b = new AtomicReference<>();
        a.set(handover("A", payload -> b.get().accept("B1"), askRunners));
        b.set(handover("B", payload -> {
            logOfB.add(payload);
            if (payload.equals("B1")) {
                b.get().catchUp(historyOfB);
            }
        }, askRunners));
        goLive(b.get());

        Future<Boolean> replaying = executor.submit(() -> a.get().catchUp(historyOfA));

        try {
            awaitLatch(historyOfA.holding);
            awaitTrue(() -> historyOfB.marks.get() == 1, "B's catch-up marked while A's replay is held");
            awaitTrue(() -> b.get().isReadyForLiveDelivery(), "B live again while A's replay is held");
            assertThat(replaying).as("A's catch-up while its history read is held").isNotDone();
        } finally {
            releaseReplayOfA.countDown();
        }

        assertThat(replaying).as("A's catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        assertThat(logOfB).containsExactly("B1", "HB");
        assertThat(historyOfB.replays).as("replays of B's history").hasValue(1);
        assertThat(a.get().isReadyForLiveDelivery()).isTrue();
    }

    // A's replay fold asks for a catch-up of the live B and then delivers to B from the same fold. B stays live until
    // that fold has returned, so the delivery is not refused.
    @Test
    void a_catch_up_asked_on_a_live_handover_from_a_replay_fold_leaves_it_live_for_a_delivery_from_that_same_fold() throws Exception {
        List<String> logOfB = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        RecordingSource historyOfA = new RecordingSource(List.of("HA"), false);
        RecordingSource historyOfB = new RecordingSource(List.of("HB"), false);
        AtomicReference<BlockingHandover<String, String>> a = new AtomicReference<>();
        AtomicReference<BlockingHandover<String, String>> b = new AtomicReference<>();
        a.set(handover("A", payload -> {
            b.get().catchUp(historyOfB);
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(700);
            while (b.get().isReadyForLiveDelivery() && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            b.get().accept("B1");
        }, askRunners));
        b.set(handover("B", logOfB::add, askRunners));
        goLive(b.get());

        Future<Boolean> replaying = executor.submit(() -> a.get().catchUp(historyOfA));

        assertThat(replaying).as("A's catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        assertThat(a.get().refusesPermanently()).as("A failed").isFalse();
        joinAll(askRunners, 1);
        awaitTrue(() -> b.get().isReadyForLiveDelivery(), "B live once its asked catch-up ended");
        assertThat(logOfB).contains("B1");
        assertThat(historyOfB.replays).as("replays of B's history").hasValue(1);
    }

    // A fold on A asks the live B to catch up, a stop on B ends that ask, and a fold on C asks B to catch up and stays
    // in its fold. A's fold returns, so its thread hands its stopped ask off, and the run that takes it must not start
    // C's ask, since C's fold can still deliver to B. B stays live while C's fold runs, C's delivery to B from that fold
    // is applied, and B's catch-up for C's ask runs once that fold has returned.
    @Test
    void a_stopped_ask_handed_off_by_one_fold_does_not_start_the_ask_another_fold_still_running_made_on_the_same_target() throws Exception {
        List<String> logOfB = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        RecordingSource askedFromA = new RecordingSource(List.of("HB1"), false);
        RecordingSource askedFromC = new RecordingSource(List.of("HB2"), false);
        CountDownLatch releaseReplayOfC = new CountDownLatch(1);
        askedFromC.holdAfterHistory = releaseReplayOfC;
        CountDownLatch askedOnA = new CountDownLatch(1);
        CountDownLatch askedOnC = new CountDownLatch(1);
        CountDownLatch foldOfAReturned = new CountDownLatch(1);
        AtomicBoolean liveWhenFoldOfCDelivers = new AtomicBoolean();
        AtomicBoolean liveWhenFoldOfCReturns = new AtomicBoolean();
        AtomicReference<Throwable> deliveryFromFoldOfC = new AtomicReference<>();
        BlockingHandover<String, String> b = handover("B", logOfB::add, askRunners);
        BlockingHandover<String, String> a = handover("A", payload -> {
            b.catchUp(askedFromA);
            askedOnA.countDown();
            awaitLatch(askedOnC);
        }, askRunners);
        BlockingHandover<String, String> c = handover("C", payload -> {
            b.catchUp(askedFromC);
            askedOnC.countDown();
            awaitLatch(foldOfAReturned);
            // The run the thread of A's fold started either ends, having nothing current to run, or has taken B
            // offline for C's ask and holds in its replay
            assertThat(askRunners).as("threads started for an ask while C's fold runs").hasSize(1);
            Thread runnerOfA = askRunners.get(0);
            awaitTrue(() -> !runnerOfA.isAlive() || askedFromC.holding.getCount() == 0, "the run of A's ask settled");
            liveWhenFoldOfCDelivers.set(b.isReadyForLiveDelivery());
            releaseReplayOfC.countDown();
            deliveryFromFoldOfC.set(catchThrowable(() -> b.accept("CB")));
            liveWhenFoldOfCReturns.set(b.isReadyForLiveDelivery());
        }, askRunners);
        goLive(a);
        goLive(b);
        goLive(c);

        try {
            Future<?> foldOfA = executor.submit(() -> a.accept("A1"));
            awaitLatch(askedOnA);
            b.stopIfNotCatchingUp();
            Future<?> foldOfC = executor.submit(() -> c.accept("C1"));
            assertThat(foldOfA).as("A's delivery").succeedsWithin(Duration.ofSeconds(5));
            foldOfAReturned.countDown();
            assertThat(foldOfC).as("C's delivery").succeedsWithin(Duration.ofSeconds(5));
        } finally {
            foldOfAReturned.countDown();
            releaseReplayOfC.countDown();
        }

        assertThat(liveWhenFoldOfCDelivers).as("B live while C's fold runs, after A's fold returned").isTrue();
        assertThat(deliveryFromFoldOfC).as("what B.accept(..) from C's fold threw").hasValue(null);
        assertThat(liveWhenFoldOfCReturns).as("B live when C's fold returns").isTrue();
        joinAll(askRunners, 2);
        awaitTrue(b::isReadyForLiveDelivery, "B live once the catch-up C asked for ended");
        assertThat(b.refusesPermanently()).as("B failed").isFalse();
        assertThat(askedFromA.replays).as("replays of the stopped ask").hasValue(0);
        assertThat(askedFromC.replays).as("replays of C's ask").hasValue(1);
        assertThat(logOfB).as("folds of B").containsExactly("CB", "HB2");
    }

    // The stop comes inside the asked run's first marker lookup, while a live delivery on the target is held. The ask
    // ends there without waiting for that delivery, and the target stays live.
    @Test
    void a_stop_that_lands_while_an_asked_replay_reads_the_marker_ends_the_ask_without_waiting_for_a_held_live_delivery_and_leaves_the_target_live() throws Exception {
        List<String> logOfTarget = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch deliveryFolding = new CountDownLatch(1);
        CountDownLatch releaseDelivery = new CountDownLatch(1);
        AtomicInteger lookupsOfAsked = new AtomicInteger();
        RecordingSource asked = new RecordingSource(List.of("A1", "A2"), false);
        AtomicReference<BlockingHandover<String, String>> targetRef = new AtomicReference<>();
        asked.onLookup = () -> {
            if (lookupsOfAsked.incrementAndGet() > 1) {
                throw new RuntimeException("the asked run read the marker a second time");
            }
            targetRef.get().stopIfNotCatchingUp();
        };
        BlockingHandover<String, String> target = handover("target", payload -> {
            logOfTarget.add(payload);
            if (payload.equals("L1")) {
                deliveryFolding.countDown();
                awaitLatch(releaseDelivery);
            }
        }, askRunners);
        targetRef.set(target);
        BlockingHandover<String, String> caller = handover("caller", payload -> target.catchUp(asked), askRunners);
        goLive(caller);
        goLive(target);
        Future<?> delivering = executor.submit(() -> target.accept("L1"));
        awaitLatch(deliveryFolding);

        try {
            feedWithin5Seconds(caller, "C1");
            joinAll(askRunners, 1);
            assertThat(delivering).as("the held live delivery while the ask has ended").isNotDone();
            assertThat(target.isReadyForLiveDelivery()).as("target live while the delivery is held").isTrue();
        } finally {
            releaseDelivery.countDown();
        }

        assertThat(delivering).as("the held live delivery").succeedsWithin(Duration.ofSeconds(5));
        assertThat(target.refusesPermanently()).as("target failed").isFalse();
        assertThat(lookupsOfAsked).as("marker lookups of the stopped ask").hasValue(1);
        assertThat(asked.replays).as("replays of the stopped ask").hasValue(0);
        assertThat(asked.marks).as("markers the stopped ask wrote").hasValue(0);
        assertThat(logOfTarget).as("folds, none of them from the stopped ask").containsExactly("L1");
        assertThat(target.acceptIfLive("P1")).as("a live payload fed to the target").isTrue();
    }

    // The stop comes inside the second marker lookup, which the asked run makes under its turn after the live
    // deliveries that were running when it asked have ended.
    @Test
    void a_stop_that_lands_while_an_asked_replay_reads_the_marker_under_its_turn_replays_and_marks_nothing_and_leaves_the_target_live() throws Exception {
        List<String> logOfTarget = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        CountDownLatch deliveryFolding = new CountDownLatch(1);
        CountDownLatch releaseDelivery = new CountDownLatch(1);
        CountDownLatch lookedUp = new CountDownLatch(1);
        AtomicInteger lookupsOfAsked = new AtomicInteger();
        RecordingSource asked = new RecordingSource(List.of("A1", "A2"), false);
        AtomicReference<BlockingHandover<String, String>> targetRef = new AtomicReference<>();
        asked.onLookup = () -> {
            int lookup = lookupsOfAsked.incrementAndGet();
            if (lookup == 1) {
                lookedUp.countDown();
            } else if (lookup == 2) {
                targetRef.get().stopIfNotCatchingUp();
            } else {
                throw new RuntimeException("the asked run read the marker a third time");
            }
        };
        BlockingHandover<String, String> target = handover("target", payload -> {
            logOfTarget.add(payload);
            if (payload.equals("L1")) {
                deliveryFolding.countDown();
                awaitLatch(releaseDelivery);
            }
        }, askRunners);
        targetRef.set(target);
        BlockingHandover<String, String> caller = handover("caller", payload -> target.catchUp(asked), askRunners);
        goLive(caller);
        goLive(target);
        Future<?> delivering = executor.submit(() -> target.accept("L1"));
        awaitLatch(deliveryFolding);

        try {
            feedWithin5Seconds(caller, "C1");
            awaitLatch(lookedUp);
            assertThat(askRunners).as("threads started for the ask").hasSize(1);
            awaitWaiting(askRunners.get(0));
        } finally {
            releaseDelivery.countDown();
        }

        assertThat(delivering).as("the held live delivery").succeedsWithin(Duration.ofSeconds(5));
        joinAll(askRunners, 1);
        assertThat(lookupsOfAsked).as("marker lookups of the stopped ask").hasValue(2);
        assertThat(asked.replays).as("replays of the stopped ask").hasValue(0);
        assertThat(asked.marks).as("markers the stopped ask wrote").hasValue(0);
        assertThat(target.refusesPermanently()).as("target failed").isFalse();
        assertThat(logOfTarget).as("folds, none of them from the stopped ask").containsExactly("L1");
        assertThat(target.isReadyForLiveDelivery()).as("target live").isTrue();
        assertThat(target.acceptIfLive("P2")).as("a live payload fed to the target").isTrue();
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition, String what) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail(what + " did not hold within 5 seconds");
            }
            Thread.onSpinWait();
        }
    }

    private static BlockingHandover<String, String> handover(String noun, Consumer<String> deliver, List<Thread> askRunners) {
        return new BlockingHandover<>(deliver, payload -> payload, CatchupThenLiveOptions.defaults(), noun, null, thread -> {
            askRunners.add(thread);
            thread.start();
        });
    }

    private void feedWithin5Seconds(BlockingHandover<String, String> handover, String payload) {
        assertThat(executor.submit(() -> handover.accept(payload))).as("feeding " + payload).succeedsWithin(Duration.ofSeconds(5));
    }

    private static void goLive(BlockingHandover<String, String> handover) {
        assertThat(handover.catchUp(new RecordingSource(List.of(), true))).as("went live").isTrue();
    }

    private static void joinAll(List<Thread> threads, int expected) {
        assertThat(threads).as("threads started for an ask").hasSize(expected);
        for (Thread thread : threads) {
            try {
                assertThat(thread.join(Duration.ofSeconds(5))).as(thread.getName() + " ended").isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("the other fold did not arrive within 5 seconds", e);
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("latch not released within 5 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static boolean acquiredWithin5Seconds(ReentrantLock lock) {
        try {
            return lock.tryLock(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void awaitQueuedOn(ReentrantLock lock) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!lock.hasQueuedThreads()) {
            if (System.nanoTime() > deadline) {
                fail("no thread queued on the lock within 5 seconds");
            }
            Thread.onSpinWait();
        }
    }

    // A waiting catch-up parks in Object.wait()
    private static void awaitWaiting(Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            if (!thread.isAlive()) {
                fail(thread.getName() + " ended without waiting");
            }
            if (System.nanoTime() > deadline) {
                fail(thread.getName() + " did not start waiting within 5 seconds, it is " + thread.getState());
            }
            Thread.onSpinWait();
        }
    }

    private static final class RecordingSource implements BlockingHandover.Source<String> {
        private final List<String> history;
        private final boolean alreadyCaughtUp;
        final AtomicInteger lookups = new AtomicInteger();
        final AtomicInteger replays = new AtomicInteger();
        final AtomicInteger marks = new AtomicInteger();
        final AtomicInteger historyDone = new AtomicInteger();
        final List<Thread> replayThreads = new CopyOnWriteArrayList<>();
        volatile Runnable onLookup = () -> {
        };
        volatile java.util.function.BooleanSupplier keepReplaying = () -> true;
        volatile RuntimeException replayFailure;
        volatile CountDownLatch holdAfterHistory;
        final CountDownLatch holding = new CountDownLatch(1);

        private RecordingSource(List<String> history, boolean alreadyCaughtUp) {
            this.history = history;
            this.alreadyCaughtUp = alreadyCaughtUp;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            lookups.incrementAndGet();
            onLookup.run();
            return alreadyCaughtUp;
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            replayThreads.add(Thread.currentThread());
            if (replayFailure != null) {
                throw replayFailure;
            }
            CountDownLatch hold = holdAfterHistory;
            if (hold == null) {
                return history.stream();
            }
            return Stream.concat(history.stream(), Stream.of(0).flatMap(ignored -> {
                holding.countDown();
                awaitLatch(hold);
                return Stream.<String>empty();
            }));
        }

        @Override
        public void markCaughtUp() {
            marks.incrementAndGet();
        }

        @Override
        public boolean keepReplaying() {
            return keepReplaying.getAsBoolean();
        }

        @Override
        public void historyDone() {
            historyDone.incrementAndGet();
        }
    }
}
