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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.CatchUpOutcome;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A go-live that waits behind a running replay drains the buffer itself once that replay has ended, under its own
 * source's stop.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverGoLiveBehindAReplayTest {

    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);

    // Red on 5c953f8f3d: the go-live waiting behind the replay sets it to go live when it stops, so the stopped replay
    // applies e and goes live
    @Test
    void a_replay_a_stop_ends_while_a_go_live_waits_behind_it_does_not_drain_the_buffer_and_the_stopped_go_live_leaves_it() {
        // Given
        View view = new View();
        CountDownLatch foldingR1 = new CountDownLatch(1);
        CountDownLatch releaseR1 = new CountDownLatch(1);
        view.on("r1", () -> {
            foldingR1.countDown();
            awaitInFold(releaseR1);
        });
        AtomicBoolean wanted = new AtomicBoolean(true);
        BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
        Call<Boolean> r = startDaemon(() -> h.catchUp(new Replays(wanted::get, "r1", "r2")), "replays");
        awaitLatch(foldingR1);
        Call<CatchUpOutcome> g = startDaemon(() -> h.catchUpReportingOutcome(new AlreadyCaughtUp(wanted::get)), "goes-live");
        awaitWaiting(g.thread(), "the go-live to wait for the replay");

        // When
        wanted.set(false);
        h.stopIfNotCatchingUp();
        assertThat(resultOf(feedWithoutWaiting(h, "e"))).as("e buffered while the replay runs").isTrue();
        releaseR1.countDown();

        // Then
        assertThat(resultOf(r)).as("what the stopped replay returned").isFalse();
        CatchUpOutcome outcome = resultOf(g);
        assertAll(
                () -> assertThat(view.applied).as("what H applied").containsExactly("r1"),
                () -> assertThat(outcome).as("what the go-live reported").isEqualTo(CatchUpOutcome.STOPPED),
                () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery").isFalse());
    }

    // Red on 5c953f8f3d: a go-live that finds R2 replaying reports caught up without draining. R2 takes the turn after
    // R1 either before the go-live waiting for R1 claims the drain or after it, so the loop meets both orders.
    @Test
    void a_go_live_reports_caught_up_only_when_it_drained_the_buffer_itself_and_not_when_a_replay_that_started_while_it_waited_runs() {
        for (int iteration = 0; iteration < 200; iteration++) {
            // Given
            View view = new View();
            CountDownLatch foldingR1 = new CountDownLatch(1);
            CountDownLatch releaseR1 = new CountDownLatch(1);
            view.on("r1", () -> {
                foldingR1.countDown();
                awaitInFold(releaseR1);
            });
            BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
            Call<Boolean> first = startDaemon(() -> h.catchUp(new Replays(() -> true, "r1")), "first-replay");
            awaitLatch(foldingR1);
            Call<Boolean> second = startDaemon(() -> h.catchUp(new Replays(() -> true, "r2")), "second-replay");
            awaitWaiting(second.thread(), "the second replay to wait for the first");
            AlreadyCaughtUp goLiveSource = new AlreadyCaughtUp(() -> true);
            Call<CatchUpOutcome> g = startDaemon(() -> h.catchUpReportingOutcome(goLiveSource), "goes-live");
            awaitWaiting(g.thread(), "the go-live to wait for the first replay");

            // When
            releaseR1.countDown();

            // Then
            CatchUpOutcome outcome = resultOf(g);
            assertThat(resultOf(first)).as("what the first replay returned").isTrue();
            assertThat(resultOf(second)).as("what the second replay returned").isTrue();
            assertThat(outcome == CatchUpOutcome.CAUGHT_UP)
                    .as("caught up on iteration %d, reported %s, drained %s", iteration, outcome, goLiveSource.drained.get())
                    .isEqualTo(goLiveSource.drained.get());
        }
    }

    // Red on 7080be4563: a go-live that finds R2 replaying reports caught up without draining, and R2 stopped on a
    // handover that is not live leaves e buffered. R2 waits first, so it mostly takes the turn after the stopped R1
    // before the go-live claims the drain. The loop meets both orders and asserts the first one was met.
    @Test
    void a_go_live_behind_a_replay_that_a_second_replay_replaces_waits_for_the_second_and_goes_live_when_a_stop_ends_it() {
        int goLiveWaitedForR2 = 0;
        for (int iteration = 0; iteration < 200; iteration++) {
            // Given
            View view = new View();
            CountDownLatch foldingR1 = new CountDownLatch(1);
            CountDownLatch releaseR1 = new CountDownLatch(1);
            AtomicBoolean wantedR1 = new AtomicBoolean(true);
            AtomicBoolean wantedR2 = new AtomicBoolean(true);
            AtomicReference<Thread.State> goLiveWhileR2Replays = new AtomicReference<>();
            List<String> returned = new CopyOnWriteArrayList<>();
            BlockingHandover<String, String> h = BlockingHandover.create(view, payload -> payload, CatchupThenLiveOptions.defaults(), "T");
            AtomicReference<Thread> goLiveThread = new AtomicReference<>();
            view.on("r1", () -> {
                foldingR1.countDown();
                awaitInFold(releaseR1);
            });
            view.on("r2", () -> {
                goLiveWhileR2Replays.set(waitingOrEnded(goLiveThread.get()));
                h.acceptReportingDelivery("e");
                wantedR2.set(false);
            });
            Call<Boolean> first = startDaemon(() -> h.catchUp(new Replays(wantedR1::get, "r1", "r1b")), "first-replay");
            awaitLatch(foldingR1);
            Call<Boolean> second = startDaemon(() -> {
                try {
                    return h.catchUp(new Replays(wantedR2::get, "r2", "r3"));
                } finally {
                    returned.add("second-replay");
                }
            }, "second-replay");
            awaitWaiting(second.thread(), "the second replay to wait for the first");
            Call<Boolean> g = startDaemon(() -> {
                try {
                    return h.goLive();
                } finally {
                    returned.add("go-live");
                }
            }, "goes-live");
            goLiveThread.set(g.thread());
            awaitWaiting(g.thread(), "the go-live to wait for the first replay");

            // When
            wantedR1.set(false);
            releaseR1.countDown();

            // Then
            boolean wentLive = resultOf(g);
            assertThat(resultOf(first)).as("what the stopped first replay returned").isFalse();
            assertThat(resultOf(second)).as("what the stopped second replay returned").isFalse();
            boolean waitedForR2 = goLiveWhileR2Replays.get() == Thread.State.WAITING || goLiveWhileR2Replays.get() == Thread.State.TIMED_WAITING;
            if (waitedForR2) {
                goLiveWaitedForR2++;
            }
            int finalIteration = iteration;
            assertAll(
                    () -> assertThat(wentLive).as("what the go-live returned on iteration %d", finalIteration).isTrue(),
                    () -> assertThat(!waitedForR2 || returned.equals(List.of("second-replay", "go-live")))
                            .as("the go-live waiting while R2 replayed returned after R2 on iteration %d, returns %s", finalIteration, returned)
                            .isTrue(),
                    () -> assertThat(h.isReadyForLiveDelivery()).as("H ready for live delivery on iteration %d", finalIteration).isTrue(),
                    () -> assertThat(view.applied).as("what H applied on iteration %d", finalIteration).containsExactly("r1", "r2", "e"));
            assertThat(resultOf(feedWithoutWaiting(h, "f"))).as("f delivered on iteration %d", iteration).isTrue();
            assertThat(view.applied).as("what H applied live on iteration %d", iteration).containsExactly("r1", "r2", "e", "f");
        }
        assertThat(goLiveWaitedForR2).as("iterations where the go-live still waited while R2 replayed").isPositive();
    }

    /** Applies a payload once the behaviour set for it returns */
    private static final class View implements Consumer<String> {
        final List<String> applied = new CopyOnWriteArrayList<>();
        private final Map<String, Runnable> behaviours = new ConcurrentHashMap<>();

        void on(String payload, Runnable behaviour) {
            behaviours.put(payload, behaviour);
        }

        @Override
        public void accept(String payload) {
            behaviours.getOrDefault(payload, () -> {
            }).run();
            applied.add(payload);
        }
    }

    private static final class AlreadyCaughtUp implements BlockingHandover.Source<String> {
        private final BooleanSupplier keepReplaying;
        final AtomicBoolean drained = new AtomicBoolean();

        AlreadyCaughtUp(BooleanSupplier keepReplaying) {
            this.keepReplaying = keepReplaying;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return true;
        }

        @Override
        public Stream<String> replay() {
            throw new AssertionError("already caught up");
        }

        @Override
        public boolean keepReplaying() {
            return keepReplaying.getAsBoolean();
        }

        @Override
        public void historyDone() {
            drained.set(true);
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class Replays implements BlockingHandover.Source<String> {
        private final BooleanSupplier keepReplaying;
        private final List<String> history;

        Replays(BooleanSupplier keepReplaying, String... history) {
            this.keepReplaying = keepReplaying;
            this.history = List.of(history);
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return false;
        }

        @Override
        public Stream<String> replay() {
            return history.stream();
        }

        @Override
        public boolean keepReplaying() {
            return keepReplaying.getAsBoolean();
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private record Call<V>(FutureTask<V> future, Thread thread) {
    }

    private static Call<Boolean> feedWithoutWaiting(BlockingHandover<String, String> handover, String payload) {
        return startDaemon(() -> handover.acceptReportingDelivery(payload), "feeds-without-waiting-" + payload);
    }

    private static <V> Call<V> startDaemon(Callable<V> task, String name) {
        FutureTask<V> future = new FutureTask<>(task);
        Thread thread = new Thread(future, name);
        thread.setDaemon(true);
        thread.start();
        return new Call<>(future, thread);
    }

    private static <V> V resultOf(Call<V> call) {
        assertThat(call.future()).as(call.thread().getName()).succeedsWithin(FIVE_SECONDS);
        return call.future().resultNow();
    }

    private static void awaitWaiting(Thread thread, String what) {
        long deadline = System.nanoTime() + FIVE_SECONDS.toNanos();
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.onSpinWait();
        }
    }

    private static Thread.State waitingOrEnded(Thread thread) {
        long deadline = System.nanoTime() + FIVE_SECONDS.toNanos();
        Thread.State state = thread.getState();
        while (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING && state != Thread.State.TERMINATED && System.nanoTime() < deadline) {
            Thread.onSpinWait();
            state = thread.getState();
        }
        return state;
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).as("latch released within 5 seconds").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void awaitInFold(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("fold not released within 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
