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

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Which asks an asked run acts for, issue #1605. A run drops every ask a stop or a failure came after, acts for the
 * rest through one source that keeps replaying while any of their sources would, and an asked go-live that waits
 * behind a replay decides for its asks only once no catch-up holds the replay turn.
 * <p>
 * A stale ask is one its caller's feed has stopped. Its source answers {@code keepReplaying()} false even when it
 * reaches the handover after a fresh ask, both carrying the stop count the handover had then.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverAskEligibilityTest {

    private static final int ATTEMPTS_TO_ENTER_THE_WINDOW = 200;

    // The first replay is stopped by its own feed, which leaves the handover's stop count alone. Which waiter takes the
    // monitor first once it lets go of the turn is up to the JVM, and the replacement wins when it waited first. An
    // attempt where the asked go-live won drains L1 and is not asserted on, the first attempt that entered the window is
    @Test
    void a_stop_of_the_replay_that_took_the_turn_while_an_asked_go_live_waited_leaves_a_cold_handover_offline() {
        for (int attempt = 1; attempt <= ATTEMPTS_TO_ENTER_THE_WINDOW; attempt++) {
            // Given
            List<String> view = new CopyOnWriteArrayList<>();
            AtomicReference<Thread> askedRun = new AtomicReference<>();
            BlockingHandover<String, String> t = new BlockingHandover<>(view::add, payload -> payload,
                    CatchupThenLiveOptions.defaults(), "T", null, runner -> {
                askedRun.set(runner);
                runner.start();
            });
            BlockingHandover<String, String> a = new BlockingHandover<>(payload -> t.goLive(), payload -> payload,
                    CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
            assertThat(a.goLive()).as("A went live").isTrue();
            AtomicBoolean marker = new AtomicBoolean();
            AtomicLong clock = new AtomicLong();
            ControllableSource first = new ControllableSource(List.of("H1"), marker, clock);
            ControllableSource replacement = new ControllableSource(List.of("H1"), marker, clock);
            Call<Boolean> firstReplay = startDaemon(() -> t.catchUp(first), "first-replay");
            assertThat(first.awaitParkedOrDone(firstReplay.thread())).as("the first replay parked").isTrue();
            assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered on a T that is not live").isTrue();
            Call<Boolean> replacementReplay = startDaemon(() -> t.catchUp(replacement), "replacement-replay");
            awaitUntil(() -> (replacementReplay.thread().getState() == Thread.State.WAITING || replacementReplay.thread().getState() == Thread.State.TIMED_WAITING), "the replacement replay to wait for the turn");
            Call<Object> asking = startDaemon(() -> {
                a.accept("asks-T-to-go-live");
                return null;
            }, "feeds-A");
            assertThat(thrownWithin(asking.future())).as("what A's fold threw").isNull();
            awaitUntil(() -> askedRun.get() != null && (askedRun.get().getState() == Thread.State.WAITING || askedRun.get().getState() == Thread.State.TIMED_WAITING), "the asked go-live to wait behind the first replay");
            first.cancelled = true;
            first.openAllGates();
            assertThat(joined(firstReplay.thread())).as("the first replay ended").isTrue();
            assertThat(replacement.awaitParkedOrDone(replacementReplay.thread())).as("the replacement replay parked").isTrue();
            if (view.contains("L1")) {
                replacement.openAllGates();
                assertThat(joined(replacementReplay.thread())).as("the replacement replay ended").isTrue();
                assertThat(joined(askedRun.get())).as("the asked run ended").isTrue();
                continue;
            }

            // When
            t.stopIfNotCatchingUp();
            replacement.cancelled = true;
            replacement.openAllGates();

            // Then
            assertThat(joined(replacementReplay.thread())).as("the replacement replay ended").isTrue();
            assertThat(joined(askedRun.get())).as("the asked run ended").isTrue();
            String window = ", window entered on attempt " + attempt;
            assertAll(
                    () -> assertThat(t.isReadyForLiveDelivery()).as("T live" + window).isFalse(),
                    () -> assertThat(view).as("what T's view received" + window).isEmpty(),
                    () -> assertThat(replacement.markerWritten).as("marker written by the stopped replacement" + window).isFalse());
            return;
        }
        throw new AssertionError("no attempt of " + ATTEMPTS_TO_ENTER_THE_WINDOW + " had the replacement replay take the turn before the asked go-live decided");
    }

    // Handed off in one batch from two folds, the stale go-live last, the way a feed that read its stop count before a
    // stop reaches the handover after one that read it after
    @Test
    void a_go_live_asked_after_a_stop_takes_the_handover_live_though_a_go_live_asked_before_it_is_handed_off_after_it() {
        // Given
        List<String> view = new CopyOnWriteArrayList<>();
        HeldRunners runners = new HeldRunners();
        BlockingHandover<String, String> t = new BlockingHandover<>(view::add, payload -> payload,
                CatchupThenLiveOptions.defaults(), "T", null, runners);
        CountDownLatch staleAsked = new CountDownLatch(1);
        CountDownLatch freshHandedOff = new CountDownLatch(1);
        BlockingHandover<String, String> a = new BlockingHandover<>(payload -> {
            t.goLive();
            if (payload.equals("asks-before-the-stop")) {
                staleAsked.countDown();
                awaitLatch(freshHandedOff);
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
        assertThat(a.goLive()).as("A went live").isTrue();
        Call<Object> askingBeforeTheStop = startDaemon(() -> {
            a.accept("asks-before-the-stop");
            return null;
        }, "feeds-A-before-the-stop");
        awaitLatch(staleAsked);
        t.stopIfNotCatchingUp();
        Call<Object> askingAfterTheStop = startDaemon(() -> {
            a.accept("asks-after-the-stop");
            return null;
        }, "feeds-A-after-the-stop");
        assertThat(thrownWithin(askingAfterTheStop.future())).as("what the fold after the stop threw").isNull();
        freshHandedOff.countDown();
        assertThat(thrownWithin(askingBeforeTheStop.future())).as("what the fold before the stop threw").isNull();
        assertThat(runners.held).as("threads started for the batch, held until the test starts them").hasSize(1);

        // When
        runners.startAll();
        runners.joinAll();

        // Then
        assertThat(t.isReadyForLiveDelivery()).as("T live").isTrue();
        t.accept("L1");
        assertThat(view).as("what T's view received").containsExactly("L1");
    }

    // The stored marker path. The drain goes live for the fresh ask and leaves the marker as it is
    @Test
    void a_catch_up_asked_after_a_stop_goes_live_on_a_stored_marker_though_a_stale_catch_up_is_handed_off_after_it() {
        // Given
        Batch batch = Batch.ofTwoCatchUps(true);
        batch.t.stopIfNotCatchingUp();
        batch.askFromOneFold();

        // When
        batch.run();

        // Then
        assertAll(
                () -> assertThat(batch.t.isReadyForLiveDelivery()).as("T live").isTrue(),
                () -> assertThat(batch.fresh.markerWrites).as("markCaughtUp calls on the fresh ask's source").hasValue(0),
                () -> assertThat(batch.stale.markerWrites).as("markCaughtUp calls on the stale ask's source").hasValue(0),
                () -> assertThat(batch.view).as("what T's view received").isEmpty());
        batch.t.accept("L1");
        assertThat(batch.view).as("what T's view received").containsExactly("L1");
    }

    // The replay path. The replay folds the history for the fresh ask and the marker is written through the source of
    // the ask that came last
    @Test
    void a_catch_up_asked_after_a_stop_replays_and_goes_live_though_a_stale_catch_up_is_handed_off_after_it() {
        // Given
        Batch batch = Batch.ofTwoCatchUps(false);
        batch.t.stopIfNotCatchingUp();
        batch.askFromOneFold();

        // When
        batch.run();

        // Then
        assertAll(
                () -> assertThat(batch.t.isReadyForLiveDelivery()).as("T live").isTrue(),
                () -> assertThat(batch.view).as("what T's view received").containsExactly("H1"),
                () -> assertThat(batch.marker).as("marker stored").isTrue(),
                () -> assertThat(batch.fresh.markerWrites.get() + batch.stale.markerWrites.get()).as("markCaughtUp calls over both asks' sources").isEqualTo(1));
        batch.t.accept("L1");
        assertThat(batch.view).as("what T's view received").containsExactly("H1", "L1");
    }

    // The failure path. A stop during the replay makes every ask it answers ineligible, so a throw after it is no
    // failure of theirs
    @Test
    void a_fold_of_an_asked_replay_that_throws_after_a_stop_came_after_every_ask_it_answers_records_no_failure() {
        // Given
        Batch batch = Batch.ofTwoCatchUps(false);
        batch.onFold = payload -> {
            if (payload.equals("H1")) {
                batch.t.stopIfNotCatchingUp();
                throw new IllegalStateException("fold of H1 threw");
            }
        };
        batch.askFromOneFold();

        // When
        batch.run();

        // Then
        assertAll(
                () -> assertThat(batch.t.refusesPermanently()).as("T refuses for good").isFalse(),
                () -> assertThat(batch.t.isReadyForLiveDelivery()).as("T live").isFalse(),
                () -> assertThat(batch.marker).as("marker stored").isFalse());
    }

    // The replay fails with F1, and while the drain after it folds L1 a marker lookup on another thread fails with F2.
    // The fold asks after both were decided, so recording F1 once the drain ends refuses no ask made since
    @Test
    void a_catch_up_asked_during_the_drain_of_a_failed_replay_after_another_failure_was_decided_is_run_once_the_replay_failure_is_recorded() throws InterruptedException {
        // Given
        CountDownLatch inFoldOfL1 = new CountDownLatch(1);
        CountDownLatch releaseFoldOfL1 = new CountDownLatch(1);
        CountDownLatch lookedUpForC = new CountDownLatch(1);
        AtomicBoolean firstFoldOfL1 = new AtomicBoolean(true);
        AtomicReference<BlockingHandover<String, String>> handover = new AtomicReference<>();
        BlockingHandover.Source<String> c = new FailingSource(() -> {
            lookedUpForC.countDown();
            return true;
        }, () -> Stream.of("H1"));
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (payload.equals("L1") && firstFoldOfL1.compareAndSet(true, false)) {
                inFoldOfL1.countDown();
                awaitLatch(releaseFoldOfL1);
                handover.get().catchUp(c);
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        handover.set(t);
        assertThat(t.goLive()).as("T went live").isTrue();
        CountDownLatch inReplayOfA = new CountDownLatch(1);
        CountDownLatch l1Buffered = new CountDownLatch(1);
        BlockingHandover.Source<String> a = new FailingSource(() -> false, () -> {
            inReplayOfA.countDown();
            awaitLatch(l1Buffered);
            throw new IllegalStateException("F1");
        });
        BlockingHandover.Source<String> b = new FailingSource(() -> {
            throw new IllegalStateException("F2");
        }, Stream::empty);
        Call<Boolean> failingReplay = startDaemon(() -> t.catchUp(a), "replay-throws-F1");
        awaitLatch(inReplayOfA);
        assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered during the replay of A").isTrue();
        l1Buffered.countDown();
        awaitLatch(inFoldOfL1);
        Call<Boolean> failingLookup = startDaemon(() -> t.catchUp(b), "lookup-throws-F2");
        assertThat(thrownWithin(failingLookup.future())).as("what the catch-up of B threw").hasMessage("F2");

        // When
        releaseFoldOfL1.countDown();

        // Then
        assertThat(thrownWithin(failingReplay.future())).as("what the catch-up of A threw").hasMessage("F1");
        assertThat(lookedUpForC.await(5, TimeUnit.SECONDS)).as("the marker of C looked up by the asked run").isTrue();
    }

    private static final class FailingSource implements BlockingHandover.Source<String> {
        private final BooleanSupplier lookup;
        private final Supplier<Stream<String>> history;

        FailingSource(BooleanSupplier lookup, Supplier<Stream<String>> history) {
            this.lookup = lookup;
            this.history = history;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return lookup.getAsBoolean();
        }

        @Override
        public Stream<String> replay() {
            return history.get();
        }

        @Override
        public void markCaughtUp() {
        }
    }

    // A cold T and a live A whose one fold asks T for a catch-up through the fresh source and then through the stale
    // one. T's asked run is held until run(), so both asks form one batch.
    private static final class Batch {
        final List<String> view = new CopyOnWriteArrayList<>();
        final AtomicBoolean marker;
        final FeedSource fresh;
        final FeedSource stale;
        final HeldRunners runners = new HeldRunners();
        final BlockingHandover<String, String> t;
        final BlockingHandover<String, String> a;
        volatile Consumer<String> onFold = payload -> {
        };

        private Batch(boolean markerStored) {
            marker = new AtomicBoolean(markerStored);
            fresh = new FeedSource(marker, true);
            stale = new FeedSource(marker, false);
            t = new BlockingHandover<>(payload -> {
                onFold.accept(payload);
                view.add(payload);
            }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, runners);
            a = new BlockingHandover<>(payload -> {
                t.catchUp(fresh);
                t.catchUp(stale);
            }, payload -> payload, CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
            assertThat(a.goLive()).as("A went live").isTrue();
        }

        static Batch ofTwoCatchUps(boolean markerStored) {
            return new Batch(markerStored);
        }

        void askFromOneFold() {
            Call<Object> asking = startDaemon(() -> {
                a.accept("asks-T-to-catch-up");
                return null;
            }, "feeds-A");
            assertThat(thrownWithin(asking.future())).as("what A's fold threw").isNull();
            assertThat(runners.held).as("threads started for the batch, held until the test starts them").hasSize(1);
        }

        void run() {
            runners.startAll();
            runners.joinAll();
        }
    }

    // The history H1 behind a marker the sources of one batch share. A stale source is one its feed has stopped.
    private static final class FeedSource implements BlockingHandover.Source<String> {
        private final AtomicBoolean marker;
        private final boolean feedRunning;
        final AtomicInteger markerWrites = new AtomicInteger();

        FeedSource(AtomicBoolean marker, boolean feedRunning) {
            this.marker = marker;
            this.feedRunning = feedRunning;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return marker.get();
        }

        @Override
        public Stream<String> replay() {
            return Stream.of("H1");
        }

        @Override
        public boolean keepReplaying() {
            return feedRunning;
        }

        @Override
        public void markCaughtUp() {
            markerWrites.incrementAndGet();
            marker.set(true);
        }
    }

    // Holds every thread T starts for its asks until the test starts them
    private static final class HeldRunners implements Consumer<Thread> {
        final List<Thread> held = new CopyOnWriteArrayList<>();

        @Override
        public void accept(Thread thread) {
            held.add(thread);
        }

        void startAll() {
            held.forEach(Thread::start);
        }

        void joinAll() {
            for (Thread thread : held) {
                assertThat(joined(thread)).as(thread.getName() + " ended").isTrue();
            }
        }
    }

    private record Call<V>(FutureTask<V> future, Thread thread) {
    }

    private static <V> Call<V> startDaemon(Callable<V> task, String name) {
        FutureTask<V> future = new FutureTask<>(task);
        Thread thread = new Thread(future, name);
        thread.setDaemon(true);
        thread.start();
        return new Call<>(future, thread);
    }

    private static Throwable thrownWithin(FutureTask<?> future) {
        try {
            future.get(5, TimeUnit.SECONDS);
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (TimeoutException e) {
            throw new AssertionError("the call did not return within 5 seconds");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static boolean joined(Thread thread) {
        try {
            return thread.join(Duration.ofSeconds(5));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void awaitUntil(BooleanSupplier condition, String what) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.onSpinWait();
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
}
