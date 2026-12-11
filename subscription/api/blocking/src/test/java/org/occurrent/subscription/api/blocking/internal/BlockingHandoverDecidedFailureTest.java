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

import java.lang.reflect.Field;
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
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A failure is decided once, by the catch-up or drain that fails, and the first one decided stays the cause of every
 * refusal. A direct catch-up refuses for a failure decided since it was called, and a refusal for a failure already
 * decided decides nothing, so an ask made after that failure still runs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverDecidedFailureTest {

    // B's marker lookup fails while A's is held, so A is refused before it takes the replay turn
    @Test
    void a_catch_up_whose_marker_lookup_outlasts_another_catch_up_failing_is_refused_without_replaying() throws InterruptedException {
        // Given
        List<String> view = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(view::add, payload -> payload,
                CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        CountDownLatch inLookupOfA = new CountDownLatch(1);
        CountDownLatch releaseLookupOfA = new CountDownLatch(1);
        ScriptedSource a = new ScriptedSource(() -> {
            inLookupOfA.countDown();
            awaitLatch(releaseLookupOfA);
            return false;
        }, () -> {
        }, () -> Stream.of("H1"));
        ScriptedSource b = new ScriptedSource(() -> {
            throw new IllegalStateException("F");
        }, () -> {
        }, Stream::empty);
        Call<Boolean> catchingUp = startDaemon(() -> t.catchUp(a), "lookup-of-A-held");
        awaitLatch(inLookupOfA);
        Call<Boolean> failingLookup = startDaemon(() -> t.catchUp(b), "lookup-throws-F");
        assertThat(thrownWithin(failingLookup.future())).as("what the catch-up of B threw").hasMessage("F");

        // When
        releaseLookupOfA.countDown();

        // Then
        Throwable thrown = thrownWithin(catchingUp.future());
        assertAll(
                () -> assertThat(thrown).as("what the catch-up of A threw").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class),
                () -> assertThat(a.replaysStarted).as("replays of A started").hasValue(0),
                () -> assertThat(a.replays).as("histories of A read").hasValue(0),
                () -> assertThat(a.markerWrites).as("markers of A written").hasValue(0),
                () -> assertThat(view).as("folded by T").isEmpty());
    }

    // A waits at a fence the way a projection feed's replay waits for liveFeedReady(), and B's lookup fails meanwhile.
    // U's fold asks for C after that failure and stays on the stack until the fence refused A, so C's ask is made
    // between the failure and the refusal
    @Test
    void a_catch_up_asked_between_a_failure_and_the_fence_refusal_it_causes_still_runs() throws InterruptedException {
        // Given
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        CountDownLatch atFenceOfA = new CountDownLatch(1);
        CountDownLatch fenceOfAClosed = new CountDownLatch(1);
        CountDownLatch cAsked = new CountDownLatch(1);
        ScriptedSource a = new ScriptedSource(() -> false, () -> {
            atFenceOfA.countDown();
            awaitUntil(() -> !t.runningReplayKeepsReplaying(), "the fence of A to close");
            fenceOfAClosed.countDown();
            awaitLatch(cAsked);
        }, () -> {
            t.throwIfFailedSinceRunningReplayTookItsTurn();
            return Stream.empty();
        });
        ScriptedSource b = new ScriptedSource(() -> {
            throw new IllegalStateException("F");
        }, () -> {
        }, Stream::empty);
        CountDownLatch lookedUpForC = new CountDownLatch(1);
        AtomicLong failuresWhenCLookedUp = new AtomicLong(-1);
        ScriptedSource c = new ScriptedSource(() -> {
            failuresWhenCLookedUp.set(failuresDecided(t));
            lookedUpForC.countDown();
            return true;
        }, () -> {
        }, Stream::empty);
        CountDownLatch releaseFoldOfU = new CountDownLatch(1);
        BlockingHandover<String, String> u = new BlockingHandover<>(payload -> {
            t.catchUp(c);
            cAsked.countDown();
            awaitLatch(releaseFoldOfU);
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "U", null, Thread::start);
        assertThat(u.goLive()).as("U went live").isTrue();
        long failuresBefore = failuresDecided(t);
        Call<Boolean> replaying = startDaemon(() -> t.catchUp(a), "replay-waits-at-fence");
        awaitLatch(atFenceOfA);
        Call<Boolean> failingLookup = startDaemon(() -> t.catchUp(b), "lookup-throws-F");
        assertThat(thrownWithin(failingLookup.future())).as("what the catch-up of B threw").hasMessage("F");
        awaitLatch(fenceOfAClosed);
        Call<Object> asking = startDaemon(() -> {
            u.accept("asks-T-to-catch-up");
            return null;
        }, "feeds-U");
        assertThat(thrownWithin(replaying.future())).as("what the catch-up of A threw at its fence").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class);
        long failuresAfterFenceRefusal = failuresDecided(t);

        // When
        releaseFoldOfU.countDown();

        // Then
        assertThat(thrownWithin(asking.future())).as("what U's fold threw").isNull();
        boolean cLookedUp = lookedUpForC.await(5, TimeUnit.SECONDS);
        assertAll(
                () -> assertThat(cLookedUp).as("the marker of C looked up by the asked run").isTrue(),
                () -> assertThat(failuresAfterFenceRefusal - failuresBefore).as("failures decided once the fence refused A").isEqualTo(1),
                () -> assertThat(failuresWhenCLookedUp.get() - failuresBefore).as("failures decided when the marker of C was looked up").isEqualTo(1));
    }

    // The replay fails with F1, which is decided at once and recorded only once the drain that folds L1 ends. While that
    // fold is held a marker lookup fails with F2, decided after F1 and recorded before it
    @Test
    void the_failure_decided_first_stays_the_cause_when_a_failure_decided_later_is_recorded_first() throws InterruptedException {
        // Given
        CountDownLatch inFoldOfL1 = new CountDownLatch(1);
        CountDownLatch releaseFoldOfL1 = new CountDownLatch(1);
        AtomicBoolean firstFoldOfL1 = new AtomicBoolean(true);
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (payload.equals("L1") && firstFoldOfL1.compareAndSet(true, false)) {
                inFoldOfL1.countDown();
                awaitLatch(releaseFoldOfL1);
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        assertThat(t.goLive()).as("T went live").isTrue();
        CountDownLatch inReplayOfA = new CountDownLatch(1);
        CountDownLatch l1Buffered = new CountDownLatch(1);
        ScriptedSource a = new ScriptedSource(() -> false, () -> {
        }, () -> {
            inReplayOfA.countDown();
            awaitLatch(l1Buffered);
            throw new IllegalStateException("F1");
        });
        ScriptedSource b = new ScriptedSource(() -> {
            throw new IllegalStateException("F2");
        }, () -> {
        }, Stream::empty);
        Call<Boolean> failingReplay = startDaemon(() -> t.catchUp(a), "replay-throws-F1");
        awaitLatch(inReplayOfA);
        assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered during the replay of A").isTrue();
        l1Buffered.countDown();
        awaitLatch(inFoldOfL1);

        // When
        Call<Boolean> failingLookup = startDaemon(() -> t.catchUp(b), "lookup-throws-F2");
        assertThat(thrownWithin(failingLookup.future())).as("what the catch-up of B threw").hasMessage("F2");
        Throwable refusedWhileF1Undrained = catchThrowable(t::throwIfRefusesPermanently);
        releaseFoldOfL1.countDown();

        // Then
        assertThat(thrownWithin(failingReplay.future())).as("what the catch-up of A threw").hasMessage("F1");
        Throwable refusedOnceF1Recorded = catchThrowable(t::throwIfRefusesPermanently);
        Throwable refusedPayload = catchThrowable(() -> t.accept("L2"));
        assertAll(
                () -> assertThat(t.refusesPermanently()).as("T refuses for good").isTrue(),
                () -> assertThat(refusedWhileF1Undrained).as("refusal while the drain after F1 was held").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class).cause().hasMessage("F1"),
                () -> assertThat(refusedOnceF1Recorded).as("refusal once F1 was recorded").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class).cause().hasMessage("F1"),
                () -> assertThat(refusedPayload).as("refusal of L2").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class).cause().hasMessage("F1"));
    }

    // A holds the replay turn while its marker is read again, and B's lookup fails during that read, which then finds A
    // caught up
    @Test
    void a_catch_up_whose_second_marker_lookup_outlasts_another_catch_up_failing_is_refused_rather_than_caught_up() throws InterruptedException {
        // Given
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        AtomicInteger lookupsOfA = new AtomicInteger();
        CountDownLatch inSecondLookupOfA = new CountDownLatch(1);
        CountDownLatch releaseSecondLookupOfA = new CountDownLatch(1);
        ScriptedSource a = new ScriptedSource(() -> {
            if (lookupsOfA.incrementAndGet() == 1) {
                return false;
            }
            inSecondLookupOfA.countDown();
            awaitLatch(releaseSecondLookupOfA);
            return true;
        }, () -> {
        }, Stream::empty);
        ScriptedSource b = new ScriptedSource(() -> {
            throw new IllegalStateException("F");
        }, () -> {
        }, Stream::empty);
        Call<Boolean> catchingUp = startDaemon(() -> t.catchUp(a), "second-lookup-of-A-held");
        awaitLatch(inSecondLookupOfA);
        Call<Boolean> failingLookup = startDaemon(() -> t.catchUp(b), "lookup-throws-F");
        assertThat(thrownWithin(failingLookup.future())).as("what the catch-up of B threw").hasMessage("F");

        // When
        releaseSecondLookupOfA.countDown();

        // Then
        Throwable thrown = thrownWithin(catchingUp.future());
        assertAll(
                () -> assertThat(thrown).as("what the catch-up of A threw").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class),
                () -> assertThat(a.markerWrites).as("markers of A written").hasValue(0));
    }

    // The fold of H1 overflows the buffer, asks for D and rethrows the overflow, which ends the replay of A. The ask
    // runs on the thread of A once its call has thrown
    @Test
    void a_buffer_overflow_that_ends_a_replay_is_decided_once_so_a_catch_up_asked_after_it_still_runs() throws InterruptedException {
        // Given
        AtomicReference<BlockingHandover<String, String>> handover = new AtomicReference<>();
        CountDownLatch lookedUpForD = new CountDownLatch(1);
        ScriptedSource d = new ScriptedSource(() -> {
            lookedUpForD.countDown();
            return true;
        }, () -> {
        }, Stream::empty);
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (!payload.equals("H1")) {
                return;
            }
            BlockingHandover.PreDispatchRefusalException overflow = null;
            for (int i = 0; overflow == null && i < 3; i++) {
                try {
                    handover.get().acceptReportingDelivery("L" + i);
                } catch (BlockingHandover.PreDispatchRefusalException e) {
                    overflow = e;
                }
            }
            if (overflow == null) {
                throw new AssertionError("the buffer of T did not overflow");
            }
            handover.get().catchUp(d);
            throw overflow;
        }, payload -> payload, new CatchupThenLiveOptions(CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE, 1), "T", null, Thread::start);
        handover.set(t);
        ScriptedSource a = new ScriptedSource(() -> false, () -> {
        }, () -> Stream.of("H1"));
        long failuresBefore = failuresDecided(t);

        // When
        Call<Boolean> overflowing = startDaemon(() -> t.catchUp(a), "fold-overflows-buffer");

        // Then
        Throwable thrown = thrownWithin(overflowing.future());
        boolean dLookedUp = lookedUpForD.await(5, TimeUnit.SECONDS);
        long failuresAfter = failuresDecided(t);
        assertAll(
                () -> assertThat(thrown).as("what the catch-up of A threw").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class),
                () -> assertThat(dLookedUp).as("the marker of D looked up by the asked run").isTrue(),
                () -> assertThat(failuresAfter - failuresBefore).as("failures decided by the overflow").isEqualTo(1));
    }

    // A's source does not stop for a failure, so its replay runs to the end after B's lookup fails during the fold of H1
    @Test
    void a_replay_that_runs_on_past_another_catch_up_failing_is_refused_where_it_completes() throws InterruptedException {
        // Given
        CountDownLatch inFoldOfH1 = new CountDownLatch(1);
        CountDownLatch releaseFoldOfH1 = new CountDownLatch(1);
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (payload.equals("H1")) {
                inFoldOfH1.countDown();
                awaitLatch(releaseFoldOfH1);
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        ScriptedSource a = new ScriptedSource(() -> false, () -> {
        }, () -> Stream.of("H1", "H2"));
        ScriptedSource b = new ScriptedSource(() -> {
            throw new IllegalStateException("F");
        }, () -> {
        }, Stream::empty);
        Call<Boolean> replaying = startDaemon(() -> t.catchUp(a), "fold-of-H1-held");
        awaitLatch(inFoldOfH1);
        Call<Boolean> failingLookup = startDaemon(() -> t.catchUp(b), "lookup-throws-F");
        assertThat(thrownWithin(failingLookup.future())).as("what the catch-up of B threw").hasMessage("F");

        // When
        releaseFoldOfH1.countDown();

        // Then
        Throwable thrown = thrownWithin(replaying.future());
        assertAll(
                () -> assertThat(thrown).as("what the catch-up of A threw").isInstanceOf(BlockingHandover.PreDispatchRefusalException.class),
                () -> assertThat(a.markerWrites).as("markers of A written").hasValue(0));
    }

    // Read through reflection, so the handover keeps no accessor for tests only
    private static long failuresDecided(BlockingHandover<?, ?> handover) {
        try {
            Field field = BlockingHandover.class.getDeclaredField("failuresDecided");
            field.setAccessible(true);
            return field.getLong(handover);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static final class ScriptedSource implements BlockingHandover.Source<String> {
        private final BooleanSupplier lookup;
        private final Runnable onReplayStarted;
        private final Supplier<Stream<String>> history;
        final AtomicInteger replaysStarted = new AtomicInteger();
        final AtomicInteger replays = new AtomicInteger();
        final AtomicInteger markerWrites = new AtomicInteger();

        ScriptedSource(BooleanSupplier lookup, Runnable onReplayStarted, Supplier<Stream<String>> history) {
            this.lookup = lookup;
            this.onReplayStarted = onReplayStarted;
            this.history = history;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return lookup.getAsBoolean();
        }

        @Override
        public void replayStarted() {
            replaysStarted.incrementAndGet();
            onReplayStarted.run();
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            return history.get();
        }

        @Override
        public void markCaughtUp() {
            markerWrites.incrementAndGet();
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
