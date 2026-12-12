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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.PreDispatchRefusalException;
import org.occurrent.subscription.internal.HandoverMessages;

import java.time.Duration;
import java.util.ArrayList;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * The de-dup key of a live payload is taken as the payload arrives, on the feeding thread and outside the handover's
 * monitor. A key function that throws or returns null refuses that payload alone, the drain never runs it, and a
 * failure a drain records is the latest failure from the lock section that records it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverKeyOnArrivalTest {

    enum KeyFailure {THROWS, RETURNS_NULL}

    enum Feed {
        ACCEPT, ACCEPT_REPORTING_DELIVERY;

        Object offer(BlockingHandover<String, String> handover, String payload) {
            if (this == ACCEPT) {
                handover.accept(payload);
                return null;
            }
            return handover.acceptReportingDelivery(payload);
        }
    }

    static Stream<Arguments> keyFailuresAndFeeds() {
        List<Arguments> arguments = new ArrayList<>();
        for (KeyFailure keyFailure : KeyFailure.values()) {
            for (Feed feed : Feed.values()) {
                arguments.add(Arguments.of(keyFailure, feed));
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest(name = "key function {0}, fed through {1}")
    @MethodSource("keyFailuresAndFeeds")
    void a_payload_whose_key_fails_during_a_catch_up_is_refused_to_its_feeder_and_the_catch_up_delivers_the_next_one_and_goes_live(KeyFailure keyFailure, Feed feed) {
        // Given
        RuntimeException keyThrows = new IllegalStateException("no key for BAD");
        List<String> folded = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(folded::add, payload -> {
            if (!payload.equals("BAD")) {
                return payload;
            }
            if (keyFailure == KeyFailure.THROWS) {
                throw keyThrows;
            }
            return null;
        }, CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        HeldHistory history = new HeldHistory(List.of("H1"));
        FutureTask<Boolean> catchUp = startDaemon(() -> t.catchUp(history), "catches-up").future();
        history.replayStarted.awaitReached();
        Call<Object> feedingBad = startDaemon(() -> feed.offer(t, "BAD"), "feeds-BAD");
        awaitAnsweredOrWaiting(feedingBad);
        Call<Object> feedingL1 = startDaemon(() -> feed.offer(t, "L1"), "feeds-L1");
        awaitAnsweredOrWaiting(feedingL1);

        // When
        history.replayStarted.release();

        // Then
        Throwable refused = thrownWithinFiveSeconds(feedingBad.future());
        String message = keyFailure == KeyFailure.THROWS ? HandoverMessages.dedupKeyFailed() : HandoverMessages.dedupKeyRequired();
        Throwable cause = keyFailure == KeyFailure.THROWS ? keyThrows : null;
        assertAll(
                () -> assertThat(refused).as("what feeding BAD threw").isInstanceOfSatisfying(PreDispatchRefusalException.class,
                        refusal -> assertThat(refusal.refusedCallTo(t)).as("refused by T").isTrue()),
                () -> assertThat(refused).as("what feeding BAD threw").hasMessage(message),
                () -> assertThat(refused).as("what feeding BAD threw").extracting(Throwable::getCause).as("its cause").isSameAs(cause),
                () -> assertThat(catchUp).as("the catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true),
                () -> assertThat(thrownWithinFiveSeconds(feedingL1.future())).as("what feeding L1 threw").isNull(),
                () -> assertThat(folded).as("what T folded").containsExactly("H1", "L1"),
                () -> assertThat(t.isReadyForLiveDelivery()).as("T live").isTrue(),
                () -> assertThat(t.refusesPermanently()).as("T refuses for good").isFalse());
    }

    @ParameterizedTest(name = "key function {0}")
    @EnumSource(KeyFailure.class)
    void a_payload_whose_key_fails_is_refused_alone_when_the_buffer_is_full_and_the_catch_up_delivers_what_buffered_and_goes_live(KeyFailure keyFailure) {
        // Given
        RuntimeException keyThrows = new IllegalStateException("no key for BAD");
        List<String> folded = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(folded::add, keyFunction(keyFailure, keyThrows),
                new CatchupThenLiveOptions(100, 2), "T", null, Thread::start);
        HeldHistory history = new HeldHistory(List.of("H1"));
        FutureTask<Boolean> catchUp = startDaemon(() -> t.catchUp(history), "catches-up").future();
        history.replayStarted.awaitReached();
        assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered").isTrue();
        assertThat(t.acceptReportingDelivery("L2")).as("L2 buffered").isTrue();

        // When
        Throwable refused = catchThrowable(() -> t.acceptReportingDelivery("BAD"));

        // Then
        String message = keyFailure == KeyFailure.THROWS ? HandoverMessages.dedupKeyFailed() : HandoverMessages.dedupKeyRequired();
        Throwable cause = keyFailure == KeyFailure.THROWS ? keyThrows : null;
        assertAll(
                () -> assertThat(refused).as("what feeding BAD threw").isInstanceOfSatisfying(PreDispatchRefusalException.class,
                        refusal -> assertThat(refusal.refusedCallTo(t)).as("refused by T").isTrue()),
                () -> assertThat(refused).as("what feeding BAD threw").hasMessage(message),
                () -> assertThat(refused).as("what feeding BAD threw").extracting(Throwable::getCause).as("its cause").isSameAs(cause),
                () -> assertThat(t.refusesPermanently()).as("T refuses for good").isFalse());
        history.replayStarted.release();
        assertAll(
                () -> assertThat(catchUp).as("the catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true),
                () -> assertThat(t.isReadyForLiveDelivery()).as("T live").isTrue(),
                () -> assertThat(t.acceptReportingDelivery("L3")).as("L3 fed after the catch-up").isTrue(),
                () -> assertThat(folded).as("what T folded").containsExactly("H1", "L1", "L2", "L3"),
                () -> assertThat(t.refusesPermanently()).as("T refuses for good").isFalse());
    }

    @ParameterizedTest(name = "key function {0}")
    @EnumSource(KeyFailure.class)
    void a_payload_whose_key_fails_is_refused_with_the_key_failure_and_not_the_overflow_when_the_buffer_is_full_for_a_waiting_feeder(KeyFailure keyFailure) {
        // Given
        RuntimeException keyThrows = new IllegalStateException("no key for BAD");
        List<String> folded = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(folded::add, keyFunction(keyFailure, keyThrows),
                new CatchupThenLiveOptions(100, 2), "T", null, Thread::start);
        HeldHistory history = new HeldHistory(List.of("H1"));
        FutureTask<Boolean> catchUp = startDaemon(() -> t.catchUp(history), "catches-up").future();
        history.replayStarted.awaitReached();
        Call<Object> feedingL1 = startDaemon(() -> Feed.ACCEPT.offer(t, "L1"), "feeds-L1");
        awaitAnsweredOrWaiting(feedingL1);
        Call<Object> feedingL2 = startDaemon(() -> Feed.ACCEPT.offer(t, "L2"), "feeds-L2");
        awaitAnsweredOrWaiting(feedingL2);

        // When
        Throwable refused = catchThrowable(() -> t.accept("BAD"));

        // Then
        String message = keyFailure == KeyFailure.THROWS ? HandoverMessages.dedupKeyFailed() : HandoverMessages.dedupKeyRequired();
        Throwable cause = keyFailure == KeyFailure.THROWS ? keyThrows : null;
        assertAll(
                () -> assertThat(refused).as("what feeding BAD threw").isInstanceOfSatisfying(PreDispatchRefusalException.class,
                        refusal -> assertThat(refusal.refusedCallTo(t)).as("refused by T").isTrue()),
                () -> assertThat(refused).as("what feeding BAD threw").hasMessage(message),
                () -> assertThat(refused).as("what feeding BAD threw").extracting(Throwable::getCause).as("its cause").isSameAs(cause),
                () -> assertThat(t.refusesPermanently()).as("T refuses for good").isFalse());
        history.replayStarted.release();
        assertAll(
                () -> assertThat(catchUp).as("the catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true),
                () -> assertThat(thrownWithinFiveSeconds(feedingL1.future())).as("what feeding L1 threw").isNull(),
                () -> assertThat(thrownWithinFiveSeconds(feedingL2.future())).as("what feeding L2 threw").isNull(),
                () -> assertThat(folded).as("what T folded").containsExactlyInAnyOrder("H1", "L1", "L2"));
    }

    private static Function<String, String> keyFunction(KeyFailure keyFailure, RuntimeException keyThrows) {
        return payload -> {
            if (!payload.equals("BAD")) {
                return payload;
            }
            if (keyFailure == KeyFailure.THROWS) {
                throw keyThrows;
            }
            return null;
        };
    }

    // The fold of A holds an application lock that T's key function needs, and asks T to go live while T's drain runs.
    // Taken in the drain under T's monitor, the key would wait for the lock while the fold waits for that monitor. The
    // key function gives up after five seconds, so a key taken there fails the drain rather than hanging the build
    @Test
    void a_fold_holding_a_lock_the_key_function_needs_asks_a_go_live_during_the_drain_and_the_drain_delivers_what_buffered() {
        // Given
        ReentrantLock applicationLock = new ReentrantLock();
        CountDownLatch keyWaitsForTheLock = new CountDownLatch(1);
        Gate deliveringL1 = new Gate();
        List<String> folded = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (payload.equals("L1")) {
                deliveringL1.pass();
            }
            folded.add(payload);
        }, payload -> {
            if (applicationLock.isLocked() && !applicationLock.isHeldByCurrentThread()) {
                keyWaitsForTheLock.countDown();
            }
            if (!tryLockForFiveSeconds(applicationLock)) {
                throw new IllegalStateException("the application lock was not free within five seconds");
            }
            try {
                return payload;
            } finally {
                applicationLock.unlock();
            }
        }, CatchupThenLiveOptions.defaults(), "T", null, Thread::start);
        CountDownLatch foldHoldsTheLock = new CountDownLatch(1);
        CountDownLatch foldMayAsk = new CountDownLatch(1);
        BlockingHandover<String, String> a = new BlockingHandover<>(payload -> {
            applicationLock.lock();
            try {
                foldHoldsTheLock.countDown();
                awaitLatch(foldMayAsk);
                t.goLive();
            } finally {
                applicationLock.unlock();
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
        assertThat(a.goLive()).as("A went live").isTrue();
        HeldHistory history = new HeldHistory(List.of("H1"));
        history.historyDone = new Gate();
        FutureTask<Boolean> catchUp = startDaemon(() -> t.catchUp(history), "catches-up").future();
        history.replayStarted.awaitReached();
        assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered during the replay").isTrue();
        history.replayStarted.release();
        history.historyDone.awaitReached();
        FutureTask<Object> folding = startDaemon(() -> {
            a.accept("asks-T-to-go-live");
            return null;
        }, "feeds-A").future();
        awaitLatch(foldHoldsTheLock);
        history.historyDone.release();
        awaitUntil(() -> deliveringL1.wasReached() || keyWaitsForTheLock.getCount() == 0, "T's drain to deliver L1 or to wait for the lock");

        // When
        foldMayAsk.countDown();

        // Then
        Throwable foldThrew = thrownWithin(folding, Duration.ofSeconds(15));
        deliveringL1.release();
        assertAll(
                () -> assertThat(foldThrew).as("what A's fold threw").isNull(),
                () -> assertThat(catchUp).as("T's catch-up").succeedsWithin(Duration.ofSeconds(15)).isEqualTo(true),
                () -> assertThat(folded).as("what T folded").containsExactly("H1", "L1"),
                () -> assertThat(t.isReadyForLiveDelivery()).as("T live").isTrue());
    }

    // A go-live run directly drains L1, and the delivery of L1 throws once an asked catch-up on T waits behind that
    // drain. The delivery asks B to go live first, and the go-live hands that ask off at the start of its failure
    // handling, past the end of the drain, where B's thread starter holds it until the asked run has decided. A failure
    // published there rather than with the drain's end leaves the asked run free to take the replay turn
    @Test
    void an_asked_catch_up_waiting_behind_a_drain_that_throws_takes_no_replay_turn() {
        // Given
        RuntimeException deliveryThrows = new IllegalStateException("delivery of L1 threw");
        AtomicReference<Thread> askedRun = new AtomicReference<>();
        RecordingSource asked = new RecordingSource();
        AtomicBoolean decidedWhileTheGoLiveWasHeld = new AtomicBoolean();
        BlockingHandover<String, String> b = new BlockingHandover<>(payload -> {
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "B", null, runner -> {
            decidedWhileTheGoLiveWasHeld.set(eventually(() -> !askedRun.get().isAlive() || asked.replaysStarted.get() > 0));
            runner.start();
        });
        Gate deliveringL1 = new Gate();
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (payload.equals("L1")) {
                deliveringL1.pass();
                b.goLive();
                throw deliveryThrows;
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, runner -> {
            askedRun.set(runner);
            runner.start();
        });
        BlockingHandover<String, String> a = new BlockingHandover<>(payload -> t.catchUp(asked),
                payload -> payload, CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
        assertThat(a.goLive()).as("A went live").isTrue();
        assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered on a T that is not live").isTrue();
        FutureTask<Boolean> goingLive = startDaemon(t::goLive, "goes-live").future();
        deliveringL1.awaitReached();
        FutureTask<Object> asking = startDaemon(() -> {
            a.accept("asks-T-to-catch-up");
            return null;
        }, "feeds-A").future();
        assertThat(thrownWithinFiveSeconds(asking)).as("what A's fold threw").isNull();
        awaitUntil(() -> askedRun.get() != null && (askedRun.get().getState() == Thread.State.WAITING || askedRun.get().getState() == Thread.State.TIMED_WAITING), "the asked run to wait behind the drain");

        // When
        deliveringL1.release();

        // Then
        Throwable goLiveThrew = thrownWithin(goingLive, Duration.ofSeconds(15));
        assertAll(
                () -> assertThat(goLiveThrew).as("what the go-live threw").isSameAs(deliveryThrows),
                () -> assertThat(askedRun.get().join(Duration.ofSeconds(5))).as("the asked run ended").isTrue(),
                () -> assertThat(decidedWhileTheGoLiveWasHeld).as("the asked run decided while the go-live was held after its drain").isTrue(),
                () -> assertThat(asked.replaysStarted).as("replayStarted calls on the asked source").hasValue(0),
                () -> assertThat(asked.replays).as("replay calls on the asked source").hasValue(0),
                () -> assertThat(t.refusesPermanently()).as("T refuses for good").isTrue());
    }

    // A history whose replay waits in replayStarted(), and in historyDone() when given a gate there
    private static final class HeldHistory implements BlockingHandover.Source<String> {
        private final List<String> history;
        final Gate replayStarted = new Gate();
        volatile Gate historyDone;

        HeldHistory(List<String> history) {
            this.history = history;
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
        public void markCaughtUp() {
        }

        @Override
        public void replayStarted() {
            replayStarted.pass();
        }

        @Override
        public void historyDone() {
            Gate gate = historyDone;
            if (gate != null) {
                gate.pass();
            }
        }
    }

    // A source with no marker and no history, which counts the replays it is asked for
    private static final class RecordingSource implements BlockingHandover.Source<String> {
        final AtomicInteger replaysStarted = new AtomicInteger();
        final AtomicInteger replays = new AtomicInteger();

        @Override
        public boolean isAlreadyCaughtUp() {
            return false;
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            return Stream.empty();
        }

        @Override
        public void markCaughtUp() {
        }

        @Override
        public void replayStarted() {
            replaysStarted.incrementAndGet();
        }
    }

    // Holds the thread that passes it until released
    private static final class Gate {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void pass() {
            reached.countDown();
            awaitLatch(released);
        }

        boolean wasReached() {
            return reached.getCount() == 0;
        }

        void awaitReached() {
            awaitLatch(reached);
        }

        void release() {
            released.countDown();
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

    // Answered at once, or waiting in the buffer for the drain to answer it
    private static void awaitAnsweredOrWaiting(Call<?> feeding) {
        awaitUntil(() -> feeding.future().isDone() || (feeding.thread().getState() == Thread.State.WAITING || feeding.thread().getState() == Thread.State.TIMED_WAITING),
                "the feeding call to return or wait in the buffer");
    }

    private static Throwable thrownWithinFiveSeconds(FutureTask<?> future) {
        return thrownWithin(future, Duration.ofSeconds(5));
    }

    private static Throwable thrownWithin(FutureTask<?> future, Duration timeout) {
        try {
            future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (TimeoutException e) {
            throw new AssertionError("the call did not return within " + timeout);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static boolean tryLockForFiveSeconds(ReentrantLock lock) {
        try {
            return lock.tryLock(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void awaitUntil(BooleanSupplier condition, String what) {
        if (!eventually(condition)) {
            throw new AssertionError("timed out waiting for " + what);
        }
    }

    private static boolean eventually(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.onSpinWait();
        }
        return true;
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
