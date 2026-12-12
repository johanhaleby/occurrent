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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.PreDispatchRefusalException;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.fail;

/**
 * A live copy of a payload the replay applied, fed through {@code accept(Object)}, that the drain reports to the source
 * with {@code alreadyDeliveredByReplay(Object)}. The source is told once per offer, whichever of the drain, a later
 * drain or a withdrawal answers it.
 */
@DisplayName("BlockingHandoverInterruptedReplayReportIsAnsweredOnce")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverInterruptedReplayReportIsAnsweredOnceTest {

    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "interrupted-replay-report");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        executor.shutdownNow();
    }

    // The interrupted call ran once for this offer, so the caller is refused instead of the payload going back to the buffer
    // for the next drain to report again.
    @Test
    void a_caller_waiting_on_a_replayed_copy_whose_report_is_interrupted_is_refused_and_the_next_drain_does_not_report_it_again() throws Exception {
        // Given
        List<String> applied = new CopyOnWriteArrayList<>();
        AtomicInteger reports = new AtomicInteger();
        Interrupting interruptedDrain = new Interrupting(List.of("K"), false, reports);
        Interrupting nextDrain = new Interrupting(List.of(), true, reports);
        BlockingHandover<String, String> handover = new BlockingHandover<>(applied::add, payload -> payload, CatchupThenLiveOptions.defaults(), "handover", null, Thread::start);
        AtomicReference<Thread> callerThread = new AtomicReference<>();
        AtomicReference<Thread> nextCatchUpThread = new AtomicReference<>();
        Future<Boolean> firstCatchUp = executor.submit(() -> handover.catchUp(interruptedDrain));
        awaitLatch(interruptedDrain.replayHolding);
        Future<?> waitingCaller = executor.submit(() -> {
            callerThread.set(Thread.currentThread());
            handover.accept("K");
        });
        awaitTrue(() -> waiting(callerThread), "the caller waiting for the answer to its copy of K");
        Future<Boolean> nextCatchUp = executor.submit(() -> {
            nextCatchUpThread.set(Thread.currentThread());
            return handover.catchUp(nextDrain);
        });
        awaitTrue(() -> waiting(nextCatchUpThread), "the next catch-up waiting for the drain to end");
        interruptedDrain.replayMayEnd.countDown();
        awaitLatch(interruptedDrain.reporting);

        // When
        interruptedDrain.reportMayFail.countDown();
        awaitTrue(() -> firstCatchUp.isDone() && waitingCaller.isDone() && nextCatchUp.isDone(), "the three calls to end");

        // Then
        Throwable refusedWith = catchThrowable(waitingCaller::get);
        assertThat(reports.get()).as("calls of alreadyDeliveredByReplay for the one offer of K").isEqualTo(1);
        assertThat(refusedWith).as("what the caller waiting on K got").isInstanceOf(ExecutionException.class).hasCauseInstanceOf(PreDispatchRefusalException.class);
        assertThat(applied).as("what the handover applied").containsExactly("K");
    }

    private static boolean waiting(AtomicReference<Thread> thread) {
        Thread waiter = thread.get();
        if (waiter == null) {
            return false;
        }
        Thread.State state = waiter.getState();
        return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
    }

    private static void awaitTrue(BooleanSupplier condition, String what) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail(what + " did not hold within 5 seconds");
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

    /**
     * Holds the replay once it applied its history until the test lets it end. Every report to a source that shares the
     * counter is counted, and the first one leaves the thread interrupted and throws once the test lets it.
     */
    private static final class Interrupting implements BlockingHandover.Source<String> {
        private final List<String> history;
        private final boolean alreadyCaughtUp;
        private final AtomicInteger reports;
        final CountDownLatch replayHolding = new CountDownLatch(1);
        final CountDownLatch replayMayEnd = new CountDownLatch(1);
        final CountDownLatch reporting = new CountDownLatch(1);
        final CountDownLatch reportMayFail = new CountDownLatch(1);

        private Interrupting(List<String> history, boolean alreadyCaughtUp, AtomicInteger reports) {
            this.history = history;
            this.alreadyCaughtUp = alreadyCaughtUp;
            this.reports = reports;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return alreadyCaughtUp;
        }

        @Override
        public Stream<String> replay() {
            return Stream.concat(history.stream(), Stream.of(0).flatMap(ignored -> {
                replayHolding.countDown();
                awaitLatch(replayMayEnd);
                return Stream.<String>empty();
            }));
        }

        @Override
        public void markCaughtUp() {
        }

        @Override
        public void alreadyDeliveredByReplay(String payload) {
            if (reports.incrementAndGet() > 1) {
                return;
            }
            reporting.countDown();
            awaitLatch(reportMayFail);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while told that " + payload + " was replayed");
        }
    }
}
