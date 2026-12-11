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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A catch-up asked from a fold of another handover on a live handover, whose marker lookup throws after a
 * {@code stopIfNotCatchingUp()} came after the ask, issue #1605. The stop made the ask ineligible, so the throw ends
 * the run as a stop and the handover goes on delivering.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverStoppedAskTest {

    @Test
    void a_marker_lookup_of_an_asked_catch_up_that_throws_after_a_stop_leaves_a_live_handover_delivering() throws Exception {
        // Given
        List<String> foldedByT = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(foldedByT::add, payload -> payload,
                CatchupThenLiveOptions.defaults(), "T", null, thread -> {
            askRunners.add(thread);
            thread.start();
        });
        LookupThatThrowsOnceReleased history = new LookupThatThrowsOnceReleased();
        BlockingHandover<String, String> a = new BlockingHandover<>(payload -> t.catchUp(history), payload -> payload,
                CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
        assertThat(a.catchUp(new AlreadyCaughtUp())).as("A went live").isTrue();
        assertThat(t.catchUp(new AlreadyCaughtUp())).as("T went live").isTrue();
        feedOnANewThread(a, "trigger");
        awaitLatch(history.inLookup);

        // When
        t.stopIfNotCatchingUp();
        history.release.countDown();
        joinAll(askRunners);

        // Then
        assertThat(t.refusesPermanently()).as("T refuses for good after a lookup that threw once a stop came after the ask").isFalse();
        t.accept("L2");
        assertThat(foldedByT).as("what T folded").containsExactly("L2");
    }

    @Test
    void a_stop_of_an_asked_catch_up_waiting_for_a_live_delivery_leaves_the_handover_live_without_that_delivery_returning() throws Exception {
        // Given
        CountDownLatch inDeliveryOfL1 = new CountDownLatch(1);
        CountDownLatch releaseL1 = new CountDownLatch(1);
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (payload.equals("L1")) {
                inDeliveryOfL1.countDown();
                try {
                    releaseL1.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, thread -> {
            askRunners.add(thread);
            thread.start();
        });
        BlockingHandover<String, String> a = new BlockingHandover<>(payload -> t.catchUp(new NotCaughtUp()), payload -> payload,
                CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
        assertThat(a.catchUp(new AlreadyCaughtUp())).as("A went live").isTrue();
        assertThat(t.catchUp(new AlreadyCaughtUp())).as("T went live").isTrue();
        Thread deliversL1 = new Thread(() -> t.accept("L1"), "delivers-L1");
        deliversL1.setDaemon(true);
        try {
            deliversL1.start();
            awaitLatch(inDeliveryOfL1);
            feedOnANewThread(a, "trigger");
            assertThat(askRunners).as("threads started for the ask").hasSize(1);
            awaitWaitingForLiveDeliveries(askRunners.get(0));

            // When
            t.stopIfNotCatchingUp();

            // Then
            assertThat(becomesTrueWithin(Duration.ofSeconds(5), t::isReadyForLiveDelivery))
                    .as("T live again after the stop while L1 is still being delivered").isTrue();
            FutureTask<Boolean> goingLive = new FutureTask<>(t::goLive);
            Thread goesLive = new Thread(goingLive, "goes-live");
            goesLive.setDaemon(true);
            goesLive.start();
            assertThat(goingLive).as("a go-live after the stop while L1 is still being delivered")
                    .succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        } finally {
            releaseL1.countDown();
            deliversL1.join(Duration.ofSeconds(5));
        }
    }

    @Test
    void a_payload_buffered_behind_a_live_delivery_of_its_key_is_applied_when_that_delivery_throws_after_a_stop_of_an_asked_catch_up() throws Exception {
        // Given
        CountDownLatch inFirstDeliveryOfL1 = new CountDownLatch(1);
        CountDownLatch releaseL1 = new CountDownLatch(1);
        AtomicInteger deliveriesOfL1 = new AtomicInteger();
        List<String> appliedByT = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
            if (payload.equals("L1") && deliveriesOfL1.incrementAndGet() == 1) {
                inFirstDeliveryOfL1.countDown();
                try {
                    releaseL1.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new IllegalStateException("first delivery of L1 failed");
            }
            appliedByT.add(payload);
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, thread -> {
            askRunners.add(thread);
            thread.start();
        });
        BlockingHandover<String, String> a = new BlockingHandover<>(payload -> t.catchUp(new NotCaughtUp()), payload -> payload,
                CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
        assertThat(a.catchUp(new AlreadyCaughtUp())).as("A went live").isTrue();
        assertThat(t.catchUp(new AlreadyCaughtUp())).as("T went live").isTrue();
        Thread deliversL1 = new Thread(() -> {
            try {
                t.accept("L1");
            } catch (RuntimeException expected) {
                // The first delivery of L1 throws on purpose
            }
        }, "delivers-L1");
        deliversL1.setDaemon(true);
        try {
            deliversL1.start();
            awaitLatch(inFirstDeliveryOfL1);
            feedOnANewThread(a, "trigger");
            assertThat(askRunners).as("threads started for the ask").hasSize(1);
            awaitWaitingForLiveDeliveries(askRunners.get(0));
            assertThat(t.acceptReportingDelivery("L1")).as("L1 offered again while its first delivery runs").isTrue();

            // When
            t.stopIfNotCatchingUp();
            // The stopped run must drain the buffered L1 before the first delivery of L1 ends
            assertThat(becomesTrueWithin(Duration.ofSeconds(5), t::isReadyForLiveDelivery))
                    .as("T live again after the stop while L1 is still being delivered").isTrue();
            releaseL1.countDown();
            assertThat(deliversL1.join(Duration.ofSeconds(5))).as("the first delivery of L1 ended").isTrue();

            // Then
            assertThat(appliedByT).as("what T applied after the first delivery of L1 threw").containsExactly("L1");
        } finally {
            releaseL1.countDown();
            deliversL1.join(Duration.ofSeconds(5));
        }
    }

    private static void awaitWaitingForLiveDeliveries(Thread runner) throws InterruptedException {
        boolean waiting = becomesTrueWithin(Duration.ofSeconds(5), () -> runner.getState() == Thread.State.WAITING
                && Stream.of(runner.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("awaitLiveDeliveriesUnderLock")));
        assertThat(waiting).as(runner.getName() + " waits for the live delivery").isTrue();
    }

    private static boolean becomesTrueWithin(Duration timeout, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) {
                return false;
            }
            Thread.sleep(10);
        }
        return true;
    }

    private static void feedOnANewThread(BlockingHandover<String, String> handover, String payload) {
        FutureTask<Void> feeding = new FutureTask<>(() -> handover.accept(payload), null);
        Thread thread = new Thread(feeding, "feeds-" + payload);
        thread.setDaemon(true);
        thread.start();
        assertThat(feeding).as("the fold of " + payload).succeedsWithin(Duration.ofSeconds(5));
    }

    private static void joinAll(List<Thread> threads) throws InterruptedException {
        assertThat(threads).as("threads started for the ask").hasSize(1);
        for (Thread thread : threads) {
            assertThat(thread.join(Duration.ofSeconds(5))).as(thread.getName() + " ended").isTrue();
        }
    }

    private static void awaitLatch(CountDownLatch latch) throws InterruptedException {
        assertThat(latch.await(5, TimeUnit.SECONDS)).as("latch released within 5 seconds").isTrue();
    }

    private static final class LookupThatThrowsOnceReleased implements BlockingHandover.Source<String> {
        final CountDownLatch inLookup = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean thrown = new AtomicBoolean();

        @Override
        public boolean isAlreadyCaughtUp() {
            if (thrown.compareAndSet(false, true)) {
                inLookup.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("lookup not released within 5 seconds");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                throw new IllegalStateException("marker lookup failed");
            }
            return false;
        }

        @Override
        public Stream<String> replay() {
            return Stream.of("H1");
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class NotCaughtUp implements BlockingHandover.Source<String> {
        @Override
        public boolean isAlreadyCaughtUp() {
            return false;
        }

        @Override
        public Stream<String> replay() {
            return Stream.of("H1");
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class AlreadyCaughtUp implements BlockingHandover.Source<String> {
        @Override
        public boolean isAlreadyCaughtUp() {
            return true;
        }

        @Override
        public Stream<String> replay() {
            throw new AssertionError("already caught up");
        }

        @Override
        public void markCaughtUp() {
        }
    }
}
