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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Catch-ups and go-lives asked on one handover T from the folds of a live handover A, on any threads, issue #1605. T
 * answers them in the order they were made, decides each against its stops and its failures when it takes it off its
 * queue, and answers none of them before the fold that made it has returned.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverAskOrderTest {

    private final ch.qos.logback.classic.Logger handoverLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(BlockingHandover.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private Level levelBefore;
    private boolean additiveBefore;

    private final List<String> foldedByT = new CopyOnWriteArrayList<>();
    private final Map<String, Consumer<String>> onFoldOfT = new ConcurrentHashMap<>();
    private final Runners runnersOfT = new Runners();
    private final BlockingHandover<String, String> t = new BlockingHandover<>(payload -> {
        onFoldOfT.getOrDefault(payload, ignored -> {
        }).accept(payload);
        foldedByT.add(payload);
    }, payload -> payload, CatchupThenLiveOptions.defaults(), "T", null, runnersOfT);
    private final Map<String, Runnable> onFoldOfA = new ConcurrentHashMap<>();
    private final BlockingHandover<String, String> a = new BlockingHandover<>(payload -> onFoldOfA.getOrDefault(payload, () -> {
    }).run(), payload -> payload, CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
    // Released by every test before it ends, so no fold it holds outlives it
    private final CountDownLatch releaseHeldFold = new CountDownLatch(1);

    // logback-test.xml turns every logger off, so the handover's is turned on here and kept off the console
    @BeforeEach
    void captureLogAndTakeALive() {
        levelBefore = handoverLog.getLevel();
        additiveBefore = handoverLog.isAdditive();
        handoverLog.setLevel(Level.INFO);
        handoverLog.setAdditive(false);
        logged.start();
        handoverLog.addAppender(logged);
        assertThat(a.goLive()).as("A went live").isTrue();
    }

    @AfterEach
    void releaseHeldFoldAndLog() {
        releaseHeldFold.countDown();
        handoverLog.detachAppender(logged);
        logged.stop();
        handoverLog.setAdditive(additiveBefore);
        handoverLog.setLevel(levelBefore);
    }

    @Test
    void a_go_live_asked_after_a_catch_up_whose_fold_has_not_returned_waits_for_that_catch_up() {
        // Given
        History history = new History("H1");
        CountDownLatch catchUpAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-catch-up", () -> {
            t.catchUp(history);
            catchUpAsked.countDown();
            await(releaseHeldFold, 10);
        });
        onFoldOfA.put("ask-go-live", t::goLive);
        FutureTask<Void> askingCatchUp = feed(a, "ask-catch-up");
        await(catchUpAsked, 5);

        // When
        assertThat(feed(a, "ask-go-live")).as("A's fold that asked the go-live").succeedsWithin(Duration.ofSeconds(5));
        runnersOfT.awaitEachWaitingOrEnded();

        // Then
        assertThat(t.isReadyForLiveDelivery()).as("T live while the fold that asked its catch-up has not returned").isFalse();
        assertThat(t.acceptReportingDelivery("L1")).as("L1 fed to T").isTrue();
        releaseHeldFold.countDown();
        assertThat(askingCatchUp).as("A's fold that asked the catch-up").succeedsWithin(Duration.ofSeconds(5));
        awaitLive(t);
        assertThat(foldedByT).as("what T folded, its history before the live payload").containsExactly("H1", "L1");
        assertThat(history.replays).as("replays of T's history").hasValue(1);
    }

    // The failed catch-up delivers what buffered during its replay before it records the failure, and a fold of A asks
    // T to catch up while that drain is held. The ask comes after the catch-up decided on its failure, so it is made on
    // a T that has failed already and is not refused for that failure.
    @Test
    void a_catch_up_asked_during_the_drain_after_a_failed_replay_is_not_refused_for_that_failure() {
        // Given
        assertThat(t.goLive()).as("T went live").isTrue();
        CountDownLatch replayStarted = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        History failing = new History();
        failing.onReplayStarted = () -> {
            replayStarted.countDown();
            await(releaseReplay, 10);
        };
        failing.onReplay = () -> {
            throw new IllegalStateException("history read failed");
        };
        CountDownLatch drainHeld = new CountDownLatch(1);
        onFoldOfT.put("L1", payload -> {
            drainHeld.countDown();
            await(releaseHeldFold, 10);
        });
        FutureTask<Boolean> failingCatchUp = startDaemon(new FutureTask<>(() -> t.catchUp(failing)), "fails-to-catch-up");
        await(replayStarted, 5);
        assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered during the failing replay").isTrue();
        releaseReplay.countDown();
        await(drainHeld, 5);
        History asked = new History("R1");
        AtomicBoolean askAnswered = new AtomicBoolean();
        onFoldOfA.put("ask-catch-up", () -> askAnswered.set(t.catchUp(asked)));
        assertThat(feed(a, "ask-catch-up")).as("A's fold that asked the catch-up").succeedsWithin(Duration.ofSeconds(5));

        // When
        releaseHeldFold.countDown();

        // Then
        assertThat(failingCatchUp).as("the failed catch-up").failsWithin(Duration.ofSeconds(5));
        runnersOfT.awaitEachEnded(5);
        assertThat(askAnswered).as("what the ask was answered").isTrue();
        assertThat(asked.replays).as("replays of the history asked for during the drain").hasValue(1);
        assertThat(foldedByT).as("what T folded").containsExactly("L1", "R1");
    }

    // The asked replay fails on an interrupted thread after it took its ask off the queue, and a go-live a fold of A
    // asked meanwhile is behind it. The catch-up keeps its place at the front, so the go-live does not take T live
    // ahead of its history, and the next run replays it first.
    @Test
    void an_asked_catch_up_left_by_a_replay_that_failed_on_an_interrupt_stays_ahead_of_a_go_live_asked_meanwhile() {
        // Given
        CountDownLatch replayHeld = new CountDownLatch(1);
        AtomicBoolean failOnce = new AtomicBoolean(true);
        History history = new History("H1");
        history.onReplay = () -> {
            if (failOnce.getAndSet(false)) {
                replayHeld.countDown();
                await(releaseHeldFold, 10);
                // The way a store client fails a read once its thread is interrupted
                Thread.currentThread().interrupt();
                throw new IllegalStateException("read on an interrupted thread");
            }
        };
        onFoldOfA.put("ask-catch-up", () -> t.catchUp(history));
        onFoldOfA.put("ask-go-live", t::goLive);
        onFoldOfA.put("ask-go-live-later", t::goLive);
        assertThat(feed(a, "ask-catch-up")).as("A's fold that asked the catch-up").succeedsWithin(Duration.ofSeconds(5));
        await(replayHeld, 5);
        assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered during the asked replay").isTrue();
        assertThat(feed(a, "ask-go-live")).as("A's fold that asked the go-live").succeedsWithin(Duration.ofSeconds(5));

        // When
        releaseHeldFold.countDown();
        runnersOfT.awaitFirstEnded(5);
        runnersOfT.awaitEachWaitingOrEnded();
        boolean liveBeforeTheNextRun = t.isReadyForLiveDelivery();
        assertThat(feed(a, "ask-go-live-later")).as("A's fold that asked a go-live later").succeedsWithin(Duration.ofSeconds(5));

        // Then
        assertThat(liveBeforeTheNextRun).as("T live once the interrupted replay left its asks").isFalse();
        runnersOfT.awaitEachEnded(5);
        assertThat(foldedByT).as("what T folded, its history before the payload buffered during the failed replay").containsExactly("H1", "L1");
        assertThat(t.isReadyForLiveDelivery()).as("T live").isTrue();
        assertThat(history.replays).as("replays of T's history, the failed one and the next").hasValue(2);
    }

    // A fold of A asks T to catch up and does not return. The go-live another fold of A asked after it is given up once
    // the runner has waited out its bound, and the catch-up runs once its fold returns. Meanwhile asks on another
    // handover go ahead.
    @Test
    void a_go_live_asked_behind_a_catch_up_whose_fold_does_not_return_is_given_up_after_a_bound_and_holds_up_no_other_handover() {
        // Given
        History history = new History("H1");
        CountDownLatch catchUpAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-catch-up", () -> {
            t.catchUp(history);
            catchUpAsked.countDown();
            await(releaseHeldFold, 40);
        });
        onFoldOfA.put("ask-go-live", t::goLive);
        Runners runnersOfOther = new Runners();
        BlockingHandover<String, String> other = new BlockingHandover<>(payload -> {
        }, payload -> payload, CatchupThenLiveOptions.defaults(), "O", null, runnersOfOther);
        onFoldOfA.put("ask-other-to-catch-up", () -> other.catchUp(new History("O1")));
        FutureTask<Void> askingCatchUp = feed(a, "ask-catch-up");
        await(catchUpAsked, 5);
        assertThat(feed(a, "ask-go-live")).as("A's fold that asked the go-live").succeedsWithin(Duration.ofSeconds(5));
        runnersOfT.awaitEachWaitingOrEnded();
        Thread waitingRunner = runnersOfT.first();
        assertThat(t.isReadyForLiveDelivery()).as("T live while the fold that asked its catch-up has not returned").isFalse();

        // When
        assertThat(feed(a, "ask-other-to-catch-up")).as("A's fold that asked another handover to catch up").succeedsWithin(Duration.ofSeconds(2));
        runnersOfOther.awaitEachEnded(2);
        boolean otherLiveWhileTheRunnerWaited = other.isReadyForLiveDelivery() && waitingRunner.isAlive();

        // Then
        assertThat(otherLiveWhileTheRunnerWaited).as("the other handover live while T's runner still waited").isTrue();
        awaitEnded(waitingRunner, 20);
        assertThat(t.isReadyForLiveDelivery()).as("T live once the go-live was given up").isFalse();
        assertThat(logged.list).as("ERROR events saying asks were given up")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .hasSize(1);
        releaseHeldFold.countDown();
        assertThat(askingCatchUp).as("A's fold that asked the catch-up").succeedsWithin(Duration.ofSeconds(5));
        awaitLive(t);
        assertThat(foldedByT).as("what T folded").containsExactly("H1");
        assertThat(history.replays).as("replays of T's history").hasValue(1);
    }

    private static FutureTask<Void> feed(BlockingHandover<String, String> handover, String payload) {
        return startDaemon(new FutureTask<>(() -> handover.accept(payload), null), "feeds-" + payload);
    }

    private static <F extends FutureTask<?>> F startDaemon(F task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        thread.start();
        return task;
    }

    private static void await(CountDownLatch latch, int seconds) {
        try {
            if (!latch.await(seconds, TimeUnit.SECONDS)) {
                throw new AssertionError("latch not released within " + seconds + " seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for a latch", e);
        }
    }

    private static void awaitLive(BlockingHandover<String, String> handover) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!handover.isReadyForLiveDelivery()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the handover did not go live within 5 seconds");
            }
            Thread.onSpinWait();
        }
    }

    private static void awaitEnded(Thread thread, int seconds) {
        try {
            if (!thread.join(Duration.ofSeconds(seconds))) {
                throw new AssertionError(thread.getName() + " did not end within " + seconds + " seconds, it is " + thread.getState());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for " + thread.getName(), e);
        }
    }

    // The threads a handover starts to run the asks made from handover code
    private static final class Runners implements Consumer<Thread> {
        private final List<Thread> started = new CopyOnWriteArrayList<>();

        @Override
        public void accept(Thread thread) {
            started.add(thread);
            thread.start();
        }

        Thread first() {
            assertThat(started).as("threads started to run the asks").isNotEmpty();
            return started.get(0);
        }

        void awaitFirstEnded(int seconds) {
            awaitEnded(first(), seconds);
        }

        void awaitEachEnded(int seconds) {
            for (Thread thread : List.copyOf(started)) {
                awaitEnded(thread, seconds);
            }
        }

        // A thread waiting for the front ask is parked on the handover's monitor
        void awaitEachWaitingOrEnded() {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            for (Thread thread : List.copyOf(started)) {
                while (thread.isAlive() && thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
                    if (System.nanoTime() > deadline) {
                        throw new AssertionError(thread.getName() + " neither ended nor waited within 5 seconds, it is " + thread.getState());
                    }
                    Thread.onSpinWait();
                }
            }
        }
    }

    private static final class History implements BlockingHandover.Source<String> {
        private final List<String> payloads;
        private volatile boolean marker;
        final AtomicInteger replays = new AtomicInteger();
        volatile Runnable onReplay = () -> {
        };
        volatile Runnable onReplayStarted = () -> {
        };

        History(String... payloads) {
            this.payloads = List.of(payloads);
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return marker;
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            onReplay.run();
            return payloads.stream();
        }

        @Override
        public void replayStarted() {
            onReplayStarted.run();
        }

        @Override
        public void markCaughtUp() {
            marker = true;
        }
    }
}
