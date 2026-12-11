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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Catch-ups and go-lives asked on one handover T from the folds of a live handover A, on any threads, issue #1605. T
 * answers them in the order they were made, decides each against its stops and its failures when it takes it off its
 * queue, and answers none of them before the fold that made it has returned.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverAskOrderTest {

    private final ch.qos.logback.classic.Logger handoverLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(BlockingHandover.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>() {
        {
            list = new CopyOnWriteArrayList<>();
        }
    };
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
    private final List<CountDownLatch> releasedAfterTheTest = new CopyOnWriteArrayList<>();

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
        releasedAfterTheTest.forEach(CountDownLatch::countDown);
        runnersOfT.releaseHeldThreads();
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

    // A stop cancels the catch-up whose marker lookup is running, and a catch-up asked after the stop is made ready
    // before the lookup throws. The throw belongs to the cancelled catch-up, so the catch-up asked after the stop runs
    // its own lookup and T records no failure.
    @Test
    void a_marker_lookup_that_throws_for_a_stopped_ask_is_not_given_to_an_ask_made_after_the_stop() {
        // Given
        CountDownLatch releaseLookup = new CountDownLatch(1);
        LookupSource stopped = new LookupSource("H-stopped");
        stopped.onLookup = () -> {
            stopped.inLookup.countDown();
            await(releaseLookup, 10);
            throw new IllegalStateException("marker lookup failed");
        };
        LookupSource askedAfterTheStop = new LookupSource("H1");
        onFoldOfA.put("ask-stopped-catch-up", () -> t.catchUp(stopped));
        onFoldOfA.put("ask-catch-up-after-the-stop", () -> t.catchUp(askedAfterTheStop));
        assertThat(feed(a, "ask-stopped-catch-up")).as("A's fold that asked the catch-up the stop cancels").succeedsWithin(Duration.ofSeconds(5));
        await(stopped.inLookup, 5);
        t.stopIfNotCatchingUp();
        assertThat(feed(a, "ask-catch-up-after-the-stop")).as("A's fold that asked the catch-up after the stop").succeedsWithin(Duration.ofSeconds(5));

        // When
        releaseLookup.countDown();
        runnersOfT.awaitEachEnded(5);

        // Then
        assertThat(askedAfterTheStop.lookups.get()).as("marker lookups of the catch-up asked after the stop").isPositive();
        assertThat(stopped.lookups).as("marker lookups of the catch-up the stop cancelled").hasValue(1);
        assertThat(t.refusesPermanently()).as("T refuses for good after the lookup of the cancelled ask threw").isFalse();
        assertThatCode(t::throwIfRefusesPermanently).as("T's recorded failure").doesNotThrowAnyException();
        awaitLive(t);
        assertThat(foldedByT).as("what T folded, the history of the ask made after the stop only").containsExactly("H1");
        assertThat(stopped.replays).as("replays of the history of the cancelled ask").hasValue(0);
    }

    // A fold of A asks T to catch up and does not return, and a stop cancels that catch-up. The fold has not made its
    // ask ready, but the stop refused it, so the catch-up another fold of A asks for afterwards does not wait for the
    // fold that still runs.
    @Test
    void a_stopped_ask_whose_fold_has_not_returned_does_not_hold_up_an_ask_made_after_the_stop() {
        // Given
        CountDownLatch stoppedCatchUpAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-stopped-catch-up", () -> {
            t.catchUp(new LookupSource("H-stopped"));
            stoppedCatchUpAsked.countDown();
            await(releaseHeldFold, 40);
        });
        LookupSource askedAfterTheStop = new LookupSource("H1");
        onFoldOfA.put("ask-catch-up-after-the-stop", () -> t.catchUp(askedAfterTheStop));
        FutureTask<Void> askingStoppedCatchUp = feed(a, "ask-stopped-catch-up");
        await(stoppedCatchUpAsked, 5);
        t.stopIfNotCatchingUp();

        try {
            // When
            assertThat(feed(a, "ask-catch-up-after-the-stop")).as("A's fold that asked the catch-up after the stop").succeedsWithin(Duration.ofSeconds(5));
            boolean liveBeforeTheBound = awaitLiveWithin(t, 3);

            // Then
            assertThat(askingStoppedCatchUp).as("A's fold that asked the catch-up the stop cancelled, still running").isNotDone();
            assertThat(liveBeforeTheBound).as("T live within 3 seconds, well under the bound " + BlockingHandover.ASK_WAIT + " an ask waits for the front ask").isTrue();
            assertThat(foldedByT).as("what T folded").containsExactly("H1");
        } finally {
            releaseHeldFold.countDown();
        }
        assertThat(askingStoppedCatchUp).as("A's fold that asked the catch-up the stop cancelled").succeedsWithin(Duration.ofSeconds(5));
    }

    // A catch-up asked later is made ready while the marker lookup of the catch-up in front of it runs. The lookup
    // answers that its own source is caught up, and that answer is for the ask it was read for. The later ask has a
    // history that is not caught up, so it is not answered as caught up and replays that history.
    @Test
    void a_catch_up_made_ready_while_the_marker_lookup_of_the_ask_in_front_runs_is_not_answered_as_caught_up_by_that_lookup() {
        // Given
        CountDownLatch releaseLookup = new CountDownLatch(1);
        MarkerSource caughtUp = new MarkerSource(1, releaseLookup, true);
        LookupSource askedWhileTheLookupRuns = new LookupSource("h1");
        onFoldOfA.put("ask-caught-up-catch-up", () -> t.catchUp(caughtUp));
        onFoldOfA.put("ask-catch-up-during-the-lookup", () -> t.catchUp(askedWhileTheLookupRuns));
        assertThat(feed(a, "ask-caught-up-catch-up")).as("A's fold that asked the catch-up whose marker says caught up").succeedsWithin(Duration.ofSeconds(5));
        await(caughtUp.inBlockedLookup, 5);
        assertThat(feed(a, "ask-catch-up-during-the-lookup")).as("A's fold that asked the catch-up during the lookup").succeedsWithin(Duration.ofSeconds(5));

        // When
        releaseLookup.countDown();
        runnersOfT.awaitEachEnded(5);

        // Then
        assertThat(foldedByT).as("what T folded, the history of the ask made ready during the first marker lookup").containsExactly("h1");
        assertThat(askedWhileTheLookupRuns.replays).as("replays of the history of the ask made ready during the first marker lookup").hasValue(1);
        assertThat(caughtUp.replays).as("replays of the history of the ask whose marker said caught up").hasValue(0);
        awaitLive(t);
    }

    // The same, for the marker read again once the replay turn is taken. The first read says the source is not caught
    // up, the second read says it is, and the ask made ready during the second read still replays its own history.
    @Test
    void a_catch_up_made_ready_while_the_marker_is_read_again_under_the_replay_turn_is_not_answered_as_caught_up_by_that_read() {
        // Given
        CountDownLatch releaseLookup = new CountDownLatch(1);
        MarkerSource caughtUpUnderTheTurn = new MarkerSource(2, releaseLookup, false, true);
        LookupSource askedWhileTheLookupRuns = new LookupSource("h1");
        onFoldOfA.put("ask-catch-up-caught-up-under-the-turn", () -> t.catchUp(caughtUpUnderTheTurn));
        onFoldOfA.put("ask-catch-up-during-the-lookup", () -> t.catchUp(askedWhileTheLookupRuns));
        assertThat(feed(a, "ask-catch-up-caught-up-under-the-turn")).as("A's fold that asked the catch-up whose second marker read says caught up").succeedsWithin(Duration.ofSeconds(5));
        await(caughtUpUnderTheTurn.inBlockedLookup, 5);
        assertThat(feed(a, "ask-catch-up-during-the-lookup")).as("A's fold that asked the catch-up during the second lookup").succeedsWithin(Duration.ofSeconds(5));

        // When
        releaseLookup.countDown();
        runnersOfT.awaitEachEnded(5);

        // Then
        assertThat(foldedByT).as("what T folded, the history of the ask made ready during the second marker lookup").containsExactly("h1");
        assertThat(askedWhileTheLookupRuns.replays).as("replays of the history of the ask made ready during the second marker lookup").hasValue(1);
        assertThat(caughtUpUnderTheTurn.replays).as("replays of the history of the ask whose second marker read said caught up").hasValue(0);
        awaitLive(t);
    }

    // The marker read again under the replay turn is for the stopped ask only. The catch-up made ready during that read
    // reads its own marker, finds it written and replays nothing.
    @Test
    void a_catch_up_made_ready_after_a_stop_while_the_marker_of_the_stopped_ask_is_read_again_reads_its_own_marker_rather_than_replaying() {
        // Given
        CountDownLatch releaseLookup = new CountDownLatch(1);
        MarkerSource stopped = new MarkerSource(2, releaseLookup, false);
        WrittenMarkerSource askedAfterTheStop = new WrittenMarkerSource("h1");
        onFoldOfA.put("ask-stopped-catch-up", () -> t.catchUp(stopped));
        onFoldOfA.put("ask-catch-up-after-the-stop", () -> t.catchUp(askedAfterTheStop));
        assertThat(feed(a, "ask-stopped-catch-up")).as("A's fold that asked the catch-up the stop cancels").succeedsWithin(Duration.ofSeconds(5));
        await(stopped.inBlockedLookup, 5);
        t.stopIfNotCatchingUp();
        assertThat(feed(a, "ask-catch-up-after-the-stop")).as("A's fold that asked the catch-up after the stop").succeedsWithin(Duration.ofSeconds(5));

        // When
        releaseLookup.countDown();
        runnersOfT.awaitEachEnded(5);

        // Then
        assertThat(askedAfterTheStop.lookups.get()).as("marker lookups of the catch-up asked after the stop").isPositive();
        assertThat(askedAfterTheStop.replays).as("replays of the history of the catch-up asked after the stop").hasValue(0);
        assertThat(askedAfterTheStop.markerWrites).as("marker writes for the catch-up asked after the stop").hasValue(0);
        assertThat(stopped.replays).as("replays of the history of the stopped ask").hasValue(0);
        awaitLive(t);
        assertThat(foldedByT).as("what T folded").isEmpty();
    }

    // The fold that asked the front catch-up has not returned, and a catch-up is asked when most of the bound has passed.
    // The go-live asked first is given up at its own deadline. The catch-up asked late waits the whole bound from when it
    // was asked, so it runs once the fold returns.
    @Test
    void a_catch_up_asked_late_in_the_wait_for_a_front_ask_whose_fold_has_not_returned_waits_the_whole_bound_from_when_it_was_asked() {
        // Given
        History front = new History("H1");
        CountDownLatch frontAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-front-catch-up", () -> {
            t.catchUp(front);
            frontAsked.countDown();
            await(releaseHeldFold, 40);
        });
        onFoldOfA.put("ask-go-live", t::goLive);
        History askedLate = new History("C1");
        CountDownLatch askedLateReplayed = new CountDownLatch(1);
        askedLate.onReplay = askedLateReplayed::countDown;
        onFoldOfA.put("ask-catch-up-late", () -> t.catchUp(askedLate));
        FutureTask<Void> askingFront = feed(a, "ask-front-catch-up");
        await(frontAsked, 5);
        assertThat(feed(a, "ask-go-live")).as("A's fold that asked the go-live behind the front ask").succeedsWithin(Duration.ofSeconds(5));
        runnersOfT.awaitEachWaitingOrEnded();
        long waitStarted = System.nanoTime();
        assertThat(runnersOfT.first().isAlive()).as("T's runner waiting for the front ask").isTrue();
        letTimePassUntil(waitStarted + BlockingHandover.ASK_WAIT.minusSeconds(3).toNanos());
        assertThat(runnersOfT.first().isAlive()).as("T's runner still waiting for the front ask").isTrue();
        assertThat(feed(a, "ask-catch-up-late")).as("A's fold that asked the catch-up late in the wait").succeedsWithin(Duration.ofSeconds(5));
        letTimePassUntil(waitStarted + BlockingHandover.ASK_WAIT.plusSeconds(2).toNanos());

        // When
        releaseHeldFold.countDown();

        // Then
        assertThat(askingFront).as("A's fold that asked the front catch-up").succeedsWithin(Duration.ofSeconds(5));
        assertThat(awaitWithin(askedLateReplayed, 5)).as("history of the catch-up asked late replayed").isTrue();
        awaitLive(t);
        assertThat(logged.list).as("ERROR events saying asks were given up")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .hasSize(1);
        assertThat(foldedByT).as("what T folded, the history of the catch-up asked late, which runs for the front ask too").containsExactly("C1");
    }

    // A fold of A asks T to catch up and does not return, and a go-live asked behind it is ready. Catch-ups keep being
    // asked while it waits, and none of them moves the go-live's deadline. It is given up once its own bound has passed,
    // and the catch-ups asked later still wait for the fold and run once it returns.
    @Test
    void a_go_live_behind_a_fold_that_does_not_return_is_given_up_at_its_own_deadline_while_later_asks_keep_coming() {
        // Given
        History front = new History("H1");
        CountDownLatch frontAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-front-catch-up", () -> {
            t.catchUp(front);
            frontAsked.countDown();
            await(releaseHeldFold, 40);
        });
        onFoldOfA.put("ask-go-live", t::goLive);
        History askedAt3 = new History("C3");
        History askedAt6 = new History("C6");
        History askedAt9 = new History("C9");
        CountDownLatch lastAskedReplayed = new CountDownLatch(1);
        askedAt9.onReplay = lastAskedReplayed::countDown;
        onFoldOfA.put("ask-catch-up-at-3", () -> t.catchUp(askedAt3));
        onFoldOfA.put("ask-catch-up-at-6", () -> t.catchUp(askedAt6));
        onFoldOfA.put("ask-catch-up-at-9", () -> t.catchUp(askedAt9));
        FutureTask<Void> askingFront = feed(a, "ask-front-catch-up");
        await(frontAsked, 5);
        assertThat(feed(a, "ask-go-live")).as("A's fold that asked the go-live behind the front ask").succeedsWithin(Duration.ofSeconds(5));
        long goLiveAsked = System.nanoTime();
        runnersOfT.awaitEachWaitingOrEnded();
        letTimePassUntil(goLiveAsked + Duration.ofSeconds(3).toNanos());
        assertThat(feed(a, "ask-catch-up-at-3")).as("A's fold that asked a catch-up 3 seconds in").succeedsWithin(Duration.ofSeconds(5));
        letTimePassUntil(goLiveAsked + Duration.ofSeconds(6).toNanos());
        assertThat(feed(a, "ask-catch-up-at-6")).as("A's fold that asked a catch-up 6 seconds in").succeedsWithin(Duration.ofSeconds(5));
        letTimePassUntil(goLiveAsked + Duration.ofSeconds(9).toNanos());
        assertThat(feed(a, "ask-catch-up-at-9")).as("A's fold that asked a catch-up 9 seconds in").succeedsWithin(Duration.ofSeconds(5));

        // When
        letTimePassUntil(goLiveAsked + BlockingHandover.ASK_WAIT.toNanos() + Duration.ofMillis(1500).toNanos());

        // Then
        assertThat(logged.list).as("ERROR events saying asks were given up")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .hasSize(1);
        assertThat(runnersOfT.first().isAlive()).as("T's runner still waiting for the catch-ups asked later").isTrue();
        releaseHeldFold.countDown();
        assertThat(askingFront).as("A's fold that asked the front catch-up").succeedsWithin(Duration.ofSeconds(5));
        assertThat(awaitWithin(lastAskedReplayed, 5)).as("history of the catch-up asked last replayed").isTrue();
        awaitLive(t);
        assertThat(logged.list).as("ERROR events saying asks were given up once the fold returned")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .hasSize(1);
        assertThat(foldedByT).as("what T folded, the history of the catch-up asked last, which runs for the catch-ups before it too").containsExactly("C9");
    }

    // A fold of A asks T to catch up and a go-live asked behind it is ready. The fold returns after the go-live's bound
    // has passed and before T's runner gets the lock, so the go-live is given up by the thread that made the front ask
    // ready and does not run.
    @Test
    void a_go_live_past_its_bound_is_given_up_when_the_fold_returns_before_the_runner_takes_the_lock() {
        // Given
        runnersOfT.holdStartedThreads();
        History front = new History("H1");
        CountDownLatch frontAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-front-catch-up", () -> {
            t.catchUp(front);
            frontAsked.countDown();
            await(releaseHeldFold, 40);
        });
        onFoldOfA.put("ask-go-live", t::goLive);
        FutureTask<Void> askingFront = feed(a, "ask-front-catch-up");
        await(frontAsked, 5);
        assertThat(feed(a, "ask-go-live")).as("A's fold that asked the go-live behind the front ask").succeedsWithin(Duration.ofSeconds(5));
        long goLiveAsked = System.nanoTime();
        letTimePassUntil(goLiveAsked + BlockingHandover.ASK_WAIT.toNanos() + Duration.ofMillis(1500).toNanos());

        // When
        releaseHeldFold.countDown();
        assertThat(askingFront).as("A's fold that asked the front catch-up").succeedsWithin(Duration.ofSeconds(5));
        runnersOfT.releaseHeldThreads();
        runnersOfT.awaitEachEnded(5);

        // Then
        awaitLive(t);
        assertThat(logged.list).as("ERROR events saying asks were given up")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .hasSize(1);
        assertThat(foldedByT).as("what T folded").containsExactly("H1");
        assertThat(front.replays).as("replays of T's history").hasValue(1);
    }

    // T's runner is in a marker lookup that does not return, and 200 catch-ups are asked behind it, each made ready when
    // its fold returns. No ask is held up, so the calls that make them ready look at no more asks than were made, rather
    // than at every earlier ask each time.
    @Test
    void asks_made_ready_while_the_marker_lookup_in_front_runs_are_looked_at_for_their_wait_in_linear_work() {
        // Given
        int asks = 200;
        CountDownLatch releaseLookup = new CountDownLatch(1);
        MarkerSource inFront = new MarkerSource(1, releaseLookup, true);
        onFoldOfA.put("ask-lookup-in-front", () -> t.catchUp(inFront));
        assertThat(feed(a, "ask-lookup-in-front")).as("A's fold that asked the catch-up whose marker lookup does not return").succeedsWithin(Duration.ofSeconds(5));
        await(inFront.inBlockedLookup, 5);
        for (int i = 0; i < asks; i++) {
            String payload = "ask-catch-up-" + i;
            String history = "h" + i;
            onFoldOfA.put(payload, () -> t.catchUp(new LookupSource(history)));
            assertThat(feed(a, payload)).as("A's fold that asked catch-up " + i + " behind the lookup").succeedsWithin(Duration.ofSeconds(5));
        }

        // When
        long asksLookedAt = t.asksLookedAtForTheirWait();
        releaseLookup.countDown();
        runnersOfT.awaitEachEnded(30);

        // Then
        assertThat(asksLookedAt).as("asks looked at for their wait while the asks were made ready").isLessThanOrEqualTo(asks);
        awaitLive(t);
        assertThat(foldedByT).as("what T folded, the history of the last catch-up asked behind the lookup, which the catch-ups made ready together replay").containsExactly("h" + (asks - 1));
        assertThat(inFront.replays).as("replays of the history of the ask whose marker said caught up").hasValue(0);
    }

    // T's runner is in a marker lookup that does not return. 100 folds of A each ask a catch-up, a fold that does not
    // return asks one behind them, and once ASK_WAIT has passed each of the 100 asks a second catch-up behind that one.
    // Each fold then returns, which makes both its asks ready. Its first ask has nothing not ready in front of it and its
    // second is held up but within its wait, so no ask is given up, and the calls that make them ready look at no more
    // asks than were made. The callbacks ask their old catch-up in index order, so returning them in index order makes
    // each old ask ready with no unready old ask in front of it.
    @Test
    void asks_made_ready_together_by_a_thread_whose_old_ask_is_past_its_wait_are_looked_at_for_their_wait_in_linear_work() {
        // Given
        int callbacks = 100;
        CountDownLatch releaseLookup = new CountDownLatch(1);
        MarkerSource inFront = new MarkerSource(1, releaseLookup, true);
        releasedAfterTheTest.add(releaseLookup);
        onFoldOfA.put("ask-lookup-in-front", () -> t.catchUp(inFront));
        assertThat(feed(a, "ask-lookup-in-front")).as("A's fold that asked the catch-up whose marker lookup does not return").succeedsWithin(Duration.ofSeconds(5));
        await(inFront.inBlockedLookup, 5);
        CountDownLatch oldAsked = new CountDownLatch(callbacks);
        List<CountDownLatch> oldAskedBy = new CopyOnWriteArrayList<>();
        for (int i = 0; i < callbacks; i++) {
            oldAskedBy.add(new CountDownLatch(1));
        }
        CountDownLatch askFresh = new CountDownLatch(1);
        CountDownLatch freshAsked = new CountDownLatch(callbacks);
        releasedAfterTheTest.add(askFresh);
        List<CountDownLatch> returnCallback = new CopyOnWriteArrayList<>();
        List<FutureTask<Void>> callbackFolds = new CopyOnWriteArrayList<>();
        for (int i = 0; i < callbacks; i++) {
            int index = i;
            String payload = "ask-old-and-fresh-" + i;
            String old = "old" + i;
            String fresh = "fresh" + i;
            CountDownLatch returns = new CountDownLatch(1);
            returnCallback.add(returns);
            releasedAfterTheTest.add(returns);
            onFoldOfA.put(payload, () -> {
                if (index > 0) {
                    await(oldAskedBy.get(index - 1), 10);
                }
                t.catchUp(new LookupSource(old));
                oldAskedBy.get(index).countDown();
                oldAsked.countDown();
                await(askFresh, 40);
                t.catchUp(new LookupSource(fresh));
                freshAsked.countDown();
                await(returns, 40);
            });
            callbackFolds.add(feed(a, payload));
        }
        await(oldAsked, 10);
        CountDownLatch blockerAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-blocker-catch-up", () -> {
            t.catchUp(new History("blocker"));
            blockerAsked.countDown();
            await(releaseHeldFold, 40);
        });
        FutureTask<Void> askingBlocker = feed(a, "ask-blocker-catch-up");
        await(blockerAsked, 5);
        letTimePassUntil(System.nanoTime() + BlockingHandover.ASK_WAIT.toNanos() + Duration.ofMillis(1500).toNanos());
        askFresh.countDown();
        await(freshAsked, 10);

        // When
        long asksLookedAtBefore = t.asksLookedAtForTheirWait();
        for (int i = 0; i < callbacks; i++) {
            returnCallback.get(i).countDown();
            assertThat(callbackFolds.get(i)).as("A's fold " + i + " that asked an old and a fresh catch-up").succeedsWithin(Duration.ofSeconds(5));
        }
        long asksLookedAt = t.asksLookedAtForTheirWait() - asksLookedAtBefore;
        releaseHeldFold.countDown();
        assertThat(askingBlocker).as("A's fold that asked the catch-up behind the old asks and in front of the fresh ones").succeedsWithin(Duration.ofSeconds(5));
        releaseLookup.countDown();
        runnersOfT.awaitEachEnded(30);

        // Then
        assertThat(asksLookedAt).as("asks looked at for their wait while the old and the fresh asks were made ready").isLessThanOrEqualTo(2L * callbacks + 10);
        awaitLive(t);
        assertThat(logged.list).as("ERROR events saying asks were given up")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .isEmpty();
        assertThat(inFront.replays).as("replays of the history of the ask whose marker said caught up").hasValue(0);
    }

    // A catch-up is asked and T's runner takes it, and blocks in its marker lookup. A second catch-up is asked and its fold
    // does not return, and a go-live is asked behind it. The fold returns after the go-live's bound has passed while the
    // run is still going, so the go-live is given up by the thread that made the second catch-up ready, and the catch-ups
    // are replayed without it.
    @Test
    void a_go_live_past_its_bound_is_given_up_by_the_thread_that_makes_the_catch_up_in_front_ready_while_a_run_is_going() {
        // Given
        CountDownLatch releaseLookup = new CountDownLatch(1);
        MarkerSource running = new MarkerSource(1, releaseLookup, true);
        History held = new History("H1");
        CountDownLatch heldAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-running-catch-up", () -> t.catchUp(running));
        onFoldOfA.put("ask-held-catch-up", () -> {
            t.catchUp(held);
            heldAsked.countDown();
            await(releaseHeldFold, 40);
        });
        onFoldOfA.put("ask-go-live", t::goLive);
        assertThat(feed(a, "ask-running-catch-up")).as("A's fold that asked the catch-up T's runner takes").succeedsWithin(Duration.ofSeconds(5));
        await(running.inBlockedLookup, 5);
        FutureTask<Void> askingHeld = feed(a, "ask-held-catch-up");
        await(heldAsked, 5);
        assertThat(feed(a, "ask-go-live")).as("A's fold that asked the go-live behind the held catch-up").succeedsWithin(Duration.ofSeconds(5));
        long goLiveAsked = System.nanoTime();
        letTimePassUntil(goLiveAsked + BlockingHandover.ASK_WAIT.toNanos() + Duration.ofMillis(1500).toNanos());

        // When
        releaseHeldFold.countDown();
        assertThat(askingHeld).as("A's fold that asked the held catch-up").succeedsWithin(Duration.ofSeconds(5));
        releaseLookup.countDown();
        runnersOfT.awaitEachEnded(5);

        // Then
        awaitLive(t);
        assertThat(logged.list).as("ERROR events saying asks were given up")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .hasSize(1);
        assertThat(foldedByT).as("what T folded, the history of the held catch-up and nothing from the go-live").containsExactly("H1");
        assertThat(held.replays).as("replays of the history of the held catch-up").hasValue(1);
        assertThat(running.replays).as("replays of the history of the catch-up whose marker said caught up").hasValue(0);
    }

    // A fold of A asks a catch-up and does not return. Another fold asks 1000000 catch-ups behind it and does not return
    // either, and once ASK_WAIT has passed it returns, which makes the whole burst ready and past its wait at once. The
    // burst is given up in one pass, so the time it takes stays far under what moving the asks behind each one given up
    // would cost. Moving them one at a time takes about a minute at this size against 0.1 s for one pass, so a worker
    // 10 times slower than a laptop still tells them apart. The poll and the timeout leave room for that slow run to
    // reach the timing assertion
    @Test
    @Timeout(400)
    void a_burst_of_ready_asks_all_past_their_wait_behind_an_ask_not_ready_is_given_up_in_linear_time() {
        // Given
        int burst = 1_000_000;
        History front = new History("H1");
        CountDownLatch frontAsked = new CountDownLatch(1);
        onFoldOfA.put("ask-front-catch-up", () -> {
            t.catchUp(front);
            frontAsked.countDown();
            await(releaseHeldFold, 300);
        });
        History source = new History("B1");
        CountDownLatch burstAsked = new CountDownLatch(1);
        CountDownLatch returnBurstFold = new CountDownLatch(1);
        releasedAfterTheTest.add(returnBurstFold);
        onFoldOfA.put("ask-burst", () -> {
            for (int i = 0; i < burst; i++) {
                t.catchUp(source);
            }
            burstAsked.countDown();
            await(returnBurstFold, 300);
        });
        feed(a, "ask-front-catch-up");
        await(frontAsked, 5);
        FutureTask<Void> askingBurst = feed(a, "ask-burst");
        await(burstAsked, 120);
        runnersOfT.awaitEachWaitingOrEnded();
        letTimePassUntil(System.nanoTime() + BlockingHandover.ASK_WAIT.toNanos() + Duration.ofMillis(1500).toNanos());

        // When
        long released = System.nanoTime();
        returnBurstFold.countDown();
        while (loggedGivenUp().isEmpty() && System.nanoTime() - released < Duration.ofSeconds(200).toNanos()) {
            LockSupport.parkNanos(Duration.ofMillis(1).toNanos());
        }
        Duration elapsed = Duration.ofNanos(System.nanoTime() - released);

        // Then
        assertThat(loggedGivenUp()).as("ERROR events saying asks were given up").hasSize(1);
        assertThat(loggedGivenUp().get(0).getFormattedMessage()).as("the ERROR event").startsWith(burst + " catch-up or go-live calls");
        assertThat(elapsed).as("time to give up " + burst + " ready asks past their wait in one pass, moving each ask behind them once and not once per ask given up")
                .isLessThan(Duration.ofMillis(2500));
        assertThat(askingBurst).as("A's fold that asked the burst").succeedsWithin(Duration.ofSeconds(5));
        assertThat(foldedByT).as("what T folded while the front ask is not ready").isEmpty();
    }

    private List<ILoggingEvent> loggedGivenUp() {
        return logged.list.stream()
                .filter(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("are given up"))
                .toList();
    }

    // The run a stop ended is held after its catch-up returned and before it lets go of its asks, while a fold on
    // another thread makes a catch-up ready that fails. The thread that made it ready finds the queue still held by
    // that run, so the run replays it once it lets go and records the failure. The replay runs on that run's thread
    @Test
    void a_catch_up_made_ready_while_the_run_before_it_has_not_let_go_of_its_asks_records_its_failure() throws InterruptedException, TimeoutException {
        // Given
        assertThat(t.goLive()).as("T went live").isTrue();
        CountDownLatch inLookupOfA = new CountDownLatch(1);
        CountDownLatch releaseLookupOfA = new CountDownLatch(1);
        releasedAfterTheTest.add(releaseLookupOfA);
        BlockingHandover.Source<String> stoppedDuringItsLookup = new BlockingHandover.Source<>() {
            @Override
            public boolean isAlreadyCaughtUp() {
                inLookupOfA.countDown();
                await(releaseLookupOfA, 10);
                return false;
            }

            @Override
            public Stream<String> replay() {
                return Stream.empty();
            }

            @Override
            public void markCaughtUp() {
            }
        };
        CountDownLatch runHeld = new CountDownLatch(1);
        CountDownLatch releaseRun = new CountDownLatch(1);
        releasedAfterTheTest.add(releaseRun);
        AtomicBoolean firstLetGo = new AtomicBoolean(true);
        t.runBeforeAskedRunLetsGo(() -> {
            if (firstLetGo.compareAndSet(true, false)) {
                runHeld.countDown();
                await(releaseRun, 10);
            }
        });
        CountDownLatch readyToRelease = new CountDownLatch(1);
        History failing = new History();
        failing.onReplayStarted = readyToRelease::countDown;
        AtomicReference<Thread> replayedOn = new AtomicReference<>();
        failing.onReplay = () -> {
            replayedOn.set(Thread.currentThread());
            Thread runner = runnersOfT.first();
            if (Thread.currentThread() != runner) {
                // So the held run lets go before the throw, the way it does when the replay outlasts it
                try {
                    runner.join(Duration.ofSeconds(5));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            throw new IllegalStateException("boom");
        };
        onFoldOfT.put("p1", payload -> t.catchUp(stoppedDuringItsLookup));
        onFoldOfT.put("p2", payload -> t.catchUp(failing));
        FutureTask<Boolean> handingOff = startDaemon(new FutureTask<>(() -> t.acceptIfLive("p1")), "feeds-p1");
        assertThat(handingOff).as("acceptIfLive of p1").succeedsWithin(Duration.ofSeconds(5));
        await(inLookupOfA, 5);
        t.stopIfNotCatchingUp();
        releaseLookupOfA.countDown();
        await(runHeld, 5);

        // When
        FutureTask<Void> makingReady = startDaemon(new FutureTask<>(() -> {
            t.accept("p2");
            readyToRelease.countDown();
        }, null), "feeds-p2");
        await(readyToRelease, 5);
        releaseRun.countDown();

        // Then
        // What accept of p2 throws is not the point, only that it ended
        try {
            makingReady.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException ignored) {
        }
        runnersOfT.awaitEachEnded(10);
        assertThat(t.refusesPermanently()).as("T refuses for good after the replay of the catch-up asked by p2's fold threw").isTrue();
        assertThat(replayedOn.get()).as("thread that replayed the catch-up asked by p2's fold").isSameAs(runnersOfT.first());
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

    private static boolean awaitLiveWithin(BlockingHandover<String, String> handover, int seconds) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!handover.isReadyForLiveDelivery()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.onSpinWait();
        }
        return true;
    }

    private static boolean awaitWithin(CountDownLatch latch, int seconds) {
        try {
            return latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for a latch", e);
        }
    }

    // Measured on System.nanoTime(), the clock the handover measures its wait for the front ask on
    private static void letTimePassUntil(long nanoTime) {
        CountDownLatch neverReleased = new CountDownLatch(1);
        try {
            for (long left = nanoTime - System.nanoTime(); left > 0; left = nanoTime - System.nanoTime()) {
                neverReleased.await(left, TimeUnit.NANOSECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while letting time pass", e);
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

    // A history that is not yet caught up, counting how many times its marker was looked up and its history replayed
    private static final class LookupSource implements BlockingHandover.Source<String> {
        final CountDownLatch inLookup = new CountDownLatch(1);
        final AtomicInteger lookups = new AtomicInteger();
        final AtomicInteger replays = new AtomicInteger();
        volatile Runnable onLookup = () -> {
        };
        private final String[] history;

        LookupSource(String... history) {
            this.history = history;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            lookups.incrementAndGet();
            onLookup.run();
            return false;
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            return Stream.of(history);
        }

        @Override
        public void markCaughtUp() {
        }
    }

    // A history whose marker is written already, counting its marker lookups, replays and marker writes
    private static final class WrittenMarkerSource implements BlockingHandover.Source<String> {
        final AtomicInteger lookups = new AtomicInteger();
        final AtomicInteger replays = new AtomicInteger();
        final AtomicInteger markerWrites = new AtomicInteger();
        private final String[] history;

        WrittenMarkerSource(String... history) {
            this.history = history;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            lookups.incrementAndGet();
            return true;
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            return Stream.of(history);
        }

        @Override
        public void markCaughtUp() {
            markerWrites.incrementAndGet();
        }
    }

    // A history with no payloads whose marker lookups answer in turn, the last answer repeating, and whose numbered
    // lookup holds until it is released
    private static final class MarkerSource implements BlockingHandover.Source<String> {
        final CountDownLatch inBlockedLookup = new CountDownLatch(1);
        final AtomicInteger replays = new AtomicInteger();
        private final AtomicInteger lookups = new AtomicInteger();
        private final int blockedLookup;
        private final CountDownLatch release;
        private final boolean[] answers;

        MarkerSource(int blockedLookup, CountDownLatch release, boolean... answers) {
            this.blockedLookup = blockedLookup;
            this.release = release;
            this.answers = answers;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            int lookup = lookups.incrementAndGet();
            if (lookup == blockedLookup) {
                inBlockedLookup.countDown();
                await(release, 40);
            }
            return answers[Math.min(lookup, answers.length) - 1];
        }

        @Override
        public Stream<String> replay() {
            replays.incrementAndGet();
            return Stream.empty();
        }

        @Override
        public void markCaughtUp() {
        }
    }

    // The threads a handover starts to run the asks made from handover code
    private static final class Runners implements Consumer<Thread> {
        private final List<Thread> started = new CopyOnWriteArrayList<>();
        private final List<Thread> held = new CopyOnWriteArrayList<>();
        private volatile boolean holding;

        @Override
        public void accept(Thread thread) {
            started.add(thread);
            if (holding) {
                held.add(thread);
            } else {
                thread.start();
            }
        }

        // The threads handed to it from now on are not started until releaseHeldThreads
        void holdStartedThreads() {
            holding = true;
        }

        void releaseHeldThreads() {
            holding = false;
            for (Thread thread : List.copyOf(held)) {
                held.remove(thread);
                thread.start();
            }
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
