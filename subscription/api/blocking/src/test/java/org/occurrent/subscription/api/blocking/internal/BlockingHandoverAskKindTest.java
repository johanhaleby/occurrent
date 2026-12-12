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
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Asks made from inside handover code, issue #1605. A {@code catchUp(Source)} asks for a catch-up and a
 * {@code goLive()} asks for a go-live, a run answers only the leading asks of one kind, and every outcome of a run is
 * decided over the asks it answers that are still eligible. A callback that throws once a stop has come after every
 * ask the run answers ends the run as a stop and records no failure.
 * <p>
 * The target handover T has the unread history {@code H1}, and its marker is written only by {@code markCaughtUp()}.
 * The asks are made from the folds of a live handover A, and the thread that runs them is held until the test starts
 * it, so asks handed off before that form one batch.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverAskKindTest {

    private final ch.qos.logback.classic.Logger handoverLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(BlockingHandover.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private Level levelBefore;
    private boolean additiveBefore;

    // logback-test.xml turns every logger off, so the handover's is turned on here and kept off the console
    @BeforeEach
    void captureLog() {
        levelBefore = handoverLog.getLevel();
        additiveBefore = handoverLog.isAdditive();
        handoverLog.setLevel(Level.INFO);
        handoverLog.setAdditive(false);
        logged.start();
        handoverLog.addAppender(logged);
    }

    @AfterEach
    void releaseLog() {
        handoverLog.detachAppender(logged);
        logged.stop();
        handoverLog.setAdditive(additiveBefore);
        handoverLog.setLevel(levelBefore);
    }

    enum Kind {CATCH_UP, GO_LIVE}

    enum Askers {ONE_FOLD, TWO_FOLDS_ON_TWO_THREADS}

    enum Stop {NONE, AFTER_THE_ASKS, DURING_THE_FIRST_MARKER_LOOKUP}

    enum Start {COLD, LIVE}

    enum Point {
        FIRST_MARKER_LOOKUP, SECOND_MARKER_LOOKUP, REPLAY_STARTED, REPLAY, FIRST_HAS_NEXT, FOLD_OF_A_REPLAYED_PAYLOAD,
        REPLAY_COMPLETED, REPLAY_ABANDONED, HISTORY_DONE, DRAIN_DELIVERY_OF_THE_FIRST_BUFFERED_PAYLOAD,
        DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD, MARK_CAUGHT_UP
    }

    // A second throw, in the drain that delivers what buffered during a stopped replay. In the delivery of the payload
    // a caller waits on, or in the one buffered ahead of it while that caller still waits in the buffer
    enum Recovery {
        NONE(null), DRAIN_DELIVERY(Point.DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD),
        DRAIN_DELIVERY_AHEAD_OF_THE_WAITING_CALLER(Point.DRAIN_DELIVERY_OF_THE_FIRST_BUFFERED_PAYLOAD);

        private final Point point;

        Recovery(Point point) {
            this.point = point;
        }

        Trap trap() {
            return point == null ? Trap.none() : new Trap(point, false, true);
        }
    }

    enum Run {ASKED, DIRECT}

    // Whether the replay and the recovery drain throw two exception objects or one shared cached object
    enum Thrown {DISTINCT, ONE_SHARED}

    // The oracle reads the parameters, never the row
    record Batch(Kind first, Kind second, Askers askers, Stop stop, boolean lookupThrows, Start start) {

        boolean holdsACatchUp() {
            return first == Kind.CATCH_UP || second == Kind.CATCH_UP;
        }

        boolean stopped() {
            return stop != Stop.NONE;
        }

        boolean fails() {
            return lookupThrows && stop == Stop.NONE;
        }

        boolean replays() {
            return holdsACatchUp() && !stopped() && !fails();
        }

        // A go-live answered before a stop that came during the lookup of the catch-up behind it was still eligible
        boolean endsLive() {
            if (fails()) {
                return false;
            }
            if (!stopped()) {
                return true;
            }
            return start == Start.LIVE || (stop == Stop.DURING_THE_FIRST_MARKER_LOOKUP && first == Kind.GO_LIVE);
        }

        // A go-live asked first runs as a run of its own before the catch-up reads the marker
        boolean firstMarkerLookupSeesLive() {
            return start == Start.LIVE || first == Kind.GO_LIVE;
        }

        @Override
        public String toString() {
            return "(" + first + ", " + second + "), " + askers + ", stop " + stop + ", lookup throws " + lookupThrows + ", " + start + " T";
        }
    }

    static Stream<Batch> batches() {
        List<Batch> batches = new ArrayList<>();
        for (Kind first : Kind.values()) {
            for (Kind second : Kind.values()) {
                for (Askers askers : Askers.values()) {
                    for (Stop stop : Stop.values()) {
                        for (boolean lookupThrows : new boolean[]{false, true}) {
                            for (Start start : Start.values()) {
                                Batch batch = new Batch(first, second, askers, stop, lookupThrows, start);
                                // Two go-lives read no marker
                                boolean readsNoMarker = !batch.holdsACatchUp();
                                if (readsNoMarker && (stop == Stop.DURING_THE_FIRST_MARKER_LOOKUP || lookupThrows)) {
                                    continue;
                                }
                                batches.add(batch);
                            }
                        }
                    }
                }
            }
        }
        return batches.stream();
    }

    static Stream<Arguments> throwPoints() {
        List<Arguments> arguments = new ArrayList<>();
        for (Point point : Point.values()) {
            // The first lookup has a matrix of its own, nothing abandons a replay before a stop or a throw, and these runs
            // buffer only L1, so nothing reaches the delivery of a payload buffered ahead of it
            if (point == Point.FIRST_MARKER_LOOKUP || point == Point.REPLAY_ABANDONED || point == Point.DRAIN_DELIVERY_OF_THE_FIRST_BUFFERED_PAYLOAD) {
                continue;
            }
            for (Start start : Start.values()) {
                arguments.add(Arguments.of(point, start));
            }
        }
        return arguments.stream();
    }

    static Stream<Arguments> stoppedReplays() {
        List<Arguments> arguments = new ArrayList<>();
        for (Point point : List.of(Point.REPLAY_STARTED, Point.REPLAY, Point.FIRST_HAS_NEXT, Point.REPLAY_ABANDONED)) {
            for (Recovery recovery : Recovery.values()) {
                for (Start start : Start.values()) {
                    for (Run run : Run.values()) {
                        arguments.add(Arguments.of(point, recovery, start, run));
                    }
                }
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("batches")
    void a_batch_of_two_asks_is_answered_by_kind_and_a_stop_after_both_records_no_failure(Batch batch) {
        // Given
        boolean trapped = batch.stop() == Stop.DURING_THE_FIRST_MARKER_LOOKUP || batch.lookupThrows();
        Trap trap = trapped ? new Trap(Point.FIRST_MARKER_LOOKUP, batch.stop() == Stop.DURING_THE_FIRST_MARKER_LOOKUP, batch.lookupThrows()) : Trap.none();
        Fixture fixture = new Fixture(trap, batch.start());
        List<Boolean> lookupSawLive = new CopyOnWriteArrayList<>();
        fixture.history.onLookup = () -> lookupSawLive.add(fixture.t.isReadyForLiveDelivery());
        if (batch.askers() == Askers.ONE_FOLD) {
            fixture.askFromOneFold(List.of(batch.first(), batch.second()));
        } else {
            fixture.askFromOneFold(List.of(batch.first()));
            fixture.askFromOneFold(List.of(batch.second()));
        }
        assertThat(fixture.runners.heldCount()).as("threads started for the batch, held until the test starts them").isEqualTo(1);
        if (batch.stop() == Stop.AFTER_THE_ASKS) {
            fixture.t.stopIfNotCatchingUp();
        }

        // When
        fixture.runners.startHeld();
        if (batch.stop() == Stop.DURING_THE_FIRST_MARKER_LOOKUP) {
            trap.awaitReached();
            fixture.t.stopIfNotCatchingUp();
            trap.release();
        }
        fixture.runners.joinAll();

        // Then
        assertAll(
                () -> assertThat(fixture.foldsOf("H1")).as("folds of H1").isEqualTo(batch.replays() ? 1 : 0),
                () -> assertThat(fixture.history.marked).as("marker written").isEqualTo(batch.replays()),
                () -> assertThat(fixture.t.refusesPermanently()).as("T refuses for good").isEqualTo(batch.fails()),
                () -> assertThat(fixture.t.isReadyForLiveDelivery()).as("T live").isEqualTo(batch.endsLive()),
                () -> {
                    if (batch.replays()) {
                        assertThat(lookupSawLive).as("whether T was live at each marker lookup").first().isEqualTo(batch.firstMarkerLookupSeesLive());
                    }
                });
        if (batch.endsLive()) {
            fixture.t.accept("L2");
            assertThat(fixture.folded).as("what T folded").endsWith("L2");
        }
    }

    @ParameterizedTest(name = "throws at {0} on a {1} T")
    @MethodSource("throwPoints")
    void a_callback_of_an_asked_catch_up_that_throws_after_a_stop_came_after_the_ask_records_no_failure(Point point, Start start) {
        // Given
        Trap trap = new Trap(point, true, true);
        Fixture fixture = new Fixture(trap, start);
        fixture.askFromOneFold(List.of(Kind.CATCH_UP));

        // When
        fixture.runAskedCatchUpUntilTheTrap(point);
        fixture.t.stopIfNotCatchingUp();
        trap.release();
        fixture.runners.joinAll();

        // Then
        boolean live = start == Start.LIVE || point == Point.MARK_CAUGHT_UP;
        assertAll(
                () -> assertThat(fixture.t.refusesPermanently()).as("T refuses for good").isFalse(),
                () -> assertThat(fixture.history.marked).as("marker written").isFalse(),
                () -> assertThat(fixture.t.isReadyForLiveDelivery()).as("T live").isEqualTo(live));
        if (live) {
            fixture.t.accept("L2");
            assertThat(fixture.folded).as("what T folded").endsWith("L2");
        }
    }

    @ParameterizedTest(name = "throws at {0} on a {1} T")
    @MethodSource("throwPoints")
    void a_direct_catch_up_after_an_asked_one_that_threw_after_a_stop_replays_and_goes_live(Point point, Start start) {
        // Given
        Trap trap = new Trap(point, true, true);
        Fixture fixture = new Fixture(trap, start);
        fixture.askFromOneFold(List.of(Kind.CATCH_UP));
        fixture.runAskedCatchUpUntilTheTrap(point);
        fixture.t.stopIfNotCatchingUp();
        trap.release();
        fixture.runners.joinAll();
        int foldsOfH1Before = fixture.foldsOf("H1");

        // When
        boolean caughtUp = fixture.t.catchUp(fixture.history);

        // Then
        assertAll(
                () -> assertThat(caughtUp).as("what the direct catch-up returned").isTrue(),
                () -> assertThat(fixture.foldsOf("H1")).as("folds of H1").isEqualTo(foldsOfH1Before + 1),
                () -> assertThat(fixture.history.marked).as("marker written").isTrue(),
                () -> assertThat(fixture.t.isReadyForLiveDelivery()).as("T live").isTrue());
    }

    @ParameterizedTest(name = "throws at {0} on a {1} T")
    @MethodSource("throwPoints")
    void a_callback_of_an_asked_catch_up_that_throws_with_no_stop_records_the_failure(Point point, Start start) {
        // Given
        Trap trap = new Trap(point, true, true);
        Fixture fixture = new Fixture(trap, start);
        fixture.askFromOneFold(List.of(Kind.CATCH_UP));

        // When
        fixture.runAskedCatchUpUntilTheTrap(point);
        trap.release();
        fixture.runners.joinAll();

        // Then
        assertThat(fixture.t.refusesPermanently()).as("T refuses for good").isTrue();
    }

    @ParameterizedTest(name = "{3} run throws at {0} after a stop, recovery drain throws at {1}, on a {2} T")
    @MethodSource("stoppedReplays")
    void a_stopped_replay_that_throws_answers_the_waiting_caller_closes_its_batch_and_leaves_no_key_reserved(Point point, Recovery recovery, Start start, Run run) {
        // Given
        Fixture fixture = new Fixture(new Trap(point, false, true), recovery.trap(), start);

        // When
        StoppedReplay ran = fixture.runStoppedReplayWithAnAwaitedAccept(run);

        // Then
        // A direct run says whether it failed, and an asked one fails only when the drain after its stop throws
        boolean failed = run == Run.DIRECT ? ran.thrown() != null : start == Start.LIVE && recovery != Recovery.NONE;
        assertAll(
                () -> assertThat(completesWithinFiveSeconds(ran.accepting())).as("the awaited accept of L1 answered").isTrue(),
                () -> assertThat(fixture.history.replaysStarted.get()).as("replayStarted calls, against replayCompleted and replayAbandoned calls")
                        .isEqualTo(fixture.history.replaysCompleted.get() + fixture.history.replaysAbandoned.get()),
                () -> assertThat(liveFoldsWhileABatchWasOpen(fixture.journal)).as("live folds while a replay batch was open").isEmpty(),
                () -> assertThat(fixture.t.refusesPermanently()).as("T refuses for good").isEqualTo(failed),
                () -> assertThat(completesWithinFiveSeconds(fixture.catchUpOnAThreadOfItsOwn())).as("a later direct catch-up returned").isTrue());
    }

    @Test
    void an_awaited_accept_is_answered_when_the_drain_after_a_stopped_replay_that_threw_fails() {
        // Given
        Fixture fixture = new Fixture(new Trap(Point.FIRST_HAS_NEXT, false, true), Recovery.DRAIN_DELIVERY_AHEAD_OF_THE_WAITING_CALLER.trap(), Start.LIVE);

        // When
        StoppedReplay ran = fixture.runStoppedReplayWithAnAwaitedAccept(Run.ASKED);

        // Then
        assertThat(completesWithinFiveSeconds(ran.accepting())).as("the accept of L1 waiting in the buffer was answered").isTrue();
    }

    @Test
    void a_source_whose_replay_started_throws_after_a_stop_is_told_the_replay_was_abandoned_before_a_live_payload_reaches_it() {
        // Given
        Fixture fixture = new Fixture(new Trap(Point.REPLAY_STARTED, false, true), Trap.none(), Start.LIVE);

        // When
        fixture.runStoppedReplayWithAnAwaitedAccept(Run.ASKED);

        // Then
        assertThat(fixture.journal).as("what T's source was told and what T folded, in order")
                .containsExactly("replayStarted", "replayAbandoned", "L0", "L1");
    }

    @Test
    void a_drain_whose_delivery_throws_for_a_buffered_payload_leaves_no_key_of_its_round_reserved() {
        // Given
        Fixture fixture = new Fixture(new Trap(Point.DRAIN_DELIVERY_OF_THE_FIRST_BUFFERED_PAYLOAD, false, true), Trap.none(), Start.COLD);
        assertThat(fixture.t.acceptReportingDelivery("L0")).as("L0 buffered").isTrue();
        assertThat(fixture.t.acceptReportingDelivery("L1")).as("L1 buffered behind L0").isTrue();
        Throwable thrown = catchThrowable(() -> fixture.t.catchUp(fixture.history));
        assertThat(thrown).as("what the first catch-up threw").hasMessage("thrown at DRAIN_DELIVERY_OF_THE_FIRST_BUFFERED_PAYLOAD");

        // When
        FutureTask<Boolean> later = fixture.catchUpOnAThreadOfItsOwn();

        // Then
        assertThat(later).as("a later direct catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
    }

    @Test
    void an_asked_catch_up_whose_drain_after_a_stop_fails_ends_as_that_failure() {
        // Given
        Fixture fixture = new Fixture(new Trap(Point.DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD, false, true), Trap.none(), Start.COLD);
        ScriptedSource other = new ScriptedSource(List.of("H2"), Trap.none(), fixture.journal);
        Gate otherReplayStarted = new Gate();
        other.replayStartedGate = otherReplayStarted;
        // Asked from T's own fold, so the direct catch-up runs it once it has caught up, and throws what it fails with
        fixture.onFold = payload -> {
            if (payload.equals("H1")) {
                fixture.t.catchUp(other);
            }
        };
        FutureTask<Boolean> catchUp = fixture.catchUpOnAThreadOfItsOwn();
        otherReplayStarted.awaitReached();
        assertThat(fixture.t.acceptReportingDelivery("L1")).as("L1 buffered during the asked replay").isTrue();

        // When
        fixture.t.stopIfNotCatchingUp();
        otherReplayStarted.release();

        // Then
        assertAll(
                () -> assertThat(catchUp).as("the direct catch-up that ran the asked one").failsWithin(Duration.ofSeconds(5))
                        .withThrowableOfType(ExecutionException.class)
                        .havingCause().withMessage("thrown at DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD"),
                () -> assertThat(fixture.t.refusesPermanently()).as("T refuses for good").isTrue());
    }

    // Ended as the drain's failure, the run reports it and makes it the latest failure, which refuses an ask made before
    // it. Ended as a stop instead, it logs that it records no failure and the ask made after the stop replays on a T
    // that refuses for good
    @ParameterizedTest(name = "replay and drain throw {0} exception objects")
    @EnumSource(Thrown.class)
    void an_asked_catch_up_whose_drain_after_a_stop_throws_ends_as_that_failure_and_refuses_an_ask_made_after_the_stop(Thrown thrown) {
        // Given
        RuntimeException replayThrows = new IllegalStateException("thrown by the replay");
        RuntimeException drainThrows = thrown == Thrown.ONE_SHARED ? replayThrows : new IllegalStateException("thrown by the drain");
        Trap drainTrap = new Trap(Point.DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD, false, true, drainThrows);
        Fixture fixture = new Fixture(new Trap(Point.FIRST_HAS_NEXT, false, true, replayThrows), drainTrap, Start.LIVE);
        Gate replayStarted = new Gate();
        fixture.history.replayStartedGate = replayStarted;
        fixture.askFromOneFold(List.of(Kind.CATCH_UP));
        fixture.runners.startHeld();
        replayStarted.awaitReached();
        assertThat(fixture.t.acceptReportingDelivery("L1")).as("L1 buffered during the asked replay").isTrue();
        fixture.t.stopIfNotCatchingUp();
        fixture.askFromOneFold(List.of(Kind.CATCH_UP));

        // When
        replayStarted.release();
        fixture.runners.joinAll();

        // Then
        List<ILoggingEvent> events = List.copyOf(logged.list);
        assertAll(
                drainTrap::awaitReached,
                () -> assertThat(fixture.t.refusesPermanently()).as("T refuses for good").isTrue(),
                () -> assertThat(events).as("logged events saying a run records no failure")
                        .noneMatch(event -> event.getFormattedMessage().contains("records no failure")),
                () -> assertThat(events).as("ERROR events reporting a failed asked run with the drain's throw attached")
                        .filteredOn(event -> event.getLevel() == Level.ERROR
                                && event.getFormattedMessage().contains("failed. It ran for a call that fed a payload")
                                && event.getThrowableProxy() instanceof ThrowableProxy proxy && proxy.getThrowable() == drainThrows)
                        .hasSize(1),
                () -> assertThat(fixture.history.replaysStarted.get()).as("replays started, the asked one and none for the ask made after the stop").isEqualTo(1));
    }

    @Test
    void a_caller_waiting_in_the_buffer_is_answered_when_the_drain_after_a_failed_replay_records_the_failure() {
        // Given
        Fixture fixture = new Fixture(new Trap(Point.FIRST_HAS_NEXT, false, true), Recovery.DRAIN_DELIVERY_AHEAD_OF_THE_WAITING_CALLER.trap(), Start.LIVE);
        FutureTask<Void> accepting = new FutureTask<>(() -> fixture.t.accept("L1"), null);
        // Between the drain after the failed replay and the rest of the failure handling, which answers it too
        AtomicBoolean answeredWhenTheDrainEnded = new AtomicBoolean();
        fixture.t.runAfterDrainOfFailedReplay(() -> answeredWhenTheDrainEnded.set(completesWithinFiveSeconds(accepting)));
        Gate replayStarted = new Gate();
        fixture.history.replayStartedGate = replayStarted;
        FutureTask<Boolean> catchUp = fixture.catchUpOnAThreadOfItsOwn();
        replayStarted.awaitReached();
        // Buffered ahead of L1, so the drain throws while the accept of L1 still waits in the buffer
        assertThat(fixture.t.acceptReportingDelivery("L0")).as("L0 buffered during the replay").isTrue();
        awaitWaiting(startDaemon(accepting, "accepts-L1"));

        // When
        replayStarted.release();

        // Then
        assertAll(
                () -> assertThat(catchUp).as("the direct catch-up").failsWithin(Duration.ofSeconds(15))
                        .withThrowableOfType(ExecutionException.class)
                        .havingCause().withMessage("thrown at FIRST_HAS_NEXT"),
                () -> assertThat(answeredWhenTheDrainEnded).as("the accept of L1 answered by the time the drain ended").isTrue());
    }

    // The key is taken as the payload arrives, so a key function that throws refuses that payload alone and never runs
    // in the drain, where a throw would fail T for good
    @Test
    void a_key_function_that_throws_for_a_payload_fed_during_an_asked_replay_runs_once_on_the_feeding_thread_and_never_in_the_drain_after_a_stop() {
        // Given
        Fixture fixture = new Fixture(Trap.none(), Start.LIVE);
        RuntimeException keyThrows = new IllegalStateException("no key for BAD");
        List<Thread> keyCallsForBad = new CopyOnWriteArrayList<>();
        fixture.keyOf = payload -> {
            if (payload.equals("BAD")) {
                keyCallsForBad.add(Thread.currentThread());
                throw keyThrows;
            }
            return payload;
        };
        Gate replayStarted = new Gate();
        fixture.history.replayStartedGate = replayStarted;
        fixture.askFromOneFold(List.of(Kind.CATCH_UP));
        fixture.runners.startHeld();
        replayStarted.awaitReached();
        Throwable refused = catchThrowable(() -> fixture.t.acceptReportingDelivery("BAD"));
        assertThat(fixture.t.acceptReportingDelivery("L1")).as("L1 buffered during the asked replay").isTrue();
        fixture.t.stopIfNotCatchingUp();

        // When
        replayStarted.release();
        fixture.runners.joinAll();
        FutureTask<Boolean> later = fixture.catchUpOnAThreadOfItsOwn();

        // Then
        assertAll(
                () -> assertThat(refused).as("what feeding BAD threw").isInstanceOfSatisfying(BlockingHandover.PreDispatchRefusalException.class,
                        refusal -> assertThat(refusal.refusedCallTo(fixture.t)).as("refused by T").isTrue()),
                () -> assertThat(refused).as("what feeding BAD threw").extracting(Throwable::getCause).as("its cause").isSameAs(keyThrows),
                () -> assertThat(later).as("a later direct catch-up").succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true),
                () -> assertThat(keyCallsForBad).as("the threads the key function ran on for BAD").containsExactly(Thread.currentThread()),
                () -> assertThat(fixture.folded).as("what T folded").contains("L1").doesNotContain("BAD"),
                () -> assertThat(fixture.t.refusesPermanently()).as("T refuses for good").isFalse());
    }

    record StoppedReplay(FutureTask<Void> accepting, Throwable thrown) {
    }

    // T, the live handover A whose folds ask T, and the threads T hands the asks to
    private static final class Fixture {
        final List<String> folded = new CopyOnWriteArrayList<>();
        // What T's sources were told and what T folded, in order
        final List<String> journal = new CopyOnWriteArrayList<>();
        final AskRunners runners = new AskRunners();
        final ScriptedSource history;
        final BlockingHandover<String, String> t;
        final BlockingHandover<String, String> a;
        volatile Consumer<String> onFold = payload -> {
        };
        volatile Function<String, String> keyOf = payload -> payload;
        private final Trap trap;
        private final Map<String, List<Kind>> asksByTrigger = new ConcurrentHashMap<>();
        private final AtomicInteger triggers = new AtomicInteger();

        Fixture(Trap trap, Start start) {
            this(trap, Trap.none(), start);
        }

        // The second trap throws in the drain that delivers what buffered during a stopped replay
        Fixture(Trap trap, Trap second, Start start) {
            this.trap = trap;
            this.history = new ScriptedSource(List.of("H1"), trap, journal);
            this.t = new BlockingHandover<>(payload -> {
                if (payload.equals("H1")) {
                    trap.at(Point.FOLD_OF_A_REPLAYED_PAYLOAD);
                } else if (payload.equals("L0")) {
                    trap.at(Point.DRAIN_DELIVERY_OF_THE_FIRST_BUFFERED_PAYLOAD);
                    second.at(Point.DRAIN_DELIVERY_OF_THE_FIRST_BUFFERED_PAYLOAD);
                } else if (payload.equals("L1")) {
                    trap.at(Point.DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD);
                    second.at(Point.DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD);
                }
                onFold.accept(payload);
                folded.add(payload);
                journal.add(payload);
            }, payload -> keyOf.apply(payload), CatchupThenLiveOptions.defaults(), "T", null, runners);
            this.a = new BlockingHandover<>(payload -> {
                for (Kind kind : asksByTrigger.getOrDefault(payload, List.of())) {
                    if (kind == Kind.CATCH_UP) {
                        t.catchUp(history);
                    } else {
                        t.goLive();
                    }
                }
            }, payload -> payload, CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
            assertThat(a.goLive()).as("A went live").isTrue();
            if (start == Start.LIVE) {
                assertThat(t.goLive()).as("T went live").isTrue();
            }
        }

        // Each call is one fold of A, on a thread of its own, which has returned and handed its asks off when this does
        void askFromOneFold(List<Kind> kinds) {
            String trigger = "trigger-" + triggers.incrementAndGet();
            asksByTrigger.put(trigger, kinds);
            FutureTask<Void> feeding = new FutureTask<>(() -> a.accept(trigger), null);
            Thread thread = new Thread(feeding, "feeds-" + trigger);
            thread.setDaemon(true);
            thread.start();
            assertThat(feeding).as("A's fold of " + trigger).succeedsWithin(Duration.ofSeconds(5));
        }

        // A payload fed from outside while the replay is held buffers for the drain, which is where the trap waits
        void runAskedCatchUpUntilTheTrap(Point point) {
            Gate replayStarted = null;
            if (point == Point.DRAIN_DELIVERY_OF_A_BUFFERED_PAYLOAD) {
                replayStarted = new Gate();
                history.replayStartedGate = replayStarted;
            }
            runners.startHeld();
            if (replayStarted != null) {
                replayStarted.awaitReached();
                assertThat(t.acceptReportingDelivery("L1")).as("L1 buffered during the replay").isTrue();
                replayStarted.release();
            }
            trap.awaitReached();
        }

        // The replay is held in replayStarted() while L0 buffers and a caller waits on L1, then stopped and let go. An
        // asked run is stopped by stopIfNotCatchingUp(), which does not reach a direct one, so that one by its source
        StoppedReplay runStoppedReplayWithAnAwaitedAccept(Run run) {
            Gate replayStarted = new Gate();
            history.replayStartedGate = replayStarted;
            FutureTask<Boolean> direct = null;
            if (run == Run.ASKED) {
                askFromOneFold(List.of(Kind.CATCH_UP));
                runners.startHeld();
            } else {
                direct = catchUpOnAThreadOfItsOwn();
            }
            replayStarted.awaitReached();
            assertThat(t.acceptReportingDelivery("L0")).as("L0 buffered during the replay").isTrue();
            FutureTask<Void> accepting = new FutureTask<>(() -> t.accept("L1"), null);
            awaitWaiting(startDaemon(accepting, "accepts-L1"));
            if (run == Run.ASKED) {
                t.stopIfNotCatchingUp();
            } else {
                history.keepReplaying = false;
            }
            replayStarted.release();
            runners.joinAll();
            return new StoppedReplay(accepting, direct == null ? null : thrownBy(direct));
        }

        FutureTask<Boolean> catchUpOnAThreadOfItsOwn() {
            history.keepReplaying = true;
            FutureTask<Boolean> catchUp = new FutureTask<>(() -> t.catchUp(history));
            startDaemon(catchUp, "catches-up");
            return catchUp;
        }

        int foldsOf(String payload) {
            return (int) folded.stream().filter(payload::equals).count();
        }
    }

    // Holds and throws at one point, once
    private static final class Trap {
        private final Point point;
        private final boolean holds;
        private final boolean throwsThere;
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicBoolean sprung = new AtomicBoolean();
        // Null throws a new exception
        private final RuntimeException thrown;

        Trap(Point point, boolean holds, boolean throwsThere) {
            this(point, holds, throwsThere, null);
        }

        Trap(Point point, boolean holds, boolean throwsThere, RuntimeException thrown) {
            this.point = point;
            this.holds = holds;
            this.throwsThere = throwsThere;
            this.thrown = thrown;
        }

        static Trap none() {
            return new Trap(null, false, false);
        }

        void at(Point here) {
            if (here != point || !sprung.compareAndSet(false, true)) {
                return;
            }
            reached.countDown();
            if (holds) {
                awaitLatch(released);
            }
            if (throwsThere) {
                throw thrown == null ? new IllegalStateException("thrown at " + here) : thrown;
            }
        }

        void awaitReached() {
            awaitLatch(reached);
        }

        void release() {
            released.countDown();
        }
    }

    private static final class Gate {
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void pass() {
            reached.countDown();
            awaitLatch(released);
        }

        void awaitReached() {
            awaitLatch(reached);
        }

        void release() {
            released.countDown();
        }
    }

    // The history of T, whose marker is written only by markCaughtUp()
    private static final class ScriptedSource implements BlockingHandover.Source<String> {
        private final List<String> history;
        private final Trap trap;
        private final List<String> journal;
        private final AtomicInteger lookups = new AtomicInteger();
        final AtomicInteger replaysStarted = new AtomicInteger();
        final AtomicInteger replaysCompleted = new AtomicInteger();
        final AtomicInteger replaysAbandoned = new AtomicInteger();
        volatile boolean marked;
        volatile boolean keepReplaying = true;
        volatile Runnable onLookup = () -> {
        };
        volatile Gate replayStartedGate;

        ScriptedSource(List<String> history, Trap trap, List<String> journal) {
            this.history = history;
            this.trap = trap;
            this.journal = journal;
        }

        @Override
        public boolean keepReplaying() {
            return keepReplaying;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            int lookup = lookups.incrementAndGet();
            onLookup.run();
            if (lookup == 1) {
                trap.at(Point.FIRST_MARKER_LOOKUP);
            } else if (lookup == 2) {
                trap.at(Point.SECOND_MARKER_LOOKUP);
            }
            return marked;
        }

        @Override
        public Stream<String> replay() {
            trap.at(Point.REPLAY);
            Iterator<String> payloads = new Iterator<>() {
                private int next = 0;
                private boolean asked = false;

                @Override
                public boolean hasNext() {
                    if (!asked) {
                        asked = true;
                        trap.at(Point.FIRST_HAS_NEXT);
                    }
                    return next < history.size();
                }

                @Override
                public String next() {
                    return history.get(next++);
                }
            };
            return StreamSupport.stream(Spliterators.spliteratorUnknownSize(payloads, Spliterator.ORDERED), false);
        }

        @Override
        public void markCaughtUp() {
            trap.at(Point.MARK_CAUGHT_UP);
            marked = true;
        }

        @Override
        public void replayStarted() {
            replaysStarted.incrementAndGet();
            journal.add("replayStarted");
            Gate gate = replayStartedGate;
            if (gate != null) {
                replayStartedGate = null;
                gate.pass();
            }
            trap.at(Point.REPLAY_STARTED);
        }

        @Override
        public void replayCompleted() {
            replaysCompleted.incrementAndGet();
            journal.add("replayCompleted");
            trap.at(Point.REPLAY_COMPLETED);
        }

        @Override
        public void replayAbandoned() {
            replaysAbandoned.incrementAndGet();
            journal.add("replayAbandoned");
            trap.at(Point.REPLAY_ABANDONED);
        }

        @Override
        public void historyDone() {
            trap.at(Point.HISTORY_DONE);
        }
    }

    // Holds the threads T hands its asks to until the test starts them, and starts every later one at once
    private static final class AskRunners implements Consumer<Thread> {
        private final List<Thread> held = new ArrayList<>();
        private final List<Thread> all = new ArrayList<>();
        private boolean started = false;

        @Override
        public void accept(Thread thread) {
            boolean startNow;
            synchronized (this) {
                all.add(thread);
                startNow = started;
                if (!startNow) {
                    held.add(thread);
                }
            }
            if (startNow) {
                thread.start();
            }
        }

        synchronized int heldCount() {
            return held.size();
        }

        void startHeld() {
            List<Thread> toStart;
            synchronized (this) {
                started = true;
                toStart = List.copyOf(held);
                held.clear();
            }
            toStart.forEach(Thread::start);
        }

        void joinAll() {
            int joined = -1;
            while (true) {
                List<Thread> threads;
                synchronized (this) {
                    threads = List.copyOf(all);
                }
                if (threads.size() == joined) {
                    return;
                }
                for (Thread thread : threads) {
                    try {
                        assertThat(thread.join(Duration.ofSeconds(5))).as(thread.getName() + " ended").isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                joined = threads.size();
            }
        }
    }

    // Answered counts, applied or refused alike
    private static boolean completesWithinFiveSeconds(Future<?> future) {
        try {
            future.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        return true;
    }

    private static Throwable thrownBy(Future<?> future) {
        try {
            future.get(5, TimeUnit.SECONDS);
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (TimeoutException e) {
            throw new AssertionError("the run did not return within 5 seconds");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    // A replayed payload is named H, every other one is live
    private static List<String> liveFoldsWhileABatchWasOpen(List<String> journal) {
        List<String> folds = new ArrayList<>();
        int open = 0;
        for (String entry : journal) {
            switch (entry) {
                case "replayStarted" -> open++;
                case "replayCompleted", "replayAbandoned" -> open--;
                default -> {
                    if (open > 0 && !entry.startsWith("H")) {
                        folds.add(entry);
                    }
                }
            }
        }
        return folds;
    }

    private static Thread startDaemon(Runnable task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    // Waiting on the handover's monitor, which an awaited accept does only once its payload is in the buffer
    private static void awaitWaiting(Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(thread.getName() + " did not start waiting within 5 seconds, it is " + thread.getState());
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
