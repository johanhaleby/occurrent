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

package org.occurrent.subscription.reactor.durable.catchup;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.reactor.durable.catchup.NamedCatchupSupport.PendingPause;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A start(true) holds the pending pause it finds and clears it once its wrapped start returned. Over any sequence of
 * calls from two starts and a caller, a start clears the pause only when it is the very pause that start held with no
 * change since, a clear undone by a restore counting as no change. A pause or a resume after the hold is never
 * cleared by that start. The pause reads as resumed exactly while a live hold holds the pause set now. A handover
 * waiting on a held pause is woken at the first step after which no live hold holds the pause set now.
 */
@DisplayName("NamedCatchupSupportPendingPause")
@DisplayNameGeneration(ReplaceUnderscores.class)
class NamedCatchupSupportPendingPauseTest {

    private static final int LONGEST = 6;
    private static final List<Op> CODEX_SEQUENCE = List.of(Op.A_HOLD, Op.GET_AND_SET_TRUE, Op.B_HOLD, Op.A_CLEAR, Op.A_RELEASE, Op.B_RELEASE);
    private static final List<Op> OUT_OF_DATE_HOLD_PREFIX = List.of(Op.A_HOLD, Op.GET_AND_SET_TRUE, Op.B_HOLD, Op.B_CLEAR);

    @Test
    void a_start_that_succeeds_leaves_a_pause_asked_for_after_its_hold_that_a_failed_start_held() {
        // Given
        PendingPause pause = new PendingPause();
        pause.set(true);
        PendingPause.Hold first = pause.hold();
        pause.getAndSet(true);
        PendingPause.Hold second = pause.hold();

        // When
        boolean firstCleared = pause.clearIfHeld(first);
        pause.release(first);
        pause.release(second);

        // Then
        assertAll(
                () -> assertThat(firstCleared).as("clearIfHeld of the first start").isFalse(),
                () -> assertThat(pause.isSet()).as("isSet() once both starts let go").isTrue(),
                () -> assertThat(pause.get()).as("get() once both starts let go").isTrue(),
                () -> assertThat(pause.whileHeld()).as("whileHeld() once both starts let go").isNull()
        );
    }

    @Test
    void a_handover_waiting_on_the_pause_a_start_cleared_is_woken_while_another_start_holds_an_older_pause() {
        // Given
        PendingPause pause = new PendingPause();
        pause.set(true);
        pause.hold();
        pause.getAndSet(true);
        PendingPause.Hold newer = pause.hold();
        Waiter handover = new Waiter(requireNonNull(pause.whileHeld()));

        // When
        boolean cleared = pause.clearIfHeld(newer);
        wake(pause);

        // Then
        assertAll(
                () -> assertThat(cleared).as("clearIfHeld of the start holding the newer pause").isTrue(),
                () -> assertThat(handover.woken).as("handover woken while the older hold is outstanding").isTrue(),
                () -> assertThat(pause.whileHeld()).as("whileHeld() once the newer pause is cleared").isNull()
        );
    }

    @Test
    void every_sequence_of_calls_from_two_starts_and_a_caller_clears_only_the_pause_a_start_held() {
        // Given
        Exploration exploration = new Exploration();

        // When
        for (boolean pausedFirst : new boolean[]{false, true}) {
            exploration.explore(pausedFirst, new ArrayList<>());
        }

        // Then
        assertAll(
                () -> assertThat(exploration.reachedCodexSequence).as("the sequence of the reported defect is among those checked").isTrue(),
                () -> assertThat(exploration.reachedOutOfDateHoldWake).as("the out of date hold sequence is among those checked").isTrue(),
                () -> assertThat(exploration.checked).as("sequences checked").isGreaterThan(100_000)
        );
    }

    // As a handover does, once no lock is held
    private static void wake(PendingPause pause) {
        Sinks.Empty<Void> wake = pause.takeWake();
        if (wake != null) {
            wake.tryEmitEmpty();
        }
    }

    private static final class Waiter {
        boolean woken;

        Waiter(Mono<Void> waitingFor) {
            waitingFor.subscribe(null, null, () -> woken = true);
        }
    }

    private enum Starter {A, B}

    private enum Phase {NEW, HELD, CLEARED, DONE}

    private enum Op {
        A_HOLD(Starter.A), A_CLEAR(Starter.A), A_RELEASE(Starter.A),
        B_HOLD(Starter.B), B_CLEAR(Starter.B), B_RELEASE(Starter.B),
        SET_TRUE(null), SET_FALSE(null), GET_AND_SET_TRUE(null), GET_AND_SET_FALSE(null), CLEAR(null), RESTORE(null);

        final @Nullable Starter starter;

        Op(@Nullable Starter starter) {
            this.starter = starter;
        }
    }

    private record Observed(@Nullable Object answer, boolean isSet, boolean get, boolean held, boolean woken) {
    }

    private static final class Exploration {
        int checked;
        boolean reachedCodexSequence;
        boolean reachedOutOfDateHoldWake;

        void explore(boolean pausedFirst, List<Op> sequence) {
            List<Op> enabled = run(pausedFirst, sequence);
            if (sequence.size() == LONGEST) {
                checked++;
                reachedCodexSequence |= pausedFirst && sequence.equals(CODEX_SEQUENCE);
                reachedOutOfDateHoldWake |= pausedFirst && sequence.subList(0, OUT_OF_DATE_HOLD_PREFIX.size()).equals(OUT_OF_DATE_HOLD_PREFIX);
                return;
            }
            for (Op op : enabled) {
                sequence.add(op);
                explore(pausedFirst, sequence);
                sequence.remove(sequence.size() - 1);
            }
        }

        // Checks each step of sequence against the reference and answers the calls a next step can make
        private static List<Op> run(boolean pausedFirst, List<Op> sequence) {
            PendingPause pause = new PendingPause();
            Reference reference = new Reference();
            if (pausedFirst) {
                pause.set(true);
                reference.change(true);
            }
            Map<Starter, PendingPause.@Nullable Hold> holds = new EnumMap<>(Starter.class);
            Map<Starter, Phase> phases = new EnumMap<>(Map.of(Starter.A, Phase.NEW, Starter.B, Phase.NEW));
            long lastCleared = PendingPause.NOT_PENDING;
            @Nullable Waiter handover = null;
            for (int step = 0; step < sequence.size(); step++) {
                Op op = sequence.get(step);
                Starter starter = op.starter;
                Object actual;
                Object expected;
                switch (op) {
                    case A_HOLD, B_HOLD -> {
                        PendingPause.Hold hold = pause.hold();
                        holds.put(starter, hold);
                        actual = hold != null;
                        expected = reference.hold(starter);
                        phases.put(starter, hold == null ? Phase.DONE : Phase.HELD);
                    }
                    case A_CLEAR, B_CLEAR -> {
                        actual = pause.clearIfHeld(holds.get(starter));
                        expected = reference.clearIfHeld(starter);
                        phases.put(starter, Phase.CLEARED);
                    }
                    case A_RELEASE, B_RELEASE -> {
                        pause.release(requireNonNull(holds.get(starter)));
                        reference.release(starter);
                        actual = null;
                        expected = null;
                        phases.put(starter, Phase.DONE);
                    }
                    case SET_TRUE, SET_FALSE -> {
                        pause.set(op == Op.SET_TRUE);
                        reference.change(op == Op.SET_TRUE);
                        actual = null;
                        expected = null;
                    }
                    case GET_AND_SET_TRUE, GET_AND_SET_FALSE -> {
                        actual = pause.getAndSet(op == Op.GET_AND_SET_TRUE);
                        expected = reference.getAndSet(op == Op.GET_AND_SET_TRUE);
                    }
                    case CLEAR -> {
                        lastCleared = pause.clear();
                        actual = lastCleared != PendingPause.NOT_PENDING;
                        expected = reference.clear();
                    }
                    case RESTORE -> {
                        pause.restore(lastCleared);
                        reference.restore();
                        actual = null;
                        expected = null;
                    }
                    default -> throw new IllegalStateException(op.name());
                }
                wake(pause);
                boolean woken = handover != null && handover.woken;
                if (woken) {
                    handover = null;
                }
                Mono<Void> whileHeld = pause.whileHeld();
                if (whileHeld != null && handover == null) {
                    handover = new Waiter(whileHeld);
                }
                boolean expectedWoken = reference.wake();
                List<Op> done = sequence.subList(0, step + 1);
                assertThat(new Observed(actual, pause.isSet(), pause.get(), whileHeld != null, woken))
                        .as(() -> (pausedFirst ? "paused, then " : "") + done)
                        .isEqualTo(new Observed(expected, reference.isSet(), reference.get(), reference.held(), expectedWoken));
            }
            return enabled(phases);
        }

        private static List<Op> enabled(Map<Starter, Phase> phases) {
            List<Op> enabled = new ArrayList<>();
            for (Op op : Op.values()) {
                Starter starter = op.starter;
                if (starter == null) {
                    enabled.add(op);
                    continue;
                }
                Phase phase = phases.get(starter);
                boolean may = switch (op) {
                    case A_HOLD, B_HOLD -> phase == Phase.NEW;
                    case A_CLEAR, B_CLEAR -> phase == Phase.HELD;
                    case A_RELEASE, B_RELEASE -> phase == Phase.HELD || phase == Phase.CLEARED;
                    default -> false;
                };
                if (may) {
                    enabled.add(op);
                }
            }
            return enabled;
        }
    }

    // The invariant as identities. Every change makes a new pause, a start holds the one it found, and a start's clear
    // removes the pause only while that very one is set now. A restore of the last clear with no change since brings
    // back the pause that clear removed.
    private static final class Reference {
        private static final class Pause {
            final boolean pending;

            Pause(boolean pending) {
                this.pending = pending;
            }
        }

        private Pause current = new Pause(false);
        private final Map<Starter, Pause> holds = new EnumMap<>(Starter.class);
        private final Map<Pause, Pause> restorable = new IdentityHashMap<>();
        private @Nullable Pause lastClear;
        private boolean waiting;

        boolean isSet() {
            return current.pending;
        }

        boolean held() {
            return current.pending && holds.values().stream().anyMatch(held -> held == current);
        }

        boolean get() {
            return current.pending && !held();
        }

        void change(boolean pending) {
            current = new Pause(pending);
        }

        boolean getAndSet(boolean pending) {
            boolean was = get();
            if (was != pending) {
                change(pending);
            }
            return was;
        }

        boolean hold(Starter starter) {
            if (!current.pending) {
                return false;
            }
            holds.put(starter, current);
            return true;
        }

        boolean clearIfHeld(Starter starter) {
            if (!current.pending || holds.get(starter) != current) {
                return false;
            }
            change(false);
            return true;
        }

        void release(Starter starter) {
            holds.remove(starter);
        }

        // Whether a handover waiting since the pause set then was held is woken now, and then whether one waits
        boolean wake() {
            boolean woken = waiting && !held();
            waiting = held();
            return woken;
        }

        boolean clear() {
            if (!current.pending) {
                lastClear = null;
                return false;
            }
            Pause cleared = current;
            change(false);
            restorable.put(current, cleared);
            lastClear = current;
            return true;
        }

        void restore() {
            if (lastClear != null && current == lastClear) {
                current = restorable.get(lastClear);
            }
        }
    }
}
