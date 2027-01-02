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

package org.occurrent.dsl.saga;

import org.jspecify.annotations.Nullable;
import org.occurrent.dsl.saga.flow.FlowState;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

/**
 * The persisted record of one saga instance: its user state {@code S}, its lifecycle status, its pending timers, and the
 * bookkeeping the executor needs to be safe under at-least-once delivery. The envelope is the single source of truth for
 * the instance's timers (there is no separate scheduler), so a timer is exactly a {@link TimerEntry} here, saved together
 * with the state in one compare-and-set write.
 *
 * @param sagaId            the instance id (the saga's correlation id)
 * @param state             the user state {@code S}
 * @param status            whether the instance is active or completed
 * @param version           the optimistic-lock version, incremented on every save except the one that marks a failed
 *                          timer. A fresh instance is saved at version 1.
 * @param timers            the pending timers, by name
 * @param streamWatermarks  the highest stream version folded per stream id, for deduplicating redelivered stream events
 * @param positionWatermark ignored. 0.31.0 to 0.34.0 stored the highest global position folded here, and the saga no
 *                          longer reads it, because a position says nothing about whether an event was already folded.
 *                          A stored value still loads, and the executor writes {@code null}. Deprecated since 0.35.0
 *                          and removed in a later release
 * @param createdAt         when the instance was created
 * @param updatedAt         when the instance last handled an input or recorded a failure, see {@link SagaInstance#updatedAt()}
 * @param completedAt       when the instance completed, or {@code null} while active
 * @param started           whether a start transition has been saved for this instance, which is not the same as
 *                          whether {@code onStart} was ever called. An instance whose very first event failed after
 *                          {@code onStart} had run still saves {@code false}, because the transition it belonged to
 *                          was never saved, so the whole start is retried on a later redelivery. Start detection reads
 *                          this rather than whether a document exists
 * @param failure           the input this instance is failing on, or {@code null} when no failure has been recorded
 *                          for it, which does not mean it is not failing (see {@link SagaInstance#failure()}). Once
 *                          written it outlives a single attempt, and {@code status} says whether the instance was
 *                          quarantined for it
 * @param currentStep       the step a flow saga is waiting in, derived from {@code state} whenever it is present. The
 *                          codec passes the stored value directly, but only with a {@code null} state: that is how
 *                          {@link SagaInstance#currentStep()} is answered from a projected read without loading the
 *                          state at all. Whenever {@code state} is present the constructor re-derives this and ignores
 *                          what was passed, so the two can never disagree.
 * @param streamMarks       what the executor knows about the versions it has applied per stream and event type, beyond the
 *                          highest one in {@code streamWatermarks}. It lets an event that arrives after a higher version
 *                          of the same type, which a feed that reorders can deliver, be told from a redelivery. Empty
 *                          for an instance stored before 0.35.0, which reads as every type of a stream being applied up to
 *                          that stream's watermark
 * @param quarantineSkipCount the {@link SkippedInput#seq()} the next input this quarantined instance skips is recorded
 *                          under, raised by one in the write before each record. Written as 1 by the write that
 *                          quarantines the instance, which records the input it quarantines on at 0, and {@code null} once it is active again, and on an instance
 *                          quarantined by 0.34.0
 * @param <S>               the user state type
 */
public record SagaEnvelope<S extends @Nullable Object>(String sagaId,
                                                       S state,
                                                       SagaStatus status,
                                                       long version,
                                                       List<TimerEntry> timers,
                                                       Map<String, Long> streamWatermarks,
                                                       @Deprecated(since = "0.35.0") @Nullable Long positionWatermark,
                                                       @Nullable Instant createdAt,
                                                       @Nullable Instant updatedAt,
                                                       @Nullable Instant completedAt,
                                                       @Nullable String currentStep,
                                                       boolean started,
                                                       @Nullable SagaFailure failure,
                                                       Map<String, StreamMarks> streamMarks,
                                                       @Nullable Long quarantineSkipCount) implements SagaInstance {

    public SagaEnvelope {
        requireNonNull(sagaId, "sagaId cannot be null");
        requireNonNull(status, "status cannot be null");
        timers = List.copyOf(timers);
        streamWatermarks = Map.copyOf(streamWatermarks);
        streamMarks = Map.copyOf(streamMarks);
        if (state != null) {
            // currentStep duplicates something state already knows, which is the kind of field that drifts. Re-derive it
            // here rather than trusting callers to keep the two aligned: a passed value is honoured only when there is no
            // state to derive from, which is exactly the projected-read case a store needs it for.
            currentStep = state instanceof FlowState<?> flowState ? flowState.currentStep() : null;
        }
    }

    /**
     * What is known of one stream's versions beyond its watermark.
     *
     * @param floor  every version at or below this was applied before the executor started recording versions per
     *               event type, so it is skipped whatever its type
     * @param byType the versions applied per cloud event type
     * @param pending the versions per cloud event type that were handed to the executor and failed, ascending, so still
     *                outstanding. A version in here is applied when it arrives again however far behind the highest
     *                one applied it is, because it is known not to have been applied. Applying it removes it. The
     *                one other way out is for a version below {@code startVersion}, which is removed unapplied once
     *                its event is delivered again or its held record is deleted
     * @param legacyFailed the versions of the stream whose failure record didn't list them as pending, ascending, kept
     *                without their event type. That is a failure recorded before the executor listed failed versions as
     *                pending, and a failure record written without its message because the store couldn't take the
     *                full one, which lists the version as pending only when it is at or below {@code floor}. A stream
     *                version names exactly one event, so the version is enough to recognise it. It is treated like a
     *                pending version and removed when the version is applied. A version is added when its failure record
     *                is replaced by another input's while the marks don't list the version as pending, so it holds the
     *                record an instance kept from before 0.35.0, if any, and one version for every such smaller record
     *                replaced since without its version listed as pending
     * @param pendingSince when each version in {@code pending} or {@code legacyFailed} first failed, by version. The quarantine budget of an input
     *                runs from here, so a failure of one input never moves the clock of another. A pending version
     *                missing from it falls back to the failure record's {@code firstFailedAt} when the record names it,
     *                and otherwise to the moment it fails again
     * @param startVersion the version of the event that started the instance, when that event is of this stream, and
     *                otherwise {@code null}. An event of this stream below it happened before the start and is not
     *                applied, unless it is a start event itself. Also {@code null} for an instance started before 0.35.0,
     *                whose {@code floor} covers those events
     */
    public record StreamMarks(long floor, Map<String, TypeMark> byType, Map<String, List<Long>> pending, List<Long> legacyFailed,
                              Map<Long, Instant> pendingSince, @Nullable Long startVersion) {
        public StreamMarks {
            legacyFailed = List.copyOf(legacyFailed);
            byType = Map.copyOf(byType);
            Map<String, List<Long>> copied = new HashMap<>();
            pending.forEach((type, versions) -> copied.put(type, List.copyOf(versions)));
            pending = Map.copyOf(copied);
            pendingSince = Map.copyOf(pendingSince);
        }

        /** Marks of a stream whose events did not start the instance. */
        public StreamMarks(long floor, Map<String, TypeMark> byType, Map<String, List<Long>> pending, List<Long> legacyFailed,
                           Map<Long, Instant> pendingSince) {
            this(floor, byType, pending, legacyFailed, pendingSince, null);
        }

        /**
         * Marks that know no instant for their pending versions. Each pending version then starts its clock on its next
         * failure, so a store that saves marks this way gives up the quarantine budget of an instance whose failures
         * alternate between two events, which then never reaches it.
         */
        public StreamMarks(long floor, Map<String, TypeMark> byType, Map<String, List<Long>> pending, List<Long> legacyFailed) {
            this(floor, byType, pending, legacyFailed, Map.of());
        }

        /** Marks with no failure recorded before pending existed. */
        public StreamMarks(long floor, Map<String, TypeMark> byType, Map<String, List<Long>> pending) {
            this(floor, byType, pending, List.of());
        }

        /** Marks with nothing outstanding. */
        public StreamMarks(long floor, Map<String, TypeMark> byType) {
            this(floor, byType, Map.of());
        }
    }

    /**
     * The versions of one event type applied from one stream.
     *
     * @param mark    the highest version applied
     * @param applied the versions below {@code mark} that were applied, ascending. A version below {@code mark} that is
     *                not in here and not too far behind it was never applied, so it is applied when it arrives
     * @param horizon the highest version this mark has stopped remembering, under the reorder window in force when it was
     *                recorded. A version at or below it is skipped even if a larger window is configured later, since
     *                the versions between the two windows are no longer in {@code applied}. A release applies a
     *                recorded input at or below it all the same, since a record is kept only for an input no release
     *                has applied
     */
    public record TypeMark(long mark, List<Long> applied, long horizon) {
        public TypeMark {
            applied = List.copyOf(applied);
        }
    }

    /**
     * A pending timer.
     *
     * @param name                    the timer's name
     * @param firesAtEpochMilli       when the timer should fire (epoch millis)
     * @param nextAttemptAtEpochMilli when the timer is due again after a fire of it threw (epoch millis), which is one
     *                                millisecond after the poll that tried it, or {@code null} when no fire of it has
     *                                failed. Arming the timer again for the instant it already fires at keeps this, and
     *                                arming it for any other instant clears it
     */
    public record TimerEntry(String name, long firesAtEpochMilli, @Nullable Long nextAttemptAtEpochMilli) {
        public TimerEntry {
            requireNonNull(name, "name cannot be null");
        }

        /** A timer that no fire has failed for yet. */
        public TimerEntry(String name, long firesAtEpochMilli) {
            this(name, firesAtEpochMilli, null);
        }

        /**
         * When this timer makes its instance due for the poller (epoch millis). That is {@link #firesAtEpochMilli()},
         * or {@link #nextAttemptAtEpochMilli()} when that is later, so an instance whose timer keeps failing comes after
         * the instances that were due when its last attempt was made.
         */
        public long dueAtEpochMilli() {
            return nextAttemptAtEpochMilli == null ? firesAtEpochMilli : Math.max(firesAtEpochMilli, nextAttemptAtEpochMilli);
        }
    }

    /** Whether the instance has completed. */
    @Override
    public boolean isCompleted() {
        return status == SagaStatus.COMPLETED;
    }

    /** Whether the instance is quarantined on an input it could not handle. */
    public boolean isQuarantined() {
        return status == SagaStatus.QUARANTINED;
    }

    /**
     * Whether the instance is quarantined and a release of it is running, which is when its failure record has
     * {@link SagaFailure#releasedAt()} set. The status stays {@link SagaStatus#QUARANTINED} until the release has
     * applied every input it recorded.
     */
    public boolean isReleasing() {
        return isQuarantined() && failure != null && failure.isReleasing();
    }

    /**
     * The id of the quarantine this instance is in, see {@link SagaFailure#quarantineId()}, or {@code null} when it
     * is not quarantined or was quarantined by 0.34.0.
     */
    public @Nullable String quarantineId() {
        return isQuarantined() && failure != null ? failure.quarantineId() : null;
    }

    /**
     * The earliest firing time across all pending timers, or empty when there are none. A failed fire marked on a timer
     * does not change it. The due-timer query goes by {@link #earliestDueAtEpochMilli()} instead.
     */
    public OptionalLong earliestTimerFiresAtEpochMilli() {
        return timers.stream().mapToLong(TimerEntry::firesAtEpochMilli).min();
    }

    /**
     * The earliest {@link TimerEntry#dueAtEpochMilli()} across all pending timers, or empty when there are none. Drives
     * the due-timer query and its order. A timer whose fire threw counts from its next attempt rather than from when it
     * was set to fire.
     */
    public OptionalLong earliestDueAtEpochMilli() {
        return timers.stream().mapToLong(TimerEntry::dueAtEpochMilli).min();
    }

    /**
     * {@inheritDoc}
     * <p>
     * The same instant as {@link #earliestTimerFiresAtEpochMilli()}.
     */
    @Override
    public @Nullable Instant nextTimerAt() {
        OptionalLong earliest = earliestTimerFiresAtEpochMilli();
        return earliest.isPresent() ? Instant.ofEpochMilli(earliest.getAsLong()) : null;
    }

}
