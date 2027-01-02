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

package org.occurrent.dsl.saga.internal;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.saga.*;
import org.occurrent.dsl.saga.SagaEnvelope.StreamMarks;
import org.occurrent.dsl.saga.SagaEnvelope.TimerEntry;
import org.occurrent.dsl.saga.SagaEnvelope.TypeMark;
import org.occurrent.dsl.saga.StoredSagaWithFirstSkippedInputKey.RecordKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;

/**
 * The pure, stack-agnostic decision step of the saga executor: given the current envelope (or {@code null} for a new
 * instance), one input, and its delivery metadata, it decides whether to skip (redelivery, terminal, or an event that
 * cannot start an instance) and otherwise computes the next envelope and the commands to dispatch. It performs no I/O, so
 * a blocking or reactor runner can wrap it identically. The runner owns loading, the compare-and-set save, dispatch, and
 * timer polling.
 * <p>
 * Redelivery is deduplicated from the event's stream version, per stream id. An event without a stream id and a stream
 * version, which Occurrent's own stored events always carry, cannot be deduplicated and is re-folded on redelivery, so a
 * custom event source feeding a saga must carry both extensions for the fold to be redelivery-safe. A global position is
 * never used for this, because events can reach a saga in a different order than their positions.
 */
public final class SagaExecutionSupport {

    private static final Logger log = LoggerFactory.getLogger(SagaExecutionSupport.class);

    private SagaExecutionSupport() {
    }

    /**
     * Whether a failure is this instance's own, rather than a condition of the JVM that this instance happened to be
     * running in when it struck. Both input paths ask this before charging a failure to an instance, so that the answer
     * is one rule rather than two implementations of one rule.
     * <p>
     * Nearly everything is the instance's own, whatever its type. A {@code StackOverflowError} out of a recursive
     * {@code evolve} is the instance's code failing, and so is the {@code NoClassDefFoundError} every later attempt
     * raises once an {@code ExceptionInInitializerError} has left a class the reaction needs unusable. Neither is any
     * less
     * the instance's fault for being an {@code Error}, and neither stops being it on the next delivery.
     * <p>
     * {@link OutOfMemoryError} is the exclusion, and it is the only one. It says the JVM ran out of heap while this
     * instance held the thread, which is a statement about the process rather than about the instance's work, and any
     * other instance running at that moment would have met the same thing. Charging it to whichever instance was
     * unlucky would stop that instance until somebody releases it, over a heap exhaustion it had nothing to do with.
     * <p>
     * The test is on the failure itself and not on its causes. A reaction that catches an {@code OutOfMemoryError} and
     * wraps it has decided the failure is its own, and this takes it at its word.
     * <p>
     * {@code VirtualMachineError} is deliberately not the line. {@code StackOverflowError} is one by hierarchy, and it
     * is both the instance's own fault and among the likelier ways a saga fails, so excluding the supertype would
     * exclude the case this most needs to catch.
     */
    public static boolean isAttributableToTheInstance(Throwable failure) {
        return !(failure instanceof OutOfMemoryError);
    }

    /**
     * How many versions behind the highest one applied of its type a stream event may arrive and still be applied. A feed
     * that reorders a stream's events of one type, such as a broker consumer with more than one message in flight, can
     * deliver version 7 before version 6. 256 covers a prefetch far beyond what such a feed is configured with.
     */
    public static final int DEFAULT_REORDER_WINDOW = 256;

    /** What the executor makes of a stream event, given the versions the instance has already applied. */
    public enum Delivery {
        /** The instance has not applied it, so it is applied. */
        NEW,
        /** The instance has applied it, so it is skipped. */
        REDELIVERY,
        /** Further behind the highest applied version of its type than the window covers, so it is skipped. */
        BEHIND_WINDOW
    }

    /**
     * Delivery metadata used to deduplicate a redelivered event. All fields are {@code null} for a timer input.
     * {@code eventType} is the cloud event type, and it only has to be there when the feed can reorder a stream's events
     * across types. A stream event without one is treated as being of a single type named by the empty string.
     * {@code eventId} and {@code eventSource} are the CloudEvent id and source, which key an input a quarantined instance
     * skips when it has no stream id and stream version, see {@link #skipKey()}.
     */
    public record EventMeta(@Nullable String streamId, @Nullable Long streamVersion, @Nullable Long position, @Nullable String eventType,
                            @Nullable String eventId, @Nullable String eventSource) {
        public static final EventMeta NONE = new EventMeta(null, null, null, null);

        public EventMeta(@Nullable String streamId, @Nullable Long streamVersion, @Nullable Long position, @Nullable String eventType) {
            this(streamId, streamVersion, position, eventType, null, null);
        }

        public EventMeta(@Nullable String streamId, @Nullable Long streamVersion, @Nullable Long position) {
            this(streamId, streamVersion, position, null);
        }

        /**
         * The key a quarantined instance records this input under when it skips it, see
         * {@link SkippedInput#key()}. That is {@link #redeliveryKey()} when there is one, and otherwise a
         * key built from the CloudEvent id and source. {@code null} for a timer input and for an event that has neither.
         */
        public @Nullable String skipKey() {
            String redeliveryKey = redeliveryKey();
            if (redeliveryKey != null) {
                return redeliveryKey;
            }
            return eventId == null || eventSource == null ? null : SkippedInputKey.cloudEventKey(eventId, eventSource);
        }

        /**
         * The string that identifies this input across redeliveries, which is the stream id with its stream version,
         * or {@code null} when the event lacks either. {@code isRedelivery} looks at the same two things, so the rule
         * lives here instead of being written twice.
         * <p>
         * The global position is not part of the key. A subscription model assigns it, and an event can commit at a
         * lower position than one the saga has already folded. An event store that assigns no position at all, one
         * built with {@code withoutStreamPosition()} for instance, still gives every event a stream id and version.
         */
        public @Nullable String redeliveryKey() {
            if (streamId != null && streamVersion != null) {
                return streamId + "@" + streamVersion;
            }
            return null;
        }

        /** Whether {@link #redeliveryKey()} exists, meaning a redelivery of this input can be told from a new one. */
        public boolean carriesRedeliveryKey() {
            return redeliveryKey() != null;
        }
    }

    /**
     * The result of processing one input. When {@link #processed()} is false the input was not applied (it was a
     * redelivery, the instance is terminal or quarantined, or the event cannot start an instance). The executor then
     * dispatches nothing. When there is a {@link #skipToRecord()}, which is a quarantined instance recording the input
     * it skips, it records that as {@link SagaExecutionSupport#skipToRecord} says. Otherwise it dispatches
     * {@link #commands()} in order and then saves {@link #envelope()} with {@code compareAndSave(..., expectedVersion())},
     * after asking a store that implements {@code SagaStateStoreSkippedInputs} whether it can write {@link #envelope()}.
     * When that store can't, the attempt dispatches nothing and the executor records the failure instead.
     * <p>
     * When {@link #held()} is true the input is a non-start event of an instance that has not started, and the executor
     * holds it, with {@link #heldInput} and {@link #holding} in one write under
     * {@code SagaStateStoreSkippedInputs.HOLD_ID}, before the source may acknowledge it. Once the start applies, the
     * executor folds every held input with {@link #replayHeld}.
     */
    public record Outcome<S extends @Nullable Object, C>(boolean processed,
                                                         @Nullable SagaEnvelope<S> envelope,
                                                         List<C> commands,
                                                         long expectedVersion,
                                                         @Nullable SkipToRecord skipToRecord,
                                                         boolean held) {
        static <S extends @Nullable Object, C> Outcome<S, C> skip() {
            return new Outcome<>(false, null, List.of(), 0, null, false);
        }

        static <S extends @Nullable Object, C> Outcome<S, C> skipToRecord(SkipToRecord toRecord) {
            return new Outcome<>(false, null, List.of(), 0, toRecord, false);
        }

        static <S extends @Nullable Object, C> Outcome<S, C> hold() {
            return new Outcome<>(false, null, List.of(), 0, null, true);
        }

        static <S extends @Nullable Object, C> Outcome<S, C> processed(SagaEnvelope<S> envelope, List<C> commands, long expectedVersion) {
            return new Outcome<>(true, envelope, commands, expectedVersion, null, false);
        }
    }

    /**
     * Process one input against {@code current} (or {@code null} for a not-yet-existing instance).
     *
     * @param saga    the saga descriptor
     * @param sagaId  the correlation id of the instance
     * @param current the stored envelope, or {@code null} if none exists yet
     * @param input   the event or timeout to apply
     * @param meta    the event's delivery metadata (use {@link EventMeta#NONE} for a timeout)
     * @param now     the current instant, used to resolve relative timers and stamp timestamps
     */
    public static <E, S extends @Nullable Object, C> Outcome<S, C> process(Saga<E, S, C> saga,
                                                                           String sagaId,
                                                                           @Nullable SagaEnvelope<S> current,
                                                                           SagaInput<E> input,
                                                                           EventMeta meta,
                                                                           Instant now) {
        return process(saga, sagaId, current, input, meta, now, DEFAULT_REORDER_WINDOW);
    }

    /**
     * As {@link #process(Saga, String, SagaEnvelope, SagaInput, EventMeta, Instant)}, with the reorder window the runner
     * is configured with.
     *
     * @param reorderWindow how many versions behind the highest one applied of its type a stream event may arrive and
     *                      still be applied, at least 1
     */
    public static <E, S extends @Nullable Object, C> Outcome<S, C> process(Saga<E, S, C> saga,
                                                                           String sagaId,
                                                                           @Nullable SagaEnvelope<S> current,
                                                                           SagaInput<E> input,
                                                                           EventMeta meta,
                                                                           Instant now,
                                                                           int reorderWindow) {
        return process(saga, sagaId, current, input, meta, now, reorderWindow, false);
    }

    /**
     * As {@link #process(Saga, String, SagaEnvelope, SagaInput, EventMeta, Instant, int)}, deciding what happens to an
     * event that reaches an instance that has not started.
     *
     * @param keepEventsBeforeTheStart true to hold such an event, which comes back {@link Outcome#held()}, and false to
     *                                 skip it, so the event is acknowledged and never applied, as in 0.34.0. A
     *                                 quarantined instance that {@link #recordsSkips} records it either way, and
     *                                 the release replays it after the start
     */
    public static <E, S extends @Nullable Object, C> Outcome<S, C> process(Saga<E, S, C> saga,
                                                                           String sagaId,
                                                                           @Nullable SagaEnvelope<S> current,
                                                                           SagaInput<E> input,
                                                                           EventMeta meta,
                                                                           Instant now,
                                                                           int reorderWindow,
                                                                           boolean keepEventsBeforeTheStart) {
        // Whether a start transition was saved, which is neither "onStart was called" nor "a document exists". An
        // instance whose very first event failed has an envelope holding nothing but that failure. Keying on the
        // document would leave such an instance permanently "already started", so a later redelivery of its start event
        // would skip onStart with nothing anywhere saying so.
        boolean hasStarted = current != null && current.started();
        @Nullable E startEvent = startEventOrNull(saga, hasStarted, input);
        if (!hasStarted && startEvent == null) {
            // A timeout never starts an instance, and an instance that has not started arms none
            if (!(input instanceof SagaInput.Event<E>)) {
                return Outcome.skip();
            }
            // A quarantined instance records it like every input it skips, with keeping on or off. Were it held with
            // keeping on, it would fold ahead of an earlier event recorded while keeping was off
            if (current != null && recordsSkips(current)) {
                return recordingSkip(current, meta, reorderWindow);
            }
            // Held until the start applies, whatever its key and whatever the marks say, since an instance that has not
            // started has applied nothing it could be a redelivery of. With keeping off it is skipped for good, as in
            // 0.34.0
            return keepEventsBeforeTheStart ? Outcome.hold() : Outcome.skip();
        }
        if (current != null && current.isCompleted()) {
            return Outcome.skip();
        }
        if (hasStarted && isOlderThanTheStart(saga, current, input, meta)) {
            // It happened before the start, and a saga reacts to what happens from its start event on. It reaches a
            // started instance when the subscription resumes from an older position, or from a feed that reorders. A
            // failure of it recorded before the start applied is settled here, since no save that applies it ever will.
            return isRecordedAsNotApplied(current, meta)
                    ? Outcome.processed(withoutNotApplied(current, meta.streamId(), meta.streamVersion()), List.of(), current.version())
                    : Outcome.skip();
        }
        if (current != null && current.isQuarantined()) {
            // A quarantined instance is inert. It skips every input addressed to it and its watermarks stay where they are.
            // Advancing one would record an input as handled that the instance never applied, and nothing afterwards can
            // tell that the state has a gap in it. It records the input's key instead, which a release replays.
            return recordingSkip(current, meta, reorderWindow);
        }
        if (current != null && classify(current, meta, reorderWindow) != Delivery.NEW) {
            return Outcome.skip();
        }
        return apply(saga, sagaId, current, input, meta, now, OptionalInt.of(reorderWindow), hasStarted, startEvent);
    }

    // The input applied to the instance, past every reason to skip it.
    private static <E, S extends @Nullable Object, C> Outcome<S, C> apply(Saga<E, S, C> saga, String sagaId, @Nullable SagaEnvelope<S> current,
                                                                          SagaInput<E> input, EventMeta meta, Instant now, OptionalInt reorderWindow,
                                                                          boolean hasStarted, @Nullable E startEvent) {

        boolean starting = !hasStarted;
        S previousState = hasStarted ? current.state() : saga.initialState();
        S nextState = saga.evolve(previousState, input);

        List<SagaEffect<C>> effects = new ArrayList<>();
        if (starting) {
            // A start always arrives as an Event, so its delivery metadata rides on the input. The fall back to
            // metadata-less is only defensive.
            EventMetadata startMetadata = input instanceof SagaInput.Event<E> ev ? ev.metadata() : SagaInput.NO_METADATA;
            effects.addAll(saga.onStart(nextState, startMetadata, startEvent));
        }
        effects.addAll(saga.react(nextState, input));

        // A timer that fires into nothing, neither folding the state nor producing an effect, is almost always a name
        // typo: a StartTimeout armed under one name and its evolveOnTimeout/reactOnTimeout registered under another. The
        // timer is still consumed (below), so the saga stalls silently. Warn rather than change behaviour, so the mistake
        // surfaces in the log instead of as a process that mysteriously never advances.
        if (input instanceof SagaInput.Timeout<E> firedTimer && effects.isEmpty() && Objects.equals(previousState, nextState)) {
            log.warn("Saga '{}' fired timer '{}' but no handler folded its state or produced an effect; the timer is consumed and the instance does not advance. Check that the timer name matches its evolveOnTimeout/reactOnTimeout registration.",
                    sagaId, firedTimer.timeout().timerName());
        }

        List<C> commands = new ArrayList<>();
        Map<String, TimerEntry> timers = new LinkedHashMap<>();
        if (current != null) {
            for (TimerEntry timer : current.timers()) {
                timers.put(timer.name(), timer);
            }
        }
        // A timer is one-shot: firing it consumes it, so a timeout that neither cancels its timer nor completes the
        // instance does not re-fire every poll. Recurrence is explicit, via a StartTimeout effect below (which re-adds it).
        if (input instanceof SagaInput.Timeout<E> firedTimer) {
            timers.remove(firedTimer.timeout().timerName().encode());
        }
        applyEffects(effects, commands, timers, now);

        boolean terminal = saga.isTerminal(nextState);
        if (terminal) {
            timers.clear();
        }

        boolean isNew = current == null;
        long expectedVersion = isNew ? 0 : current.version();
        Instant createdAt = isNew ? now : current.createdAt();
        Map<String, Long> streamWatermarks = isNew ? new LinkedHashMap<>() : new LinkedHashMap<>(current.streamWatermarks());
        Map<String, StreamMarks> streamMarks = isNew ? new LinkedHashMap<>() : new LinkedHashMap<>(current.streamMarks());
        if (meta.streamId() != null && meta.streamVersion() != null) {
            StreamMarks recorded = recorded(streamMarks.get(meta.streamId()), streamWatermarks.get(meta.streamId()), meta, reorderWindow);
            // Saved with the start, so a fold that comes after a crash still knows it once later events moved the other marks
            streamMarks.put(meta.streamId(), starting ? startedAt(recorded, meta.streamVersion()) : recorded);
            streamWatermarks.merge(meta.streamId(), meta.streamVersion(), Math::max);
        }

        SagaEnvelope<S> next = new SagaEnvelope<>(
                sagaId,
                nextState,
                terminal ? SagaStatus.COMPLETED : SagaStatus.ACTIVE,
                expectedVersion + 1,
                List.copyOf(timers.values()),
                streamWatermarks,
                null,
                createdAt,
                now,
                terminal ? now : null,
                // Derived from nextState by the envelope's constructor; nothing sensible to pass here.
                null,
                true,
                failureAfter(current, meta, terminal),
                streamMarks,
                null);
        return Outcome.processed(next, commands, expectedVersion);
    }

    /**
     * What a quarantined instance records for an input it skips, before it has the input's event in hand. The executor
     * completes it into a {@link SkippedInput} with {@link #of(CloudEvent)}.
     *
     * @param seq the {@link SkippedInput#seq()} of the record
     * @param key the {@link SkippedInput#key()} of the record
     */
    public record SkipToRecord(long seq, String key) {
        public SkippedInput of(CloudEvent event) {
            return new SkippedInput(seq, key, event);
        }
    }

    /**
     * The record of {@code event}, a non-start event of an instance that has not started, which the executor holds
     * under {@code SagaStateStoreSkippedInputs.HOLD_ID}. Its key is {@link EventMeta#skipKey()} of {@code meta}, the
     * delivery metadata of {@code event}, so a redelivery of it keeps the record there is. That is the stream id and
     * version when the event has them, so the key alone gives the order the record folds in and the input its failure
     * counts against, and a record whose event no longer decodes is folded and charged in its place. Its {@code seq} is
     * the version of {@code current}, or 0 when the store holds no instance yet. Every hold raises the version, so no
     * two held records share a {@code seq}, and the {@code seq} is the order the instance admitted them in.
     */
    public static <S extends @Nullable Object> SkippedInput heldInput(@Nullable SagaEnvelope<S> current, EventMeta meta, CloudEvent event) {
        return new SkippedInput(current == null ? 0 : current.version(), Objects.requireNonNull(meta.skipKey(), "skipKey"), event);
    }

    /**
     * The instance to save with {@link #heldInput}, in one write with
     * {@code SagaStateStoreSkippedInputs.compareAndSaveSkipped(..., expectedVersion, HOLD_ID, ...)}, expecting the
     * version of {@code current}, or 0 when it is {@code null}. That is {@code current} one version up, or, for an
     * instance the store does not hold, a new one at version 1 with the initial state that has not started, the way a
     * failed first event inserts one. Either way the stream version {@code meta} describes is listed as pending among
     * the versions of its type, with no instant, since nothing failed yet. That is the evidence the held event is not
     * applied, and the save that applies it removes it, whether a fold applies it or a live delivery of the same event
     * does. So the fold skips a record whose version is no longer pending however far the reorder window has moved.
     */
    public static <E, S extends @Nullable Object, C> SagaEnvelope<S> holding(Saga<E, S, C> saga, String sagaId, @Nullable SagaEnvelope<S> current,
                                                                             EventMeta meta, Instant now) {
        SagaEnvelope<S> up = current != null ? oneVersionUp(current)
                : new SagaEnvelope<>(sagaId, saga.initialState(), SagaStatus.ACTIVE, 1, List.of(), Map.of(), null, now, now, null, null,
                false, null, Map.of(), null);
        if (meta.redeliveryKey() == null) {
            return up;
        }
        return new SagaEnvelope<>(up.sagaId(), up.state(), up.status(), up.version(), up.timers(), up.streamWatermarks(), null,
                up.createdAt(), up.updatedAt(), up.completedAt(), up.currentStep(), up.started(), up.failure(),
                withPending(up.streamMarks(), up.streamWatermarks(), meta, Integer.MAX_VALUE, null), up.quarantineSkipCount());
    }

    /**
     * Whether {@code input} is an event that happened before the event that started the instance {@code current}, told by
     * the two being of the same stream with {@code input} at the lower version. Such an event is not applied. A start
     * event that arrives late is not counted as one, and neither is an event of another stream, whose order against the
     * start is not known.
     */
    public static <E, S extends @Nullable Object, C> boolean isOlderThanTheStart(Saga<E, S, C> saga, SagaEnvelope<S> current, SagaInput<E> input, EventMeta meta) {
        return isBelowTheStart(current, meta) && !isStartEvent(saga, input);
    }

    /**
     * Whether {@code meta} describes an event of the stream of the event that started the instance {@code current}, at
     * a lower version than that event.
     */
    public static <S extends @Nullable Object> boolean isBelowTheStart(SagaEnvelope<S> current, EventMeta meta) {
        StreamMarks marks = meta.streamId() == null ? null : current.streamMarks().get(meta.streamId());
        return marks != null && marks.startVersion() != null && meta.streamVersion() != null && meta.streamVersion() < marks.startVersion();
    }

    // The marks of the stream of the event that started the instance, which is at version
    private static StreamMarks startedAt(StreamMarks marks, long version) {
        return new StreamMarks(marks.floor(), marks.byType(), marks.pending(), marks.legacyFailed(), marks.pendingSince(), version);
    }

    // Whether the active instance lists the input meta describes as one that did not apply
    private static <S extends @Nullable Object> boolean isRecordedAsNotApplied(SagaEnvelope<S> current, EventMeta meta) {
        return current.status() == SagaStatus.ACTIVE && (isOutstanding(current.streamMarks().get(meta.streamId()), meta) || namesFailureOf(current, meta));
    }

    // The instance one version up with nothing left that says the version failed or is held. A quarantined instance keeps
    // its failure record, which holds its quarantine id
    private static <S extends @Nullable Object> SagaEnvelope<S> withoutNotApplied(SagaEnvelope<S> current, String streamId, long version) {
        Map<String, StreamMarks> streamMarks = new LinkedHashMap<>(current.streamMarks());
        StreamMarks marks = streamMarks.get(streamId);
        if (marks != null) {
            Map<String, List<Long>> pending = new LinkedHashMap<>();
            marks.pending().forEach((type, versions) -> {
                List<Long> remaining = versions.stream().filter(v -> v != version).toList();
                if (!remaining.isEmpty()) {
                    pending.put(type, remaining);
                }
            });
            Map<Long, Instant> pendingSince = new LinkedHashMap<>(marks.pendingSince());
            pendingSince.remove(version);
            streamMarks.put(streamId, new StreamMarks(marks.floor(), marks.byType(), pending,
                    marks.legacyFailed().stream().filter(v -> v != version).toList(), pendingSince, marks.startVersion()));
        }
        SagaFailure failure = current.failure();
        boolean clears = failure != null && current.status() == SagaStatus.ACTIVE && failure.input().equals(streamId + "@" + version);
        return withBookkeeping(current, current.status(), current.updatedAt(), clears ? null : failure, streamMarks, current.quarantineSkipCount());
    }

    /** Whether {@code input} is an event that starts an instance of {@code saga} that has not started. */
    public static <E, S extends @Nullable Object, C> boolean isStartEvent(Saga<E, S, C> saga, SagaInput<E> input) {
        return startEventOrNull(saga, false, input) != null;
    }

    /**
     * {@code held}, the {@code seq} and {@code key} of an instance's held records, in the order they fold in. That is
     * the order the instance admitted them in, by {@code seq}, with the records of each stream sorted by stream version
     * among the places the records of that stream take in it. A feed that reorders a stream's events then folds them in
     * stream order all the same. The key of a record whose event has a stream id and version names the two, see
     * {@link #heldInput}, so the order needs no event, and a record keyed by its CloudEvent id and source keeps its place.
     */
    public static List<RecordKey> inFoldOrder(List<RecordKey> held) {
        List<RecordKey> admitted = new ArrayList<>(held);
        admitted.sort(Comparator.comparingLong(RecordKey::seq).thenComparing(RecordKey::key));
        Map<String, List<Integer>> placesByStream = new LinkedHashMap<>();
        Map<Integer, Long> versionAt = new HashMap<>();
        for (int place = 0; place < admitted.size(); place++) {
            if (SkippedInputKey.parse(admitted.get(place).key()) instanceof SkippedInputKey.StreamKey(String streamId, long streamVersion)) {
                placesByStream.computeIfAbsent(streamId, stream -> new ArrayList<>()).add(place);
                versionAt.put(place, streamVersion);
            }
        }
        List<RecordKey> ordered = new ArrayList<>(admitted);
        for (List<Integer> places : placesByStream.values()) {
            // Sorted by version, and by admission for two records of the same version, since a sort keeps equal elements in order
            List<Integer> byVersion = new ArrayList<>(places);
            byVersion.sort(Comparator.comparingLong(versionAt::get));
            for (int index = 0; index < places.size(); index++) {
                ordered.set(places.get(index), admitted.get(byVersion.get(index)));
            }
        }
        return List.copyOf(ordered);
    }

    /**
     * Fold {@code record}, an input the active instance {@code current} held before it started, into it. The start has
     * applied, so the record is applied whatever the watermarks say, since a watermark the start raised says nothing
     * about an event that arrived before it. There are two exceptions, see {@link #heldApplied}. One is a record the
     * instance applied already, which an earlier fold of the same record applied when its delete was lost, or a live
     * delivery of its event after the start applied. The other is a record of an event that happened before the start,
     * told by a lower version of the start event's stream. That record, and every record of a completed instance, which skips every
     * input, comes back as an outcome that is not {@link Outcome#processed()}, and the executor deletes it in a write of
     * {@link #withoutRecord}. Save a processed outcome with
     * {@code SagaStateStoreSkippedInputs.compareAndSaveReplayed(..., HOLD_ID, record)}.
     * <p>
     * A releasing instance folds its held records through {@link #replayHeldInRelease} instead, under the same rule.
     *
     * @throws IllegalStateException when {@code current} has not started or is quarantined
     */
    public static <E, S extends @Nullable Object, C> Outcome<S, C> replayHeld(Saga<E, S, C> saga, String sagaId, SagaEnvelope<S> current,
                                                                              SkippedInput record, SagaInput<E> input, EventMeta meta, Instant now,
                                                                              int reorderWindow) {
        if (!current.started() || current.isQuarantined()) {
            throw new IllegalStateException("Saga instance '" + sagaId + "' has not started or is quarantined, so it cannot fold the input '" + record.key() + "' it held.");
        }
        if (current.isCompleted() || heldApplied(current, meta)) {
            return Outcome.skip();
        }
        return apply(saga, sagaId, current, input, meta, now, OptionalInt.of(reorderWindow), true, null);
    }

    /**
     * Whether the instance {@code current} is done with the held input {@code meta} describes, because it applied it or
     * because it never will. The latter is an event of the start event's stream with a lower version than the start
     * event, which happened before the start. Another stream's events have no order to compare with the start, so they
     * are applied. {@link #holding} lists the
     * stream version of a held event as pending, and only the save that applies that version takes it off, so a stream
     * version that is no longer pending was applied, by a fold or by a live delivery, however far the reorder window
     * has moved past it since. An event without a stream id and version leaves no mark, so it counts as not applied.
     * The version is looked up under the event's type, as the marks keep versions per type. A record whose event no
     * longer decodes is known by its key alone, which has no type, so its version is looked up under every type.
     */
    public static <S extends @Nullable Object> boolean heldApplied(SagaEnvelope<S> current, EventMeta meta) {
        if (meta.redeliveryKey() == null) {
            return false;
        }
        if (isBelowTheStart(current, meta)) {
            return true;
        }
        StreamMarks marks = current.streamMarks().get(meta.streamId());
        if (marks == null) {
            return true;
        }
        if (meta.eventType() != null) {
            return !marks.pending().getOrDefault(typeKey(meta), List.of()).contains(meta.streamVersion());
        }
        return marks.pending().values().stream().noneMatch(versions -> versions.contains(meta.streamVersion()));
    }

    /**
     * Whether the active instance {@code current}, which has started, lists a stream version as pending, the mark
     * {@link #holding} leaves for a held event until it applies. A version a failed input left pending answers yes too,
     * so the answer can be yes for an instance that holds nothing, and the executor then reads its held records to find
     * none. A held event without a stream id and version leaves no mark, see {@link #heldApplied}.
     */
    public static <S extends @Nullable Object> boolean mayHoldUnapplied(SagaEnvelope<S> current) {
        if (!current.started() || current.status() != SagaStatus.ACTIVE) {
            return false;
        }
        return current.streamMarks().values().stream().anyMatch(marks -> marks.pending().values().stream().anyMatch(versions -> !versions.isEmpty()));
    }

    private static <S extends @Nullable Object, C> Outcome<S, C> recordingSkip(SagaEnvelope<S> current, EventMeta meta, int reorderWindow) {
        SkipToRecord toRecord = skipToRecord(current, meta, reorderWindow);
        return toRecord == null ? Outcome.skip() : Outcome.skipToRecord(toRecord);
    }

    /**
     * Whether {@code current} is quarantined and records the inputs it skips. An instance 0.34.0 quarantined has no
     * quarantine id to record them under.
     */
    public static <S extends @Nullable Object> boolean recordsSkips(SagaEnvelope<S> current) {
        return current.isQuarantined() && current.quarantineId() != null && current.quarantineSkipCount() != null;
    }

    /**
     * The record the quarantined instance {@code current} writes for the input {@code meta} describes, which it skips,
     * or {@code null} when it records nothing. Its {@code seq} is {@link SagaEnvelope#quarantineSkipCount()}.
     * <p>
     * The executor saves {@link #withSkipCounted(SagaEnvelope)} and this record under
     * {@link SagaEnvelope#quarantineId()} in one write, with
     * {@code SagaStateStoreSkippedInputs.compareAndSaveSkipped(..., current.version(), ...)}. Raising the count takes the
     * {@code seq} for this record and no other. A record of the key that is there already stays, and the new {@code seq}
     * goes unused. A lost write reads the instance again and decides again, so an instance that turned active in between
     * applies the input instead.
     * <p>
     * Nothing is recorded when the instance is not quarantined, was quarantined by 0.34.0 and has no quarantine id or
     * no count, when the input is a timer or an event with no key, when the instance counts the input as applied
     * already.
     */
    public static <S extends @Nullable Object> @Nullable SkipToRecord skipToRecord(SagaEnvelope<S> current, EventMeta meta, int reorderWindow) {
        String key = meta.skipKey();
        Long count = current.quarantineSkipCount();
        if (!recordsSkips(current) || count == null || key == null) {
            return null;
        }
        // An input the instance applied before it was quarantined is skipped as a redelivery anyway, so there is nothing
        // to replay. An instance that has not started has applied nothing
        if (current.started() && classify(current, meta, reorderWindow) != Delivery.NEW) {
            return null;
        }
        return new SkipToRecord(count, key);
    }

    /**
     * The {@link SkippedInput#seq()} of the input an instance is quarantined on, which comes before every other record
     * of the quarantine.
     */
    private static final long QUARANTINING_INPUT_SEQ = 0;

    /**
     * The record of the input a write quarantines the instance on, from the {@code event} that failed. Save it with
     * {@code quarantined}, the envelope {@link #onFailure} gives for that write, with
     * {@code SagaStateStoreSkippedInputs.compareAndSaveSkipped(..., quarantineId, ...)}, in one write. The record is the
     * first of the quarantine, so a release replays the input first, and the skip count of {@code quarantined} is the
     * one after it.
     *
     * @throws IllegalStateException when {@code quarantined} is not quarantined by a failure that has a quarantine id
     */
    public static <S extends @Nullable Object> SkippedInput quarantiningInput(SagaEnvelope<S> quarantined, CloudEvent event) {
        SagaFailure failure = quarantined.failure();
        if (!quarantined.isQuarantined() || failure == null || quarantined.quarantineId() == null) {
            throw new IllegalStateException("Saga instance '" + quarantined.sagaId() + "' is not quarantined by a failure, so it has no input it was quarantined on.");
        }
        return new SkippedInput(QUARANTINING_INPUT_SEQ, failure.input(), event);
    }

    /**
     * The quarantined instance {@code current} one version up with its {@link SagaEnvelope#quarantineSkipCount()}
     * raised by one, and nothing else changed, so the watermarks and the stream marks stay where they are.
     */
    public static <S extends @Nullable Object> SagaEnvelope<S> withSkipCounted(SagaEnvelope<S> current) {
        long count = Objects.requireNonNull(current.quarantineSkipCount(), "quarantineSkipCount");
        return withBookkeeping(current, current.status(), current.updatedAt(), current.failure(), current.streamMarks(), count + 1);
    }

    /**
     * The instance {@code current} one version up, to save when the record {@code key} is deleted without being applied,
     * so the delete expects the version that was read. A record of an event older than the start also goes from the
     * versions {@link #holding} or a failure listed as not applied, since no save that applies it ever takes it off.
     */
    public static <S extends @Nullable Object> SagaEnvelope<S> withoutRecord(SagaEnvelope<S> current, String key) {
        SkippedInputKey parsed;
        try {
            parsed = SkippedInputKey.parse(key);
        } catch (IllegalArgumentException notAKeyTheSagaWrote) {
            return oneVersionUp(current);
        }
        return parsed instanceof SkippedInputKey.StreamKey(String streamId, long streamVersion)
               && isBelowTheStart(current, new EventMeta(streamId, streamVersion, null, null))
                ? withoutNotApplied(current, streamId, streamVersion)
                : oneVersionUp(current);
    }

    /** The instance {@code current} one version up and nothing else changed. */
    public static <S extends @Nullable Object> SagaEnvelope<S> oneVersionUp(SagaEnvelope<S> current) {
        return withBookkeeping(current, current.status(), current.updatedAt(), current.failure(), current.streamMarks(), current.quarantineSkipCount());
    }

    /**
     * The quarantined instance {@code current} with a release started, or {@code null} when a release of it is running
     * already, which the caller then goes on with. Save it with
     * {@code SagaStateStore.compareAndSaveWithoutState(..., current.version())}. It writes no record, since the input
     * the instance was quarantined on has the first record of the quarantine already.
     * <p>
     * The write sets {@link SagaFailure#releasedAt()} to {@code now}. It restarts the
     * quarantine budget of the input the instance was quarantined on at {@code now}, on the failure record and on that
     * input's pending entry, so a release that fails on it again gets a full budget.
     *
     * @throws IllegalStateException when the instance is not quarantined, or was quarantined by 0.34.0 and has no
     *                               quarantine id
     */
    public static <S extends @Nullable Object> @Nullable SagaEnvelope<S> startRelease(SagaEnvelope<S> current, Instant now) {
        if (!current.isQuarantined()) {
            throw new IllegalStateException("Saga instance '" + current.sagaId() + "' is " + current.status() + ", not QUARANTINED, so there is nothing to release.");
        }
        SagaFailure failure = current.failure();
        String quarantineId = current.quarantineId();
        if (failure == null || quarantineId == null) {
            throw cannotRelease(current, "it was quarantined by 0.34.0, which recorded none of the inputs it skipped");
        }
        if (failure.isReleasing()) {
            return null;
        }
        SagaFailure releasing = new SagaFailure(failure.input(), failure.position(), now, failure.failureType(), failure.failureMessage(), now, quarantineId);
        Map<String, StreamMarks> streamMarks = new LinkedHashMap<>(current.streamMarks());
        if (SkippedInputKey.parse(failure.input()) instanceof SkippedInputKey.StreamKey(String streamId, long streamVersion)) {
            StreamMarks marks = streamMarks.get(streamId);
            if (marks != null && marks.pendingSince().containsKey(streamVersion)) {
                Map<Long, Instant> pendingSince = new LinkedHashMap<>(marks.pendingSince());
                pendingSince.put(streamVersion, now);
                streamMarks.put(streamId, new StreamMarks(marks.floor(), marks.byType(), marks.pending(), marks.legacyFailed(), pendingSince, marks.startVersion()));
            }
        }
        return withBookkeeping(current, SagaStatus.QUARANTINED, now, releasing, streamMarks, current.quarantineSkipCount());
    }

    /**
     * {@link #startRelease} with the marks trimmed to {@code reorderWindow}, the way a quarantine again during a release
     * trims them. A release writes it when the store cannot write the start with every mark kept, and replays from it
     * what a further release would replay after that quarantine again, see {@link #appliedAfterReleasingAgain}.
     *
     * @throws IllegalStateException as {@link #startRelease} does
     */
    public static <S extends @Nullable Object> @Nullable SagaEnvelope<S> startReleaseTrimmed(SagaEnvelope<S> current, Instant now, int reorderWindow) {
        SagaEnvelope<S> releasing = startRelease(current, now);
        if (releasing == null) {
            return null;
        }
        return new SagaEnvelope<>(releasing.sagaId(), releasing.state(), releasing.status(), releasing.version(), releasing.timers(),
                releasing.streamWatermarks(), releasing.positionWatermark(), releasing.createdAt(), releasing.updatedAt(), releasing.completedAt(),
                releasing.currentStep(), releasing.started(), releasing.failure(), withinWindow(releasing.streamMarks(), reorderWindow),
                releasing.quarantineSkipCount());
    }

    /**
     * Why an instance cannot be released, with the way out that is left.
     */
    public static <S extends @Nullable Object> IllegalStateException cannotRelease(SagaEnvelope<S> current, String because) {
        return new IllegalStateException("Saga instance '" + current.sagaId() + "' cannot be released, because " + because + ". "
                                         + "Delete the instance with SagaStateStore.delete(\"" + current.sagaId() + "\"), which throws its state away.");
    }

    /**
     * Apply {@code record}, the first record of a releasing instance, with the quarantined skip bypassed for that one
     * input. {@code input} and {@code meta} describe the event the record holds, so the input is deduplicated by its
     * stream marks like any other, and a record of an input the instance applied already is recognised. An event
     * without a stream id and stream version has no marks to be recognised by, and is applied as it would have been
     * live.
     * <p>
     * It applies the input through the same steps as {@link #process}. The instance stays {@link SagaStatus#QUARANTINED}
     * and keeps its failure record, with {@link SagaFailure#releasedAt()}. The executor deletes the record in the write
     * that applies it. An input that completes the instance ends the release with it.
     * <p>
     * The release reads and writes the marks with no reorder window, so every version it applies stays in them until the
     * release ends, also one at or below the horizon of its type. With the configured window, an earlier record that
     * raised the mark of its type would put a later record of that type behind the window, and the release would skip it.
     * Every write that ends a release trims the marks to {@code reorderWindow}: the one that releases the instance, see
     * {@link #withReleased}, an input that completes it, and a quarantine again, see {@link #onReleaseFailure}.
     * <p>
     * A record is written only while its input is new, and the write that applies a record's input is a compare-and-set
     * on the version the release read the instance at. So a record whose input the marks show as applied names an input
     * the instance applied, through another record of the same input, through a replay whose delete a crash prevented, or
     * through another release of the same instance. A record behind the window names an input no release applied, since
     * only the write that ends a release trims the marks, and a release that ended on a record had applied and deleted
     * every record before it. So such a record is applied, and the version stays among the applied ones until the
     * release ends.
     * <p>
     * A record whose input the marks show as applied comes back as an outcome that is not {@link Outcome#processed()}
     * and has no envelope, and the executor deletes the record in a write of {@link #withoutRecord}. So
     * does a record of an event older than the start, see {@link #isOlderThanTheStart}. A record that is not
     * a start event of an instance that never started comes back {@link Outcome#held()}, and the executor holds it under
     * {@code SagaStateStoreSkippedInputs.HOLD_ID} before it deletes the record, so the input folds once the start
     * applies. A releasing instance that has started folds the records it held the same way, with
     * {@code compareAndSaveReplayed(..., HOLD_ID, record)}.
     *
     * @throws IllegalStateException when the instance is not releasing
     */
    public static <E, S extends @Nullable Object, C> Outcome<S, C> replay(Saga<E, S, C> saga, String sagaId, SagaEnvelope<S> current,
                                                                          SkippedInput record, SagaInput<E> input, EventMeta meta, Instant now,
                                                                          int reorderWindow) {
        if (!current.isReleasing()) {
            throw new IllegalStateException("Saga instance '" + sagaId + "' is not releasing, so it cannot replay '" + record.key() + "'.");
        }
        boolean hasStarted = current.started();
        @Nullable E startEvent = startEventOrNull(saga, hasStarted, input);
        if (!hasStarted && startEvent == null) {
            return Outcome.hold();
        }
        if (classify(current, meta, NO_REORDER_WINDOW) == Delivery.REDELIVERY || hasStarted && isOlderThanTheStart(saga, current, input, meta)) {
            return Outcome.skip();
        }
        Outcome<S, C> applied = apply(saga, sagaId, current, input, meta, now, NO_REORDER_WINDOW, hasStarted, startEvent);
        SagaEnvelope<S> next = Objects.requireNonNull(applied.envelope());
        if (next.isCompleted()) {
            SagaEnvelope<S> completed = new SagaEnvelope<>(next.sagaId(), next.state(), next.status(), next.version(), next.timers(),
                    next.streamWatermarks(), next.positionWatermark(), next.createdAt(), next.updatedAt(), next.completedAt(), next.currentStep(),
                    next.started(), next.failure(), withinWindow(next.streamMarks(), reorderWindow), next.quarantineSkipCount());
            return Outcome.processed(completed, applied.commands(), applied.expectedVersion());
        }
        SagaEnvelope<S> releasing = new SagaEnvelope<>(next.sagaId(), next.state(), SagaStatus.QUARANTINED, next.version(), next.timers(),
                next.streamWatermarks(), null, next.createdAt(), next.updatedAt(), next.completedAt(), next.currentStep(), next.started(),
                current.failure(), next.streamMarks(), current.quarantineSkipCount());
        return Outcome.processed(releasing, applied.commands(), applied.expectedVersion());
    }

    /**
     * As {@link #replay}, for {@code record}, an input the releasing instance {@code current} held before it started.
     * A record {@link #heldApplied} counts as applied comes back as an outcome that is not {@link Outcome#processed()},
     * even when the marks trimmed its version before the instance was quarantined, which {@link #replay} would apply
     * again.
     *
     * @throws IllegalStateException when the instance is not releasing
     */
    public static <E, S extends @Nullable Object, C> Outcome<S, C> replayHeldInRelease(Saga<E, S, C> saga, String sagaId, SagaEnvelope<S> current,
                                                                                       SkippedInput record, SagaInput<E> input, EventMeta meta, Instant now,
                                                                                       int reorderWindow) {
        if (current.isReleasing() && heldApplied(current, meta)) {
            return Outcome.skip();
        }
        return replay(saga, sagaId, current, record, input, meta, now, reorderWindow);
    }

    /**
     * The releasing instance {@code current} released, {@link SagaStatus#ACTIVE} with no failure record, no quarantine
     * id and no skip count. Save it with
     * {@code SagaStateStoreSkippedInputs.compareAndSaveQuarantineEnded(..., current.version(), ...)}, and only when
     * the {@code SagaStateStoreSkippedInputs.findWithFirstSkippedInput} or {@code findWithFirstSkippedInputKey} that
     * returned {@code current} returned no record with it. The state is left out of that write, so {@code current} can
     * be decoded without it. A skip records its input in a write that raises the version, so a skip recorded after that read makes
     * this write lose, and the release reads again.
     * <p>
     * The released instance keeps no more applied versions per stream and event type than {@code reorderWindow}, as
     * after a live write, since the release kept every version it applied.
     *
     * @throws IllegalStateException when the instance is not releasing
     */
    public static <S extends @Nullable Object> SagaEnvelope<S> withReleased(SagaEnvelope<S> current, Instant now, int reorderWindow) {
        if (!current.isReleasing()) {
            throw new IllegalStateException("Saga instance '" + current.sagaId() + "' is not releasing.");
        }
        return withBookkeeping(current, SagaStatus.ACTIVE, now, null, withinWindow(current.streamMarks(), reorderWindow), null);
    }

    // The marks with no more applied versions than reorderWindow keeps, the way a live write trims them. A release
    // keeps every version it applies until it ends, see replay(..)
    private static Map<String, StreamMarks> withinWindow(Map<String, StreamMarks> streamMarks, int reorderWindow) {
        Map<String, StreamMarks> trimmed = new LinkedHashMap<>();
        streamMarks.forEach((streamId, marks) -> {
            Map<String, TypeMark> byType = new LinkedHashMap<>();
            marks.byType().forEach((type, typeMark) -> {
                long horizon = horizon(typeMark.horizon(), typeMark.mark(), OptionalInt.of(reorderWindow));
                byType.put(type, new TypeMark(typeMark.mark(), typeMark.applied().stream().filter(version -> version > horizon).toList(), horizon));
            });
            trimmed.put(streamId, new StreamMarks(marks.floor(), byType, marks.pending(), marks.legacyFailed(), marks.pendingSince(), marks.startVersion()));
        });
        return trimmed;
    }

    /**
     * Whether {@code after}, read when a write computed from {@code before} lost its compare-and-set, differs from
     * {@code before} only by inputs the instance skipped and recorded in between. That is a higher version with every
     * other compared field equal. {@link SagaEnvelope#quarantineSkipCount()} isn't compared, since a skip raises it,
     * and neither are the saga id, the current step and the deprecated position watermark. A release then writes
     * what it computed again on top of {@code after}, see {@link #rebased}, rather than applying the input a second time.
     * The state is compared with {@code equals}, so a state type without one never matches, and the input is applied
     * again and its reaction dispatched again, as any lost write is.
     */
    public static <S extends @Nullable Object> boolean differsOnlyByRecordedSkips(SagaEnvelope<S> before, SagaEnvelope<S> after) {
        return after.version() > before.version()
               && Objects.equals(before.state(), after.state())
               && before.status() == after.status()
               && before.timers().equals(after.timers())
               && before.streamWatermarks().equals(after.streamWatermarks())
               && before.streamMarks().equals(after.streamMarks())
               && Objects.equals(before.createdAt(), after.createdAt())
               && Objects.equals(before.updatedAt(), after.updatedAt())
               && Objects.equals(before.completedAt(), after.completedAt())
               && before.started() == after.started()
               && Objects.equals(before.failure(), after.failure());
    }

    /**
     * {@code computed}, which a release computed from an instance that has since only recorded skipped inputs, moved on
     * top of {@code after}. One version above it, and with its skip count while the instance stays quarantined. Save it
     * the way {@code computed} was saved, expecting {@code after.version()}.
     */
    public static <S extends @Nullable Object> SagaEnvelope<S> rebased(SagaEnvelope<S> computed, SagaEnvelope<S> after) {
        return new SagaEnvelope<>(computed.sagaId(), computed.state(), computed.status(), after.version() + 1, computed.timers(),
                computed.streamWatermarks(), null, computed.createdAt(), computed.updatedAt(), computed.completedAt(), computed.currentStep(),
                computed.started(), computed.failure(), computed.streamMarks(),
                computed.isQuarantined() ? after.quarantineSkipCount() : computed.quarantineSkipCount());
    }

    /**
     * What to write when the record {@code key} a release was applying failed, or {@code null} when nothing needs writing
     * and the release simply stops for now. Save it with {@code compareAndSaveWithoutState(..., expectedVersion())}. The
     * caller checks that {@code key} is still the first record of the instance, or, for a record the instance held
     * before it started, that the instance still holds it.
     * <p>
     * The failure is recorded the way {@link #onFailure} records one, measured from when the input first failed, except
     * that the instance stays {@link SagaStatus#QUARANTINED} and releasing. When the input's budget has run out, the
     * instance is quarantined on it again, with the same quarantine id. The input becomes the failure record's input,
     * {@link SagaFailure#releasedAt()} is cleared, and the record stays, so a later release replays the input first and
     * then the records after it.
     * <p>
     * An event with no stream id and stream version, which a quarantined instance records only under
     * {@link org.occurrent.dsl.saga.RedeliveryDetection#BEST_EFFORT}, is counted under its record's key, built from its
     * CloudEvent id and source. The stream marks cannot hold it, so its clock is the failure record's alone, and the
     * stream marks stay as they are. Its budget runs out like any other input's.
     */
    public static <S extends @Nullable Object> @Nullable FailureRecord<S> onReleaseFailure(SagaEnvelope<S> current, EventMeta meta,
                                                                                           Throwable failure, Instant now,
                                                                                           Duration quarantineAfter, int reorderWindow) {
        return onReleaseFailure(current, meta, failure, now, quarantineAfter, reorderWindow, false);
    }

    /**
     * What to write when the store cannot write the instance a release computed for the record {@code meta} names, or
     * {@code null} when the instance applied that record's input already, and the release deletes the record as it would
     * anyway. Save it with {@code compareAndSaveWithoutState(..., expectedVersion())}.
     * <p>
     * The instance is quarantined again on the record, as {@link #onReleaseFailure} quarantines it when the input's
     * budget has run out, whatever the budget, so quarantine turned off does not change it. The marks are trimmed to
     * {@code reorderWindow}, the record and the ones after it stay, and a further release goes on from that record.
     * {@code reason} says why in the failure record.
     */
    public static <S extends @Nullable Object> @Nullable FailureRecord<S> onReleaseTooLarge(SagaEnvelope<S> current, EventMeta meta,
                                                                                            Throwable reason, Instant now, int reorderWindow) {
        return onReleaseFailure(current, meta, reason, now, Duration.ZERO, reorderWindow, true);
    }

    /**
     * The smallest write that stops a release on the record {@code meta} names, for when the store cannot write what
     * {@link #onReleaseTooLarge} returns either, or {@code null} when that returns {@code null}. Save it with
     * {@code compareAndSaveWithoutState(..., expectedVersion())}.
     * <p>
     * The instance is quarantined again on the record as {@code onReleaseTooLarge} quarantines it, with the marks
     * trimmed to {@code reorderWindow}, but the marks get no pending entry for the record and the failure record holds
     * no message. A further release does not need either. The marks show the input of every record as not applied from
     * the write that records it on, the write that quarantines the instance included, see {@link #onFailureBare}, and
     * only applying the input changes that, so a further release applies the record, see {@link #replay}. Leaving
     * both out is the only difference between the two writes.
     */
    public static <S extends @Nullable Object> @Nullable FailureRecord<S> onReleaseTooLargeBare(SagaEnvelope<S> current, EventMeta meta,
                                                                                                Throwable reason, Instant now, int reorderWindow) {
        FailureRecord<S> full = onReleaseTooLarge(current, meta, reason, now, reorderWindow);
        if (full == null) {
            return null;
        }
        SagaFailure stoppedOn = Objects.requireNonNull(full.envelope().failure());
        SagaFailure record = new SagaFailure(stoppedOn.input(), stoppedOn.position(), stoppedOn.firstFailedAt(), stoppedOn.failureType(), null,
                null, stoppedOn.quarantineId());
        return new FailureRecord<>(requarantined(current, now, record, current.streamMarks(), reorderWindow), current.version(), true);
    }

    /**
     * The smallest write that records the failure of the input {@code meta} names, for when the store cannot write
     * {@code full}, which {@link #onFailure} returned for {@code current}, or {@code null} when no smaller write records
     * anything. Save it the way {@code full} is saved.
     * <p>
     * The failure record holds no message. The stream marks get no pending entry for the input when it is above the
     * floor of its stream, or when they list it already, so the input's clock is then on the failure record alone, as
     * it is for an input with no stream. A release ignores the failure record and applies such an input, because the
     * marks don't show it as applied, see {@link #replay}. An input at or below the floor that the marks don't list keeps
     * its pending entry, since without it a release would take the input for one the instance applied before the
     * floor and delete its record unapplied. Then the message is the only difference between the two writes.
     * <p>
     * When {@code full} only lists an input the failure record names already as pending, nothing is left to write, and
     * this returns {@code null}. A write that quarantines the instance still quarantines it.
     */
    public static <S extends @Nullable Object> @Nullable FailureRecord<S> onFailureBare(@Nullable SagaEnvelope<S> current, EventMeta meta, FailureRecord<S> full) {
        SagaEnvelope<S> written = full.envelope();
        SagaFailure failure = written.failure();
        if (failure == null || current != null && failure.equals(current.failure())) {
            return null;
        }
        SagaFailure bare = new SagaFailure(failure.input(), failure.position(), failure.firstFailedAt(), failure.failureType(), null,
                failure.releasedAt(), failure.quarantineId());
        // As withFailure builds them, without the pending entry
        Map<String, StreamMarks> streamMarks = current == null ? Map.of()
                : withReplacedFailure(current.streamMarks(), current.streamWatermarks(), currentFailure(current), meta);
        // Except for an input at or below the floor of its stream that the marks do not list already. A release ignores
        // the failure record, so without the entry it would take the input for one the instance applied and delete its
        // record unapplied, see classify
        if (current != null && isAtOrBelowFloor(current, meta) && !isOutstanding(streamMarks.get(meta.streamId()), meta)) {
            streamMarks = written.streamMarks();
        }
        return new FailureRecord<>(new SagaEnvelope<>(written.sagaId(), written.state(), written.status(), written.version(), written.timers(),
                written.streamWatermarks(), written.positionWatermark(), written.createdAt(), written.updatedAt(), written.completedAt(),
                written.currentStep(), written.started(), bare, streamMarks, written.quarantineSkipCount()), full.expectedVersion(), full.quarantined());
    }

    /**
     * The instance a further release would write for the record {@code meta} names, once {@code requarantined}, which
     * {@link #onReleaseTooLarge} returned for it, is released again at {@code now}. That is {@code applied}, which the
     * release computed for the record, with the trimmed marks and the failure record the further release starts from,
     * and the record's version applied to those marks. Its version is {@code applied}'s, lower than the further release
     * writes, which takes the same bytes. When the store cannot write this either, no further release gets past the
     * record.
     */
    public static <S extends @Nullable Object> SagaEnvelope<S> appliedAfterReleasingAgain(SagaEnvelope<S> applied, SagaEnvelope<S> requarantined,
                                                                                          EventMeta meta, Instant now, int reorderWindow) {
        SagaEnvelope<S> releasing = Objects.requireNonNull(startRelease(requarantined, now));
        Map<String, StreamMarks> streamMarks = new LinkedHashMap<>(releasing.streamMarks());
        if (meta.streamId() != null && meta.streamVersion() != null) {
            streamMarks.put(meta.streamId(), recorded(streamMarks.get(meta.streamId()), releasing.streamWatermarks().get(meta.streamId()), meta, NO_REORDER_WINDOW));
        }
        // As replay(..) builds it, which trims the marks of an input that completes the instance and keeps the failure
        // record of one that does not
        boolean completed = applied.isCompleted();
        return new SagaEnvelope<>(applied.sagaId(), applied.state(), applied.status(), applied.version(), applied.timers(),
                applied.streamWatermarks(), null, applied.createdAt(), applied.updatedAt(), applied.completedAt(), applied.currentStep(),
                applied.started(), completed ? applied.failure() : releasing.failure(),
                completed ? withinWindow(streamMarks, reorderWindow) : streamMarks,
                completed ? applied.quarantineSkipCount() : releasing.quarantineSkipCount());
    }

    private static <S extends @Nullable Object> @Nullable FailureRecord<S> onReleaseFailure(SagaEnvelope<S> current, EventMeta meta,
                                                                                            Throwable failure, Instant now,
                                                                                            Duration quarantineAfter, int reorderWindow,
                                                                                            boolean tooLarge) {
        String input = meta.skipKey();
        if (input == null) {
            return null;
        }
        SagaFailure existing = current.failure();
        if (!current.isReleasing() || existing == null) {
            return null;
        }
        boolean streamKeyed = meta.redeliveryKey() != null;
        // As replay(..) reads the marks, since an input behind the window was never applied and its failure counts
        if (streamKeyed && classify(current, meta, NO_REORDER_WINDOW) == Delivery.REDELIVERY) {
            // Another writer applied it in between, so there is no failure left to record
            return null;
        }
        Instant failingSince = failingSince(current, meta, now);
        boolean budgetUsedUp = tooLarge || Duration.between(failingSince, now).compareTo(quarantineAfter) >= 0;
        // An input with no stream has its clock on the record alone, so the record naming it is enough
        if (!budgetUsedUp && existing.input().equals(input) && (!streamKeyed || isPending(current.streamMarks().get(meta.streamId()), meta))) {
            return null;
        }
        // The record named an input the release has applied by now, since a release applies its records in order. So
        // unlike onFailure nothing of the replaced record is kept on the stream marks, which would make an applied input
        // outstanding again
        Map<String, StreamMarks> streamMarks = streamKeyed
                ? withPending(current.streamMarks(), current.streamWatermarks(), meta, reorderWindow, failingSince)
                : current.streamMarks();
        if (budgetUsedUp) {
            SagaFailure record = new SagaFailure(input, meta.position(), failingSince, failure.getClass().getName(), shortened(failure.getMessage()),
                    null, existing.quarantineId());
            return new FailureRecord<>(requarantined(current, now, record, streamMarks, reorderWindow), current.version(), true);
        }
        SagaFailure record = new SagaFailure(input, meta.position(), failingSince, failure.getClass().getName(), shortened(failure.getMessage()),
                existing.releasedAt(), existing.quarantineId());
        return new FailureRecord<>(withBookkeeping(current, SagaStatus.QUARANTINED, now, record, streamMarks, current.quarantineSkipCount()),
                current.version(), false);
    }

    // Quarantined again during a release, under the same quarantine id. The skip count stays, since the records after
    // the failing one stay. SagaCodec refuses to read a releasing instance without one, so 0 is only ever taken for
    // an envelope built in code. The marks are trimmed to the window, as the write that releases the instance trims
    // them. A record that stays names an input no release applied, and the next release applies one behind the
    // window, see replay(..)
    private static <S extends @Nullable Object> SagaEnvelope<S> requarantined(SagaEnvelope<S> current, Instant now, SagaFailure record,
                                                                             Map<String, StreamMarks> streamMarks, int reorderWindow) {
        Long count = current.quarantineSkipCount();
        return withBookkeeping(current, SagaStatus.QUARANTINED, now, record, withinWindow(streamMarks, reorderWindow), count == null ? 0L : count);
    }

    // No reorder window, so the marks forget no version however far apart two versions are, see replay(..)
    private static final OptionalInt NO_REORDER_WINDOW = OptionalInt.empty();

    // The instance one version up with its status, failure record and quarantine bookkeeping replaced. The state,
    // timers and watermarks stay as they are, and the position watermark is dropped, as everywhere else.
    private static <S extends @Nullable Object> SagaEnvelope<S> withBookkeeping(SagaEnvelope<S> current, SagaStatus status, @Nullable Instant updatedAt,
                                                                               @Nullable SagaFailure failure, Map<String, StreamMarks> streamMarks,
                                                                               @Nullable Long quarantineSkipCount) {
        return new SagaEnvelope<>(current.sagaId(), current.state(), status, current.version() + 1, current.timers(),
                current.streamWatermarks(), null, current.createdAt(), updatedAt, current.completedAt(), current.currentStep(),
                current.started(), failure, streamMarks, quarantineSkipCount);
    }

    /**
     * What to write when an input has failed. {@link #envelope()} holds the failure record to save with
     * {@code compareAndSaveWithoutState(..., expectedVersion())}, and {@link #quarantined()} says whether the budget has
     * now elapsed, meaning the record quarantines the instance if the executor goes on to write it. What the executor
     * checks before writing it is listed on {@link org.occurrent.dsl.saga.SagaStatus#QUARANTINED}.
     * <p>
     * Without the state, and not {@code compareAndSave}, because the envelope this carries came from a read that did not
     * decode the state, so saving it whole would erase the state of the instance this record is about.
     */
    public record FailureRecord<S extends @Nullable Object>(SagaEnvelope<S> envelope, long expectedVersion, boolean quarantined) {
    }

    /**
     * Decide what a failed input costs the instance, or {@code null} when it costs it nothing and the exception should
     * simply propagate the way it always has.
     * <p>
     * A failure on an instance with no record produces one, naming the input and when it first failed. A later failure
     * of the input the record already names compares the elapsed time against {@code quarantineAfter} and writes nothing
     * while it is under it and listed pending, so a retry loop hammering one input costs one store write rather than one
     * per attempt. A failure of a different input
     * does write, because the record has to name the input the instance is failing on now, so an instance where two
     * inputs fail in turn writes once per delivery. That is what it cost before this rule too. Past the budget the
     * record quarantines the instance on the input whose failure found the budget used up, if the executor writes it.
     * <p>
     * The elapsed time runs from when the input now failing first failed. That is the instant its pending entry holds,
     * else the record's {@code firstFailedAt} when the record names it, else now. A different input failing rewrites the
     * record to name that input with that input's own instant, so an input parked long ago and replayed today never
     * spends a budget another input started. An instance where two inputs fail in turn still reaches its budget,
     * because each one keeps its own instant on its pending entry, and the clock of neither goes back to zero.
     * <p>
     * "The same input" is {@link EventMeta#redeliveryKey()}, not the global position, so an event from a store that
     * assigns no position is recorded and quarantined like any other. An input carrying no key, which includes one that
     * carries only a position, is refused here, because a record naming it could never be matched against the input
     * that wrote it.
     * <p>
     * A stored record whose input is a position key, written by 0.31.0 to 0.34.0, is treated as no record at all. No
     * input has that key any more, so keeping it would only let an unrelated failure find a budget that ran out long ago.
     * <p>
     * A successful input clears the record only when it is the input the record names. Any other one leaves it alone,
     * including {@code firstFailedAt}, because a saga re-arms its timers explicitly and a timer firing more often than
     * the budget would otherwise put the clock back to zero forever.
     * <p>
     * The budget is wall-clock rather than an attempt count because the retry loop is not always Occurrent's. On the
     * MongoDB subscription models it is a {@code RetryStrategy} the user can replace, and behind a broker source it is
     * the broker's own redelivery. Those run at unrelated rates, so a count means a different amount of time on each
     * while five minutes means five minutes on both. It also follows that a transport which never re-offers a failing
     * input can never reach the budget, and such a saga keeps the behaviour it has always had.
     *
     * @param saga            the saga descriptor, needed for its initial state when the failing input is the one that
     *                        would have created the instance
     * @param sagaId          the correlation id of the instance
     * @param current         the stored envelope, or {@code null} when the failing input would have created it
     * @param meta            the failing event's delivery metadata, which has to carry a redelivery key
     * @param failure         what the saga, or its dispatcher, threw
     * @param now             the current instant
     * @param quarantineAfter how long an input may keep failing before its instance is quarantined
     */
    public static <E, S extends @Nullable Object, C> @Nullable FailureRecord<S> onFailure(Saga<E, S, C> saga,
                                                                                          String sagaId,
                                                                                          @Nullable SagaEnvelope<S> current,
                                                                                          EventMeta meta,
                                                                                          Throwable failure,
                                                                                          Instant now,
                                                                                          Duration quarantineAfter) {
        return onFailure(saga, sagaId, current, meta, failure, now, quarantineAfter, DEFAULT_REORDER_WINDOW);
    }

    /**
     * As {@link #onFailure(Saga, String, SagaEnvelope, EventMeta, Throwable, Instant, Duration)}, with the reorder window
     * the runner is configured with.
     */
    public static <E, S extends @Nullable Object, C> @Nullable FailureRecord<S> onFailure(Saga<E, S, C> saga,
                                                                                          String sagaId,
                                                                                          @Nullable SagaEnvelope<S> current,
                                                                                          EventMeta meta,
                                                                                          Throwable failure,
                                                                                          Instant now,
                                                                                          Duration quarantineAfter,
                                                                                          int reorderWindow) {
        return onFailure(saga, sagaId, current, meta, failure, now, quarantineAfter, reorderWindow, false);
    }

    /**
     * As {@link #onFailure(Saga, String, SagaEnvelope, EventMeta, Throwable, Instant, Duration, int)}, for a held input
     * that {@link #replayHeld} folded and that failed. The fold skips only an input {@link #heldApplied} counts as
     * applied, so the failure is recorded under that rule too. A held input that a later event of its type has left
     * behind the window still gets its record and starts the instance's failure budget.
     */
    public static <E, S extends @Nullable Object, C> @Nullable FailureRecord<S> onHeldFailure(Saga<E, S, C> saga,
                                                                                              String sagaId,
                                                                                              SagaEnvelope<S> current,
                                                                                              EventMeta meta,
                                                                                              Throwable failure,
                                                                                              Instant now,
                                                                                              Duration quarantineAfter,
                                                                                              int reorderWindow) {
        return onFailure(saga, sagaId, current, meta, failure, now, quarantineAfter, reorderWindow, true);
    }

    private static <E, S extends @Nullable Object, C> @Nullable FailureRecord<S> onFailure(Saga<E, S, C> saga,
                                                                                           String sagaId,
                                                                                           @Nullable SagaEnvelope<S> current,
                                                                                           EventMeta meta,
                                                                                           Throwable failure,
                                                                                           Instant now,
                                                                                           Duration quarantineAfter,
                                                                                           int reorderWindow,
                                                                                           boolean held) {
        String input = meta.redeliveryKey();
        if (input == null) {
            // Nothing here tells one delivery of this input from the next, so a record written now could never be
            // matched against the input that wrote it, and the budget could never elapse. That is the same event
            // RedeliveryDetection already refuses under REQUIRED, its default, before it ever reaches the saga.
            return null;
        }
        if (current != null && (current.isCompleted() || current.isQuarantined())) {
            // Neither reaches the saga, so neither is what threw on the first read. A retry of a lost failure write reads
            // the instance again, and another writer may have completed or quarantined it in between
            return null;
        }
        if (current != null && handledAlready(current, meta, reorderWindow, held)) {
            // The save committed and its response was lost on the way back, so the reloaded instance already counts
            // this input as handled. A record written here is never cleared, because the redelivery that would clear it
            // is skipped as one, so keep the committed outcome instead.
            return null;
        }
        SagaFailure existing = currentFailure(current);
        Instant failingSince = failingSince(current, meta, now);
        if (existing == null) {
            SagaFailure record = new SagaFailure(input, meta.position(), failingSince, failure.getClass().getName(), shortened(failure.getMessage()), null, null);
            boolean budgetUsedUp = Duration.between(failingSince, now).compareTo(quarantineAfter) >= 0;
            return failureRecord(saga, sagaId, current, record, budgetUsedUp ? SagaStatus.QUARANTINED : SagaStatus.ACTIVE, now, budgetUsedUp, meta, null, reorderWindow);
        }
        // Measured from when this input first failed, not from when the instance did. Events 7 and 8 failing in turn as
        // 7, 8, 7, 8 each keep their own instant on their pending entry, so neither clock goes back to now and the
        // instance still reaches its budget. An input parked long ago charges only its own time, never a time another
        // input started.
        boolean budgetUsedUp = Duration.between(failingSince, now).compareTo(quarantineAfter) >= 0;
        if (!budgetUsedUp && existing.input().equals(input)) {
            // The same input failing again inside the budget, so the failure record stays as it is. A different input
            // failing does get written, because the record has to name the input the instance is failing on now. A
            // record written before pending existed names the input without listing it as pending, so the retry lists it,
            // and an input that is pending already writes nothing.
            return pendingRecord(saga, sagaId, current, meta, now, reorderWindow, held);
        }
        // Name the input failing now, with the instant it first failed and what it is failing with. An input that fails
        // one way and then another is still the same input failing, and the later exception is the more useful one to
        // read.
        SagaFailure record = new SagaFailure(input, meta.position(), failingSince, failure.getClass().getName(), shortened(failure.getMessage()), null, null);
        return failureRecord(saga, sagaId, current, record, budgetUsedUp ? SagaStatus.QUARANTINED : SagaStatus.ACTIVE, now, budgetUsedUp, meta, existing, reorderWindow);
    }

    // When the input meta names first failed: its pending entry's instant, else the record's when the record names it,
    // else now. One rule for the budget check and for every instant written, so a write never moves an input's clock.
    private static <S extends @Nullable Object> Instant failingSince(@Nullable SagaEnvelope<S> current, EventMeta meta, Instant now) {
        StreamMarks marks = current == null || meta.streamId() == null ? null : current.streamMarks().get(meta.streamId());
        Instant pendingSince = marks == null || meta.streamVersion() == null ? null : marks.pendingSince().get(meta.streamVersion());
        if (pendingSince != null) {
            return pendingSince;
        }
        SagaFailure existing = currentFailure(current);
        return existing != null && existing.input().equals(meta.skipKey()) ? existing.firstFailedAt() : now;
    }

    // Only the input the record names clears it. Letting any successful input clear it lets a saga that re-arms a timer
    // more often than the budget reset the clock forever, so an event that never succeeds never reaches the budget, and
    // nothing bounds how long it keeps failing. A timer has no redelivery key, so it never matches.
    // An exception message is application data and has no length the saga controls. A message big enough to push the
    // instance over MongoDB's document limit would fail the failure write on every retry, so the instance would never
    // quarantine and nothing would bound how long its event keeps failing, which is the outcome this whole design
    // removes. The log still gets the whole throwable.
    static final int MAX_FAILURE_MESSAGE_LENGTH = 1000;

    private static @Nullable String shortened(@Nullable String failureMessage) {
        if (failureMessage == null || failureMessage.length() <= MAX_FAILURE_MESSAGE_LENGTH) {
            return failureMessage;
        }
        return failureMessage.substring(0, MAX_FAILURE_MESSAGE_LENGTH) + "... (truncated)";
    }

    private static <S extends @Nullable Object> @Nullable SagaFailure failureAfter(@Nullable SagaEnvelope<S> current, EventMeta meta, boolean terminal) {
        SagaFailure existing = currentFailure(current);
        if (existing == null || terminal) {
            // A completed instance can never quarantine, so a record left on it would describe a budget that can no
            // longer run, and it would sit outside the two states SagaInstance.failure() describes.
            return null;
        }
        return existing.input().equals(meta.redeliveryKey()) ? null : existing;
    }

    // 0.31.0 to 0.34.0 keyed an event that carried only a position as "position:N". Nothing produces that key now, so a
    // record holding one can never be matched or cleared by an input. A stream key always contains an "@", so a stream id
    // that starts with "position:" does not match.
    private static final Pattern LEGACY_POSITION_KEY = Pattern.compile("position:\\d+");

    private static <S extends @Nullable Object> @Nullable SagaFailure currentFailure(@Nullable SagaEnvelope<S> current) {
        SagaFailure stored = current == null ? null : current.failure();
        return stored != null && LEGACY_POSITION_KEY.matcher(stored.input()).matches() ? null : stored;
    }

    private static <E, S extends @Nullable Object, C> FailureRecord<S> failureRecord(Saga<E, S, C> saga, String sagaId,
                                                                                     @Nullable SagaEnvelope<S> current,
                                                                                     @Nullable SagaFailure record, SagaStatus status,
                                                                                     Instant now, boolean quarantined,
                                                                                     EventMeta meta, @Nullable SagaFailure replaced,
                                                                                     int reorderWindow) {
        if (current == null) {
            // An instance whose very first event failed has nothing to attach the record to, so the record inserts one.
            // It holds the initial state and started = false, which is honestly what it is, an instance that failed
            // before it began. Start detection reads that flag rather than the document, so a later redelivery of the
            // start event still runs onStart.
            boolean quarantining = status == SagaStatus.QUARANTINED;
            SagaEnvelope<S> inserted = new SagaEnvelope<>(sagaId, saga.initialState(), status, 1, List.of(), Map.of(),
                    null, now, now, null, null, false, quarantining ? withNewQuarantineId(record) : record,
                    withPending(Map.of(), Map.of(), meta, reorderWindow, now), quarantining ? 1L : null);
            return new FailureRecord<>(inserted, 0, quarantined);
        }
        return new FailureRecord<>(withFailure(current, record, status, now, meta, replaced, reorderWindow), current.version(), quarantined);
    }

    // Deliberately copies the stream watermarks and timers over untouched. A failure advances neither, because the input
    // was not handled, and a quarantined instance's timers stop because the store's due-timer query asks for ACTIVE ones.
    // The stream marks gain the failed version as pending and nothing else. The position watermark is dropped, as in
    // process, since nothing reads it. The write that quarantines the instance gives it a new quarantine id and a skip
    // count of 1, since the input it quarantines on takes seq 0, see quarantiningInput. The id is what tells it apart
    // from an instance quarantined by 0.34.0
    private static <S extends @Nullable Object> SagaEnvelope<S> withFailure(SagaEnvelope<S> current, @Nullable SagaFailure record,
                                                                           SagaStatus status, Instant now,
                                                                           EventMeta meta, @Nullable SagaFailure replaced, int reorderWindow) {
        boolean quarantining = status == SagaStatus.QUARANTINED;
        return new SagaEnvelope<>(current.sagaId(), current.state(), status, current.version() + 1, current.timers(),
                current.streamWatermarks(), null, current.createdAt(), now, current.completedAt(),
                current.currentStep(), current.started(), quarantining && record != null ? withNewQuarantineId(record) : record,
                withPending(withReplacedFailure(current.streamMarks(), current.streamWatermarks(), replaced, meta),
                        current.streamWatermarks(), meta, reorderWindow, failingSince(current, meta, now)),
                quarantining ? Long.valueOf(1L) : current.quarantineSkipCount());
    }

    // An instance that goes from active to quarantined starts a quarantine of its own, which the inputs it skips are
    // recorded under. A release that quarantines it again keeps the id instead, see requarantined
    private static SagaFailure withNewQuarantineId(SagaFailure record) {
        return new SagaFailure(record.input(), record.position(), record.firstFailedAt(), record.failureType(), record.failureMessage(),
                record.releasedAt(), UUID.randomUUID().toString());
    }

    // The stream marks after the version meta describes has failed. It is listed as pending among the versions of its
    // type, ascending, with the instant it first failed. Nothing but the save that applies a version removes it, because
    // dropping one acknowledged an event whose reaction never ran once the instance moved the window past it. A null
    // failingSince lists a held version, which has not failed, so its budget starts at its first failure
    private static Map<String, StreamMarks> withPending(Map<String, StreamMarks> streamMarks, Map<String, Long> streamWatermarks,
                                                       EventMeta meta, int reorderWindow, @Nullable Instant failingSince) {
        String streamId = Objects.requireNonNull(meta.streamId());
        StreamMarks marks = streamMarks.get(streamId);
        String type = typeKey(meta);
        TreeSet<Long> versions = new TreeSet<>(marks == null ? List.of() : marks.pending().getOrDefault(type, List.of()));
        if (versions.add(Objects.requireNonNull(meta.streamVersion())) && failingSince != null && versions.size() == reorderWindow + 1) {
            log.warn("Stream {} has more than {} failed versions of type '{}' outstanding, the reorder window. Each one is kept until it applies, "
                     + "so the instance grows with every further failure until the versions are replayed.",
                    streamId, reorderWindow, type);
        }
        Map<Long, Instant> pendingSince = marks == null ? new LinkedHashMap<>() : new LinkedHashMap<>(marks.pendingSince());
        if (failingSince != null) {
            pendingSince.putIfAbsent(meta.streamVersion(), failingSince);
        }
        Map<String, List<Long>> pending = marks == null ? new LinkedHashMap<>() : new LinkedHashMap<>(marks.pending());
        pending.put(type, List.copyOf(versions));
        Map<String, StreamMarks> updated = new LinkedHashMap<>(streamMarks);
        // A version that failed again under its own type is pending now, so it stops being a failure of unknown type.
        long failedVersion = meta.streamVersion();
        List<Long> legacy = marks == null ? List.of() : marks.legacyFailed().stream().filter(v -> v != failedVersion).toList();
        updated.put(streamId, new StreamMarks(floorOf(marks, streamWatermarks.get(streamId)), marks == null ? Map.of() : marks.byType(), pending, legacy, pendingSince,
                marks == null ? null : marks.startVersion()));
        return updated;
    }

    // A failure record names one input, so a different input failing replaces it. A record written before pending
    // existed is then the only memory that its input was never applied, and its event type is not known. It is kept as a
    // version of the stream, which a stream version identifies exactly. Only two kinds of record get here unlisted, a
    // record written before pending existed and a record onFailureBare wrote, because a failure recorded any other way is
    // pending in the same write.
    private static Map<String, StreamMarks> withReplacedFailure(Map<String, StreamMarks> streamMarks, Map<String, Long> streamWatermarks,
                                                               @Nullable SagaFailure replaced, EventMeta meta) {
        if (replaced == null || replaced.input().equals(meta.redeliveryKey())) {
            return streamMarks;
        }
        int at = replaced.input().lastIndexOf('@');
        if (at < 0) {
            return streamMarks;
        }
        String streamId = replaced.input().substring(0, at);
        long version;
        try {
            version = Long.parseLong(replaced.input().substring(at + 1));
        } catch (NumberFormatException notAStreamKey) {
            return streamMarks;
        }
        StreamMarks marks = streamMarks.get(streamId);
        // The record no longer names its input, so the input's clock moves to the marks with it
        Map<Long, Instant> pendingSince = marks == null ? new LinkedHashMap<>() : new LinkedHashMap<>(marks.pendingSince());
        pendingSince.putIfAbsent(version, replaced.firstFailedAt());
        Map<String, StreamMarks> updated = new LinkedHashMap<>(streamMarks);
        if (marks != null && (marks.legacyFailed().contains(version)
                              || marks.pending().values().stream().anyMatch(versions -> versions.contains(version)))) {
            // Listed already. A store that does not keep the instants can leave it without one, and the record's is the
            // only one left.
            if (marks.pendingSince().containsKey(version)) {
                return streamMarks;
            }
            updated.put(streamId, new StreamMarks(marks.floor(), marks.byType(), marks.pending(), marks.legacyFailed(), pendingSince, marks.startVersion()));
            return updated;
        }
        TreeSet<Long> legacy = new TreeSet<>(marks == null ? List.of() : marks.legacyFailed());
        legacy.add(version);
        updated.put(streamId, new StreamMarks(floorOf(marks, streamWatermarks.get(streamId)), marks == null ? Map.of() : marks.byType(),
                marks == null ? Map.of() : marks.pending(), List.copyOf(legacy), pendingSince, marks == null ? null : marks.startVersion()));
        return updated;
    }


    private static <E, S extends @Nullable Object, C> @Nullable E startEventOrNull(Saga<E, S, C> saga, boolean hasStarted, SagaInput<E> input) {
        if (hasStarted || !(input instanceof SagaInput.Event<E> ev)) {
            return null;
        }
        E event = ev.event();
        for (Class<? extends E> startType : saga.startEventTypes()) {
            if (startType.isInstance(event)) {
                return event;
            }
        }
        return null;
    }

    /**
     * Whether {@code current} has already handled the input {@code meta} describes, or is too far past it to say. An
     * input without a stream id and a stream version is never a redelivery, whatever its position.
     * Public because the executor needs the same answer on a path where it could not load the instance, and two copies
     * of this rule would be free to disagree about which instance is past which input.
     */
    public static <S extends @Nullable Object> boolean isRedelivery(SagaEnvelope<S> current, EventMeta meta) {
        return isRedelivery(current, meta, DEFAULT_REORDER_WINDOW);
    }

    /** As {@link #isRedelivery(SagaEnvelope, EventMeta)}, with the reorder window the runner is configured with. */
    public static <S extends @Nullable Object> boolean isRedelivery(SagaEnvelope<S> current, EventMeta meta, int reorderWindow) {
        return classify(current, meta, reorderWindow) != Delivery.NEW;
    }

    /**
     * What {@code current} makes of the input {@code meta} describes. A stream event is told apart by its stream id,
     * its cloud event type and its stream version, because that is the order a feed can keep. Kafka orders one stream's
     * events of one type against each other and nothing across types, so the highest version applied is kept per type
     * and a lower version of another type is not a redelivery of it.
     * <p>
     * Within one type, a version above the highest applied is new. A version at it, or among the {@code applied} ones
     * below it, was applied. Any other version less than {@code reorderWindow} below it is a late arrival and is new.
     * One further behind than that is skipped as {@link Delivery#BEHIND_WINDOW}, since remembering every version would
     * make the state grow with the stream, and a restart that replays old events must not run their reactions again.
     * Skipping is wrong only for a version that was never applied, and a feed that delivers a version more than
     * {@code reorderWindow} behind the highest one, when that version did not fail, cannot be told from a replay, so the
     * version is lost. The exceptions are a pending version, which failed in the saga and so was not applied, and the
     * input the instance's failure record names. Both stay new however far behind they are. A releasing instance keeps
     * its failure record until the release ends, so there only the pending versions count.
     * <p>
     * An instance stored before 0.35.0 has a watermark per stream and no marks. Everything at or below that watermark
     * was applied, so it stays skipped whatever its type, and the type marks start from the next event.
     */
    public static <S extends @Nullable Object> Delivery classify(SagaEnvelope<S> current, EventMeta meta, int reorderWindow) {
        return classify(current, meta, OptionalInt.of(reorderWindow));
    }

    private static <S extends @Nullable Object> Delivery classify(SagaEnvelope<S> current, EventMeta meta, OptionalInt reorderWindow) {
        if (meta.streamId() == null || meta.streamVersion() == null) {
            return Delivery.NEW;
        }
        long version = meta.streamVersion();
        StreamMarks marks = current.streamMarks().get(meta.streamId());
        Long watermark = current.streamWatermarks().get(meta.streamId());
        long floor = floorOf(marks, watermark);
        if (version <= floor) {
            // A pending version or a failure record naming this input says it was never applied, whatever the floor says.
            // Later deliveries keep an unrelated failure record and only the save that applies the input clears it.
            // A release keeps the failure record while it replays, so a releasing instance goes by its pending versions
            // alone, which the quarantine listed this input among and the replay that applies it removes it from.
            return isOutstanding(marks, meta) || (!current.isReleasing() && namesFailureOf(current, meta))
                    ? Delivery.NEW : Delivery.REDELIVERY;
        }
        TypeMark typeMark = marks == null ? null : marks.byType().get(typeKey(meta));
        if (typeMark == null || version > typeMark.mark()) {
            return Delivery.NEW;
        }
        if (version == typeMark.mark() || typeMark.applied().contains(version)) {
            return Delivery.REDELIVERY;
        }
        // A pending version failed in the saga and was not applied, however far behind the mark it is by now.
        if (isOutstanding(marks, meta)) {
            return Delivery.NEW;
        }
        // The horizon outlasts a window that is raised later, because the versions it forgot are not in applied any more.
        if (version > horizon(typeMark.horizon(), typeMark.mark(), reorderWindow)) {
            return Delivery.NEW;
        }
        // A failure record naming this input says it was never applied, since the save that applies it clears the record.
        // It covers an instance written before pending existed, and skipping it as behind the window would acknowledge
        // an event whose reaction never ran. A releasing instance keeps that record after its replay applied the input,
        // so there the record says nothing and the pending versions checked above decide alone.
        return !current.isReleasing() && namesFailureOf(current, meta) ? Delivery.NEW : Delivery.BEHIND_WINDOW;
    }

    /**
     * What to write so that the stream event {@code meta} describes, which has just failed, is applied when it arrives
     * again however far behind the window it is by then. Pending only, this changes no failure record and no status.
     * <p>
     * {@code null} when there is nothing to write, which is when the event carries no stream id and version, the
     * instance is completed or quarantined, the instance already counts the input as handled, or the input is pending
     * already.
     * Written without the state, like {@link #onFailure}.
     */
    public static <E, S extends @Nullable Object, C> @Nullable FailureRecord<S> pendingRecord(Saga<E, S, C> saga, String sagaId,
                                                                                              @Nullable SagaEnvelope<S> current,
                                                                                              EventMeta meta, Instant now,
                                                                                              int reorderWindow) {
        return pendingRecord(saga, sagaId, current, meta, now, reorderWindow, false);
    }

    /**
     * As {@link #pendingRecord(Saga, String, SagaEnvelope, EventMeta, Instant, int)}, for a held input that
     * {@link #replayHeld} folded and that failed, under the rule {@link #onHeldFailure} records it by.
     */
    public static <E, S extends @Nullable Object, C> @Nullable FailureRecord<S> heldPendingRecord(Saga<E, S, C> saga, String sagaId,
                                                                                                  SagaEnvelope<S> current,
                                                                                                  EventMeta meta, Instant now,
                                                                                                  int reorderWindow) {
        return pendingRecord(saga, sagaId, current, meta, now, reorderWindow, true);
    }

    private static <E, S extends @Nullable Object, C> @Nullable FailureRecord<S> pendingRecord(Saga<E, S, C> saga, String sagaId,
                                                                                               @Nullable SagaEnvelope<S> current,
                                                                                               EventMeta meta, Instant now,
                                                                                               int reorderWindow, boolean held) {
        if (meta.redeliveryKey() == null) {
            return null;
        }
        if (current != null && (current.isCompleted() || current.isQuarantined())) {
            return null;
        }
        // Already pending classifies as NEW too, so it is told apart here and there is nothing to write for it.
        if (current != null && (handledAlready(current, meta, reorderWindow, held) || isPending(current.streamMarks().get(meta.streamId()), meta))) {
            return null;
        }
        return failureRecord(saga, sagaId, current, current == null ? null : current.failure(), currentStatus(current), now, false, meta, null, reorderWindow);
    }

    // Whether the instance counts the input meta describes as handled, under the rule that picked it. A live delivery is
    // handled unless it classifies as new within the reorder window. A held input is handled only when heldApplied says
    // so, the one case replayHeld skips it for, so one the window has passed by still fails as itself
    private static <S extends @Nullable Object> boolean handledAlready(SagaEnvelope<S> current, EventMeta meta, int reorderWindow, boolean held) {
        return held
                ? heldApplied(current, meta)
                : classify(current, meta, reorderWindow) != Delivery.NEW;
    }

    /**
     * The instance with the timer {@code attempted} due again from {@code nextAttemptAt}, so the due-timer query orders
     * it behind the instances due before that. Save it with
     * {@code compareAndSaveWithoutState(..., current.version())}. It changes the timer and nothing else the executor
     * reads. The version stays the same, so an event that read the instance before the mark still wins its
     * compare-and-set instead of losing it to every poll. That save writes the timers it read, so it drops the mark, and the
     * timer is due at its {@code firesAt} again until it fails once more. {@code updatedAt} stays where it was, because
     * a failed fire is no progress.
     * <p>
     * {@code null} when there is nothing to write. That is when the instance is gone, completed or quarantined, when it
     * no longer has a timer of that name set to fire at that instant, or when the timer is already marked at or after
     * {@code nextAttemptAt}.
     */
    public static <S extends @Nullable Object> @Nullable SagaEnvelope<S> withFailedTimerAttempt(@Nullable SagaEnvelope<S> current,
                                                                                               TimerEntry attempted,
                                                                                               Instant nextAttemptAt) {
        if (current == null || current.status() != SagaStatus.ACTIVE) {
            return null;
        }
        long nextAttemptAtMillis = nextAttemptAt.toEpochMilli();
        List<TimerEntry> timers = new ArrayList<>(current.timers().size());
        boolean marked = false;
        for (TimerEntry timer : current.timers()) {
            Long markedAt = timer.nextAttemptAtEpochMilli();
            if (timer.name().equals(attempted.name()) && timer.firesAtEpochMilli() == attempted.firesAtEpochMilli()
                && (markedAt == null || markedAt < nextAttemptAtMillis)) {
                timers.add(new TimerEntry(timer.name(), timer.firesAtEpochMilli(), nextAttemptAtMillis));
                marked = true;
            } else {
                timers.add(timer);
            }
        }
        if (!marked) {
            return null;
        }
        return new SagaEnvelope<>(current.sagaId(), current.state(), current.status(), current.version(), timers,
                current.streamWatermarks(), null, current.createdAt(), current.updatedAt(),
                current.completedAt(), current.currentStep(), current.started(), current.failure(), current.streamMarks(),
                current.quarantineSkipCount());
    }

    // Pending, or a failure recorded before pending existed. Either says the version was handed to the saga and failed.
    private static boolean isOutstanding(@Nullable StreamMarks marks, EventMeta meta) {
        return isPending(marks, meta) || marks != null && meta.streamVersion() != null && marks.legacyFailed().contains(meta.streamVersion());
    }

    private static boolean isPending(@Nullable StreamMarks marks, EventMeta meta) {
        return marks != null && meta.streamVersion() != null && marks.pending().getOrDefault(typeKey(meta), List.of()).contains(meta.streamVersion());
    }

    private static <S extends @Nullable Object> SagaStatus currentStatus(@Nullable SagaEnvelope<S> current) {
        return current == null ? SagaStatus.ACTIVE : current.status();
    }

    private static <S extends @Nullable Object> boolean namesFailureOf(SagaEnvelope<S> current, EventMeta meta) {
        SagaFailure failure = currentFailure(current);
        return failure != null && failure.input().equals(meta.redeliveryKey());
    }

    // Everything at or below the floor was applied before versions were recorded per type. A stream the instance has
    // never seen has no floor, which Long.MIN_VALUE says without assuming where a stream's versions start.
    private static long floorOf(@Nullable StreamMarks marks, @Nullable Long watermark) {
        if (marks != null) {
            return marks.floor();
        }
        return watermark != null ? watermark : Long.MIN_VALUE;
    }

    // Whether the stream version meta describes is at or below the floor of its stream on current, where only an
    // outstanding mark makes classify take it for new once the failure record stops counting, as it does in a release
    private static <S extends @Nullable Object> boolean isAtOrBelowFloor(SagaEnvelope<S> current, EventMeta meta) {
        String streamId = meta.streamId();
        Long streamVersion = meta.streamVersion();
        return streamId != null && streamVersion != null
               && streamVersion <= floorOf(current.streamMarks().get(streamId), current.streamWatermarks().get(streamId));
    }

    private static String typeKey(EventMeta meta) {
        return meta.eventType() == null ? "" : meta.eventType();
    }

    // The highest version a type mark forgets, which with no reorder window is only the horizon it has already
    private static long horizon(long horizon, long mark, OptionalInt reorderWindow) {
        return reorderWindow.isPresent() ? Math.max(horizon, mark - reorderWindow.getAsInt()) : horizon;
    }

    // The marks of one stream after recording the version meta describes. The floor is fixed when the stream first gets
    // marks, at the watermark the instance had then, which is what the pre-0.35.0 rule would have skipped up to.
    private static StreamMarks recorded(@Nullable StreamMarks marks, @Nullable Long watermark, EventMeta meta, OptionalInt reorderWindow) {
        long floor = floorOf(marks, watermark);
        long version = Objects.requireNonNull(meta.streamVersion());
        Map<String, TypeMark> byType = marks == null ? new LinkedHashMap<>() : new LinkedHashMap<>(marks.byType());
        TypeMark previous = byType.get(typeKey(meta));
        TreeSet<Long> applied = new TreeSet<>(previous == null ? List.of() : previous.applied());
        long mark;
        if (previous == null) {
            mark = version;
        } else if (version > previous.mark()) {
            applied.add(previous.mark());
            mark = version;
        } else {
            applied.add(version);
            mark = previous.mark();
        }
        // Past the window a version is skipped, so remembering it would only grow the state. A release, which records with
        // no window, keeps a version it applies behind the horizon until it ends, so that the record is not applied twice
        long horizon = horizon(previous == null ? Long.MIN_VALUE : previous.horizon(), mark, reorderWindow);
        if (reorderWindow.isPresent()) {
            applied.removeIf(earlier -> earlier <= horizon);
        }
        byType.put(typeKey(meta), new TypeMark(mark, List.copyOf(applied), horizon));
        // Applying a version settles it, so it stops being outstanding under its type. A failure recorded from the key of
        // a held record that did not read has no type and lists the version under the empty type, so it goes from there
        // too. Another type keeps a version with the same number
        String appliedType = typeKey(meta);
        Map<String, List<Long>> pending = new LinkedHashMap<>();
        if (marks != null) {
            marks.pending().forEach((type, outstanding) -> {
                boolean settles = type.equals(appliedType) || type.isEmpty();
                List<Long> remaining = outstanding.stream().filter(v -> !settles || v != version).toList();
                if (!remaining.isEmpty()) {
                    pending.put(type, remaining);
                }
            });
        }
        List<Long> legacy = marks == null ? List.of() : marks.legacyFailed().stream().filter(v -> v != version).toList();
        Map<Long, Instant> pendingSince = marks == null ? new LinkedHashMap<>() : new LinkedHashMap<>(marks.pendingSince());
        pendingSince.remove(version);
        return new StreamMarks(floor, byType, pending, legacy, pendingSince, marks == null ? null : marks.startVersion());
    }

    private static <C> void applyEffects(List<SagaEffect<C>> effects, List<C> commands, Map<String, TimerEntry> timers, Instant now) {
        for (SagaEffect<C> effect : effects) {
            switch (effect) {
                case SagaEffect.IssueCommand<C> issue -> commands.add(issue.command());
                case SagaEffect.StartTimeout<C> start -> arm(timers, start.timerName().encode(), now.plus(start.after()).toEpochMilli());
                case SagaEffect.StartTimeoutAt<C> startAt -> arm(timers, startAt.timerName().encode(), startAt.at().toEpochMilli());
                case SagaEffect.CancelTimeout<C> cancel -> timers.remove(cancel.timerName().encode());
            }
        }
    }

    // A timer armed again for the instant it already fires at keeps its failed attempt, so an input that repeats the same
    // deadline does not move a timer that keeps failing back ahead of the instances that were due before it. Any other
    // instant is a new deadline and starts clean
    private static void arm(Map<String, TimerEntry> timers, String name, long firesAtEpochMilli) {
        TimerEntry existing = timers.get(name);
        Long nextAttemptAtEpochMilli = existing != null && existing.firesAtEpochMilli() == firesAtEpochMilli ? existing.nextAttemptAtEpochMilli() : null;
        timers.put(name, new TimerEntry(name, firesAtEpochMilli, nextAttemptAtEpochMilli));
    }
}
