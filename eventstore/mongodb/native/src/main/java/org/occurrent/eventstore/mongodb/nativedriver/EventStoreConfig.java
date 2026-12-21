/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.eventstore.mongodb.nativedriver;

import com.mongodb.TransactionOptions;
import com.mongodb.client.FindIterable;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.NullUnmarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbStreamIdGenerator;
import org.occurrent.eventstore.api.dcb.PartitionedDcbStreamIdGenerator;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerVersionsDocuments;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * Configuration for the synchronous java driver MongoDB EventStore
 */
@NullMarked
public class EventStoreConfig {
    private static final Function<FindIterable<Document>, FindIterable<Document>> DEFAULT_QUERY_OPTIONS_FUNCTION = Function.identity();
    private static final Set<EventStoreCapability> DEFAULT_EVENT_STORE_CAPABILITIES = Set.of(STREAM);
    // A STREAM store writes position by default, sharing one sequence with DCB. Opt out with withoutStreamPosition()
    // for a STREAM-only store that wants no global position.
    private static final boolean DEFAULT_STREAM_POSITION_ENABLED = true;
    // A STREAM-only store warns rather than fails on un-backfilled history, so an operator can opt into failing once
    // migration has run. A DCB store fails by default, which the Builder decides in build().
    private static final boolean DEFAULT_REQUIRE_BACKFILLED_POSITION = false;
    // Default to a warning rather than a hard fail on events that pre-0.34.0 updateEvent damaged, so an operator can
    // opt into failing while any are left.
    private static final boolean DEFAULT_REQUIRE_REPAIRED_EVENTS = false;
    private static final boolean DEFAULT_RESUME_FROM_MARKER_VERSIONS = true;
    private static final boolean DEFAULT_SPREAD_TYPE_MARKER_WRITES = false;

    public final TransactionOptions transactionOptions;
    public final TimeRepresentation timeRepresentation;
    public final Function<FindIterable<Document>, FindIterable<Document>> queryOptions;
    public final Set<EventStoreCapability> eventStoreCapabilities;
    public final DcbStreamIdGenerator dcbStreamIdGenerator;
    // Defaults to true (streams write a global position). See withoutStreamPosition().
    public final boolean streamPositionEnabled;
    // True only when stream position was turned on explicitly (withStreamPosition() or the property). When it is on by
    // default instead, the store may turn it off at startup if it finds an existing collection of events without a
    // position, to avoid building the position index on a large existing collection.
    public final boolean streamPositionExplicitlyEnabled;
    // When true, construction fails instead of warning if the store writes position but the event collection already
    // contains events without one.
    public final boolean requireBackfilledPosition;
    // When true, construction fails instead of warning if the event collection holds events whose position or tag
    // index is wrong, such as the ones pre-0.34.0 updateEvent damaged.
    public final boolean requireRepairedEvents;
    // When false, a DCB read reports no marker versions and a read after marker versions is refused. See
    // Builder.resumeFromMarkerVersions(boolean).
    public final boolean resumeFromMarkerVersions;
    // When true, an append increments the type marker stripe its append id picks instead of stripe 0. See
    // Builder.spreadTypeMarkerWrites(boolean).
    public final boolean spreadTypeMarkerWrites;
    // The bound on a read in the store's own transaction, and through a mongos on the one a conditional
    // append queries the events in. See Builder.markerVersionsCommitTimeout(Duration).
    public final Duration markerVersionsCommitTimeout;

    /**
     * Create an {@link EventStoreConfig} indicating to the event store that it should represent time according to the supplied
     * {@code timeRepresentation}. It'll use default {@link TransactionOptions}.
     *
     * @param timeRepresentation How the time field in the {@link CloudEvent} should be represented.
     * @see #EventStoreConfig(TimeRepresentation, TransactionOptions)
     * @see TimeRepresentation
     */
    public EventStoreConfig(TimeRepresentation timeRepresentation) {
        this(timeRepresentation, null);
    }

    /**
     * Create an {@link EventStoreConfig} indicating to the event store that it should represent time according to the supplied
     * {@code timeRepresentation}. Also configure the default {@link TransactionOptions} that the event store will use
     * when starting transactions.
     *
     * @param timeRepresentation How the time field in the {@link CloudEvent} should be represented.
     * @param transactionOptions The default {@link TransactionOptions} that the event store will use when starting transactions.
     * @see #EventStoreConfig(TimeRepresentation, TransactionOptions)
     * @see TimeRepresentation
     */
    public EventStoreConfig(TimeRepresentation timeRepresentation, @Nullable TransactionOptions transactionOptions) {
        this(timeRepresentation, transactionOptions, DEFAULT_QUERY_OPTIONS_FUNCTION, DEFAULT_EVENT_STORE_CAPABILITIES, new PartitionedDcbStreamIdGenerator(), DEFAULT_STREAM_POSITION_ENABLED, false, false, DEFAULT_REQUIRE_BACKFILLED_POSITION, DEFAULT_REQUIRE_REPAIRED_EVENTS, DEFAULT_RESUME_FROM_MARKER_VERSIONS, DEFAULT_SPREAD_TYPE_MARKER_WRITES, DcbMarkerVersionsDocuments.DEFAULT_MARKER_VERSIONS_COMMIT_TIMEOUT);
    }

    private EventStoreConfig(TimeRepresentation timeRepresentation, @Nullable TransactionOptions transactionOptions, Function<FindIterable<Document>, FindIterable<Document>> queryOptions, Set<EventStoreCapability> eventStoreCapabilities, DcbStreamIdGenerator dcbStreamIdGenerator, boolean streamPositionEnabled, boolean streamPositionExplicitlyEnabled, boolean streamPositionOptedOut, boolean requireBackfilledPosition, boolean requireRepairedEvents, boolean resumeFromMarkerVersions, boolean spreadTypeMarkerWrites, Duration markerVersionsCommitTimeout) {
        Objects.requireNonNull(timeRepresentation, "Time representation cannot be null");
        requireNonNull(eventStoreCapabilities, "Event store capabilities cannot be null");
        if (eventStoreCapabilities.isEmpty()) {
            throw new IllegalArgumentException("Event store capabilities cannot be empty");
        }
        requireNonNull(dcbStreamIdGenerator, DcbStreamIdGenerator.class.getSimpleName() + " cannot be null");
        if (streamPositionOptedOut && eventStoreCapabilities.contains(EventStoreCapability.DCB)) {
            throw new IllegalArgumentException("Cannot disable stream position when the DCB capability is enabled; a combined store must position everything.");
        }
        this.transactionOptions = Objects.requireNonNullElseGet(transactionOptions, () -> TransactionOptions.builder().build());
        this.timeRepresentation = timeRepresentation;
        this.queryOptions = queryOptions;
        this.eventStoreCapabilities = Set.copyOf(eventStoreCapabilities);
        this.dcbStreamIdGenerator = dcbStreamIdGenerator;
        this.streamPositionEnabled = streamPositionEnabled;
        this.streamPositionExplicitlyEnabled = streamPositionExplicitlyEnabled;
        this.requireBackfilledPosition = requireBackfilledPosition;
        this.requireRepairedEvents = requireRepairedEvents;
        this.resumeFromMarkerVersions = resumeFromMarkerVersions;
        this.spreadTypeMarkerWrites = spreadTypeMarkerWrites;
        this.markerVersionsCommitTimeout = DcbMarkerVersionsDocuments.requireValidCommitTimeout(markerVersionsCommitTimeout);
    }

    /**
     * Returns whether this store writes a global position, so position-requiring APIs are safe to call.
     */
    public boolean writesPosition() {
        return eventStoreCapabilities.contains(EventStoreCapability.DCB) || (eventStoreCapabilities.contains(STREAM) && streamPositionEnabled);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof EventStoreConfig that)) return false;
        return Objects.equals(transactionOptions, that.transactionOptions) && timeRepresentation == that.timeRepresentation && Objects.equals(queryOptions, that.queryOptions) && Objects.equals(eventStoreCapabilities, that.eventStoreCapabilities) && Objects.equals(dcbStreamIdGenerator, that.dcbStreamIdGenerator) && streamPositionEnabled == that.streamPositionEnabled && streamPositionExplicitlyEnabled == that.streamPositionExplicitlyEnabled && requireBackfilledPosition == that.requireBackfilledPosition && requireRepairedEvents == that.requireRepairedEvents && resumeFromMarkerVersions == that.resumeFromMarkerVersions && spreadTypeMarkerWrites == that.spreadTypeMarkerWrites && Objects.equals(markerVersionsCommitTimeout, that.markerVersionsCommitTimeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(transactionOptions, timeRepresentation, queryOptions, eventStoreCapabilities, dcbStreamIdGenerator, streamPositionEnabled, streamPositionExplicitlyEnabled, requireBackfilledPosition, requireRepairedEvents, resumeFromMarkerVersions, spreadTypeMarkerWrites, markerVersionsCommitTimeout);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", EventStoreConfig.class.getSimpleName() + "[", "]")
                .add("transactionOptions=" + transactionOptions)
                .add("timeRepresentation=" + timeRepresentation)
                .add("queryOptions=" + queryOptions)
                .add("eventStoreCapabilities=" + eventStoreCapabilities)
                .add("dcbStreamIdGenerator=" + dcbStreamIdGenerator)
                .add("streamPositionEnabled=" + streamPositionEnabled)
                .add("streamPositionExplicitlyEnabled=" + streamPositionExplicitlyEnabled)
                .add("requireBackfilledPosition=" + requireBackfilledPosition)
                .add("requireRepairedEvents=" + requireRepairedEvents)
                .add("resumeFromMarkerVersions=" + resumeFromMarkerVersions)
                .add("spreadTypeMarkerWrites=" + spreadTypeMarkerWrites)
                .add("markerVersionsCommitTimeout=" + markerVersionsCommitTimeout)
                .toString();
    }

    @NullUnmarked
    public static final class Builder {
        private TransactionOptions transactionOptions;
        private TimeRepresentation timeRepresentation;
        private Function<FindIterable<Document>, FindIterable<Document>> queryOptions = DEFAULT_QUERY_OPTIONS_FUNCTION;
        private Set<EventStoreCapability> eventStoreCapabilities = DEFAULT_EVENT_STORE_CAPABILITIES;
        private DcbStreamIdGenerator dcbStreamIdGenerator = new PartitionedDcbStreamIdGenerator();
        private boolean streamPositionEnabled = DEFAULT_STREAM_POSITION_ENABLED;
        private boolean streamPositionExplicitlyEnabled = false;
        private boolean streamPositionOptedOut = false;
        // Null until requireBackfilledPosition(boolean) is called, so build() can default it by capability.
        private Boolean requireBackfilledPosition = null;
        private boolean requireRepairedEvents = DEFAULT_REQUIRE_REPAIRED_EVENTS;
        private boolean resumeFromMarkerVersions = DEFAULT_RESUME_FROM_MARKER_VERSIONS;
        private boolean spreadTypeMarkerWrites = DEFAULT_SPREAD_TYPE_MARKER_WRITES;
        private Duration markerVersionsCommitTimeout = DcbMarkerVersionsDocuments.DEFAULT_MARKER_VERSIONS_COMMIT_TIMEOUT;

        /**
         * @param transactionOptions The default {@link TransactionOptions} that the event store will use when starting transactions. May be <code>null</code>.
         * @return The builder instance
         */
        @NullMarked
        public Builder transactionOptions(TransactionOptions transactionOptions) {
            this.transactionOptions = transactionOptions;
            return this;
        }

        /**
         * @param timeRepresentation Configure how the event store should represent time in MongoDB
         * @return The builder instance
         */
        @NullMarked
        public Builder timeRepresentation(TimeRepresentation timeRepresentation) {
            this.timeRepresentation = timeRepresentation;
            return this;
        }

        /**
         * Specify a function that can be used to configure the query options used for {@link org.occurrent.eventstore.api.blocking.EventStore#read(String)} and {@link org.occurrent.eventstore.api.blocking.EventStoreQueries}.
         * This is an advanced feature and should be used sparingly. For example, you can configure cursor timeout, whether slave is OK, etc. By default, mongodb default query options are used.
         * <br><br>
         * Note that you must <i>not</i> use this to change the query itself, i.e. don't use the {@link FindIterable#sort(Bson)} etc. Only use options such as {@link FindIterable#batchSize(int)} that doesn't change
         * the actual query or sort order. For DCB decision reads, return the supplied iterable. The store disables
         * partial results so a read cannot issue a token while leaving out a shard's events.
         *
         * @param queryOptions The query options function to use, it cannot return null.
         * @return A same {@code Builder instance}
         */
        @NullMarked
        public Builder queryOptions(Function<FindIterable<Document>, FindIterable<Document>> queryOptions) {
            this.queryOptions = queryOptions;
            return this;
        }

        /**
         * Select the event-store capabilities that should be enabled for this store.
         * <p>
         * The default is {@link EventStoreCapability#STREAM}. Add {@link EventStoreCapability#DCB} to enable Dynamic
         * Consistency Boundary reads and appends, or enable both at once.
         *
         * @param eventStoreCapabilities The non-empty capability set to enable.
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder eventStoreCapabilities(Set<EventStoreCapability> eventStoreCapabilities) {
            requireNonNull(eventStoreCapabilities, "Event store capabilities cannot be null");
            if (eventStoreCapabilities.isEmpty()) {
                throw new IllegalArgumentException("Event store capabilities cannot be empty");
            }
            this.eventStoreCapabilities = Set.copyOf(eventStoreCapabilities);
            return this;
        }

        /**
         * Select the event-store capabilities that should be enabled for this store.
         * <p>
         * This vararg form is convenient when composing capabilities, for example
         * {@code eventStoreCapabilities(STREAM, DCB)}.
         *
         * @param eventStoreCapability            The first capability to enable.
         * @param additionalEventStoreCapabilities Additional capabilities to enable.
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder eventStoreCapabilities(EventStoreCapability eventStoreCapability, EventStoreCapability... additionalEventStoreCapabilities) {
            requireNonNull(eventStoreCapability, "Event store capability cannot be null");
            requireNonNull(additionalEventStoreCapabilities, "Additional event store capabilities cannot be null");
            Set<EventStoreCapability> capabilities = new LinkedHashSet<>();
            capabilities.add(eventStoreCapability);
            Stream.of(additionalEventStoreCapabilities)
                    .map(capability -> requireNonNull(capability, "Event store capability cannot be null"))
                    .forEach(capabilities::add);
            return eventStoreCapabilities(capabilities);
        }

        /**
         * Configure how the storage stream id is derived from a DCB append's boundary tags.
         *
         * @param dcbStreamIdGenerator The generator that derives the storage stream id from the events' DCB tags.
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder dcbStreamIdGenerator(DcbStreamIdGenerator dcbStreamIdGenerator) {
            this.dcbStreamIdGenerator = requireNonNull(dcbStreamIdGenerator, DcbStreamIdGenerator.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Opt a STREAM-only store out of writing a global position onto stream-written events. Only meaningful for a
         * STREAM-only store, since DCB always writes a position. {@link #build()} fails if this is combined with the
         * {@link EventStoreCapability#DCB} capability, since a combined store must position everything.
         *
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder withoutStreamPosition() {
            this.streamPositionEnabled = false;
            this.streamPositionExplicitlyEnabled = false;
            this.streamPositionOptedOut = true;
            return this;
        }

        /**
         * Opt a STREAM-only store in to writing a global position onto stream-written events. This is the default, so
         * the method only exists to state the intent explicitly and as the counterpart to {@link #withoutStreamPosition()}.
         *
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder withStreamPosition() {
            this.streamPositionEnabled = true;
            this.streamPositionExplicitlyEnabled = true;
            this.streamPositionOptedOut = false;
            return this;
        }

        /**
         * When the store writes position but the event collection already contains events without one, fail
         * construction with an {@link IllegalStateException} instead of only logging a warning. A store with the
         * {@link EventStoreCapability#DCB} capability fails by default, since a position-ordered read and a replay from
         * position 0 skip an event with no position. A STREAM-only store only warns by default, so turn this on there
         * once the position backfill has run.
         * <p>
         * Passing {@code false} to a DCB store lets it start over unpositioned events. Do that only if nothing that
         * reads by position runs until the backfill is verified, which means no catch-up subscription, no DCB
         * projection and no DCB command handler. Otherwise each of them skips those events, a command decides on
         * history without them, and a consumer can checkpoint above events the backfill positions later. Which
         * consumers then have to be rebuilt is in the section "When a consumer has to be rebuilt" of
         * {@code doc/runbooks/position-backfill.md}.
         *
         * @param requireBackfilledPosition {@code true} to fail construction, {@code false} to only log a warning
         *
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder requireBackfilledPosition(boolean requireBackfilledPosition) {
            this.requireBackfilledPosition = requireBackfilledPosition;
            return this;
        }

        /**
         * When the event collection holds an event, or the position counter a value, that no store would have
         * written, fail construction with an {@link IllegalStateException}. That is any event whose position is not a
         * positive integer, any DCB event whose {@code dcbtags} has a line that is empty or has whitespace around it or
         * whose {@code dcbTags} index does not hold the tags its {@code dcbtags} lists, any event with a {@code dcbTags}
         * field and no {@code dcbtags}, a counter that is not an int32 or int64 at or above zero, the types every writer stores, and a position
         * above the counter, which counts as zero when the counter document is missing, as every read takes it to be.
         * Reads in position order skip an event with such a position, read it wrong or fail on it, and with no counter
         * they return nothing. DCB reads find a DCB event by its index alone, so they skip it under a tag the index
         * lacks or find it under one it does not have, and a conditional append can then miss a conflict with a DCB
         * event they skip. Occurrent's own {@code updateEvent}
         * produced such events in 0.33.0 or earlier, by storing a position as a string or by dropping a DCB event's
         * {@code dcbTags} index, its position, or both, and a position set by hand can produce one too. A non DCB event
         * with no position field at all is what {@code requireBackfilledPosition} checks.
         *
         * <p>{@code requireRepairedEvents} is off by default. A store that writes positions still checks the counter
         * against the highest numeric position on the primary at both majority and local read concern.
         * The counter read at local read concern must also be at least the counter read at majority.
         * The store warns about positions stored as strings. Turn this setting on to refuse startup when the
         * collection contains any of the damaged events described above.
         *
         * <p>A valid counter at {@link Long#MAX_VALUE} still allows startup, reads and replays. An append that needs
         * more positions throws {@link IllegalStateException} without changing the counter or events.
         *
         * <p>An event the repair described in {@code doc/runbooks/update-event-repair.md} cannot fix, such as a DCB
         * event whose position is gone, can keep the store from starting until you fix it by hand, as step 5 of that
         * runbook describes, or turn this off once you have accepted it. Step 6 of that runbook runs the same checks
         * as queries. No index can compare a {@code dcbTags} index with {@code dcbtags}, so a startup that finds no
         * damage reads the whole collection.
         *
         * <p>This applies whether or not the store writes position, since the two ways a store ends up writing none
         * are {@code withoutStreamPosition()} and position being turned off at startup over unpositioned history,
         * and neither means the damage stopped mattering.
         *
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder requireRepairedEvents(boolean requireRepairedEvents) {
            this.requireRepairedEvents = requireRepairedEvents;
            return this;
        }

        /**
         * Whether a DCB read that asks for marker versions reports them, and whether a read after marker versions is
         * served. On by default. Turned off, a read reports no marker versions, a read after marker versions throws
         * {@link org.occurrent.eventstore.api.dcb.DcbSnapshotInvalidException}, and the store logs one warning at
         * start naming this setting. Turn it off when the deployment can't run the read-only snapshot transaction
         * the versions need, and DCB snapshots then fall back to reading their boundary in full.
         *
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder resumeFromMarkerVersions(boolean resumeFromMarkerVersions) {
            this.resumeFromMarkerVersions = resumeFromMarkerVersions;
            return this;
        }

        /**
         * Whether an append increments the stripe of each type marker that its append id picks, instead of stripe 0. That
         * lets appends of one type with different tags commit at the same time, since two of them share a type marker only
         * when they pick the same stripe, about one time in eight. A conditional append on a criteria item without tags
         * still increments every stripe of its types. Off by default.
         * <p>
         * Turn it on only when no 0.34 node appends to or reads from this store. A 0.34 node knows stripe 0 only, so a
         * condition it checks on an event type can miss a matching event appended on another stripe, and nothing warns
         * about it. Between 0.35 nodes the setting may differ, since every 0.35 node reads all stripes whatever its own
         * setting, so a rolling restart that turns it on or off is safe. To go back to 0.34 after turning it on, turn it
         * off and restart every process that appends to the store first.
         *
         * @return The same {@code Builder} instance.
         */
        @NullMarked
        public Builder spreadTypeMarkerWrites(boolean spreadTypeMarkerWrites) {
            this.spreadTypeMarkerWrites = spreadTypeMarkerWrites;
            return this;
        }

        /**
         * How long a read in the store's own transaction may run and take to commit. Defaults to 5 seconds.
         * If the read cannot commit within that time, the store can try another transaction without marker versions.
         * If the retry fails, the read fails. The transaction uses its own options.
         * <p>
         * It also bounds how long an append waits for a majority to acknowledge its position reservation. An append
         * that isn't acknowledged within it throws and writes no event. On a client with a {@code timeoutMS} above
         * 0, where the driver sends no {@code wtimeout}, the client's timeout bounds that wait instead. A
         * {@code timeoutMS} of 0 waits forever, so there this timeout bounds the whole reservation, the wait to select a
         * primary included.
         * <p>
         * Through a mongos it also bounds the read-only transaction in which a conditional append queries the events
         * (ADR 175). An append whose read-only transaction doesn't commit within it is refused with
         * {@code DcbAppendConditionNotFulfilledException}. The append's own transaction keeps the options it was started
         * with.
         *
         * @param markerVersionsCommitTimeout at least 1 millisecond
         * @return The same {@code Builder} instance.
         * @throws IllegalArgumentException if the timeout is below 1 millisecond
         */
        @NullMarked
        public Builder markerVersionsCommitTimeout(Duration markerVersionsCommitTimeout) {
            this.markerVersionsCommitTimeout = DcbMarkerVersionsDocuments.requireValidCommitTimeout(markerVersionsCommitTimeout);
            return this;
        }

        @NullMarked
        public EventStoreConfig build() {
            return new EventStoreConfig(timeRepresentation, transactionOptions, queryOptions, eventStoreCapabilities, dcbStreamIdGenerator, streamPositionEnabled, streamPositionExplicitlyEnabled, streamPositionOptedOut, requireBackfilledPosition != null ? requireBackfilledPosition : eventStoreCapabilities.contains(EventStoreCapability.DCB), requireRepairedEvents, resumeFromMarkerVersions, spreadTypeMarkerWrites, markerVersionsCommitTimeout);
        }
    }
}
