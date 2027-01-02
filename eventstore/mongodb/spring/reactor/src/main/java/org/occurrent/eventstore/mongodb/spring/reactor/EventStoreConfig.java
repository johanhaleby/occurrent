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

package org.occurrent.eventstore.mongodb.spring.reactor;

import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbStreamIdGenerator;
import org.occurrent.eventstore.api.dcb.PartitionedDcbStreamIdGenerator;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerVersionsDocuments;
import org.occurrent.eventstore.api.reactor.EventStoreQueries;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.transaction.ReactiveTransactionManager;
import org.springframework.transaction.reactive.TransactionalOperator;

import java.time.Duration;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * Configuration for the <a href="https://projectreactor.io/">project reactor</a> Spring java driver for MongoDB EventStore
 */
public class EventStoreConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(EventStoreConfig.class);
    private static final Function<Query, Query> DEFAULT_QUERY_OPTIONS_FUNCTION = Function.identity();
    private static final Function<Query, Query> DEFAULT_READ_OPTIONS_FUNCTION = Function.identity();
    private static final Set<EventStoreCapability> DEFAULT_EVENT_STORE_CAPABILITIES = Set.of(STREAM);
    // A STREAM store writes position by default, sharing one sequence with DCB. Opt out with withoutStreamPosition()
    // for a STREAM-only store that wants no global position.
    private static final boolean DEFAULT_STREAM_POSITION_ENABLED = true;
    // A STREAM-only store warns rather than fails on un-backfilled history, so an upgrade does not crash a running
    // deployment. A DCB store fails by default, which the Builder decides in build().
    private static final boolean DEFAULT_REQUIRE_BACKFILLED_POSITION = false;
    // Default to a warning rather than a hard fail on events that pre-0.34.0 updateEvent damaged, so an operator can
    // opt into failing while any are left.
    private static final boolean DEFAULT_REQUIRE_REPAIRED_EVENTS = false;
    private static final boolean DEFAULT_RESUME_FROM_MARKER_VERSIONS = true;
    private static final boolean DEFAULT_SPREAD_TYPE_MARKER_WRITES = false;

    public final String eventStoreCollectionName;
    public final TransactionalOperator transactionalOperator;
    public final TimeRepresentation timeRepresentation;
    public final Function<Query, Query> queryOptions;
    public final Function<Query, Query> readOptions;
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
    // The bound on the commit of a read-only transaction the store starts itself, for a DCB read or, through a mongos,
    // for the events query of a conditional append. See Builder.markerVersionsCommitTimeout(Duration).
    public final Duration markerVersionsCommitTimeout;

    /**
     * Create a new instance of {@code EventStoreConfig}.
     *
     * @param eventStoreCollectionName The collection in which the events are persisted
     * @param transactionalOperator    The transactional operator responsible to starting MongoDB transactions (see {@link Builder} for overloads).
     * @param timeRepresentation       How time should be represented in the database
     */
    public EventStoreConfig(String eventStoreCollectionName, TransactionalOperator transactionalOperator, TimeRepresentation timeRepresentation) {
        this(eventStoreCollectionName, transactionalOperator, timeRepresentation, DEFAULT_QUERY_OPTIONS_FUNCTION, DEFAULT_READ_OPTIONS_FUNCTION, DEFAULT_EVENT_STORE_CAPABILITIES, new PartitionedDcbStreamIdGenerator(), DEFAULT_STREAM_POSITION_ENABLED, false, false, DEFAULT_REQUIRE_BACKFILLED_POSITION, DEFAULT_REQUIRE_REPAIRED_EVENTS, DEFAULT_RESUME_FROM_MARKER_VERSIONS, DEFAULT_SPREAD_TYPE_MARKER_WRITES, DcbMarkerVersionsDocuments.DEFAULT_MARKER_VERSIONS_COMMIT_TIMEOUT);
    }

    private EventStoreConfig(String eventStoreCollectionName, TransactionalOperator transactionalOperator, TimeRepresentation timeRepresentation, Function<Query, Query> queryOptions, Function<Query, Query> readOptions, Set<EventStoreCapability> eventStoreCapabilities, DcbStreamIdGenerator dcbStreamIdGenerator, boolean streamPositionEnabled, boolean streamPositionExplicitlyEnabled, boolean streamPositionOptedOut, boolean requireBackfilledPosition, boolean requireRepairedEvents, boolean resumeFromMarkerVersions, boolean spreadTypeMarkerWrites, Duration markerVersionsCommitTimeout) {
        requireNonNull(eventStoreCollectionName, "Event store collection name cannot be null");
        requireNonNull(transactionalOperator, TransactionalOperator.class.getSimpleName() + " cannot be null");
        requireNonNull(timeRepresentation, TimeRepresentation.class.getSimpleName() + " cannot be null");
        requireNonNull(eventStoreCapabilities, "Event store capabilities cannot be null");
        if (eventStoreCapabilities.isEmpty()) {
            throw new IllegalArgumentException("Event store capabilities cannot be empty");
        }
        requireNonNull(dcbStreamIdGenerator, DcbStreamIdGenerator.class.getSimpleName() + " cannot be null");
        if (streamPositionOptedOut && eventStoreCapabilities.contains(EventStoreCapability.DCB)) {
            throw new IllegalArgumentException("Cannot disable stream position when the DCB capability is enabled; a combined store must position everything.");
        }
        this.eventStoreCollectionName = eventStoreCollectionName;
        this.transactionalOperator = transactionalOperator;
        this.timeRepresentation = timeRepresentation;
        this.queryOptions = queryOptions == null ? DEFAULT_QUERY_OPTIONS_FUNCTION : queryOptions;
        this.readOptions = readOptions == null ? DEFAULT_READ_OPTIONS_FUNCTION : readOptions;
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
        return Objects.equals(eventStoreCollectionName, that.eventStoreCollectionName) && Objects.equals(transactionalOperator, that.transactionalOperator) && timeRepresentation == that.timeRepresentation && Objects.equals(queryOptions, that.queryOptions) && Objects.equals(readOptions, that.readOptions) && Objects.equals(eventStoreCapabilities, that.eventStoreCapabilities) && Objects.equals(dcbStreamIdGenerator, that.dcbStreamIdGenerator) && streamPositionEnabled == that.streamPositionEnabled && streamPositionExplicitlyEnabled == that.streamPositionExplicitlyEnabled && requireBackfilledPosition == that.requireBackfilledPosition && requireRepairedEvents == that.requireRepairedEvents && resumeFromMarkerVersions == that.resumeFromMarkerVersions && spreadTypeMarkerWrites == that.spreadTypeMarkerWrites && Objects.equals(markerVersionsCommitTimeout, that.markerVersionsCommitTimeout);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventStoreCollectionName, transactionalOperator, timeRepresentation, queryOptions, readOptions, eventStoreCapabilities, dcbStreamIdGenerator, streamPositionEnabled, streamPositionExplicitlyEnabled, requireBackfilledPosition, requireRepairedEvents, resumeFromMarkerVersions, spreadTypeMarkerWrites, markerVersionsCommitTimeout);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", EventStoreConfig.class.getSimpleName() + "[", "]")
                .add("eventStoreCollectionName='" + eventStoreCollectionName + "'")
                .add("transactionalOperator=" + transactionalOperator)
                .add("timeRepresentation=" + timeRepresentation)
                .add("queryOptions=" + queryOptions)
                .add("readOptions=" + readOptions)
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

    public static final class Builder {
        private String eventStoreCollectionName;
        private TransactionalOperator transactionalOperator;
        private TimeRepresentation timeRepresentation;
        private Function<Query, Query> queryOptions;
        private Function<Query, Query> readOptions;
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
         * @param eventStoreCollectionName The collection in which the events are persisted
         * @return A same {@code Builder instance}
         */
        public Builder eventStoreCollectionName(String eventStoreCollectionName) {
            this.eventStoreCollectionName = eventStoreCollectionName;
            return this;
        }

        /**
         * @param transactionalOperator The transactional operator responsible to starting MongoDB transactions
         * @return A same {@code Builder instance}
         */
        public Builder transactionConfig(TransactionalOperator transactionalOperator) {
            this.transactionalOperator = transactionalOperator;
            return this;
        }

        /**
         * @param reactiveTransactionManager Create a {@link TransactionalOperator} from the supplied {@code reactiveTransactionManager}
         * @return A same {@code Builder instance}
         */
        public Builder transactionConfig(ReactiveTransactionManager reactiveTransactionManager) {
            // Spring refuses a null manager here
            TransactionalOperator operator = TransactionalOperator.create(reactiveTransactionManager);
            // Only this overload sees the manager. A TransactionalOperator does not expose the manager it was created from.
            if (!(reactiveTransactionManager instanceof CommitRetryingReactiveMongoTransactionManager)) {
                LOGGER.warn("The reactive transaction manager of this EventStoreConfig is a {}, which does not send a commit again when MongoDB cannot say whether it succeeded. " +
                                "An append that may have been saved is then reported as a failure, and retrying it can write its events twice. " +
                                "Use a {} instead.", reactiveTransactionManager.getClass().getName(), CommitRetryingReactiveMongoTransactionManager.class.getSimpleName());
            }
            this.transactionalOperator = operator;
            return this;
        }

        /**
         * @param timeRepresentation How time should be represented in the database
         * @return A same {@code Builder instance}
         */
        public Builder timeRepresentation(TimeRepresentation timeRepresentation) {
            this.timeRepresentation = timeRepresentation;
            return this;
        }

        /**
         * Specify a function that can be used to configure the query options used for {@link EventStoreQueries}, i.e. for query use cases.
         * This is an advanced feature and should be used sparingly. For example, you can configure cursor timeout, whether reads from secondaries are OK, etc. By default, mongodb default query options are used.
         * <br><br>
         * Note that you must <i>not</i> use this to change the query itself, i.e. don't use the {@link Query#with(Sort)} etc. Only use options such as {@link Query#cursorBatchSize(int)} that doesn't change
         * the actual query or sort order.
         *
         * @param queryOptions The query options function to use, it cannot return null.
         * @return A same {@code Builder instance}
         */
        public Builder queryOptions(Function<Query, Query> queryOptions) {
            this.queryOptions = queryOptions;
            return this;
        }


        /**
         * Specify a function that can be used to configure the query options used for {@link org.occurrent.eventstore.api.reactor.EventStore#read(String)}, i.e. for transactional scenarios.
         * This is an advanced feature and should be used sparingly. For example, you can configure cursor timeout, whether reads from secondaries are OK, etc. By default, mongodb default query options are used.
         * <br><br>
         * Note that you must <i>not</i> use this to change the query itself, i.e. don't use the {@link Query#with(Sort)} etc. Only use options such as {@link Query#cursorBatchSize(int)} that doesn't change
         * the actual query or sort order.
         *
         * @param readOptions The read options function to use, it cannot return null.
         * @return A same {@code Builder instance}
         */
        public Builder readOptions(Function<Query, Query> readOptions) {
            this.readOptions = readOptions;
            return this;
        }

        /**
         * Select the event-store capabilities that should be enabled for this store. The default is {@link EventStoreCapability#STREAM}.
         * Add {@link EventStoreCapability#DCB} to enable Dynamic Consistency Boundary reads and appends.
         *
         * @param eventStoreCapabilities The non-empty capability set to enable.
         * @return A same {@code Builder instance}
         */
        public Builder eventStoreCapabilities(Set<EventStoreCapability> eventStoreCapabilities) {
            requireNonNull(eventStoreCapabilities, "Event store capabilities cannot be null");
            if (eventStoreCapabilities.isEmpty()) {
                throw new IllegalArgumentException("Event store capabilities cannot be empty");
            }
            this.eventStoreCapabilities = Set.copyOf(eventStoreCapabilities);
            return this;
        }

        /**
         * Select the event-store capabilities as a vararg, for example {@code eventStoreCapabilities(STREAM, DCB)}.
         *
         * @param eventStoreCapability             The first capability to enable.
         * @param additionalEventStoreCapabilities Additional capabilities to enable.
         * @return A same {@code Builder instance}
         */
        public Builder eventStoreCapabilities(EventStoreCapability eventStoreCapability, EventStoreCapability... additionalEventStoreCapabilities) {
            requireNonNull(eventStoreCapability, "Event store capability cannot be null");
            requireNonNull(additionalEventStoreCapabilities, "Additional event store capabilities cannot be null");
            Set<EventStoreCapability> capabilities = new LinkedHashSet<>();
            Stream.concat(Stream.of(eventStoreCapability), Arrays.stream(additionalEventStoreCapabilities))
                    .map(capability -> requireNonNull(capability, "Event store capability cannot be null"))
                    .forEach(capabilities::add);
            return eventStoreCapabilities(capabilities);
        }

        /**
         * @param dcbStreamIdGenerator The generator that derives the storage stream id from the events' DCB tags.
         * @return A same {@code Builder instance}
         */
        public Builder dcbStreamIdGenerator(DcbStreamIdGenerator dcbStreamIdGenerator) {
            this.dcbStreamIdGenerator = requireNonNull(dcbStreamIdGenerator, DcbStreamIdGenerator.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Opt a STREAM-only store out of writing a global position onto stream-written events. Only meaningful for a
         * STREAM-only store, since DCB always writes a position. {@link #build()} fails if this is combined with the
         * {@link EventStoreCapability#DCB} capability, since a combined store must position everything.
         *
         * @return A same {@code Builder instance}
         */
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
         * @return A same {@code Builder instance}
         */
        public Builder withStreamPosition() {
            this.streamPositionEnabled = true;
            this.streamPositionExplicitlyEnabled = true;
            this.streamPositionOptedOut = false;
            return this;
        }

        /**
         * When the store writes position but the event collection already contains events without one, fail
         * construction with an exception instead of only logging a warning. A store with the
         * {@link EventStoreCapability#DCB} capability fails by default, since a position-ordered read and a replay from
         * position 0 skip an event with no position. A STREAM-only store only warns by default, so opt in there once
         * the position backfill has run.
         * <p>
         * Passing {@code false} to a DCB store lets it start over unpositioned events. Do that only if nothing that
         * reads by position runs until the backfill is verified, which means no catch-up subscription, no DCB
         * projection and no DCB command handler. Otherwise each of them skips those events, a command decides on
         * history without them, and a consumer can checkpoint above events the backfill positions later. Which
         * consumers then have to be rebuilt is in the section "When a consumer has to be rebuilt" of
         * {@code doc/runbooks/position-backfill.md}.
         *
         * @param requireBackfilledPosition {@code true} to fail construction, {@code false} to only log a warning
         * @return A same {@code Builder instance}
         */
        public Builder requireBackfilledPosition(boolean requireBackfilledPosition) {
            this.requireBackfilledPosition = requireBackfilledPosition;
            return this;
        }

        /**
         * When the event collection holds an event, or the position counter a value, that no store would have
         * written, fail construction with an {@link IllegalStateException}. That is any event whose position is not a
         * positive integer, any DCB event whose {@code dcbtags} has a line that is empty or has whitespace around it or
         * whose {@code dcbTags} index does not hold the tags its {@code dcbtags} lists, any event with a {@code dcbTags}
         * field and no {@code dcbtags}, or a counter that fails the startup check described below.
         * Reads in position order can skip, misread or fail on an event with a damaged position.
         * DCB reads find a DCB event by its index alone, so they skip it under a tag the index
         * lacks or find it under one it does not have, and a conditional append can then miss a conflict with a DCB
         * event they skip. Occurrent's own {@code updateEvent}
         * produced such events in 0.33.0 or earlier, by storing a position as a string or by dropping a DCB event's
         * {@code dcbTags} index, its position, or both, and a position set by hand can produce one too. A non DCB event
         * with no position field at all is what {@code requireBackfilledPosition} checks.
         *
         * <p>The startup counter check runs if the store writes positions or {@code requireRepairedEvents} is on.
         * At both majority and local read concern on the primary, the counter must be a nonnegative BSON int32
         * or int64 and at least as high as every position the read can see. The store compares a position stored
         * as an integer string by its value. A missing counter document counts as zero.
         *
         * <p>The local counter must also be at least the majority counter, even if no positioned events remain.
         * Both checks apply to a store that writes positions even when {@code requireRepairedEvents} is off.
         *
         * <p>{@code requireRepairedEvents} is off by default. If the counter check passes with the setting off,
         * the store logs a warning when it finds a position stored as a string. Turn the setting on to refuse
         * startup when the collection contains any of the damaged events described above.
         *
         * <p>A valid counter at {@link Long#MAX_VALUE} still allows startup, reads and replays. An append that needs
         * more positions throws {@link IllegalStateException} without changing the counter or events.
         *
         * <p>An event the repair described in {@code doc/runbooks/update-event-repair.md} cannot fix, such as a DCB
         * event whose position is gone, can keep the store from starting until you fix it by hand, as step 5 of that
         * runbook describes. Step 6 of the runbook shows how to verify the events and the counter before restarting.
         * With the setting on, startup checks the collection for damaged events even if the store writes no
         * positions. If it finds no damage, it reads the whole collection.
         *
         * @return The same {@code Builder} instance.
         */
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
        public Builder spreadTypeMarkerWrites(boolean spreadTypeMarkerWrites) {
            this.spreadTypeMarkerWrites = spreadTypeMarkerWrites;
            return this;
        }

        /**
         * How long a DCB read waits for a majority to acknowledge the commit of the read-only transaction that the store
         * starts for it outside a transaction of yours. Defaults to 5 seconds. MongoDB enforces this limit, so when the
         * server stops answering, only a socket timeout or a {@code timeoutMS} on the client ends the wait. The transaction
         * never uses the
         * {@link Builder#transactionConfig(TransactionalOperator) transactional operator} configured for writes.
         * <p>
         * It doesn't limit the reading. The server does, because it aborts a transaction that is open for longer than its
         * parameter {@code transactionLifetimeLimitSeconds}, 60 seconds by default. Raise that on the server when a
         * boundary takes longer to read. A read with {@code upToPosition(..)} that doesn't ask for marker versions runs
         * outside that transaction, so neither limit applies to it.
         * <p>
         * A read whose commit isn't acknowledged within it throws. On this store a read with {@code withVersions()} does
         * too, and isn't tried again without marker versions as on the blocking stores. A read with
         * {@code afterVersions(..)} fails with {@code DcbSnapshotInvalidException}.
         * <p>
         * On a client with a {@code timeoutMS} above 0, the driver uses that timeout instead of this one, once for all the
         * reading of the transaction together and once for its commit. On a client with a {@code timeoutMS} of 0 the
         * commit waits until a majority acknowledges it.
         * <p>
         * It also bounds how long an append waits for a majority to acknowledge its position reservation. An append
         * that isn't acknowledged within it throws and writes no event. On a client with a {@code timeoutMS} above
         * 0, where the driver sends no {@code wtimeout}, the client's timeout bounds that wait instead. A
         * {@code timeoutMS} of 0 waits forever, so there this timeout bounds the whole reservation, the wait to select a
         * primary included.
         * <p>
         * Through a mongos it also bounds the commit of the read-only transaction in which a conditional append queries
         * the events (ADR 175), and not that query. An append whose read-only transaction doesn't commit within it is
         * refused with {@code DcbAppendConditionNotFulfilledException}. The append's own transaction keeps the options it
         * was started with.
         *
         * @param markerVersionsCommitTimeout at least 1 millisecond
         * @return The same {@code Builder} instance.
         * @throws IllegalArgumentException if the timeout is below 1 millisecond
         */
        public Builder markerVersionsCommitTimeout(Duration markerVersionsCommitTimeout) {
            this.markerVersionsCommitTimeout = DcbMarkerVersionsDocuments.requireValidCommitTimeout(markerVersionsCommitTimeout);
            return this;
        }

        public EventStoreConfig build() {
            return new EventStoreConfig(eventStoreCollectionName, transactionalOperator, timeRepresentation, queryOptions, readOptions, eventStoreCapabilities, dcbStreamIdGenerator, streamPositionEnabled, streamPositionExplicitlyEnabled, streamPositionOptedOut, requireBackfilledPosition != null ? requireBackfilledPosition : eventStoreCapabilities.contains(EventStoreCapability.DCB), requireRepairedEvents, resumeFromMarkerVersions, spreadTypeMarkerWrites, markerVersionsCommitTimeout);
        }
    }
}
