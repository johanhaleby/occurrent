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

package org.occurrent.eventstore.mongodb.nativedriver;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.blocking.*;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.tck.eventstore.blocking.*;
import org.occurrent.tck.latecommit.AppendHold;
import org.occurrent.tck.latecommit.HeldAppend;
import org.occurrent.tck.latecommit.LateCommits;
import org.occurrent.testsupport.mongodb.HoldingMongoClient;

import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.DATE;

class MongoEventStoreConformanceFixture implements EventStoreFixture {

    private final MongoClient mongoClient;
    private final String database;
    private final MongoEventStore eventStore;
    private final EventStoreConfig eventStoreConfig;
    private final TimeRepresentation timeRepresentation;

    MongoEventStoreConformanceFixture(ConnectionString connectionString) {
        this(connectionString, TimeRepresentation.RFC_3339_STRING);
    }

    MongoEventStoreConformanceFixture(ConnectionString connectionString, TimeRepresentation timeRepresentation) {
        this(connectionString, timeRepresentation, false);
    }

    static MongoEventStoreConformanceFixture spreadingTypeMarkerWrites(ConnectionString connectionString) {
        return new MongoEventStoreConformanceFixture(connectionString, TimeRepresentation.RFC_3339_STRING, true);
    }

    private MongoEventStoreConformanceFixture(ConnectionString connectionString, TimeRepresentation timeRepresentation, boolean spreadTypeMarkerWrites) {
        this.timeRepresentation = timeRepresentation;
        this.mongoClient = MongoClients.create(connectionString);
        this.database = requireNonNull(connectionString.getDatabase());
        this.eventStoreConfig = new EventStoreConfig.Builder()
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .spreadTypeMarkerWrites(spreadTypeMarkerWrites)
                .build();
        this.eventStore = new MongoEventStore(mongoClient, database, "events", eventStoreConfig);
    }

    @Override
    public Set<EventStoreCapability> capabilities() {
        return Set.of(EventStoreCapability.STREAM, EventStoreCapability.DCB);
    }

    @Override
    public ChronoUnit timePrecision() {
        // DATE stores a millisecond epoch value, so anything finer is lost rather than kept.
        return timeRepresentation == DATE ? ChronoUnit.MILLIS : ChronoUnit.NANOS;
    }

    @Override
    public boolean preservesTimeOffset() {
        // DATE has no offset field alongside the epoch value, so it cannot hold anything but UTC.
        return timeRepresentation != DATE;
    }

    @Override
    public EventStore eventStore() {
        return eventStore;
    }

    @Override
    public EventStoreQueries queries() {
        return eventStore;
    }

    @Override
    public EventStoreOperations operations() {
        return eventStore;
    }

    @Override
    public ReadEventStreamWithFilter filteredReader() {
        return eventStore;
    }

    @Override
    public PositionOrderedReader positionOrderedReader() {
        return eventStore;
    }

    @Override
    public DcbEventStore dcbEventStore() {
        return eventStore;
    }

    /**
     * The store compares the per-boundary markers, and queries the events above the versions the read saw when the
     * markers can't settle a criteria item (ADR 149). The conformance suites run against a replica set, where it may
     * query.
     */
    @Override
    public DcbAppendConditionModel appendConditionModel() {
        return DcbAppendConditionModel.MARKERS_THEN_EVENTS;
    }

    /**
     * A stream write reserves its positions inside its transaction, after it reads the stream version, so it is held
     * after its transaction body has run and before the transaction commits, with its positions assigned and its events
     * invisible. A DCB append reserves before its transaction starts, and holding it after its body has run would keep
     * the marker writes of its transaction, which the append that has to overtake it on the same marker waits for. So
     * it is held before its session starts. Both stores share one {@link AppendHold}, so only the first append through
     * either of them is held.
     */
    @Override
    public LateCommits lateCommits() {
        return LateCommits.holding(() -> {
            AppendHold hold = new AppendHold();
            Runnable holdFirstAppend = () -> {
                if (hold.engage()) {
                    hold.awaitRelease();
                }
            };
            MongoEventStore holdingStreamWrites = new MongoEventStore(HoldingMongoClient.beforeEachCommit(mongoClient, holdFirstAppend), database, "events", eventStoreConfig);
            MongoEventStore holdingDcbAppends = new MongoEventStore(HoldingMongoClient.beforeEachSession(mongoClient, holdFirstAppend), database, "events", eventStoreConfig);
            return HeldAppend.of(hold, holdingDcbAppends, holdingStreamWrites, () -> {
            });
        });
    }

    @Override
    public Optional<EventStoreWithoutPosition> eventStoreWithoutPosition() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(EventStoreCapability.STREAM)
                .withoutStreamPosition()
                .build();
        MongoEventStore withoutPosition = new MongoEventStore(mongoClient, database, "events-without-position", config);
        return Optional.of(new EventStoreWithoutPosition(withoutPosition, withoutPosition));
    }

    @Override
    public Optional<EventStoreWithoutDcb> eventStoreWithoutDcb() {
        MongoEventStore withoutDcb = restrictedTo("events-stream-only", EventStoreCapability.STREAM);
        return Optional.of(new EventStoreWithoutDcb(withoutDcb, withoutDcb));
    }

    @Override
    public Optional<EventStoreWithoutStream> eventStoreWithoutStream() {
        MongoEventStore withoutStream = restrictedTo("events-dcb-only", EventStoreCapability.DCB);
        return Optional.of(new EventStoreWithoutStream(withoutStream, withoutStream, withoutStream, withoutStream, withoutStream));
    }

    /**
     * A store on its own collection, so the capability it was denied cannot be answered from events the main store
     * wrote.
     */
    private MongoEventStore restrictedTo(String collection, EventStoreCapability capability) {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(capability)
                .build();
        return new MongoEventStore(mongoClient, database, collection, config);
    }

    @Override
    public void close() {
        mongoClient.close();
    }
}
