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

package org.occurrent.eventstore.mongodb.spring.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.TransactionOptions;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.blocking.*;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.tck.eventstore.blocking.*;
import org.occurrent.tck.latecommit.AppendHold;
import org.occurrent.tck.latecommit.HeldAppend;
import org.occurrent.tck.latecommit.LateCommits;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.DATE;

/**
 * Extracted from the stream conformance test so the queries and operations suites can share it without duplicating
 * the wiring. Takes the {@link ConnectionString} rather than the container itself, since that is the narrowest thing
 * the constructor actually derives from it, and the container is declared per test class.
 */
class SpringMongoEventStoreConformanceFixture implements EventStoreFixture {

    private final MongoClient mongoClient;
    private final MongoTemplate mongoTemplate;
    private final MongoTransactionManager transactionManager;
    private final SpringMongoEventStore eventStore;
    private final String collection;
    private final TimeRepresentation timeRepresentation;
    private final boolean spreadTypeMarkerWrites;

    SpringMongoEventStoreConformanceFixture(ConnectionString connectionString) {
        this(connectionString, TimeRepresentation.RFC_3339_STRING);
    }

    SpringMongoEventStoreConformanceFixture(ConnectionString connectionString, TimeRepresentation timeRepresentation) {
        this(connectionString, timeRepresentation, false, List.of(), null);
    }

    static SpringMongoEventStoreConformanceFixture spreadingTypeMarkerWrites(ConnectionString connectionString) {
        return new SpringMongoEventStoreConformanceFixture(connectionString, TimeRepresentation.RFC_3339_STRING, true, List.of(), null);
    }

    static SpringMongoEventStoreConformanceFixture listeningToCommands(ConnectionString connectionString, CommandListener commandListener, TransactionOptions transactionOptions) {
        return new SpringMongoEventStoreConformanceFixture(connectionString, TimeRepresentation.RFC_3339_STRING, false, List.of(commandListener), transactionOptions);
    }

    private SpringMongoEventStoreConformanceFixture(ConnectionString connectionString, TimeRepresentation timeRepresentation, boolean spreadTypeMarkerWrites, List<CommandListener> commandListeners, TransactionOptions transactionOptions) {
        this.timeRepresentation = timeRepresentation;
        this.spreadTypeMarkerWrites = spreadTypeMarkerWrites;
        MongoClientSettings.Builder settings = MongoClientSettings.builder().applyConnectionString(connectionString);
        commandListeners.forEach(settings::addCommandListener);
        this.mongoClient = MongoClients.create(settings.build());
        String database = requireNonNull(connectionString.getDatabase());
        this.collection = connectionString.getCollection();
        MongoDatabaseFactory databaseFactory = new SimpleMongoClientDatabaseFactory(mongoClient, database);
        this.mongoTemplate = new MongoTemplate(databaseFactory);
        this.transactionManager = new MongoTransactionManager(databaseFactory, transactionOptions);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(connectionString.getCollection())
                .transactionConfig(transactionManager)
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .spreadTypeMarkerWrites(spreadTypeMarkerWrites)
                .build();
        this.eventStore = new SpringMongoEventStore(mongoTemplate, eventStoreConfig);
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
     * after its transaction callback has run and before the transaction commits, with its positions assigned and its
     * events invisible. A DCB append reserves before its transaction starts, and holding it after its callback has run
     * would keep the marker writes of its transaction, which the append that has to overtake it on the same marker
     * waits for. So it is held before its transaction begins. Both stores share one {@link AppendHold}, so only the
     * first append through either of them is held. The hold is a {@link TransactionTemplate} that parks the first
     * {@code execute}.
     */
    @Override
    public LateCommits lateCommits() {
        return LateCommits.holding(() -> {
            AppendHold hold = new AppendHold();
            SpringMongoEventStore holdingStreamWrites = new SpringMongoEventStore(mongoTemplate, holdingConfig(new HoldingTransactionTemplate(transactionManager, hold, true)));
            SpringMongoEventStore holdingDcbAppends = new SpringMongoEventStore(mongoTemplate, holdingConfig(new HoldingTransactionTemplate(transactionManager, hold, false)));
            return HeldAppend.of(hold, holdingDcbAppends, holdingStreamWrites, () -> {
            });
        });
    }

    private EventStoreConfig holdingConfig(TransactionTemplate transactionTemplate) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(collection)
                .transactionConfig(transactionTemplate)
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .spreadTypeMarkerWrites(spreadTypeMarkerWrites)
                .build();
    }

    private static final class HoldingTransactionTemplate extends TransactionTemplate {

        private final transient AppendHold hold;
        private final boolean beforeCommit;

        HoldingTransactionTemplate(MongoTransactionManager transactionManager, AppendHold hold, boolean beforeCommit) {
            super(transactionManager);
            this.hold = hold;
            this.beforeCommit = beforeCommit;
        }

        @Override
        public <T> T execute(TransactionCallback<T> action) {
            if (beforeCommit) {
                return super.execute(status -> {
                    T result = action.doInTransaction(status);
                    holdFirstAppend();
                    return result;
                });
            }
            holdFirstAppend();
            return super.execute(action);
        }

        private void holdFirstAppend() {
            if (hold.engage()) {
                hold.awaitRelease();
            }
        }
    }

    @Override
    public Optional<EventStoreWithoutPosition> eventStoreWithoutPosition() {
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events-without-position")
                .transactionConfig(transactionManager)
                .timeRepresentation(timeRepresentation)
                .withoutStreamPosition()
                .build();
        SpringMongoEventStore withoutPosition = new SpringMongoEventStore(mongoTemplate, eventStoreConfig);
        return Optional.of(new EventStoreWithoutPosition(withoutPosition, withoutPosition));
    }

    @Override
    public Optional<EventStoreWithoutDcb> eventStoreWithoutDcb() {
        SpringMongoEventStore withoutDcb = restrictedTo("events-stream-only", EventStoreCapability.STREAM);
        return Optional.of(new EventStoreWithoutDcb(withoutDcb, withoutDcb));
    }

    @Override
    public Optional<EventStoreWithoutStream> eventStoreWithoutStream() {
        SpringMongoEventStore withoutStream = restrictedTo("events-dcb-only", EventStoreCapability.DCB);
        return Optional.of(new EventStoreWithoutStream(withoutStream, withoutStream, withoutStream, withoutStream, withoutStream));
    }

    /**
     * A store on its own collection, so the capability it was denied cannot be answered from events the main store
     * wrote.
     */
    private SpringMongoEventStore restrictedTo(String collection, EventStoreCapability capability) {
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(collection)
                .transactionConfig(transactionManager)
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(capability)
                .build();
        return new SpringMongoEventStore(mongoTemplate, eventStoreConfig);
    }

    @Override
    public void close() {
        mongoClient.close();
    }
}
