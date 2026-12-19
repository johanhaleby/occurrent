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

package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.TransactionOptions;
import com.mongodb.event.CommandListener;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.blocking.*;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.tck.eventstore.blocking.*;
import org.occurrent.tck.eventstore.reactor.BlockingEventStoreOverReactive;
import org.occurrent.tck.latecommit.AppendHold;
import org.occurrent.tck.latecommit.HeldAppend;
import org.occurrent.tck.latecommit.LateCommits;
import org.occurrent.testsupport.mongodb.HoldingTransactionalOperator;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.DATE;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.RFC_3339_STRING;

/**
 * Runs the blocking conformance suites against the reactive store through {@link BlockingEventStoreOverReactive}, so
 * the scenarios are described once rather than a second time in terms of {@code Mono} and {@code Flux}.
 */
class ReactorMongoEventStoreConformanceFixture implements EventStoreFixture {

    private final MongoClient mongoClient;
    private final ReactiveMongoTemplate mongoTemplate;
    private final ReactiveMongoTransactionManager transactionManager;
    private final BlockingEventStoreOverReactive bridge;
    private final String collection;
    private final TimeRepresentation timeRepresentation;
    private final boolean spreadTypeMarkerWrites;

    ReactorMongoEventStoreConformanceFixture(ConnectionString connectionString) {
        this(connectionString, RFC_3339_STRING);
    }

    ReactorMongoEventStoreConformanceFixture(ConnectionString connectionString, TimeRepresentation timeRepresentation) {
        this(connectionString, timeRepresentation, false, List.of(), null);
    }

    static ReactorMongoEventStoreConformanceFixture spreadingTypeMarkerWrites(ConnectionString connectionString) {
        return new ReactorMongoEventStoreConformanceFixture(connectionString, RFC_3339_STRING, true, List.of(), null);
    }

    static ReactorMongoEventStoreConformanceFixture listeningToCommands(ConnectionString connectionString, CommandListener commandListener, TransactionOptions transactionOptions) {
        return new ReactorMongoEventStoreConformanceFixture(connectionString, RFC_3339_STRING, false, List.of(commandListener), transactionOptions);
    }

    private ReactorMongoEventStoreConformanceFixture(ConnectionString connectionString, TimeRepresentation timeRepresentation, boolean spreadTypeMarkerWrites, List<CommandListener> commandListeners, TransactionOptions transactionOptions) {
        this.timeRepresentation = timeRepresentation;
        this.spreadTypeMarkerWrites = spreadTypeMarkerWrites;
        MongoClientSettings.Builder settings = MongoClientSettings.builder().applyConnectionString(connectionString);
        commandListeners.forEach(settings::addCommandListener);
        this.mongoClient = MongoClients.create(settings.build());
        String database = requireNonNull(connectionString.getDatabase());
        this.collection = connectionString.getCollection();
        ReactiveMongoDatabaseFactory databaseFactory = new SimpleReactiveMongoDatabaseFactory(mongoClient, database);
        this.mongoTemplate = new ReactiveMongoTemplate(databaseFactory);
        this.transactionManager = new ReactiveMongoTransactionManager(databaseFactory, transactionOptions);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(connectionString.getCollection())
                .transactionConfig(transactionManager)
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .spreadTypeMarkerWrites(spreadTypeMarkerWrites)
                .build();
        this.bridge = BlockingEventStoreOverReactive.of(new ReactorMongoEventStore(mongoTemplate, eventStoreConfig));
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
        return bridge;
    }

    @Override
    public EventStoreQueries queries() {
        return bridge;
    }

    @Override
    public EventStoreOperations operations() {
        return bridge;
    }

    @Override
    public ReadEventStreamWithFilter filteredReader() {
        return bridge;
    }

    @Override
    public PositionOrderedReader positionOrderedReader() {
        return bridge;
    }

    @Override
    public DcbEventStore dcbEventStore() {
        return bridge;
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
     * after the work in its transaction has completed and before the transaction commits, with its positions assigned
     * and its events invisible. A DCB append reserves before its transaction starts, and holding it after its work has
     * completed would keep the marker writes of its transaction, which the append that has to overtake it on the same
     * marker waits for. So it is held before its transaction begins. Both stores share one {@link AppendHold}, so only
     * the first append through either of them is held. The hold is a {@link TransactionalOperator} that parks the
     * first transaction it wraps, without blocking a thread.
     */
    @Override
    public LateCommits lateCommits() {
        return LateCommits.holding(() -> {
            AppendHold hold = new AppendHold();
            Supplier<Mono<Void>> holdFirstAppend = () -> hold.engage()
                    ? Mono.fromFuture(hold.released()).timeout(AppendHold.RELEASE_TIMEOUT)
                    : Mono.empty();
            TransactionalOperator operator = TransactionalOperator.create(transactionManager);
            BlockingEventStoreOverReactive holdingStreamWrites = holdingStore(HoldingTransactionalOperator.beforeCommit(operator, holdFirstAppend));
            BlockingEventStoreOverReactive holdingDcbAppends = holdingStore(new HoldingTransactionalOperator(operator, holdFirstAppend));
            return HeldAppend.of(hold, holdingDcbAppends, holdingStreamWrites, () -> {
            });
        });
    }

    private BlockingEventStoreOverReactive holdingStore(TransactionalOperator transactionalOperator) {
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(collection)
                .transactionConfig(transactionalOperator)
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .spreadTypeMarkerWrites(spreadTypeMarkerWrites)
                .build();
        return BlockingEventStoreOverReactive.of(new ReactorMongoEventStore(mongoTemplate, eventStoreConfig));
    }

    @Override
    public Optional<EventStoreWithoutPosition> eventStoreWithoutPosition() {
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events-without-position")
                .transactionConfig(transactionManager)
                .timeRepresentation(timeRepresentation)
                .withoutStreamPosition()
                .build();
        BlockingEventStoreOverReactive withoutPosition = BlockingEventStoreOverReactive.of(new ReactorMongoEventStore(mongoTemplate, eventStoreConfig));
        return Optional.of(new EventStoreWithoutPosition(withoutPosition, withoutPosition));
    }

    @Override
    public Optional<EventStoreWithoutDcb> eventStoreWithoutDcb() {
        BlockingEventStoreOverReactive withoutDcb = restrictedTo("events-stream-only", EventStoreCapability.STREAM);
        return Optional.of(new EventStoreWithoutDcb(withoutDcb, withoutDcb));
    }

    @Override
    public Optional<EventStoreWithoutStream> eventStoreWithoutStream() {
        BlockingEventStoreOverReactive withoutStream = restrictedTo("events-dcb-only", EventStoreCapability.DCB);
        return Optional.of(new EventStoreWithoutStream(withoutStream, withoutStream, withoutStream, withoutStream, withoutStream));
    }

    /**
     * A store on its own collection, so the capability it was denied cannot be answered from events the main store
     * wrote. The reactive store answers a denied call with {@code Mono.error}, which the bridge turns into the throw
     * the guard suite asserts.
     */
    private BlockingEventStoreOverReactive restrictedTo(String collection, EventStoreCapability capability) {
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(collection)
                .transactionConfig(transactionManager)
                .timeRepresentation(timeRepresentation)
                .eventStoreCapabilities(capability)
                .build();
        return BlockingEventStoreOverReactive.of(new ReactorMongoEventStore(mongoTemplate, eventStoreConfig));
    }

    @Override
    public void close() {
        mongoClient.close();
    }
}
