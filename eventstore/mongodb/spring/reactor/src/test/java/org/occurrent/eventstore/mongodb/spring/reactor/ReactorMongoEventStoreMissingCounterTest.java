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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.internal.PositionBackfillValidator;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import reactor.core.publisher.Flux;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A store refuses to start when its event collection holds events with a position and {@code <name>_position} has no
 * counter. It starts over an empty collection, over positioned events with their counter and over events without a
 * position.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreMissingCounterTest {

    private static final String EVENTS = "orders_v2";
    private static final String OTHER = "orders";
    private static final String EVENTS_POSITION = DcbMarkerModel.positionCollectionName(EVENTS);
    private static final String EVENTS_MARKERS = DcbMarkerModel.checkpointCollectionName(EVENTS);
    private static final String OTHER_POSITION = DcbMarkerModel.positionCollectionName(OTHER);
    private static final String OTHER_MARKERS = DcbMarkerModel.checkpointCollectionName(OTHER);
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final DcbCriteria BOUNDARY = DcbCriteria.type(DEPOSITED).tags(tag(ACCOUNT));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private com.mongodb.reactivestreams.client.MongoClient reactiveClient;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private MongoDatabase database;
    private ListAppender<ILoggingEvent> logAppender;
    private Logger storeLogger;

    @BeforeEach
    void create_a_client_over_a_database_without_any_of_the_collections_of_the_store_and_capture_its_log() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        database = client.getDatabase(connectionString.getDatabase());
        reactiveClient = com.mongodb.reactivestreams.client.MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(reactiveClient, database.getName());
        for (String name : List.of(EVENTS, EVENTS_POSITION, EVENTS_MARKERS, OTHER_POSITION, OTHER_MARKERS)) {
            database.getCollection(name).drop();
        }
        logAppender = new ListAppender<>();
        logAppender.start();
        storeLogger = (Logger) LoggerFactory.getLogger(ReactorMongoEventStore.class);
        storeLogger.addAppender(logAppender);
    }

    @AfterEach
    void close_the_client_and_release_the_log() {
        storeLogger.detachAppender(logAppender);
        logAppender.stop();
        reactiveClient.close();
        client.close();
    }

    @Test
    void a_dcb_store_refuses_to_start_when_the_events_have_positions_and_the_counter_is_deleted() {
        leaveThreeDcbEventsWithPositions();
        deleteTheCounterIn(EVENTS_POSITION);

        assertThatThrownBy(this::newDcbStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'" + EVENTS + "'")
                .hasMessageContaining("'" + EVENTS_POSITION + "'");
    }

    @Test
    void a_stream_store_with_the_default_position_refuses_to_start_when_the_events_have_positions_and_the_counter_is_deleted() {
        newStreamStore().write("stream", Flux.just(plainEvent("e1"), plainEvent("e2"))).block(TIMEOUT);
        assertThat(positionsInEvents()).as("Positions the default stream store wrote").isEqualTo(List.of(1L, 2L));
        deleteTheCounterIn(EVENTS_POSITION);

        assertThatThrownBy(this::newStreamStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'" + EVENTS + "'")
                .hasMessageContaining("'" + EVENTS_POSITION + "'");
    }

    @Test
    void a_store_refuses_to_start_when_the_counter_and_the_markers_of_a_0_34_0_store_are_under_another_name_than_the_event_collection() {
        leaveThreeDcbEventsWithPositions();
        database.getCollection(EVENTS_POSITION).drop();
        database.getCollection(EVENTS_MARKERS).drop();
        database.getCollection(OTHER_POSITION).insertOne(counter(3L));
        database.getCollection(OTHER_MARKERS).insertOne(new Document("_id", DcbMarkerModel.markerId("tag:" + ACCOUNT))
                .append(DcbMarkerModel.CHECKPOINT_VERSION, 2L).append(DcbMarkerModel.CHECKPOINT_LAST_POSITION, 3L));

        assertThatThrownBy(this::newDcbStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'" + EVENTS + "'")
                .hasMessageContaining("'" + EVENTS_POSITION + "'");
    }

    @Test
    void a_dcb_store_over_an_empty_database_starts() {
        assertThatCode(this::newDcbStore).doesNotThrowAnyException();
    }

    @Test
    void a_stream_store_over_an_empty_database_starts() {
        assertThatCode(this::newStreamStore).doesNotThrowAnyException();
    }

    @Test
    void a_dcb_store_over_events_with_positions_and_their_counter_starts_and_continues_after_the_counter() {
        leaveThreeDcbEventsWithPositions();

        assertThatCode(this::newDcbStore).doesNotThrowAnyException();

        ReactorMongoEventStore restarted = newDcbStore();
        DcbConsistencyToken token = restarted.read(BOUNDARY).block(TIMEOUT).consistencyToken();
        restarted.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT);
        assertThat(positionsInEvents()).as("Positions of the events after an append on the restarted store").isEqualTo(List.of(1L, 2L, 3L, 4L));
    }

    @Test
    void a_stream_store_over_events_with_positions_and_their_counter_starts() {
        newStreamStore().write("stream", Flux.just(plainEvent("e1"), plainEvent("e2"))).block(TIMEOUT);

        assertThatCode(this::newStreamStore).doesNotThrowAnyException();
    }

    @Test
    void a_dcb_store_over_events_without_a_position_and_without_a_counter_starts_and_warns_about_the_unpositioned_events() {
        leaveTwoEventsWithoutPositionOrCounter();

        assertThatCode(this::newDcbStore).doesNotThrowAnyException();

        assertThat(warnings()).as("Warnings of a DCB store over unpositioned events").contains(PositionBackfillValidator.unpositionedEventsMessage(EVENTS));
    }

    @Test
    void a_stream_store_with_an_explicit_position_over_events_without_a_position_and_without_a_counter_starts_and_warns_about_the_unpositioned_events() {
        leaveTwoEventsWithoutPositionOrCounter();

        assertThatCode(() -> newStore(EventStoreConfig.Builder::withStreamPosition)).doesNotThrowAnyException();

        assertThat(warnings()).as("Warnings of a stream store with position over unpositioned events").contains(PositionBackfillValidator.unpositionedEventsMessage(EVENTS));
    }

    @Test
    void a_dcb_store_keeps_its_counter_and_markers_under_the_event_collection_name_and_creates_no_other_collection() {
        ReactorMongoEventStore store = newDcbStore();
        store.append(List.of(taggedEventWithId("e1", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();

        store.append(List.of(taggedEventWithId("e2", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT);

        assertThat(collectionNames()).as("Collections of the database after a read and two appends").containsExactlyInAnyOrder(EVENTS, EVENTS_POSITION, EVENTS_MARKERS);
        assertThat(counterIn(EVENTS_POSITION)).as("Counter in %s", EVENTS_POSITION).isNotNull();
        assertThat(documentsOf(EVENTS_MARKERS)).as("Marker documents in %s", EVENTS_MARKERS).isNotEmpty();
    }

    private void leaveThreeDcbEventsWithPositions() {
        newDcbStore().append(List.of(
                taggedEventWithId("e1", DEPOSITED, ACCOUNT), taggedEventWithId("e2", DEPOSITED, ACCOUNT), taggedEventWithId("e3", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        assertThat(positionsInEvents()).as("Positions the DCB store wrote").isEqualTo(List.of(1L, 2L, 3L));
    }

    private void leaveTwoEventsWithoutPositionOrCounter() {
        newStore(EventStoreConfig.Builder::withoutStreamPosition).write("stream", Flux.just(plainEvent("e1"), plainEvent("e2"))).block(TIMEOUT);
        assertThat(positionsInEvents()).as("Positions of events a store without stream position wrote").isEmpty();
        assertThat(counterIn(EVENTS_POSITION)).as("Counter after a store without stream position wrote").isNull();
    }

    private void deleteTheCounterIn(String collection) {
        assertThat(database.getCollection(collection).deleteOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID)).getDeletedCount())
                .as("Counter documents deleted from %s", collection).isEqualTo(1L);
    }

    private ReactorMongoEventStore newDcbStore() {
        return newStore(builder -> builder.eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB));
    }

    private ReactorMongoEventStore newStreamStore() {
        return newStore(builder -> builder);
    }

    private ReactorMongoEventStore newStore(UnaryOperator<EventStoreConfig.Builder> customize) {
        EventStoreConfig.Builder builder = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING);
        return new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), customize.apply(builder).build());
    }

    private static CloudEvent plainEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType(DEPOSITED).build();
    }

    private List<String> warnings() {
        return logAppender.list.stream().filter(event -> event.getLevel() == Level.WARN).map(ILoggingEvent::getFormattedMessage).toList();
    }

    private Set<String> collectionNames() {
        return database.listCollectionNames().into(new HashSet<>());
    }

    private List<Document> documentsOf(String collection) {
        return database.getCollection(collection).find().sort(new Document("_id", 1)).into(new ArrayList<>());
    }

    private List<Long> positionsInEvents() {
        return database.getCollection(EVENTS).find(new Document("position", new Document("$exists", true))).sort(new Document("position", 1)).into(new ArrayList<>()).stream()
                .map(event -> ((Number) event.get("position")).longValue()).toList();
    }

    private Document counterIn(String collection) {
        return database.getCollection(collection).find(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID)).first();
    }

    private static Document counter(long position) {
        return new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID).append(DcbMarkerModel.COUNTER_POSITION, position);
    }
}
