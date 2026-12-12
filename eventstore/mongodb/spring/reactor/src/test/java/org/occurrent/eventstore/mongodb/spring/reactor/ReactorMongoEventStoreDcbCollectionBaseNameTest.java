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
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbAppendConditionNotFulfilledException;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A store with its own DCB collection base name finds the counter and the markers where a 0.34.0 store left them under
 * that base, while its events live in the event collection. The counter and the markers are never looked for, created
 * or written under the event collection name. With no base set the base is the event collection name.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbCollectionBaseNameTest {

    private static final String EVENTS = "orders_v2";
    private static final String BASE = "orders";
    private static final String EVENTS_POSITION = DcbMarkerModel.positionCollectionName(EVENTS);
    private static final String EVENTS_MARKERS = DcbMarkerModel.checkpointCollectionName(EVENTS);
    private static final String BASE_POSITION = DcbMarkerModel.positionCollectionName(BASE);
    private static final String BASE_MARKERS = DcbMarkerModel.checkpointCollectionName(BASE);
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

    @BeforeEach
    void create_a_client_over_a_database_without_any_of_the_collections_of_the_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        database = client.getDatabase(connectionString.getDatabase());
        reactiveClient = com.mongodb.reactivestreams.client.MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(reactiveClient, database.getName());
        for (String name : List.of(EVENTS, BASE, EVENTS_POSITION, EVENTS_MARKERS, BASE_POSITION, BASE_MARKERS)) {
            database.getCollection(name).drop();
        }
    }

    @AfterEach
    void close_the_client() {
        reactiveClient.close();
        client.close();
    }

    @Test
    void a_dcb_read_returns_the_events_of_the_event_collection_and_takes_the_head_from_the_counter_under_the_base() {
        leaveThreeEventsInTheEventCollectionAndTheCounterAndMarkersOfA0_34_0StoreUnderTheBase();
        ReactorMongoEventStore store = newStore(BASE);

        assertThat(store.read(BOUNDARY).block(TIMEOUT).events()).as("Events a DCB read returns from %s with the counter in %s", EVENTS, BASE_POSITION)
                .extracting(CloudEvent::getId).containsExactly("e1", "e2", "e3");
        assertThat(store.currentPosition().block(TIMEOUT)).as("Current position of a store whose counter is in %s", BASE_POSITION).isEqualTo(3L);
    }

    @Test
    void an_append_reserves_the_positions_after_the_counter_under_the_base() {
        leaveThreeEventsInTheEventCollectionAndTheCounterAndMarkersOfA0_34_0StoreUnderTheBase();
        ReactorMongoEventStore store = newStore(BASE);
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))

                .as("Append after a counter of 3 in %s", BASE_POSITION).doesNotThrowAnyException();

        assertThat(positionOf("e4")).as("Position of the first event appended after a counter of 3 in %s", BASE_POSITION).isEqualTo(4L);
        assertThat(positionOfCounterIn(BASE_POSITION)).as("Counter in %s after the append", BASE_POSITION).isEqualTo(4L);
    }

    @Test
    void an_append_increments_the_markers_under_the_base() {
        leaveThreeEventsInTheEventCollectionAndTheCounterAndMarkersOfA0_34_0StoreUnderTheBase();
        ReactorMongoEventStore store = newStore(BASE);
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))

                .as("Append that increments the markers in %s", BASE_MARKERS).doesNotThrowAnyException();

        Document marker = database.getCollection(BASE_MARKERS).find(new Document("_id", DcbMarkerModel.markerId("tag:" + ACCOUNT))).first();
        assertThat(marker).as("Marker of the tag %s in %s", ACCOUNT, BASE_MARKERS).isNotNull();
        assertThat(marker.get(DcbMarkerModel.CHECKPOINT_VERSION, Number.class).longValue()).as("Version of the marker in %s after the append", BASE_MARKERS).isEqualTo(3L);
        assertThat(marker.get(DcbMarkerModel.CHECKPOINT_LAST_POSITION, Number.class).longValue()).as("Last position of the marker in %s after the append", BASE_MARKERS).isEqualTo(4L);
    }

    @Test
    void an_append_whose_condition_matches_an_event_the_0_34_0_store_stored_is_refused_and_stores_nothing() {
        leaveThreeEventsInTheEventCollectionAndTheCounterAndMarkersOfA0_34_0StoreUnderTheBase();
        ReactorMongoEventStore store = newStore(BASE);

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)), failIfEventsMatch(BOUNDARY)).block(TIMEOUT))
                .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
        assertThat(database.getCollection(EVENTS).countDocuments()).as("Events in %s after the refused append", EVENTS).isEqualTo(3L);
    }

    @Test
    void an_append_on_a_token_read_before_another_append_bumped_the_markers_under_the_base_is_refused() {
        leaveThreeEventsInTheEventCollectionAndTheCounterAndMarkersOfA0_34_0StoreUnderTheBase();
        ReactorMongoEventStore store = newStore(BASE);
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();
        assertThatCode(() -> store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))
                .as("First append on a token, with the counter in %s and the markers in %s", BASE_POSITION, BASE_MARKERS).doesNotThrowAnyException();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("e5", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))
                .as("Append on a token whose markers in %s have moved since it was read", BASE_MARKERS)
                .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
        assertThat(database.getCollection(EVENTS).countDocuments()).as("Events in %s after the refused append", EVENTS).isEqualTo(4L);
    }

    @Test
    void reading_and_appending_creates_no_counter_and_no_markers_under_the_event_collection_name() {
        leaveThreeEventsInTheEventCollectionAndTheCounterAndMarkersOfA0_34_0StoreUnderTheBase();
        ReactorMongoEventStore store = newStore(BASE);
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))

                .as("Append with the counter in %s and the markers in %s, not under %s", BASE_POSITION, BASE_MARKERS, EVENTS).doesNotThrowAnyException();

        assertThat(collectionNames()).as("Collections of the database after a read and an append").contains(EVENTS, BASE_POSITION, BASE_MARKERS)
                .doesNotContain(EVENTS_POSITION, EVENTS_MARKERS);
    }

    @Test
    void a_store_without_a_dcb_collection_base_name_keeps_its_counter_and_markers_under_the_event_collection_name_and_creates_no_other_collection() {
        ReactorMongoEventStore store = newStore(null);
        store.append(List.of(taggedEventWithId("e1", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();

        store.append(List.of(taggedEventWithId("e2", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT);

        assertThat(collectionNames()).as("Collections of the database after a read and two appends").containsExactlyInAnyOrder(EVENTS, EVENTS_POSITION, EVENTS_MARKERS);
        assertThat(positionOfCounterIn(EVENTS_POSITION)).as("Counter in %s", EVENTS_POSITION).isEqualTo(2L);
        assertThat(documentsOf(EVENTS_MARKERS)).as("Marker documents in %s", EVENTS_MARKERS).isNotEmpty();
    }

    private void leaveThreeEventsInTheEventCollectionAndTheCounterAndMarkersOfA0_34_0StoreUnderTheBase() {
        newStore(null).append(List.of(
                taggedEventWithId("e1", DEPOSITED, ACCOUNT), taggedEventWithId("e2", DEPOSITED, ACCOUNT), taggedEventWithId("e3", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        database.getCollection(EVENTS).updateMany(new Document(), new Document("$unset", new Document(DcbMarkerModel.EVENT_MARKER_VERSIONS, "")));
        database.getCollection(EVENTS_POSITION).drop();
        database.getCollection(EVENTS_MARKERS).drop();
        database.getCollection(BASE_POSITION).insertOne(counter(3L));
        database.getCollection(BASE_MARKERS).insertMany(List.of(marker("tag:" + ACCOUNT, 2L, 3L), marker("type:" + DEPOSITED, 3L, 3L)));
    }

    private ReactorMongoEventStore newStore(String dcbCollectionBaseName) {
        EventStoreConfig.Builder builder = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB);
        if (dcbCollectionBaseName != null) {
            builder.dcbCollectionBaseName(dcbCollectionBaseName);
        }
        return new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), builder.build());
    }

    private Set<String> collectionNames() {
        return database.listCollectionNames().into(new HashSet<>());
    }

    private List<Document> documentsOf(String collection) {
        return database.getCollection(collection).find().sort(new Document("_id", 1)).into(new ArrayList<>());
    }

    private long positionOf(String id) {
        return ((Number) database.getCollection(EVENTS).find(new Document("id", id)).first().get("position")).longValue();
    }

    private long positionOfCounterIn(String collection) {
        Document counter = database.getCollection(collection).find(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID)).first();
        assertThat(counter).as("Counter document in %s", collection).isNotNull();
        return counter.get(DcbMarkerModel.COUNTER_POSITION, Number.class).longValue();
    }

    private static Document counter(long position) {
        return new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID).append(DcbMarkerModel.COUNTER_POSITION, position);
    }

    private static Document marker(String key, long version, long lastPosition) {
        return new Document("_id", DcbMarkerModel.markerId(key)).append(DcbMarkerModel.CHECKPOINT_VERSION, version).append(DcbMarkerModel.CHECKPOINT_LAST_POSITION, lastPosition);
    }
}
