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

package org.occurrent.eventstore.mongodb.migration.positionbackfill;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.ReplaceOptions;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;
import java.util.UUID;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class PositionBackfillOrderTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String COLLECTION_NAME = "events";
    private static final String STREAM_ID = "s";
    private static final String OTHER_STREAM_ID = "t";
    private static final String DCB_PARTITION_STREAM_ID = "dcb-partition";
    private static final String COUNTER_COLLECTION_NAME = "events_position";
    private static final String COUNTER_ID = "dcb";
    private static final String STREAM_ID_FIELD = "streamid";
    private static final String STREAM_VERSION_FIELD = "streamversion";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private String databaseName;
    private MongoDatabase database;
    private MongoTemplate mongoTemplate;
    private MongoTransactionManager mongoTransactionManager;
    private SpringMongoEventStore eventStoreWithoutPosition;

    @BeforeEach
    void create_store_and_raw_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".position-backfill-order");
        mongoClient = MongoClients.create(connectionString);
        databaseName = requireNonNull(connectionString.getDatabase());
        database = mongoClient.getDatabase(databaseName);

        mongoTemplate = new MongoTemplate(mongoClient, databaseName);
        mongoTransactionManager = new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, databaseName));
        eventStoreWithoutPosition = new SpringMongoEventStore(mongoTemplate, config().withoutStreamPosition().build());
    }

    @Test
    void a_live_write_made_between_seeding_and_backfilling_does_not_reverse_the_order_of_its_stream() {
        eventStoreWithoutPosition.write(STREAM_ID, List.of(event()));

        PositionBackfill backfill = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults());
        backfill.seedCounter();

        SpringMongoEventStore eventStoreWithPosition = new SpringMongoEventStore(mongoTemplate, config().withStreamPosition().build());
        eventStoreWithPosition.write(STREAM_ID, List.of(event()));

        backfill.run();

        assertThat(eventCollection().countDocuments(new Document(OccurrentCloudEventExtension.POSITION, new Document("$exists", false)))).isZero();
        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L);
    }

    @Test
    void an_offline_backfill_positions_a_stream_in_stream_version_order_even_when_object_id_order_disagrees() {
        eventStoreWithoutPosition.write(STREAM_ID, List.of(event()));
        eventStoreWithoutPosition.write(STREAM_ID, List.of(event()));

        // Two app instances writing consecutive versions within one second: the later version gets the smaller ObjectId.
        Document version1 = eventWithStreamVersion(1L);
        Document version2 = eventWithStreamVersion(2L);
        eventCollection().deleteMany(new Document(STREAM_ID_FIELD, STREAM_ID));
        long baseMillis = 1_700_000_000_000L;
        version1.put("_id", new ObjectId(new Date(baseMillis + 1_000L)));
        version2.put("_id", new ObjectId(new Date(baseMillis)));
        eventCollection().insertMany(List.of(version1, version2));

        assertThat(idOfVersion(2L).compareTo(idOfVersion(1L))).isNegative();

        new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults()).run();

        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L);
    }

    @Test
    void an_already_backfilled_collection_with_a_reversed_stream_is_put_back_in_order_by_run() {
        givenABackfilledCollectionWithStreamSReversed();
        PositionBackfill backfill = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults());

        StreamOrderCheck checkBefore = backfill.checkStreamOrder();
        long counterBeforeRun = backfill.seedCounter();
        PositionBackfillResult result = backfill.run();

        assertThat(checkBefore.streamsOutOfOrder()).isEqualTo(1L);
        assertThat(checkBefore.streamsReordered()).isZero();
        assertThat(result.eventsPositioned()).isZero();
        assertThat(result.streamsReordered()).isEqualTo(1L);
        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L);
        assertThat(positionOf(STREAM_ID, 1L)).isEqualTo(10L);
        assertThat(positionOf(STREAM_ID, 2L)).isEqualTo(20L);
        assertThat(positionOf(OTHER_STREAM_ID, 1L)).isEqualTo(11L);
        assertThat(positionOf(OTHER_STREAM_ID, 2L)).isEqualTo(12L);
        assertThat(counterPosition()).isEqualTo(counterBeforeRun);
        assertThat(backfill.checkStreamOrder()).isEqualTo(new StreamOrderCheck(0L, 1L));

        List<Document> records = reorderedStreamRecords();
        assertThat(records).hasSize(1);
        assertIsBoundedRecord(records.get(0), STREAM_ID, 1);
    }

    @Test
    void a_stream_reordered_by_an_interrupted_run_stays_in_the_record_of_the_next_run() {
        givenABackfilledCollectionWithStreamSReversed();
        PositionBackfill interrupted = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults());
        interrupted.afterStreamReordered(() -> {
            throw new RuntimeException("interrupted after commit");
        });

        assertThatThrownBy(interrupted::run).isInstanceOf(RuntimeException.class).hasMessageContaining("interrupted after commit");

        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L);
        PositionBackfillResult result = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults()).run();

        assertThat(result.streamsReordered()).isEqualTo(1L);
        assertThat(reorderedStreamRecords()).extracting(record -> record.get("_id")).containsExactly(STREAM_ID);
    }

    @Test
    void streams_reordered_by_an_earlier_run_are_still_counted_by_a_later_run_on_another_instance() {
        givenABackfilledCollectionWithStreamSReversed();
        new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults()).run();

        PositionBackfillResult secondRun = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults()).run();

        assertThat(secondRun.streamsReordered()).isEqualTo(1L);
        assertThat(reorderedStreamRecords()).extracting(record -> record.get("_id")).containsExactly(STREAM_ID);
    }

    @Test
    void a_stream_repaired_twice_keeps_one_record_that_counts_both_repairs_and_keeps_its_first_timestamp() {
        givenABackfilledCollectionWithStreamSReversed();
        PositionBackfill backfill = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults());
        backfill.run();
        Document afterFirstRepair = reorderedStreamRecords().get(0);

        reverseStreamSInPlace();
        backfill.run();

        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L);
        List<Document> records = reorderedStreamRecords();
        assertThat(records).hasSize(1);
        assertIsBoundedRecord(records.get(0), STREAM_ID, 2);
        assertThat(records.get(0).getDate("firstReorderedAt")).isEqualTo(afterFirstRepair.getDate("firstReorderedAt"));
        assertThat(records.get(0).getDate("lastReorderedAt")).isAfterOrEqualTo(records.get(0).getDate("firstReorderedAt"));
    }

    @Test
    void a_stream_with_all_its_positions_reversed_is_put_back_in_order_and_recorded_as_one_repair() {
        eventCollection().createIndex(Indexes.ascending(OccurrentCloudEventExtension.POSITION), new IndexOptions().unique(true).sparse(true));
        eventStoreWithoutPosition.write(STREAM_ID, List.of(event(), event(), event(), event()));
        setPosition(STREAM_ID, 1L, 40L);
        setPosition(STREAM_ID, 2L, 30L);
        setPosition(STREAM_ID, 3L, 20L);
        setPosition(STREAM_ID, 4L, 10L);
        setCounter(40L);

        new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults()).run();

        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L, 3L, 4L);
        assertThat(List.of(positionOf(STREAM_ID, 1L), positionOf(STREAM_ID, 2L), positionOf(STREAM_ID, 3L), positionOf(STREAM_ID, 4L))).containsExactly(10L, 20L, 30L, 40L);
        List<Document> records = reorderedStreamRecords();
        assertThat(records).hasSize(1);
        assertIsBoundedRecord(records.get(0), STREAM_ID, 1);
    }

    @Test
    void check_stream_order_ignores_dcb_events_whose_positions_run_against_their_stream_version() {
        insertDcbPartitionEvent(1L, 31L);
        insertDcbPartitionEvent(2L, 30L);
        PositionBackfill backfill = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults());

        assertThat(backfill.checkStreamOrder()).isEqualTo(new StreamOrderCheck(0L, 0L));
    }

    @Test
    void a_collection_with_every_stream_in_order_is_left_unchanged_by_run() {
        givenTwoBackfilledStreams(10L, 20L, 11L, 12L);
        insertDcbPartitionEvent(1L, 31L);
        insertDcbPartitionEvent(2L, 30L);
        PositionBackfill backfill = new PositionBackfill(mongoClient, databaseName, COLLECTION_NAME, PositionBackfillOptions.defaults());
        backfill.seedCounter();
        List<Document> eventsBefore = allEvents();
        Document counterBefore = counterDocument();

        PositionBackfillResult result = backfill.run();

        assertThat(result.streamsReordered()).isZero();
        assertThat(allEvents()).isEqualTo(eventsBefore);
        assertThat(counterDocument()).isEqualTo(counterBefore);
        assertThat(reorderedStreamRecords()).isEmpty();
    }

    @Test
    void a_backfill_built_without_a_client_refuses_to_reorder_and_keeps_the_positions() {
        givenABackfilledCollectionWithStreamSReversed();
        PositionBackfill backfill = new PositionBackfill(database, COLLECTION_NAME, PositionBackfillOptions.defaults());

        assertThatThrownBy(backfill::run).isInstanceOf(IllegalStateException.class);

        assertThat(positionOf(STREAM_ID, 1L)).isEqualTo(20L);
        assertThat(positionOf(STREAM_ID, 2L)).isEqualTo(10L);
    }

    private EventStoreConfig.Builder config() {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(COLLECTION_NAME)
                .transactionConfig(mongoTransactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM);
    }

    private MongoCollection<Document> eventCollection() {
        return database.getCollection(COLLECTION_NAME);
    }

    private Document eventWithStreamVersion(long version) {
        return eventOf(STREAM_ID, version);
    }

    private Document eventOf(String streamId, long version) {
        return requireNonNull(eventCollection().find(new Document(STREAM_ID_FIELD, streamId).append(STREAM_VERSION_FIELD, version)).first());
    }

    private long positionOf(String streamId, long version) {
        return ((Number) eventOf(streamId, version).get(OccurrentCloudEventExtension.POSITION)).longValue();
    }

    private void givenABackfilledCollectionWithStreamSReversed() {
        givenTwoBackfilledStreams(20L, 10L, 11L, 12L);
        setCounter(20L);
    }

    private void givenTwoBackfilledStreams(long sVersion1, long sVersion2, long tVersion1, long tVersion2) {
        eventCollection().createIndex(Indexes.ascending(OccurrentCloudEventExtension.POSITION), new IndexOptions().unique(true).sparse(true));
        eventStoreWithoutPosition.write(STREAM_ID, List.of(event(), event()));
        eventStoreWithoutPosition.write(OTHER_STREAM_ID, List.of(event(), event()));
        setPosition(STREAM_ID, 1L, sVersion1);
        setPosition(STREAM_ID, 2L, sVersion2);
        setPosition(OTHER_STREAM_ID, 1L, tVersion1);
        setPosition(OTHER_STREAM_ID, 2L, tVersion2);
        setCounter(Math.max(Math.max(sVersion1, sVersion2), Math.max(tVersion1, tVersion2)));
    }

    private void setPosition(String streamId, long version, long position) {
        eventCollection().updateOne(new Document(STREAM_ID_FIELD, streamId).append(STREAM_VERSION_FIELD, version),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, position)));
    }

    private void insertDcbPartitionEvent(long version, long position) {
        eventCollection().insertOne(new Document("id", UUID.randomUUID().toString())
                .append("source", SOURCE.toString())
                .append(STREAM_ID_FIELD, DCB_PARTITION_STREAM_ID)
                .append(STREAM_VERSION_FIELD, version)
                .append("dcbTags", List.of())
                .append(OccurrentCloudEventExtension.POSITION, position));
    }

    private void setCounter(long position) {
        database.getCollection(COUNTER_COLLECTION_NAME).replaceOne(new Document("_id", COUNTER_ID),
                new Document("_id", COUNTER_ID).append(OccurrentCloudEventExtension.POSITION, position), new ReplaceOptions().upsert(true));
    }

    private Document counterDocument() {
        return requireNonNull(database.getCollection(COUNTER_COLLECTION_NAME).find(new Document("_id", COUNTER_ID)).first());
    }

    private long counterPosition() {
        return ((Number) counterDocument().get(OccurrentCloudEventExtension.POSITION)).longValue();
    }

    private List<Document> reorderedStreamRecords() {
        return database.getCollection(PositionBackfill.reorderedStreamsCollectionName(COLLECTION_NAME)).find().sort(new Document("_id", 1)).into(new java.util.ArrayList<>());
    }

    private static void assertIsBoundedRecord(Document record, String streamId, int repairs) {
        assertThat(record.keySet()).containsExactlyInAnyOrder("_id", "firstReorderedAt", "lastReorderedAt", "repairs");
        assertThat(record.get("_id")).isEqualTo(streamId);
        assertThat(record.get("repairs")).isEqualTo(repairs);
        assertThat(record.get("firstReorderedAt")).isInstanceOf(Date.class);
        assertThat(record.get("lastReorderedAt")).isInstanceOf(Date.class);
    }

    private void reverseStreamSInPlace() {
        long position1 = positionOf(STREAM_ID, 1L);
        long position2 = positionOf(STREAM_ID, 2L);
        eventCollection().updateOne(new Document(STREAM_ID_FIELD, STREAM_ID).append(STREAM_VERSION_FIELD, 1L),
                new Document("$unset", new Document(OccurrentCloudEventExtension.POSITION, "")));
        setPosition(STREAM_ID, 2L, position1);
        setPosition(STREAM_ID, 1L, position2);
    }

    private List<Document> allEvents() {
        return eventCollection().find().sort(new Document("_id", 1)).into(new java.util.ArrayList<>());
    }

    private ObjectId idOfVersion(long version) {
        return eventWithStreamVersion(version).getObjectId("_id");
    }

    private List<Long> streamVersionsInPositionOrder() {
        return eventCollection().find(new Document(STREAM_ID_FIELD, STREAM_ID))
                .sort(new Document(OccurrentCloudEventExtension.POSITION, 1))
                .map(doc -> ((Number) doc.get(STREAM_VERSION_FIELD)).longValue())
                .into(new java.util.ArrayList<>());
    }

    private static CloudEvent event() {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(SOURCE)
                .withType("SomethingHappened")
                .withTime(OffsetDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS))
                .withSubject(STREAM_ID)
                .build();
    }
}
