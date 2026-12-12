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
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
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
import org.occurrent.testsupport.mongodb.RecordingCommandListener;
import org.occurrent.testsupport.mongodb.RecordingCommandListener.Command;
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
 * A store that writes position refuses to start when its event collection holds events with a position and
 * {@code <name>_position} has no counter, or a counter below the highest position. It starts over an empty collection,
 * over positioned events with a counter at or above them and over events without a position. Its startup reads go to
 * the primary at majority read concern.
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

    @Test
    void a_dcb_store_refuses_to_start_when_the_counter_is_below_the_highest_position() {
        leaveThreeDcbEventsWithPositions();
        setTheCounterIn(EVENTS_POSITION, 2L);

        assertThatThrownBy(this::newDcbStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position counter in '" + EVENTS_POSITION + "' is 2 (Long)")
                .hasMessageContaining("the highest position in '" + EVENTS + "' is 3 (Long)");
    }

    @Test
    void the_refusal_for_a_counter_below_the_highest_position_tells_the_operator_nothing_is_appended_and_where_to_report_and_prescribes_no_repair() {
        leaveThreeDcbEventsWithPositions();
        setTheCounterIn(EVENTS_POSITION, 2L);

        assertThatThrownBy(this::newDcbStore)
                .isInstanceOf(IllegalStateException.class)
                .as("A refusal tells the operator the store appends nothing, to stay on 0.34.0 or restore a backup and where to report")
                .hasMessageContaining("Nothing is appended while the store refuses to start")
                .as("A refusal tells the operator the store appends nothing, to stay on 0.34.0 or restore a backup and where to report")
                .hasMessageContaining("stay on 0.34.0 or restore a backup from before the damage")
                .as("A refusal tells the operator the store appends nothing, to stay on 0.34.0 or restore a backup and where to report")
                .hasMessageContaining("https://github.com/johanhaleby/occurrent/issues")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("Step 5")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("runbook")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("upgrade guide")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("raise the counter")
                .hasMessageNotContaining("raise it");
    }

    @Test
    void a_stream_store_with_the_default_position_refuses_to_start_when_the_counter_is_below_the_highest_position() {
        newStreamStore().write("stream", Flux.just(plainEvent("e1"), plainEvent("e2"), plainEvent("e3"))).block(TIMEOUT);
        setTheCounterIn(EVENTS_POSITION, 1L);

        assertThatThrownBy(this::newStreamStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position counter in '" + EVENTS_POSITION + "' is 1 (Long)")
                .hasMessageContaining("the highest position in '" + EVENTS + "' is 3 (Long)");
    }

    @Test
    void the_refusal_for_a_missing_counter_tells_the_operator_nothing_is_appended_and_where_to_report_and_prescribes_no_repair() {
        leaveThreeDcbEventsWithPositions();
        deleteTheCounterIn(EVENTS_POSITION);

        assertThatThrownBy(this::newDcbStore)
                .isInstanceOf(IllegalStateException.class)
                .as("A refusal tells the operator the store appends nothing, to stay on 0.34.0 or restore a backup and where to report")
                .hasMessageContaining("Nothing is appended while the store refuses to start")
                .as("A refusal tells the operator the store appends nothing, to stay on 0.34.0 or restore a backup and where to report")
                .hasMessageContaining("stay on 0.34.0 or restore a backup from before the damage")
                .as("A refusal tells the operator the store appends nothing, to stay on 0.34.0 or restore a backup and where to report")
                .hasMessageContaining("https://github.com/johanhaleby/occurrent/issues")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("Step 5")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("runbook")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("upgrade guide")
                .as("A refusal prescribes no repair or move, so it names no step of a runbook or upgrade guide and never says to raise a counter")
                .hasMessageNotContaining("raise the counter")
                .hasMessageNotContaining("raise it");
    }

    @Test
    void a_default_store_refuses_to_start_when_an_array_position_sorts_first_and_hides_a_position_above_the_counter() {
        leaveThreeDcbEventsWithPositions();
        insertRawEventWithPosition("raw-10", 1L, 10L);
        insertRawEventWithPosition("raw-array", 2L, List.of(20L));

        assertThatThrownBy(this::newDcbStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position counter in '" + EVENTS_POSITION + "' is 3 (Integer)")
                .hasMessageContaining("the highest position in '" + EVENTS + "' is [20] (ArrayList)");
    }

    @Test
    void a_dcb_store_refuses_to_start_when_a_position_stored_as_a_string_reads_one_above_the_counter() {
        leaveThreeDcbEventsWithPositions();
        storePositionOfEventAsString("e3", "4");

        assertThatThrownBy(this::newDcbStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position counter in '" + EVENTS_POSITION + "' is 3 (")
                .hasMessageContaining("the highest position stored as a string in '" + EVENTS + "' reads as 4");
    }

    @Test
    void a_stream_store_with_the_default_position_refuses_to_start_when_a_position_stored_as_a_string_reads_above_the_counter() {
        newStreamStore().write("stream", Flux.just(plainEvent("e1"), plainEvent("e2"))).block(TIMEOUT);
        storePositionOfEventAsString("e2", "5");

        assertThatThrownBy(this::newStreamStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position counter in '" + EVENTS_POSITION + "' is 2 (")
                .hasMessageContaining("the highest position stored as a string in '" + EVENTS + "' reads as 5");
    }

    @Test
    void a_dcb_store_refuses_to_start_when_every_position_is_a_string_and_the_counter_is_deleted() {
        leaveThreeDcbEventsWithPositions();
        storeEveryPositionAsString();
        deleteTheCounterIn(EVENTS_POSITION);

        assertThatThrownBy(this::newDcbStore).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'" + EVENTS + "'")
                .hasMessageContaining("'" + EVENTS_POSITION + "' in the same database has no position counter");
    }

    @Test
    void a_dcb_store_starts_when_a_position_stored_as_a_string_reads_as_the_counter() {
        leaveThreeDcbEventsWithPositions();
        storePositionOfEventAsString("e3", "3");

        assertThatCode(this::newDcbStore).doesNotThrowAnyException();
    }

    @Test
    void a_dcb_store_starts_when_a_position_stored_as_a_string_reads_as_no_number() {
        leaveThreeDcbEventsWithPositions();
        storePositionOfEventAsString("e3", "not-a-position");

        assertThatCode(this::newDcbStore).doesNotThrowAnyException();
    }

    @Test
    void a_dcb_store_over_events_with_a_counter_at_the_highest_position_starts() {
        leaveThreeDcbEventsWithPositions();
        assertThat(((Number) counterValue()).longValue()).as("Counter the DCB store left").isEqualTo(3L);

        assertThatCode(this::newDcbStore).doesNotThrowAnyException();
    }

    @Test
    void a_dcb_store_over_events_with_a_counter_above_the_highest_position_starts() {
        leaveThreeDcbEventsWithPositions();
        setTheCounterIn(EVENTS_POSITION, 7L);

        assertThatCode(this::newDcbStore).doesNotThrowAnyException();
    }

    @Test
    void a_stream_store_over_events_with_a_counter_above_the_highest_position_starts() {
        newStreamStore().write("stream", Flux.just(plainEvent("e1"), plainEvent("e2"))).block(TIMEOUT);
        setTheCounterIn(EVENTS_POSITION, 7L);

        assertThatCode(this::newStreamStore).doesNotThrowAnyException();
    }

    @Test
    void every_startup_read_of_the_events_and_the_counter_is_sent_at_local_or_majority_read_concern_whatever_the_client_sets() {
        List<Command> finds = startupFindsOverAClientThatReadsFromSecondariesAtLocalReadConcern();

        assertThat(finds).as("Read concern of every find the constructor sent: %s", finds).extracting(Command::readConcernLevel).containsOnly("local", "majority").contains("majority");
    }

    @Test
    void the_counter_is_read_once_at_local_read_concern_and_then_once_at_majority_read_concern() {
        List<Command> finds = startupFindsOverAClientThatReadsFromSecondariesAtLocalReadConcern();

        assertThat(finds).as("Finds of the counter the constructor sent: %s", finds).filteredOn(find -> EVENTS_POSITION.equals(find.collection()))
                .extracting(Command::readConcernLevel).containsExactly("local", "majority");
    }

    @Test
    void every_startup_read_of_the_events_and_the_counter_is_sent_to_the_primary_whatever_the_client_sets() {
        List<Command> finds = startupFindsOverAClientThatReadsFromSecondariesAtLocalReadConcern();

        // Over this test's connection the driver sends primaryPreferred for a primary read, and secondaryPreferred is the control
        assertThat(finds).as("Read preference of every find the constructor sent: %s", finds).extracting(ReactorMongoEventStoreMissingCounterTest::modeOf).isSubsetOf("primary", "primaryPreferred");
    }

    private List<Command> startupFindsOverAClientThatReadsFromSecondariesAtLocalReadConcern() {
        leaveThreeDcbEventsWithPositions();
        RecordingCommandListener commands = new RecordingCommandListener();
        MongoClientSettings settings = MongoClientSettings.builder().applyConnectionString(new ConnectionString(mongoDBContainer.getReplicaSetUrl()))
                .readPreference(ReadPreference.secondaryPreferred()).readConcern(ReadConcern.LOCAL).addCommandListener(commands).build();
        try (MongoClient lenient = MongoClients.create(settings);
             com.mongodb.reactivestreams.client.MongoClient reactiveLenient = com.mongodb.reactivestreams.client.MongoClients.create(settings)) {
            lenient.getDatabase(database.getName()).getCollection(EVENTS).find().first();
            assertThat(commands.commands("find", EVENTS)).as("Finds a plain read on the client sent, as a control that the listener sees what the client sets")
                    .singleElement().satisfies(find -> {
                        assertThat(find.readConcernLevel()).isEqualTo("local");
                        assertThat(modeOf(find)).isEqualTo("secondaryPreferred");
                    });
            commands.clear();

            newStore(new SimpleReactiveMongoDatabaseFactory(reactiveLenient, database.getName()), builder -> builder.eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB));

            List<Command> finds = commands.commands().stream().filter(command -> command.name().equals("find")
                    && (EVENTS.equals(command.collection()) || EVENTS_POSITION.equals(command.collection()))).toList();
            assertThat(finds).as("Finds the constructor sent to the events and the counter: %s", finds).extracting(Command::collection).contains(EVENTS, EVENTS_POSITION);
            return finds;
        }
    }

    private static String modeOf(Command command) {
        return command.document().containsKey("$readPreference") ? command.document().getDocument("$readPreference").getString("mode").getValue() : "primary";
    }

    private void setTheCounterIn(String collection, long position) {
        assertThat(database.getCollection(collection).replaceOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID), counter(position)).getModifiedCount())
                .as("Counter documents replaced in %s", collection).isEqualTo(1L);
    }

    private Object counterValue() {
        return counterIn(EVENTS_POSITION).get(DcbMarkerModel.COUNTER_POSITION);
    }

    private void storePositionOfEventAsString(String id, String position) {
        assertThat(database.getCollection(EVENTS).updateOne(new Document("id", id), new Document("$set", new Document("position", position))).getModifiedCount())
                .as("Events given the string position %s", position).isEqualTo(1L);
    }

    private void storeEveryPositionAsString() {
        database.getCollection(EVENTS).updateMany(new Document(), List.of(new Document("$set", new Document("position", new Document("$toString", "$position")))));
        assertThat(database.getCollection(EVENTS).countDocuments(new Document("position", new Document("$type", "string")))).as("Events with a string position").isEqualTo(3L);
    }

    private void insertRawEventWithPosition(String id, long streamVersion, Object position) {
        database.getCollection(EVENTS).insertOne(new Document("id", id).append("source", "urn:occurrent:test").append("type", DEPOSITED)
                .append("specversion", "1.0").append("streamid", "raw").append("streamversion", streamVersion).append("position", position));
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
        return newStore(databaseFactory, customize);
    }

    private ReactorMongoEventStore newStore(ReactiveMongoDatabaseFactory databaseFactory, UnaryOperator<EventStoreConfig.Builder> customize) {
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
