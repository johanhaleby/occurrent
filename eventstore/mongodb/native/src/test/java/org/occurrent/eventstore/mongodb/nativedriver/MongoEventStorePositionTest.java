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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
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
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStorePositionTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String EVENT_COLLECTION = "events";
    private static final String POSITION_INDEX = "position_1";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.droppingTheDatabaseIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private String databaseName;
    private ListAppender<ILoggingEvent> logAppender;
    private Logger storeLogger;

    @BeforeEach
    void create_mongo_client_and_capture_the_store_log() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".position");
        mongoClient = MongoClients.create(connectionString);
        databaseName = requireNonNull(connectionString.getDatabase());

        logAppender = new ListAppender<>();
        logAppender.start();
        storeLogger = (Logger) LoggerFactory.getLogger(MongoEventStore.class);
        storeLogger.addAppender(logAppender);
    }

    @AfterEach
    void close_mongo_client_and_release_the_log() {
        storeLogger.detachAppender(logAppender);
        logAppender.stop();
        mongoClient.close();
    }

    @Test
    void position_index_is_created_when_stream_position_is_enabled_for_a_stream_only_store() {
        newEventStore(eventStoreConfig(STREAM).withStreamPosition().build());

        assertThat(indexNames()).contains(POSITION_INDEX);
    }

    @Test
    void position_index_is_not_created_for_a_stream_only_store_without_position() {
        newEventStore(eventStoreConfig(STREAM).withoutStreamPosition().build());

        assertThat(indexNames()).doesNotContain(POSITION_INDEX);
    }

    @Test
    void combining_dcb_with_an_explicit_stream_position_opt_out_fails_fast() {
        assertThatThrownBy(() -> eventStoreConfig(STREAM, DCB).withoutStreamPosition().build())
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot disable stream position when the DCB capability is enabled");
    }

    @Test
    void startup_guard_logs_a_warning_by_default_when_position_is_enabled_against_an_unbackfilled_collection() {
        // Seed a collection with a stream event written by a position-less store, mirroring an existing deployment
        // that has not yet run the position backfill migration.
        newEventStore(eventStoreConfig(STREAM).withoutStreamPosition().build())
                .write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("PreExistingEvent")));

        // Flipping stream position on against the pre-existing, unpositioned history must not throw by default (WARN).
        MongoEventStore eventStore = newEventStore(eventStoreConfig(STREAM).withStreamPosition().build());

        // New writes still get a position; the guard only warns, it never blocks startup or new writes.
        eventStore.write("stream:2", WriteCondition.anyStreamVersion(), List.of(event("NewEvent")));
        CloudEvent newEvent = eventStore.read("stream:2").events().findFirst().orElseThrow();
        assertThat(newEvent.getExtensionNames()).contains(OccurrentCloudEventExtension.POSITION);
    }

    @Test
    void startup_guard_fails_fast_when_configured_to_require_backfilled_position() {
        newEventStore(eventStoreConfig(STREAM).withoutStreamPosition().build())
                .write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("PreExistingEvent")));

        assertThatThrownBy(() -> newEventStore(eventStoreConfig(STREAM).withStreamPosition().requireBackfilledPosition(true).build()))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require backfilled positions")
                .hasMessageContaining("doc/runbooks/position-backfill.md");
    }

    @Test
    void startup_guard_warns_and_starts_a_stream_only_store_with_stream_position_over_an_unpositioned_event() {
        seedUnpositionedEvent(EVENT_COLLECTION);

        MongoEventStore eventStore = newEventStore(eventStoreConfig(STREAM).withStreamPosition().build());

        assertThat(eventStore.writesPosition()).isTrue();
        assertThat(warnings()).anySatisfy(message -> assertThat(message).contains("position-ordered reads and position-based catch-up skip"));
    }

    @Test
    void startup_guard_refuses_to_start_a_dcb_store_over_an_unpositioned_event_by_default() {
        seedUnpositionedEvent(EVENT_COLLECTION);

        assertThatThrownBy(() -> newEventStore(eventStoreConfig(STREAM, DCB).build()))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require backfilled positions")
                .hasMessageContaining("requireBackfilledPosition(false)");
    }

    @Test
    void startup_guard_warns_and_starts_a_dcb_store_over_an_unpositioned_event_when_require_backfilled_position_is_turned_off() {
        seedUnpositionedEvent(EVENT_COLLECTION);

        MongoEventStore eventStore = newEventStore(eventStoreConfig(STREAM, DCB).requireBackfilledPosition(false).build());

        assertThat(eventStore.writesPosition()).isTrue();
        assertThat(warnings()).anySatisfy(message -> assertThat(message).contains("position-ordered reads and position-based catch-up skip"));
    }

    @Test
    void a_dcb_store_and_a_stream_only_store_on_separate_collections_both_start_when_only_the_stream_collection_holds_an_unpositioned_event() {
        seedUnpositionedEvent("stream_events");

        MongoEventStore streamStore = newEventStore("stream_events", eventStoreConfig(STREAM).withStreamPosition().build());
        MongoEventStore dcbStore = newEventStore("dcb_events", eventStoreConfig(STREAM, DCB).build());

        CloudEvent appended = taggedEvent("DcbEvent");
        dcbStore.append(List.of(appended));

        assertThat(streamStore.writesPosition()).isTrue();
        assertThat(warnings()).anySatisfy(message -> assertThat(message).contains("'stream_events'"));
        assertThat(dcbStore.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId)).containsExactly(appended.getId());
    }

    @Test
    void startup_guard_does_not_fire_when_all_existing_events_are_already_positioned() {
        MongoEventStore eventStore = newEventStore(eventStoreConfig(STREAM).withStreamPosition().build());
        eventStore.write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("PositionedEvent")));
        CloudEvent written = eventStore.read("stream:1").events().findFirst().orElseThrow();
        long writtenPosition = OccurrentCloudEventExtension.getPosition(written);

        // Re-opening the store against the same, fully positioned collection must not fail even with a hard-fail guard,
        // and its high-watermark must still reflect the pre-existing write rather than resetting.
        MongoEventStore reopened = newEventStore(eventStoreConfig(STREAM).withStreamPosition().requireBackfilledPosition(true).build());
        assertThat(reopened.currentPosition()).isEqualTo(writtenPosition);
    }

    @Test
    void position_is_turned_off_on_an_existing_unpositioned_store_when_it_was_not_enabled_explicitly() {
        newEventStore(eventStoreConfig(STREAM).withoutStreamPosition().build())
                .write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("PreExistingEvent")));

        // Default (not explicit) position over a collection that already has unpositioned events turns itself off,
        // rather than building the position index over the whole collection at startup.
        MongoEventStore defaulted = newEventStore(eventStoreConfig(STREAM).build());
        assertThat(defaulted.writesPosition()).isFalse();
        assertThat(indexNames()).doesNotContain(POSITION_INDEX);
    }

    @Test
    void position_stays_on_by_default_for_an_empty_store() {
        MongoEventStore defaulted = newEventStore(eventStoreConfig(STREAM).build());
        assertThat(defaulted.writesPosition()).isTrue();
    }

    @Test
    void position_stays_on_by_default_once_the_store_has_positioned_events() {
        newEventStore(eventStoreConfig(STREAM).build())
                .write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("PositionedEvent")));

        // Re-opening a store whose events already have positions keeps position on.
        MongoEventStore reopened = newEventStore(eventStoreConfig(STREAM).build());
        assertThat(reopened.writesPosition()).isTrue();
    }

    private MongoEventStore newEventStore(EventStoreConfig config) {
        return newEventStore(EVENT_COLLECTION, config);
    }

    private MongoEventStore newEventStore(String collectionName, EventStoreConfig config) {
        return new MongoEventStore(mongoClient, databaseName, collectionName, config);
    }

    private void seedUnpositionedEvent(String collectionName) {
        newEventStore(collectionName, eventStoreConfig(STREAM).withoutStreamPosition().build())
                .write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("PreExistingEvent")));
    }

    private List<String> warnings() {
        return logAppender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .toList();
    }

    private static CloudEvent taggedEvent(String type) {
        return DcbCloudEvents.withTags(event(type), List.of(Tag.parse("name:1")));
    }

    private List<String> indexNames() {
        MongoDatabase database = mongoClient.getDatabase(databaseName);
        MongoCollection<Document> collection = database.getCollection(EVENT_COLLECTION);
        return collection.listIndexes(Document.class).map(index -> index.getString("name")).into(new ArrayList<>());
    }

    private EventStoreConfig.Builder eventStoreConfig(org.occurrent.eventstore.api.EventStoreCapability capability, org.occurrent.eventstore.api.EventStoreCapability... additionalCapabilities) {
        return new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(capability, additionalCapabilities);
    }

    private static CloudEvent event(String type) {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(SOURCE)
                .withType(type)
                .withData("{}".getBytes(UTF_8))
                .build();
    }
}
