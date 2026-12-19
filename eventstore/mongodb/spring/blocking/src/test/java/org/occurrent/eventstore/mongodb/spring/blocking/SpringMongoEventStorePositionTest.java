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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.StreamSupport;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStorePositionTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String EVENT_COLLECTION = "events";
    private static final String POSITION_INDEX = "position_1";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.droppingTheDatabaseIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoTemplate mongoTemplate;
    private MongoTransactionManager mongoTransactionManager;
    private ListAppender<ILoggingEvent> logAppender;
    private Logger storeLogger;

    @BeforeEach
    void create_mongo_template_and_capture_the_store_log() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".stream_position");
        MongoClient mongoClient = MongoClients.create(connectionString);
        mongoTemplate = new MongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        mongoTransactionManager = new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase())));

        logAppender = new ListAppender<>();
        logAppender.start();
        storeLogger = (Logger) LoggerFactory.getLogger(SpringMongoEventStore.class);
        storeLogger.addAppender(logAppender);
    }

    @AfterEach
    void release_the_log() {
        storeLogger.detachAppender(logAppender);
        logAppender.stop();
    }

    @Test
    void the_position_index_exists_when_stream_position_is_enabled_on_a_stream_only_store() {
        new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withStreamPosition().build());

        assertThat(indexNames()).contains(POSITION_INDEX);
        assertThat(index(POSITION_INDEX))
                .containsEntry("key", new Document("position", 1))
                .containsEntry("unique", true)
                .containsEntry("sparse", true);
    }

    @Test
    void the_position_index_does_not_exist_when_stream_position_is_opted_out_on_a_stream_only_store() {
        SpringMongoEventStore eventStore = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withoutStreamPosition().build());

        eventStore.write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("NameDefined")));

        assertThat(indexNames()).doesNotContain(POSITION_INDEX);
    }

    @Test
    void combining_stream_position_opt_out_with_dcb_fails_fast_at_build_time() {
        assertThatThrownBy(() -> configBuilder(STREAM, DCB).withoutStreamPosition().build())
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("Cannot disable stream position when the DCB capability is enabled; a combined store must position everything.");
    }

    @Test
    void startup_logs_a_warning_but_does_not_fail_when_unpositioned_events_exist_and_backfill_is_not_required() {
        SpringMongoEventStore optedOut = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withoutStreamPosition().build());
        optedOut.write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("NameDefined")));

        // Re-opening the same collection with stream position now enabled must not fail (default is WARN, not fail),
        // even though the existing event lacks a position.
        SpringMongoEventStore positioned = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withStreamPosition().build());
        assertThat(positioned.writesPosition()).isTrue();
    }

    @Test
    void position_is_turned_off_on_an_existing_unpositioned_store_when_it_was_not_enabled_explicitly() {
        SpringMongoEventStore optedOut = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withoutStreamPosition().build());
        optedOut.write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("NameDefined")));

        // Default (not explicit) position over a collection that already has unpositioned events turns itself off,
        // rather than building the position index over the whole collection at startup.
        SpringMongoEventStore defaulted = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).build());
        assertThat(defaulted.writesPosition()).isFalse();
        assertThat(indexNames()).doesNotContain("position_1");
    }

    @Test
    void position_stays_on_by_default_for_an_empty_store() {
        SpringMongoEventStore defaulted = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).build());
        assertThat(defaulted.writesPosition()).isTrue();
    }

    @Test
    void position_stays_on_by_default_once_the_store_has_positioned_events() {
        SpringMongoEventStore first = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).build());
        first.write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("NameDefined")));

        // Re-opening a store whose events already have positions keeps position on.
        SpringMongoEventStore reopened = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).build());
        assertThat(reopened.writesPosition()).isTrue();
    }

    @Test
    void startup_fails_hard_when_unpositioned_events_exist_and_backfill_is_required() {
        SpringMongoEventStore optedOut = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withoutStreamPosition().build());
        optedOut.write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("NameDefined")));

        assertThatThrownBy(() -> new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withStreamPosition().requireBackfilledPosition(true).build()))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require backfilled positions")
                .hasMessageContaining("doc/runbooks/position-backfill.md");
    }

    @Test
    void startup_warns_and_starts_a_stream_only_store_with_stream_position_over_an_unpositioned_event() {
        seedUnpositionedEvent(EVENT_COLLECTION);

        SpringMongoEventStore positioned = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).withStreamPosition().build());

        assertThat(positioned.writesPosition()).isTrue();
        assertThat(warnings()).anySatisfy(message -> assertThat(message).contains("position-ordered reads and position-based catch-up skip"));
    }

    @Test
    void startup_refuses_to_start_a_dcb_store_over_an_unpositioned_event_by_default() {
        seedUnpositionedEvent(EVENT_COLLECTION);

        assertThatThrownBy(() -> new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM, DCB).build()))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require backfilled positions")
                .hasMessageContaining("requireBackfilledPosition(false)");
    }

    @Test
    void startup_warns_and_starts_a_dcb_store_over_an_unpositioned_event_when_require_backfilled_position_is_turned_off() {
        seedUnpositionedEvent(EVENT_COLLECTION);

        SpringMongoEventStore eventStore = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM, DCB).requireBackfilledPosition(false).build());

        assertThat(eventStore.writesPosition()).isTrue();
        assertThat(warnings()).anySatisfy(message -> assertThat(message).contains("position-ordered reads and position-based catch-up skip"));
    }

    @Test
    void a_dcb_store_and_a_stream_only_store_on_separate_collections_both_start_when_only_the_stream_collection_holds_an_unpositioned_event() {
        seedUnpositionedEvent("stream_events");

        SpringMongoEventStore streamStore = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).eventStoreCollectionName("stream_events").withStreamPosition().build());
        SpringMongoEventStore dcbStore = new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM, DCB).eventStoreCollectionName("dcb_events").build());

        CloudEvent appended = DcbCloudEvents.withTags(event("DcbEvent"), List.of(Tag.parse("name:1")));
        dcbStore.append(List.of(appended));

        assertThat(streamStore.writesPosition()).isTrue();
        assertThat(warnings()).anySatisfy(message -> assertThat(message).contains("'stream_events'"));
        assertThat(dcbStore.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId)).containsExactly(appended.getId());
    }

    private void seedUnpositionedEvent(String collectionName) {
        new SpringMongoEventStore(mongoTemplate, configBuilder(STREAM).eventStoreCollectionName(collectionName).withoutStreamPosition().build())
                .write("stream:1", WriteCondition.anyStreamVersion(), List.of(event("NameDefined")));
    }

    private List<String> warnings() {
        return logAppender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .toList();
    }

    private List<String> indexNames() {
        return StreamSupport.stream(mongoTemplate.getCollection(EVENT_COLLECTION).listIndexes(Document.class).spliterator(), false)
                .map(index -> index.getString("name"))
                .toList();
    }

    private Document index(String name) {
        return StreamSupport.stream(mongoTemplate.getCollection(EVENT_COLLECTION).listIndexes(Document.class).spliterator(), false)
                .filter(index -> name.equals(index.getString("name")))
                .findFirst()
                .orElseThrow();
    }

    private EventStoreConfig.Builder configBuilder(org.occurrent.eventstore.api.EventStoreCapability capability, org.occurrent.eventstore.api.EventStoreCapability... additionalCapabilities) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENT_COLLECTION)
                .transactionConfig(mongoTransactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(capability, additionalCapabilities);
    }

    private static CloudEvent event(String type) {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(SOURCE)
                .withType(type)
                .withTime(OffsetDateTime.now())
                .withData("{}".getBytes(UTF_8))
                .build();
    }
}
