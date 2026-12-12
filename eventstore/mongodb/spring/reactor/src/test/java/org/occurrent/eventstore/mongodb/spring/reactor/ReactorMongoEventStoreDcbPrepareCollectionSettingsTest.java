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
import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonReader;
import org.bson.BsonWriter;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistries;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.RecordingCommandListener;
import org.occurrent.testsupport.mongodb.RecordingCommandListener.Command;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A template whose {@code prepareCollection} only sets a read concern and a write concern, with no change of
 * namespace, has it applied to every collection a DCB read or append takes, including the position reservation, the
 * writes of an append and the reads inside a transaction. The driver ignores the concerns of a collection inside a
 * transaction, so there the hook is seen through the collections it prepared. The same holds for a codec registry the
 * hook sets. The store takes its own collection and copies the settings of the hook's collection onto it.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbPrepareCollectionSettingsTest {

    private static final String EVENTS = "events";
    private static final String POSITION = DcbMarkerModel.positionCollectionName(EVENTS);
    private static final String MARKERS = DcbMarkerModel.checkpointCollectionName(EVENTS);
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final RecordingCommandListener commands = new RecordingCommandListener();
    private MongoClient client;
    private RecordingTemplate template;
    private ReactorMongoEventStore store;

    @BeforeEach
    void create_the_event_store_on_a_template_that_sets_read_and_write_concern_when_it_prepares_a_collection() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        ReactiveMongoDatabaseFactory databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, connectionString.getDatabase());
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        template = new RecordingTemplate(databaseFactory);
        store = new ReactorMongoEventStore(template, config);
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT))).block(TIMEOUT);
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void prepares_the_markers_the_position_counter_and_the_events_when_it_reads_marker_versions() {
        template.preparedCollections.clear();

        store.read(BOUNDARY, DcbReadOptions.fromBeginning().withVersions()).block(TIMEOUT);

        assertThat(template.preparedCollections).as("Collections the template prepared").contains(MARKERS, POSITION, EVENTS);
    }

    @Test
    void prepares_the_markers_the_position_counter_and_the_events_when_it_appends_on_a_condition() {
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();
        template.preparedCollections.clear();

        store.append(List.of(taggedEventWithId("next", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT);

        assertThat(template.preparedCollections).as("Collections the template prepared").contains(MARKERS, POSITION, EVENTS);
    }

    @Test
    void reserves_the_positions_of_an_append_at_the_write_concern_the_template_sets_when_it_prepares_the_position_counter() {
        DcbConsistencyToken token = store.read(BOUNDARY).block(TIMEOUT).consistencyToken();
        commands.clear();

        store.append(List.of(taggedEventWithId("next", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT);

        List<Command> reservations = commands.commands("findAndModify", POSITION);
        assertThat(reservations).as("Reservations of positions: %s", commands.commands()).isNotEmpty();
        assertThat(reservations).as("Reservations of positions: %s", reservations)
                .allSatisfy(reservation -> assertThat(journaled(reservation)).as("Command: %s", reservation).isTrue());
    }

    @Test
    void reads_through_the_codec_registry_the_template_sets_when_it_prepares_a_collection() {
        CountingDocumentCodec codec = new CountingDocumentCodec();
        ReactorMongoEventStore storeOnCodecTemplate = storeWhoseTemplateSets(codec);
        int callsBeforeTheAct = codec.calls();

        List<String> ids = storeOnCodecTemplate.read(BOUNDARY).block(TIMEOUT).events().stream().map(CloudEvent::getId).toList();

        assertThat(ids).containsExactly("seed");
        assertThat(codec.calls()).as("Calls of the codec the template's hook set during the read").isGreaterThan(callsBeforeTheAct);
    }

    @Test
    void appends_through_the_codec_registry_the_template_sets_when_it_prepares_a_collection() {
        CountingDocumentCodec codec = new CountingDocumentCodec();
        ReactorMongoEventStore storeOnCodecTemplate = storeWhoseTemplateSets(codec);
        int callsBeforeTheAct = codec.calls();

        storeOnCodecTemplate.append(List.of(taggedEventWithId("next", DEPOSITED, ACCOUNT))).block(TIMEOUT);

        assertThat(codec.calls()).as("Calls of the codec the template's hook set during the append").isGreaterThan(callsBeforeTheAct);
        assertThat(store.read(BOUNDARY).block(TIMEOUT).events().stream().map(CloudEvent::getId).toList()).containsExactly("seed", "next");
    }

    private ReactorMongoEventStore storeWhoseTemplateSets(CountingDocumentCodec codec) {
        ReactiveMongoDatabaseFactory databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, new ConnectionString(mongoDBContainer.getReplicaSetUrl()).getDatabase());
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        ReactiveMongoTemplate codecTemplate = new ReactiveMongoTemplate(databaseFactory) {
            @Override
            protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
                return super.prepareCollection(collection).withCodecRegistry(
                        CodecRegistries.fromRegistries(CodecRegistries.fromCodecs(codec), MongoClientSettings.getDefaultCodecRegistry()));
            }
        };
        return new ReactorMongoEventStore(codecTemplate, config);
    }

    private static boolean journaled(Command command) {
        BsonDocument writeConcern = command.document().getDocument("writeConcern", new BsonDocument());
        return writeConcern.getBoolean("j", BsonBoolean.FALSE).getValue();
    }

    private static final class RecordingTemplate extends ReactiveMongoTemplate {
        private final Set<String> preparedCollections = ConcurrentHashMap.newKeySet();

        RecordingTemplate(ReactiveMongoDatabaseFactory databaseFactory) {
            super(databaseFactory);
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            preparedCollections.add(collection.getNamespace().getCollectionName());
            return super.prepareCollection(collection).withReadConcern(ReadConcern.MAJORITY).withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
        }
    }

    private static final class CountingDocumentCodec implements Codec<Document> {
        private final DocumentCodec delegate = new DocumentCodec();
        private final AtomicInteger calls = new AtomicInteger();

        int calls() {
            return calls.get();
        }

        @Override
        public Document decode(BsonReader reader, DecoderContext decoderContext) {
            calls.incrementAndGet();
            return delegate.decode(reader, decoderContext);
        }

        @Override
        public void encode(BsonWriter writer, Document value, EncoderContext encoderContext) {
            calls.incrementAndGet();
            delegate.encode(writer, value, encoderContext);
        }

        @Override
        public Class<Document> getEncoderClass() {
            return Document.class;
        }
    }
}
