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
import com.mongodb.ReadConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.RecordingCommandListener;
import org.occurrent.testsupport.mongodb.RecordingCommandListener.Command;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A plain DCB read, outside a transaction, applies what the store's template does to a collection it prepares, so a
 * template that sets a read concern in its {@code prepareCollection} reaches the reads of the markers, the position
 * counter and the events.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbPrepareCollectionTest {

    private static final String COLLECTION = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));
    private static final Set<String> READS = Set.of("find", "aggregate", "count", "distinct");

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final RecordingCommandListener commands = new RecordingCommandListener();
    private MongoClient client;
    private SpringMongoEventStore store;

    @BeforeEach
    void create_the_event_store_on_a_template_that_sets_read_concern_majority_when_it_prepares_a_collection() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        MongoDatabaseFactory databaseFactory = new SimpleMongoClientDatabaseFactory(client, connectionString.getDatabase());
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(COLLECTION)
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        store = new SpringMongoEventStore(new MajorityReadConcernTemplate(databaseFactory), config);
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT)));
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void sends_the_reads_of_the_markers_the_position_counter_and_the_events_at_the_read_concern_the_template_sets_when_it_prepares_a_collection() {
        commands.clear();

        List<String> ids = store.read(BOUNDARY).events().stream().map(event -> event.getId()).toList();

        assertThat(ids).as("Ids a read returns").containsExactly("seed");
        for (String collection : List.of(DcbMarkerModel.checkpointCollectionName(COLLECTION), DcbMarkerModel.positionCollectionName(COLLECTION), COLLECTION)) {
            List<Command> reads = commands.commands().stream().filter(command -> collection.equals(command.collection()) && READS.contains(command.name())).toList();
            assertThat(reads).as("Reads of %s, which should be at least one: %s", collection, commands.commands()).isNotEmpty();
            assertThat(reads).as("Read concern levels of the reads of %s: %s", collection, reads).extracting(Command::readConcernLevel).containsOnly("majority");
        }
    }

    private static final class MajorityReadConcernTemplate extends MongoTemplate {
        MajorityReadConcernTemplate(MongoDatabaseFactory databaseFactory) {
            super(databaseFactory);
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return super.prepareCollection(collection).withReadConcern(ReadConcern.MAJORITY);
        }
    }
}
