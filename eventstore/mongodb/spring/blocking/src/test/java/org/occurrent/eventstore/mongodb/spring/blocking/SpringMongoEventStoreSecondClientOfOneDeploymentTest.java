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
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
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
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.occurrent.tck.ConformanceEvents.event;

/**
 * A second client on the same replica set can use the same events collection.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreSecondClientOfOneDeploymentTest {

    private static final String EVENTS = "events";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private MongoClient otherClient;
    private MongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client_and_a_second_client_to_the_same_deployment() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        otherClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SimpleMongoClientDatabaseFactory(client, database);
    }

    @AfterEach
    void close_both_clients() {
        otherClient.close();
        client.close();
    }

    @Test
    void two_clients_on_the_same_replica_set_can_write_and_read_the_same_event() {
        AtomicReference<SpringMongoEventStore> store = new AtomicReference<>();

        assertThatCode(() -> store.set(new SpringMongoEventStore(new Template(databaseFactory, otherClient.getDatabase(database)), config())))
                .as("Construction over a template that answers the collections of a second client of the same deployment")
                .doesNotThrowAnyException();

        store.get().write("stream", WriteCondition.anyStreamVersion(), List.of(event("written", "Happened")));
        try (CatchupReadScope scope = store.get().openCatchupReadScope(null);
             Stream<CloudEvent> events = scope.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            assertThat(events.map(CloudEvent::getId).toList())
                    .as("Stream events replayed by the factory client")
                    .containsExactly("written");
        }
        assertThat(store.get().read("stream").events().map(CloudEvent::getId).toList())
                .as("Events of the stream read back after a stream write")
                .containsExactly("written");
    }

    private EventStoreConfig config() {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static final class Template extends MongoTemplate {
        private final MongoDatabase sameDatabaseOfTheOtherClient;

        Template(MongoDatabaseFactory databaseFactory, MongoDatabase sameDatabaseOfTheOtherClient) {
            super(databaseFactory);
            this.sameDatabaseOfTheOtherClient = sameDatabaseOfTheOtherClient;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return sameDatabaseOfTheOtherClient.getCollection(collection.getNamespace().getCollectionName());
        }
    }
}
