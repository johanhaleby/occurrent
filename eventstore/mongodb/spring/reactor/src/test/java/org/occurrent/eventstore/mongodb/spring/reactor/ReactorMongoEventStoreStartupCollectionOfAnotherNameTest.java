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
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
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
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB store refuses to start over a template whose {@code prepareCollection} answers the event collection under
 * another name, since a DCB command must run on the collection its consistency token names.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreStartupCollectionOfAnotherNameTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";
    private static final String ANOTHER_NAME = "events_elsewhere";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void refuses_to_start_when_the_template_answers_the_event_collection_under_another_name_in_the_same_database() {
        new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), config()).append(List.of(taggedEventWithId("seed", "Deposited", "account:a1"))).block(TIMEOUT);
        RenamingTemplate template = new RenamingTemplate(databaseFactory);

        assertThatThrownBy(() -> new ReactorMongoEventStore(template, config()))
                .as("Construction over a template that answers the event collection under another name")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(RenamingTemplate.class.getName())
                .hasMessageContaining(database + "." + EVENTS)
                .hasMessageContaining(database + "." + ANOTHER_NAME);
    }

    private EventStoreConfig config() {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private final class RenamingTemplate extends ReactiveMongoTemplate {
        RenamingTemplate(ReactiveMongoDatabaseFactory databaseFactory) {
            super(databaseFactory);
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return EVENTS.equals(collection.getNamespace().getCollectionName()) ? client.getDatabase(database).getCollection(ANOTHER_NAME) : super.prepareCollection(collection);
        }
    }
}
