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
import com.mongodb.reactivestreams.client.MongoDatabase;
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
import org.reactivestreams.Publisher;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * The store must refuse a second deployment even when the database and collection names match.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreStreamWritesOfAnotherDeploymentTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";

    @Container
    private static final MongoDBContainer ownDeployment =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @Container
    private static final MongoDBContainer otherDeployment = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(ownDeployment));

    private MongoClient client;
    private MongoClient otherClient;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client_to_each_deployment() {
        ConnectionString connectionString = new ConnectionString(ownDeployment.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        otherClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(new ConnectionString(otherDeployment.getReplicaSetUrl())).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
    }

    @AfterEach
    void drop_the_database_of_the_second_deployment_and_close_both_clients() {
        block(otherClient.getDatabase(database).drop());
        otherClient.close();
        client.close();
    }

    @Test
    void refuses_to_start_a_store_with_the_stream_and_dcb_capabilities_when_the_template_answers_the_event_collection_of_another_deployment() {
        block(otherClient.getDatabase(database).getCollection(EVENTS).insertOne(new Document("_id", "damaged").append("position", "1")));
        assertRefusedToStart(config(EventStoreCapability.STREAM, EventStoreCapability.DCB));
    }

    @Test
    void refuses_to_start_a_store_with_only_the_dcb_capability_when_the_template_answers_the_event_collection_of_another_deployment() {
        writeHistoryOnTheOtherDeployment();

        assertRefusedToStart(config(EventStoreCapability.DCB));
    }

    @Test
    void refuses_to_start_a_store_with_only_the_stream_capability_when_the_template_answers_the_event_collection_of_another_deployment() {
        writeHistoryOnTheOtherDeployment();

        assertRefusedToStart(config(EventStoreCapability.STREAM));
    }

    private void writeHistoryOnTheOtherDeployment() {
        var previousFactory = new SimpleReactiveMongoDatabaseFactory(otherClient, database);
        var previousStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(previousFactory), configFor(previousFactory, EventStoreCapability.DCB));
        previousStore.append(List.of(taggedEventWithId("deposited", "Deposited", "account:a1"))).block(TIMEOUT);
    }

    private void assertRefusedToStart(EventStoreConfig config) {
        assertThatThrownBy(() -> new ReactorMongoEventStore(templateAnsweringTheOtherDeployment(), config))
                .as("Construction over a template that answers the event collection of a second deployment holding an event")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("prepareCollection").hasMessageContaining(database + "." + EVENTS)
                .hasMessageContaining("cannot verify that both clients reach the same collection");
    }

    private Template templateAnsweringTheOtherDeployment() {
        return new Template(databaseFactory, otherClient.getDatabase(database));
    }

    private EventStoreConfig config(EventStoreCapability capability, EventStoreCapability... more) {
        return configFor(databaseFactory, capability, more);
    }

    private EventStoreConfig configFor(ReactiveMongoDatabaseFactory databaseFactory, EventStoreCapability capability, EventStoreCapability... more) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(capability, more)
                .requireRepairedEvents(true)
                .build();
    }

    private static <T> T block(Publisher<T> publisher) {
        return Mono.from(publisher).block(TIMEOUT);
    }

    private static final class Template extends ReactiveMongoTemplate {
        private final MongoDatabase sameNamespaceOfTheOtherDeployment;

        Template(ReactiveMongoDatabaseFactory databaseFactory, MongoDatabase sameNamespaceOfTheOtherDeployment) {
            super(databaseFactory);
            this.sameNamespaceOfTheOtherDeployment = sameNamespaceOfTheOtherDeployment;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return sameNamespaceOfTheOtherDeployment.getCollection(collection.getNamespace().getCollectionName());
        }
    }
}
