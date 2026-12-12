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
import org.occurrent.eventstore.api.reactor.EventStream;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.filter.Filter;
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
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.occurrent.tck.ConformanceEvents.event;

/**
 * A second client on the same replica set can use the same events collection.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreSecondClientOfOneDeploymentTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private MongoClient otherClient;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client_and_a_second_client_to_the_same_deployment() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        otherClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
    }

    @AfterEach
    void close_both_clients() {
        otherClient.close();
        client.close();
    }

    @Test
    void two_clients_on_the_same_replica_set_can_write_and_read_the_same_event() {
        AtomicReference<ReactorMongoEventStore> store = new AtomicReference<>();

        assertThatCode(() -> store.set(new ReactorMongoEventStore(new Template(databaseFactory, otherClient.getDatabase(database)), config())))
                .as("Construction over a template that answers the collections of a second client of the same deployment")
                .doesNotThrowAnyException();

        store.get().write("stream", WriteCondition.anyStreamVersion(), Flux.just(event("written", "Happened"))).block(TIMEOUT);
        List<String> replayed = Mono.usingWhen(store.get().openCatchupReadScope(null),
                scope -> scope.readInPositionOrder(Filter.all(), PositionRange.fromBeginning()).map(CloudEvent::getId).collectList(),
                CatchupReadScope::close).block(TIMEOUT);
        assertThat(replayed).as("Stream events replayed by the factory client").containsExactly("written");
        assertThat(store.get().read("stream").flatMapMany(EventStream::events).map(CloudEvent::getId).collectList().block(TIMEOUT))
                .as("Events of the stream read back after a stream write")
                .containsExactly("written");
    }

    private EventStoreConfig config() {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static final class Template extends ReactiveMongoTemplate {
        private final MongoDatabase sameDatabaseOfTheOtherClient;

        Template(ReactiveMongoDatabaseFactory databaseFactory, MongoDatabase sameDatabaseOfTheOtherClient) {
            super(databaseFactory);
            this.sameDatabaseOfTheOtherClient = sameDatabaseOfTheOtherClient;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return sameDatabaseOfTheOtherClient.getCollection(collection.getNamespace().getCollectionName());
        }
    }
}
