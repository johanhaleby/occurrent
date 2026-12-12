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
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.cloudevents.CloudEvent;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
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
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB read runs on the store's client, so the {@code timeoutMS} of that client bounds it, also when the template's
 * {@code prepareCollection} answers a collection of a second client that has no timeout.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbReadTimeoutOfTheStoresClientTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final Queue<String> findsOfTheStoresClient = new ConcurrentLinkedQueue<>();
    private final Queue<String> commandsOfTheOtherClient = new ConcurrentLinkedQueue<>();
    private MongoClient client;
    private MongoClient otherClient;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client_with_a_timeout_and_a_second_client_without_one_that_both_record_the_commands_they_start() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        CommandListener storesRecorder = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                if ("find".equals(event.getCommandName()) && event.getCommand().get("find") instanceof BsonString collection) {
                    findsOfTheStoresClient.add(collection.getValue() + (event.getCommand().isNumber("maxTimeMS") ? " maxTimeMS=" + event.getCommand().getNumber("maxTimeMS").longValue() : " without maxTimeMS"));
                }
            }
        };
        CommandListener otherRecorder = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                commandsOfTheOtherClient.add(event.getCommandName());
            }
        };
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).timeout(60, TimeUnit.SECONDS).addCommandListener(storesRecorder).build());
        otherClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(otherRecorder).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
    }

    @AfterEach
    void close_both_clients() {
        otherClient.close();
        client.close();
    }

    @Test
    void a_dcb_read_sends_its_find_with_the_timeout_of_the_stores_client_and_sends_the_second_client_no_command() {
        ReactorMongoEventStore store = new ReactorMongoEventStore(new OtherClientTemplate(databaseFactory, otherClient.getDatabase(database)), config());
        store.append(List.of(taggedEventWithId("seed", "Deposited", "account:a1"))).block(TIMEOUT);
        findsOfTheStoresClient.clear();
        commandsOfTheOtherClient.clear();

        List<String> ids = store.read(DcbCriteria.all()).block(TIMEOUT).events().stream().map(CloudEvent::getId).toList();

        assertThat(ids).as("Events of the read").containsExactly("seed");
        assertThat(findsOfTheStoresClient).as("Finds on the event collection by the store's client, with their maxTimeMS")
                .anyMatch(find -> find.startsWith(EVENTS + " maxTimeMS="));
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    private EventStoreConfig config() {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static final class OtherClientTemplate extends ReactiveMongoTemplate {
        private final MongoDatabase sameDatabaseOfTheOtherClient;

        OtherClientTemplate(ReactiveMongoDatabaseFactory databaseFactory, MongoDatabase sameDatabaseOfTheOtherClient) {
            super(databaseFactory);
            this.sameDatabaseOfTheOtherClient = sameDatabaseOfTheOtherClient;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return sameDatabaseOfTheOtherClient.getCollection(collection.getNamespace().getCollectionName());
        }
    }
}
