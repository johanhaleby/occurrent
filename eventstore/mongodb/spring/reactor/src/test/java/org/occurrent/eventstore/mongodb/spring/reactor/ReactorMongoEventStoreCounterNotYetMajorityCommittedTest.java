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
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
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
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A store refuses to start on a counter that the primary has lowered below the highest position when no majority read
 * can see that write yet. The server's {@code disableSnapshotting} fail point freezes what a majority read sees, so
 * the lowered counter stays visible to local reads alone. It needs a server started with {@code enableTestCommands}.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreCounterNotYetMajorityCommittedTest {

    private static final String EVENTS = "orders_v2";
    private static final String EVENTS_POSITION = DcbMarkerModel.positionCollectionName(EVENTS);
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    // enableTestCommands is what lets the server accept configureFailPoint. withCommand replaces the whole command
    // line, so the replica set name ReplicaSetReadyMongoDBContainer configures is repeated.
    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion()
                    .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    private MongoClient client;
    private com.mongodb.reactivestreams.client.MongoClient reactiveClient;
    private com.mongodb.reactivestreams.client.MongoClient reactiveClientThatWritesAtW1;
    private MongoDatabase database;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private ReactiveMongoDatabaseFactory databaseFactoryThatWritesAtW1;

    @BeforeEach
    void connect_to_a_database_of_its_own_with_a_second_client_that_does_not_wait_for_a_majority() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        String databaseName = "counternotmajority" + UUID.randomUUID().toString().replace("-", "");
        client = MongoClients.create(connectionString);
        database = client.getDatabase(databaseName);
        reactiveClient = com.mongodb.reactivestreams.client.MongoClients.create(connectionString);
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(reactiveClient, databaseName);
        // The store's createIndex waits for a majority when it creates an index, and that wait never ends while snapshotting is disabled
        reactiveClientThatWritesAtW1 = com.mongodb.reactivestreams.client.MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).writeConcern(WriteConcern.W1).build());
        databaseFactoryThatWritesAtW1 = new SimpleReactiveMongoDatabaseFactory(reactiveClientThatWritesAtW1, databaseName);
    }

    @AfterEach
    void switch_snapshotting_on_and_close_the_clients() {
        configureDisableSnapshotting("off");
        reactiveClientThatWritesAtW1.close();
        reactiveClient.close();
        client.close();
    }

    @Test
    void a_dcb_store_refuses_to_start_when_the_primary_has_lowered_the_counter_below_the_highest_position_and_a_majority_read_still_sees_the_old_counter() {
        newDcbStore(databaseFactory).append(List.of(taggedEventWithId("e1", DEPOSITED, ACCOUNT), taggedEventWithId("e2", DEPOSITED, ACCOUNT), taggedEventWithId("e3", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(counterRead(ReadConcern.MAJORITY)).as("Counter a majority read sees before snapshotting is disabled").isEqualTo(3L));
        configureDisableSnapshotting("alwaysOn");

        setTheCounterWithoutWaitingForAMajority(1L);

        assertThat(counterRead(ReadConcern.LOCAL)).as("Counter a local read sees after the write").isEqualTo(1L);
        assertThat(counterRead(ReadConcern.MAJORITY)).as("Counter a majority read sees after the write, with snapshotting disabled").isEqualTo(3L);
        assertThatThrownBy(() -> newDcbStore(databaseFactoryThatWritesAtW1)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position counter in '" + EVENTS_POSITION + "' is 1 (")
                .hasMessageContaining("the highest position in '" + EVENTS + "' is 3 (");
    }

    private long counterRead(ReadConcern readConcern) {
        Document counter = database.getCollection(EVENTS_POSITION).withReadConcern(readConcern)
                .find(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID)).maxTime(10, TimeUnit.SECONDS).first();
        return ((Number) counter.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
    }

    private void setTheCounterWithoutWaitingForAMajority(long position) {
        assertThat(database.getCollection(EVENTS_POSITION).withWriteConcern(WriteConcern.W1)
                .updateOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID), new Document("$set", new Document(DcbMarkerModel.COUNTER_POSITION, position))).getModifiedCount())
                .as("Counter documents lowered").isEqualTo(1L);
    }

    private void configureDisableSnapshotting(String mode) {
        client.getDatabase("admin").runCommand(new Document("configureFailPoint", "disableSnapshotting").append("mode", mode));
    }

    private static ReactorMongoEventStore newDcbStore(ReactiveMongoDatabaseFactory databaseFactory) {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        return new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), config);
    }
}
