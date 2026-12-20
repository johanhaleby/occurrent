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

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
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
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.POSITION;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_ID;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_VERSION;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A stream write that is retried must not store its events at positions below an event of the same stream that has a
 * lower stream version. The race is forced with a {@code failCommand} fail point that holds one command of writer A
 * while writer B writes the next version, rather than by racing threads.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreStreamWriteRetryPositionTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String WRITER_A = "writerA";
    private static final String EVENTS = "events";
    private static final int NO_SUCH_TRANSACTION = 251;
    // Long enough for writer B to commit while writer A's command is held, the hold is not released earlier
    private static final int HOLD_WRITER_A_COMMAND_MILLIS = 4000;

    // enableTestCommands is what lets the server accept configureFailPoint. withCommand replaces the whole command
    // line, so the replica set name ReplicaSetReadyMongoDBContainer configures is repeated.
    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion()
                    .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient writerBClient;
    private MongoClient writerAClient;
    private String databaseName;
    private MongoEventStore writerAStore;
    private MongoEventStore writerBStore;

    @BeforeEach
    void create_one_event_store_per_writer() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".streamwriteretryposition");
        databaseName = requireNonNull(connectionString.getDatabase());
        writerBClient = MongoClients.create(connectionString);
        writerAClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).applicationName(WRITER_A).build());
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .build();
        writerAStore = new MongoEventStore(writerAClient, databaseName, EVENTS, eventStoreConfig);
        writerBStore = new MongoEventStore(writerBClient, databaseName, EVENTS, eventStoreConfig);
    }

    @AfterEach
    void switch_off_fail_point_and_close_clients() {
        try {
            writerBClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
        } finally {
            writerAClient.close();
            writerBClient.close();
        }
    }

    @Test
    void a_retried_any_stream_version_write_stores_its_events_above_the_events_with_a_lower_stream_version() throws Exception {
        // Given
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("Seed")));
        holdTheNextCommandOfWriterA("insert", new Document());

        // When
        CompletableFuture<?> writerA = CompletableFuture.runAsync(() -> writerAStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("A"))));
        awaitTheCommandOfWriterAToBeHeld("insert");
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("B")));
        writerA.get(60, TimeUnit.SECONDS);

        // Then
        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L, 3L);
    }

    @Test
    void an_any_stream_version_write_whose_stream_version_read_is_held_while_another_writer_commits_stores_its_events_above_that_writers() throws Exception {
        // Given
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("Seed")));
        holdTheNextCommandOfWriterA("find", new Document());

        // When
        CompletableFuture<?> writerA = CompletableFuture.runAsync(() -> writerAStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("A"))));
        awaitTheCommandOfWriterAToBeHeld("find");
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("B")));
        writerA.get(60, TimeUnit.SECONDS);

        // Then
        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L, 3L);
    }

    @Test
    void a_write_that_the_driver_reruns_after_a_transient_transaction_error_stores_its_events_above_the_events_with_a_lower_stream_version() throws Exception {
        // Given
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("Seed")));
        // Not a write conflict, which the store translates itself, so the driver's withTransaction is what reruns the write
        holdTheNextCommandOfWriterA("insert", new Document("errorCode", NO_SUCH_TRANSACTION).append("errorLabels", List.of("TransientTransactionError")));

        // When
        CompletableFuture<?> writerA = CompletableFuture.runAsync(() -> writerAStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("A"))));
        awaitTheCommandOfWriterAToBeHeld("insert");
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), List.of(event("B")));
        writerA.get(60, TimeUnit.SECONDS);

        // Then
        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L, 3L);
    }

    private void holdTheNextCommandOfWriterA(String command, Document failure) {
        Document data = new Document("failCommands", List.of(command))
                .append("blockConnection", true)
                .append("blockTimeMS", HOLD_WRITER_A_COMMAND_MILLIS)
                // A fail point on find also holds the findAndModify that reserves positions, on another collection
                .append("namespace", databaseName + "." + EVENTS)
                .append("appName", WRITER_A);
        data.putAll(failure);
        writerBClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1)).append("data", data));
    }

    private void awaitTheCommandOfWriterAToBeHeld(String command) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            List<Document> heldCommands = new ArrayList<>();
            writerBClient.getDatabase("admin")
                    .aggregate(List.of(
                            new Document("$currentOp", new Document("allUsers", true)),
                            new Document("$match", new Document("appName", WRITER_A).append("command." + command, EVENTS))))
                    .into(heldCommands);
            if (!heldCommands.isEmpty()) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("The " + command + " of writer A was never held");
            }
            Thread.sleep(10);
        }
    }

    private List<Long> streamVersionsInPositionOrder() {
        List<Long> streamVersions = new ArrayList<>();
        writerBClient.getDatabase(databaseName).getCollection(EVENTS)
                .find(new Document(STREAM_ID, "stream"))
                .sort(new Document(POSITION, 1))
                .forEach(document -> streamVersions.add(document.getLong(STREAM_VERSION)));
        return streamVersions;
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
