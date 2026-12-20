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
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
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
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A stream write that is retried must not store its events at positions below an event of the same stream that has a
 * lower stream version. The race is forced with a {@code failCommand} fail point that holds one command of writer A
 * while writer B writes the next version, rather than by racing threads.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreStreamWriteRetryPositionTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String WRITER_A = "writerA";
    private static final String EVENTS = "events";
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
    private ReactorMongoEventStore writerAStore;
    private ReactorMongoEventStore writerBStore;

    @BeforeEach
    void create_one_event_store_per_writer() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".streamwriteretrypositionreactor");
        databaseName = requireNonNull(connectionString.getDatabase());
        writerBClient = MongoClients.create(connectionString);
        writerAClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).applicationName(WRITER_A).build());
        writerAStore = eventStoreOn(writerAClient);
        writerBStore = eventStoreOn(writerBClient);
    }

    @AfterEach
    void switch_off_fail_point_and_close_clients() {
        try {
            Mono.from(writerBClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"))).block();
        } finally {
            writerAClient.close();
            writerBClient.close();
        }
    }

    @Test
    void a_retried_any_stream_version_write_stores_its_events_above_the_events_with_a_lower_stream_version() throws Exception {
        // Given
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), Flux.just(event("Seed"))).block();
        holdTheNextCommandOfWriterA("insert");

        // When
        CompletableFuture<?> writerA = writerAStore.write("stream", WriteCondition.anyStreamVersion(), Flux.just(event("A"))).toFuture();
        awaitTheCommandOfWriterAToBeHeld("insert");
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), Flux.just(event("B"))).block();
        writerA.get(60, TimeUnit.SECONDS);

        // Then
        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L, 3L);
    }

    @Test
    void an_any_stream_version_write_whose_stream_version_read_is_held_while_another_writer_commits_stores_its_events_above_that_writers() throws Exception {
        // Given
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), Flux.just(event("Seed"))).block();
        holdTheNextCommandOfWriterA("find");

        // When
        CompletableFuture<?> writerA = writerAStore.write("stream", WriteCondition.anyStreamVersion(), Flux.just(event("A"))).toFuture();
        awaitTheCommandOfWriterAToBeHeld("find");
        writerBStore.write("stream", WriteCondition.anyStreamVersion(), Flux.just(event("B"))).block();
        writerA.get(60, TimeUnit.SECONDS);

        // Then
        assertThat(streamVersionsInPositionOrder()).containsExactly(1L, 2L, 3L);
    }

    private ReactorMongoEventStore eventStoreOn(MongoClient mongoClient) {
        ReactiveMongoTemplate mongoTemplate = new ReactiveMongoTemplate(mongoClient, databaseName);
        ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName));
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build();
        return new ReactorMongoEventStore(mongoTemplate, eventStoreConfig);
    }

    private void holdTheNextCommandOfWriterA(String command) {
        Document data = new Document("failCommands", List.of(command))
                .append("blockConnection", true)
                .append("blockTimeMS", HOLD_WRITER_A_COMMAND_MILLIS)
                // A fail point on find also holds the findAndModify that reserves positions, on another collection
                .append("namespace", databaseName + "." + EVENTS)
                .append("appName", WRITER_A);
        Mono.from(writerBClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1)).append("data", data))).block();
    }

    private void awaitTheCommandOfWriterAToBeHeld(String command) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            List<Document> heldCommands = Flux.from(writerBClient.getDatabase("admin")
                            .aggregate(List.of(
                                    new Document("$currentOp", new Document("allUsers", true)),
                                    new Document("$match", new Document("appName", WRITER_A).append("command." + command, EVENTS)))))
                    .collectList().block();
            if (!requireNonNull(heldCommands).isEmpty()) {
                return;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("The " + command + " of writer A was never held");
            }
            Thread.sleep(10);
        }
    }

    private List<Long> streamVersionsInPositionOrder() {
        return requireNonNull(Flux.from(writerBClient.getDatabase(databaseName).getCollection(EVENTS)
                        .find(new Document(STREAM_ID, "stream"))
                        .sort(new Document(POSITION, 1)))
                .map(document -> document.getLong(STREAM_VERSION))
                .collectList().block());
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
