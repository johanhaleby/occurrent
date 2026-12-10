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

package org.occurrent.subscription.reactor.durable.catchup;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModelConfig;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * An unnamed catch-up over the MongoDB model, handed a resume token as its live start, that MongoDB refuses with 280,
 * and whose history is then lost at the time inside the token before a document is read. Fail points on the client the
 * model reads with answer the first {@code getMore} with 280, and, once that has happened, the next {@code aggregate}
 * with 286.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorStreamCatchupSubscriptionModelRefusedLiveStartMongoTest {

    private static final String SUBSCRIBER_APPLICATION_NAME = "refused-live-start-subscriber";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final int CHANGE_STREAM_FATAL_ERROR = 280;
    private static final int CHANGE_STREAM_HISTORY_LOST = 286;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    private final AtomicBoolean historyLostAfterTheRefusal = new AtomicBoolean();
    private MongoClient adminClient;
    private MongoClient subscriberClient;
    private String database;
    private Disposable subscription;
    private ReactorMongoEventStore eventStore;
    private ReactorMongoSubscriptionModel liveModel;

    @BeforeEach
    void createModels() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".refusedlivestart");
        database = requireNonNull(connectionString.getDatabase());
        String collection = "events-" + UUID.randomUUID();
        adminClient = MongoClients.create(connectionString);
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).applicationName(SUBSCRIBER_APPLICATION_NAME)
                .addCommandListener(losingTheHistoryOnceTheTokenIsRefused()).build());
        eventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(adminClient, database), new EventStoreConfig.Builder().eventStoreCollectionName(collection)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(adminClient, database))).timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM).build());
        liveModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, database), collection, TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(Duration.ofMillis(10), Duration.ofMillis(50)));
    }

    @AfterEach
    void close() {
        if (subscription != null) {
            subscription.dispose();
        }
        liveModel.shutdown();
        configureFailPoint(new Document("mode", "off"));
        subscriberClient.close();
        adminClient.close();
    }

    @Test
    void a_catch_up_whose_live_start_token_mongodb_refuses_and_whose_history_is_lost_at_the_time_inside_it_replays_again_and_goes_live() {
        // Given a catch-up whose first scope hands over a resume token as its live start, and later scopes none, and a
        // change stream that answers 280 for that token and then 286 at the time inside it, before a document is read
        ReaderHandingOverLiveStarts reader = new ReaderHandingOverLiveStarts(new MongoResumeTokenCheckpoint(tokenOfAnotherCollection()).asString());
        configureFailPoint(new Document("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("getMore")).append("appName", SUBSCRIBER_APPLICATION_NAME).append("errorCode", CHANGE_STREAM_FATAL_ERROR)));
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(liveModel, reader);
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        // When it subscribes from the beginning
        subscription = catchup.subscribe(Filter.all(), StartAt.checkpoint(GlobalCheckpoint.of(0)))
                .subscribe(delivered -> received.add(delivered.getId()), failure::set);

        // Then it replays again rather than ending, and an event written once it is live again is delivered
        await().atMost(TIMEOUT).until(() -> reader.scopesOpened() >= 2 || failure.get() != null);
        assertAll(
                () -> assertThat(failure.get()).as("failure of the Flux").isNull(),
                () -> assertThat(historyLostAfterTheRefusal).as("the token was refused, and the history lost at the time inside it").isTrue());
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(received).as("received by both replays").containsExactly("replayed-1", "replayed-1"));
        eventStore.write("stream", event("written-live")).block(TIMEOUT);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(received).as("received").containsExactly("replayed-1", "replayed-1", "written-live"));
    }

    // Once the server has refused the token with 280, the next aggregate, which reopens at the time inside it, gets 286
    private CommandListener losingTheHistoryOnceTheTokenIsRefused() {
        return new CommandListener() {
            @Override
            public void commandFailed(CommandFailedEvent event) {
                if (event.getCommandName().equals("getMore") && event.getThrowable() instanceof MongoCommandException refused && refused.getErrorCode() == CHANGE_STREAM_FATAL_ERROR
                        && historyLostAfterTheRefusal.compareAndSet(false, true)) {
                    configureFailPoint(new Document("mode", new Document("times", 1))
                            .append("data", new Document("failCommands", List.of("aggregate")).append("appName", SUBSCRIBER_APPLICATION_NAME).append("errorCode", CHANGE_STREAM_HISTORY_LOST)));
                }
            }
        };
    }

    private void configureFailPoint(Document configuration) {
        Document command = new Document("configureFailPoint", "failCommand");
        command.putAll(configuration);
        Mono.from(adminClient.getDatabase("admin").runCommand(command)).block(TIMEOUT);
    }

    // A token of a document inserted into another collection, whose time the oplog holds
    private BsonDocument tokenOfAnotherCollection() {
        MongoCollection<Document> other = adminClient.getDatabase(database).getCollection("other-" + UUID.randomUUID());
        BsonTimestamp before = requireNonNull(Mono.from(adminClient.getDatabase(database).runCommand(new Document("ping", 1))).block(TIMEOUT)).get("operationTime", BsonTimestamp.class);
        Mono.from(other.insertOne(new Document("marker", 1))).block(TIMEOUT);
        ChangeStreamDocument<Document> inserted = requireNonNull(Flux.from(other.watch().startAtOperationTime(before)).blockFirst(TIMEOUT));
        return requireNonNull(inserted.getResumeToken());
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("Happened").withTime(OffsetDateTime.now()).build();
    }

    /**
     * Holds one event, at position 1. The first scope hands over the live start it is given, and every later scope
     * none, so the catch-up asks the live model for a token.
     */
    private static final class ReaderHandingOverLiveStarts implements PositionOrderedReader, CatchupReads {
        private final Queue<String> liveStarts = new ConcurrentLinkedQueue<>();
        private final AtomicReference<Integer> scopes = new AtomicReference<>(0);

        ReaderHandingOverLiveStarts(String firstLiveStart) {
            liveStarts.add(firstLiveStart);
        }

        int scopesOpened() {
            return scopes.get();
        }

        @Override
        public Mono<CatchupReadScope> openCatchupReadScope(@Nullable String notBefore) {
            return Mono.fromSupplier(() -> {
                scopes.updateAndGet(opened -> opened + 1);
                String liveStart = liveStarts.poll();
                return new CatchupReadScope() {
                    @Override
                    public @Nullable String liveStart() {
                        return liveStart;
                    }

                    @Override
                    public Mono<Long> currentPosition() {
                        return ReaderHandingOverLiveStarts.this.currentPosition();
                    }

                    @Override
                    public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                        return ReaderHandingOverLiveStarts.this.readInPositionOrder(filter, range);
                    }

                    @Override
                    public Mono<Void> close() {
                        return Mono.empty();
                    }
                };
            });
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            long from = range.afterPosition().orElse(0L) + 1;
            long to = range.upToPosition().orElse(0L);
            return from <= 1 && to >= 1 ? Flux.just(CloudEventBuilder.v1().withId("replayed-1").withSource(URI.create("urn:test")).withType("type").build()) : Flux.empty();
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.just(1L);
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }
}
