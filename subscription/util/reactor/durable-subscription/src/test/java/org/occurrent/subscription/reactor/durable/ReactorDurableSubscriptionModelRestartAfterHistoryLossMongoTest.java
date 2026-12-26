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

package org.occurrent.subscription.reactor.durable;

import com.mongodb.ConnectionString;
import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.BsonValue;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.RestartPositionStoringListener;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModelConfig;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ChangeStreamEvent;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.core.query.Query;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A durable subscription with an id over a {@link ReactorMongoSubscriptionModel} that restarts at the present when
 * MongoDB has lost the history after its stored checkpoint. The next process, and a plain resume after a pause, continue
 * from the checkpoint that restart stores. {@link HistoryLostUpTo} fails every change stream opened at or before the
 * stored checkpoint with error 286, since the oplog of a fresh replica set still has every entry after that checkpoint.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelRestartAfterHistoryLossMongoTest {

    private static final String DATABASE = "reactordurablerestartafterhistoryloss";
    private static final String SUBSCRIPTION_ID = "sub";
    private static final int HISTORY_LOST = 286;
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static MongoClient mongoClient;
    private static String databaseName;

    private final String eventCollectionName = "events-" + UUID.randomUUID();
    private final String checkpointCollectionName = "checkpoints-" + UUID.randomUUID();
    private final CopyOnWriteArrayList<CloudEvent> delivered = new CopyOnWriteArrayList<>();
    private final List<ReactorDurableSubscriptionModel> running = new CopyOnWriteArrayList<>();
    private final ReactiveMongoTemplate template;
    private final ReactorMongoEventStore eventStore;
    private final StorageThatHoldsASave storage;

    @BeforeAll
    static void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(DATABASE));
        mongoClient = MongoClients.create(connectionString);
        databaseName = requireNonNull(connectionString.getDatabase());
    }

    @AfterAll
    static void disconnect() {
        mongoClient.close();
    }

    ReactorDurableSubscriptionModelRestartAfterHistoryLossMongoTest() {
        template = new ReactiveMongoTemplate(mongoClient, databaseName);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollectionName)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .build();
        eventStore = new ReactorMongoEventStore(template, eventStoreConfig);
        storage = new StorageThatHoldsASave(template, checkpointCollectionName);
    }

    @AfterEach
    void shutdown() {
        storage.releaseTheHeldSave();
        running.forEach(ReactorDurableSubscriptionModel::shutdown);
        template.remove(new Query(), eventCollectionName).block(TIMEOUT);
        template.remove(new Query(), checkpointCollectionName).block(TIMEOUT);
    }

    @Test
    void a_process_that_stops_after_a_restart_after_lost_history_and_before_its_next_save_is_resumed_by_the_next_process_where_the_restart_put_it() {
        // Given
        BsonTimestamp lostUpTo = storeACheckpointWhoseHistoryIsLost();
        HistoryLostUpTo firstProcess = new HistoryLostUpTo(mongoClient, databaseName, lostUpTo);
        ReactorDurableSubscriptionModel first = subscribe(firstProcess);
        await().atMost(TIMEOUT).until(() -> firstProcess.lost.get() > 0 && !firstProcess.openedAt.isEmpty());
        stop(first);

        // When
        CloudEvent writtenAfterTheRestart = write("WrittenAfterTheRestart");
        waitUntilTheServerClockIsPast(operationTimeNow());
        subscribe(new HistoryLostUpTo(mongoClient, databaseName, lostUpTo));

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId)
                .as("events delivered once the next process resumed the subscription").contains(writtenAfterTheRestart.getId()));
    }

    @Test
    void a_plain_resume_after_a_pause_between_the_store_of_the_restart_position_and_the_reopen_delivers_from_the_stored_position() throws Exception {
        // Given
        BsonTimestamp lostUpTo = storeACheckpointWhoseHistoryIsLost();
        storage.holdTheNextSaveOnceStored();
        HistoryLostUpTo process = new HistoryLostUpTo(mongoClient, databaseName, lostUpTo);
        ReactorDurableSubscriptionModel model = subscribe(process);
        assertThat(awaitQuietly(storage.heldOnceStored)).as("restart position stored and held before the reopen").isTrue();
        CompletableFuture<Void> pause = CompletableFuture.runAsync(() -> model.pauseSubscription(SUBSCRIPTION_ID));
        await().atMost(TIMEOUT).until(() -> model.isPaused(SUBSCRIPTION_ID));
        storage.releaseTheHeldSave();
        pause.get(TIMEOUT.toSeconds(), SECONDS);
        Checkpoint stored = requireNonNull(storage.read(SUBSCRIPTION_ID).block(TIMEOUT));
        CloudEvent writtenWhilePaused = write("WrittenWhilePaused");

        // When
        model.resumeSubscription(SUBSCRIPTION_ID);

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId)
                .as("events delivered after the plain resume").contains(writtenWhilePaused.getId()));
        assertThat(process.openedAt).as("positions the change stream opened at").last().isEqualTo(timeOf(stored));
    }

    @Test
    void a_process_that_stops_after_a_plain_resume_of_a_pause_before_the_restart_position_is_stored_is_resumed_by_the_next_process_where_the_restart_put_it() {
        // Given
        BsonTimestamp lostUpTo = storeACheckpointWhoseHistoryIsLost();
        HistoryLostUpTo firstProcess = new HistoryLostUpTo(mongoClient, databaseName, lostUpTo);
        firstProcess.holdTheClockReadAfterTheLoss();
        ReactorDurableSubscriptionModel first = subscribe(firstProcess);
        assertThat(awaitQuietly(firstProcess.clockReadHeld)).as("restart at the present reading the server clock before it stores where it opens").isTrue();
        first.pauseSubscription(SUBSCRIPTION_ID);
        assertThat(timeOf(requireNonNull(storage.read(SUBSCRIPTION_ID).block(TIMEOUT)))).as("checkpoint stored when the pause took effect").isEqualTo(lostUpTo);
        firstProcess.releaseTheClockRead();
        first.resumeSubscription(SUBSCRIPTION_ID);
        await().atMost(TIMEOUT).until(() -> !firstProcess.openedAt.isEmpty());
        stop(first);

        // When
        CloudEvent writtenAfterTheRestart = write("WrittenAfterTheRestart");
        waitUntilTheServerClockIsPast(operationTimeNow());
        subscribe(new HistoryLostUpTo(mongoClient, databaseName, lostUpTo));

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId)
                .as("events delivered once the next process resumed the subscription").contains(writtenAfterTheRestart.getId()));
    }

    @Test
    void a_process_that_stops_after_a_plain_resume_of_a_pause_while_the_restart_position_is_being_stored_is_resumed_by_the_next_process_where_the_restart_put_it() {
        // Given
        BsonTimestamp lostUpTo = storeACheckpointWhoseHistoryIsLost();
        HistoryLostUpTo firstProcess = new HistoryLostUpTo(mongoClient, databaseName, lostUpTo);
        RestartStoreHeldUntilCancelled restartStore = new RestartStoreHeldUntilCancelled();
        ReactorDurableSubscriptionModel first = subscribe(firstProcess, mongoModel -> mongoModel.addHistoryLossListener(restartStore));
        assertThat(awaitQuietly(restartStore.reached)).as("restart at the present storing where it opens").isTrue();
        assertThat(timeOf(requireNonNull(restartStore.held.get()))).as("position the restart pinned").isGreaterThan(lostUpTo);
        first.pauseSubscription(SUBSCRIPTION_ID);
        assertThat(awaitQuietly(restartStore.cancelled)).as("restart store cancelled by the pause").isTrue();
        assertThat(timeOf(requireNonNull(storage.read(SUBSCRIPTION_ID).block(TIMEOUT)))).as("checkpoint stored when the pause took effect").isEqualTo(lostUpTo);
        first.resumeSubscription(SUBSCRIPTION_ID);
        await().atMost(TIMEOUT).until(() -> !firstProcess.openedAt.isEmpty());
        stop(first);

        // When
        CloudEvent writtenAfterTheRestart = write("WrittenAfterTheRestart");
        waitUntilTheServerClockIsPast(operationTimeNow());
        HistoryLostUpTo nextProcess = new HistoryLostUpTo(mongoClient, databaseName, lostUpTo);
        subscribe(nextProcess);

        // Then
        await().atMost(TIMEOUT).until(() -> !nextProcess.openedAt.isEmpty());
        assertThat(nextProcess.lost).as("change streams the next process opened where history is lost").hasValue(0);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId)
                .as("events delivered once the next process resumed the subscription").contains(writtenAfterTheRestart.getId()));
    }

    private ReactorDurableSubscriptionModel subscribe(ReactiveMongoOperations subscriberTemplate) {
        return subscribe(subscriberTemplate, mongoModel -> {
        });
    }

    private ReactorDurableSubscriptionModel subscribe(ReactiveMongoOperations subscriberTemplate, Consumer<ReactorMongoSubscriptionModel> beforeTheDurableModel) {
        ReactorMongoSubscriptionModel mongoModel = new ReactorMongoSubscriptionModel(subscriberTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(Duration.ofMillis(20), Duration.ofMillis(200)).restartSubscriptionsOnChangeStreamHistoryLost(true));
        beforeTheDurableModel.accept(mongoModel);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(mongoModel, storage);
        running.add(model);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), cloudEvent -> Mono.fromRunnable(() -> delivered.add(cloudEvent)));
        return model;
    }

    private void stop(ReactorDurableSubscriptionModel model) {
        running.remove(model);
        model.shutdown();
    }

    // Waits until the server clock is past the checkpoint, so the restart position read from that clock is later than it
    private BsonTimestamp storeACheckpointWhoseHistoryIsLost() {
        BsonTimestamp lostUpTo = operationTimeNow();
        storage.save(SUBSCRIPTION_ID, new MongoOperationTimeCheckpoint(lostUpTo)).block(TIMEOUT);
        waitUntilTheServerClockIsPast(lostUpTo);
        return lostUpTo;
    }

    // A restart reads its position from the second of the server's localTime, so the clock has to be in a later second
    private void waitUntilTheServerClockIsPast(BsonTimestamp time) {
        await().atMost(TIMEOUT).until(() -> {
            Document reply = requireNonNull(template.executeCommand(new Document("hello", 1)).block(TIMEOUT));
            return reply.getDate("localTime").getTime() / 1000 > time.getTime();
        });
    }

    private BsonTimestamp operationTimeNow() {
        Document reply = requireNonNull(template.executeCommand(new Document("ping", 1)).block(TIMEOUT));
        return requireNonNull(reply.get("operationTime", BsonTimestamp.class));
    }

    private CloudEvent write(String type) {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(URI.create("urn:occurrent:test"))
                .withType(type)
                .withTime(OffsetDateTime.now(ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS))
                .withDataContentType("application/json")
                .withData("{}".getBytes(StandardCharsets.UTF_8))
                .build();
        eventStore.write(UUID.randomUUID().toString(), Flux.just(cloudEvent)).block(TIMEOUT);
        return cloudEvent;
    }

    private static @Nullable BsonTimestamp timeOf(Checkpoint checkpoint) {
        return checkpoint instanceof MongoOperationTimeCheckpoint operationTime ? operationTime.operationTime : MongoCommons.clusterTimeOf(checkpoint);
    }

    private static boolean awaitQuietly(CountDownLatch latch) {
        try {
            return latch.await(TIMEOUT.toSeconds(), SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static MongoCommandException historyLost() {
        return new MongoCommandException(new BsonDocument("ok", new BsonInt32(0))
                .append("errmsg", new BsonString("the resume point may no longer be in the oplog"))
                .append("code", new BsonInt32(HISTORY_LOST))
                .append("codeName", new BsonString("ChangeStreamHistoryLost")), new ServerAddress());
    }

    // Fails each change stream opened at or before lostUpTo with error 286. Its collections give out a change stream
    // publisher without a cursor, so the model opens its change streams with changeStream, where the position can be read
    private static final class HistoryLostUpTo extends ReactiveMongoTemplate {
        private final BsonTimestamp lostUpTo;
        final AtomicInteger lost = new AtomicInteger();
        final List<@Nullable BsonTimestamp> openedAt = new CopyOnWriteArrayList<>();
        private final AtomicBoolean holdsTheClockReadAfterTheLoss = new AtomicBoolean();
        private final Sinks.Empty<Void> clockReadReleased = Sinks.empty();
        final CountDownLatch clockReadHeld = new CountDownLatch(1);

        HistoryLostUpTo(MongoClient client, String databaseName, BsonTimestamp lostUpTo) {
            super(client, databaseName);
            this.lostUpTo = lostUpTo;
        }

        // Holds the first read of the server clock after a 286, which a restart at the present makes before it stores
        // where it opens, until releaseTheClockRead. A pause cancels it, as it cancels the run that waits on it
        void holdTheClockReadAfterTheLoss() {
            holdsTheClockReadAfterTheLoss.set(true);
        }

        void releaseTheClockRead() {
            clockReadReleased.tryEmitEmpty();
        }

        @Override
        public Mono<Document> executeCommand(Document command) {
            boolean readsTheClock = command.equals(MongoCommons.SERVER_CLOCK_COMMAND) || command.equals(MongoCommons.LEGACY_SERVER_CLOCK_COMMAND);
            if (readsTheClock && lost.get() > 0 && holdsTheClockReadAfterTheLoss.getAndSet(false)) {
                return clockReadReleased.asMono().doOnSubscribe(__ -> clockReadHeld.countDown()).then(super.executeCommand(command));
            }
            return super.executeCommand(command);
        }

        @Override
        public Mono<MongoCollection<Document>> getCollection(String collectionName) {
            return super.getCollection(collectionName).map(HistoryLostUpTo::watchingThroughAPublisherWithoutACursor);
        }

        @Override
        public <T> Flux<ChangeStreamEvent<T>> changeStream(String database, String collectionName, ChangeStreamOptions options, Class<T> targetType) {
            BsonTimestamp position = positionOf(options);
            if (position != null && position.compareTo(lostUpTo) <= 0) {
                lost.incrementAndGet();
                return Flux.error(historyLost());
            }
            openedAt.add(position);
            return super.changeStream(database, collectionName, options, targetType);
        }

        private static @Nullable BsonTimestamp positionOf(ChangeStreamOptions options) {
            return options.getResumeBsonTimestamp()
                    .or(() -> options.getResumeToken().filter(BsonValue::isDocument).map(token -> MongoCommons.clusterTimeOf(token.asDocument())))
                    .orElse(null);
        }

        @SuppressWarnings("unchecked")
        private static MongoCollection<Document> watchingThroughAPublisherWithoutACursor(MongoCollection<Document> collection) {
            return (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
                if (method.getName().equals("watch")) {
                    return publisherWithoutACursor();
                }
                try {
                    return method.invoke(collection, args);
                } catch (InvocationTargetException e) {
                    throw e.getCause();
                }
            });
        }

        private static ChangeStreamPublisher<?> publisherWithoutACursor() {
            return (ChangeStreamPublisher<?>) Proxy.newProxyInstance(ChangeStreamPublisher.class.getClassLoader(), new Class<?>[]{ChangeStreamPublisher.class}, (proxy, method, args) -> {
                if (ChangeStreamPublisher.class.isAssignableFrom(method.getReturnType())) {
                    return proxy;
                }
                return switch (method.getName()) {
                    case "toString" -> "ChangeStreamPublisher without a cursor";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new UnsupportedOperationException(method.toString());
                };
            });
        }
    }

    // Told the restart position ahead of the durable model, holds the first restart store until a pause cancels it, so
    // the durable model never saves that position
    private static final class RestartStoreHeldUntilCancelled implements RestartPositionStoringListener {
        final AtomicReference<@Nullable Checkpoint> held = new AtomicReference<>();
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch cancelled = new CountDownLatch(1);

        @Override
        public Mono<Void> restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, NativeRun run) {
            if (!held.compareAndSet(null, restartedFrom)) {
                return Mono.empty();
            }
            return Mono.<Void>never().doOnSubscribe(__ -> reached.countDown()).doOnCancel(cancelled::countDown);
        }
    }

    // Holds the save after holdTheNextSaveOnceStored until releaseTheHeldSave, with the checkpoint already in MongoDB
    private static final class StorageThatHoldsASave extends ReactorCheckpointStorage {
        private final AtomicBoolean holdsTheNextSave = new AtomicBoolean();
        private final CountDownLatch released = new CountDownLatch(1);
        final CountDownLatch heldOnceStored = new CountDownLatch(1);

        StorageThatHoldsASave(ReactiveMongoOperations mongo, String checkpointCollection) {
            super(mongo, checkpointCollection);
        }

        void holdTheNextSaveOnceStored() {
            holdsTheNextSave.set(true);
        }

        void releaseTheHeldSave() {
            released.countDown();
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (holdsTheNextSave.getAndSet(false)) {
                return Mono.defer(() -> super.save(subscriptionId, checkpoint, condition))
                        .flatMap(saved -> Mono.fromCallable(() -> {
                            heldOnceStored.countDown();
                            awaitQuietly(released);
                            return saved;
                        }).subscribeOn(Schedulers.boundedElastic()));
            }
            return super.save(subscriptionId, checkpoint, condition);
        }
    }
}
