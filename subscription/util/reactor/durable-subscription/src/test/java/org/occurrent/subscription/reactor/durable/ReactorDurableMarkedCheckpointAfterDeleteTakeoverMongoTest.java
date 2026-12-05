/*
 *
 *  Copyright 2026 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.subscription.reactor.durable;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A subscribe that takes over the delete a cancel of the same id started writes its positions on the condition
 * {@code notOlderThan(v + 2)}, where {@code v} is the version the delete read. The MongoDB checkpoint storage refuses
 * such a save while another node's start position has moved the stored position earlier, and
 * {@code ReactorMongoSubscriptionModel} runs the action again for as long as the save is refused. When the refusal is
 * for that mark, the model stores nothing and goes on delivering, so the earlier position stays stored and nothing
 * another writer stored after the refusal is replaced. A refusal for a newer stored version is not for the mark, and
 * is left alone.
 * <p>
 * When the other node moves the stored position earlier while the cancel's delete is under way, the write back and the
 * start position of the subscribe are refused by the mark. The model then stores the version of its position writes
 * with the earlier position, so the delete, which is conditional on {@code v}, can't remove it.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReactorDurableMarkedCheckpointAfterDeleteTakeoverMongoTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String DATABASE = "reactormarkedcheckpointdeletetakeover";
    private static final String SUBSCRIPTION_ID = "sub";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static MongoClient mongoClient;
    private static String databaseName;

    private ReactiveMongoTemplate reactiveMongoTemplate;
    private String eventCollectionName;
    private String checkpointCollectionName;
    private ReactorMongoEventStore eventStore;
    private ReactorCheckpointStorage storage;
    private HoldingDeleteStorage holdingDeleteStorage;
    private ReactorDurableSubscriptionModel model;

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

    @BeforeEach
    void create_the_node() {
        eventCollectionName = "events-" + UUID.randomUUID();
        checkpointCollectionName = "checkpoints-" + UUID.randomUUID();
        reactiveMongoTemplate = new ReactiveMongoTemplate(mongoClient, databaseName);
        eventStore = eventStore();
        storage = new ReactorCheckpointStorage(reactiveMongoTemplate, checkpointCollectionName);
        holdingDeleteStorage = new HoldingDeleteStorage(storage);
        model = new ReactorDurableSubscriptionModel(new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING), holdingDeleteStorage);
    }

    @AfterEach
    void release_the_delete_and_shut_down() {
        holdingDeleteStorage.release();
        model.shutdown();
    }

    @Test
    void a_save_refused_for_a_start_position_that_moved_the_stored_position_earlier_after_a_delete_takeover_stores_nothing_and_delivery_goes_on() {
        // Given
        long v = subscribedAgainWhileTheDeleteIsHeld();
        List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(delivered)).waitUntilStarted().block(TIMEOUT);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the write version once the subscribe that took the delete over has written its start").isEqualTo(v + 2));
        Checkpoint earlier = new MongoOperationTimeCheckpoint(new BsonTimestamp(1, 1));
        Checkpoint governing = storage.resolveFirstCheckpointRace(SUBSCRIPTION_ID, earlier).block(TIMEOUT);
        assertThat(governing).as("the checkpoint that governs after another node's start at an operation time earlier than the first position").isEqualTo(earlier);

        // When
        eventStore.write("stream-next", Flux.just(event("next"))).block(TIMEOUT);
        eventStore.write("stream-after", Flux.just(event("after"))).block(TIMEOUT);

        // Then
        await().atMost(TIMEOUT).until(() -> delivered.stream().anyMatch(event -> event.getId().equals("after")));
        assertThat(ids(delivered)).as("the events delivered, each once, by the time the one after the refused save is delivered").containsExactly("next", "after");
        Document stored = storedDocument();
        assertThat(storage.read(SUBSCRIPTION_ID).block(TIMEOUT)).as("the checkpoint stored in %s", stored).isEqualTo(earlier);
        assertThat(stored.get("positionMovedEarlier")).as("the mark in %s", stored).isEqualTo(true);
        assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the version stored in %s", stored).isEqualTo(v + 2);
    }

    @Test
    void a_checkpoint_another_writer_stored_at_a_higher_version_after_a_save_was_refused_for_a_start_position_that_moved_the_stored_position_earlier_is_not_replaced() {
        // Given
        long v = subscribedAgainWhileTheDeleteIsHeld();
        List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(delivered)).waitUntilStarted().block(TIMEOUT);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the write version once the subscribe that took the delete over has written its start").isEqualTo(v + 2));
        Checkpoint earlier = new MongoOperationTimeCheckpoint(new BsonTimestamp(1, 1));
        assertThat(storage.resolveFirstCheckpointRace(SUBSCRIPTION_ID, earlier).block(TIMEOUT)).as("the checkpoint that governs after another node's start at an operation time earlier than the first position").isEqualTo(earlier);
        Checkpoint another = new StringBasedCheckpoint("another-node");
        holdingDeleteStorage.writeAfterTheNextRefusedSave(Mono.defer(() -> storage.save(SUBSCRIPTION_ID, another, CheckpointWriteCondition.notOlderThan(v + 3))));

        // When
        eventStore.write("stream-next", Flux.just(event("next"))).block(TIMEOUT);
        eventStore.write("stream-after", Flux.just(event("after"))).block(TIMEOUT);

        // Then
        assertThat(holdingDeleteStorage.conditionalSaveAfterTheRefusalAsked()).as("a conditional save asked of storage after the refused one, delivered %s", ids(delivered)).isTrue();
        assertThat(storedCheckpoint()).as("the checkpoint stored, which the other writer stored after the refusal").isEqualTo(another.asString());
        assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the version stored").isEqualTo(v + 3);
    }

    @Test
    void a_start_position_another_node_moved_earlier_while_a_cancels_delete_was_under_way_stays_stored_after_a_subscribe_took_the_delete_over_and_the_subscription_starts_from_it() {
        // Given
        RecordingSubscriptionModel wrapped = new RecordingSubscriptionModel("global-checkpoint");
        model.shutdown();
        model = new ReactorDurableSubscriptionModel(wrapped, holdingDeleteStorage);
        Checkpoint stored = new MongoOperationTimeCheckpoint(new BsonTimestamp(900, 0));
        storage.save(SUBSCRIPTION_ID, stored, CheckpointWriteCondition.notOlderThan(3)).block(TIMEOUT);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> Mono.empty()).waitUntilStarted().block(TIMEOUT);
        holdingDeleteStorage.holdTheNextDelete();
        model.cancelSubscription(SUBSCRIPTION_ID);
        assertThat(holdingDeleteStorage.deleteHeld()).as("the delete of the cancelled subscription held after it read the stored version").isTrue();
        long v = holdingDeleteStorage.versionTheDeleteRead();
        assertThat(storage.read(SUBSCRIPTION_ID).block(TIMEOUT)).as("the checkpoint the delete read").isEqualTo(stored);
        Checkpoint earlier = new MongoOperationTimeCheckpoint(new BsonTimestamp(100, 0));
        assertThat(storage.resolveFirstCheckpointRace(SUBSCRIPTION_ID, earlier).block(TIMEOUT)).as("the checkpoint that governs after another node's start at an earlier operation time").isEqualTo(earlier);
        assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the version stored with the earlier position").isEqualTo(v);

        // When
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> Mono.empty()).waitUntilStarted().block(TIMEOUT);
        holdingDeleteStorage.release();

        // Then
        assertThat(holdingDeleteStorage.deleteEnded()).as("the delete of the cancelled subscription ended once released").isTrue();
        assertThat(storage.read(SUBSCRIPTION_ID).block(TIMEOUT)).as("the checkpoint stored once the delete ended").isEqualTo(earlier);
        assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the version stored once the delete ended").isGreaterThan(v);
        assertThat(wrapped.startedAt).as("the start positions the wrapped model was asked for").hasSize(2);
        assertThat(wrapped.startedAt.getLast()).as("the start position of the subscribe that took the delete over")
                .isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class, startAt -> assertThat(startAt.checkpoint).isEqualTo(earlier));
    }

    @Test
    void a_save_refused_for_a_newer_stored_version_after_a_delete_takeover_is_not_saved_over_and_the_action_runs_again() {
        // Given
        long v = subscribedAgainWhileTheDeleteIsHeld();
        List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(delivered)).waitUntilStarted().block(TIMEOUT);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the write version once the subscribe that took the delete over has written its start").isEqualTo(v + 2));
        Checkpoint another = new StringBasedCheckpoint("another-node");
        storage.save(SUBSCRIPTION_ID, another, CheckpointWriteCondition.notOlderThan(v + 3)).block(TIMEOUT);

        // When
        eventStore.write("stream-next", Flux.just(event("next"))).block(TIMEOUT);

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ids(delivered).stream().filter("next"::equals).count()).as("how many times the event was delivered, %s", ids(delivered)).isGreaterThan(1));
        assertThat(storedCheckpoint()).as("the checkpoint stored, which the refused save is not saved over").isEqualTo(another.asString());
        assertThat(storage.writeVersion(SUBSCRIPTION_ID).block(TIMEOUT)).as("the version stored").isEqualTo(v + 3);
    }

    // Subscribes at the model default with nothing stored, saves the position of an event, and then cancels the id and
    // subscribes it again while the cancel's delete of the checkpoint is held. Answers the version the delete read.
    private long subscribedAgainWhileTheDeleteIsHeld() {
        List<CloudEvent> first = new CopyOnWriteArrayList<>();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(first)).waitUntilStarted().block(TIMEOUT);
        eventStore.write("stream-first", Flux.just(event("first"))).block(TIMEOUT);
        await().atMost(TIMEOUT).until(() -> first.stream().anyMatch(event -> event.getId().equals("first")));
        Checkpoint firstCheckpoint = checkpointOf(first, "first");
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedCheckpoint()).as("the checkpoint stored after the first event").isEqualTo(firstCheckpoint.asString()));

        holdingDeleteStorage.holdTheNextDelete();
        model.cancelSubscription(SUBSCRIPTION_ID);
        assertThat(holdingDeleteStorage.deleteHeld()).as("the delete of the cancelled subscription held after it read the stored version").isTrue();
        return holdingDeleteStorage.versionTheDeleteRead();
    }

    private static Function<CloudEvent, Mono<Void>> recording(List<CloudEvent> delivered) {
        return event -> Mono.fromRunnable(() -> delivered.add(event));
    }

    private static Checkpoint checkpointOf(List<CloudEvent> delivered, String id) {
        return delivered.stream().filter(event -> event.getId().equals(id)).findFirst().map(CheckpointAwareCloudEvent::getCheckpointOrThrowIAE).orElseThrow();
    }

    private static List<String> ids(List<CloudEvent> delivered) {
        return delivered.stream().map(CloudEvent::getId).toList();
    }

    private @Nullable String storedCheckpoint() {
        Checkpoint checkpoint = storage.read(SUBSCRIPTION_ID).block(TIMEOUT);
        return checkpoint == null ? null : checkpoint.asString();
    }

    private Document storedDocument() {
        return requireNonNull(Mono.from(mongoClient.getDatabase(databaseName).getCollection(checkpointCollectionName).find(new Document("_id", SUBSCRIPTION_ID)).first()).block(TIMEOUT));
    }

    private ReactorMongoEventStore eventStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollectionName)
                .transactionConfig(new org.springframework.data.mongodb.ReactiveMongoTransactionManager(new org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        return new ReactorMongoEventStore(reactiveMongoTemplate, config);
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test-event-" + id).withTime(OffsetDateTime.now()).build();
    }

    // The real storage, except that the next conditional delete is held once the model has read the version in its
    // condition. A write handed to it runs after the next refused save, before the model sees the refusal, as another
    // writer's would
    private static final class HoldingDeleteStorage implements CheckpointStorage {
        private final CheckpointStorage storage;
        private final CountDownLatch deleteEntered = new CountDownLatch(1);
        private final CountDownLatch deleteEnded = new CountDownLatch(1);
        private final AtomicLong versionTheDeleteRead = new AtomicLong(-1);
        private volatile Sinks.@Nullable Empty<Void> gate;
        private final Sinks.Empty<Void> released = Sinks.empty();
        private final AtomicReference<@Nullable Mono<?>> writtenAfterTheNextRefusedSave = new AtomicReference<>();
        private volatile boolean refusedSaveFollowedByAWrite;
        private final CountDownLatch conditionalSaveAfterTheRefusal = new CountDownLatch(1);

        private HoldingDeleteStorage(CheckpointStorage storage) {
            this.storage = storage;
        }

        private void holdTheNextDelete() {
            gate = released;
        }

        private boolean deleteHeld() {
            return awaited(deleteEntered);
        }

        private boolean deleteEnded() {
            return awaited(deleteEnded);
        }

        private long versionTheDeleteRead() {
            return versionTheDeleteRead.get();
        }

        private void release() {
            released.tryEmitEmpty();
        }

        private void writeAfterTheNextRefusedSave(Mono<?> write) {
            writtenAfterTheNextRefusedSave.set(write);
        }

        // A conditional save after the refused one, which the model makes only once it has dealt with the refusal, since
        // the saves of a subscription run one after another
        private boolean conditionalSaveAfterTheRefusalAsked() {
            return awaited(conditionalSaveAfterTheRefusal);
        }

        private static boolean awaited(CountDownLatch latch) {
            try {
                return latch.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        @Override
        public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
            Sinks.@Nullable Empty<Void> held = gate;
            if (held == null || !(condition instanceof CheckpointWriteCondition.NotOlderThan notOlderThan)) {
                return storage.delete(subscriptionId, condition);
            }
            gate = null;
            versionTheDeleteRead.set(notOlderThan.writeVersion());
            deleteEntered.countDown();
            return held.asMono().then(Mono.defer(() -> storage.delete(subscriptionId, condition))).doFinally(__ -> deleteEnded.countDown());
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return storage.read(subscriptionId);
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            return Mono.defer(() -> {
                        if (refusedSaveFollowedByAWrite && condition instanceof CheckpointWriteCondition.NotOlderThan) {
                            conditionalSaveAfterTheRefusal.countDown();
                        }
                        return storage.save(subscriptionId, checkpoint, condition);
                    })
                    .onErrorResume(CheckpointWriteConditionNotFulfilledException.class, refusal -> {
                        @Nullable Mono<?> write = writtenAfterTheNextRefusedSave.getAndSet(null);
                        return write == null ? Mono.error(refusal)
                                : write.then(Mono.fromRunnable(() -> refusedSaveFollowedByAWrite = true)).then(Mono.error(refusal));
                    });
        }

        @Override
        public Mono<Checkpoint> storeWriteVersion(String subscriptionId, long writeVersion) {
            return storage.storeWriteVersion(subscriptionId, writeVersion);
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return storage.evaluatesWriteConditions();
        }

        @Override
        public boolean evaluatesWriteConditionsFor(String subscriptionId) {
            return storage.evaluatesWriteConditionsFor(subscriptionId);
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return storage.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return storage.delete(subscriptionId);
        }

        @Override
        public boolean evaluatesDeleteConditions() {
            return storage.evaluatesDeleteConditions();
        }

        @Override
        public Mono<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
            return storage.resolveFirstCheckpointRace(subscriptionId, candidate);
        }
    }
}
