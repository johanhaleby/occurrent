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
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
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
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A cancel deletes the checkpoint of a subscription id, and a subscribe of the id that takes the delete over writes the
 * checkpoint the delete read back. When the delete applied before that write reaches the store, the write is over
 * nothing, and must still give the stored checkpoint the {@code lineageOrigin} it had. Without it another node, whose
 * start position is earlier than where the lineage began, resolves its first checkpoint against a resume token that
 * says nothing about where it began, keeps it, and skips the events between its start and the lineage.
 * <p>
 * The node H cancels and subscribes again while the delete is under way, and the node B is registered while stopped, at
 * a position before H's lineage began, and started once H's write is stored. The write back goes at the version after
 * the one the delete read and the start position of the new subscription at the version after that, so holding the
 * saves of one of the two versions decides which of them stores the checkpoint over nothing.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReactorDurableLineageOriginAfterDeleteTakeoverMongoTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String DATABASE = "reactorlineageoriginafterdeletetakeover";
    private static final String SUBSCRIPTION_ID = "sub";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static MongoClient mongoClient;
    private static String databaseName;

    private ReactiveMongoTemplate reactiveMongoTemplate;
    private String eventCollectionName;
    private String checkpointCollectionName;
    private ReactorMongoEventStore eventStore;
    private HoldingStorage holdingStorage;
    private ReactorDurableSubscriptionModel nodeH;
    private ReactorDurableSubscriptionModel nodeB;
    private final List<CloudEvent> deliveredToB = new CopyOnWriteArrayList<>();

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
    void create_the_nodes() {
        eventCollectionName = "events-" + UUID.randomUUID();
        checkpointCollectionName = "checkpoints-" + UUID.randomUUID();
        reactiveMongoTemplate = new ReactiveMongoTemplate(mongoClient, databaseName);
        eventStore = eventStore();
        holdingStorage = new HoldingStorage(new ReactorCheckpointStorage(reactiveMongoTemplate, checkpointCollectionName));
        nodeH = new ReactorDurableSubscriptionModel(new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING), holdingStorage);
        nodeB = new ReactorDurableSubscriptionModel(new FeedOnly(new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING)),
                new ReactorCheckpointStorage(reactiveMongoTemplate, checkpointCollectionName));
    }

    @AfterEach
    void release_what_is_held_and_shut_down() {
        holdingStorage.release();
        nodeH.shutdown();
        nodeB.shutdown();
    }

    @Test
    void a_checkpoint_written_back_over_nothing_by_a_subscribe_that_took_a_cancels_delete_over_keeps_the_lineage_origin_so_a_node_that_started_earlier_does_not_skip_events() {
        // Given
        Lineage lineage = aLineageWhoseNodeCancelsAndSubscribesAgainWhileTheDeleteIsUnderWay();

        // When
        holdingStorage.holdSavesAt(lineage.versionTheDeleteRead + 2);
        nodeH.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(new CopyOnWriteArrayList<>()));
        Document stored = awaitStoredDocument(lineage.resumeToken);
        assertThat(((Number) stored.get("version")).longValue()).as("the version stored with the write back in %s", stored).isEqualTo(lineage.versionTheDeleteRead + 1);
        List<String> seenByB = nodeBStartsAndSeesTheEventsAfterItsStart();

        // Then
        assertSoftly(softly -> {
            softly.assertThat(stored.get(MongoCommons.LINEAGE_ORIGIN)).as("the lineage origin stored with the write back in %s", stored).isEqualTo(lineage.origin);
            softly.assertThat(seenByB).as("the events node B received, whose start is earlier than the lineage").contains("e1", "e2", "e3");
        });
    }

    @Test
    void a_start_position_written_over_nothing_by_a_subscribe_that_took_a_cancels_delete_over_keeps_the_lineage_origin_so_a_node_that_started_earlier_does_not_skip_events() {
        // Given
        Lineage lineage = aLineageWhoseNodeCancelsAndSubscribesAgainWhileTheDeleteIsUnderWay();

        // When
        holdingStorage.holdSavesAt(lineage.versionTheDeleteRead + 1);
        nodeH.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(new CopyOnWriteArrayList<>()));
        Document stored = awaitStoredDocument(lineage.resumeToken);
        assertThat(((Number) stored.get("version")).longValue()).as("the version stored with the start position in %s", stored).isEqualTo(lineage.versionTheDeleteRead + 2);
        List<String> seenByB = nodeBStartsAndSeesTheEventsAfterItsStart();

        // Then
        assertSoftly(softly -> {
            softly.assertThat(stored.get(MongoCommons.LINEAGE_ORIGIN)).as("the lineage origin stored with the start position in %s", stored).isEqualTo(lineage.origin);
            softly.assertThat(seenByB).as("the events node B received, whose start is earlier than the lineage").contains("e1", "e2", "e3");
        });
    }

    // Node B is registered while stopped, which reads its start position, then e1 is written, and only then does node H
    // start the id, so its first stored checkpoint is an operation time after e1. H delivers e2 and stores a resume
    // token. H then cancels, and the delete of its checkpoint applies but does not end until the test lets it.
    private Lineage aLineageWhoseNodeCancelsAndSubscribesAgainWhileTheDeleteIsUnderWay() {
        nodeB.stop();
        nodeB.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredToB));
        eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);
        awaitANewerSecondThanTheOneNodeBWasRegisteredIn();

        List<CloudEvent> deliveredToH = new CopyOnWriteArrayList<>();
        nodeH.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredToH)).waitUntilStarted().block(TIMEOUT);
        BsonTimestamp origin = (BsonTimestamp) requireNonNull(storedDocument().get(MongoCommons.LINEAGE_ORIGIN), "the lineage origin of the first stored checkpoint");
        eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
        await().atMost(TIMEOUT).until(() -> deliveredToH.stream().anyMatch(event -> event.getId().equals("e2")));
        Checkpoint resumeToken = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(deliveredToH.stream().filter(event -> event.getId().equals("e2")).findFirst().orElseThrow());
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedDocument().get("resumeToken")).as("the resume token stored after e2").isNotNull());
        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).as("the lineage origin carried to the resume token").isEqualTo(origin);

        holdingStorage.holdTheNextDeleteAfterItApplied();
        nodeH.cancelSubscription(SUBSCRIPTION_ID);
        assertThat(holdingStorage.deleteApplied()).as("the delete of the cancelled subscription applied").isTrue();
        assertThat(findStoredDocument()).as("the stored document once the delete applied").isNull();
        return new Lineage(origin, resumeToken, holdingStorage.versionTheDeleteRead());
    }

    // The position of the feed is an operation time to the second, and a lineage that began in the same second as B's
    // start position is not later than it, so B would rightly keep the stored checkpoint
    private void awaitANewerSecondThanTheOneNodeBWasRegisteredIn() {
        ReactorMongoSubscriptionModel feed = new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING);
        BsonTimestamp registeredIn = operationTimeOf(feed);
        await().pollInterval(Duration.ofMillis(100)).atMost(TIMEOUT).until(() -> operationTimeOf(feed).getTime() > registeredIn.getTime());
    }

    private static BsonTimestamp operationTimeOf(ReactorMongoSubscriptionModel feed) {
        return ((org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint) requireNonNull(feed.globalCheckpointAsOfNow().block(TIMEOUT))).operationTime;
    }

    // Starts B once H's write is stored, then writes e3 after B's start. B's position at registration is before e1,
    // so it starts from there unless the stored checkpoint says it began later.
    private List<String> nodeBStartsAndSeesTheEventsAfterItsStart() {
        nodeB.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted().block(TIMEOUT);
        eventStore.write("stream-e3", Flux.just(event("e3"))).block(TIMEOUT);
        await().atMost(TIMEOUT).until(() -> deliveredToB.stream().anyMatch(event -> event.getId().equals("e3")));
        return deliveredToB.stream().map(CloudEvent::getId).toList();
    }

    private record Lineage(BsonTimestamp origin, Checkpoint resumeToken, long versionTheDeleteRead) {
    }

    private Document awaitStoredDocument(Checkpoint expected) {
        await().atMost(TIMEOUT).until(() -> findStoredDocument() != null);
        Document stored = requireNonNull(findStoredDocument());
        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(stored)).as("the checkpoint stored in %s", stored).isEqualTo(expected);
        return stored;
    }

    private static Function<CloudEvent, Mono<Void>> recording(List<CloudEvent> delivered) {
        return event -> Mono.fromRunnable(() -> delivered.add(event));
    }

    private Document storedDocument() {
        return requireNonNull(findStoredDocument());
    }

    private @Nullable Document findStoredDocument() {
        return Mono.from(mongoClient.getDatabase(databaseName).getCollection(checkpointCollectionName).find(new Document("_id", SUBSCRIPTION_ID)).first()).block(TIMEOUT);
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

    // Hides that the model is a SubscriptionModel, so the durable model drives the feed itself and can keep a
    // subscription registered while stopped with the position of the feed at its registration
    private static final class FeedOnly implements CheckpointAwareSubscriptionModel {
        private final ReactorMongoSubscriptionModel model;

        private FeedOnly(ReactorMongoSubscriptionModel model) {
            this.model = model;
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return model.subscribe(filter, startAt);
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return model.globalCheckpoint();
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return model.globalCheckpointAsOfNow();
        }
    }

    // The real storage, except that the next conditional delete is held once it applied, which is after the model has
    // read the version in its condition and before the delete answers, and that a save of a given version is held
    private static final class HoldingStorage implements CheckpointStorage {
        private final CheckpointStorage storage;
        private final CountDownLatch deleteApplied = new CountDownLatch(1);
        private final AtomicLong versionTheDeleteRead = new AtomicLong(-1);
        private final Sinks.Empty<Void> released = Sinks.empty();
        private volatile boolean holdTheNextDelete;
        private volatile long heldSaveVersion = -1;

        private HoldingStorage(CheckpointStorage storage) {
            this.storage = storage;
        }

        private void holdTheNextDeleteAfterItApplied() {
            holdTheNextDelete = true;
        }

        private void holdSavesAt(long version) {
            heldSaveVersion = version;
        }

        private boolean deleteApplied() {
            try {
                return deleteApplied.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        private long versionTheDeleteRead() {
            return versionTheDeleteRead.get();
        }

        private void release() {
            released.tryEmitEmpty();
        }

        @Override
        public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
            if (!holdTheNextDelete || !(condition instanceof CheckpointWriteCondition.NotOlderThan notOlderThan)) {
                return storage.delete(subscriptionId, condition);
            }
            holdTheNextDelete = false;
            versionTheDeleteRead.set(notOlderThan.writeVersion());
            return storage.delete(subscriptionId, condition)
                    .then(Mono.fromRunnable(deleteApplied::countDown))
                    .then(released.asMono());
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (condition instanceof CheckpointWriteCondition.NotOlderThan notOlderThan && notOlderThan.writeVersion() == heldSaveVersion) {
                return released.asMono().then(Mono.defer(() -> storage.save(subscriptionId, checkpoint, condition)));
            }
            return storage.save(subscriptionId, checkpoint, condition);
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return storage.read(subscriptionId);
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
