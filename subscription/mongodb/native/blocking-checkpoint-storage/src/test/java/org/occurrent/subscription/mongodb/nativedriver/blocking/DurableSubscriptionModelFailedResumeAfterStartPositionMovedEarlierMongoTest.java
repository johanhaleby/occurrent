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

package org.occurrent.subscription.mongodb.nativedriver.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModelConfig;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.RFC_3339_STRING;
import static org.occurrent.tck.ConformanceEvents.event;

/**
 * A resume at a position reads the checkpoint stored, S, and then stores the position. Another node's start can move
 * the stored checkpoint earlier, to E, in between, which refuses the write until this node's version is stored with E.
 * When the wrapped model's resume then throws, the put-back stores E, the checkpoint the write replaced, and not S,
 * which would skip the events between E and S that the other node delivers from E.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class DurableSubscriptionModelFailedResumeAfterStartPositionMovedEarlierMongoTest {

    private static final String DATABASE = "durablefailedresumemovedearlier";
    private static final String SUBSCRIPTION_ID = "someSubscription";
    private static final long THIS_NODES_VERSION = 2;

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static MongoClient mongoClient;
    private static MongoDatabase database;

    @BeforeAll
    static void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(DATABASE));
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
    }

    @AfterAll
    static void disconnect() {
        mongoClient.close();
    }

    @Test
    void a_resume_at_a_position_that_throws_after_another_node_moved_the_stored_checkpoint_earlier_puts_back_the_earlier_checkpoint() {
        MongoCollection<Document> eventCollection = database.getCollection("events-" + UUID.randomUUID());
        MongoEventStore eventStore = new MongoEventStore(mongoClient, database, eventCollection, new EventStoreConfig(RFC_3339_STRING));
        ExecutorService executor = Executors.newCachedThreadPool();
        ResumeThrowingOnceModel nativeModel = new ResumeThrowingOnceModel(database, eventCollection.getNamespace().getCollectionName(), executor);
        try {
            // Given
            Checkpoint earlier = requireNonNull(nativeModel.globalCheckpoint());
            eventStore.write("stream", List.of(event("between-earlier-and-stored", "SomethingHappened")));
            Checkpoint stored = requireNonNull(nativeModel.globalCheckpoint());
            assertThat(earlier).as("test setup, the other node's start position").isInstanceOf(MongoOperationTimeCheckpoint.class);
            assertThat(stored.asString()).as("test setup, the stored checkpoint is later").isNotEqualTo(earlier.asString());
            RewindingStorage storage = new RewindingStorage(database.getCollection("checkpoints-" + UUID.randomUUID()), earlier);
            storage.save(SUBSCRIPTION_ID, stored);
            DurableSubscriptionModel durable = new DurableSubscriptionModel(nativeModel, storage, new DurableSubscriptionModelConfig(__ -> false), id -> OptionalLong.of(THIS_NODES_VERSION));
            durable.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> {
            }).waitUntilStarted();
            durable.pauseSubscription(SUBSCRIPTION_ID);
            eventStore.write("stream", List.of(event("after-stored", "SomethingHappened")));
            Checkpoint position = requireNonNull(nativeModel.globalCheckpoint());
            assertThat(position.asString()).as("test setup, the position resumed at is later than the stored checkpoint").isNotEqualTo(stored.asString());
            storage.rewindBeforeTheSaveOf(position);
            nativeModel.throwOnTheNextResumeAtAPosition();

            // When
            assertThatThrownBy(() -> durable.resumeSubscription(SUBSCRIPTION_ID, StartAt.checkpoint(position)))
                    .as("the resume at the position")
                    .hasMessage(ResumeThrowingOnceModel.FAILURE);

            // Then
            assertThat(storage.rewound.get()).as("test setup, the other node's start between the read and the write").contains(earlier);
            assertThat(storage.read(SUBSCRIPTION_ID)).as("stored checkpoint after the failed resume").isEqualTo(earlier);
        } finally {
            nativeModel.shutdown();
            executor.shutdown();
        }
    }

    /**
     * Before the conditional save of the position it is told about, and only that once, another node's start at an
     * earlier position moves the stored checkpoint earlier, as the two-argument {@code resolveFirstCheckpointRace} does.
     */
    private static final class RewindingStorage extends NativeMongoCheckpointStorage {
        private final Checkpoint otherNodesStart;
        private final AtomicReference<@Nullable Checkpoint> rewindBefore = new AtomicReference<>();
        final AtomicReference<Optional<Checkpoint>> rewound = new AtomicReference<>(Optional.empty());

        RewindingStorage(MongoCollection<Document> checkpointCollection, Checkpoint otherNodesStart) {
            super(checkpointCollection);
            this.otherNodesStart = otherNodesStart;
        }

        void rewindBeforeTheSaveOf(Checkpoint position) {
            rewindBefore.set(position);
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            @Nullable Checkpoint position = rewindBefore.get();
            if (position != null && condition instanceof CheckpointWriteCondition.NotOlderThan && checkpoint.equals(position)
                && rewindBefore.compareAndSet(position, null)) {
                rewound.set(resolveFirstCheckpointRace(subscriptionId, otherNodesStart));
            }
            return super.save(subscriptionId, checkpoint, condition);
        }
    }

    /**
     * A {@link NativeMongoSubscriptionModel} whose next resume at a position throws, once it is told to.
     */
    private static final class ResumeThrowingOnceModel extends NativeMongoSubscriptionModel {
        static final String FAILURE = "The resume at a position failed";
        private final AtomicBoolean throwOnTheNextResume = new AtomicBoolean();

        ResumeThrowingOnceModel(MongoDatabase database, String eventCollection, ExecutorService executor) {
            super(database, eventCollection, RFC_3339_STRING, executor);
        }

        void throwOnTheNextResumeAtAPosition() {
            throwOnTheNextResume.set(true);
        }

        @Override
        public synchronized Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            if (throwOnTheNextResume.compareAndSet(true, false)) {
                throw new IllegalStateException(FAILURE);
            }
            return super.resumeSubscription(subscriptionId, startAt);
        }
    }
}
