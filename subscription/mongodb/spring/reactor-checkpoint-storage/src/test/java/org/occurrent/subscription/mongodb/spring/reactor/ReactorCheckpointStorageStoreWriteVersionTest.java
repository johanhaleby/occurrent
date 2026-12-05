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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code storeWriteVersion} on the reactor stack, against a MongoDB replica set in a container. The update is the
 * shared {@code MongoCommons} pipeline the blocking storages run, so this checks the answer, the empty signal when
 * nothing is stored, and that a refusal is signalled once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorCheckpointStorageStoreWriteVersionTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String CHECKPOINT_COLLECTION = "checkpoints";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private ReactiveMongoOperations mongoOperations;
    private ReactorCheckpointStorage storage;
    private String subscriptionId;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactorstorewriteversion");
        mongoClient = MongoClients.create(connectionString);
        mongoOperations = new ReactiveMongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        storage = new ReactorCheckpointStorage(mongoOperations, CHECKPOINT_COLLECTION);
        subscriptionId = UUID.randomUUID().toString();
    }

    @AfterEach
    void disconnect() {
        mongoClient.close();
    }

    @Test
    void stores_the_version_with_the_stored_checkpoint_keeps_the_checkpoint_and_answers_it() {
        Checkpoint stored = operationTimeCheckpoint(500);
        storage.save(subscriptionId, stored, CheckpointWriteCondition.notOlderThan(1)).block(TIMEOUT);

        Optional<Checkpoint> answer = storage.storeWriteVersion(subscriptionId, 2).blockOptional(TIMEOUT);

        assertThat(answer).as("answer").contains(stored);
        assertThat(storage.read(subscriptionId).block(TIMEOUT)).as("stored checkpoint").isEqualTo(stored);
        assertThat(storage.writeVersion(subscriptionId).block(TIMEOUT)).as("stored version").isEqualTo(2L);
    }

    @Test
    void removes_the_moved_earlier_mark_so_a_not_older_than_save_of_the_version_goes_through() {
        storage.save(subscriptionId, operationTimeCheckpoint(900), CheckpointWriteCondition.notOlderThan(3)).block(TIMEOUT);
        Checkpoint earlier = operationTimeCheckpoint(100);
        storage.resolveFirstCheckpointRace(subscriptionId, earlier).block(TIMEOUT);
        assertThat(storedDocument()).as("stored document before").containsEntry(MongoCommons.POSITION_MOVED_EARLIER, true);

        Optional<Checkpoint> answer = storage.storeWriteVersion(subscriptionId, 4).blockOptional(TIMEOUT);
        Document afterStore = storedDocument();
        storage.save(subscriptionId, resumeTokenCheckpoint(), CheckpointWriteCondition.notOlderThan(4)).block(TIMEOUT);

        assertThat(answer).as("answer").contains(earlier);
        assertThat(afterStore).as("stored document once the version is stored").doesNotContainKey(MongoCommons.POSITION_MOVED_EARLIER);
        assertThat(storage.read(subscriptionId).block(TIMEOUT)).as("stored checkpoint after the save").isEqualTo(resumeTokenCheckpoint());
        assertThat(storage.writeVersion(subscriptionId).block(TIMEOUT)).as("stored version after the save").isEqualTo(4L);
    }

    @Test
    void answers_empty_and_writes_nothing_when_nothing_is_stored() {
        Optional<Checkpoint> answer = storage.storeWriteVersion(subscriptionId, 2).blockOptional(TIMEOUT);

        assertThat(answer).as("answer").isEmpty();
        assertThat(storedDocument()).as("stored document, no upsert").isNull();
    }

    @Test
    void signals_a_refusal_and_leaves_the_document_as_it_was_when_a_newer_version_is_stored() {
        storage.save(subscriptionId, operationTimeCheckpoint(900), CheckpointWriteCondition.notOlderThan(5)).block(TIMEOUT);
        Document before = storedDocument();

        assertThatThrownBy(() -> storage.storeWriteVersion(subscriptionId, 4).block(TIMEOUT))
                .isInstanceOfSatisfying(CheckpointWriteConditionNotFulfilledException.class, refusal -> {
                    assertThat(refusal.storedVersion).as("stored version of the refusal").hasValue(5L);
                    assertThat(refusal.condition).as("condition of the refusal").isEqualTo(CheckpointWriteCondition.notOlderThan(4));
                });

        assertThat(storedDocument()).as("stored document").isEqualTo(before);
    }

    @Test
    void signals_an_illegal_argument_for_a_negative_version_and_writes_nothing() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        Document before = storedDocument();

        assertThatThrownBy(() -> storage.storeWriteVersion(subscriptionId, -1).block(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);

        assertThat(storedDocument()).as("stored document").isEqualTo(before);
    }

    private @Nullable Document storedDocument() {
        return mongoOperations.findById(subscriptionId, Document.class, CHECKPOINT_COLLECTION).block(TIMEOUT);
    }

    private static MongoResumeTokenCheckpoint resumeTokenCheckpoint() {
        return new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("some-resume-token")));
    }

    private static Checkpoint operationTimeCheckpoint(int seconds) {
        return new MongoOperationTimeCheckpoint(new BsonTimestamp(seconds, 0));
    }
}
