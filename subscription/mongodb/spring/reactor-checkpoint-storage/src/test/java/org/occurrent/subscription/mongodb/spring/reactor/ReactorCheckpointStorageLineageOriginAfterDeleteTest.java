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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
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
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The first position a subscription id was stored from, its {@code lineageOrigin}, is what orders it against another
 * node's start position. A cancel deletes the checkpoint and a subscribe that takes the delete over writes back the
 * checkpoint it read, so the origin has to survive a delete followed by a write of that same checkpoint over nothing.
 * Only a write of what this instance read can have it, since the write is otherwise a first position that starts a
 * lineage of its own.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorCheckpointStorageLineageOriginAfterDeleteTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String CHECKPOINT_COLLECTION = "checkpoints";
    private static final long VERSION = 2;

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
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactorcheckpointlineageorigin");
        mongoClient = MongoClients.create(connectionString);
        mongoOperations = new ReactiveMongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        storage = new ReactorCheckpointStorage(mongoOperations, CHECKPOINT_COLLECTION);
        subscriptionId = UUID.randomUUID().toString();
    }

    @AfterEach
    void disconnect() {
        mongoClient.close();
    }

    @ParameterizedTest
    @MethodSource("deletesAndWritesBack")
    void a_resume_token_read_deleted_and_written_over_nothing_keeps_the_lineage_origin_and_is_still_ordered_against_an_earlier_start(Delete delete, WriteBack writeBack) {
        storage.save(subscriptionId, operationTimeCheckpoint(300), CheckpointWriteCondition.notOlderThan(1)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint(), CheckpointWriteCondition.notOlderThan(VERSION)).block(TIMEOUT);
        Checkpoint read = storage.read(subscriptionId).block(TIMEOUT);
        delete.apply(storage, subscriptionId).block(TIMEOUT);
        assertThat(mongoOperations.findById(subscriptionId, Document.class, CHECKPOINT_COLLECTION).blockOptional(TIMEOUT)).as("stored once deleted").isEmpty();

        writeBack.apply(storage, subscriptionId, read).block(TIMEOUT);

        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).as("lineage origin of %s", storedDocument()).isEqualTo(new BsonTimestamp(300, 0));
        Checkpoint earlier = operationTimeCheckpoint(100);
        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, earlier).blockOptional(TIMEOUT).orElse(null);
        assertThat(resolution).as("resolution of an earlier start against the checkpoint written back").isEqualTo(earlier);
        assertThat(storage.read(subscriptionId).block(TIMEOUT)).as("stored checkpoint after the resolution").isEqualTo(earlier);
    }

    @ParameterizedTest
    @MethodSource("deletesAndWritesBack")
    void an_operation_time_read_deleted_and_written_over_nothing_keeps_the_lineage_origin_it_was_stored_with_instead_of_taking_itself(Delete delete, WriteBack writeBack) {
        storage.save(subscriptionId, operationTimeCheckpoint(300), CheckpointWriteCondition.notOlderThan(1)).block(TIMEOUT);
        storage.save(subscriptionId, operationTimeCheckpoint(900), CheckpointWriteCondition.any()).block(TIMEOUT);
        Checkpoint read = storage.read(subscriptionId).block(TIMEOUT);
        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).as("lineage origin before the delete").isEqualTo(new BsonTimestamp(300, 0));
        delete.apply(storage, subscriptionId).block(TIMEOUT);

        writeBack.apply(storage, subscriptionId, read).block(TIMEOUT);

        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).as("lineage origin of %s", storedDocument()).isEqualTo(new BsonTimestamp(300, 0));
    }

    @ParameterizedTest
    @MethodSource("deletes")
    void a_different_resume_token_written_over_nothing_after_a_read_and_a_delete_gets_no_lineage_origin(Delete delete) {
        storage.save(subscriptionId, operationTimeCheckpoint(300), CheckpointWriteCondition.notOlderThan(1)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint(), CheckpointWriteCondition.notOlderThan(VERSION)).block(TIMEOUT);
        storage.read(subscriptionId).block(TIMEOUT);
        delete.apply(storage, subscriptionId).block(TIMEOUT);

        storage.save(subscriptionId, new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("another-resume-token"))), CheckpointWriteCondition.notOlderThan(VERSION + 1)).block(TIMEOUT);

        assertThat(storedDocument()).doesNotContainKey(MongoCommons.LINEAGE_ORIGIN);
    }

    @ParameterizedTest
    @MethodSource("deletes")
    void a_storage_that_never_read_the_id_writing_the_same_resume_token_over_nothing_gets_no_lineage_origin(Delete delete) {
        storage.save(subscriptionId, operationTimeCheckpoint(300), CheckpointWriteCondition.notOlderThan(1)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint(), CheckpointWriteCondition.notOlderThan(VERSION)).block(TIMEOUT);
        Checkpoint read = storage.read(subscriptionId).block(TIMEOUT);
        delete.apply(storage, subscriptionId).block(TIMEOUT);
        ReactorCheckpointStorage another = new ReactorCheckpointStorage(mongoOperations, CHECKPOINT_COLLECTION);

        another.save(subscriptionId, read, CheckpointWriteCondition.notOlderThan(VERSION + 1)).block(TIMEOUT);

        assertThat(storedDocument()).doesNotContainKey(MongoCommons.LINEAGE_ORIGIN);
    }

    private static Stream<Arguments> deletes() {
        return Stream.of(
                Arguments.of(Named.<Delete>of("an unconditional delete", (storage, id) -> storage.delete(id))),
                Arguments.of(Named.<Delete>of("a notOlderThan delete", (storage, id) -> storage.delete(id, CheckpointWriteCondition.notOlderThan(VERSION)))));
    }

    private static Stream<Arguments> deletesAndWritesBack() {
        return deletes().flatMap(delete -> Stream.of(
                Arguments.of(delete.get()[0], Named.<WriteBack>of("written back notOlderThan the next version", (storage, id, checkpoint) -> storage.save(id, checkpoint, CheckpointWriteCondition.notOlderThan(VERSION + 1)))),
                Arguments.of(delete.get()[0], Named.<WriteBack>of("written back ifAbsent", (storage, id, checkpoint) -> storage.save(id, checkpoint, CheckpointWriteCondition.ifAbsent())))));
    }

    private interface Delete extends BiFunction<ReactorCheckpointStorage, String, Mono<Void>> {
    }

    private interface WriteBack {
        Mono<Checkpoint> apply(ReactorCheckpointStorage storage, String subscriptionId, Checkpoint checkpoint);
    }

    private Document storedDocument() {
        return mongoOperations.findById(subscriptionId, Document.class, CHECKPOINT_COLLECTION).block(TIMEOUT);
    }

    private static MongoResumeTokenCheckpoint resumeTokenCheckpoint() {
        return new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("some-resume-token")));
    }

    private static Checkpoint operationTimeCheckpoint(int seconds) {
        return new MongoOperationTimeCheckpoint(new BsonTimestamp(seconds, 0));
    }
}
