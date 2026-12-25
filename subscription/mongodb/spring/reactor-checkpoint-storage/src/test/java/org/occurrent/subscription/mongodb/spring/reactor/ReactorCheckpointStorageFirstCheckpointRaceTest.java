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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.reactor.internal.CheckpointGeneration;
import org.occurrent.subscription.internal.NewerCheckpointRefusal;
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
import java.util.OptionalLong;
import java.util.UUID;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * {@code resolveFirstCheckpointRace} against a real replica set on the reactor stack. The comparison itself is the
 * shared {@code MongoCommons} pipeline, already checked in
 * {@code NativeMongoCheckpointStorageFirstCheckpointRaceTest}; this confirms the reactive plumbing around it, in
 * particular that the resolution signals empty rather than an element for a stored checkpoint it cannot compare.
 * See ADR 130.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorCheckpointStorageFirstCheckpointRaceTest {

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
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactorcheckpointrace");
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
    void writes_the_candidate_when_nothing_is_stored() {
        Checkpoint candidate = operationTimeCheckpoint(200);

        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, candidate).block(TIMEOUT);

        assertThat(resolution.asString()).isEqualTo(candidate.asString());
        assertThat(storage.read(subscriptionId).block(TIMEOUT).asString()).isEqualTo(candidate.asString());
    }

    @Test
    void the_candidate_replaces_a_stored_operation_time_that_is_later() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        Checkpoint candidate = operationTimeCheckpoint(100);

        storage.resolveFirstCheckpointRace(subscriptionId, candidate).block(TIMEOUT);

        assertThat(storage.read(subscriptionId).block(TIMEOUT).asString()).isEqualTo(candidate.asString());
    }

    @Test
    void a_stored_operation_time_that_is_earlier_than_the_candidate_is_left_untouched() {
        Checkpoint earlierStored = operationTimeCheckpoint(100);
        storage.save(subscriptionId, earlierStored).block(TIMEOUT);

        storage.resolveFirstCheckpointRace(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);

        assertThat(storage.read(subscriptionId).block(TIMEOUT).asString()).isEqualTo(earlierStored.asString());
    }

    @Test
    void a_stored_generic_checkpoint_cannot_be_compared_and_is_left_untouched() {
        storage.save(subscriptionId, new StringBasedCheckpoint("a-caller-supplied-position")).block(TIMEOUT);

        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, operationTimeCheckpoint(500)).blockOptional(TIMEOUT).orElse(null);

        assertThat(resolution).isNull();
        assertThat(storage.read(subscriptionId).block(TIMEOUT).asString()).isEqualTo("a-caller-supplied-position");
    }

    @Test
    void a_candidate_that_is_not_an_operation_time_checkpoint_signals_empty_and_touches_nothing() {
        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, new StringBasedCheckpoint("not-an-operation-time"))
                .blockOptional(TIMEOUT).orElse(null);

        assertThat(resolution).isNull();
        assertThat(storage.read(subscriptionId).blockOptional(TIMEOUT)).isEmpty();
    }

    @Test
    void a_write_of_an_operation_time_over_nothing_stored_sets_the_lineage_origin_to_it() {
        storage.save(subscriptionId, operationTimeCheckpoint(300)).block(TIMEOUT);

        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).isEqualTo(new BsonTimestamp(300, 0));
    }

    @Test
    void a_write_of_a_resume_token_over_nothing_stored_sets_no_lineage_origin() {
        storage.save(subscriptionId, resumeTokenCheckpoint()).block(TIMEOUT);

        assertThat(storedDocument()).doesNotContainKey(MongoCommons.LINEAGE_ORIGIN);
    }

    @Test
    void a_not_older_than_write_of_a_resume_token_over_an_operation_time_keeps_the_lineage_origin() {
        storage.save(subscriptionId, operationTimeCheckpoint(300), CheckpointWriteCondition.notOlderThan(1)).block(TIMEOUT);

        storage.save(subscriptionId, resumeTokenCheckpoint(), CheckpointWriteCondition.notOlderThan(2)).block(TIMEOUT);

        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).isEqualTo(new BsonTimestamp(300, 0));
    }

    @Test
    void a_stored_resume_token_whose_lineage_began_later_than_the_candidate_is_replaced_by_it_without_a_mark() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint()).block(TIMEOUT);
        Checkpoint candidate = operationTimeCheckpoint(100);

        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, candidate).block(TIMEOUT);

        assertThat(resolution.asString()).isEqualTo(candidate.asString());
        assertThat(storage.read(subscriptionId).block(TIMEOUT).asString())
                .as("the earlier position governs, so the events between it and the token's line of delivery are not skipped")
                .isEqualTo(candidate.asString());
        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).isEqualTo(new BsonTimestamp(100, 0));
        assertThat(storedDocument()).doesNotContainKey(MongoCommons.POSITION_MOVED_EARLIER);
    }

    @Test
    void a_stored_resume_token_whose_lineage_began_earlier_than_the_candidate_is_kept_and_signals_empty() {
        storage.save(subscriptionId, operationTimeCheckpoint(100)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint()).block(TIMEOUT);
        Document before = storedDocument();

        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, operationTimeCheckpoint(900)).blockOptional(TIMEOUT).orElse(null);

        assertThat(resolution).isNull();
        assertThat(storedDocument()).as("stored document").isEqualTo(before);
    }

    @Test
    void a_stored_resume_token_whose_lineage_began_at_the_candidate_is_kept_and_signals_empty() {
        storage.save(subscriptionId, operationTimeCheckpoint(500)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint()).block(TIMEOUT);
        Document before = storedDocument();

        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, operationTimeCheckpoint(500)).blockOptional(TIMEOUT).orElse(null);

        assertThat(resolution).isNull();
        assertThat(storedDocument()).as("stored document").isEqualTo(before);
    }

    @Test
    void a_stored_resume_token_without_a_lineage_origin_as_a_version_before_0_35_stored_it_is_kept_and_signals_empty() {
        MongoResumeTokenCheckpoint stored = resumeTokenCheckpoint();
        mongoOperations.insert(MongoCommons.generateCheckpointDocument(subscriptionId, stored), CHECKPOINT_COLLECTION).block(TIMEOUT);
        Document before = storedDocument();

        Checkpoint resolution = storage.resolveFirstCheckpointRace(subscriptionId, operationTimeCheckpoint(100)).blockOptional(TIMEOUT).orElse(null);

        assertThat(before).doesNotContainKey(MongoCommons.LINEAGE_ORIGIN);
        assertThat(resolution).isNull();
        assertThat(storedDocument()).as("stored document").isEqualTo(before);
        assertThat(storage.read(subscriptionId).block(TIMEOUT).asString()).isEqualTo(stored.asString());
    }

    @Test
    void a_save_made_under_the_generation_read_before_a_stored_operation_time_was_moved_earlier_is_refused() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        CheckpointGeneration h = new CheckpointGeneration();
        read(h);
        Checkpoint candidate = operationTimeCheckpoint(100);
        resolve(new CheckpointGeneration(), candidate);

        Throwable throwable = catchThrowable(() -> save(h, operationTimeCheckpoint(950), CheckpointWriteCondition.any()));

        assertThat(h.current()).isEqualTo(OptionalLong.of(0));
        assertThat(throwable).isInstanceOf(NewerCheckpointRefusal.class);
        assertStored(candidate, 1);
    }

    @Test
    void a_save_made_under_the_generation_read_before_a_stored_resume_token_was_moved_earlier_is_refused() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint()).block(TIMEOUT);
        CheckpointGeneration h = new CheckpointGeneration();
        read(h);
        Checkpoint candidate = operationTimeCheckpoint(100);
        resolve(new CheckpointGeneration(), candidate);

        Throwable throwable = catchThrowable(() -> save(h, resumeTokenCheckpoint(), CheckpointWriteCondition.any()));

        assertThat(h.current()).isEqualTo(OptionalLong.of(0));
        assertThat(throwable).isInstanceOf(NewerCheckpointRefusal.class);
        assertStored(candidate, 1);
    }

    @Test
    void a_not_older_than_save_made_under_an_old_generation_is_refused_even_with_a_newer_version() {
        storage.save(subscriptionId, operationTimeCheckpoint(900), CheckpointWriteCondition.notOlderThan(1)).block(TIMEOUT);
        CheckpointGeneration h = new CheckpointGeneration();
        read(h);
        Checkpoint candidate = operationTimeCheckpoint(100);
        resolve(new CheckpointGeneration(), candidate);

        Throwable throwable = catchThrowable(() -> save(h, operationTimeCheckpoint(950), CheckpointWriteCondition.notOlderThan(2)));

        assertThat(throwable).isInstanceOf(NewerCheckpointRefusal.class);
        assertStored(candidate, 1);
    }

    @Test
    void the_node_that_moved_the_checkpoint_earlier_keeps_saving_while_the_old_generation_stays_refused() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        CheckpointGeneration h = new CheckpointGeneration();
        read(h);
        CheckpointGeneration b = new CheckpointGeneration();
        resolve(b, operationTimeCheckpoint(100));
        Checkpoint progressOfB = operationTimeCheckpoint(200);

        save(b, progressOfB, CheckpointWriteCondition.any());
        Throwable afterProgressOfB = catchThrowable(() -> save(h, operationTimeCheckpoint(950), CheckpointWriteCondition.any()));

        assertThat(b.current()).isEqualTo(OptionalLong.of(1));
        assertThat(afterProgressOfB).isInstanceOf(NewerCheckpointRefusal.class);
        assertStored(progressOfB, 1);

        CheckpointGeneration third = new CheckpointGeneration();
        read(third);
        Checkpoint progressOfThird = operationTimeCheckpoint(300);

        save(third, progressOfThird, CheckpointWriteCondition.any());
        Throwable afterProgressOfThird = catchThrowable(() -> save(h, operationTimeCheckpoint(950), CheckpointWriteCondition.any()));

        assertThat(third.current()).isEqualTo(OptionalLong.of(1));
        assertThat(afterProgressOfThird).isInstanceOf(NewerCheckpointRefusal.class);
        assertStored(progressOfThird, 1);
    }

    @Test
    void a_save_before_the_checkpoint_is_moved_earlier_succeeds_and_the_next_one_is_refused() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        CheckpointGeneration h = new CheckpointGeneration();
        read(h);
        MongoResumeTokenCheckpoint progressOfH = resumeTokenCheckpoint();

        save(h, progressOfH, CheckpointWriteCondition.any());
        assertStored(progressOfH, 0);
        Checkpoint candidate = operationTimeCheckpoint(100);
        Checkpoint resolution = resolve(new CheckpointGeneration(), candidate);
        Throwable throwable = catchThrowable(() -> save(h, resumeTokenCheckpoint(), CheckpointWriteCondition.any()));

        assertThat(resolution.asString()).isEqualTo(candidate.asString());
        assertThat(throwable).isInstanceOf(NewerCheckpointRefusal.class);
        assertStored(candidate, 1);
    }

    @Test
    void a_checkpoint_stored_without_a_generation_is_at_generation_0_until_it_is_first_moved_earlier() {
        mongoOperations.insert(MongoCommons.generateCheckpointDocument(subscriptionId, operationTimeCheckpoint(900)), CHECKPOINT_COLLECTION).block(TIMEOUT);
        CheckpointGeneration h = new CheckpointGeneration();

        read(h);
        Checkpoint progress = operationTimeCheckpoint(950);
        save(h, progress, CheckpointWriteCondition.any());

        assertThat(h.current()).isEqualTo(OptionalLong.of(0));
        assertThat(storedDocument()).doesNotContainKey(MongoCommons.GENERATION);
        assertStored(progress, 0);

        Checkpoint candidate = operationTimeCheckpoint(100);
        resolve(new CheckpointGeneration(), candidate);

        assertStored(candidate, 1);
    }

    @Test
    void a_save_without_a_generation_in_the_context_is_not_refused_after_the_checkpoint_was_moved_earlier() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        resolve(new CheckpointGeneration(), operationTimeCheckpoint(100));
        Checkpoint progress = operationTimeCheckpoint(950);

        storage.save(subscriptionId, progress).block(TIMEOUT);

        assertStored(progress, 1);
    }

    @Test
    void a_save_with_a_generation_that_recorded_nothing_is_not_refused_and_records_the_stored_one() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        resolve(new CheckpointGeneration(), operationTimeCheckpoint(100));
        CheckpointGeneration nothingRecorded = new CheckpointGeneration();
        Checkpoint progress = operationTimeCheckpoint(950);

        save(nothingRecorded, progress, CheckpointWriteCondition.any());

        assertStored(progress, 1);
        assertThat(nothingRecorded.current()).isEqualTo(OptionalLong.of(1));
    }

    @Test
    void an_if_absent_save_made_under_an_old_generation_is_refused_as_an_unmet_condition() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        CheckpointGeneration h = new CheckpointGeneration();
        read(h);
        Checkpoint candidate = operationTimeCheckpoint(100);
        resolve(new CheckpointGeneration(), candidate);

        Throwable throwable = catchThrowable(() -> save(h, operationTimeCheckpoint(950), CheckpointWriteCondition.ifAbsent()));

        assertThat(throwable)
                .isInstanceOf(CheckpointWriteConditionNotFulfilledException.class)
                .isNotInstanceOf(NewerCheckpointRefusal.class);
        assertStored(candidate, 1);
    }

    @Test
    void a_resolve_that_keeps_an_earlier_or_equal_stored_checkpoint_does_not_raise_the_generation() {
        storage.save(subscriptionId, operationTimeCheckpoint(900)).block(TIMEOUT);
        Checkpoint stored = operationTimeCheckpoint(100);
        resolve(new CheckpointGeneration(), stored);
        CheckpointGeneration h = new CheckpointGeneration();
        read(h);

        resolve(new CheckpointGeneration(), operationTimeCheckpoint(100));
        resolve(new CheckpointGeneration(), operationTimeCheckpoint(500));

        assertStored(stored, 1);
        Checkpoint progress = operationTimeCheckpoint(200);
        save(h, progress, CheckpointWriteCondition.any());
        assertStored(progress, 1);
    }

    @Test
    void a_resolve_that_signals_empty_records_no_generation() {
        storage.save(subscriptionId, operationTimeCheckpoint(100)).block(TIMEOUT);
        storage.save(subscriptionId, resumeTokenCheckpoint()).block(TIMEOUT);
        CheckpointGeneration generation = new CheckpointGeneration();

        Checkpoint resolution = resolve(generation, operationTimeCheckpoint(900));

        assertThat(resolution).isNull();
        assertThat(generation.current()).isEmpty();
        assertThat(storedDocument()).doesNotContainKey(MongoCommons.GENERATION);
    }

    private void read(CheckpointGeneration generation) {
        storage.read(subscriptionId).contextWrite(generation::putIn).block(TIMEOUT);
    }

    private void save(CheckpointGeneration generation, Checkpoint checkpoint, CheckpointWriteCondition condition) {
        storage.save(subscriptionId, checkpoint, condition).contextWrite(generation::putIn).block(TIMEOUT);
    }

    private Checkpoint resolve(CheckpointGeneration generation, Checkpoint candidate) {
        return storage.resolveFirstCheckpointRace(subscriptionId, candidate).contextWrite(generation::putIn).blockOptional(TIMEOUT).orElse(null);
    }

    private void assertStored(Checkpoint checkpoint, long generation) {
        assertThat(storage.read(subscriptionId).block(TIMEOUT).asString()).as("stored checkpoint").isEqualTo(checkpoint.asString());
        assertThat(MongoCommons.extractGeneration(storedDocument())).as("stored generation").isEqualTo(generation);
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
