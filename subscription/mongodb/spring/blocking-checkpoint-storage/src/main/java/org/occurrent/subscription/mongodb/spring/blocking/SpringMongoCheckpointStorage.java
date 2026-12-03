/*
 * Copyright 2021 Johan Haleby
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

package org.occurrent.subscription.mongodb.spring.blocking;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import jakarta.annotation.PreDestroy;
import org.bson.Document;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.internal.OrdersFirstCheckpointsByOperationTime;
import org.springframework.data.mongodb.core.MongoOperations;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static com.mongodb.client.model.Filters.eq;
import static java.util.Collections.singletonList;
import static java.util.Objects.requireNonNull;
import static org.occurrent.retry.internal.RetryExecution.executeWithRetry;
import static org.occurrent.subscription.mongodb.internal.MongoCloudEventsToJsonDeserializer.ID;
import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

/**
 * A Spring implementation of {@link CheckpointStorage} that stores {@link Checkpoint} in MongoDB.
 */
@NullMarked
public class SpringMongoCheckpointStorage implements CheckpointStorage, OrdersFirstCheckpointsByOperationTime {

    private final MongoOperations mongoOperations;
    private final String checkpointCollection;
    private final RetryStrategy retryStrategy;

    private volatile boolean shutdown = false;

    /**
     * Create a {@link CheckpointStorage} that uses the Spring's {@link MongoOperations} to persist checkpoints in MongoDB.
     * It will by default use a {@link RetryStrategy} for retries, with exponential backoff starting with 100 ms and progressively go up to max 2 seconds wait time between
     * each retry when reading/saving/deleting the checkpoint.
     *
     * @param mongoOperations                The {@link MongoOperations} that'll be used to store the checkpoint
     * @param checkpointCollection The collection into which checkpoints will be stored
     */
    public SpringMongoCheckpointStorage(MongoOperations mongoOperations, String checkpointCollection) {
        this(mongoOperations, checkpointCollection, RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f));
    }

    /**
     * Create a {@link CheckpointStorage} that uses the Spring's {@link MongoOperations} to persist checkpoints in MongoDB.
     *
     * @param mongoOperations                The {@link MongoOperations} that'll be used to store the checkpoint
     * @param checkpointCollection The collection into which checkpoints will be stored
     * @param retryStrategy                  A custom retry strategy to use if there's a problem reading/saving/deleting the checkpoint to the MongoDB storage.
     */
    public SpringMongoCheckpointStorage(MongoOperations mongoOperations, String checkpointCollection, RetryStrategy retryStrategy) {
        requireNonNull(mongoOperations, "Mongo operations cannot be null");
        requireNonNull(checkpointCollection, "checkpointCollection cannot be null");
        requireNonNull(retryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
        this.mongoOperations = mongoOperations;
        this.checkpointCollection = checkpointCollection;
        this.retryStrategy = retryStrategy;
    }

    @Nullable
    @Override
    public Checkpoint read(String subscriptionId) {
        Supplier<@Nullable Checkpoint> read = () -> {
            Document document = mongoOperations.findOne(query(where(ID).is(subscriptionId)), Document.class, checkpointCollection);
            if (document == null) {
                return null;
            }
            return MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(document);
        };

        return executeWithRetry(read, __ -> !shutdown, retryStrategy).get();
    }

    @Override
    public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
        Document newCheckpointDocument = MongoCommons.generateCheckpointDocument(subscriptionId, checkpoint);
        Supplier<Document> save = () -> persistConditionalCheckpointDocument(subscriptionId, newCheckpointDocument, condition);
        // Interpreting the outcome happens outside the retried supplier, so a refusal is thrown once and never
        // retried, see ADR 116, "A refused write throws, and it must never be retried".
        Document afterDocument = requireNonNull(executeWithRetry(save, __ -> !shutdown, retryStrategy).get());
        MongoCommons.assertCheckpointWriteSucceeded(subscriptionId, checkpoint, condition, afterDocument);
        return checkpoint;
    }

    @Override
    public boolean evaluatesWriteConditions() {
        return true;
    }

    @Override
    public OptionalLong writeVersion(String subscriptionId) {
        Supplier<OptionalLong> readVersion = () -> {
            Document document = mongoOperations.findOne(query(where(ID).is(subscriptionId)), Document.class, checkpointCollection);
            return MongoCommons.extractWriteVersion(document);
        };
        return requireNonNull(executeWithRetry(readVersion, __ -> !shutdown, retryStrategy).get());
    }

    @Override
    public void delete(String subscriptionId) {
        Runnable delete = () -> mongoOperations.remove(query(where(ID).is(subscriptionId)), checkpointCollection);
        executeWithRetry(delete, __ -> !shutdown, retryStrategy).run();
    }

    @Override
    public boolean exists(String subscriptionId) {
        Supplier<Boolean> exists = () -> mongoOperations.exists(query(where(ID).is(subscriptionId)), checkpointCollection);
        return Boolean.TRUE.equals(executeWithRetry(exists, __ -> !shutdown, retryStrategy).get());
    }

    /**
     * Compares by {@link MongoOperationTimeCheckpoint#operationTime}. A stored resume token or generic checkpoint is
     * compared by the operation time of the first position it was delivered on from, when that is stored with it, so
     * {@code candidate} replaces one whose first position is later. ADR 186 says when 0.35.0 stores a checkpoint
     * without it. It answers empty for any other stored checkpoint, for one an older Occurrent version stored, and for a
     * {@code candidate} that is not a
     * {@link MongoOperationTimeCheckpoint} to begin with. See ADR 130 and ADR 186.
     * <p>
     * When {@code candidate} replaces a stored checkpoint, a mark is stored with it, and a
     * {@code notOlderThan} save of a resume token or an operation time is refused until a write replaces the stored
     * checkpoint, or the three-argument {@code resolveFirstCheckpointRace} keeps it.
     */
    @Override
    public Optional<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
        if (!(candidate instanceof MongoOperationTimeCheckpoint)) {
            return Optional.empty();
        }
        Document candidateDocument = MongoCommons.generateCheckpointDocument(subscriptionId, candidate);
        Supplier<Document> resolve = () -> persistFirstCheckpointRaceResolution(subscriptionId, candidateDocument);
        Document afterDocument = requireNonNull(executeWithRetry(resolve, __ -> !shutdown, retryStrategy).get());
        return MongoCommons.interpretFirstCheckpointRaceResolution(afterDocument);
    }

    /**
     * Compares the way {@link #resolveFirstCheckpointRace(String, Checkpoint)} does, and stores {@code writeVersion}
     * in the same {@code findOneAndUpdate}, see {@link MongoCommons#buildFirstCheckpointRaceResolution(Document, long)}.
     * A {@code candidate} that is not a {@link MongoOperationTimeCheckpoint} is stored when nothing is, and keeps a
     * stored checkpoint equal to it, also one an older Occurrent version stored in the legacy
     * {@code subscriptionPosition} field. Answers empty and writes nothing when any other resume token or generic
     * checkpoint is stored, since it can't be compared with {@code candidate}.
     *
     * @throws IllegalArgumentException if {@code writeVersion} is negative
     */
    @Override
    public Optional<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate, long writeVersion) {
        CheckpointWriteCondition.notOlderThan(writeVersion);
        Document candidateDocument = MongoCommons.generateCheckpointDocument(subscriptionId, candidate);
        Supplier<Document> resolve = () -> persistFirstCheckpointRaceResolution(subscriptionId, candidateDocument, writeVersion);
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        Document afterDocument = requireNonNull(executeWithRetry(resolve, __ -> !shutdown, retryStrategy).get());
        return MongoCommons.interpretFirstCheckpointRaceResolution(subscriptionId, candidate, afterDocument, writeVersion);
    }

    /**
     * Compares the way {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} does, in one
     * {@code findOneAndUpdate} without upsert, so when no checkpoint is stored, nothing is written and this answers
     * empty.
     *
     * @throws IllegalArgumentException if {@code writeVersion} is negative
     */
    @Override
    public Optional<Checkpoint> resolveFirstCheckpointRaceWithoutCreatingACheckpoint(String subscriptionId, Checkpoint candidate, long writeVersion) {
        CheckpointWriteCondition.notOlderThan(writeVersion);
        Document candidateDocument = MongoCommons.generateCheckpointDocument(subscriptionId, candidate);
        Supplier<@Nullable Document> resolve = () -> persistFirstCheckpointRaceResolutionOverAStoredCheckpoint(subscriptionId, candidateDocument, writeVersion);
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        Document afterDocument = executeWithRetry(resolve, __ -> !shutdown, retryStrategy).get();
        return MongoCommons.interpretFirstCheckpointRaceResolution(subscriptionId, candidate, afterDocument, writeVersion);
    }

    /**
     * Stores {@code writeVersion} with the checkpoint stored in one {@code findOneAndUpdate} without upsert, see
     * {@link MongoCommons#buildWriteVersionStamp(long)}, and answers that checkpoint. When nothing is stored, nothing
     * is written and this answers empty.
     *
     * @throws org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException if the stored version is newer
     *                                                                                   than {@code writeVersion}, and
     *                                                                                   then nothing is written
     * @throws IllegalArgumentException                                                  if {@code writeVersion} is
     *                                                                                   negative
     */
    @Override
    public Optional<Checkpoint> storeWriteVersion(String subscriptionId, long writeVersion) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        CheckpointWriteCondition.notOlderThan(writeVersion);
        Supplier<@Nullable Document> store = () -> persistWriteVersionStamp(subscriptionId, writeVersion);
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        Document afterDocument = executeWithRetry(store, __ -> !shutdown, retryStrategy).get();
        return MongoCommons.interpretWriteVersionStamp(subscriptionId, afterDocument, writeVersion);
    }

    /**
     * The single {@code findOneAndUpdate} round trip {@link #storeWriteVersion(String, long)} is, reached the same way
     * {@link #persistConditionalCheckpointDocument} is. See {@link MongoCommons#buildWriteVersionStamp(long)}.
     */
    @Nullable
    Document persistWriteVersionStamp(String subscriptionId, long writeVersion) {
        MongoCollection<Document> collection = mongoOperations.getCollection(checkpointCollection);
        return collection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(MongoCommons.buildWriteVersionStamp(writeVersion)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(false));
    }

    /**
     * The single {@code findOneAndUpdate} round trip {@link #resolveFirstCheckpointRace} is, reached the same way
     * {@link #persistConditionalCheckpointDocument} is. See
     * {@link MongoCommons#buildFirstCheckpointRaceResolution}.
     */
    Document persistFirstCheckpointRaceResolution(String subscriptionId, Document candidateDocument) {
        MongoCollection<Document> collection = mongoOperations.getCollection(checkpointCollection);
        return requireNonNull(collection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(MongoCommons.buildFirstCheckpointRaceResolution(candidateDocument)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true)));
    }

    /**
     * The single {@code findOneAndUpdate} round trip {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} is,
     * reached the same way {@link #persistConditionalCheckpointDocument} is. See
     * {@link MongoCommons#buildFirstCheckpointRaceResolution(Document, long)}.
     */
    Document persistFirstCheckpointRaceResolution(String subscriptionId, Document candidateDocument, long writeVersion) {
        MongoCollection<Document> collection = mongoOperations.getCollection(checkpointCollection);
        return requireNonNull(collection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(MongoCommons.buildFirstCheckpointRaceResolution(candidateDocument, writeVersion)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true)));
    }

    /**
     * The single {@code findOneAndUpdate} round trip
     * {@link #resolveFirstCheckpointRaceWithoutCreatingACheckpoint(String, Checkpoint, long)} is, the same pipeline as
     * {@link #persistFirstCheckpointRaceResolution(String, Document, long)} without upsert, reached the same way
     * {@link #persistConditionalCheckpointDocument} is.
     */
    @Nullable
    Document persistFirstCheckpointRaceResolutionOverAStoredCheckpoint(String subscriptionId, Document candidateDocument, long writeVersion) {
        MongoCollection<Document> collection = mongoOperations.getCollection(checkpointCollection);
        return collection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(MongoCommons.buildFirstCheckpointRaceResolution(candidateDocument, writeVersion)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(false));
    }

    /**
     * The single {@code findOneAndUpdate} round trip a conditional checkpoint write is, reached through the
     * underlying driver collection because {@link MongoOperations} has no pipeline-update equivalent that returns
     * the document a write produced. See
     * {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildConditionalCheckpointWrite}. Package
     * private so a test can inject a transient failure into it and prove the retry in {@link #save} survives one.
     */
    Document persistConditionalCheckpointDocument(String subscriptionId, Document newCheckpointDocument, CheckpointWriteCondition condition) {
        MongoCollection<Document> collection = mongoOperations.getCollection(checkpointCollection);
        return requireNonNull(collection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(MongoCommons.buildConditionalCheckpointWrite(newCheckpointDocument, condition)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true)));
    }

    @PreDestroy
    void shutdown() {
        shutdown = true;
    }
}
