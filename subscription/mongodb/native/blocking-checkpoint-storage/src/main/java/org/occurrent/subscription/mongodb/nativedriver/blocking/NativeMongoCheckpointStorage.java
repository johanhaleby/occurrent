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

package org.occurrent.subscription.mongodb.nativedriver.blocking;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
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
import org.occurrent.subscription.mongodb.internal.OrdersFirstCheckpointsByOperationTime;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static com.mongodb.client.model.Filters.eq;
import static java.util.Collections.singletonList;
import static java.util.Objects.requireNonNull;
import static org.occurrent.retry.internal.RetryExecution.executeWithRetry;
import static org.occurrent.subscription.mongodb.internal.MongoCloudEventsToJsonDeserializer.ID;
import static org.occurrent.subscription.mongodb.internal.MongoCommons.*;

/**
 * A native sync Java MongoDB implementation of {@link CheckpointStorage} that stores {@link Checkpoint} in MongoDB.
 */
@NullMarked
public class NativeMongoCheckpointStorage implements CheckpointStorage, OrdersFirstCheckpointsByOperationTime {

    private final MongoCollection<Document> checkpointCollection;
    private final RetryStrategy retryStrategy;

    private volatile boolean shutdown = false;

    /**
     * Create a {@code CheckpointStorage} that uses the Native sync Java MongoDB driver to persists the checkpoint in MongoDB.
     * It will by default use a {@link RetryStrategy} for retries, with exponential backoff starting with 100 ms and progressively go up to max 2 seconds wait time between
     * each retry when reading/saving/deleting the checkpoint.
     *
     * @param checkpointCollection The collection into which checkpoints will be stored
     */
    public NativeMongoCheckpointStorage(MongoDatabase database, String checkpointCollection) {
        this(database, checkpointCollection, defaultRetryStrategy());
    }

    /**
     * Create a {@code CheckpointStorage} that uses the Native sync Java MongoDB driver to persists the checkpoint in MongoDB.
     *
     * @param checkpointCollection The collection into which checkpoints will be stored
     */
    public NativeMongoCheckpointStorage(MongoDatabase database, String checkpointCollection, RetryStrategy retryStrategy) {
        this(requireNonNull(database, "Database cannot be null").getCollection(checkpointCollection), retryStrategy);
    }

    /**
     * Create a {@code CheckpointStorage} that uses the Native sync Java MongoDB driver to persists the checkpoint in MongoDB.
     * It will by default use a {@link RetryStrategy} for retries, with exponential backoff starting with 100 ms and progressively go up to max 2 seconds wait time between
     * each retry when reading/saving/deleting the checkpoint.
     *
     * @param checkpointCollection The collection into which checkpoints will be stored
     */
    public NativeMongoCheckpointStorage(MongoCollection<Document> checkpointCollection) {
        this(checkpointCollection, defaultRetryStrategy());
    }

    /**
     * Create a {@code CheckpointStorage} that uses the Native sync Java MongoDB driver to persists the checkpoint in MongoDB.
     *
     * @param checkpointCollection The collection into which checkpoints will be stored
     * @param retryStrategy                  A custom retry strategy to use if there's a problem reading/saving/deleting the checkpoint to the MongoDB storage.
     */
    public NativeMongoCheckpointStorage(MongoCollection<Document> checkpointCollection, RetryStrategy retryStrategy) {
        requireNonNull(checkpointCollection, "checkpointCollection cannot be null");
        requireNonNull(retryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
        this.checkpointCollection = checkpointCollection;
        this.retryStrategy = retryStrategy;
    }


    @Override
    @Nullable
    public Checkpoint read(String subscriptionId) {
        Supplier<@Nullable Checkpoint> read = () -> {
            Document document = checkpointCollection.find(eq(ID, subscriptionId), Document.class).first();
            final Checkpoint position;
            if (document == null) {
                position = null;
            } else {
                position = calculateCheckpointFromMongoStreamPositionDocument(document);
            }

            return position;
        };
        return executeWithRetry(read, __ -> !shutdown, retryStrategy).get();
    }

    @Override
    @NullMarked
    public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
        Document newCheckpointDocument = generateCheckpointDocument(subscriptionId, checkpoint);
        Supplier<Document> save = () -> persistConditionalCheckpointDocument(subscriptionId, newCheckpointDocument, condition);
        // Interpreting the outcome happens outside the retried supplier, so a refusal is thrown once and never
        // retried, see ADR 116, "A refused write throws, and it must never be retried".
        Document afterDocument = requireNonNull(executeWithRetry(save, __ -> !shutdown, retryStrategy).get());
        assertCheckpointWriteSucceeded(subscriptionId, checkpoint, condition, afterDocument);
        return checkpoint;
    }

    @Override
    public boolean evaluatesWriteConditions() {
        return true;
    }

    @Override
    public OptionalLong writeVersion(String subscriptionId) {
        Supplier<OptionalLong> readVersion = () -> {
            Document document = checkpointCollection.find(eq(ID, subscriptionId), Document.class).first();
            return extractWriteVersion(document);
        };
        return requireNonNull(executeWithRetry(readVersion, __ -> !shutdown, retryStrategy).get());
    }

    @Override
    public void delete(String subscriptionId) {
        Runnable delete = () -> checkpointCollection.deleteOne(eq(ID, subscriptionId));
        executeWithRetry(delete, __ -> !shutdown, retryStrategy).run();
    }

    @Override
    public boolean exists(String subscriptionId) {
        Supplier<Boolean> exists = () -> checkpointCollection.find(eq(ID, subscriptionId)).first() != null;
        return requireNonNull(executeWithRetry(exists, __ -> !shutdown, retryStrategy).get());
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
        Document candidateDocument = generateCheckpointDocument(subscriptionId, candidate);
        Supplier<Document> resolve = () -> persistFirstCheckpointRaceResolution(subscriptionId, candidateDocument);
        Document afterDocument = requireNonNull(executeWithRetry(resolve, __ -> !shutdown, retryStrategy).get());
        return interpretFirstCheckpointRaceResolution(afterDocument);
    }

    /**
     * Compares the way {@link #resolveFirstCheckpointRace(String, Checkpoint)} does, and stores {@code writeVersion}
     * in the same {@code findOneAndUpdate}, see
     * {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildFirstCheckpointRaceResolution(Document, long)}.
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
        Document candidateDocument = generateCheckpointDocument(subscriptionId, candidate);
        Supplier<Document> resolve = () -> persistFirstCheckpointRaceResolution(subscriptionId, candidateDocument, writeVersion);
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        Document afterDocument = requireNonNull(executeWithRetry(resolve, __ -> !shutdown, retryStrategy).get());
        return interpretFirstCheckpointRaceResolution(subscriptionId, candidate, afterDocument, writeVersion);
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
        Document candidateDocument = generateCheckpointDocument(subscriptionId, candidate);
        Supplier<@Nullable Document> resolve = () -> persistFirstCheckpointRaceResolutionOverAStoredCheckpoint(subscriptionId, candidateDocument, writeVersion);
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        Document afterDocument = executeWithRetry(resolve, __ -> !shutdown, retryStrategy).get();
        return interpretFirstCheckpointRaceResolution(subscriptionId, candidate, afterDocument, writeVersion);
    }

    /**
     * Stores {@code writeVersion} with the checkpoint stored in one {@code findOneAndUpdate} without upsert, see
     * {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildWriteVersionStamp(long)}, and answers that
     * checkpoint. When nothing is stored, nothing is written and this answers empty.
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
        return interpretWriteVersionStamp(subscriptionId, afterDocument, writeVersion);
    }

    /**
     * The single {@code findOneAndUpdate} round trip {@link #storeWriteVersion(String, long)} is, see
     * {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildWriteVersionStamp(long)}. Package private
     * for the same reason {@link #persistConditionalCheckpointDocument} is.
     */
    @Nullable
    Document persistWriteVersionStamp(String subscriptionId, long writeVersion) {
        return checkpointCollection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(buildWriteVersionStamp(writeVersion)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(false));
    }

    /**
     * The single {@code findOneAndUpdate} round trip {@link #resolveFirstCheckpointRace} is, see
     * {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildFirstCheckpointRaceResolution}. Package
     * private for the same reason {@link #persistConditionalCheckpointDocument} is.
     */
    Document persistFirstCheckpointRaceResolution(String subscriptionId, Document candidateDocument) {
        return requireNonNull(checkpointCollection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(buildFirstCheckpointRaceResolution(candidateDocument)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true)));
    }

    /**
     * The single {@code findOneAndUpdate} round trip {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} is,
     * see {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildFirstCheckpointRaceResolution(Document, long)}.
     * Package private for the same reason {@link #persistConditionalCheckpointDocument} is.
     */
    Document persistFirstCheckpointRaceResolution(String subscriptionId, Document candidateDocument, long writeVersion) {
        return requireNonNull(checkpointCollection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(buildFirstCheckpointRaceResolution(candidateDocument, writeVersion)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true)));
    }

    /**
     * The single {@code findOneAndUpdate} round trip
     * {@link #resolveFirstCheckpointRaceWithoutCreatingACheckpoint(String, Checkpoint, long)} is, the same pipeline as
     * {@link #persistFirstCheckpointRaceResolution(String, Document, long)} without upsert. Package private for the same
     * reason {@link #persistConditionalCheckpointDocument} is.
     */
    @Nullable
    Document persistFirstCheckpointRaceResolutionOverAStoredCheckpoint(String subscriptionId, Document candidateDocument, long writeVersion) {
        return checkpointCollection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(buildFirstCheckpointRaceResolution(candidateDocument, writeVersion)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(false));
    }

    /**
     * The single {@code findOneAndUpdate} round trip a conditional checkpoint write is, see
     * {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildConditionalCheckpointWrite}. Package
     * private so a test can inject a transient failure into it and prove the retry in {@link #save} survives one.
     */
    Document persistConditionalCheckpointDocument(String subscriptionId, Document newCheckpointDocument, CheckpointWriteCondition condition) {
        return requireNonNull(checkpointCollection.findOneAndUpdate(
                eq(ID, subscriptionId),
                singletonList(buildConditionalCheckpointWrite(newCheckpointDocument, condition)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true)));
    }

    private static RetryStrategy defaultRetryStrategy() {
        return RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f);
    }

    @PreDestroy
    public void shutdown() {
        this.shutdown = true;
    }
}