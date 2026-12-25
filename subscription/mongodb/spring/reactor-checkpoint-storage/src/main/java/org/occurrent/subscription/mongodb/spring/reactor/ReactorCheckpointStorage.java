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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReturnDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.internal.CheckpointGeneration;
import org.occurrent.subscription.internal.NewerCheckpointRefusal;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.springframework.data.mongodb.core.query.Criteria;
import reactor.core.publisher.Mono;
import reactor.util.context.ContextView;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static java.util.Collections.singletonList;
import static java.util.Objects.requireNonNull;
import static org.occurrent.subscription.mongodb.internal.MongoCloudEventsToJsonDeserializer.ID;
import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

/**
 * A Spring implementation of {@link CheckpointStorage} that stores {@link Checkpoint} in MongoDB.
 */
@NullMarked
public class ReactorCheckpointStorage implements CheckpointStorage {
    private static final int MAX_LINEAGES_READ = 1024;

    private final ReactiveMongoOperations mongo;
    private final String checkpointCollection;
    private final Retry retry;
    // Per id, the checkpoint of the last read that found a lineage origin, and that origin. At most MAX_LINEAGES_READ
    // ids, dropping first the one whose last save, or last read that found an origin, came longest ago
    private final Map<String, ReadLineage> lineagesRead = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, ReadLineage> eldest) {
            return size() > MAX_LINEAGES_READ;
        }
    };

    /**
     * Create a new instance of {@link ReactorCheckpointStorage}. Uses a default {@link Retry} with the same
     * exponential backoff interval as the blocking {@code SpringMongoCheckpointStorage}, 100 ms up to 2 seconds,
     * but bounded to 5 attempts before the original failure is rethrown, rather than retrying without limit.
     *
     * @param mongo                    The {@link ReactiveMongoOperations} implementation to use persisting checkpoints to MongoDB.
     * @param checkpointCollection The collection that will contain the checkpoint for each subscriber.
     */
    public ReactorCheckpointStorage(ReactiveMongoOperations mongo, String checkpointCollection) {
        this(mongo, checkpointCollection, defaultRetry());
    }

    /**
     * Create a new instance of {@link ReactorCheckpointStorage}.
     *
     * @param mongo                    The {@link ReactiveMongoOperations} implementation to use persisting checkpoints to MongoDB.
     * @param checkpointCollection The collection that will contain the checkpoint for each subscriber.
     * @param retry                       The {@link Retry} to use if there's a problem reading/saving/deleting the checkpoint in MongoDB.
     */
    public ReactorCheckpointStorage(ReactiveMongoOperations mongo, String checkpointCollection, Retry retry) {
        requireNonNull(mongo, ReactiveMongoOperations.class.getSimpleName() + " cannot be null");
        requireNonNull(checkpointCollection, "checkpointCollection cannot be null");
        requireNonNull(retry, Retry.class.getSimpleName() + " cannot be null");
        this.mongo = mongo;
        this.checkpointCollection = checkpointCollection;
        this.retry = retry;
    }

    /**
     * {@inheritDoc}
     * <p>
     * A save the reactor durable model makes for one of its subscriptions is also refused, atomically with the write,
     * once a {@link #resolveFirstCheckpointRace} by another node moved the stored checkpoint to an earlier position
     * after that subscription started. The stored checkpoint stays as the resolution wrote it, and the model starts the
     * subscription again from it. No other caller's save is refused for it. See #1598.
     */
    @Override
    public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
        return Mono.deferContextual(context -> {
            @Nullable CheckpointGeneration generation = CheckpointGeneration.in(context);
            // An ifAbsent() write goes only over nothing stored, which no resolution can have moved earlier
            @Nullable Long madeUnder = generation == null || condition instanceof CheckpointWriteCondition.IfAbsent || generation.current().isEmpty() ? null
                    : generation.current().getAsLong();
            Document newCheckpointDocument = MongoCommons.generateCheckpointDocument(subscriptionId, checkpoint);
            @Nullable BsonTimestamp lineageOrigin = lineageOriginRead(subscriptionId, checkpoint);
            return persistConditionalCheckpointDocument(subscriptionId, newCheckpointDocument, condition, lineageOrigin, madeUnder)
                    .retryWhen(retry)
                    // Interpreting the outcome happens outside retryWhen, so a refusal is signalled once and never
                    // retried, see ADR 116, "A refused write throws, and it must never be retried".
                    .map(afterDocument -> {
                        // A write keeps the stored generation, so a later one after it shows the write was refused
                        long storedGeneration = MongoCommons.extractGeneration(afterDocument);
                        if (madeUnder != null && storedGeneration > madeUnder) {
                            throw NewerCheckpointRefusal.ofGeneration(subscriptionId, storedGeneration, madeUnder);
                        }
                        MongoCommons.assertCheckpointWriteSucceeded(subscriptionId, checkpoint, condition, afterDocument);
                        if (generation != null) {
                            generation.observed(storedGeneration);
                        }
                        return checkpoint;
                    });
        });
    }

    @Override
    public boolean evaluatesWriteConditions() {
        return true;
    }

    @Override
    public Mono<Long> writeVersion(String subscriptionId) {
        return mongo.findOne(query(where(ID).is(subscriptionId)), Document.class, checkpointCollection)
                .retryWhen(retry)
                .flatMap(document -> {
                    OptionalLong version = MongoCommons.extractWriteVersion(document);
                    return version.isPresent() ? Mono.just(version.getAsLong()) : Mono.empty();
                });
    }

    @Override
    public Mono<Void> delete(String subscriptionId) {
        return mongo.remove(query(where(ID).is(subscriptionId)), checkpointCollection).retryWhen(retry).then();
    }

    /**
     * Deletes with a single remove filtered on the {@code _id} and on {@code notOlderThan}, so a checkpoint written at
     * a higher version first is never deleted. The {@code _id} matches at most one document, and MongoDB
     * applies a write to one document atomically. When nothing was deleted, a read tells a refusal apart from nothing
     * being stored.
     * <p>
     * A delete the reactor durable model makes for a cancel is also refused, in the same remove, once a
     * {@link #resolveFirstCheckpointRace} by another node moved the stored checkpoint to an earlier position after the
     * delete read it. The stored checkpoint stays as the resolution wrote it. No other caller's delete is refused for
     * it. See #2034.
     */
    @Override
    public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(condition, CheckpointWriteCondition.class.getSimpleName() + " cannot be null");
        return Mono.deferContextual(context -> {
            @Nullable CheckpointGeneration generation = CheckpointGeneration.in(context);
            @Nullable Long madeUnder = generation == null || generation.current().isEmpty() ? null : generation.current().getAsLong();
            List<Criteria> refusing = new ArrayList<>();
            switch (condition) {
                case CheckpointWriteCondition.Any ignored -> {
                    if (madeUnder == null) {
                        return delete(subscriptionId);
                    }
                }
                case CheckpointWriteCondition.IfAbsent ignored -> {
                    return refusedOrNothingStored(subscriptionId, condition, null);
                }
                case CheckpointWriteCondition.NotOlderThan notOlderThan -> refusing.add(new Criteria().orOperator(
                        where(MongoCommons.WRITE_VERSION).exists(false),
                        where(MongoCommons.WRITE_VERSION).lte(notOlderThan.writeVersion())));
            }
            // A document without a generation is at generation 0, which no generation recorded is below
            if (madeUnder != null) {
                refusing.add(new Criteria().orOperator(
                        where(MongoCommons.GENERATION).exists(false),
                        where(MongoCommons.GENERATION).lte(madeUnder)));
            }
            return mongo.remove(query(where(ID).is(subscriptionId).andOperator(refusing)), checkpointCollection)
                    .retryWhen(retry)
                    .flatMap(result -> result.getDeletedCount() > 0 ? Mono.empty() : refusedOrNothingStored(subscriptionId, condition, madeUnder));
        });
    }

    @Override
    public boolean evaluatesDeleteConditions() {
        return true;
    }

    private Mono<Void> refusedOrNothingStored(String subscriptionId, CheckpointWriteCondition condition, @Nullable Long madeUnder) {
        return mongo.findOne(query(where(ID).is(subscriptionId)), Document.class, checkpointCollection)
                .retryWhen(retry)
                .flatMap(document -> {
                    OptionalLong storedVersion = MongoCommons.extractWriteVersion(document);
                    boolean refusedByCondition = switch (condition) {
                        case CheckpointWriteCondition.Any ignored -> false;
                        case CheckpointWriteCondition.IfAbsent ignored -> true;
                        case CheckpointWriteCondition.NotOlderThan notOlderThan ->
                                storedVersion.isPresent() && storedVersion.getAsLong() > notOlderThan.writeVersion();
                    };
                    if (refusedByCondition) {
                        return Mono.<Void>error(new CheckpointWriteConditionNotFulfilledException(subscriptionId, storedVersion, condition));
                    }
                    long storedGeneration = MongoCommons.extractGeneration(document);
                    return madeUnder != null && storedGeneration > madeUnder
                            ? Mono.<Void>error(NewerCheckpointRefusal.ofGeneration(subscriptionId, storedGeneration, madeUnder))
                            : Mono.<Void>empty();
                });
    }

    /**
     * The single {@code findOneAndUpdate} round trip a conditional checkpoint write is, reached through the
     * underlying reactive streams collection because {@link ReactiveMongoOperations} has no pipeline-update
     * equivalent that returns the document a write produced. See
     * {@link org.occurrent.subscription.mongodb.internal.MongoCommons#buildConditionalCheckpointWrite}.
     */
    private Mono<Document> persistConditionalCheckpointDocument(String subscriptionId, Document newCheckpointDocument, CheckpointWriteCondition condition,
                                                                @Nullable BsonTimestamp lineageOrigin, @Nullable Long generation) {
        return mongo.getCollection(checkpointCollection)
                .flatMap(collection -> Mono.from(collection.findOneAndUpdate(
                        Filters.eq(ID, subscriptionId),
                        singletonList(MongoCommons.buildConditionalCheckpointWrite(newCheckpointDocument, condition, lineageOrigin, false, generation)),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true))));
    }

    @Override
    public Mono<Checkpoint> read(String subscriptionId) {
        return Mono.deferContextual(context -> mongo.findOne(query(where(ID).is(subscriptionId)), Document.class, checkpointCollection)
                .retryWhen(retry)
                .map(document -> {
                    Checkpoint checkpoint = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(document);
                    rememberLineageRead(subscriptionId, checkpoint, document);
                    observeGeneration(context, document);
                    return checkpoint;
                }));
    }

    // Records the generation of the checkpoint the durable model's start began from, see CheckpointGeneration
    private static void observeGeneration(ContextView context, Document document) {
        @Nullable CheckpointGeneration generation = CheckpointGeneration.in(context);
        if (generation != null) {
            generation.observed(MongoCommons.extractGeneration(document));
        }
    }

    // Remembered so a write back of this checkpoint over nothing stored, as when a subscribe takes over the delete of
    // a cancel, keeps its lineage origin. The origin was stored with this checkpoint, so it claims no undelivered event
    private void rememberLineageRead(String subscriptionId, Checkpoint checkpoint, Document document) {
        if (document.get(MongoCommons.LINEAGE_ORIGIN) instanceof BsonTimestamp lineageOrigin) {
            synchronized (lineagesRead) {
                lineagesRead.put(subscriptionId, new ReadLineage(checkpoint, lineageOrigin));
            }
        }
    }

    private @Nullable BsonTimestamp lineageOriginRead(String subscriptionId, Checkpoint checkpoint) {
        synchronized (lineagesRead) {
            ReadLineage read = lineagesRead.get(subscriptionId);
            return read != null && read.checkpoint().equals(checkpoint) ? read.lineageOrigin() : null;
        }
    }

    private record ReadLineage(Checkpoint checkpoint, BsonTimestamp lineageOrigin) {
    }

    /**
     * Compares by {@link MongoOperationTimeCheckpoint#operationTime}. A stored resume token or generic checkpoint is
     * compared by the operation time of the first position it was delivered on from, when that is stored with it, so
     * {@code candidate} replaces one whose first position is later. ADR 186 says when 0.35.0 stores a checkpoint
     * without it. It signals empty for any other stored checkpoint, for one an older Occurrent version stored, and for a
     * {@code candidate} that is not a
     * {@link MongoOperationTimeCheckpoint} to begin with. See ADR 130 and ADR 186.
     */
    @Override
    public Mono<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
        if (!(candidate instanceof MongoOperationTimeCheckpoint)) {
            return Mono.empty();
        }
        Document candidateDocument = MongoCommons.generateCheckpointDocument(subscriptionId, candidate);
        // A write over a stored checkpoint raises its generation, so the start that wrote it records the raised one
        return Mono.deferContextual(context -> persistFirstCheckpointRaceResolution(subscriptionId, candidateDocument)
                .retryWhen(retry)
                .flatMap(afterDocument -> MongoCommons.interpretFirstCheckpointRaceResolution(afterDocument)
                        .map(governing -> {
                            observeGeneration(context, afterDocument);
                            return Mono.just(governing);
                        })
                        .orElseGet(Mono::empty)));
    }

    /**
     * The single {@code findOneAndUpdate} round trip {@link #resolveFirstCheckpointRace} is, reached the same way
     * {@link #persistConditionalCheckpointDocument} is. See
     * {@link MongoCommons#buildFirstCheckpointRaceResolution}.
     */
    private Mono<Document> persistFirstCheckpointRaceResolution(String subscriptionId, Document candidateDocument) {
        return mongo.getCollection(checkpointCollection)
                .flatMap(collection -> Mono.from(collection.findOneAndUpdate(
                        Filters.eq(ID, subscriptionId),
                        singletonList(MongoCommons.buildFirstCheckpointRaceResolution(candidateDocument, false)),
                        new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER).upsert(true))));
    }

    private static Retry defaultRetry() {
        return Retry.backoff(5, Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(2))
                .onRetryExhaustedThrow((spec, signal) -> signal.failure());
    }
}
