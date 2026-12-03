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

package org.occurrent.dsl.snapshot.mongodb.spring.blocking;

import org.bson.Document;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.dsl.snapshot.Snapshot;
import org.occurrent.dsl.snapshot.blocking.SnapshotStore;
import org.occurrent.dsl.snapshot.internal.SnapshotMarkerVersionsFields;
import org.occurrent.mongodb.deployment.internal.MongoTransientFailure;
import org.occurrent.retry.RetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A {@link SnapshotStore} backed by MongoDB. Each snapshot is stored as one document in the store's collection, keyed
 * by the snapshot key, carrying the folded {@code state}, the {@code version} it was folded up to, and the {@code
 * schemaVersion}. A DCB snapshot stores its {@code markerVersions} and {@code highestFoldedPosition} instead of a
 * {@code version}, and a document with marker versions but no position is treated as unreadable. The state is serialized
 * with the same {@code MongoConverter} the rest of the application uses, so any type Spring Data can map is supported.
 * <p>
 * A read or a delete that fails with an error a later attempt can pass, such as a lost connection or a primary that
 * stepped down, is sent again with the {@link RetryStrategy} the store was given. With the default strategy, any other
 * error reaches the caller at once, and so does a {@code MongoOperationTimeoutException}. On a client that sets
 * {@code timeoutMS}, 0 included, every server selection timeout is one, so none is sent again. A strategy you implement
 * yourself decides on its own which errors to send again.
 * <p>
 * The store doesn't send a {@link #save(String, Snapshot)} again, and its error reaches the caller. MongoDB can apply a
 * save and still answer with an error, and a save sent again after that would bring back a snapshot that a delete in
 * between removed, such as the delete of a reset.
 *
 * @param <S> The snapshot state type.
 */
@NullMarked
public final class SpringMongoSnapshotStore<S extends @Nullable Object> implements SnapshotStore<S> {

    private static final Logger log = LoggerFactory.getLogger(SpringMongoSnapshotStore.class);

    private static final String VERSION = "version";
    private static final String MARKER_VERSIONS = "markerVersions";
    private static final String HIGHEST_FOLDED_POSITION = "highestFoldedPosition";
    private static final String SCHEMA_VERSION = "schemaVersion";
    private static final String STATE = "state";

    private final MongoOperations mongoOperations;
    private final Class<S> stateType;
    private final String collectionName;
    private final RetryStrategy retryStrategy;

    /**
     * Create a MongoDB-backed snapshot store that tries a failing read or delete up to {@link #DEFAULT_MAX_ATTEMPTS}
     * times when the error is one a later attempt can pass. It waits between attempts with exponential backoff from
     * 100 ms up to 2 seconds, 11.1 seconds of waiting in all. Each attempt can also take as long as the client's server
     * selection timeout, 30 seconds unless you set another, so on a client without {@code timeoutMS} a read or a delete
     * made while MongoDB can't be reached fails after about 5 minutes. On a client that sets {@code timeoutMS}, 0
     * included, it fails at the first server selection timeout, which is not retried. A {@code timeoutMS} of 0 sets no
     * limit on the whole call, but server selection still stops after the server selection timeout. The attempts are
     * bounded because a command waits for the store. The store tries a save once.
     *
     * @param mongoOperations The {@link MongoOperations} used to read and write snapshot documents.
     * @param stateType       The state type, needed to read the stored state back into an object.
     * @param collectionName  The collection the snapshots are stored in.
     */
    public SpringMongoSnapshotStore(MongoOperations mongoOperations, Class<S> stateType, String collectionName) {
        this(mongoOperations, stateType, collectionName, defaultRetryStrategy());
    }

    /**
     * Create a MongoDB-backed snapshot store that retries a failing read or delete with {@code retryStrategy}. Only an
     * error a later attempt can pass is sent again, a network error, a server selection timeout on a client without
     * {@code timeoutMS}, a primary that stepped down or a command that failed with a code MongoDB says passes on its own.
     * The store tries a save once, whatever the strategy. A strategy built by
     * {@link RetryStrategy#retry()} keeps its own {@code retryIf} as well, so it can narrow that set but not widen it.
     * One you implement yourself decides on its own which errors to retry. Pass {@link RetryStrategy#none()} to have
     * every error reach the caller on the first attempt.
     *
     * @param mongoOperations The {@link MongoOperations} used to read and write snapshot documents.
     * @param stateType       The state type, needed to read the stored state back into an object.
     * @param collectionName  The collection the snapshots are stored in.
     * @param retryStrategy   The strategy used when a read or a delete fails.
     */
    public SpringMongoSnapshotStore(MongoOperations mongoOperations, Class<S> stateType, String collectionName, RetryStrategy retryStrategy) {
        this.retryStrategy = Objects.requireNonNull(retryStrategy, "retryStrategy cannot be null");
        this.mongoOperations = Objects.requireNonNull(mongoOperations, "mongoOperations cannot be null");
        this.stateType = Objects.requireNonNull(stateType, "stateType cannot be null");
        this.collectionName = Objects.requireNonNull(collectionName, "collectionName cannot be null");
    }

    /**
     * The number of attempts the default retry strategy makes, 10.
     */
    public static final int DEFAULT_MAX_ATTEMPTS = 10;

    @Override
    public Optional<Snapshot<S>> findLatest(String key) {
        Objects.requireNonNull(key, "key cannot be null");
        Document document = retried(() -> mongoOperations.findById(key, Document.class, collectionName));
        if (document == null) {
            return Optional.empty();
        }
        try {
            int schemaVersion = document.getInteger(SCHEMA_VERSION);
            S state = readState(mongoOperations.getConverter(), document.get(STATE));
            Object markerVersions = document.get(MARKER_VERSIONS);
            if (markerVersions != null) {
                return Optional.of(Snapshot.atMarkerVersions(state, SnapshotMarkerVersionsFields.fromFields(markerVersions), document.getLong(HIGHEST_FOLDED_POSITION), schemaVersion));
            }
            long version = document.getLong(VERSION);
            return Optional.of(new Snapshot<>(state, version, schemaVersion));
        } catch (RuntimeException e) {
            // A snapshot is a discardable optimization. If a stored snapshot can no longer be read (for example
            // after the state shape changed), degrade to a full replay rather than failing every command that loads
            // it, since findLatest runs before the write and outside the best-effort save path.
            log.warn("Ignoring unreadable snapshot '{}' in collection '{}', falling back to a full replay", key, collectionName, e);
            return Optional.empty();
        }
    }

    @Override
    public void save(String key, Snapshot<S> snapshot) {
        Objects.requireNonNull(key, "key cannot be null");
        Objects.requireNonNull(snapshot, "snapshot cannot be null");
        Document document = new Document("_id", key);
        // A snapshot with marker versions is stored without a version, so a node that reads only the version treats
        // it as unreadable and reads in full instead of folding onto it
        snapshot.markerVersions().ifPresentOrElse(
                markerVersions -> document.append(MARKER_VERSIONS, new Document(SnapshotMarkerVersionsFields.toFields(markerVersions))).append(HIGHEST_FOLDED_POSITION, snapshot.highestFoldedPosition()),
                () -> document.append(VERSION, snapshot.version()));
        document.append(SCHEMA_VERSION, snapshot.schemaVersion());
        S state = snapshot.state();
        if (state != null) {
            // convertToMongoType handles any mappable state, a scalar (number, string, enum) stays a scalar and a
            // POJO or record becomes a sub-document, so simple states round-trip instead of being lost.
            document.append(STATE, mongoOperations.getConverter().convertToMongoType(state));
        }
        // Not retried, since a save that MongoDB applied and answered with an error would undo a delete made in between
        mongoOperations.save(document, collectionName);
    }

    @SuppressWarnings("unchecked")
    private @Nullable S readState(MongoConverter converter, @Nullable Object stateField) {
        if (stateField == null) {
            return null;
        }
        if (stateField instanceof Document stateDocument) {
            return converter.read(stateType, stateDocument);
        }
        // A scalar or otherwise simple state stored directly, converted back to the declared state type.
        return (S) converter.getConversionService().convert(stateField, stateType);
    }

    @Override
    public void delete(String key) {
        Objects.requireNonNull(key, "key cannot be null");
        retried(() -> mongoOperations.remove(Query.query(Criteria.where("_id").is(key)), collectionName));
    }

    private <T extends @Nullable Object> T retried(Supplier<T> mongoOperation) {
        return retryStrategy.execute(mongoOperation, MongoTransientFailure::isTransient);
    }

    static RetryStrategy.Retry defaultRetryStrategy() {
        return RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f).maxAttempts(DEFAULT_MAX_ATTEMPTS);
    }
}
