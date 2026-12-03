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

package org.occurrent.dsl.snapshot.mongodb.spring.reactor;

import org.bson.Document;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.dsl.snapshot.Snapshot;
import org.occurrent.dsl.snapshot.reactor.ReactiveSnapshotStore;
import org.occurrent.dsl.snapshot.internal.SnapshotMarkerVersionsFields;
import org.occurrent.mongodb.deployment.internal.MongoTransientFailure;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Objects;

/**
 * A reactive {@link ReactiveSnapshotStore} backed by MongoDB, the reactive counterpart to {@code
 * SpringMongoSnapshotStore}. Each snapshot is one document in the store's collection, keyed by the snapshot key,
 * carrying the folded {@code state}, the {@code version} it was folded up to, and the {@code schemaVersion}. A DCB
 * snapshot stores its {@code markerVersions} and {@code highestFoldedPosition} instead of a {@code version}, and a
 * document with marker versions but no position is treated as unreadable. The state is (de)serialized with the same
 * {@code MongoConverter} the rest of the application uses, so a scalar (a number, string, enum) and a POJO or record
 * both round-trip.
 * <p>
 * A read or a delete that fails with an error a later attempt can pass, such as a lost connection or a primary that
 * stepped down, is sent again with the {@link Retry} the store was given. With the default retry, any other error fails
 * the {@code Mono} at once, and so does a {@code MongoOperationTimeoutException}. On a client that sets
 * {@code timeoutMS}, 0 included, every server selection timeout is one, so none is sent again. A retry of your own
 * without a filter sends every error again.
 * <p>
 * The store doesn't send a {@link #save(String, Snapshot)} again, and its error fails the {@code Mono}. MongoDB can
 * apply a save and still answer with an error, and a save sent again after that would bring back a snapshot that a
 * delete in between removed, such as the delete of a reset.
 *
 * @param <S> The snapshot state type.
 */
@NullMarked
public final class ReactiveSpringMongoSnapshotStore<S extends @Nullable Object> implements ReactiveSnapshotStore<S> {

    private static final Logger log = LoggerFactory.getLogger(ReactiveSpringMongoSnapshotStore.class);

    private static final String VERSION = "version";
    private static final String MARKER_VERSIONS = "markerVersions";
    private static final String HIGHEST_FOLDED_POSITION = "highestFoldedPosition";
    private static final String SCHEMA_VERSION = "schemaVersion";
    private static final String STATE = "state";

    private final ReactiveMongoOperations mongoOperations;
    private final Class<S> stateType;
    private final String collectionName;
    private final Retry retry;

    /**
     * The number of attempts the default retry makes, 10.
     */
    public static final int DEFAULT_MAX_ATTEMPTS = 10;

    /**
     * Create a reactive MongoDB-backed snapshot store that tries a failing read or delete up to
     * {@link #DEFAULT_MAX_ATTEMPTS} times when the error is one a later attempt can pass. It waits between attempts with
     * exponential backoff from 100 ms up to 2 seconds, and Reactor adds random jitter to each wait, so the total wait
     * differs from call to call. Each attempt can also take as long as the client's server selection timeout, 30 seconds
     * unless you set another, so on a client without {@code timeoutMS} a read or a delete made while MongoDB can't be
     * reached fails after about 5 minutes. On a client that sets {@code timeoutMS}, 0 included, it fails at the first
     * server selection timeout, which is not retried. A {@code timeoutMS} of 0 sets no limit on the whole call, but server
     * selection still stops after the server selection timeout. When the attempts run out, the {@code Mono} fails with
     * the error of the last attempt. The attempts are bounded because a command waits for the store. The store tries a
     * save once.
     *
     * @param mongoOperations The {@link ReactiveMongoOperations} used to read and write snapshot documents.
     * @param stateType       The state type, needed to read the stored state back into an object.
     * @param collectionName  The collection the snapshots are stored in.
     */
    public ReactiveSpringMongoSnapshotStore(ReactiveMongoOperations mongoOperations, Class<S> stateType, String collectionName) {
        this(mongoOperations, stateType, collectionName, defaultRetry());
    }

    /**
     * Create a reactive MongoDB-backed snapshot store that retries a failing read or delete with {@code retry}. {@link Retry}
     * rather than the blocking {@code RetryStrategy}, because this is the reactive stack. The retry decides on its own
     * which errors to send again, so give it a filter that lets through only an error a later attempt can pass, as the
     * default does, to keep a refused command from being sent again. Pass {@code Retry.max(0).filter(error -> false)} to
     * have every error fail the {@code Mono} on the first attempt with the exception the call itself failed with. A plain
     * {@link Retry#max(long) Retry.max(0)} fails it with Reactor's {@code RetryExhaustedException} instead, with that
     * exception as its cause. The store tries a save once, whatever the retry.
     *
     * @param mongoOperations The {@link ReactiveMongoOperations} used to read and write snapshot documents.
     * @param stateType       The state type, needed to read the stored state back into an object.
     * @param collectionName  The collection the snapshots are stored in.
     * @param retry           The retry used when a read or a delete fails.
     */
    public ReactiveSpringMongoSnapshotStore(ReactiveMongoOperations mongoOperations, Class<S> stateType, String collectionName, Retry retry) {
        this.retry = Objects.requireNonNull(retry, "retry cannot be null");
        this.mongoOperations = Objects.requireNonNull(mongoOperations, "mongoOperations cannot be null");
        this.stateType = Objects.requireNonNull(stateType, "stateType cannot be null");
        this.collectionName = Objects.requireNonNull(collectionName, "collectionName cannot be null");
    }

    @Override
    public Mono<Snapshot<S>> findLatest(String key) {
        Objects.requireNonNull(key, "key cannot be null");
        return mongoOperations.findById(key, Document.class, collectionName)
                .retryWhen(retry)
                .flatMap(document -> decodeSnapshot(key, document));
    }

    /**
     * Decode a stored document into a {@link Snapshot}, degrading to an empty result if the document can no
     * longer be read. This is scoped to the decode step only, so a connectivity or timeout error from the
     * preceding {@code findById} call is left to propagate rather than being mistaken for an unreadable snapshot.
     */
    private Mono<Snapshot<S>> decodeSnapshot(String key, Document document) {
        return Mono.fromSupplier(() -> {
                    int schemaVersion = document.getInteger(SCHEMA_VERSION);
                    S state = readState(mongoOperations.getConverter(), document.get(STATE));
                    Object markerVersions = document.get(MARKER_VERSIONS);
                    if (markerVersions != null) {
                        return Snapshot.atMarkerVersions(state, SnapshotMarkerVersionsFields.fromFields(markerVersions), document.getLong(HIGHEST_FOLDED_POSITION), schemaVersion);
                    }
                    long version = document.getLong(VERSION);
                    return new Snapshot<>(state, version, schemaVersion);
                })
                .onErrorResume(e -> {
                    // A snapshot is a discardable optimization. If a stored snapshot can no longer be read (for example
                    // after the state shape changed), degrade to a full replay rather than failing the command.
                    log.warn("Ignoring unreadable snapshot '{}' in collection '{}', falling back to a full replay", key, collectionName, e);
                    return Mono.empty();
                });
    }

    @Override
    public Mono<Void> save(String key, Snapshot<S> snapshot) {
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
            document.append(STATE, mongoOperations.getConverter().convertToMongoType(state));
        }
        // Not retried, since a save that MongoDB applied and answered with an error would undo a delete made in between
        return mongoOperations.save(document, collectionName).then();
    }

    @Override
    public Mono<Void> delete(String key) {
        Objects.requireNonNull(key, "key cannot be null");
        return mongoOperations.remove(Query.query(Criteria.where("_id").is(key)), collectionName).retryWhen(retry).then();
    }

    static Retry defaultRetry() {
        return Retry.backoff(DEFAULT_MAX_ATTEMPTS - 1L, Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(2))
                .filter(MongoTransientFailure::isTransient)
                // The failure itself, rather than reactor's wrapper, so a caller sees the MongoDB error
                .onRetryExhaustedThrow((spec, signal) -> signal.failure());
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
}
