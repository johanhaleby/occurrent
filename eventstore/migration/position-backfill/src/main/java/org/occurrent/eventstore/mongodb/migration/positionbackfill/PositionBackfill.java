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

package org.occurrent.eventstore.mongodb.migration.positionbackfill;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jspecify.annotations.NullMarked;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.eventstore.mongodb.dcb.internal.PositionDocumentMapper;
import org.occurrent.mongodb.deployment.internal.MongoTransientFailure;
import org.occurrent.retry.RetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static com.mongodb.client.model.Filters.*;
import static java.util.Objects.requireNonNull;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.POSITION;

/**
 * Adds the global {@code position} extension (see {@link org.occurrent.cloudevents.OccurrentCloudEventExtension#POSITION})
 * to events written before {@code position} existed, so an existing MongoDB event store can turn stream position on.
 * <p>
 * Reuses {@link DcbMarkerModel} for the counter document and {@link PositionDocumentMapper} for the position field, so
 * backfilled events match what a live store writes.
 * <p>
 * {@link #run()} processes events in {@code _id} order (the primary key, always indexed) in batches. It is safe to
 * interrupt and resume via a checkpoint document, and idempotent because only events missing {@code position} are
 * touched, so a run can be repeated. Set {@link PositionBackfillOptions#throttleMillis()} to pause between batches and
 * not compete with production traffic.
 * <p>
 * A call to MongoDB that fails with an error a later attempt can pass, such as a lost connection or a primary that
 * stepped down, is retried with the {@link RetryStrategy} the backfill was given, so a momentary outage does not end a
 * run that may have hours of collection left. With a strategy built by {@link RetryStrategy#retry()} or
 * {@link RetryStrategy#none()}, any other error ends the run at once, and running it again resumes from the checkpoint.
 * On a client that sets {@code timeoutMS}, 0 included, a server selection timeout is a
 * {@code MongoOperationTimeoutException}, which a strategy built by {@link RetryStrategy#retry()} or
 * {@link RetryStrategy#none()} does not retry, so the first one ends the run. A strategy you implement yourself decides
 * on its own which errors to retry. A retried reservation of positions can leave a block of positions unused when the first attempt
 * reached the server and only its reply was lost, so there can be a gap but no position is given twice.
 * <p>
 * Typical usage for a one-off migration run:
 * <pre>{@code
 * MongoDatabase database = mongoClient.getDatabase("my-database");
 * PositionBackfill backfill = new PositionBackfill(database, "events", PositionBackfillOptions.defaults());
 * PositionBackfillResult result = backfill.run();
 * }</pre>
 */
@NullMarked
public final class PositionBackfill {

    private static final Logger log = LoggerFactory.getLogger(PositionBackfill.class);

    private static final String ID = "_id";

    private final MongoDatabase database;
    private final String eventStoreCollectionName;
    private final PositionBackfillOptions options;
    private final RetryStrategy retryStrategy;

    private final MongoCollection<Document> eventCollection;
    private final MongoCollection<Document> positionCollection;
    private final MongoCollection<Document> checkpointCollection;

    /**
     * Retries a call to MongoDB that failed with an error a later attempt can pass, with exponential backoff from
     * 100 ms up to 2 seconds and no limit on attempts, so a transient outage does not abandon a backfill that may have
     * hours of collection left to walk. See {@link #PositionBackfill(MongoDatabase, String, PositionBackfillOptions, RetryStrategy)}
     * for which errors those are.
     * <p>
     * On a client without {@code timeoutMS}, a connection string that names a host nobody answers on, a replica set
     * name no member has, or a TLS setting the server doesn't speak fails the same way as a server that is down, so the
     * backfill retries it until the operator stops it, logging a warning about every 32 seconds with the client's
     * default 30 second server selection timeout. On a client that sets {@code timeoutMS}, 0 included, the first server
     * selection timeout is a {@code MongoOperationTimeoutException}, which is not retried, so the run ends with it. A
     * {@code timeoutMS} of 0 sets no limit on the whole call, but server selection still stops after the server
     * selection timeout.
     * To make a run end with an error on a client without {@code timeoutMS}, pass a strategy with a limit to the other
     * constructor, for example
     * {@code RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f).maxAttempts(10)}.
     */
    public PositionBackfill(MongoDatabase database, String eventStoreCollectionName, PositionBackfillOptions options) {
        this(database, eventStoreCollectionName, options, defaultRetryStrategy());
    }

    /**
     * With a strategy built by {@link RetryStrategy#retry()} or {@link RetryStrategy#none()}, only an error a later
     * attempt can pass is retried, a network error, a server selection timeout, a primary that stepped down or a command
     * that failed with a code MongoDB says passes on its own. A {@code MongoOperationTimeoutException} from a
     * {@code timeoutMS} set on the client is not retried, and on a client that sets {@code timeoutMS}, 0 included,
     * every server selection timeout is one, so none is retried. Each retry is logged at WARN with the error that caused it. Any other error,
     * such as a refused command or a missing privilege, ends the run at once, and running it again resumes from the
     * checkpoint.
     *
     * @param retryStrategy How to retry such an error. A backfill walks a whole collection, so a strategy that gives up
     *                      immediately turns a momentary outage into a run an operator has to notice and restart. Pass
     *                      {@link RetryStrategy#none()} to have every error end the run. A strategy built by
     *                      {@link RetryStrategy#retry()} keeps its own {@code retryIf} as well, so it can narrow the set
     *                      above but not widen it. One you implement yourself decides on its own which errors to retry.
     */
    public PositionBackfill(MongoDatabase database, String eventStoreCollectionName, PositionBackfillOptions options, RetryStrategy retryStrategy) {
        this(database, eventStoreCollectionName, requireNonNull(eventStoreCollectionName, "eventStoreCollectionName cannot be null"), options, retryStrategy);
    }

    /**
     * Like the constructor without {@code dcbCollectionBaseName}, but the DCB counter is {@code <dcbCollectionBaseName>_position} instead of {@code <eventStoreCollectionName>_position}. Use it if you ran 0.34.0 with a {@code MongoTemplate} whose {@code prepareCollection} returned the event collection under another name. Pass that collection's real name as {@code eventStoreCollectionName} and the event collection name you gave 0.34.0 as {@code dcbCollectionBaseName}, the same value as {@code dcbCollectionBaseName(..)} on the {@code EventStoreConfig} of your store.
     */
    public PositionBackfill(MongoDatabase database, String eventStoreCollectionName, String dcbCollectionBaseName, PositionBackfillOptions options) {
        this(database, eventStoreCollectionName, dcbCollectionBaseName, options, defaultRetryStrategy());
    }

    /**
     * Like the constructor without {@code dcbCollectionBaseName}, but the DCB counter is {@code <dcbCollectionBaseName>_position} instead of {@code <eventStoreCollectionName>_position}. Use it if you ran 0.34.0 with a {@code MongoTemplate} whose {@code prepareCollection} returned the event collection under another name. Pass that collection's real name as {@code eventStoreCollectionName} and the event collection name you gave 0.34.0 as {@code dcbCollectionBaseName}, the same value as {@code dcbCollectionBaseName(..)} on the {@code EventStoreConfig} of your store.
     */
    public PositionBackfill(MongoDatabase database, String eventStoreCollectionName, String dcbCollectionBaseName, PositionBackfillOptions options, RetryStrategy retryStrategy) {
        this.retryStrategy = requireNonNull(retryStrategy, "retryStrategy cannot be null");
        this.database = requireNonNull(database, "database cannot be null");
        this.eventStoreCollectionName = requireNonNull(eventStoreCollectionName, "eventStoreCollectionName cannot be null");
        requireNonNull(dcbCollectionBaseName, "dcbCollectionBaseName cannot be null");
        this.options = requireNonNull(options, "options cannot be null");
        this.eventCollection = database.getCollection(eventStoreCollectionName);
        this.positionCollection = database.getCollection(DcbMarkerModel.positionCollectionName(dcbCollectionBaseName));
        this.checkpointCollection = database.getCollection(checkpointCollectionName(eventStoreCollectionName));
    }

    /**
     * Seeds the counter, then assigns a position to every un-positioned event in {@code _id} order, resuming from any
     * prior checkpoint. Blocks until done.
     *
     * @return a summary of the work done by this call.
     */
    public PositionBackfillResult run() {
        long seededTo = seedCounter();
        long positioned = 0;
        while (true) {
            long batchPositioned = backfillBatch();
            positioned += batchPositioned;
            if (batchPositioned == 0) {
                break;
            }
            if (options.throttleMillis() > 0) {
                sleep(options.throttleMillis());
            }
        }
        deleteCheckpoint();
        log.info("Position backfill for collection '{}' finished: {} events positioned this run, counter seeded to {}.",
                eventStoreCollectionName, positioned, seededTo);
        return new PositionBackfillResult(positioned, seededTo, true);
    }

    /**
     * Seeds the counter above the current event count plus {@link PositionBackfillOptions#counterSeedSlack()}. Uses an
     * accurate {@link MongoCollection#countDocuments()} rather than the estimated count, which can under-count and let
     * live writes after deploy collide with positions this backfill has not assigned yet. A no-op if the counter is
     * already at or above that value, so it is safe to call before every {@link #run()}.
     *
     * @return the counter value after this call.
     */
    public long seedCounter() {
        long historicalCount = withRetry(() -> eventCollection.countDocuments());
        long seedTarget = historicalCount + options.counterSeedSlack();

        Document current = withRetry(() -> positionCollection.find(eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID)).first());
        long currentValue = current == null ? 0 : ((Number) current.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
        if (currentValue >= seedTarget) {
            log.info("Position counter for collection '{}' already at {}, at or above the seed target {}; leaving it untouched.",
                    eventStoreCollectionName, currentValue, seedTarget);
            return currentValue;
        }

        Document updated = withRetry(() -> positionCollection.findOneAndUpdate(
                eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID),
                Updates.max(DcbMarkerModel.COUNTER_POSITION, seedTarget),
                new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER)
        ));
        long seededTo = ((Number) requireNonNull(updated).get(DcbMarkerModel.COUNTER_POSITION)).longValue();
        log.info("Seeded position counter for collection '{}' to {} (historical count {} + slack {}).",
                eventStoreCollectionName, seededTo, historicalCount, options.counterSeedSlack());
        return seededTo;
    }

    /**
     * Positions up to {@link PositionBackfillOptions#batchSize()} un-positioned events in {@code _id} order, resuming
     * after the last checkpointed {@code _id}. Reserves one contiguous block of positions per batch so positions stay
     * strictly increasing across batches and resumed runs.
     *
     * @return the number of events positioned, {@code 0} when nothing is left to do.
     */
    public long backfillBatch() {
        Bson filter = and(exists(POSITION, false), afterCheckpointFilter());
        List<Document> batch = withRetry(() -> eventCollection.find(filter)
                .sort(Sorts.ascending(ID))
                .limit(options.batchSize())
                .into(new ArrayList<>()));

        if (batch.isEmpty()) {
            return 0;
        }

        long firstPosition = reservePositions(batch.size());
        long position = firstPosition;
        Object lastId = null;
        for (Document event : batch) {
            Document positionHolder = new Document();
            PositionDocumentMapper.addPosition(positionHolder, position);
            withRetry(() -> eventCollection.updateOne(eq(ID, event.get(ID)), Updates.set(POSITION, positionHolder.get(POSITION))));
            lastId = event.get(ID);
            position++;
        }
        checkpoint(lastId, batch.size());
        log.info("Positioned {} events in collection '{}' (positions {}-{}).", batch.size(), eventStoreCollectionName, firstPosition, position - 1);
        return batch.size();
    }

    private Bson afterCheckpointFilter() {
        Document checkpoint = withRetry(() -> checkpointCollection.find(eq(ID, PositionBackfillCheckpoint.CHECKPOINT_DOCUMENT_ID)).first());
        if (checkpoint == null) {
            return new Document();
        }
        Object lastProcessedId = checkpoint.get(PositionBackfillCheckpoint.FIELD_LAST_PROCESSED_ID);
        if (lastProcessedId == null) {
            return new Document();
        }
        return gt(ID, lastProcessedId);
    }

    private void checkpoint(Object lastProcessedId, int batchSize) {
        withRetry(() -> checkpointCollection.findOneAndUpdate(
                eq(ID, PositionBackfillCheckpoint.CHECKPOINT_DOCUMENT_ID),
                Updates.combine(
                        Updates.set(PositionBackfillCheckpoint.FIELD_LAST_PROCESSED_ID, lastProcessedId),
                        Updates.inc(PositionBackfillCheckpoint.FIELD_PROCESSED_COUNT, batchSize)
                ),
                new FindOneAndUpdateOptions().upsert(true)
        ));
    }

    // Remove the checkpoint once every event is positioned, so a completed backfill leaves no state behind. A re-run
    // then starts fresh and finds nothing to do, since only events missing position are touched.
    private void deleteCheckpoint() {
        withRetry(() -> checkpointCollection.deleteOne(eq(ID, PositionBackfillCheckpoint.CHECKPOINT_DOCUMENT_ID)));
    }

    /**
     * Reserves a contiguous block of {@code eventCount} positions from the shared counter and returns the first one.
     * Uses the same counter as the live stores, so backfilled and live positions share one sequence with no overlap.
     */
    private long reservePositions(int eventCount) {
        Document updated = withRetry(() -> positionCollection.findOneAndUpdate(
                eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID),
                Updates.inc(DcbMarkerModel.COUNTER_POSITION, eventCount),
                new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER)
        ));
        long lastPosition = ((Number) requireNonNull(updated, "Position document cannot be null").get(DcbMarkerModel.COUNTER_POSITION)).longValue();
        return lastPosition - eventCount + 1;
    }

    // Logged as the retry starts rather than when the error is caught, so an error the strategy has no attempts left
    // for is not logged as retried
    private <T> T withRetry(Supplier<T> mongoOperation) {
        AtomicReference<RuntimeException> previousError = new AtomicReference<>();
        return retryStrategy.execute(retryInfo -> {
            RuntimeException previous = previousError.get();
            if (previous != null) {
                log.warn("Retrying a MongoDB operation in the position backfill of collection '{}', attempt {}, after the error below.",
                        eventStoreCollectionName, retryInfo.getAttemptNumber(), previous);
            }
            try {
                return mongoOperation.get();
            } catch (RuntimeException e) {
                previousError.set(e);
                throw e;
            }
        }, MongoTransientFailure::isTransient);
    }

    private static RetryStrategy defaultRetryStrategy() {
        return RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f);
    }

    private static String checkpointCollectionName(String eventStoreCollectionName) {
        return eventStoreCollectionName + "_position_backfill_checkpoint";
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Position backfill was interrupted while throttling between batches", e);
        }
    }

    /**
     * Command-line entry point taking {@code <mongoUri> <database> <collection>} and running with
     * {@link PositionBackfillOptions#defaults()} and the default retry, which has no limit on attempts. Use the
     * constructor directly to control batching, throttling and retrying.
     */
    public static void main(String[] args) {
        if (args.length != 3) {
            System.err.println("Usage: PositionBackfill <mongoUri> <database> <collection>");
            System.exit(1);
            return;
        }
        String mongoUri = args[0];
        String databaseName = args[1];
        String collectionName = args[2];

        try (MongoClient mongoClient = MongoClients.create(mongoUri)) {
            MongoDatabase database = mongoClient.getDatabase(databaseName);
            PositionBackfill backfill = new PositionBackfill(database, collectionName, PositionBackfillOptions.defaults());
            PositionBackfillResult result = backfill.run();
            log.info("Backfill result: {}", result);
        }
    }
}
