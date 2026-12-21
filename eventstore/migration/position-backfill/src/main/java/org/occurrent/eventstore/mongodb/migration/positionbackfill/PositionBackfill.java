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

import com.mongodb.MongoCommandException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.WriteModel;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbDocumentMapper;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.eventstore.mongodb.dcb.internal.PositionDocumentMapper;
import org.occurrent.mongodb.deployment.internal.MongoTransientFailure;
import org.occurrent.retry.RetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static com.mongodb.client.model.Filters.*;
import static java.util.Objects.requireNonNull;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.POSITION;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_ID;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_VERSION;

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
 * {@code _id} order is not stream version order, and a write made after the position-writing deploy takes a position
 * above events positioned later, so {@link #run()} ends by putting every stream back in order. A stream whose
 * positions don't ascend by stream version gets its own positions back, sorted, in version order, in one transaction
 * per stream, so the counter and the set of positions in use don't change. The same transaction records the stream
 * in {@link #reorderedStreamsCollectionName(String)}, so the record survives a run that ends right after the commit.
 * Which consumers have to be rebuilt is in the section "When a consumer has to be rebuilt" of
 * {@code doc/runbooks/position-backfill.md}. {@link #checkStreamOrder()} reports streams
 * out of order without changing them. Events with DCB tags are left out of both, because DCB orders them by position and its
 * markers store those positions.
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
 * PositionBackfill backfill = new PositionBackfill(mongoClient, "my-database", "events", PositionBackfillOptions.defaults());
 * PositionBackfillResult result = backfill.run();
 * }</pre>
 */
@NullMarked
public final class PositionBackfill {

    private static final Logger log = LoggerFactory.getLogger(PositionBackfill.class);

    private static final String ID = "_id";
    private static final int NAMESPACE_EXISTS = 48;

    private static final String FIRST_REORDERED_AT = "firstReorderedAt";
    private static final String LAST_REORDERED_AT = "lastReorderedAt";
    private static final String REPAIRS = "repairs";

    // Stream events only, since every DCB event has a dcbTags field and a stream write refuses one. A document with no
    // stream id or version has no stream order to keep
    private static final Bson STREAM_EVENTS_WITH_POSITION = and(exists(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, false), exists(STREAM_ID, true), exists(STREAM_VERSION, true), exists(POSITION, true));

    private final @Nullable MongoClient mongoClient;
    private final MongoDatabase database;
    private final String eventStoreCollectionName;
    private final PositionBackfillOptions options;
    private final RetryStrategy retryStrategy;

    private final MongoCollection<Document> eventCollection;
    private final MongoCollection<Document> positionCollection;
    private final MongoCollection<Document> checkpointCollection;
    private final MongoCollection<Document> reorderedStreamsCollection;

    // Runs after a stream's repair commits, so a test can end the run there
    private volatile Runnable afterStreamReordered = () -> {
    };

    /**
     * Retries a call to MongoDB that failed with an error a later attempt can pass, with exponential backoff from
     * 100 ms up to 2 seconds and no limit on attempts, so a transient outage does not abandon a backfill that may have
     * hours of collection left to walk. See {@link #PositionBackfill(MongoClient, String, String, PositionBackfillOptions, RetryStrategy)}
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
     * <p>
     * {@link #run()} opens a transaction with the client for every stream it puts back in order.
     */
    public PositionBackfill(MongoClient mongoClient, String databaseName, String eventStoreCollectionName, PositionBackfillOptions options) {
        this(mongoClient, databaseName, eventStoreCollectionName, options, defaultRetryStrategy());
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
    public PositionBackfill(MongoClient mongoClient, String databaseName, String eventStoreCollectionName, PositionBackfillOptions options, RetryStrategy retryStrategy) {
        this(requireNonNull(mongoClient, "mongoClient cannot be null"), mongoClient.getDatabase(requireNonNull(databaseName, "databaseName cannot be null")), eventStoreCollectionName, options, retryStrategy);
    }

    /**
     * Like {@link #PositionBackfill(MongoClient, String, String, PositionBackfillOptions)}, but with no client to open
     * a transaction with, so {@link #run()} fails with an {@link IllegalStateException} after backfilling when a stream
     * needs to be put back in order. {@link #checkStreamOrder()} works as usual.
     */
    public PositionBackfill(MongoDatabase database, String eventStoreCollectionName, PositionBackfillOptions options) {
        this(database, eventStoreCollectionName, options, defaultRetryStrategy());
    }

    /**
     * Like {@link #PositionBackfill(MongoClient, String, String, PositionBackfillOptions, RetryStrategy)}, but with no
     * client to open a transaction with, so {@link #run()} fails with an {@link IllegalStateException} after
     * backfilling when a stream needs to be put back in order. {@link #checkStreamOrder()} works as usual.
     */
    public PositionBackfill(MongoDatabase database, String eventStoreCollectionName, PositionBackfillOptions options, RetryStrategy retryStrategy) {
        this(null, database, eventStoreCollectionName, options, retryStrategy);
    }

    private PositionBackfill(@Nullable MongoClient mongoClient, MongoDatabase database, String eventStoreCollectionName, PositionBackfillOptions options, RetryStrategy retryStrategy) {
        this.mongoClient = mongoClient;
        this.retryStrategy = requireNonNull(retryStrategy, "retryStrategy cannot be null");
        this.database = requireNonNull(database, "database cannot be null");
        this.eventStoreCollectionName = requireNonNull(eventStoreCollectionName, "eventStoreCollectionName cannot be null");
        this.options = requireNonNull(options, "options cannot be null");
        this.eventCollection = database.getCollection(eventStoreCollectionName);
        this.positionCollection = database.getCollection(DcbMarkerModel.positionCollectionName(eventStoreCollectionName));
        this.checkpointCollection = database.getCollection(checkpointCollectionName(eventStoreCollectionName));
        this.reorderedStreamsCollection = database.getCollection(reorderedStreamsCollectionName(eventStoreCollectionName));
    }

    /**
     * Seeds the counter, assigns a position to every un-positioned event in {@code _id} order, resuming from any prior
     * checkpoint, then puts every stream whose positions don't ascend by stream version back in order. Blocks until
     * done. On a collection that is already backfilled, a release before 0.35.0 included, only the last step does
     * anything.
     *
     * <p>If a previously positioned collection has a missing or damaged counter, repair the counter before
     * running a backfill. Follow {@code doc/runbooks/update-event-repair.md}.
     *
     * @return a summary of the work done by this call.
     * @throws IllegalStateException if a stream needs to be put back in order and this backfill was built without a
     *                               {@link MongoClient}. The positions assigned so far stay.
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
        long reorderedThisRun = withRetry(() -> walkStreams(true));
        long streamsReordered = countReorderedStreams();
        log.info("Position backfill for collection '{}' finished: {} events positioned and {} streams put back in stream version order this run, counter seeded to {}. "
                        + "Collection '{}' records {} streams put back in order.",
                eventStoreCollectionName, positioned, reorderedThisRun, seededTo, reorderedStreamsCollection.getNamespace().getCollectionName(), streamsReordered);
        return new PositionBackfillResult(positioned, seededTo, true, streamsReordered);
    }

    /**
     * Reports every stream whose positions don't ascend by stream version, without changing anything, and how many
     * streams {@link #run()} has recorded as put back in order. Each stream out of order is logged at WARN with its
     * stream id. Events with DCB tags are left out. Run it after {@link #run()} to verify the order,
     * {@link StreamOrderCheck#streamsOutOfOrder()} should be {@code 0}. Neither count decides which consumers have to
     * be rebuilt, the section "When a consumer has to be rebuilt" of {@code doc/runbooks/position-backfill.md} does.
     *
     * @return the number of streams out of stream version order, and the number recorded in
     * {@link #reorderedStreamsCollectionName(String)}.
     */
    public StreamOrderCheck checkStreamOrder() {
        long outOfOrder = withRetry(() -> walkStreams(false));
        long reordered = countReorderedStreams();
        log.info("Checked stream order in collection '{}': {} streams have positions out of stream version order, and collection '{}' records {} streams put back in order.",
                eventStoreCollectionName, outOfOrder, reorderedStreamsCollection.getNamespace().getCollectionName(), reordered);
        return new StreamOrderCheck(outOfOrder, reordered);
    }

    private long countReorderedStreams() {
        return withRetry(() -> reorderedStreamsCollection.countDocuments());
    }

    void afterStreamReordered(Runnable hook) {
        this.afterStreamReordered = requireNonNull(hook, "hook cannot be null");
    }

    // Walks the stream events in (streamid, streamversion) order, the order of the store's unique stream version index.
    // A stream is gathered in memory before it is judged, so it's restarted as a whole after a transient failure, and
    // a stream put back in order on an earlier attempt then reads as in order.
    private long walkStreams(boolean reorder) {
        long outOfOrder = 0;
        try (MongoCursor<Document> cursor = eventCollection.find(STREAM_EVENTS_WITH_POSITION)
                .sort(Sorts.ascending(STREAM_ID, STREAM_VERSION))
                .projection(Projections.include(STREAM_ID, STREAM_VERSION, POSITION))
                .iterator()) {
            @Nullable String streamId = null;
            List<Long> positions = new ArrayList<>();
            while (cursor.hasNext()) {
                Document event = cursor.next();
                String eventStreamId = event.getString(STREAM_ID);
                if (!eventStreamId.equals(streamId)) {
                    outOfOrder += judgeStream(streamId, positions, reorder);
                    streamId = eventStreamId;
                    positions = new ArrayList<>();
                }
                positions.add(positionOf(event));
            }
            outOfOrder += judgeStream(streamId, positions, reorder);
        }
        return outOfOrder;
    }

    private long judgeStream(@Nullable String streamId, List<Long> positionsInVersionOrder, boolean reorder) {
        if (streamId == null || isAscending(positionsInVersionOrder)) {
            return 0;
        }
        if (!reorder) {
            log.warn("Stream '{}' in collection '{}' has positions out of stream version order.", streamId, eventStoreCollectionName);
            return 1;
        }
        if (mongoClient == null) {
            throw new IllegalStateException("Stream '" + streamId + "' in collection '" + eventStoreCollectionName + "' has positions out of stream version order, "
                    + "and putting it back in order needs a transaction. Build the PositionBackfill with a MongoClient and run it again.");
        }
        long moved = reorderStream(mongoClient, streamId);
        log.warn("Stream '{}' in collection '{}' had positions out of stream version order. Gave its own positions back in version order, {} events moved, and recorded it in collection '{}'.",
                streamId, eventStoreCollectionName, moved, reorderedStreamsCollection.getNamespace().getCollectionName());
        return 1;
    }

    // Reads the stream again inside the transaction, so it reorders what is stored, not what the walk saw. The position
    // index is unique, so every moved event's position is unset before any is set. The record of the repair is written
    // in the same transaction, so a run that ends after the commit still leaves the stream in the record
    private long reorderStream(MongoClient client, String streamId) {
        createReorderedStreamsCollectionIfMissing();
        long moved;
        try (ClientSession session = client.startSession()) {
            moved = session.withTransaction(() -> {
                List<Document> events = eventCollection.find(session, and(eq(STREAM_ID, streamId), STREAM_EVENTS_WITH_POSITION))
                        .sort(Sorts.ascending(STREAM_VERSION))
                        .projection(Projections.include(POSITION))
                        .into(new ArrayList<>());
                List<Long> sortedPositions = events.stream().map(PositionBackfill::positionOf).sorted().toList();
                List<WriteModel<Document>> unsets = new ArrayList<>();
                List<WriteModel<Document>> sets = new ArrayList<>();
                for (int i = 0; i < events.size(); i++) {
                    Document event = events.get(i);
                    long position = sortedPositions.get(i);
                    if (positionOf(event) != position) {
                        Document positionHolder = new Document();
                        PositionDocumentMapper.addPosition(positionHolder, position);
                        unsets.add(new UpdateOneModel<>(eq(ID, event.get(ID)), Updates.unset(POSITION)));
                        sets.add(new UpdateOneModel<>(eq(ID, event.get(ID)), Updates.set(POSITION, positionHolder.get(POSITION))));
                    }
                }
                if (!unsets.isEmpty()) {
                    List<WriteModel<Document>> writes = new ArrayList<>(unsets);
                    writes.addAll(sets);
                    eventCollection.bulkWrite(session, writes);
                    // A fixed set of fields, so the record of a stream stays the same size however often it's repaired
                    Date now = new Date();
                    reorderedStreamsCollection.updateOne(session, eq(ID, streamId),
                            Updates.combine(
                                    Updates.setOnInsert(FIRST_REORDERED_AT, now),
                                    Updates.set(LAST_REORDERED_AT, now),
                                    Updates.inc(REPAIRS, 1)),
                            new UpdateOptions().upsert(true));
                }
                return (long) sets.size();
            });
        }
        afterStreamReordered.run();
        return moved;
    }

    // Created outside the transaction, since MongoDB before 4.4 cannot create a collection inside one
    private void createReorderedStreamsCollectionIfMissing() {
        String name = reorderedStreamsCollection.getNamespace().getCollectionName();
        withRetry(() -> {
            if (database.listCollectionNames().filter(eq("name", name)).first() == null) {
                try {
                    database.createCollection(name);
                } catch (MongoCommandException e) {
                    if (e.getErrorCode() != NAMESPACE_EXISTS) {
                        throw e;
                    }
                }
            }
            return null;
        });
    }

    private static boolean isAscending(List<Long> positions) {
        for (int i = 1; i < positions.size(); i++) {
            if (positions.get(i - 1) >= positions.get(i)) {
                return false;
            }
        }
        return true;
    }

    private static long positionOf(Document event) {
        return ((Number) requireNonNull(event.get(POSITION), "position cannot be null")).longValue();
    }

    /**
     * Raises the counter to at least {@link MongoCollection#countDocuments() the event count} plus
     * {@link PositionBackfillOptions#counterSeedSlack()}. The counter stays as it is if it already covers that sum.
     *
     * <p>For a counter repair, keep the writers stopped and use trusted records to establish a minimum before
     * calling this method. It must cover the highest stored position, every position a consumer recorded and
     * every value the counter ever held.
     *
     * <p>Use an event position for that minimum only if your records explain it. If you can't establish the
     * minimum, keep the writers stopped and decide how to recover before changing the counter.
     *
     * <p>Use majority write concern for a repair. Confirm the counter write with a majority read-back that shows
     * an int32 or int64 at or above the minimum you established. Before restarting the writers, follow the other
     * checks in {@code doc/runbooks/update-event-repair.md}.
     *
     * <p>For a backfill, keep the application stopped until the backfill is verified as described in
     * {@code doc/runbooks/position-backfill.md}.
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

    /**
     * The name of the collection where {@link #run()} records every stream it puts back in stream version order, the
     * event collection's name followed by {@code _position_backfill_reordered_streams}. A document's {@code _id} is the
     * stream id, {@code firstReorderedAt} and {@code lastReorderedAt} are the times of its first and latest repair, and
     * {@code repairs} is how many times it was repaired, so the document keeps the same size however often that is.
     *
     * @param eventStoreCollectionName the name of the event collection.
     * @return the name of the collection that records the reordered streams.
     */
    public static String reorderedStreamsCollectionName(String eventStoreCollectionName) {
        return eventStoreCollectionName + "_position_backfill_reordered_streams";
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
            PositionBackfill backfill = new PositionBackfill(mongoClient, databaseName, collectionName, PositionBackfillOptions.defaults());
            PositionBackfillResult result = backfill.run();
            log.info("Backfill result: {}", result);
        }
    }
}
