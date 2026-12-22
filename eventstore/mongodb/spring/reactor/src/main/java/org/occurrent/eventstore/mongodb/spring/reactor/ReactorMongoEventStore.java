/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.ClientSessionOptions;
import com.mongodb.ErrorCategory;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import org.bson.BsonTimestamp;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.ObjectId;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.NullUnmarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.cloudevents.OccurrentExtensionGetter;
import org.occurrent.eventstore.api.*;
import org.occurrent.eventstore.api.dcb.*;
import org.occurrent.eventstore.api.dcb.internal.DcbMarkerVersionsSupport;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReads;
import org.occurrent.eventstore.api.dcb.reactor.DcbAppendConfirmation;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.internal.PositionBackfillValidator;
import org.occurrent.eventstore.api.internal.UpdateEventRepairValidator;
import org.occurrent.eventstore.api.internal.StreamReadFilterToFilterMapper;
import org.occurrent.eventstore.api.internal.StreamReadFilterValidator;
import org.occurrent.eventstore.api.internal.UpdateEventFunctionValidator;
import org.occurrent.eventstore.api.reactor.*;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbAppendConditionCheck;
import org.occurrent.mongodb.deployment.internal.MongoDeployment;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbAppendConditionCheck.Scope;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbDocumentMapper;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerVersionsDocuments;
import org.occurrent.eventstore.mongodb.dcb.internal.MarkerVersionsReadFailures;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbTagsIndexCheck;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbTokenProvenance;
import org.occurrent.eventstore.mongodb.dcb.internal.PositionDocumentMapper;
import org.occurrent.eventstore.mongodb.dcb.internal.UpdateEventDamage;
import org.occurrent.eventstore.mongodb.internal.MongoExceptionTranslator;
import org.occurrent.eventstore.mongodb.internal.MongoExceptionTranslator.WriteContext;
import org.occurrent.eventstore.mongodb.internal.OccurrentCloudEventMongoDocumentMapper;
import org.occurrent.eventstore.mongodb.internal.OperationTimeLiveStart;
import org.occurrent.eventstore.mongodb.internal.StreamVersionDiff;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.spring.filterqueryconversion.internal.FilterConverter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.ReactiveMongoDatabaseUtils;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.UncategorizedMongoDbException;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.springframework.data.mongodb.core.ReactiveBulkOperations;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.core.query.Meta;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.transaction.NoTransactionException;
import org.springframework.transaction.reactive.TransactionContext;
import org.springframework.transaction.reactive.TransactionContextManager;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;
import reactor.util.retry.Retry;
import reactor.util.retry.RetryBackoffSpec;

import java.lang.reflect.Field;
import java.math.BigInteger;
import java.net.URI;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_ID;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_VERSION;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.SortBy.SortDirection.ASCENDING;
import static org.occurrent.eventstore.mongodb.internal.MongoExceptionTranslator.isDuplicateKeyErrorOnStreamVersionIndex;
import static org.occurrent.eventstore.mongodb.internal.MongoExceptionTranslator.translateException;
import static org.occurrent.mongodb.spring.sortconversion.internal.SortConverter.convertToSpringSort;
import static org.springframework.data.domain.Sort.Direction.DESC;
import static org.springframework.data.mongodb.SessionSynchronization.ALWAYS;
import static org.springframework.data.mongodb.SessionSynchronization.NEVER;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * This is a reactive {@link EventStore} implementation that stores events in MongoDB using
 * Spring's {@link ReactiveMongoTemplate} that is based on <a href="https://projectreactor.io/">project reactor</a>.
 * It also supports the {@link EventStoreOperations} and {@link EventStoreQueries} contracts, and the reactive
 * {@link DcbEventStore} contract when the {@code DCB} capability is enabled.
 * <p>
 * By default, only stream-based event-store operations are enabled. Configure
 * {@link EventStoreConfig.Builder#eventStoreCapabilities(Set)} to enable DCB, or to enable both stream and DCB
 * operations. Occurrent creates missing indexes for enabled capabilities, but it never removes indexes automatically.
 * <p>
 * A DCB decision read sees its markers, counter and events at the same point in time. In a caller's
 * MongoDB transaction it sees that transaction's own writes, and its token can only be used in that transaction.
 * The caller's transaction needs primary read preference and {@link ReadConcern#SNAPSHOT}. Through a mongos it also needs
 * majority write concern.
 * <p>
 * A read in a caller's transaction supplies resumable marker versions only when the caller marks the read as the
 * first operation of the transaction. An unversioned read with a position upper bound can use replay settings.
 * Its token cannot be used for a conditional append.
 * <p>
 * A direct DCB append in a Spring synchronization scope requires an active MongoDB transaction for the store.
 * A Spring transaction with required propagation can open one inside a synchronization-only scope.
 * An append confirmation reads on the primary with majority read concern outside the caller's session.
 */
@NullMarked
public class ReactorMongoEventStore implements EventStore, EventStoreOperations, EventStoreQueries, ReadEventStreamWithFilter, DcbEventStore, PositionOrderedReader, DcbAppendConfirmation, CatchupReads, DcbCatchupReads {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReactorMongoEventStore.class);
    private static final String ID = "_id";

    // About two minutes of waiting, the 120 seconds one withTransaction call gives the native store, with the time
    // each attempt takes on top. The reactive driver has no withTransaction and
    // ReactiveMongoTransactionManager retries no transient transaction error, so these retries are the whole budget.
    // Reactor's default jitter makes each wait between 250 and 500 ms once the backoff reaches its 500 ms cap, 375 ms on
    // average, so 320 retries (321 attempts in all) take about 120 s. transientConflictRetryWithDeadline() also
    // schedules no retry once 120 s have passed since the first attempt began, so attempts that are slow themselves don't stretch the budget to hours.
    static final RetryBackoffSpec TRANSIENT_CONFLICT_RETRY = Retry.backoff(320, Duration.ofMillis(10))
            .maxBackoff(Duration.ofMillis(500))
            .filter(throwable -> isTransientTransactionError(throwable) || isDuplicateKeyError(throwable))
            .onRetryExhaustedThrow((spec, signal) -> signal.failure());

    private static final Duration TRANSIENT_CONFLICT_DEADLINE = Duration.ofSeconds(120);

    /**
     * {@link #TRANSIENT_CONFLICT_RETRY} for one append, which also stops retrying once {@link #TRANSIENT_CONFLICT_DEADLINE}
     * has passed since this was called. The retry count bounds it while each attempt is quick, and the deadline bounds it
     * when each one is slow, like the 30 seconds a transaction can wait to find a primary.
     */
    private static Retry transientConflictRetryWithDeadline() {
        return transientConflictRetryWithDeadline(TRANSIENT_CONFLICT_DEADLINE);
    }

    static Retry transientConflictRetryWithDeadline(Duration deadline) {
        long deadlineNanos = System.nanoTime() + deadline.toNanos();
        return TRANSIENT_CONFLICT_RETRY.modifyErrorFilter(isRetryable -> throwable -> isRetryable.test(throwable) && System.nanoTime() - deadlineNanos < 0);
    }

    // An "any stream version" write cannot legitimately fail on a version race, so a conflict from a concurrent writer
    // is retried rather than surfaced. Applied only when the condition really is any-version, since a caller who asked
    // for a specific version wants to hear about the conflict. Bounded with backoff rather than the blocking stores'
    // unbounded RetryStrategy.retry() default, because retrying a reactive pipeline with neither a delay nor a limit
    // spins a scheduler thread. The same 320 retries as TRANSIENT_CONFLICT_RETRY, about two minutes of waiting. 15
    // retries were not enough: 64 writers appending 20 unconditional events each to one stream lost 7 of 1280 writes.
    static final Retry ANY_STREAM_VERSION_CONFLICT_RETRY = Retry.backoff(320, Duration.ofMillis(10))
            .maxBackoff(Duration.ofMillis(500))
            .filter(throwable -> throwable instanceof WriteConditionNotFulfilledException || throwable instanceof ReservedPositionsBelowStreamException)
            .onRetryExhaustedThrow((spec, signal) -> signal.failure());

    // A write with any condition retries a block that came out below the stream, see write(..)
    private static final Retry RESERVED_POSITIONS_BELOW_STREAM_RETRY = Retry.backoff(320, Duration.ofMillis(10))
            .maxBackoff(Duration.ofMillis(500))
            .filter(throwable -> throwable instanceof ReservedPositionsBelowStreamException)
            .onRetryExhaustedThrow((spec, signal) -> signal.failure());

    private static final Object TRANSACTION_CONTEXT_HOLDER_KEY = TransactionContextManager.getOrCreateContextHolder()
            .apply(Context.empty()).stream().findFirst().orElseThrow().getKey();

    private final ReactiveMongoTemplate mongoTemplate;
    private final String eventStoreCollectionName;
    private final String dcbPositionCollectionName;
    private final String dcbCheckpointCollectionName;
    private final TimeRepresentation timeRepresentation;
    private final TransactionalOperator transactionalOperator;
    private final Function<Query, Query> queryOptions;
    private final Function<Query, Query> readOptions;
    private final Set<EventStoreCapability> eventStoreCapabilities;
    private final DcbStreamIdGenerator dcbStreamIdGenerator;
    private final boolean streamPositionEnabled;
    private final boolean requireBackfilledPosition;
    private final boolean requireRepairedEvents;
    private final boolean resumeFromMarkerVersions;
    private final boolean spreadTypeMarkerWrites;
    private final MongoDeployment deployment;
    private final TransactionOptions markerVersionsTransactionOptions;
    private final TransactionalOperator decisionReadTransactions;
    private final Duration markerVersionsCommitTimeout;
    private final MarkerVersionsReadFailures markerVersionsReadFailures = new MarkerVersionsReadFailures();

    /**
     * Create a new instance of {@code SpringReactorMongoEventStore}
     *
     * @param mongoTemplate The {@link ReactiveMongoTemplate} that the {@code SpringReactorMongoEventStore} will use
     * @param config        The {@link EventStoreConfig} that will be used
     */
    public ReactorMongoEventStore(ReactiveMongoTemplate mongoTemplate, EventStoreConfig config) {
        requireNonNull(mongoTemplate, ReactiveMongoTemplate.class.getSimpleName() + " cannot be null");
        requireNonNull(config, EventStoreConfig.class.getSimpleName() + " cannot be null");
        this.mongoTemplate = mongoTemplate;
        this.eventStoreCollectionName = config.eventStoreCollectionName;
        this.dcbPositionCollectionName = DcbMarkerModel.positionCollectionName(eventStoreCollectionName);
        this.dcbCheckpointCollectionName = DcbMarkerModel.checkpointCollectionName(eventStoreCollectionName);
        this.transactionalOperator = config.transactionalOperator;
        this.timeRepresentation = config.timeRepresentation;
        this.queryOptions = config.queryOptions;
        this.readOptions = config.readOptions;
        this.eventStoreCapabilities = config.eventStoreCapabilities;
        this.dcbStreamIdGenerator = config.dcbStreamIdGenerator;
        // Resolve the effective stream-position setting before the position collection and index are created, so an
        // upgrade over an existing un-backfilled collection does not build the position index at startup.
        this.streamPositionEnabled = resolveStreamPositionEnabled(config, eventStoreCollectionName, mongoTemplate);
        this.requireBackfilledPosition = config.requireBackfilledPosition;
        this.requireRepairedEvents = config.requireRepairedEvents;
        this.resumeFromMarkerVersions = config.resumeFromMarkerVersions;
        this.spreadTypeMarkerWrites = config.spreadTypeMarkerWrites;
        this.markerVersionsTransactionOptions = DcbMarkerVersionsDocuments.readOnlySnapshotTransactionOptions(config.markerVersionsCommitTimeout);
        this.markerVersionsCommitTimeout = config.markerVersionsCommitTimeout;
        this.decisionReadTransactions = TransactionalOperator.create(new ReactiveMongoTransactionManager(
                mongoTemplate.getMongoDatabaseFactory(), markerVersionsTransactionOptions));
        boolean dcbEnabled = eventStoreCapabilities.contains(DCB);
        if (dcbEnabled && !resumeFromMarkerVersions) {
            LOGGER.warn("resumeFromMarkerVersions is off for this event store, so DCB reads report no marker versions and DCB reads after marker versions are refused.");
        }
        this.deployment = dcbEnabled ? MongoDeployment.detect(command -> mongoTemplate.executeCommand(command).block()) : MongoDeployment.OTHER;
        initializeEventStore(eventStoreCollectionName, dcbPositionCollectionName, dcbCheckpointCollectionName, eventStoreCapabilities, mongoTemplate).block();
    }

    @Override
    public Mono<WriteResult> write(String streamId, Flux<CloudEvent> events) {
        return write(streamId, WriteCondition.anyStreamVersion(), events);
    }

    @Override
    public Mono<WriteResult> write(String streamId, WriteCondition writeCondition, Flux<CloudEvent> events) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        if (writeCondition == null) {
            throw new IllegalArgumentException(WriteCondition.class.getSimpleName() + " cannot be null");
        }

        // Collect the events first so the count is known before the position block is reserved
        return events.collectList().flatMap(cachedEvents -> {
            if (cachedEvents.stream().anyMatch(DcbCloudEvents::isDcbEvent)) {
                return Mono.error(dcbTaggedEventOnStreamWriteError());
            }
            // A pure local computation, not a store round trip like the position reservation, so it is minted directly
            // rather than wrapped in a Mono. Absent when there is nothing to stamp it on, so a call that persists no
            // events reports no append id (ADR 132, decision 4).
            Optional<AppendId> appendId = cachedEvents.isEmpty() ? Optional.empty() : Optional.of(AppendId.mint());
            // Reserved before the transaction reads anything, so the counter update never waits for a second connection
            // while the transaction holds the first one, which a load-balanced client pins to the transaction
            boolean reservesPositions = writesPosition() && !cachedEvents.isEmpty();
            Mono<Long> reserve = reservesPositions ? Mono.defer(() -> reservePositions(cachedEvents.size())) : Mono.just(0L);
            return joinsATransaction().flatMap(joinsATransaction -> {
                Function<Long, Mono<StreamVersionDiff>> operation = reservedPosition -> latestEventOfStream(streamId)
                        .map(Optional::of)
                        .defaultIfEmpty(Optional.empty())
                        .flatMap(latestEvent -> {
                            long latestStreamVersion = latestEvent.map(document -> document.getLong(STREAM_VERSION)).orElse(0L);
                            // A write that committed between the reservation and the stream version read can hold
                            // higher positions, and writing below it would put this stream's versions out of position
                            // order. Joined to a caller's transaction there is no retry, so the block is replaced in
                            // place. An attempt that never commits leaves a gap in the positions.
                            Long latestPosition = reservesPositions ? latestEvent.map(ReactorMongoEventStore::positionOf).orElse(null) : null;
                            return validateWriteCondition(streamId, writeCondition, latestStreamVersion)
                                    .flatMap(currentStreamVersion -> positionsAbove(latestPosition, reservedPosition, joinsATransaction, reserve)
                                            .flatMap(firstReservedPosition -> {
                                                Flux<Document> documentFlux = convertEventsToMongoDocuments(streamId, Flux.fromIterable(cachedEvents), currentStreamVersion);
                                                Mono<StreamVersionDiff> streamVersionDiffFlux = documentFlux.collectList().flatMap(documents -> {
                                                    List<Document> stampedDocuments = stampAppendId(stampStreamPositions(documents, firstReservedPosition), appendId);
                                                    final long newStreamVersion;
                                                    if (stampedDocuments.isEmpty()) {
                                                        newStreamVersion = currentStreamVersion;
                                                    } else {
                                                        newStreamVersion = stampedDocuments.getLast().getLong(STREAM_VERSION);
                                                    }
                                                    return insertAll(streamId, currentStreamVersion, writeCondition, stampedDocuments)
                                                            .then(Mono.just(StreamVersionDiff.of(currentStreamVersion, newStreamVersion)));
                                                });
                                                return streamVersionDiffFlux.switchIfEmpty(Mono.just(StreamVersionDiff.of(currentStreamVersion, currentStreamVersion)));
                                            }));
                        });

                Mono<StreamVersionDiff> transaction = reserve.flatMap(reservedPosition -> transactionalOperator.transactional(operation.apply(reservedPosition)));
                transaction = retryOnlyWhenThisStoreOwnsTheTransaction(transaction,
                        writeCondition.isAnyStreamVersion() ? ANY_STREAM_VERSION_CONFLICT_RETRY : RESERVED_POSITIONS_BELOW_STREAM_RETRY);
                return transaction
                        .map(streamVersionDiff -> new WriteResult(streamId, streamVersionDiff.oldStreamVersion, streamVersionDiff.newStreamVersion, appendId));
            });
        });
    }

    @Override
    public Mono<Boolean> exists(String streamId) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        return mongoTemplate.exists(queryOptions.apply(streamIdEqualTo(streamId)), eventStoreCollectionName);
    }

    @Override
    public Mono<EventStream<CloudEvent>> read(String streamId, int skip, int limit) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        Mono<EventStreamImpl> eventStream = readEventStream(streamId, null, skip, limit);
        return convertToCloudEvent(timeRepresentation, eventStream);
    }

    @Override
    public Mono<EventStream<CloudEvent>> read(String streamId, StreamReadFilter filter, int skip, int limit) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(streamId, "Stream id cannot be null");
        requireNonNull(filter, "filter cannot be null");
        Mono<EventStreamImpl> eventStream = readEventStream(streamId, filter, skip, limit);
        return convertToCloudEvent(timeRepresentation, eventStream);
    }

    @Override
    public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
        if (!eventStoreCapabilities.contains(DCB)) {
            return Mono.error(capabilityError(DCB));
        }
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return callerSession().flatMap(session -> {
            if (options.upToPosition().isPresent() && !options.versionsRequested()) {
                if (session.isPresent()) {
                    requireVerifiableBinding();
                }
                return readPositionWindow(criteria, options, session.isPresent());
            }
            requireVerifiableBinding();
            requireDecisionReadPreference();
            if (session.isEmpty()) {
                return readInOwnTransaction(criteria, options);
            }
            ClientSession active = session.get();
            DcbTokenProvenance.requireReadableTransaction(active.getTransactionOptions(), deployment);
            DcbTokenProvenance.Generation before = DcbTokenProvenance.Generation.of(active);
            return readDecision(criteria, options, true).flatMap(stream -> callerSession()
                    .map(after -> DcbTokenProvenance.stamped(stream, before, after.map(DcbTokenProvenance.Generation::of).orElse(null))));
        });
    }

    private Mono<DcbEventStream> readPositionWindow(DcbCriteria criteria, DcbReadOptions options, boolean inCallerTransaction) {
        Mono<DcbEventStream> replay;
        if (inCallerTransaction || deployment != MongoDeployment.MONGOS) {
            replay = readWithoutMarkerVersions(criteria, options, consistencyToken(criteria, mongoTemplate), currentPosition(), mongoTemplate, queryOptions, inCallerTransaction);
        } else {
            // The position counter can reflect a commit still prepared on the events shard. The causal session
            // lets the events query wait for it without making replay wait for majority visibility.
            replay = Mono.usingWhen(mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build()),
                    session -> Mono.defer(() -> {
                        if (!(mongoTemplate.withSession(session) instanceof ReactiveMongoTemplate sessionTemplate)) {
                            throw new IllegalStateException("The event store cannot use its own session for the DCB replay.");
                        }
                        sessionTemplate.setSessionSynchronization(NEVER);
                        return mongoTemplate.execute(eventStoreCollectionName, collection -> Mono.just(collection.getReadPreference())).single()
                                .flatMap(preference -> {
                                    sessionTemplate.setReadPreference(preference);
                                    Mono<Long> head = sessionTemplate.findById(DcbMarkerModel.POSITION_DOCUMENT_ID, Document.class, dcbPositionCollectionName)
                                            .map(document -> ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue())
                                            .defaultIfEmpty(0L);
                                    return readWithoutMarkerVersions(criteria, options, consistencyToken(criteria, sessionTemplate), head, sessionTemplate, queryOptions, false);
                                });
                    }),
                    session -> Mono.fromRunnable(session::close));
        }
        if (!inCallerTransaction) {
            replay = replay.contextWrite(context -> context.delete(TransactionContext.class).delete(TRANSACTION_CONTEXT_HOLDER_KEY));
        }
        return replay.map(DcbTokenProvenance::replayOnly);
    }

    private Mono<DcbEventStream> readDecision(DcbCriteria criteria, DcbReadOptions options, boolean inCallerTransaction) {
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        if (!resumeFromMarkerVersions && afterVersions.isPresent()) {
            return Mono.error(new DcbSnapshotInvalidException(criteria, afterVersions.get(), "Resuming from marker versions is turned off for this event store (resumeFromMarkerVersions)"));
        }
        if (inCallerTransaction && !options.firstOperationOfTransaction() && afterVersions.isPresent()) {
            return Mono.error(new DcbSnapshotInvalidException(criteria, afterVersions.get(), "The read runs inside a transaction the caller owns, whose writes may still abort"));
        }
        if (criteria instanceof DcbCriteria.MatchAll) {
            afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, Map.of()));
        } else if (options.versionsRequested() && resumeFromMarkerVersions && (!inCallerTransaction || options.firstOperationOfTransaction())) {
            return readMarkerVersionsWith(mongoTemplate, criteria, options, inCallerTransaction);
        }
        return readWithoutMarkerVersions(criteria, options, consistencyToken(criteria, mongoTemplate), currentPosition(), mongoTemplate, this::decisionQuery, inCallerTransaction);
    }

    private Mono<DcbEventStream> readInOwnTransaction(DcbCriteria criteria, DcbReadOptions options) {
        // Use the original template so the read uses the store's normal collections and callbacks. Suspend all
        // Spring transaction state for this publisher, including the holder that a transactional operator reuses.
        Mono<DcbEventStream> read = callerSession().flatMap(session -> {
            ClientSession active = session.orElseThrow(() -> new IllegalStateException("The DCB read's MongoDB snapshot transaction did not start."));
            DcbTokenProvenance.requireReadableTransaction(active.getTransactionOptions(), deployment);
            DcbTokenProvenance.Generation before = DcbTokenProvenance.Generation.of(active);
            return readDecision(criteria, options, false).flatMap(stream -> callerSession().map(after -> {
                if (after.isEmpty() || !before.equals(DcbTokenProvenance.Generation.of(after.get()))) {
                    throw new IllegalStateException("The MongoDB transaction changed while reading a DCB event stream.");
                }
                return stream;
            }));
        });
        return decisionReadTransactions.transactional(read)
                .contextWrite(context -> context.delete(TransactionContext.class).delete(TRANSACTION_CONTEXT_HOLDER_KEY))
                .onErrorMap(e -> options.afterVersions().isPresent() && !(e instanceof DcbSnapshotInvalidException),
                        e -> new DcbSnapshotInvalidException(criteria, options.afterVersions().orElseThrow(),
                                "The event store could not read from a consistent snapshot", e));
    }

    private Query decisionQuery(Query query) {
        Query configured = queryOptions.apply(query);
        ReadPreference preference = configured.getReadPreference();
        ReadConcern concern = configured.getReadConcern();
        if ((preference != null && !ReadPreference.primary().equals(preference))
                || (concern != null && !ReadConcern.SNAPSHOT.equals(concern))
                || configured.getMeta().getFlags().contains(Meta.CursorOption.PARTIAL)) {
            throw new IllegalStateException("A DCB read needs primary read preference, snapshot read concern and a complete cursor. Remove conflicting settings from queryOptions.");
        }
        return configured.withReadPreference(ReadPreference.primary());
    }

    private Mono<Optional<ClientSession>> callerSession() {
        return TransactionSynchronizationManager.forCurrentTransaction().map(manager -> {
                    Object holder = manager.getResource(mongoTemplate.getMongoDatabaseFactory());
                    ClientSession session = holder == null ? null : (ClientSession) DcbTokenProvenance.sessionOfSpringResourceHolder(holder);
                    if (session == null || !session.hasActiveTransaction()) {
                        DcbTokenProvenance.requireIdentifiedTransaction(false, mongoTemplate.getMongoDatabaseFactory().isTransactionActive());
                        if (holder != null || manager.isActualTransactionActive()) {
                            throw new IllegalStateException("The Spring scope has no active MongoDB transaction for the event store. Use a transaction manager for the event store's database factory.");
                        }
                        return Optional.<ClientSession>empty();
                    }
                    if (!manager.isSynchronizationActive() || !manager.isActualTransactionActive()) {
                        throw new IllegalStateException("The event store needs an active Spring MongoDB transaction with synchronization enabled to use the bound session.");
                    }
                    return Optional.of(session);
                })
                .onErrorResume(NoTransactionException.class, e -> Mono.fromSupplier(() -> {
                    DcbTokenProvenance.requireIdentifiedTransaction(false, mongoTemplate.getMongoDatabaseFactory().isTransactionActive());
                    return Optional.empty();
                }));
    }

    private void requireDecisionReadPreference() {
        ReadPreference preference = (ReadPreference) templateField("readPreference");
        if (preference != null && !ReadPreference.primary().equals(preference)) {
            throw new IllegalStateException("A DCB read needs primary read preference. Remove the conflicting read preference from the MongoDB template.");
        }
    }

    private @Nullable Object templateField(String field) {
        try {
            Field setting = ReactiveMongoTemplate.class.getDeclaredField(field);
            setting.setAccessible(true);
            return setting.get(mongoTemplate);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("The event store cannot verify the settings of the MongoDB template.", e);
        }
    }

    private void requireVerifiableBinding() {
        try {
            if (templateField("sessionSynchronization") == NEVER
                    || mongoTemplate.getMongoDatabaseFactory().getClass().getMethod("withSession", ClientSession.class)
                            .getDeclaringClass() != SimpleReactiveMongoDatabaseFactory.class) {
                throw new IllegalStateException("The event store cannot verify that the MongoDB template uses the Spring transaction's session.");
            }
            for (Class<?> type = mongoTemplate.getClass(); type != ReactiveMongoTemplate.class; type = type.getSuperclass()) {
                for (var method : type.getDeclaredMethods()) {
                    if (method.getName().equals("prepareCollection") || method.getName().equals("doGetDatabase")
                            || method.getName().equals("withSession")) {
                        throw new IllegalStateException("The event store cannot verify a Spring transaction's session on a MongoDB template that overrides " + method.getName() + ".");
                    }
                }
            }
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("The event store cannot verify that the MongoDB template uses the Spring transaction's session.", e);
        }
    }

    // A partial cursor can omit an entire shard, and a catch-up replay would then move past events it never read.
    // The query gets a copy of its meta without the flag, since the query options may have set a meta that other
    // queries share.
    private static Query withoutPartialResults(Query query) {
        Meta meta = query.getMeta();
        if (!meta.getFlags().contains(Meta.CursorOption.PARTIAL)) {
            return query;
        }
        Meta copy = new Meta();
        if (meta.hasMaxTime()) {
            copy.setMaxTimeMsec(meta.getRequiredMaxTimeMsec());
        }
        if (meta.hasComment()) {
            copy.setComment(meta.getRequiredComment());
        }
        if (meta.getCursorBatchSize() != null) {
            copy.setCursorBatchSize(meta.getCursorBatchSize());
        }
        copy.setAllowDiskUse(meta.getAllowDiskUse());
        meta.getFlags().stream().filter(flag -> flag != Meta.CursorOption.PARTIAL).forEach(copy::addFlag);
        query.setMeta(copy);
        return query;
    }

    // Markers, the counter and the events run in order on one session. Only a caller's own writes can be above
    // the snapshot's counter. An explicit upper bound still applies to those writes.
    private Mono<DcbEventStream> readWithoutMarkerVersions(DcbCriteria criteria, DcbReadOptions options, Mono<DcbConsistencyToken> consistencyToken,
            Mono<Long> currentPosition, ReactiveMongoOperations template, Function<Query, Query> readQueryOptions, boolean inCallerTransaction) {
        return consistencyToken.zipWhen(token -> currentPosition).flatMap(tokenAndHead -> {
            DcbConsistencyToken token = tokenAndHead.getT1();
            long highWatermark = tokenAndHead.getT2();
            long readUpTo = inCallerTransaction ? Long.MAX_VALUE : highWatermark;
            long upperBound = Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
            Query mongoQuery = toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound);
            boolean backward = options.direction() == DcbReadOptions.Direction.BACKWARD;
            mongoQuery.with(Sort.by(backward ? Sort.Direction.DESC : Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
            mongoQuery.skip(options.skip());
            options.limit().ifPresent(mongoQuery::limit);
            return template.find(readQueryOptions.apply(mongoQuery), Document.class, eventStoreCollectionName)
                    .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document))
                    .collectList()
                    .map(events -> {
                        if (backward) {
                            Collections.reverse(events);
                        }
                        return new DcbEventStream(events, highWatermark, token);
                    });
        });
    }

    private Mono<DcbEventStream> readMarkerVersionsWith(ReactiveMongoOperations template, DcbCriteria criteria, DcbReadOptions options, boolean inCallerTransaction) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        return template.find(markersQuery(markerKeys), Document.class, dcbCheckpointCollectionName).collectList()
                .map(DcbMarkerVersionsDocuments::markersByKey)
                .flatMap(markers -> {
                    Map<String, DcbConsistencyToken.MarkerObservation> observed = DcbMarkerVersionsDocuments.observe(markerKeys, markers);
                    afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, observed));
                    DcbConsistencyToken token = DcbMarkerVersionsDocuments.consistencyToken(criteria, markers);
                    return template.findById(DcbMarkerModel.POSITION_DOCUMENT_ID, Document.class, dcbPositionCollectionName)
                            .map(counter -> ((Number) counter.get(DcbMarkerModel.COUNTER_POSITION)).longValue())
                            .defaultIfEmpty(0L)
                            .flatMap(highWatermark -> {
                                long readUpTo = inCallerTransaction ? Long.MAX_VALUE : highWatermark;
                                long upperBound = Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
                                Query mongoQuery = afterVersions
                                        .map(saved -> toDcbMongoQuery(criteria, 0, upperBound, item -> afterVersionsCriteria(item, markers, saved)))
                                        .orElseGet(() -> toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound));
                                boolean backward = options.direction() == DcbReadOptions.Direction.BACKWARD;
                                mongoQuery.with(Sort.by(backward ? Sort.Direction.DESC : Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
                                mongoQuery.skip(options.skip());
                                options.limit().ifPresent(mongoQuery::limit);
                                Optional<DcbMarkerVersions> markerVersions = DcbMarkerVersionsSupport.mayReportVersions(options) ? DcbMarkerVersionsSupport.versionsOf(criteria, markerKeys, observed) : Optional.empty();
                                return template.find(decisionQuery(mongoQuery), Document.class, eventStoreCollectionName)
                                        .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document))
                                        .collectList()
                                        .map(list -> {
                                            if (backward) {
                                                Collections.reverse(list);
                                            }
                                            return new DcbEventStream(list, highWatermark, token, markerVersions);
                                        });
                            });
                });
    }

    @Override
    public Mono<Boolean> isConfirmed(DcbAppendResult appendResult) {
        requireNonNull(appendResult, DcbAppendResult.class.getSimpleName() + " cannot be null");
        Optional<AppendId> appendId = appendResult.appendId();
        if (appendId.isEmpty()) {
            return Mono.just(false);
        }
        Bson filter = Filters.and(
                Filters.eq(OccurrentCloudEventExtension.APPEND_ID, appendId.get().toString()),
                Filters.gte(OccurrentCloudEventExtension.POSITION, appendResult.firstSequencePosition()),
                Filters.lte(OccurrentCloudEventExtension.POSITION, appendResult.lastSequencePosition()));
        return Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getMongoDatabase())
                .flatMap(database -> Mono.from(database.getCollection(eventStoreCollectionName)
                        .withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary())
                        .find(filter).projection(Projections.include(ID)).limit(1).first()))
                .hasElement()
                .onErrorResume(e -> {
                    LOGGER.debug("Could not confirm DCB append {}, so it counts as unconfirmed", appendId.get(), e);
                    return Mono.just(false);
                });
    }

    private static Query markersQuery(Set<String> markerKeys) {
        return new Query(where(ID).in(markerKeys.stream().map(DcbMarkerModel::markerId).toList()));
    }

    private static Criteria afterVersionsCriteria(DcbCriterion item, Map<String, Document> markers, DcbMarkerVersions saved) {
        return markerVersionsCriteria(DcbMarkerVersionsDocuments.selections(item, markers, saved));
    }

    private static Criteria markerVersionsCriteria(List<DcbMarkerVersionsDocuments.Selection> selections) {
        if (selections.isEmpty()) {
            return where(ID).in(List.of());
        }
        List<Criteria> elements = selections.stream()
                .map(selection -> where(DcbMarkerModel.EVENT_MARKER_VERSIONS).elemMatch(
                        where(DcbMarkerModel.EVENT_MARKER_VERSIONS_KEY).is(selection.key())
                                .and(DcbMarkerModel.EVENT_MARKER_VERSIONS_EPOCH).is(selection.epoch())
                                .and(DcbMarkerModel.EVENT_MARKER_VERSIONS_VERSION).gt(selection.version())))
                .toList();
        return elements.size() == 1 ? elements.getFirst() : new Criteria().orOperator(elements);
    }

    @Override
    public Mono<Boolean> exists(DcbCriteria criteria, DcbReadOptions options) {
        if (!eventStoreCapabilities.contains(DCB)) {
            return Mono.error(capabilityError(DCB));
        }
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return readUpTo(currentPosition(), mongoTemplate).flatMap(highWatermark -> {
            long upperBound = Math.min(highWatermark, options.upToPosition().orElse(highWatermark));
            return mongoTemplate.exists(queryOptions.apply(toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound)), eventStoreCollectionName);
        });
    }

    @Override
    public Mono<Long> count(DcbCriteria criteria, DcbReadOptions options) {
        if (!eventStoreCapabilities.contains(DCB)) {
            return Mono.error(capabilityError(DCB));
        }
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return readUpTo(currentPosition(), mongoTemplate).flatMap(highWatermark -> {
            long upperBound = Math.min(highWatermark, options.upToPosition().orElse(highWatermark));
            return mongoTemplate.count(queryOptions.apply(toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound)), eventStoreCollectionName);
        });
    }

    @Override
    public Mono<DcbAppendResult> append(List<CloudEvent> events) {
        if (!eventStoreCapabilities.contains(DCB)) {
            return Mono.error(capabilityError(DCB));
        }
        return appendDcb(events, null);
    }

    @Override
    public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
        if (!eventStoreCapabilities.contains(DCB)) {
            return Mono.error(capabilityError(DCB));
        }
        requireNonNull(condition, "Append condition cannot be null");
        return appendDcb(events, condition);
    }

    private Mono<DcbAppendResult> appendDcb(List<CloudEvent> events, @Nullable DcbAppendCondition condition) {
        final List<CloudEvent> eventsToAppend;
        try {
            eventsToAppend = DcbMarkerModel.validateDcbEvents(events);
        } catch (RuntimeException e) {
            return Mono.error(e);
        }
        // Place by the condition's boundary tags when it constrains tags, so the same boundary always lands
        // in the same partition regardless of per-event tags. Otherwise fall back to the events' tags, so
        // tagless boundaries do not all collapse onto one hot partition.
        Set<Tag> conditionTags = condition == null ? Set.of() : DcbCloudEvents.tagsOf(condition.criteria());
        Set<Tag> placementTags = conditionTags.isEmpty() ? DcbMarkerModel.tagsOf(eventsToAppend) : conditionTags;
        String streamId = requireNonNull(dcbStreamIdGenerator.generateStreamId(placementTags), "DcbStreamIdGenerator returned a null stream id");
        int eventCount = eventsToAppend.size();

        // Reserve the position block once, before the transaction body, outside the append's transaction and any
        // caller's. MongoDB serializes the counter findAndModify as one atomic document update without a transaction
        // conflict, and the block is reused across transient-transaction-error retries. A doomed or condition-failed
        // append abandons its block, so position may have gaps (DCB permits this, see ADR 0021).
        return Mono.defer(() -> {
            // A DCB append always persists at least one event (validateDcbEvents above refuses an empty list), so this
            // is minted unconditionally, unlike the stream write path. Minted inside this defer, per subscription, so
            // a reused publisher gets a fresh id for every append execution instead of reusing the one from its first.
            AppendId appendId = AppendId.mint();
            // The same stripe for every event and every attempt of this append, since the append id is created once
            int stripe = DcbMarkerModel.stripeOf(appendId, spreadTypeMarkerWrites);

            return requireAppendAdmission(condition).then(Mono.defer(() -> {
                if (condition != null && condition.consistencyToken().filter(DcbTokenProvenance::isTransactionBound).isPresent()) {
                    // The configured operator may suspend the reader's transaction. Resolve its actual transaction
                    // before reservation. The reservation still runs outside MongoDB's transaction.
                    return transactionalOperator.transactional(verifyAppendTransaction(condition)
                            .then(Mono.defer(() -> reservePositions(eventCount)))
                            .flatMap(first -> verifyAppendTransaction(condition)
                                    .then(appendInTransaction(eventsToAppend, condition, streamId, first, appendId, stripe))));
                }

                return reservePositions(eventCount).flatMap(first -> {
                    Mono<DcbAppendResult> append = appendInTransaction(eventsToAppend, condition, streamId, first, appendId, stripe);
                    Mono<DcbAppendResult> transaction = transactionalOperator.transactional(append);
                    // The driver does not auto-retry a transient transaction conflict reactively.
                    return retryOnlyWhenThisStoreOwnsTheTransaction(transaction, transientConflictRetryWithDeadline());
                });
            }));
        });
    }

    private Mono<DcbAppendResult> appendInTransaction(List<CloudEvent> events, @Nullable DcbAppendCondition condition,
            String streamId, long firstPosition, AppendId appendId, int stripe) {
        long lastPosition = firstPosition + (events.size() - 1);
        return currentStreamVersion(streamId).flatMap(currentStreamVersion -> {
            Mono<Map<String, Document>> conditionAndMarkers = condition == null
                    ? incrementConflictMarkers(DcbMarkerModel.eventMarkerKeys(events, stripe), lastPosition)
                    : enforceAppendCondition(condition, events, lastPosition, stripe);
            return conditionAndMarkers.flatMap(markers -> {
                List<Document> documents = convertDcbCloudEventsToDocuments(streamId, events, currentStreamVersion, firstPosition, appendId);
                DcbMarkerVersionsDocuments.stampMarkerVersions(documents, events, markers, stripe);
                Optional<DcbMarkerVersions> markerVersions = resumeFromMarkerVersions ? DcbMarkerVersionsDocuments.appendedVersions(condition, markers) : Optional.empty();
                return insertAllDcb(streamId, currentStreamVersion, documents)
                        .thenReturn(new DcbAppendResult(firstPosition, lastPosition, events.size(), Optional.of(appendId), markerVersions));
            });
        });
    }

    private Mono<Void> requireAppendAdmission(@Nullable DcbAppendCondition condition) {
        return TransactionSynchronizationManager.forCurrentTransaction().flatMap(manager -> {
                    if (manager.isSynchronizationActive() && !manager.isActualTransactionActive()) {
                        return Mono.error(new IllegalStateException("A direct DCB append requires a MongoDB transaction when Spring transaction synchronization is active. Run it outside that scope or open a MongoDB transaction for the event store."));
                    }
                    return Mono.empty();
                })
                .onErrorResume(NoTransactionException.class, e -> Mono.empty())
                .then(verifyAppendTransaction(condition));
    }

    private Mono<Void> verifyAppendTransaction(@Nullable DcbAppendCondition condition) {
        Optional<DcbConsistencyToken> token = condition == null ? Optional.empty() : condition.consistencyToken();
        return callerSession().doOnNext(session -> {
            if (session.isPresent()) {
                requireVerifiableBinding();
            }
            token.ifPresent(value -> DcbTokenProvenance.requireUsable(value, session.map(DcbTokenProvenance.Generation::of).orElse(null)));
        }).then();
    }

    // Through a mongos the append's transaction reads each shard from when it first touched it, so it can miss an event
    // that the markers it read reflect. The events are queried in a read-only snapshot transaction of the store's own
    // instead, on a session no synchronization binds, and the answer counts only when that snapshot holds the markers
    // the append read. Anything else refuses (ADR 175).
    private Mono<Boolean> conflictsInASnapshotOfItsOwn(DcbCriteria criteria, Map<String, DcbConsistencyToken.MarkerObservation> current, Query matchingEvent) {
        return Mono.usingWhen(
                        mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build()),
                        snapshotSession -> Mono.defer(() -> {
                            snapshotSession.startTransaction(markerVersionsTransactionOptions);
                            // Spring Data 5.1 returns a ReactiveMongoTemplate from withSession, and every step below
                            // emits a value, so neither this fallback nor defaultIfEmpty runs there and no test reaches
                            // them. They refuse if a later version changes that.
                            if (!(mongoTemplate.withSession(snapshotSession) instanceof ReactiveMongoTemplate sessionTemplate)) {
                                return Mono.just(true);
                            }
                            sessionTemplate.setSessionSynchronization(NEVER);
                            return queryMarkers(criteria, sessionTemplate)
                                    .flatMap(markers -> DcbAppendConditionCheck.snapshotHoldsTheAppendsRead(current, DcbMarkerVersionsDocuments.observe(current.keySet(), markers))
                                            ? sessionTemplate.exists(matchingEvent, eventStoreCollectionName)
                                            : Mono.just(true))
                                    .flatMap(conflict -> Mono.from(snapshotSession.commitTransaction()).thenReturn(conflict));
                        }),
                        // Closing the session aborts a read-only transaction that is still open
                        snapshotSession -> Mono.fromRunnable(snapshotSession::close),
                        (snapshotSession, error) -> Mono.fromRunnable(snapshotSession::close),
                        snapshotSession -> Mono.fromRunnable(snapshotSession::close))
                .onErrorResume(RuntimeException.class, e -> Mono.just(appendCheckFailed(e)))
                .defaultIfEmpty(true);
    }

    private boolean appendCheckFailed(RuntimeException cause) {
        if (markerVersionsReadFailures.recordAndCheckFirst(MarkerVersionsReadFailures.APPEND_CHECK, cause)) {
            LOGGER.warn(MarkerVersionsReadFailures.appendCheckMessage(cause), cause);
        } else if (LOGGER.isDebugEnabled()) {
            LOGGER.debug(MarkerVersionsReadFailures.appendCheckMessage(cause), cause);
        }
        return true;
    }

    private Mono<Map<String, Document>> enforceAppendCondition(DcbAppendCondition condition, List<CloudEvent> eventsToAppend, long lastPosition, int stripe) {
        Optional<DcbConsistencyToken> expectedToken = condition.consistencyToken();
        final Mono<Boolean> conflictMono;
        if (expectedToken.isPresent()) {
            // The condition carries the consistency token the command observed when it read the query. The check
            // compares each of the query's markers with what the read saw of it, and then queries the events above those
            // versions for an item that needs it (ADR 0149). Immune to read-watermark overshoot because marker versions
            // bump inside the append transaction.
            Scope scope = Scope.of(deployment);
            conflictMono = queryMarkers(condition.criteria(), mongoTemplate).flatMap(markers -> {
                Map<String, DcbConsistencyToken.MarkerObservation> current = DcbMarkerVersionsDocuments.observe(DcbMarkerModel.queryMarkerKeys(condition.criteria()), markers);
                return switch (DcbAppendConditionCheck.check(expectedToken.get(), condition.criteria(), current, scope)) {
                    case DcbAppendConditionCheck.Pass ignored -> Mono.just(false);
                    case DcbAppendConditionCheck.Refuse ignored -> Mono.just(true);
                    case DcbAppendConditionCheck.QueryEvents query -> {
                        Query matchingEvent = new Query(new Criteria().orOperator(query.items().stream()
                                .map(item -> new Criteria().andOperator(toCriteria(item.item()), markerVersionsCriteria(DcbMarkerVersionsDocuments.selections(item, markers))))
                                .toList()));
                        if (scope != Scope.SNAPSHOT_THROUGH_MONGOS || DcbTokenProvenance.isTransactionBound(expectedToken.get())) {
                            yield mongoTemplate.exists(matchingEvent, eventStoreCollectionName);
                        }
                        yield conflictsInASnapshotOfItsOwn(condition.criteria(), current, matchingEvent);
                    }
                };
            });
        } else {
            // No token: an absolute "fail if any matching event exists" guard. The marker increments below still
            // serialize concurrent unconditional guards on the same boundary so two of them cannot both pass.
            conflictMono = mongoTemplate.exists(toDcbMongoQuery(condition.criteria(), 0, Long.MAX_VALUE), eventStoreCollectionName);
        }
        return conflictMono.flatMap(conflict -> {
            if (conflict) {
                return currentPosition().flatMap(position -> Mono.<Map<String, Document>>error(new DcbAppendConditionNotFulfilledException(condition, position)));
            }
            // Increment a marker per key for the union of the query's keys and the appended events' keys. Always
            // increment the query's markers so a concurrent append whose events match the query is serialized even
            // when this append's own events do not match it. A query with DcbCriteria.all() is the exception, since no
            // event has the match-all key among its own keys (ADR 0030). An item without tags has every stripe of its
            // types among the query's keys, so this append shares a marker with an append of any of those types,
            // whichever stripe that one writes.
            TreeSet<String> markerKeys = new TreeSet<>(DcbMarkerModel.queryMarkerKeys(condition.criteria()));
            markerKeys.addAll(DcbMarkerModel.eventMarkerKeys(eventsToAppend, stripe));
            return incrementConflictMarkers(markerKeys, lastPosition);
        });
    }

    // Emits the incremented markers as this transaction left them, keyed by marker key, so the append stamps its
    // events with the versions it gave them (ADR 148).
    private Mono<Map<String, Document>> incrementConflictMarkers(Set<String> markerKeys, long lastPosition) {
        if (markerKeys.isEmpty()) {
            return Mono.just(Map.of());
        }
        // One unordered bulk write rather than one round trip per key (previously sequential via concatMap), so a
        // boundary with several tags and types costs one round trip inside the transaction instead of K serial ones.
        // Each marker gets its upsert and an update that gives a marker an older writer created an epoch. In either
        // order the two leave it with one epoch.
        ReactiveBulkOperations bulkOperations = mongoTemplate.bulkOps(BulkOperations.BulkMode.UNORDERED, dcbCheckpointCollectionName);
        for (String key : markerKeys) {
            Query query = new Query(where(ID).is(DcbMarkerModel.markerId(key)));
            Update update = new Update()
                    .inc(DcbMarkerModel.CHECKPOINT_VERSION, 1L)
                    .inc(DcbMarkerModel.CHECKPOINT_STAMPED, 1L)
                    .set(DcbMarkerModel.CHECKPOINT_LAST_POSITION, lastPosition)
                    .setOnInsert(DcbMarkerModel.CHECKPOINT_EPOCH, new ObjectId());
            bulkOperations.upsert(query, update);
            Query withoutEpoch = new Query(where(ID).is(DcbMarkerModel.markerId(key)).and(DcbMarkerModel.CHECKPOINT_EPOCH).exists(false));
            bulkOperations.updateOne(withoutEpoch, new Update().set(DcbMarkerModel.CHECKPOINT_EPOCH, new ObjectId()));
        }
        return bulkOperations.execute()
                .then(mongoTemplate.find(markersQuery(markerKeys), Document.class, dcbCheckpointCollectionName).collectList())
                .map(DcbMarkerVersionsDocuments::markersByKey);
    }

    // The optimistic-concurrency token for a query: what the read saw of each of its conflict markers
    private Mono<DcbConsistencyToken> consistencyToken(DcbCriteria criteria, ReactiveMongoOperations template) {
        return queryMarkers(criteria, template).map(markers -> DcbMarkerVersionsDocuments.consistencyToken(criteria, markers));
    }

    // Read the markers in one query, which narrows the window a concurrent append can tear across and doesn't close
    // it. A find can yield between documents, and through a mongos it reads each shard on its own (ADR 0149).
    private Mono<Map<String, Document>> queryMarkers(DcbCriteria criteria, ReactiveMongoOperations template) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        if (markerKeys.isEmpty()) {
            return Mono.just(Map.of());
        }
        return template.find(markersQuery(markerKeys), Document.class, dcbCheckpointCollectionName).collectList().map(DcbMarkerVersionsDocuments::markersByKey);
    }

    private Mono<Long> reservePositions(int eventCount) {
        Bson counterId = Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID);
        Bson fits = Filters.and(counterId,
                Filters.gte(DcbMarkerModel.COUNTER_POSITION, 0L),
                Filters.lte(DcbMarkerModel.COUNTER_POSITION, Long.MAX_VALUE - eventCount),
                Filters.or(Filters.type(DcbMarkerModel.COUNTER_POSITION, BsonType.INT32),
                        Filters.type(DcbMarkerModel.COUNTER_POSITION, BsonType.INT64)),
                Filters.not(Filters.type(DcbMarkerModel.COUNTER_POSITION, BsonType.ARRAY)));
        Bson increment = Updates.inc(DcbMarkerModel.COUNTER_POSITION, (long) eventCount);
        FindOneAndUpdateOptions returnUpdatedCounter = new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER);
        // Use the factory's database to keep the reservation outside the caller's transaction.
        return mongoTemplate.getMongoDatabaseFactory().getMongoDatabase()
                .flatMap(database -> {
                    MongoCollection<Document> collection = reservationCollection(database.getCollection(dcbPositionCollectionName));
                    Mono<Long> reserveFromExistingCounter = Mono.defer(() -> Mono.from(collection.findOneAndUpdate(fits, increment, returnUpdatedCounter)))
                            .map(updated -> ((Number) updated.get(DcbMarkerModel.COUNTER_POSITION)).longValue() - eventCount + 1);
                    // Match only the counter ID when creating it. If another writer inserts it, retry the guarded increment.
                    return reserveFromExistingCounter.switchIfEmpty(Mono.defer(() -> Mono.from(collection.updateOne(counterId,
                                    Updates.setOnInsert(DcbMarkerModel.COUNTER_POSITION, (long) eventCount), new UpdateOptions().upsert(true)))
                            .map(result -> result.getUpsertedId() != null)
                            .onErrorResume(ReactorMongoEventStore::isDuplicateKeyError, error -> Mono.just(false))
                            .flatMap(inserted -> inserted ? Mono.just(1L) : reserveFromExistingCounter)));
                })
                .onErrorMap(RuntimeException.class, e -> {
                    RuntimeException translated = mongoTemplate.getMongoDatabaseFactory().getExceptionTranslator().translateExceptionIfPossible(e);
                    return translated == null ? e : translated;
                })
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("The position counter of the event collection '"
                        + eventStoreCollectionName + "' has too few positions left in the int64 range for a batch of size " + eventCount + ".")));
    }

    private MongoCollection<Document> reservationCollection(MongoCollection<Document> collection) {
        collection = collection.withWriteConcern(DcbMarkerModel.reservationWriteConcern(collection.getWriteConcern(), markerVersionsCommitTimeout));
        Long timeoutMillis = DcbMarkerModel.reservationTimeoutMillis(collection.getTimeout(TimeUnit.MILLISECONDS), markerVersionsCommitTimeout);
        return timeoutMillis == null ? collection : collection.withTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    /**
     * Applies the retry spec only when this store owns the transaction. When one is already active, or a session bound
     * for this store's database holds one, the operator joins it, a conflict aborts it, and every further attempt fails on
     * its first read with {@code NoSuchTransaction}, so retrying could never commit. Route every retry of a transaction
     * on the write path through here so the ownership check cannot be forgotten. See ADR 0074.
     */
    private <T> Mono<T> retryOnlyWhenThisStoreOwnsTheTransaction(Mono<T> action, Retry retry) {
        return joinsATransaction().flatMap(joinsATransaction -> joinsATransaction ? action : action.retryWhen(retry));
    }

    private Mono<Boolean> joinsATransaction() {
        return TransactionSynchronizationManager.forCurrentTransaction()
                .map(synchronization -> synchronization.isActualTransactionActive() || synchronization.hasResource(mongoTemplate.getMongoDatabaseFactory()))
                .onErrorResume(NoTransactionException.class, e -> Mono.just(false));
    }

    // A read through this store's template inside a MongoDB transaction on its database factory sees that transaction's
    // snapshot and its own appends, but only with synchronization active, without which a template on a plain factory
    // runs no session.
    // A reservation commits before its events are inserted, so every event in the snapshot is at or below the
    // snapshot's counter, and anything above it is this transaction's own. The reported head stays the snapshot's
    // counter. On a sharded cluster below read concern snapshot the shards aren't guaranteed to be read from one
    // snapshot, so the counter and the events can come from different points in time. When the template isn't in a
    // transaction, the counter bounds the read, which is always safe.
    private Mono<Boolean> readsUnbounded(ReactiveMongoOperations template) {
        if (template != mongoTemplate) {
            return Mono.just(false);
        }
        return TransactionSynchronizationManager.forCurrentTransaction()
                .filter(TransactionSynchronizationManager::isSynchronizationActive)
                .flatMap(__ -> ReactiveMongoDatabaseUtils.isTransactionActive(mongoTemplate.getMongoDatabaseFactory()))
                .onErrorResume(NoTransactionException.class, __ -> Mono.just(false))
                .defaultIfEmpty(false);
    }

    private Mono<Long> readUpTo(Mono<Long> highWatermark, ReactiveMongoOperations template) {
        return highWatermark.zipWith(readsUnbounded(template), (head, unbounded) -> unbounded ? Long.MAX_VALUE : head);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Mono<Long> currentPosition() {
        if (!writesPosition()) {
            return Mono.error(positionError());
        }
        return mongoTemplate.findById(DcbMarkerModel.POSITION_DOCUMENT_ID, Document.class, dcbPositionCollectionName)
                .map(document -> ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue())
                .defaultIfEmpty(0L);
    }

    private List<Document> convertDcbCloudEventsToDocuments(String streamId, List<CloudEvent> cloudEvents, long currentStreamVersion, long firstPosition, AppendId appendId) {
        List<Document> documents = new ArrayList<>(cloudEvents.size());
        long streamVersion = currentStreamVersion + 1;
        long position = firstPosition;
        String appendIdValue = appendId.toString();
        for (CloudEvent cloudEvent : cloudEvents) {
            CloudEvent dcbCloudEvent = OccurrentCloudEventExtension.withPosition(cloudEvent, position);
            Document document = DcbDocumentMapper.toDocument(timeRepresentation, streamId, streamVersion++, dcbCloudEvent, position);
            document.put(OccurrentCloudEventExtension.APPEND_ID, appendIdValue);
            documents.add(document);
            position++;
        }
        return documents;
    }

    private Mono<Void> insertAllDcb(String streamId, long streamVersion, List<Document> documents) {
        return mongoTemplate.insert(documents, eventStoreCollectionName)
                .onErrorResume(throwable -> {
                    // A transient transaction conflict is retried by the append retry rather than mapped to the
                    // stream-path WriteConditionNotFulfilledException, which DCB does not use.
                    if (isTransientTransactionError(throwable)) {
                        return Mono.error(throwable);
                    }
                    MongoException mongoException = findMongoException(throwable);
                    if (mongoException != null) {
                        // Two disjoint DCB boundaries that hash to the same partition stream race on the next stream
                        // version and one loses on the unique streamid+streamversion index. This is not a duplicate
                        // CloudEvent, so rethrow the raw duplicate-key error and let the append retry rerun the
                        // read-decide-append cycle.
                        if (isDuplicateKeyErrorOnStreamVersionIndex(mongoException)) {
                            return Mono.error(throwable);
                        }
                        return Mono.error(translateException(new WriteContext(streamId, streamVersion, WriteCondition.anyStreamVersion()), mongoException));
                    }
                    return Mono.error(throwable);
                })
                .then();
    }

    private static UnsupportedOperationException capabilityError(EventStoreCapability capability) {
        return new UnsupportedOperationException(capability + " capability is not enabled for this ReactorMongoEventStore");
    }

    /**
     * Error surfaced when a DCB-tagged event is written through the stream write path, regardless of which capabilities
     * are enabled. A dcbtags-carrying event written through write(...) would get no derived dcbTags array and no DCB
     * position, so it would be silently invisible to DCB reads. Enforcing this keeps the dcbtags extension and the
     * dcbTags array equivalent, which the capability filter relies on.
     */
    private static IllegalArgumentException dcbTaggedEventOnStreamWriteError() {
        return new IllegalArgumentException("A DCB-tagged event cannot be written through the stream write(...) API, use the DCB append(...) API instead.");
    }

    /**
     * Returns whether this store writes a global position, so position-requiring APIs are safe to call.
     */
    @Override
    public boolean writesPosition() {
        return eventStoreCapabilities.contains(DCB) || (eventStoreCapabilities.contains(STREAM) && streamPositionEnabled);
    }

    private static UnsupportedOperationException positionError() {
        return new UnsupportedOperationException("This ReactorMongoEventStore does not write a position. Enable DCB, or do not call withoutStreamPosition() on a STREAM-only store, to use position-requiring APIs.");
    }

    /**
     * {@inheritDoc}
     * <p>
     * Inside a MongoDB transaction on this store's database factory, with transaction synchronization active, the read
     * also returns the transaction's own appends. On a sharded cluster below read concern snapshot the shards aren't
     * guaranteed to be read from one snapshot, so such a read can return events from different points in time.
     */
    @Override
    public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
        requireNonNull(filter, "Filter cannot be null");
        requireNonNull(range, "Range cannot be null");
        if (!writesPosition()) {
            return Flux.error(positionError());
        }
        return readInPositionOrder(filter, range, currentPosition(), mongoTemplate, queryOptions);
    }

    // The head, the template and the query options are passed in so a catch-up read scope can read through its own
    // session at its own read concern
    private Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range, Mono<Long> currentPosition, ReactiveMongoOperations template, Function<Query, Query> readQueryOptions) {
        return readUpTo(currentPosition, template).flatMapMany(highWatermark -> {
            long upperBound = Math.min(highWatermark, range.upToPosition().orElse(highWatermark));
            long lowerBound = range.afterPosition().orElse(0L);
            Criteria positionCriteria = where(OccurrentCloudEventExtension.POSITION).gt(lowerBound).lte(upperBound);
            Criteria filterCriteria = FilterConverter.convertFilterToCriteria(null, timeRepresentation, filter);
            Query query = new Query(new Criteria().andOperator(positionCriteria, filterCriteria))
                    .with(Sort.by(Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
            return template.find(readQueryOptions.apply(query), Document.class, eventStoreCollectionName)
                    .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
        });
    }

    /**
     * Internal. Opens a {@link CatchupReadScope}, see {@link CatchupReads#openCatchupReadScope(String)}. The scope
     * reads through a causally consistent session of its own, never the caller's transaction, and every read in it uses
     * read concern majority. The session is closed with the scope.
     */
    @Override
    public Mono<CatchupReadScope> openCatchupReadScope(@Nullable String notBefore) {
        return openScope(notBefore).cast(CatchupReadScope.class);
    }

    /**
     * Internal. Opens a {@link DcbCatchupReadScope}, see {@link DcbCatchupReads#openDcbCatchupReadScope(String)}.
     * Errors with an {@link UnsupportedOperationException} if this store does not have the DCB capability.
     */
    @Override
    public Mono<DcbCatchupReadScope> openDcbCatchupReadScope(@Nullable String notBefore) {
        if (!eventStoreCapabilities.contains(DCB)) {
            return Mono.error(capabilityError(DCB));
        }
        return openScope(notBefore).cast(DcbCatchupReadScope.class);
    }

    private Mono<ReactorCatchupReadScope> openScope(@Nullable String notBefore) {
        return mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build())
                .flatMap(session -> {
                    ReactiveMongoOperations template = mongoTemplate.withSession(session);
                    // Never the session of a transaction the caller has open, since that transaction may abort
                    if (!(template instanceof ReactiveMongoTemplate sessionTemplate)) {
                        session.close();
                        return Mono.error(new IllegalStateException("Cannot open a catch-up read scope, because the session-bound template is a " + template.getClass().getName() + " and not a ReactiveMongoTemplate, so it can't be kept out of a transaction the caller has open."));
                    }
                    sessionTemplate.setSessionSynchronization(NEVER);
                    if (notBefore != null) {
                        // Advances to just before the live start and not to it, since the cluster time may not have reached it yet
                        // and the replay only needs what committed before it
                        OperationTimeLiveStart.tryParse(notBefore).map(OperationTimeLiveStart::oneIncrementBefore).ifPresent(session::advanceOperationTime);
                    }
                    // The read only moves the session's operation time to the one the live start is taken from
                    return counterRead(template)
                            .then(Mono.fromSupplier(() -> {
                                BsonTimestamp t0 = session.getOperationTime();
                                return new ReactorCatchupReadScope(session, template, OperationTimeLiveStart.liveStartAfterRead(t0));
                            }))
                            .doOnError(__ -> session.close())
                            .doOnCancel(session::close);
                });
    }

    private Mono<Document> counterRead(ReactiveMongoOperations template) {
        Query counter = new Query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID)).withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary());
        return template.findOne(counter, Document.class, dcbPositionCollectionName);
    }

    // One causally consistent session for one replay attempt. The live start is the operation time of a majority read of
    // the position counter on the primary, plus one increment, and every replay read is a majority read in the same
    // session, so each of them sees every write that was majority-committed by then. The read concern is set after the
    // configured query options, so they can't lower it, and a read preference they set is kept for the replay reads.
    private final class ReactorCatchupReadScope implements CatchupReadScope, DcbCatchupReadScope {
        private final ClientSession session;
        private final ReactiveMongoOperations template;
        private final @Nullable String liveStart;

        private ReactorCatchupReadScope(ClientSession session, ReactiveMongoOperations template, @Nullable String liveStart) {
            this.session = session;
            this.template = template;
            this.liveStart = liveStart;
        }

        private Query majority(Query query) {
            return withoutPartialResults(queryOptions.apply(query)).withReadConcern(ReadConcern.MAJORITY);
        }

        @Override
        public @Nullable String liveStart() {
            return liveStart;
        }

        @Override
        public Mono<Long> currentPosition() {
            if (!writesPosition()) {
                return Mono.error(positionError());
            }
            return counterRead(template)
                    .map(document -> ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue())
                    .defaultIfEmpty(0L);
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            requireNonNull(filter, "Filter cannot be null");
            requireNonNull(range, "Range cannot be null");
            if (!writesPosition()) {
                return Flux.error(positionError());
            }
            return ReactorMongoEventStore.this.readInPositionOrder(filter, range, currentPosition(), template, this::majority);
        }

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            requireNonNull(criteria, "Criteria cannot be null");
            return Mono.defer(() -> {
                org.occurrent.eventstore.api.dcb.internal.DcbCatchupReadScope.requirePositionRange(options);
                return readWithoutMarkerVersions(criteria, options, consistencyToken(criteria, template), currentPosition(), template, this::majority, false)
                        .map(DcbTokenProvenance::replayOnly);
            });
        }

        @Override
        public Mono<Void> close() {
            return Mono.fromRunnable(session::close);
        }
    }

    private static boolean isTransientTransactionError(Throwable throwable) {
        Throwable cause = throwable;
        for (int hops = 0; cause != null && hops < 64; cause = cause.getCause(), hops++) {
            if (cause instanceof MongoException mongoException && mongoException.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDuplicateKeyError(Throwable throwable) {
        // A DuplicateCloudEventException is a genuine business error (an event whose id and source already exist), not
        // the cold-start marker or position race and not a partition stream-version collision, and the driver
        // duplicate-key exception is its cause, so stop and do not retry once it appears in the chain.
        Throwable cause = throwable;
        for (int hops = 0; cause != null && hops < 64; cause = cause.getCause(), hops++) {
            if (cause instanceof DuplicateCloudEventException) {
                return false;
            }
            if (cause instanceof MongoBulkWriteException bulkWriteException) {
                boolean duplicate = bulkWriteException.getWriteErrors().stream()
                        .anyMatch(writeError -> ErrorCategory.fromErrorCode(writeError.getCode()) == ErrorCategory.DUPLICATE_KEY);
                if (duplicate) {
                    return true;
                }
            } else if (cause instanceof MongoException mongoException && mongoException.getCode() == 11000) {
                return true;
            } else if (cause instanceof DuplicateKeyException) {
                return true;
            }
        }
        return false;
    }

    @Nullable
    private static MongoException findMongoException(Throwable throwable) {
        Throwable cause = throwable;
        for (int hops = 0; cause != null && hops < 64; cause = cause.getCause(), hops++) {
            if (cause instanceof MongoException mongoException) {
                return mongoException;
            }
        }
        return null;
    }

    private static Query toDcbMongoQuery(DcbCriteria criteria, long afterPosition, long upperSequencePosition) {
        return toDcbMongoQuery(criteria, afterPosition, upperSequencePosition, null);
    }

    // itemRestriction narrows each item's criteria, so a read after marker versions selects every item by its own mv element
    private static Query toDcbMongoQuery(DcbCriteria criteria, long afterPosition, long upperSequencePosition, @Nullable Function<DcbCriterion, Criteria> itemRestriction) {
        Criteria positionCriteria = where(OccurrentCloudEventExtension.POSITION).gt(afterPosition).lte(upperSequencePosition);
        Criteria dcbEventCriteria = where(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD).exists(true);
        if (criteria instanceof DcbCriteria.MatchAll) {
            return new Query(new Criteria().andOperator(positionCriteria, dcbEventCriteria));
        }
        List<Criteria> itemCriteria = DcbMarkerModel.dcbQueryItems(criteria).stream()
                .map(item -> itemRestriction == null ? toCriteria(item) : new Criteria().andOperator(toCriteria(item), itemRestriction.apply(item)))
                .toList();
        return new Query(new Criteria().andOperator(positionCriteria, dcbEventCriteria, new Criteria().orOperator(itemCriteria)));
    }

    private static Criteria toCriteria(DcbCriterion item) {
        List<Criteria> criteria = new ArrayList<>();
        if (!item.types().isEmpty()) {
            criteria.add(where("type").in(item.types()));
        }
        if (!item.excludedTypes().isEmpty()) {
            criteria.add(where("type").nin(item.excludedTypes()));
        }
        if (!item.tags().isEmpty()) {
            criteria.add(where(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD).all(item.tags().stream().map(Tag::canonical).toList()));
        }
        return new Criteria().andOperator(criteria);
    }

    private Mono<EventStreamImpl> readEventStream(String streamId, @Nullable StreamReadFilter streamReadFilter, int skip, int limit) {
        if (skip < 0) {
            return Mono.error(new IllegalArgumentException("skip cannot be negative"));
        }
        return currentStreamVersion(streamId)
                .flatMap(currentStreamVersion -> {
                    // Uses "lte" currentStreamVersion instead of a transaction on read, so an event another thread
                    // inserts after currentStreamVersion is read does not matter. "skip" is folded into the version
                    // bound here, before the filter narrows the query, so it keeps counting stream positions
                    // instead of filtered documents.
                    Query query = streamIdAndStreamVersionBetween(streamId, skip, currentStreamVersion);
                    if (streamReadFilter != null) {
                        StreamReadFilterValidator.validate(streamReadFilter);
                        Filter mapped = StreamReadFilterToFilterMapper.map(streamReadFilter);
                        Criteria criteria = FilterConverter.convertFilterToCriteria(null, timeRepresentation, mapped);
                        query.addCriteria(criteria);
                    }
                    Flux<Document> cloudEventDocuments = readCloudEvents(readOptions.apply(query), 0, limit, SortBy.streamVersion(ASCENDING));
                    return Mono.just(new EventStreamImpl(streamId, currentStreamVersion, cloudEventDocuments));
                })
                .switchIfEmpty(Mono.fromSupplier(() -> new EventStreamImpl(streamId, 0, Flux.empty())));
    }

    private Flux<Document> readCloudEvents(Query query, int skip, int limit, SortBy sortBy) {
        if (isSkipOrLimitDefined(skip, limit)) {
            query.skip(skip).limit(limit);
        }

        Sort sort = convertToSpringSort(sortBy);
        return mongoTemplate.find(query.with(sort), Document.class, eventStoreCollectionName);
    }

    private Mono<Long> currentStreamVersion(String streamId) {
        Query query = readOptions.apply(streamIdEqualTo(streamId));
        query.fields().include(STREAM_VERSION);
        return mongoTemplate.findOne(queryOptions.apply(query.with(Sort.by(DESC, STREAM_VERSION)).limit(1)), Document.class, eventStoreCollectionName)
                .map(documentWithLatestStreamVersion -> documentWithLatestStreamVersion.getLong(STREAM_VERSION))
                .switchIfEmpty(Mono.just(0L));
    }

    private Mono<Document> latestEventOfStream(String streamId) {
        Query query = readOptions.apply(streamIdEqualTo(streamId));
        query.fields().include(STREAM_VERSION, OccurrentCloudEventExtension.POSITION);
        return mongoTemplate.findOne(queryOptions.apply(query.with(Sort.by(DESC, STREAM_VERSION)).limit(1)), Document.class, eventStoreCollectionName);
    }

    // Absent on an event written before the store wrote positions
    private static @Nullable Long positionOf(Document document) {
        Object position = document.get(OccurrentCloudEventExtension.POSITION);
        if (position instanceof Number number) {
            return number.longValue();
        }
        return position instanceof String string ? Long.parseLong(string) : null;
    }

    // replaceInPlace reserves again inside the transaction, otherwise the attempt fails so its retry reserves a new block
    private static Mono<Long> positionsAbove(@Nullable Long latestPosition, long reservedPosition, boolean replaceInPlace, Mono<Long> reserve) {
        if (latestPosition == null || reservedPosition > latestPosition) {
            return Mono.just(reservedPosition);
        }
        if (!replaceInPlace) {
            return Mono.error(new ReservedPositionsBelowStreamException());
        }
        return reserve.flatMap(next -> positionsAbove(latestPosition, next, true, reserve));
    }

    // Signalled inside the transaction, so it aborts and the write retries with a new block
    private static final class ReservedPositionsBelowStreamException extends RuntimeException {
        ReservedPositionsBelowStreamException() {
            super("The reserved positions are below the latest event of the stream", null, false, false);
        }
    }

    private Flux<Document> insertAll(String streamId, long streamVersion, WriteCondition writeCondition, Collection<Document> documents) {
        return mongoTemplate.insert(documents, eventStoreCollectionName)
                .onErrorMap(DuplicateKeyException.class, Throwable::getCause)
                .onErrorMap(DataIntegrityViolationException.class, Throwable::getCause)
                .onErrorMap(MongoException.class, e -> MongoExceptionTranslator.translateException(new WriteContext(streamId, streamVersion, writeCondition), e))
                .onErrorMap(UncategorizedMongoDbException.class, e -> {
                    if (e.getCause() instanceof MongoException) {
                        return MongoExceptionTranslator.translateException(new WriteContext(streamId, streamVersion, writeCondition), (MongoException) e.getCause());
                    } else {
                        return e;
                    }
                });
    }

    private static boolean isFulfilled(long streamVersion, WriteCondition writeCondition) {
        if (writeCondition.isAnyStreamVersion()) {
            return true;
        }

        if (!(writeCondition instanceof WriteCondition.StreamVersionWriteCondition c)) {
            throw new IllegalArgumentException("Invalid " + WriteCondition.class.getSimpleName() + ": " + writeCondition);
        }

        return LongConditionEvaluator.evaluate(c.condition(), streamVersion);
    }

    // Decide at startup whether this store writes stream position. An explicit choice (withStreamPosition() or
    // withoutStreamPosition()) and DCB are honored as-is. When position is only on by default, turn it off if the
    // collection already holds events without a position, so upgrading an existing store does not build the position
    // index over the whole collection at startup. The constructor already blocks, so the probe blocks too.
    //
    // Turning position off here means writesPosition() is false, so the un-backfilled checks never run, and the damage
    // check runs only under requireRepairedEvents, where a damaged event fails startup instead of being warned about.
    // Without that setting this warning is the only one the operator sees. An event whose position updateEvent dropped
    // is enough to reach it, so the shared message includes the repair caveat rather than naming the backfill alone.
    private static boolean resolveStreamPositionEnabled(EventStoreConfig config, String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        if (!config.streamPositionEnabled) {
            return false;
        }
        if (config.eventStoreCapabilities.contains(DCB) || config.streamPositionExplicitlyEnabled) {
            return true;
        }
        if (hasPreExistingUnpositionedEvents(eventStoreCollectionName, mongoTemplate)) {
            LOGGER.warn(PositionBackfillValidator.positionDisabledByUnpositionedEventsMessage(eventStoreCollectionName));
            return false;
        }
        return true;
    }

    // A cheap probe for an existing un-backfilled store. Backfill assigns positions in _id order, oldest first, so if
    // the oldest event has no position the collection predates position and has not been backfilled. Sort by _id, which
    // is always indexed, so the probe does not need the position index.
    private static boolean hasPreExistingUnpositionedEvents(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        Boolean exists = mongoTemplate.collectionExists(eventStoreCollectionName).block();
        if (exists == null || !exists) {
            return false;
        }
        Query oldest = new Query().with(Sort.by(Sort.Direction.ASC, ID)).limit(1);
        oldest.fields().include(OccurrentCloudEventExtension.POSITION);
        Document oldestEvent = mongoTemplate.findOne(oldest, Document.class, eventStoreCollectionName).block();
        return oldestEvent != null && !oldestEvent.containsKey(OccurrentCloudEventExtension.POSITION);
    }

    private Mono<Void> initializeEventStore(String eventStoreCollectionName, String dcbPositionCollectionName, String dcbCheckpointCollectionName, Set<EventStoreCapability> eventStoreCapabilities, ReactiveMongoTemplate mongoTemplate) {
        boolean dcbEnabled = eventStoreCapabilities.contains(DCB);
        boolean writesPosition = writesPosition();

        // The CloudEvent spec requires id + source to be unique.
        Mono<Void> chain = createCollection(eventStoreCollectionName, mongoTemplate)
                .then(createIndex(eventStoreCollectionName, mongoTemplate, Indexes.compoundIndex(Indexes.ascending("id"), Indexes.ascending("source")), new IndexOptions().unique(true)))
                .then();

        // streamId + streamVersion uniqueness is a stream-mode invariant, but the DCB append path also looks up
        // the current stream version per partition, so it needs the same compound index to avoid a collection
        // scan. The index stays unique for DCB too, since DCB-only writes assign sequential per-partition stream
        // versions. The only collision is two disjoint DCB boundaries hashing to the same partition stream, which
        // the DCB append path treats as a retryable transient rather than a duplicate error. One identical unique
        // index for STREAM and DCB also means no capability combination or upgrade ever hits an IndexOptionsConflict.
        if (eventStoreCapabilities.contains(STREAM) || dcbEnabled) {
            chain = chain.then(createStreamVersionIndex(eventStoreCollectionName, mongoTemplate, new IndexOptions().unique(true))).then();
        }

        // The position counter collection and index are shared by DCB and by STREAM when position is enabled. The
        // index is sparse because events without a position (opt-out or not-yet-backfilled) carry no position field.
        if (writesPosition) {
            chain = chain
                    .then(createCollection(dcbPositionCollectionName, mongoTemplate))
                    .then(createIndex(eventStoreCollectionName, mongoTemplate, Indexes.ascending(OccurrentCloudEventExtension.POSITION), new IndexOptions().unique(true).sparse(true)))
                    .then();
        }

        if (dcbEnabled && eventStoreCapabilities.contains(STREAM)) {
            // Only DCB events have dcbTags, so with stream events in the collection this index narrows a match-all
            // DcbCriteria to the DCB events. (dcbTags, position) also holds every stream event with a position. On a
            // DCB-only store whose collection holds only DCB events, this index holds the same events as the position
            // index, so it narrows nothing.
            chain = chain.then(createIndex(eventStoreCollectionName, mongoTemplate, Indexes.ascending(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD), new IndexOptions().sparse(true))).then();
        }

        if (dcbEnabled) {
            chain = chain
                    .then(createCollection(dcbCheckpointCollectionName, mongoTemplate))
                    // A type-only DcbCriteria has no tags to hit the dcbTags index with, so it falls back to the
                    // position index with type checked as a residual FETCH filter, examining every DCB event in the
                    // position range. A (type, position) compound index lets the planner satisfy the type equality
                    // and position sort directly from the index, so keysExamined tracks nReturned instead of the
                    // full position range. Evidence: explain("executionStats") on a 50k/50 skewed dataset showed
                    // docsExamined=50050 for nReturned=50 without this index.
                    .then(createIndex(eventStoreCollectionName, mongoTemplate, Indexes.compoundIndex(Indexes.ascending("type"), Indexes.ascending(OccurrentCloudEventExtension.POSITION)), new IndexOptions().sparse(true)))
                    // The multikey dcbTags index alone cannot provide the position sort order, so a tag boundary read
                    // falls back to an in-memory (or, on MongoDB 6.0+, disk-spilling) SORT after fetching every
                    // matching document. A (dcbTags, position) compound index lets the planner read matches in
                    // position order directly instead. Evidence: explain("executionStats") on a 5,000-of-305,000
                    // skewed dataset (a plausible popular-tag boundary) showed a winning SORT stage over the dcbTags
                    // index without this compound index.
                    .then(createIndex(eventStoreCollectionName, mongoTemplate, Indexes.compoundIndex(Indexes.ascending(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD), Indexes.ascending(OccurrentCloudEventExtension.POSITION)), new IndexOptions().sparse(true)))
                    // A read after marker versions selects events by one mv element per criteria item (ADR 148), and so does the check of a conditional append (ADR 149).
                    .then(createIndex(eventStoreCollectionName, mongoTemplate, DcbMarkerVersionsDocuments.markerVersionsIndex(), new IndexOptions().sparse(true)))
                    .then();
        }

        if (dcbEnabled && !eventStoreCapabilities.contains(STREAM)) {
            chain = chain.then(warnOnPositionedStreamEventsWithoutDcbTagsIndex(eventStoreCollectionName, mongoTemplate));
        }

        // Damage check first. The unpositioned check errors when requireBackfilledPosition is set, and an event
        // whose position updateEvent dropped has no position field either, so it would fail startup naming the
        // position backfill, and backfilling such an event assigns a wrong position for good.
        // requireRepairedEvents runs the damage check on a store that writes no position too, since the two ways
        // that happens are withoutStreamPosition() and the resolver turning position off over unpositioned history,
        // and an operator who asked to be refused meant both.
        if (writesPosition || requireRepairedEvents) {
            chain = chain.then(warnOrFailOnEventsDamagedByUpdateEvent(eventStoreCollectionName, mongoTemplate));
        }
        if (writesPosition) {
            chain = chain.then(warnIfUnpositionedEventsExist(eventStoreCollectionName, mongoTemplate));
        }

        // SessionSynchronization must be ALWAYS for TransactionTemplate to work with MongoTemplate. See
        // https://docs.spring.io/spring-data/mongodb/docs/current/reference/html/#mongo.transactions.transaction-template
        mongoTemplate.setSessionSynchronization(ALWAYS);

        return chain;
    }

    // Runs after the (dcbTags, position) index exists, since the lookup is hinted on it. A failed check only logs.
    // The indexes are listed only when a stream event exists, so a collection without one needs no listIndexes privilege.
    private static Mono<Void> warnOnPositionedStreamEventsWithoutDcbTagsIndex(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        return mongoTemplate.getCollection(eventStoreCollectionName)
                .flatMap(collection -> Mono.from(collection.find(DcbTagsIndexCheck.positionedStreamEvent())
                                .hint(DcbTagsIndexCheck.hint())
                                .min(DcbTagsIndexCheck.min())
                                .max(DcbTagsIndexCheck.max())
                                .limit(1)
                                .projection(Projections.include(ID))
                                .first())
                        .flatMap(positionedStreamEvent -> Flux.from(collection.listIndexes()).collectList())
                        .flatMap(indexes -> Mono.justOrEmpty(DcbTagsIndexCheck.warningFor(eventStoreCollectionName, indexes))))
                .doOnNext(LOGGER::warn)
                .then()
                .onErrorResume(RuntimeException.class, e -> {
                    LOGGER.warn(DcbTagsIndexCheck.checkFailedMessage(eventStoreCollectionName), e);
                    return Mono.empty();
                });
    }

    // Startup guard: when this store writes position but the event collection already has events without one, those
    // events are invisible to position-based catch-up. Warns, or fails when configured, so nobody silently runs with
    // un-backfilled history.
    private Mono<Void> warnIfUnpositionedEventsExist(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        Query unpositionedQuery = new Query(where(OccurrentCloudEventExtension.POSITION).exists(false));
        return mongoTemplate.exists(new Query(), eventStoreCollectionName).flatMap(collectionNonEmpty -> {
            if (!collectionNonEmpty) {
                return Mono.empty();
            }
            return mongoTemplate.exists(unpositionedQuery, eventStoreCollectionName).flatMap(hasUnpositionedEvents -> {
                if (!hasUnpositionedEvents) {
                    return Mono.empty();
                }
                if (requireBackfilledPosition) {
                    return Mono.error(PositionBackfillValidator.unpositionedEventsExist(eventStoreCollectionName));
                }
                LOGGER.warn(PositionBackfillValidator.unpositionedEventsMessage(eventStoreCollectionName));
                return Mono.empty();
            });
        });
    }

    // Warns, or errors when requireRepairedEvents is set, when the collection holds events whose position or tag
    // index is wrong. The warning looks for a string position only, what updateEvent wrote before 0.34.0, which reads no
    // index keys on a store that was never damaged. requireRepairedEvents refuses every event whose position is not a
    // positive integer, every event whose tag fields are not what an append writes, a counter no writer would
    // store and a position above the counter, a missing one counting as zero, at the cost of a collection scan.
    private Mono<Void> warnOrFailOnEventsDamagedByUpdateEvent(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        Bson damaged = requireRepairedEvents ? UpdateEventDamage.wrongPositionOrTagIndex() : UpdateEventDamage.positionStoredAsString();
        return readCheckedPositionCounter(eventStoreCollectionName, mongoTemplate, ReadConcern.MAJORITY)
                .flatMap(majorityPosition -> readCheckedPositionCounter(eventStoreCollectionName, mongoTemplate, ReadConcern.LOCAL)
                        .flatMap(localPosition -> {
                            if (localPosition < majorityPosition) {
                                return Mono.error(new IllegalStateException("The local position counter of the event collection '" + eventStoreCollectionName + "'"
                                        + " (" + localPosition + ") is below the counter read at majority (" + majorityPosition + ")."
                                        + " Follow the position counter section of doc/runbooks/update-event-repair.md."));
                            }
                            return Mono.empty();
                        }))
                .then(warnOrFailOnDamagedEvents(eventStoreCollectionName, mongoTemplate, damaged));
    }

    private Mono<Void> warnOrFailOnDamagedEvents(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate, Bson damaged) {
        return mongoTemplate.execute(eventStoreCollectionName, collection ->
                        collection.find(damaged).limit(1).projection(Projections.include(ID)).first()).hasElements()
                .flatMap(hasDamagedEvents -> {
            if (!hasDamagedEvents) {
                return Mono.<Void>empty();
            }
            if (requireRepairedEvents) {
                return Mono.<Void>error(UpdateEventRepairValidator.damagedEventsExist(eventStoreCollectionName));
            }
            LOGGER.warn(UpdateEventRepairValidator.damagedEventsMessage(eventStoreCollectionName));
            return Mono.<Void>empty();
        });
    }

    // Writers reserve a position before inserting the event, so read the highest position first.
    private Mono<Long> readCheckedPositionCounter(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate, ReadConcern readConcern) {
        // A numeric array element can match the number filter and sort above a scalar position.
        Bson scalarPositions = Filters.and(UpdateEventDamage.positionIsANumber(),
                Filters.not(Filters.type(OccurrentCloudEventExtension.POSITION, BsonType.ARRAY)));
        Query counterQuery = Query.query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID))
                .withReadConcern(readConcern).withReadPreference(ReadPreference.primary());
        return mongoTemplate.execute(eventStoreCollectionName, collection ->
                        collection.withReadConcern(readConcern).withReadPreference(ReadPreference.primary())
                                .find(scalarPositions)
                                .sort(com.mongodb.client.model.Sorts.descending(OccurrentCloudEventExtension.POSITION))
                                .limit(1)
                                .projection(Projections.include(OccurrentCloudEventExtension.POSITION))
                                .first())
                .next()
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .zipWhen(ignored -> highestStringPosition(eventStoreCollectionName, mongoTemplate, readConcern))
                .flatMap(highestPositions -> mongoTemplate.findOne(counterQuery, Document.class, dcbPositionCollectionName)
                        .map(Optional::of)
                        .defaultIfEmpty(Optional.empty())
                        .map(counter -> {
                            Document counterDocument = counter.orElse(null);
                            if (!requireRepairedEvents && UpdateEventDamage.negativeCounter(counterDocument)) {
                                throw UpdateEventRepairValidator.negativeCounter(eventStoreCollectionName);
                            }
                            // Positive infinity and numbers too large for a double exceed every valid counter.
                            Document highestPositioned = highestPositions.getT1().orElse(null);
                            Object position = highestPositioned == null ? null : highestPositioned.get(OccurrentCloudEventExtension.POSITION);
                            Long counterValue = counterDocument == null ? Long.valueOf(0)
                                    : UpdateEventDamage.counterValue(counterDocument.get(DcbMarkerModel.COUNTER_POSITION));
                            if (counterValue == null || (position instanceof Number number && number.doubleValue() == Double.POSITIVE_INFINITY)
                                    || UpdateEventDamage.wrongCounter(highestPositioned, counterDocument)
                                    || highestPositions.getT2().compareTo(BigInteger.valueOf(counterValue)) > 0) {
                                throw requireRepairedEvents
                                        ? UpdateEventRepairValidator.damagedEventsExist(eventStoreCollectionName)
                                        : UpdateEventRepairValidator.counterBehindEvents(eventStoreCollectionName);
                            }
                            return counterValue;
                        }));
    }

    // The position index finds the strings. Parse them as integers because the index orders them as text.
    private static Mono<BigInteger> highestStringPosition(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate,
                                                          ReadConcern readConcern) {
        return mongoTemplate.execute(eventStoreCollectionName, collection ->
                        collection.withReadConcern(readConcern).withReadPreference(ReadPreference.primary())
                                .find(UpdateEventDamage.positionStoredAsString())
                                .projection(Projections.include(OccurrentCloudEventExtension.POSITION)))
                .reduce(BigInteger.ZERO, (highest, event) -> {
                    if (event.get(OccurrentCloudEventExtension.POSITION) instanceof String position) {
                        try {
                            return highest.max(new BigInteger(position));
                        } catch (NumberFormatException ignored) {
                            // The damaged-event check handles strings that hold no integer position.
                        }
                    }
                    return highest;
                });
    }

    private static Mono<String> createIndex(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate, Bson index, IndexOptions indexOptions) {
        return mongoTemplate.getCollection(eventStoreCollectionName).flatMap(collection -> Mono.from(collection.createIndex(index, indexOptions)));
    }

    // The streamid+streamversion index already exists with options that clash with the unique one Occurrent needs
    // (older MongoDB reports this as error 85, 7.0+ as 86). Occurrent never replaces an index, so fail rather than
    // run without the uniqueness that stream and DCB writes depend on.
    private static Mono<String> createStreamVersionIndex(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate, IndexOptions indexOptions) {
        Bson index = Indexes.compoundIndex(Indexes.ascending(STREAM_ID), Indexes.ascending(STREAM_VERSION));
        return createIndex(eventStoreCollectionName, mongoTemplate, index, indexOptions)
                .onErrorResume(MongoCommandException.class, e -> {
                    if (e.getErrorCode() == 85 || e.getErrorCode() == 86) {
                        return Mono.error(new IllegalStateException("The '" + STREAM_ID + "_1_" + STREAM_VERSION + "_1' index already exists with options incompatible with the unique index Occurrent requires. Occurrent does not drop or replace existing indexes automatically, so running with the existing index would silently lose the uniqueness guarantee that stream and DCB writes rely on. Drop and recreate the index as unique out-of-band, then restart.", e));
                    }
                    return Mono.error(e);
                });
    }

    private static Mono<MongoCollection<Document>> createCollection(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        return mongoTemplate.collectionExists(eventStoreCollectionName).flatMap(exists -> exists ? Mono.empty() : mongoTemplate.createCollection(eventStoreCollectionName));
    }

    private static Mono<EventStream<CloudEvent>> convertToCloudEvent(TimeRepresentation timeRepresentation, Mono<EventStreamImpl> eventStream) {
        return eventStream.map(es -> es.map(document -> convertToCloudEvent(timeRepresentation, document)));
    }

    private static CloudEvent convertToCloudEvent(TimeRepresentation timeRepresentation, Document document) {
        // Use the DCB-aware mapper so DCB storage fields (dcbTags, position) are not leaked as CloudEvent extensions
        // when reading a collection a DCB store also writes to. A no-op for plain stream events.
        return DcbDocumentMapper.toCloudEvent(timeRepresentation, document);
    }

    private static boolean isSkipOrLimitDefined(int skip, int limit) {
        return skip != 0 || limit != Integer.MAX_VALUE;
    }

    @Override
    public Mono<Void> deleteEventStream(String streamId) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(streamId, "Stream id cannot be null");

        return mongoTemplate.remove(streamIdEqualTo(streamId), eventStoreCollectionName).then();
    }

    @Override
    public Mono<Void> deleteEvent(String cloudEventId, URI cloudEventSource) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(cloudEventId, "Cloud event id cannot be null");
        requireNonNull(cloudEventSource, "Cloud event source cannot be null");

        return mongoTemplate.remove(Query.query(where("id").is(cloudEventId).and("source").is(cloudEventSource)), eventStoreCollectionName).then();
    }

    @Override
    public Mono<Void> delete(Filter filter) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(filter, "Filter cannot be null");
        final Query query = FilterConverter.convertFilterToQuery(timeRepresentation, filter);
        return mongoTemplate.remove(query, eventStoreCollectionName).then();
    }

    @Override
    public Mono<CloudEvent> updateEvent(String cloudEventId, URI cloudEventSource, Function<CloudEvent, CloudEvent> updateFunction) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        Function<Function<CloudEvent, CloudEvent>, Mono<CloudEvent>> logic = (fn) -> {
            Query cloudEventQuery = cloudEventIdIs(cloudEventId, cloudEventSource);
            return mongoTemplate.findOne(cloudEventQuery, Document.class, eventStoreCollectionName)
                    .flatMap(document -> {
                        CloudEvent currentCloudEvent = convertToCloudEvent(timeRepresentation, document);
                        CloudEvent updatedCloudEvent = fn.apply(currentCloudEvent);
                        final Mono<CloudEvent> result;
                        if (updatedCloudEvent == null) {
                            result = Mono.error(UpdateEventFunctionValidator.updateFunctionReturnedNull());
                        } else {
                            CloudEvent streamIdentityPreservedCloudEvent = OccurrentCloudEventExtension.preserveStreamIdentity(currentCloudEvent, updatedCloudEvent);
                            CloudEvent appendIdPreservedCloudEvent = OccurrentCloudEventExtension.preserveAppendId(currentCloudEvent, streamIdentityPreservedCloudEvent);
                            CloudEvent positionPreservedCloudEvent = OccurrentCloudEventExtension.preservePosition(currentCloudEvent, appendIdPreservedCloudEvent);
                            CloudEvent preservedUpdatedCloudEvent = DcbCloudEvents.preserveTags(currentCloudEvent, positionPreservedCloudEvent);
                            if (!Objects.equals(preservedUpdatedCloudEvent, currentCloudEvent)) {
                                String streamId = OccurrentExtensionGetter.getStreamId(currentCloudEvent);
                                long streamVersion = OccurrentExtensionGetter.getStreamVersion(currentCloudEvent);
                                Document updatedDocument = OccurrentCloudEventMongoDocumentMapper.convertToDocument(timeRepresentation, streamId, streamVersion, preservedUpdatedCloudEvent);
                                DcbDocumentMapper.preservePositionAndDcbTags(currentCloudEvent, updatedDocument);
                                DcbDocumentMapper.preserveMarkerVersions(document, updatedDocument);
                                updatedDocument.put(ID, document.get(ID)); // Insert the Mongo ObjectID
                                result = mongoTemplate.findAndReplace(cloudEventQuery, updatedDocument, eventStoreCollectionName).thenReturn(preservedUpdatedCloudEvent);
                            } else {
                                result = Mono.just(preservedUpdatedCloudEvent);
                            }
                        }
                        return result;
                    });
        };

        return transactionalOperator.transactional(logic.apply(updateFunction));
    }

    @Override
    public Flux<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Flux.error(capabilityError(STREAM));
        }
        requireNonNull(filter, "Filter cannot be null");
        final Query query = queryOptions.apply(FilterConverter.convertFilterToQuery(timeRepresentation, filter));
        return readCloudEvents(query, skip, limit, sortBy)
                .map(document -> convertToCloudEvent(timeRepresentation, document));
    }

    @Override
    public Mono<Long> count(Filter filter) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(filter, "Filter cannot be null");
        if (filter instanceof Filter.All) {
            return mongoTemplate.createMono(eventStoreCollectionName, MongoCollection::estimatedDocumentCount);
        } else {
            final Query query = queryOptions.apply(FilterConverter.convertFilterToQuery(timeRepresentation, filter));
            return mongoTemplate.count(query, eventStoreCollectionName);
        }
    }

    @Override
    public Mono<Boolean> exists(Filter filter) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(filter, "Filter cannot be null");
        if (filter instanceof Filter.All) {
            return count().map(cnt -> cnt > 0);
        } else {
            final Query query = queryOptions.apply(FilterConverter.convertFilterToQuery(timeRepresentation, filter));
            return mongoTemplate.exists(query, eventStoreCollectionName);
        }
    }

    @NullUnmarked
    private static class EventStreamImpl implements EventStream<Document> {
        private String id;
        private long version;
        private Flux<Document> events;

        @SuppressWarnings("unused")
        EventStreamImpl() {
        }

        EventStreamImpl(String id, long version, Flux<Document> events) {
            this.id = id;
            this.version = version;
            this.events = events;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public long version() {
            return version;
        }

        @Override
        public Flux<Document> events() {
            return events;
        }
    }

    private static Query streamIdEqualTo(String streamId) {
        return Query.query(streamIdEqualToCriteria(streamId));
    }

    private static Criteria streamIdEqualToCriteria(String streamId) {
        return where(STREAM_ID).is(streamId);
    }

    // "afterVersion" is exclusive, matching ExecuteOptions.fromStreamVersion and the "skip N stream positions"
    // reading of EventStore.read's skip parameter, so a skip of 0 keeps every event and a skip of N drops the
    // first N regardless of whether a StreamReadFilter narrows the result further.
    private static Query streamIdAndStreamVersionBetween(String streamId, long afterVersion, long uptoAndIncludingVersion) {
        return Query.query(streamIdEqualToCriteria(streamId).and(STREAM_VERSION).gt(afterVersion).lte(uptoAndIncludingVersion));
    }

    private static Query cloudEventIdIs(String cloudEventId, URI cloudEventSource) {
        return Query.query(where("id").is(cloudEventId).and("source").is(cloudEventSource));
    }

    private static Mono<Long> validateWriteCondition(String streamId, WriteCondition writeCondition, Long currentStreamVersion) {
        final Mono<Long> result;
        if (isFulfilled(currentStreamVersion, writeCondition)) {
            result = Mono.just(currentStreamVersion);
        } else {
            result = Mono.error(new WriteConditionNotFulfilledException(streamId, currentStreamVersion, writeCondition));
        }
        return result;
    }

    // Stamps the positions reserved outside the transaction (see write(...)) onto each stream document, so stream and
    // DCB events share one sequence. A no-op when the store does not write position or there is nothing to stamp.
    private List<Document> stampStreamPositions(List<Document> documents, long firstReservedPosition) {
        if (documents.isEmpty() || !writesPosition()) {
            return documents;
        }
        long position = firstReservedPosition;
        for (Document document : documents) {
            PositionDocumentMapper.addPosition(document, position++);
        }
        return documents;
    }

    // Stamps the append id minted for this call (see write(...)) onto every document it persists. A no-op when the
    // call persisted nothing, since an empty append reports no append id (ADR 132, decision 4).
    private static List<Document> stampAppendId(List<Document> documents, Optional<AppendId> appendId) {
        if (documents.isEmpty() || appendId.isEmpty()) {
            return documents;
        }
        String appendIdValue = appendId.get().toString();
        for (Document document : documents) {
            document.put(OccurrentCloudEventExtension.APPEND_ID, appendIdValue);
        }
        return documents;
    }

    private Flux<Document> convertEventsToMongoDocuments(String streamId, Flux<CloudEvent> events, Long currentStreamVersion) {
        return infiniteFluxFrom(currentStreamVersion)
                .zipWith(events)
                .map(streamVersionAndEvent -> {
                    long streamVersion = streamVersionAndEvent.getT1();
                    CloudEvent event = streamVersionAndEvent.getT2();
                    return OccurrentCloudEventMongoDocumentMapper.convertToDocument(timeRepresentation, streamId, streamVersion, event);
                });
    }

    private static Flux<Long> infiniteFluxFrom(Long currentStreamVersion) {
        return Flux.generate(() -> currentStreamVersion, (version, sink) -> {
            long nextVersion = version + 1L;
            sink.next(nextVersion);
            return nextVersion;
        });
    }
}
