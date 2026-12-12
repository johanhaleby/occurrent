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
import com.mongodb.MongoNamespace;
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
import com.mongodb.client.model.Updates;
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.reactivestreams.client.FindPublisher;
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.conversions.Bson;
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
import org.occurrent.eventstore.api.dcb.reactor.DcbSynchronousDispatchTransaction;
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
import org.occurrent.mongodb.spring.filterqueryconversion.internal.DriverFind;
import org.occurrent.mongodb.spring.filterqueryconversion.internal.FilterConverter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Sort;
import org.springframework.data.mapping.MappingException;
import org.springframework.data.mongodb.ReactiveMongoDatabaseUtils;
import org.springframework.data.mongodb.UncategorizedMongoDbException;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.convert.QueryMapper;
import org.springframework.data.mongodb.core.mapping.event.AfterConvertEvent;
import org.springframework.data.mongodb.core.mapping.event.AfterLoadEvent;
import org.springframework.data.mongodb.core.mapping.event.MongoMappingEvent;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.transaction.NoTransactionException;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import reactor.util.retry.RetryBackoffSpec;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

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
 * A DCB read that asks for marker versions runs in a read-only snapshot transaction of its own, on a session from the
 * template's {@link org.springframework.data.mongodb.ReactiveMongoDatabaseFactory}, bounded by
 * {@link EventStoreConfig.Builder#markerVersionsCommitTimeout(Duration)}. Inside a reactive transaction the subscriber
 * context carries it reports no marker versions, since that transaction's writes may still abort, and a read after
 * marker versions is refused. {@link org.occurrent.eventstore.api.dcb.DcbReadOptions} can say the read is the first
 * operation of the transaction. The store then reads the versions in that transaction on a replica set, and in a
 * read-only snapshot transaction of its own anywhere else. It can also say the caller confirms an append before
 * saving. With synchronization active, no transaction and no session bound, a DCB read, {@code exists} and
 * {@code count} run in a session of the store's own and bind nothing, with or without that mark. With synchronization
 * active and a session already bound, a read with that mark reports no versions. So does a read without it once a store on the same database factory has written in that
 * session, and a read after marker versions is refused there. Without such a write in the bound session, a read
 * without the mark reads in a snapshot transaction of its own. That rests on nothing else writing event or marker
 * documents through the template in that session. The store answers {@link DcbAppendConfirmation} with a majority read
 * on the primary, in a session of its own. On a template from {@link ReactiveMongoTemplate#withSession(ClientSession)}
 * whose synchronization is {@code NEVER}, a stream {@code write} joins a transaction started on that session. The
 * position reservation and the counter read of {@code readInPositionOrder} run in a session of the store's own, and a
 * DCB append never joins that transaction. Such a store isn't supported for DCB snapshot deciders.
 */
@NullMarked
public class ReactorMongoEventStore implements EventStore, EventStoreOperations, EventStoreQueries, ReadEventStreamWithFilter, DcbEventStore, PositionOrderedReader, DcbAppendConfirmation, CatchupReads, DcbCatchupReads, DcbSynchronousDispatchTransaction {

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

    private static final Retry COLD_START_COUNTER_RETRY = Retry.fixedDelay(5, Duration.ofMillis(20))
            .filter(ReactorMongoEventStore::isDuplicateKeyError);

    // An "any stream version" write cannot legitimately fail on a version race, so a conflict from a concurrent writer
    // is retried rather than surfaced. Applied only when the condition really is any-version, since a caller who asked
    // for a specific version wants to hear about the conflict. Bounded with backoff rather than the blocking stores'
    // unbounded RetryStrategy.retry() default, because retrying a reactive pipeline with neither a delay nor a limit
    // spins a scheduler thread. The same 320 retries as TRANSIENT_CONFLICT_RETRY, about two minutes of waiting. 15
    // retries were not enough: 64 writers appending 20 unconditional events each to one stream lost 7 of 1280 writes.
    static final Retry ANY_STREAM_VERSION_CONFLICT_RETRY = Retry.backoff(320, Duration.ofMillis(10))
            .maxBackoff(Duration.ofMillis(500))
            .filter(throwable -> throwable instanceof WriteConditionNotFulfilledException)
            .onRetryExhaustedThrow((spec, signal) -> signal.failure());

    // Sessions bound to a synchronization that a write of the store ran in, by identity, let go with the session
    private static final Set<Object> BOUND_SESSIONS_WRITTEN_IN = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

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
    // The collections the startup checks read, see startupCollections
    private final Function<String, Mono<MongoCollection<Document>>> startup;
    private final boolean resumeFromMarkerVersions;
    private final boolean spreadTypeMarkerWrites;
    private final MongoDeployment deployment;
    private final TransactionOptions markerVersionsTransactionOptions;
    private final Duration markerVersionsCommitTimeout;
    private final MarkerVersionsReadFailures markerVersionsReadFailures = new MarkerVersionsReadFailures();
    private final QueryMapper queryMapper;
    private final Method prepareCollection = templateMethod("prepareCollection", MongoCollection.class);
    private final Method maybeEmitEvent = templateMethod("maybeEmitEvent", MongoMappingEvent.class);
    private final Method maybeCallAfterConvert = templateMethod("maybeCallAfterConvert", Object.class, Document.class, String.class);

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
        this.queryMapper = new QueryMapper(mongoTemplate.getConverter());
        this.eventStoreCollectionName = config.eventStoreCollectionName;
        this.dcbPositionCollectionName = DcbMarkerModel.positionCollectionName(eventStoreCollectionName);
        this.dcbCheckpointCollectionName = DcbMarkerModel.checkpointCollectionName(eventStoreCollectionName);
        this.transactionalOperator = config.transactionalOperator;
        this.timeRepresentation = config.timeRepresentation;
        this.queryOptions = config.queryOptions;
        this.readOptions = config.readOptions;
        this.eventStoreCapabilities = config.eventStoreCapabilities;
        this.startup = startupCollections(mongoTemplate, eventStoreCapabilities.contains(DCB));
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

        // Collect the events first so the count is known before the transaction, then reserve the position block
        // outside the transaction, like DCB does (see reservePositions), so the shared counter does not become a
        // transaction write-write conflict. The block is reused if the transaction retries, and a write that never
        // commits abandons it, so positions may have gaps. Reserve only when the store writes position and there is
        // at least one event.
        return events.collectList().flatMap(cachedEvents -> {
            if (cachedEvents.stream().anyMatch(DcbCloudEvents::isDcbEvent)) {
                return Mono.error(dcbTaggedEventOnStreamWriteError());
            }
            Mono<Long> firstReservedPosition = writesPosition() && !cachedEvents.isEmpty()
                    ? reservePositions(cachedEvents.size())
                    : Mono.just(0L);
            // A pure local computation, not a store round trip like the position reservation above, so it is minted
            // directly rather than wrapped in a Mono. Absent when there is nothing to stamp it on, so a call that
            // persists no events reports no append id (ADR 132, decision 4).
            Optional<AppendId> appendId = cachedEvents.isEmpty() ? Optional.empty() : Optional.of(AppendId.mint());
            return firstReservedPosition.flatMap(reservedPosition -> {
                Mono<StreamVersionDiff> operation = currentStreamVersion(streamId)
                        .flatMap(currentStreamVersion -> validateWriteCondition(streamId, writeCondition, currentStreamVersion))
                        .flatMap(currentStreamVersion -> {
                            Flux<Document> documentFlux = convertEventsToMongoDocuments(streamId, Flux.fromIterable(cachedEvents), currentStreamVersion);
                            Mono<StreamVersionDiff> streamVersionDiffFlux = documentFlux.collectList().flatMap(documents -> {
                                List<Document> stampedDocuments = stampAppendId(stampStreamPositions(documents, reservedPosition), appendId);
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
                        });

                Mono<StreamVersionDiff> transaction = transactionalOperator.transactional(operation);
                if (writeCondition.isAnyStreamVersion()) {
                    transaction = retryOnlyWhenThisStoreOwnsTheTransaction(transaction, ANY_STREAM_VERSION_CONFLICT_RETRY);
                }
                return recordingAWriteInABoundSession(transaction)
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
        RuntimeException refusal = dcbOperationRefusal();
        if (refusal != null) {
            return Mono.error(refusal);
        }
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        // With no transaction bound before the read, one the template bound for its first command is the one it read in.
        // The token holds what the caller's transaction saw, so it can only be used in that transaction.
        // Empty only when no transaction is in force for the session the template's commands run in, so a token marked as
        // read outside a transaction really was read outside one
        Mono<Optional<DcbTokenProvenance.Generation>> callerTransaction = callerTransactionSession().map(this::readableTransaction).map(Optional::of).defaultIfEmpty(Optional.empty())
                .doOnNext(found -> DcbTokenProvenance.requireIdentifiedTransaction(found.isPresent(), mongoTemplate.getMongoDatabaseFactory().isTransactionActive()));
        // Every command of the read runs on this database, the one its token names, taken on each subscription
        return Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getMongoDatabase()).flatMap(database -> callerTransaction.flatMap(before -> (options.versionsRequested() ? readWithMarkerVersions(criteria, options, database) : readWithoutMarkerVersions(criteria, options, database))
                .flatMap(stream -> callerTransaction.map(after -> stampedAfterRead(stream, before.orElse(null), after.orElse(null))))));
    }

    // A read without a session keeps the provenance it set, which no append accepts
    private static DcbEventStream stampedAfterRead(DcbEventStream stream, DcbTokenProvenance.@Nullable Generation before, DcbTokenProvenance.@Nullable Generation after) {
        if (stream.consistencyToken().provenance() instanceof DcbTokenProvenance.ClientUnknown && before == null && after == null) {
            return stream;
        }
        return DcbTokenProvenance.stamped(stream, ownerOf(stream), before, after);
    }

    // Set on the token by the read that returned it, which knows the session its commands ran in
    private static DcbTokenProvenance.Owned ownerOf(DcbEventStream stream) {
        if (!(stream.consistencyToken().provenance() instanceof DcbTokenProvenance.Owned owned)) {
            throw new IllegalStateException("A DCB read returned a token without the database and client it ran on");
        }
        return owned;
    }

    // The session of the transaction bound for this store's database factory in the subscriber's context, which the
    // template's commands run in, or empty when none with a transaction in force is bound. It binds nothing.
    private Mono<ClientSession> callerTransactionSession() {
        return boundSession().filter(ClientSession::hasActiveTransaction);
    }

    // The session bound for this store's database factory in the subscriber's context, which the template's commands run
    // in, with or without a transaction. It binds nothing.
    private Mono<ClientSession> boundSession() {
        return TransactionSynchronizationManager.forCurrentTransaction()
                .filter(TransactionSynchronizationManager::isSynchronizationActive)
                .mapNotNull(synchronization -> synchronization.getResource(mongoTemplate.getMongoDatabaseFactory()))
                .mapNotNull(DcbTokenProvenance::sessionOfSpringResourceHolder)
                .ofType(ClientSession.class)
                .onErrorResume(NoTransactionException.class, e -> Mono.empty());
    }

    private DcbTokenProvenance.Generation readableTransaction(ClientSession session) {
        DcbTokenProvenance.requireReadableTransaction(session.getTransactionOptions(), deployment);
        return DcbTokenProvenance.Generation.of(session);
    }

    private Mono<Boolean> callerTransactionReadsAtOnePointInTime() {
        return callerTransactionSession().map(session -> DcbTokenProvenance.readsAtOnePointInTime(session.getTransactionOptions(), deployment)).defaultIfEmpty(false);
    }

    // Bound to the session of the transaction in force on this store's database in the subscriber's context, the one the
    // token check reads. A transaction on another resource gets a session bound the way the template binds one on
    // SessionSynchronization.ALWAYS, whatever the template is set to. Runs on subscription, so a publisher built earlier
    // binds the transaction in force when it runs.
    private Mono<ClientSession> sessionInTransaction() {
        // Spring looks a database up after it binds the session. The store doesn't use that database, so its failure
        // doesn't fail the command once a session is bound.
        return callerTransactionSession()
                .switchIfEmpty(Mono.defer(() -> ReactiveMongoDatabaseUtils.getDatabase(mongoTemplate.getMongoDatabaseFactory(), ALWAYS).then()
                        .onErrorResume(e -> callerTransactionSession().hasElement().flatMap(bound -> bound ? Mono.<Void>empty() : Mono.error(e)))
                        .then(callerTransactionSession())))
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("No transaction is in force on the event store's database, so a DCB operation that needs one can't run its commands in it. "
                        + "Give the store a TransactionalOperator whose manager opens or joins a transaction on it.")));
    }

    // Also the full read a read with versions falls back to
    private Mono<DcbEventStream> readWithoutMarkerVersions(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        return callerTransactionSession().flatMap(session -> readInCallerTransaction(new OneDatabase(database, session), criteria, options))
                .switchIfEmpty(Mono.defer(() -> readWithoutMarkerVersionsOutsideACallersTransaction(criteria, options, database)));
    }

    // The markers, the counter and the events are read in the session of the caller's transaction itself, not wherever
    // the template's session synchronization would send them. The explicit bounds alone select, so the transaction reads
    // back its own events, whose positions are above the counter it read.
    private Mono<DcbEventStream> readInCallerTransaction(OneDatabase inTransaction, DcbCriteria criteria, DcbReadOptions options) {
        return Mono.defer(() -> readWithoutMarkerVersionsInSession(criteria, options, inTransaction, true));
    }

    // With synchronization active and no session bound, the template would bind a session transaction at the default
    // options that stays bound until the caller's scope ends. Without synchronization the template binds nothing, and
    // the read takes one session for all its commands, whose client the token names.
    private Mono<DcbEventStream> readWithoutMarkerVersionsOutsideACallersTransaction(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        return callerTransactionActive().zipWith(synchronization()).flatMap(state -> !state.getT1()
                && (state.getT2() == Synchronization.NO_SESSION || state.getT2() == Synchronization.INACTIVE)
                ? readWithoutMarkerVersionsOnSessionOfItsOwn(criteria, options, database)
                : readAsTheTemplate(criteria, options, database));
    }

    @Override
    public Mono<Optional<Object>> transactionInForce() {
        return callerTransactionSession().map(session -> Optional.<Object>of(DcbTokenProvenance.Generation.of(session))).defaultIfEmpty(Optional.empty());
    }

    @Override
    public Mono<Void> requireTransactionForSynchronousDispatch(boolean openedByExecutor, Optional<Object> inForceBeforeExecutor) {
        RuntimeException refusal = dcbOperationRefusal();
        if (refusal != null) {
            return Mono.error(refusal);
        }
        return callerTransactionSession().map(Optional::of).defaultIfEmpty(Optional.empty())
                .doOnNext(bound -> DcbTokenProvenance.requireTransactionForSynchronousDispatch(openedByExecutor, inForceBeforeExecutor.orElse(null),
                        bound.map(DcbTokenProvenance.Generation::of).orElse(null), bound.map(ClientSession::getTransactionOptions).orElse(null), deployment))
                .then();
    }

    private @Nullable RuntimeException dcbOperationRefusal() {
        return eventStoreCapabilities.contains(DCB) ? null : capabilityError(DCB);
    }

    // Reads in the session, and at the read preference, that a read through the template would. A session in a transaction
    // the template bound for it makes it a read in that transaction. Where the template would run without a session, the
    // read takes one of its own, so the token names the client its commands ran through.
    private Mono<DcbEventStream> readAsTheTemplate(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        return sessionTheTemplateBinds().flatMap(bound -> bound.isEmpty()
                ? readWithoutMarkerVersionsOnSessionOfItsOwn(criteria, options, database)
                : bound.get().hasActiveTransaction()
                ? readInCallerTransaction(new OneDatabase(database, bound.get()), criteria, options)
                : readWithoutMarkerVersionsInSession(criteria, options, new OneDatabase(database, bound.get()), false));
    }

    // Binds a session where the template's session synchronization binds one for its first command, and sends no command.
    // The database the template looks up after binding is dropped, so its failure doesn't fail the read. When nothing
    // gets bound, the read takes a session of its own.
    private Mono<Optional<ClientSession>> sessionTheTemplateBinds() {
        return boundSession().map(Optional::of)
                .switchIfEmpty(Mono.defer(() -> mongoTemplate.execute(database -> Mono.empty()).then()
                        .onErrorResume(RuntimeException.class, e -> Mono.empty())
                        .then(boundSession().map(Optional::of).defaultIfEmpty(Optional.empty()))));
    }

    // The collection as the template's prepareCollection returns it, which applies the read preference set on the
    // template. ReactiveMongoTemplate has no public getter for that read preference, so this calls the protected method,
    // which a subclass may override. It resolves no database and binds no session.
    private MongoCollection<Document> preparedAsTheTemplate(MongoCollection<Document> collection) {
        try {
            @SuppressWarnings("unchecked")
            MongoCollection<Document> prepared = (MongoCollection<Document>) prepareCollection.invoke(mongoTemplate, collection);
            return prepared;
        } catch (InvocationTargetException e) {
            throw e.getCause() instanceof RuntimeException cause ? cause : new IllegalStateException(e.getCause());
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Cannot prepare the event store's collections the way its " + mongoTemplate.getClass().getName() + " does, so a DCB command can't apply the template's collection settings", e);
        }
    }

    // Follow ReactiveMongoTemplate.ReadDocumentCallback so a listener can upcast an event without a second query
    // outside the session that read it.
    private Mono<Document> applyReadCallbacks(Document document, String collectionName) {
        return Mono.defer(() -> {
            try {
                maybeEmitEvent.invoke(mongoTemplate, new AfterLoadEvent<>(document, Document.class, collectionName));
                var reader = mongoTemplate.getConverter();
                Document read = reader.read(Document.class, document);
                if (read == null) {
                    throw new MappingException("EntityReader %s returned null".formatted(reader));
                }
                maybeEmitEvent.invoke(mongoTemplate, new AfterConvertEvent<>(document, read, collectionName));
                @SuppressWarnings("unchecked")
                Mono<Document> converted = (Mono<Document>) requireNonNull(maybeCallAfterConvert.invoke(mongoTemplate, read, document, collectionName));
                return converted;
            } catch (InvocationTargetException e) {
                return Mono.error(e.getCause() instanceof RuntimeException cause ? cause : new IllegalStateException(e.getCause()));
            } catch (IllegalAccessException e) {
                return Mono.error(new IllegalStateException(e));
            }
        });
    }

    private static Method templateMethod(String name, Class<?>... parameterTypes) {
        try {
            Method method = ReactiveMongoTemplate.class.getDeclaredMethod(name, parameterTypes);
            method.setAccessible(true);
            return method;
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Cannot call ReactiveMongoTemplate." + name, e);
        }
    }

    // The collection on its own client with the settings of the other. A registry is wrapped again on every copy, so the
    // one the collection already has is kept. A collection of the store's own client has a null timeout only when that
    // client sets none, since withTimeout takes a long and no collection can be given a null one. So a null timeout from
    // the hook means it set none, and the client's own timeout stays. A zero would mean an infinite one instead.
    private static MongoCollection<Document> withSettingsOf(MongoCollection<Document> settings, MongoCollection<Document> collection) {
        MongoCollection<Document> withRegistry = settings.getCodecRegistry() == collection.getCodecRegistry() ? collection : collection.withCodecRegistry(settings.getCodecRegistry());
        MongoCollection<Document> withSettings = withRegistry.withReadPreference(settings.getReadPreference())
                .withReadConcern(settings.getReadConcern())
                .withWriteConcern(settings.getWriteConcern());
        Long timeoutMillis = settings.getTimeout(TimeUnit.MILLISECONDS);
        return timeoutMillis == null ? withSettings : withSettings.withTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    // The token, the head, the database and the query options are passed in so a catch-up read scope, or a read in a session
    // the store opened, can read all of them through that session
    private Mono<DcbEventStream> readWithoutMarkerVersions(DcbCriteria criteria, DcbReadOptions options, Mono<DcbConsistencyToken> consistencyToken, Mono<Long> currentPosition, OneDatabase database, Function<Query, Query> readQueryOptions, boolean inCallerTransaction) {
        // Snapshot the consistency token BEFORE reading the events. If an append commits between these two reads,
        // the events may include it while the token does not, which only makes a later conditional append
        // over-cautious (a false conflict that retries) rather than miss the conflict (ADR 0031). The position comes
        // after the token. An append between a position read first and a token read second would be in the token and
        // above the position the events are capped at, so a later conditional append would miss it. Two reads sent at
        // once as the first commands of a transaction fail when the one that doesn't start the transaction reaches
        // MongoDB first (NoSuchTransaction, error 251).
        return consistencyToken.zipWhen(token -> currentPosition)
                .flatMap(tokenAndHighWatermark -> {
                    DcbConsistencyToken token = tokenAndHighWatermark.getT1();
                    long highWatermark = tokenAndHighWatermark.getT2();
                    // In a transaction every event above the counter it read is its own
                    long readUpTo = inCallerTransaction ? Long.MAX_VALUE : highWatermark;
                    long upperBound = Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
                    Query mongoQuery = toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound);
                    boolean backward = options.direction() == DcbReadOptions.Direction.BACKWARD;
                    mongoQuery.with(Sort.by(backward ? Sort.Direction.DESC : Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
                    mongoQuery.skip(options.skip());
                    options.limit().ifPresent(mongoQuery::limit);
                    Flux<CloudEvent> cloudEvents = database.find(readQueryOptions.apply(mongoQuery), eventStoreCollectionName)
                            .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
                    Mono<List<CloudEvent>> events = backward
                            ? cloudEvents.collectList().map(list -> {
                                Collections.reverse(list);
                                return list;
                            })
                            : cloudEvents.collectList();
                    return events.map(list -> new DcbEventStream(list, highWatermark, token.withProvenance(database.provenance())));
                });
    }

    // Markers, counter and events come from one point in time, so an event that commits after it is above the reported
    // versions. ADR 148 and ADR 149 say what a read after them can still miss. By default this runs in a read-only
    // snapshot transaction on a session of the store's own, never through the configured TransactionalOperator, and
    // commits it once by hand. The majority commit makes sure the snapshot was majority-committed. Inside a reactive
    // transaction it reports no versions, since the transaction's own increments may still abort and a later append would
    // reuse them, unless the caller says the read is the transaction's first operation. Then it reads in that transaction
    // on a replica set, and in a snapshot transaction of its own anywhere else. With synchronization active and no
    // transaction, a read goes through a session already bound and gets no versions when the store wrote in that session,
    // since those writes may abort later. A read that confirms an append before saving gets none in any bound session.
    // A read without that mark in a bound session the store hasn't written in, and any read with no session bound, reads in
    // a transaction of its own and binds nothing. Where it reads versions in a transaction it doesn't own, a failure fails the read so the transaction's
    // owner can retry. Otherwise a failure reports no versions instead of failing the read. A read after versions can't fall back to a full read
    // without double-applying events, so markerVersionsUnavailable refuses it.
    private Mono<DcbEventStream> readWithMarkerVersions(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        if (!resumeFromMarkerVersions) {
            return afterVersions.isPresent()
                    ? Mono.error(new DcbSnapshotInvalidException(criteria, afterVersions.get(), "Resuming from marker versions is turned off for this event store (resumeFromMarkerVersions)"))
                    : readWithoutMarkerVersions(criteria, options, database);
        }
        if (criteria instanceof DcbCriteria.MatchAll) {
            return Mono.defer(() -> {
                afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, Map.of()));
                return readWithoutMarkerVersions(criteria, options, database);
            });
        }
        return callerTransactionActive().flatMap(callerTransactionActive -> {
            if (callerTransactionActive) {
                if (!options.firstOperationOfTransaction()) {
                    return markerVersionsUnavailable(criteria, options, "The read runs inside a transaction the caller owns, whose writes may still abort", null, database);
                }
                // Off a replica set nothing has run in the caller's transaction yet, so a snapshot of the store's own misses none of its writes
                return deployment == MongoDeployment.REPLICA_SET ? sessionInTransaction().flatMap(session -> readMarkerVersionsWith(new OneDatabase(database, session), criteria, options)) : readInOwnTransaction(criteria, options, database);
            }
            return synchronization().flatMap(synchronization -> switch (synchronization) {
                // Through the template the read joins the bound session and sees the store's writes in it
                case SESSION_BOUND_WRITTEN_IN -> markerVersionsUnavailable(criteria, options, "The read runs in a session bound to the synchronization that the event store wrote in, whose writes may still abort", null, database);
                case SESSION_BOUND -> options.confirmsAppendBeforeSaving()
                        ? markerVersionsUnavailable(criteria, options, "The read runs in a session bound to the synchronization, whose writes may still abort", null, database)
                        : readInOwnTransaction(criteria, options, database);
                case NO_SESSION, INACTIVE -> readInOwnTransaction(criteria, options, database);
            });
        });
    }

    private Mono<DcbEventStream> readInOwnTransaction(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        Mono<DcbEventStream> ownTransaction = Mono.usingWhen(
                Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build()))
                        .onErrorMap(RuntimeException.class, e -> new MarkerVersionsReadFailure("start session", e)),
                clientSession -> Mono.defer(() -> {
                    clientSession.startTransaction(markerVersionsTransactionOptions);
                    return readMarkerVersionsWith(new OneDatabase(database, clientSession), criteria, options);
                }).onErrorMap(e -> e instanceof RuntimeException && !(e instanceof DcbSnapshotInvalidException || e instanceof NotTheStoresCollection), e -> new MarkerVersionsReadFailure("read", e))
                        // A failed commit leaves the session in the committed state, so closing it sends no abort
                        .flatMap(eventStream -> Mono.from(clientSession.commitTransaction())
                                .onErrorMap(RuntimeException.class, e -> new MarkerVersionsReadFailure("commit", e))
                                .thenReturn(eventStream)),
                // Closing the session aborts a read-only transaction that is still open
                clientSession -> Mono.fromRunnable(clientSession::close),
                (clientSession, error) -> Mono.fromRunnable(clientSession::close),
                clientSession -> Mono.fromRunnable(clientSession::close));
        return ownTransaction.onErrorResume(MarkerVersionsReadFailure.class, failure -> markerVersionsReadFailed(criteria, options, failure.phase, requireNonNull(failure.getCause()), database));
    }

    // Recorded on a token read outside a caller's transaction, and what an append compares such a token with. Named
    // after the database the read or append took, the one every command of that operation runs on
    private DcbTokenProvenance.Owned ownedBy(MongoDatabase database, ClientSession session) {
        return new DcbTokenProvenance.Owned(DcbTokenProvenance.namespace(database.getName(), eventStoreCollectionName), session.getOriginator());
    }

    // Compared with the database and the client the append's commands run on, the client being the one its session came from
    private Mono<Void> requireUsableToken(@Nullable DcbAppendCondition condition, OneDatabase database) {
        Optional<DcbConsistencyToken> token = condition == null ? Optional.empty() : condition.consistencyToken();
        if (token.isEmpty()) {
            return Mono.empty();
        }
        return callerTransactionSession().map(DcbTokenProvenance.Generation::of).map(Optional::of).defaultIfEmpty(Optional.empty())
                .doOnNext(current -> DcbTokenProvenance.requireUsable(token.get(), database.owner(), current.orElse(null)))
                .then();
    }

    private Mono<Synchronization> synchronization() {
        return TransactionSynchronizationManager.forCurrentTransaction()
                .map(synchronization -> {
                    if (!synchronization.isSynchronizationActive()) {
                        return Synchronization.INACTIVE;
                    }
                    Object boundSession = synchronization.getResource(mongoTemplate.getMongoDatabaseFactory());
                    return boundSession == null ? Synchronization.NO_SESSION
                            : BOUND_SESSIONS_WRITTEN_IN.contains(boundSession) ? Synchronization.SESSION_BOUND_WRITTEN_IN
                            : Synchronization.SESSION_BOUND;
                })
                .onErrorResume(NoTransactionException.class, e -> Mono.just(Synchronization.INACTIVE));
    }

    // Whether synchronization is active outside a transaction, whether a session is bound for this store's database, and
    // whether the store wrote in it
    private enum Synchronization {
        INACTIVE, NO_SESSION, SESSION_BOUND, SESSION_BOUND_WRITTEN_IN
    }

    // A session still bound after a write held it, since a transaction of the store's own unbinds its session when it ends.
    // The record runs after completion, error and cancellation alike, in the subscriber's context.
    private <T> Mono<T> recordingAWriteInABoundSession(Mono<T> write) {
        return Mono.usingWhen(Mono.just(write), Function.identity(),
                __ -> recordBoundSession(),
                (__, error) -> recordBoundSession(),
                __ -> recordBoundSession());
    }

    private Mono<Void> recordBoundSession() {
        return TransactionSynchronizationManager.forCurrentTransaction()
                .mapNotNull(synchronization -> synchronization.getResource(mongoTemplate.getMongoDatabaseFactory()))
                .doOnNext(BOUND_SESSIONS_WRITTEN_IN::add)
                .onErrorResume(NoTransactionException.class, e -> Mono.empty())
                .then();
    }

    private Mono<DcbEventStream> readMarkerVersionsWith(OneDatabase database, DcbCriteria criteria, DcbReadOptions options) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        return database.find(markersQuery(markerKeys), dcbCheckpointCollectionName).collectList()
                .map(DcbMarkerVersionsDocuments::markersByKey)
                .flatMap(markers -> {
                    Map<String, DcbConsistencyToken.MarkerObservation> observed = DcbMarkerVersionsDocuments.observe(markerKeys, markers);
                    afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, observed));
                    DcbConsistencyToken token = DcbMarkerVersionsDocuments.consistencyToken(criteria, markers);
                    return positionOf(database)
                            .flatMap(highWatermark -> {
                                long upperBound = Math.min(highWatermark, options.upToPosition().orElse(highWatermark));
                                Query mongoQuery = afterVersions
                                        .map(saved -> toDcbMongoQuery(criteria, 0, upperBound, item -> afterVersionsCriteria(item, markers, saved)))
                                        .orElseGet(() -> toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound));
                                boolean backward = options.direction() == DcbReadOptions.Direction.BACKWARD;
                                mongoQuery.with(Sort.by(backward ? Sort.Direction.DESC : Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
                                mongoQuery.skip(options.skip());
                                options.limit().ifPresent(mongoQuery::limit);
                                Optional<DcbMarkerVersions> markerVersions = DcbMarkerVersionsSupport.mayReportVersions(options) ? DcbMarkerVersionsSupport.versionsOf(criteria, markerKeys, observed) : Optional.empty();
                                return database.find(queryOptions.apply(mongoQuery), eventStoreCollectionName)
                                        .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document))
                                        .collectList()
                                        .map(list -> {
                                            if (backward) {
                                                Collections.reverse(list);
                                            }
                                            return new DcbEventStream(list, highWatermark, token.withProvenance(database.provenance()), markerVersions);
                                        });
                            });
                });
    }

    private Mono<DcbEventStream> markerVersionsReadFailed(DcbCriteria criteria, DcbReadOptions options, String phase, Throwable cause, MongoDatabase database) {
        if (markerVersionsReadFailures.recordAndCheckFirst(phase, cause)) {
            LOGGER.warn(MarkerVersionsReadFailures.message(phase, cause, options.afterVersions().isPresent()), cause);
        } else if (LOGGER.isDebugEnabled()) {
            LOGGER.debug(MarkerVersionsReadFailures.message(phase, cause, options.afterVersions().isPresent()), cause);
        }
        return markerVersionsUnavailable(criteria, options, "The event store could not take a consistent snapshot to compare the saved marker versions against (" + phase + " failed)", cause, database);
    }

    private Mono<DcbEventStream> markerVersionsUnavailable(DcbCriteria criteria, DcbReadOptions options, String reason, @Nullable Throwable cause, MongoDatabase database) {
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        return afterVersions.isPresent()
                ? Mono.error(new DcbSnapshotInvalidException(criteria, afterVersions.get(), reason, cause))
                : readWithoutMarkerVersions(criteria, options, database);
    }

    // Binds nothing. Causally consistent so the events read waits on a commit still prepared on their shard that the
    // markers read already shows. Where no session can start, the read runs without one on the store's database, as
    // 0.34.0 did, and no append accepts its token since its client isn't known.
    private Mono<DcbEventStream> readWithoutMarkerVersionsOnSessionOfItsOwn(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        return Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build()))
                .map(Optional::of)
                .onErrorResume(RuntimeException.class, e -> Mono.just(Optional.empty()))
                .flatMap(started -> started.isEmpty()
                        ? readWithoutMarkerVersionsInSession(criteria, options, new OneDatabase(database, null), false)
                        : Mono.usingWhen(Mono.just(started.get()),
                        clientSession -> readWithoutMarkerVersionsInSession(criteria, options, new OneDatabase(database, clientSession), false),
                        clientSession -> Mono.fromRunnable(clientSession::close),
                        (clientSession, error) -> Mono.fromRunnable(clientSession::close),
                        clientSession -> Mono.fromRunnable(clientSession::close)));
    }

    private Mono<DcbEventStream> readWithoutMarkerVersionsInSession(DcbCriteria criteria, DcbReadOptions options, OneDatabase database, boolean inCallerTransaction) {
        return readWithoutMarkerVersions(criteria, options, consistencyToken(criteria, database), positionOf(database), database, queryOptions, inCallerTransaction);
    }

    private Mono<Long> positionOf(ReactiveMongoOperations template) {
        return template.findById(DcbMarkerModel.POSITION_DOCUMENT_ID, Document.class, dcbPositionCollectionName)
                .map(document -> ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue())
                .defaultIfEmpty(0L)
                .onErrorMap(RuntimeException.class, e -> {
                    RuntimeException translated = mongoTemplate.getMongoDatabaseFactory().getExceptionTranslator().translateExceptionIfPossible(e);
                    return translated == null ? e : translated;
                });
    }

    private Mono<Long> positionOf(OneDatabase database) {
        return database.findOne(new Query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID)), dcbPositionCollectionName)
                .map(document -> ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue())
                .defaultIfEmpty(0L);
    }

    private Throwable translated(RuntimeException e) {
        if (e instanceof NotTheStoresCollection) {
            return e;
        }
        NotTheStoresCollection ofAnotherClient = NotTheStoresCollection.ofAnotherClient(mongoTemplate, e);
        if (ofAnotherClient != null) {
            return ofAnotherClient;
        }
        RuntimeException translated = mongoTemplate.getMongoDatabaseFactory().getExceptionTranslator().translateExceptionIfPossible(e);
        return translated == null ? e : translated;
    }

    // The database one DCB read, append or catch-up read scope resolved, and the session its commands run in. The
    // template resolves the database again for each command, and a factory that routes can answer another one each time.
    // The driver refuses a command in a session from another client than the database's, so the session's client is
    // the one the commands ran through. The commands get the query's options and the template's exception translation.
    // Every collection a command runs on comes from collection(name), a collection of this database with the settings
    // the template gives its collections.
    private final class OneDatabase {
        private final MongoDatabase database;
        // Null only for a read that couldn't start a session, and for the collections of an append before it takes one
        private final @Nullable ClientSession session;
        // Each collection prepared once, by the first command that takes it, and shared by the same database in another session
        private final Map<String, MongoCollection<Document>> prepared;

        private OneDatabase(MongoDatabase database, @Nullable ClientSession session) {
            this(database, session, new ConcurrentHashMap<>());
        }

        private OneDatabase(MongoDatabase database, @Nullable ClientSession session, Map<String, MongoCollection<Document>> prepared) {
            this.database = database;
            this.session = session;
            this.prepared = prepared;
        }

        // This database and the collections prepared for it, with the commands in another session
        OneDatabase inSession(ClientSession otherSession) {
            return new OneDatabase(database, otherSession, prepared);
        }

        // This database's collection with the settings the template's prepareCollection gives it, which by default is
        // only the template's read preference. Only the settings are taken, so a hook that returns a collection of
        // another client changes no command's client. Inside a transaction the driver takes the read preference, read
        // concern and write concern from the transaction instead. A token names this database and the configured event
        // collection, so a hook that moves the collection to another namespace gets refused instead of running under a
        // token that names the configured one.
        MongoCollection<Document> collection(String collectionName) {
            return prepared.computeIfAbsent(collectionName, name -> {
                MongoCollection<Document> own = database.getCollection(name);
                MongoCollection<Document> hooked = preparedAsTheTemplate(own);
                MongoNamespace expected = new MongoNamespace(database.getName(), name);
                if (!expected.equals(hooked.getNamespace())) {
                    throw new NotTheStoresCollection(mongoTemplate, expected, hooked.getNamespace());
                }
                return withSettingsOf(hooked, own);
            });
        }

        // What an append here compares a token with
        DcbTokenProvenance.Owned owner() {
            return ownedBy(database, requireNonNull(session, "A DCB append runs its commands in a session"));
        }

        // What a token read here holds
        DcbTokenProvenance.Mongo provenance() {
            return session == null ? new DcbTokenProvenance.ClientUnknown(DcbTokenProvenance.namespace(database.getName(), eventStoreCollectionName)) : owner();
        }

        Flux<Document> find(Query query, String collectionName) {
            return Flux.defer(() -> cursor(query, collectionName)).onErrorMap(RuntimeException.class, ReactorMongoEventStore.this::translated)
                    .flatMapSequential(document -> applyReadCallbacks(document, collectionName));
        }

        Mono<Document> findOne(Query query, String collectionName) {
            return Mono.defer(() -> Mono.from(cursor(query, collectionName).first())).onErrorMap(RuntimeException.class, ReactorMongoEventStore.this::translated)
                    .flatMap(document -> applyReadCallbacks(document, collectionName));
        }

        // Finds the _id of one event, as the template's exists does, since a count refuses operators a find takes, such as $near
        Mono<Boolean> exists(Query query, String collectionName) {
            return Mono.defer(() -> {
                        DriverFind find = DriverFind.of(query, queryMapper, null);
                        MongoCollection<Document> collection = collection(collectionName, find);
                        FindPublisher<Document> first = (session == null ? collection.find(find.filter()) : collection.find(session, find.filter()))
                                .projection(Projections.include(ID))
                                .limit(1);
                        return Flux.from(find.collation() == null ? first : first.collation(find.collation())).hasElements();
                    })
                    .onErrorMap(RuntimeException.class, ReactorMongoEventStore.this::translated);
        }

        Mono<Long> count(Query query, String collectionName) {
            return Mono.defer(() -> {
                        DriverFind find = DriverFind.of(query, queryMapper, null);
                        MongoCollection<Document> collection = collection(collectionName, find);
                        // The options the template's count sends, so a hint or a maximum time of the query options bounds the count too
                        CountOptions options = find.countOptions();
                        return Mono.from(session == null ? collection.countDocuments(find.filter(), options) : collection.countDocuments(session, find.filter(), options));
                    })
                    .onErrorMap(RuntimeException.class, ReactorMongoEventStore.this::translated);
        }

        Mono<Void> bulkWrite(List<WriteModel<Document>> models, String collectionName) {
            BulkWriteOptions options = new BulkWriteOptions().ordered(false);
            return Mono.defer(() -> {
                        MongoCollection<Document> collection = collection(collectionName);
                        return Mono.from(session == null ? collection.bulkWrite(models, options) : collection.bulkWrite(session, models, options));
                    })
                    .onErrorMap(RuntimeException.class, ReactorMongoEventStore.this::translated)
                    .then();
        }

        Mono<Void> insertMany(List<Document> documents, String collectionName) {
            return Mono.defer(() -> {
                        MongoCollection<Document> collection = collection(collectionName);
                        return Mono.from(session == null ? collection.insertMany(documents) : collection.insertMany(session, documents));
                    })
                    .onErrorMap(RuntimeException.class, ReactorMongoEventStore.this::translated)
                    .then();
        }

        private FindPublisher<Document> cursor(Query query, String collectionName) {
            DriverFind find = DriverFind.of(query, queryMapper, null);
            MongoCollection<Document> collection = collection(collectionName, find);
            FindPublisher<Document> cursor = session == null ? collection.find(find.filter()) : collection.find(session, find.filter());
            if (!find.projection().isEmpty()) {
                cursor = cursor.projection(find.projection());
            }
            if (find.collation() != null) {
                cursor = cursor.collation(find.collation());
            }
            if (find.skip() > 0) {
                cursor = cursor.skip((int) find.skip());
            }
            if (find.limit() > 0) {
                cursor = cursor.limit(find.limit());
            }
            if (!find.sort().isEmpty()) {
                cursor = cursor.sort(find.sort());
            }
            if (find.hint() != null) {
                cursor = cursor.hint(find.hint());
            } else if (find.hintName() != null) {
                cursor = cursor.hintString(find.hintName());
            }
            if (find.comment() != null) {
                cursor = cursor.comment(find.comment());
            }
            if (find.maxTimeMillis() != null) {
                cursor = cursor.maxTime(find.maxTimeMillis(), TimeUnit.MILLISECONDS);
            }
            if (find.batchSize() != null) {
                cursor = cursor.batchSize(find.batchSize());
            }
            if (find.allowDiskUse() != null) {
                cursor = cursor.allowDiskUse(find.allowDiskUse());
            }
            if (find.noCursorTimeout()) {
                cursor = cursor.noCursorTimeout(true);
            }
            return find.partial() ? cursor.partial(true) : cursor;
        }

        private MongoCollection<Document> collection(String collectionName, DriverFind find) {
            MongoCollection<Document> collection = collection(collectionName);
            if (find.readConcern() != null) {
                collection = collection.withReadConcern(find.readConcern());
            }
            return find.readPreference() == null ? collection : collection.withReadPreference(find.readPreference());
        }
    }

    // Carries the phase a read with marker versions failed in to the fallback, and never leaves this class
    private static final class MarkerVersionsReadFailure extends RuntimeException {
        private final String phase;

        private MarkerVersionsReadFailure(String phase, Throwable cause) {
            super(phase, cause, false, false);
            this.phase = phase;
        }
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
        // A session of the store's own, since the factory of a template from withSession reads in the caller's session and sees its uncommitted writes.
        // A hook that moves the event collection is a configuration fault, not an append that failed to commit, so it isn't turned into false.
        return Mono.defer(() -> onDatabaseInSessionOfItsOwn(database -> Mono.from(boundedWhenUnlimited(database.collection(eventStoreCollectionName))
                        .withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary())
                        .find(requireNonNull(database.session), filter).projection(Projections.include(ID)).limit(1).first())))
                .hasElement()
                .onErrorResume(e -> !(e instanceof NotTheStoresCollection), e -> {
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
        RuntimeException refusal = dcbOperationRefusal();
        if (refusal != null) {
            return Mono.error(refusal);
        }
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return inCallerTransactionOrBindingNothing((database, inTransaction) -> upperBound(options, database, inTransaction).flatMap(upperBound ->
                database.exists(queryOptions.apply(toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound)), eventStoreCollectionName)));
    }

    // A count or an existence check in a caller's transaction reads in its session, so it takes the same transaction a read does.
    // Every command runs on the store's own database, as a read's do, and the second argument says whether the session is in a transaction.
    private <T> Mono<T> inCallerTransactionOrBindingNothing(BiFunction<OneDatabase, Boolean, Mono<T>> commands) {
        return Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getMongoDatabase()).flatMap(database -> callerTransactionSession().map(Optional::of).defaultIfEmpty(Optional.empty())
                .doOnNext(caller -> DcbTokenProvenance.requireIdentifiedTransaction(caller.isPresent(), mongoTemplate.getMongoDatabaseFactory().isTransactionActive()))
                .flatMap(caller -> {
                    if (caller.isEmpty()) {
                        return outsideACallersTransaction(database, commands);
                    }
                    readableTransaction(caller.get());
                    return commands.apply(new OneDatabase(database, caller.get()), true);
                }));
    }

    // With synchronization active and no session bound, the template would bind a session transaction at the default
    // options that stays bound until the caller's scope ends, so the command takes a session of its own instead. Without
    // synchronization the template binds nothing and the command runs without a session.
    private <T> Mono<T> outsideACallersTransaction(MongoDatabase database, BiFunction<OneDatabase, Boolean, Mono<T>> commands) {
        return callerTransactionActive().zipWith(synchronization()).flatMap(state -> {
            if (!state.getT1() && state.getT2() == Synchronization.INACTIVE) {
                return commands.apply(new OneDatabase(database, null), false);
            }
            if (!state.getT1() && state.getT2() == Synchronization.NO_SESSION) {
                // Causally consistent so the events read waits on a commit still prepared on their shard that the counter read already shows
                return Mono.usingWhen(Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build())),
                        clientSession -> commands.apply(new OneDatabase(database, clientSession), false),
                        clientSession -> Mono.fromRunnable(clientSession::close),
                        (clientSession, error) -> Mono.fromRunnable(clientSession::close),
                        clientSession -> Mono.fromRunnable(clientSession::close));
            }
            return sessionTheTemplateBinds().flatMap(bound -> {
                boolean inTransaction = bound.map(ClientSession::hasActiveTransaction).orElse(false);
                if (inTransaction) {
                    // A transaction the template bound for this call gets the check a caller's gets, as it does on the next call
                    readableTransaction(bound.get());
                }
                return commands.apply(new OneDatabase(database, bound.orElse(null)), inTransaction);
            });
        });
    }

    // Inside a transaction the read is not bounded by the counter, since the transaction's snapshot holds its own appends above it.
    // The counter is still read, in the same session.
    private Mono<Long> upperBound(DcbReadOptions options, OneDatabase database, boolean inTransaction) {
        return (writesPosition() ? positionOf(database) : Mono.<Long>error(positionError())).map(head -> {
            long readUpTo = inTransaction ? Long.MAX_VALUE : head;
            return Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
        });
    }

    @Override
    public Mono<Long> count(DcbCriteria criteria, DcbReadOptions options) {
        RuntimeException refusal = dcbOperationRefusal();
        if (refusal != null) {
            return Mono.error(refusal);
        }
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return inCallerTransactionOrBindingNothing((database, inTransaction) -> upperBound(options, database, inTransaction).flatMap(upperBound ->
                database.count(queryOptions.apply(toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound)), eventStoreCollectionName)));
    }

    @Override
    public Mono<DcbAppendResult> append(List<CloudEvent> events) {
        RuntimeException refusal = dcbOperationRefusal();
        if (refusal != null) {
            return Mono.error(refusal);
        }
        return appendDcb(events, null);
    }

    @Override
    public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
        RuntimeException refusal = dcbOperationRefusal();
        if (refusal != null) {
            return Mono.error(refusal);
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

            // Before the reservation, so a token this append can't use costs no positions, and again in the transaction it
            // writes in, before it writes. A token read in a caller's transaction can only be used in that transaction.
            // Every command of the append runs on one database, and a token read on another database, or through another
            // client, is refused before the first. Neither does a prepareCollection that moves one of the append's collections
            // cost positions, since all three are prepared and checked before the reservation and every command of the
            // append takes them from there.
            return mongoTemplate.getMongoDatabaseFactory().getMongoDatabase().map(this::appendCollections).flatMap(database -> reservePositions(database, eventCount, condition).flatMap(firstPosition -> {
                long lastPosition = firstPosition + eventCount - 1;
                Mono<DcbAppendResult> append = sessionInTransaction().map(database::inSession).flatMap(inTransaction -> requireUsableToken(condition, inTransaction).then(currentStreamVersion(streamId, inTransaction)).flatMap(currentStreamVersion -> {
                            final Mono<Map<String, Document>> conditionAndMarkers;
                            if (condition != null) {
                                conditionAndMarkers = enforceAppendCondition(condition, eventsToAppend, lastPosition, stripe, inTransaction);
                            } else {
                                // An unconditional append still increments its events' markers, so a concurrent conditional append whose
                                // criteria match one of these events, other than DcbCriteria.all() (ADR 0030), shares a marker with it,
                                // serializes against it, and its check observes it. Without this, nothing forces a write-write conflict
                                // and a concurrent conditional append's snapshot could miss this append (write skew). See ADR 0021.
                                conditionAndMarkers = incrementConflictMarkers(DcbMarkerModel.eventMarkerKeys(eventsToAppend, stripe), lastPosition, inTransaction);
                            }
                            return conditionAndMarkers.flatMap(markers -> {
                                List<Document> documents = convertDcbCloudEventsToDocuments(streamId, eventsToAppend, currentStreamVersion, firstPosition, appendId);
                                DcbMarkerVersionsDocuments.stampMarkerVersions(documents, eventsToAppend, markers, stripe);
                                Optional<DcbMarkerVersions> markerVersions = resumeFromMarkerVersions ? DcbMarkerVersionsDocuments.appendedVersions(condition, markers) : Optional.empty();
                                return insertAllDcb(streamId, currentStreamVersion, documents, inTransaction).thenReturn(new DcbAppendResult(firstPosition, lastPosition, eventCount, Optional.of(appendId), markerVersions));
                            });
                        }));
                Mono<DcbAppendResult> transaction = transactionalOperator.transactional(append);
                // The driver does not auto-retry a transient transaction conflict reactively, so retry it here, plus a
                // DuplicateKeyException from two transactions first-creating the same conflict marker at once. A
                // DcbAppendConditionNotFulfilledException and a DuplicateCloudEventException are deliberately not retried.
                return recordingAWriteInABoundSession(Mono.defer(() -> retryOnlyWhenThisStoreOwnsTheTransaction(transaction, transientConflictRetryWithDeadline())));
            }));
        });
    }

    // Through a mongos an append's transaction at other options than read concern snapshot, the primary and write concern
    // majority reads each shard from when it first touched it, so it can miss an event that the markers it read reflect.
    // Its events are queried in a read-only snapshot transaction of the store's own instead, on a session no
    // synchronization binds, and the answer counts only when that snapshot holds the markers the append read. Anything
    // else refuses (ADR 175).
    private Mono<Boolean> conflictsInASnapshotOfItsOwn(DcbCriteria criteria, Map<String, DcbConsistencyToken.MarkerObservation> current, Query matchingEvent, OneDatabase database) {
        return Mono.usingWhen(
                        Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())),
                        snapshotSession -> Mono.defer(() -> {
                            snapshotSession.startTransaction(markerVersionsTransactionOptions);
                            OneDatabase inSnapshotSession = database.inSession(snapshotSession);
                            // Every step below emits a value, so defaultIfEmpty refuses only if one stops doing so
                            return queryMarkers(criteria, inSnapshotSession)
                                    .flatMap(markers -> DcbAppendConditionCheck.snapshotHoldsTheAppendsRead(current, DcbMarkerVersionsDocuments.observe(current.keySet(), markers))
                                            ? inSnapshotSession.exists(matchingEvent, eventStoreCollectionName)
                                            : Mono.just(true))
                                    .flatMap(conflict -> Mono.from(snapshotSession.commitTransaction()).thenReturn(conflict));
                        }),
                        // Closing the session aborts a read-only transaction that is still open
                        snapshotSession -> Mono.fromRunnable(snapshotSession::close),
                        (snapshotSession, error) -> Mono.fromRunnable(snapshotSession::close),
                        snapshotSession -> Mono.fromRunnable(snapshotSession::close))
                // The refusal passes through, so an application doesn't retry it as a conflict
                .onErrorResume(e -> e instanceof RuntimeException && !(e instanceof NotTheStoresCollection), e -> Mono.just(appendCheckFailed((RuntimeException) e)))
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

    private Mono<Map<String, Document>> enforceAppendCondition(DcbAppendCondition condition, List<CloudEvent> eventsToAppend, long lastPosition, int stripe, OneDatabase database) {
        Optional<DcbConsistencyToken> expectedToken = condition.consistencyToken();
        final Mono<Boolean> conflictMono;
        if (expectedToken.isPresent()) {
            // The condition carries the consistency token the command observed when it read the query. The check
            // compares each of the query's markers with what the read saw of it, and then queries the events above those
            // versions for an item that needs it (ADR 0149). Immune to read-watermark overshoot because marker versions
            // bump inside the append transaction.
            Scope scope = Scope.of(deployment);
            conflictMono = queryMarkers(condition.criteria(), database).flatMap(markers -> {
                Map<String, DcbConsistencyToken.MarkerObservation> current = DcbMarkerVersionsDocuments.observe(DcbMarkerModel.queryMarkerKeys(condition.criteria()), markers);
                return switch (DcbAppendConditionCheck.check(expectedToken.get(), condition.criteria(), current, scope)) {
                    case DcbAppendConditionCheck.Pass ignored -> Mono.just(false);
                    case DcbAppendConditionCheck.Refuse ignored -> Mono.just(true);
                    case DcbAppendConditionCheck.QueryEvents query -> {
                        Query matchingEvent = new Query(new Criteria().orOperator(query.items().stream()
                                .map(item -> new Criteria().andOperator(toCriteria(item.item()), markerVersionsCriteria(DcbMarkerVersionsDocuments.selections(item, markers))))
                                .toList()));
                        Mono<Boolean> queriedInTheAppendsTransaction = scope == Scope.SNAPSHOT_THROUGH_MONGOS ? callerTransactionReadsAtOnePointInTime() : Mono.just(true);
                        yield queriedInTheAppendsTransaction.flatMap(inTheAppendsTransaction -> inTheAppendsTransaction
                                ? database.exists(matchingEvent, eventStoreCollectionName)
                                : conflictsInASnapshotOfItsOwn(condition.criteria(), current, matchingEvent, database));
                    }
                };
            });
        } else {
            // No token: an absolute "fail if any matching event exists" guard. The marker increments below still
            // serialize concurrent unconditional guards on the same boundary so two of them cannot both pass.
            conflictMono = database.exists(toDcbMongoQuery(condition.criteria(), 0, Long.MAX_VALUE), eventStoreCollectionName);
        }
        return conflictMono.flatMap(conflict -> {
            if (conflict) {
                // The append's own last reserved position, so the refusal reads nothing and checks out no connection
                return Mono.<Map<String, Document>>error(new DcbAppendConditionNotFulfilledException(condition, lastPosition));
            }
            // Increment a marker per key for the union of the query's keys and the appended events' keys. Always
            // increment the query's markers so a concurrent append whose events match the query is serialized even
            // when this append's own events do not match it. A query with DcbCriteria.all() is the exception, since no
            // event has the match-all key among its own keys (ADR 0030). An item without tags has every stripe of its
            // types among the query's keys, so this append shares a marker with an append of any of those types,
            // whichever stripe that one writes.
            TreeSet<String> markerKeys = new TreeSet<>(DcbMarkerModel.queryMarkerKeys(condition.criteria()));
            markerKeys.addAll(DcbMarkerModel.eventMarkerKeys(eventsToAppend, stripe));
            return incrementConflictMarkers(markerKeys, lastPosition, database);
        });
    }

    // Emits the incremented markers as this transaction left them, keyed by marker key, so the append stamps its
    // events with the versions it gave them (ADR 148).
    private Mono<Map<String, Document>> incrementConflictMarkers(Set<String> markerKeys, long lastPosition, OneDatabase database) {
        if (markerKeys.isEmpty()) {
            return Mono.just(Map.of());
        }
        // One unordered bulk write rather than one round trip per key (previously sequential via concatMap), so a
        // boundary with several tags and types costs one round trip inside the transaction instead of K serial ones.
        // Each marker gets its upsert and an update that gives a marker an older writer created an epoch. In either
        // order the two leave it with one epoch.
        return Mono.defer(() -> {
                    List<WriteModel<Document>> updates = new ArrayList<>(markerKeys.size() * 2);
                    for (String key : markerKeys) {
                        updates.add(new UpdateOneModel<>(Filters.eq(ID, DcbMarkerModel.markerId(key)), DcbMarkerVersionsDocuments.markerIncrement(lastPosition), new UpdateOptions().upsert(true)));
                        updates.add(new UpdateOneModel<>(DcbMarkerVersionsDocuments.markerWithoutEpoch(key), DcbMarkerVersionsDocuments.setEpoch()));
                    }
                    return database.bulkWrite(updates, dcbCheckpointCollectionName);
                })
                .then(Mono.defer(() -> database.find(markersQuery(markerKeys), dcbCheckpointCollectionName).collectList()))
                .map(DcbMarkerVersionsDocuments::markersByKey);
    }

    // The optimistic-concurrency token for a query: what the read saw of each of its conflict markers
    private Mono<DcbConsistencyToken> consistencyToken(DcbCriteria criteria, OneDatabase database) {
        return queryMarkers(criteria, database).map(markers -> DcbMarkerVersionsDocuments.consistencyToken(criteria, markers));
    }

    // Read the markers in one query, which narrows the window a concurrent append can tear across and doesn't close
    // it. A find can yield between documents, and through a mongos it reads each shard on its own (ADR 0149).
    private Mono<Map<String, Document>> queryMarkers(DcbCriteria criteria, OneDatabase database) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        if (markerKeys.isEmpty()) {
            return Mono.just(Map.of());
        }
        return database.find(markersQuery(markerKeys), dcbCheckpointCollectionName).collectList().map(DcbMarkerVersionsDocuments::markersByKey);
    }

    private Mono<Long> reservePositions(int eventCount) {
        return mongoTemplate.getMongoDatabaseFactory().getMongoDatabase().flatMap(database -> reservePositions(new OneDatabase(database, null), eventCount, null));
    }

    // The counter, the markers and the events, each prepared and checked once for every command of one append
    private OneDatabase appendCollections(MongoDatabase database) {
        OneDatabase append = new OneDatabase(database, null);
        for (String collectionName : List.of(dcbPositionCollectionName, dcbCheckpointCollectionName, eventStoreCollectionName)) {
            append.collection(collectionName);
        }
        return append;
    }

    // A token the condition holds is checked first, in the reservation's session, so a token this append can't use costs
    // no positions
    private Mono<Long> reservePositions(OneDatabase database, int eventCount, @Nullable DcbAppendCondition condition) {
        // In a session of the store's own. Through mongoTemplate the update would join a transaction in the subscriber
        // context, and through the factory of a template from withSession it would join the caller's session. It waits
        // for majority, see DcbMarkerModel.reservationWriteConcern.
        return Mono.usingWhen(Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())),
                        session -> {
                            OneDatabase reservation = database.inSession(session);
                            return requireUsableToken(condition, reservation).then(Mono.defer(() -> Mono.from(reservationCollection(reservation.collection(dcbPositionCollectionName)).findOneAndUpdate(session,
                                    Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID),
                                    Updates.inc(DcbMarkerModel.COUNTER_POSITION, eventCount),
                                    new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER)))));
                        },
                        session -> Mono.fromRunnable(session::close),
                        (session, error) -> Mono.fromRunnable(session::close),
                        session -> Mono.fromRunnable(session::close))
                .map(updated -> ((Number) updated.get(DcbMarkerModel.COUNTER_POSITION)).longValue() - eventCount + 1)
                // Translated the way mongoTemplate would, so a caller sees the same exceptions as from the rest of the store
                .onErrorMap(RuntimeException.class, this::translated)
                // Cold-start race: when the counter document does not exist yet, concurrent upserts all try to insert it
                // and all but one get a duplicate key. On retry the document exists and the upsert becomes an update.
                // No transaction holds the upsert, so the retry needs no ownership check.
                .retryWhen(COLD_START_COUNTER_RETRY);
    }

    // Runs the commands on the factory's database in a session the store opens and closes, which nothing binds
    private <T> Mono<T> onDatabaseInSessionOfItsOwn(Function<OneDatabase, Mono<T>> commands) {
        return Mono.usingWhen(Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())),
                clientSession -> mongoTemplate.getMongoDatabaseFactory().withSession(clientSession).getMongoDatabase().flatMap(database -> commands.apply(new OneDatabase(database, clientSession))),
                clientSession -> Mono.fromRunnable(clientSession::close),
                (clientSession, error) -> Mono.fromRunnable(clientSession::close),
                clientSession -> Mono.fromRunnable(clientSession::close));
    }

    private MongoCollection<Document> reservationCollection(MongoCollection<Document> collection) {
        return boundedWhenUnlimited(collection.withWriteConcern(DcbMarkerModel.reservationWriteConcern(collection.getWriteConcern(), markerVersionsCommitTimeout)));
    }

    // A client with a timeoutMS of 0 waits without bound for a pooled connection, and a call in a session of the store's
    // own inside a caller's transaction can be waiting for the one that transaction holds. Such a call gets
    // markerVersionsCommitTimeout instead, as the reservation does.
    private MongoCollection<Document> boundedWhenUnlimited(MongoCollection<Document> collection) {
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

    // Any transaction in the subscriber context, whichever database factory it was opened on, like the blocking store's
    // TransactionSynchronizationManager.isActualTransactionActive(). ReactiveMongoDatabaseUtils.isTransactionActive looks
    // only on this template's factory, so it misses a transaction opened on another until a write through this template
    // joins it.
    private static Mono<Boolean> callerTransactionActive() {
        return TransactionSynchronizationManager.forCurrentTransaction()
                .map(TransactionSynchronizationManager::isActualTransactionActive)
                .onErrorResume(NoTransactionException.class, e -> Mono.just(false));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Mono<Long> currentPosition() {
        if (!writesPosition()) {
            return Mono.error(positionError());
        }
        return positionOf(mongoTemplate);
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

    // Inserts with the driver, so no entity callback or mapping event listener can change or drop an event after the
    // append computed its markers
    private Mono<Void> insertAllDcb(String streamId, long streamVersion, List<Document> documents, OneDatabase database) {
        return database.insertMany(documents, eventStoreCollectionName)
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
        // Inside a transaction on a withSession factory the template reads the counter as it was when the transaction
        // began, which can be below a reservation the store made in a session of its own
        Mono<Long> head = Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().isTransactionActive() ? positionInSessionOfItsOwn() : currentPosition());
        return readUpTo(head, mongoTemplate).flatMapMany(highWatermark -> mongoTemplate.find(queryOptions.apply(positionOrderQuery(filter, range, highWatermark)), Document.class, eventStoreCollectionName))
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
    }

    private Mono<Long> positionInSessionOfItsOwn() {
        return onDatabaseInSessionOfItsOwn(database -> Mono.from(boundedWhenUnlimited(database.collection(dcbPositionCollectionName))
                        .withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary())
                        .find(requireNonNull(database.session), Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID)).first()))
                .map(document -> ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue())
                .defaultIfEmpty(0L)
                .onErrorMap(RuntimeException.class, this::translated);
    }

    // The events in range that match the filter, in position order, up to the head read before them
    private Query positionOrderQuery(Filter filter, PositionRange range, long highWatermark) {
        long upperBound = Math.min(highWatermark, range.upToPosition().orElse(highWatermark));
        long lowerBound = range.afterPosition().orElse(0L);
        Criteria positionCriteria = where(OccurrentCloudEventExtension.POSITION).gt(lowerBound).lte(upperBound);
        Criteria filterCriteria = FilterConverter.convertFilterToCriteria(null, timeRepresentation, filter);
        return new Query(new Criteria().andOperator(positionCriteria, filterCriteria))
                .with(Sort.by(Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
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

    // The scope takes its database once, when it opens, and reads the live start, the heads and every replayed range on
    // it, so a factory that routes can't send the replay to another database. Every read runs in
    // the scope's session, never the session of a transaction the caller has open, since that transaction may abort.
    private Mono<ReactorCatchupReadScope> openScope(@Nullable String notBefore) {
        return Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build()))
                .flatMap(session -> mongoTemplate.getMongoDatabaseFactory().getMongoDatabase()
                        .flatMap(database -> {
                            OneDatabase inScope = new OneDatabase(database, session);
                            if (notBefore != null) {
                                // Advances to just before the live start and not to it, since the cluster time may not have reached it yet
                                // and the replay only needs what committed before it
                                OperationTimeLiveStart.tryParse(notBefore).map(OperationTimeLiveStart::oneIncrementBefore).ifPresent(session::advanceOperationTime);
                            }
                            // The read only moves the session's operation time to the one the live start is taken from
                            return counterRead(inScope)
                                    .then(Mono.fromSupplier(() -> {
                                        BsonTimestamp t0 = session.getOperationTime();
                                        return new ReactorCatchupReadScope(inScope, OperationTimeLiveStart.liveStartAfterRead(t0));
                                    }));
                        })
                        .doOnError(__ -> session.close())
                        .doOnCancel(session::close));
    }

    private Mono<Document> counterRead(OneDatabase database) {
        return database.findOne(majorityCounterQuery(), dcbPositionCollectionName);
    }

    private static Query majorityCounterQuery() {
        return new Query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID)).withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary());
    }

    // One causally consistent session for one replay attempt. The live start is the operation time of a majority read of
    // the position counter on the primary, plus one increment, and every replay read is a majority read in the same
    // session, so each of them sees every write that was majority-committed by then. The read concern is set after the
    // configured query options, so they can't lower it. A replay read runs at a read preference they set, else at the one
    // the template's collections get. The causally consistent session holds a read on a secondary until it has caught up.
    private final class ReactorCatchupReadScope implements CatchupReadScope, DcbCatchupReadScope {
        private final OneDatabase inScope;
        private final @Nullable String liveStart;

        private ReactorCatchupReadScope(OneDatabase inScope, @Nullable String liveStart) {
            this.inScope = inScope;
            this.liveStart = liveStart;
        }

        private Query majority(Query query) {
            return queryOptions.apply(query).withReadConcern(ReadConcern.MAJORITY);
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
            return counterRead(inScope)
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
            return currentPosition().flatMapMany(highWatermark -> inScope.find(majority(positionOrderQuery(filter, range, highWatermark)), eventStoreCollectionName))
                    .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
        }

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            requireNonNull(criteria, "Criteria cannot be null");
            return Mono.defer(() -> {
                org.occurrent.eventstore.api.dcb.internal.DcbCatchupReadScope.requirePositionRange(options);
                return readWithoutMarkerVersions(criteria, options, consistencyToken(criteria, inScope), currentPosition(), inScope, this::majority, false);
            });
        }

        @Override
        public Mono<Void> close() {
            return Mono.fromRunnable(inScope.session::close);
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
        return currentStreamVersion(streamId, mongoTemplate);
    }

    private Mono<Long> currentStreamVersion(String streamId, ReactiveMongoOperations template) {
        return Mono.defer(() -> template.findOne(latestStreamVersionQuery(streamId), Document.class, eventStoreCollectionName))
                .map(documentWithLatestStreamVersion -> documentWithLatestStreamVersion.getLong(STREAM_VERSION))
                .switchIfEmpty(Mono.just(0L));
    }

    private Mono<Long> currentStreamVersion(String streamId, OneDatabase database) {
        return Mono.defer(() -> database.findOne(latestStreamVersionQuery(streamId), eventStoreCollectionName))
                .map(documentWithLatestStreamVersion -> documentWithLatestStreamVersion.getLong(STREAM_VERSION))
                .switchIfEmpty(Mono.just(0L));
    }

    private Query latestStreamVersionQuery(String streamId) {
        Query query = readOptions.apply(streamIdEqualTo(streamId));
        query.fields().include(STREAM_VERSION);
        return queryOptions.apply(query.with(Sort.by(DESC, STREAM_VERSION)).limit(1));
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
    private boolean resolveStreamPositionEnabled(EventStoreConfig config, String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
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
    private boolean hasPreExistingUnpositionedEvents(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        Boolean exists = mongoTemplate.collectionExists(eventStoreCollectionName).block();
        if (exists == null || !exists) {
            return false;
        }
        Document oldestEvent = startup.apply(eventStoreCollectionName)
                .flatMap(collection -> Mono.from(collection.find().sort(com.mongodb.client.model.Sorts.ascending(ID)).limit(1)
                        .projection(Projections.include(OccurrentCloudEventExtension.POSITION)).first()))
                .onErrorMap(RuntimeException.class, this::translated)
                .block();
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

        chain = chain.then(refusePreparedCollectionsOfAnotherDeployment());

        if (dcbEnabled && !eventStoreCapabilities.contains(STREAM)) {
            chain = chain.then(warnOnPositionedStreamEventsWithoutDcbTagsIndex(eventStoreCollectionName));
        }

        // Damage check first. The unpositioned check errors when requireBackfilledPosition is set, and an event
        // whose position updateEvent dropped has no position field either, so it would fail startup naming the
        // position backfill, and backfilling such an event assigns a wrong position for good.
        // requireRepairedEvents runs the damage check on a store that writes no position too, since the two ways
        // that happens are withoutStreamPosition() and the resolver turning position off over unpositioned history,
        // and an operator who asked to be refused meant both.
        if (writesPosition || requireRepairedEvents) {
            // After the indexes exist, since a store that writes position hints the counter check on the position index
            chain = chain.then(warnOrFailOnEventsDamagedByUpdateEvent(eventStoreCollectionName))
                    .then(failOnWrongCounter(writesPosition));
        }
        if (writesPosition) {
            chain = chain.then(warnIfUnpositionedEventsExist(eventStoreCollectionName, mongoTemplate));
        }

        // SessionSynchronization must be ALWAYS for TransactionTemplate to work with MongoTemplate. See
        // https://docs.spring.io/spring-data/mongodb/docs/current/reference/html/#mongo.transactions.transaction-template
        mongoTemplate.setSessionSynchronization(ALWAYS);

        return chain;
    }

    // Runs after the (dcbTags, position) index exists, since the lookup is hinted on it. A failed check only logs, and
    // the collection is taken before the check, so a hook that moves the event collection fails startup.
    // The indexes are listed only when a stream event exists, so a collection without one needs no listIndexes privilege.
    private Mono<Void> warnOnPositionedStreamEventsWithoutDcbTagsIndex(String eventStoreCollectionName) {
        return startup.apply(eventStoreCollectionName)
                .flatMap(collection -> Mono.from(collection.find(DcbTagsIndexCheck.positionedStreamEvent())
                                .hint(DcbTagsIndexCheck.hint())
                                .min(DcbTagsIndexCheck.min())
                                .max(DcbTagsIndexCheck.max())
                                .limit(1)
                                .projection(Projections.include(ID))
                                .first())
                        .flatMap(positionedStreamEvent -> Flux.from(collection.listIndexes()).collectList())
                        .flatMap(indexes -> Mono.justOrEmpty(DcbTagsIndexCheck.warningFor(eventStoreCollectionName, indexes)))
                        .onErrorResume(RuntimeException.class, e -> {
                            LOGGER.warn(DcbTagsIndexCheck.checkFailedMessage(eventStoreCollectionName), e);
                            return Mono.empty();
                        }))
                .doOnNext(LOGGER::warn)
                .then();
    }

    // Startup guard: when this store writes position but the event collection already has events without one, those
    // events are invisible to position-based catch-up. Warns, or fails when configured, so nobody silently runs with
    // un-backfilled history.
    private Mono<Void> warnIfUnpositionedEventsExist(String eventStoreCollectionName, ReactiveMongoTemplate mongoTemplate) {
        return hasAny(eventStoreCollectionName, Filters.exists(OccurrentCloudEventExtension.POSITION, false)).flatMap(hasUnpositionedEvents -> {
            if (!hasUnpositionedEvents) {
                return Mono.empty();
            }
            if (requireBackfilledPosition) {
                return Mono.error(PositionBackfillValidator.unpositionedEventsExist(eventStoreCollectionName));
            }
            LOGGER.warn(PositionBackfillValidator.unpositionedEventsMessage(eventStoreCollectionName));
            return Mono.empty();
        });
    }

    // The collections the startup checks read. A store that serves DCB reads them like every DCB command does, from its
    // own database with only the hook's settings, so a hook can't make a check pass over history it never reads. A store
    // without DCB reads through the template, as its stream commands do. Every startup read then goes to the primary with
    // majority read concern, whatever the hook or the template sets, and failOnWrongCounter reads everything once at local
    // read concern before its pass at majority. Each pass reads the events first and the counter last, which is
    // inferred to give a counter read at least as recent as the event reads while one primary answers both at one read
    // concern. No test runs an append between them.
    private Function<String, Mono<MongoCollection<Document>>> startupCollections(ReactiveMongoTemplate mongoTemplate, boolean dcbEnabled) {
        Function<String, Mono<MongoCollection<Document>>> collections;
        if (dcbEnabled) {
            OneDatabase own = new OneDatabase(requireNonNull(mongoTemplate.getMongoDatabaseFactory().getMongoDatabase().block()), null);
            collections = name -> Mono.fromSupplier(() -> own.collection(name));
        } else {
            collections = name -> mongoTemplate.execute(name, Mono::just).next();
        }
        return name -> collections.apply(name).map(collection -> collection.withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY));
    }

    // A client session can rule out a second client. When the clients differ, compare the collections on
    // the primary. Separate deployments can have the same replica set name, host names and ports.
    private Mono<Void> refusePreparedCollectionsOfAnotherDeployment() {
        return Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getMongoDatabase())
                .flatMapMany(database -> Flux.fromIterable(storeCollectionNames())
                        .concatMap(name -> verifyCollection(database.getCollection(name))))
                .then();
    }

    private Mono<Void> verifyCollection(MongoCollection<Document> own) {
        MongoCollection<Document> prepared = preparedAsTheTemplate(own);
        if (!own.getNamespace().equals(prepared.getNamespace())) {
            return Mono.error(new NotTheStoresCollection(mongoTemplate, own.getNamespace(), prepared.getNamespace()));
        }
        if (prepared == own) {
            return Mono.empty();
        }
        return sameClient(own, prepared).flatMap(same -> {
            if (same) {
                return Mono.empty();
            }
            return Mono.zip(catalogEntries(own), catalogEntries(prepared))
                    .onErrorMap(e -> new NotTheStoresCollection(own.getNamespace(), mongoTemplate, e))
                    .flatMap(entries -> !entries.getT1().isEmpty() && entries.getT1().equals(entries.getT2())
                            ? Mono.empty() : Mono.error(new NotTheStoresCollection(own.getNamespace(), mongoTemplate, null)));
        });
    }

    private List<String> storeCollectionNames() {
        List<String> names = new ArrayList<>(List.of(eventStoreCollectionName));
        if (writesPosition() || requireRepairedEvents) {
            names.add(dcbPositionCollectionName);
        }
        if (eventStoreCapabilities.contains(DCB)) {
            names.add(dcbCheckpointCollectionName);
        }
        return names;
    }

    private Mono<Boolean> sameClient(MongoCollection<Document> own, MongoCollection<Document> prepared) {
        return Mono.defer(() -> mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build()))
                .onErrorResume(RuntimeException.class, e -> Mono.empty())
                .flatMap(started -> Mono.usingWhen(Mono.just(started),
                        session -> probe(own, session).then(probe(prepared, session)).thenReturn(true),
                        session -> Mono.fromRunnable(session::close)))
                .defaultIfEmpty(false)
                .onErrorResume(RuntimeException.class, e -> NotTheStoresCollection.isSessionOfAnotherClient(e)
                        ? Mono.just(false) : Mono.error(translated(e)));
    }

    private Mono<Document> probe(MongoCollection<Document> collection, ClientSession session) {
        return Mono.defer(() -> Mono.from(collection.withReadPreference(ReadPreference.primary())
                .find(session).limit(1).projection(Projections.include(ID)).first()));
    }

    // A restore can preserve the UUID, so compare the storage identifier on each primary too.
    private Mono<Set<BsonDocument>> catalogEntries(MongoCollection<Document> collection) {
        List<Document> pipeline = List.of(new Document("$listCatalog", new Document()),
                new Document("$project", new Document("uuid", "$md.options.uuid").append("ident", 1).append(ID, 0)));
        var entries = collection.withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.LOCAL)
                .aggregate(pipeline, BsonDocument.class);
        return Flux.from(entries).map(this::checkedEntry).collect(Collectors.toSet());
    }

    private BsonDocument checkedEntry(BsonDocument entry) {
        if (!entry.isBinary("uuid") || entry.getBinary("uuid").getData().length != 16 || !entry.isString("ident")) {
            throw new IllegalStateException("Missing collection UUID or storage identifier in $listCatalog");
        }
        return entry;
    }

    private Mono<Boolean> hasAny(String collectionName, Bson filter) {
        return startup.apply(collectionName)
                .flatMap(collection -> Mono.from(collection.find(filter).limit(1).projection(Projections.include(ID)).first()))
                .hasElement()
                .onErrorMap(RuntimeException.class, this::translated);
    }

    // Warns, or errors when requireRepairedEvents is set, when the collection holds events whose position or tag
    // index is wrong. The warning looks for a string position only, what updateEvent wrote before 0.34.0, which reads no
    // index keys on a store that was never damaged. requireRepairedEvents refuses every event whose position is not a
    // positive integer and every event whose tag fields are not what an append writes, at the cost of a collection
    // scan. failOnWrongCounter checks the counter.
    private Mono<Void> warnOrFailOnEventsDamagedByUpdateEvent(String eventStoreCollectionName) {
        Bson damaged = requireRepairedEvents ? UpdateEventDamage.wrongPositionOrTagIndex() : UpdateEventDamage.positionStoredAsString();
        return hasAny(eventStoreCollectionName, damaged).flatMap(hasDamagedEvents -> {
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

    // Errors when the position counter is missing, holds a value no writer stores, or is below the highest numeric
    // position or the highest position stored as a string, as UpdateEventDamage.counterRefusal decides. It reads the
    // highest numeric position, the highest string position and then the counter on the primary, see
    // startupCollections. It reads them twice, with local read concern and then with majority read concern, and
    // errors when either set fails. So it refuses a counter lowered on the primary by a write that hasn't reached a
    // majority yet. It proves only what those reads show, which is a counter that exists, is an int32 or an int64 of
    // 0 or more, and is at least the highest numeric position and the highest string that converts to a long. It can't
    // see a counter lowered after startup, or a position a consumer recorded from a reservation whose append failed.
    // Occurrent's own writers raise the counter before a position becomes visible and nothing in Occurrent lowers it,
    // so a counter that ends up below a position needs a write from outside Occurrent, such as a restore or a copy.
    // With no positioned event no counter is needed, so only requireRepairedEvents reads the counter then, to refuse a
    // value no writer stores. UpdateEventDamage.counterMissing says why the events are read first. A store that writes
    // position hints both event reads on the position index, so it walks that index from its highest number and reads
    // only its string keys, instead of scanning the collection. With string positions the string read fetches every
    // event that has one, and no test measures that on a large collection. A store that writes no position reads no string
    // position here, since this check runs on it only under requireRepairedEvents, which refuses a string position
    // before this check.
    private Mono<Void> failOnWrongCounter(boolean writesPosition) {
        return failOnWrongCounterAt(writesPosition, ReadConcern.LOCAL).then(Mono.defer(() -> failOnWrongCounterAt(writesPosition, ReadConcern.MAJORITY)));
    }

    private Mono<Void> failOnWrongCounterAt(boolean writesPosition, ReadConcern readConcern) {
        Function<String, Mono<MongoCollection<Document>>> collections = name -> startup.apply(name).map(collection -> collection.withReadConcern(readConcern));
        Bson positionIndex = Indexes.ascending(OccurrentCloudEventExtension.POSITION);
        return collections.apply(eventStoreCollectionName)
                .flatMap(collection -> {
                    FindPublisher<Document> highest = collection.find(UpdateEventDamage.positionIsANumber())
                            .sort(com.mongodb.client.model.Sorts.descending(OccurrentCloudEventExtension.POSITION))
                            .limit(1)
                            .projection(Projections.include(OccurrentCloudEventExtension.POSITION));
                    Mono<Optional<Document>> highestPositioned = Mono.from((writesPosition ? highest.hint(positionIndex) : highest).first())
                            .map(Optional::of)
                            .defaultIfEmpty(Optional.empty());
                    Mono<Optional<Document>> highestStoredAsString = (writesPosition
                            ? Mono.from(collection.aggregate(UpdateEventDamage.highestPositionStoredAsString()).hint(positionIndex).first())
                            : Mono.<Document>empty())
                            .map(Optional::of)
                            .defaultIfEmpty(Optional.empty());
                    // One after the other, so the string read comes after the numeric one and the counter after both
                    return highestPositioned.flatMap(numeric -> highestStoredAsString.map(string -> List.of(numeric, string)));
                })
                .flatMap(highest -> (highest.get(0).isEmpty() && highest.get(1).isEmpty() && !requireRepairedEvents
                        ? Mono.<Document>empty()
                        : collections.apply(dcbPositionCollectionName).flatMap(collection -> Mono.from(collection.find(Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID)).first())))
                        .map(Optional::of)
                        .defaultIfEmpty(Optional.empty())
                        .mapNotNull(counter -> UpdateEventDamage.counterRefusal(eventStoreCollectionName, dcbPositionCollectionName,
                                highest.get(0).orElse(null), highest.get(1).orElse(null), counter.orElse(null))))
                .onErrorMap(RuntimeException.class, this::translated)
                .flatMap(Mono::<Void>error);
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

        return recordingAWriteInABoundSession(mongoTemplate.remove(streamIdEqualTo(streamId), eventStoreCollectionName).then());
    }

    @Override
    public Mono<Void> deleteEvent(String cloudEventId, URI cloudEventSource) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(cloudEventId, "Cloud event id cannot be null");
        requireNonNull(cloudEventSource, "Cloud event source cannot be null");

        return recordingAWriteInABoundSession(mongoTemplate.remove(Query.query(where("id").is(cloudEventId).and("source").is(cloudEventSource)), eventStoreCollectionName).then());
    }

    @Override
    public Mono<Void> delete(Filter filter) {
        if (!eventStoreCapabilities.contains(STREAM)) {
            return Mono.error(capabilityError(STREAM));
        }
        requireNonNull(filter, "Filter cannot be null");
        final Query query = FilterConverter.convertFilterToQuery(timeRepresentation, filter);
        return recordingAWriteInABoundSession(mongoTemplate.remove(query, eventStoreCollectionName).then());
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

        return recordingAWriteInABoundSession(transactionalOperator.transactional(logic.apply(updateFunction)));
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

    // Its own type so the template's exception translation passes it through unchanged, and no fallback or conflict
    // check takes it for a failed command
    private static final class NotTheStoresCollection extends IllegalStateException {
        // The assertion the driver fails a command with when its session comes from another client than its collection
        // (ClientSessionHelper.withClientSession, 5.8.0)
        private static final String SESSION_OF_ANOTHER_CLIENT = "state should be: ClientSession from same MongoClient";

        NotTheStoresCollection(ReactiveMongoTemplate template, MongoNamespace expected, MongoNamespace prepared) {
            super(template.getClass().getName() + ".prepareCollection returns " + expected + " as " + prepared
                  + ", and a DCB command must run on the database and collection its consistency token names. Route to another database with a ReactiveMongoDatabaseFactory instead.");
        }

        private NotTheStoresCollection(ReactiveMongoTemplate template, IllegalStateException driverRefusal) {
            super(template.getMongoDatabaseFactory().getClass().getName() + " gives one DCB command a session of another MongoClient than its database, and every DCB command of one read, append or catch-up must run through one client. Have the ReactiveMongoDatabaseFactory answer one client for the sessions and databases of one operation.", driverRefusal);
        }

        private NotTheStoresCollection(MongoNamespace collection, ReactiveMongoTemplate template, @Nullable Throwable cause) {
            super(template.getClass().getName() + ".prepareCollection returned " + collection
                  + " but the store cannot verify that both clients reach the same collection. "
                  + "Apply settings to the supplied collection or check that both clients can read its $listCatalog entry on the same deployment.", cause);
        }

        static @Nullable NotTheStoresCollection ofAnotherClient(ReactiveMongoTemplate template, RuntimeException e) {
            return isSessionOfAnotherClient(e) ? new NotTheStoresCollection(template, (IllegalStateException) e) : null;
        }

        static boolean isSessionOfAnotherClient(Throwable e) {
            return e instanceof IllegalStateException refusal && SESSION_OF_ANOTHER_CLIENT.equals(refusal.getMessage());
        }
    }
}
