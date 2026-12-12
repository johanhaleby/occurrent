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

package org.occurrent.eventstore.mongodb.spring.blocking;

import com.mongodb.ClientSessionOptions;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoNamespace;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.MongoException;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import com.mongodb.client.model.WriteModel;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.v1.CloudEventV1;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.NullUnmarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.cloudevents.OccurrentExtensionGetter;
import org.occurrent.condition.Condition;
import org.occurrent.eventstore.api.*;
import org.occurrent.eventstore.api.WriteCondition.StreamVersionWriteCondition;
import org.occurrent.eventstore.api.blocking.*;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.eventstore.api.dcb.*;
import org.occurrent.eventstore.api.dcb.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.dcb.internal.DcbCatchupReads;
import org.occurrent.eventstore.api.dcb.internal.DcbMarkerVersionsSupport;
import org.occurrent.eventstore.api.internal.PositionBackfillValidator;
import org.occurrent.eventstore.api.internal.UpdateEventRepairValidator;
import org.occurrent.eventstore.api.internal.StreamReadFilterToFilterMapper;
import org.occurrent.eventstore.api.internal.StreamReadFilterValidator;
import org.occurrent.eventstore.api.internal.UpdateEventFunctionValidator;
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
import org.occurrent.eventstore.mongodb.internal.MongoExceptionTranslator.WriteContext;
import org.occurrent.eventstore.mongodb.internal.OperationTimeLiveStart;
import org.occurrent.eventstore.mongodb.internal.StreamVersionDiff;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.spring.filterqueryconversion.internal.DriverFind;
import org.occurrent.mongodb.spring.filterqueryconversion.internal.FilterConverter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.RetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Sort;
import org.springframework.data.mapping.MappingException;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.MongoDatabaseUtils;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.convert.QueryMapper;
import org.springframework.data.mongodb.core.mapping.event.AfterConvertEvent;
import org.springframework.data.mongodb.core.mapping.event.AfterLoadEvent;
import org.springframework.data.mongodb.core.mapping.event.MongoMappingEvent;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static java.util.Objects.requireNonNull;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_ID;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.STREAM_VERSION;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.SortBy.SortDirection.ASCENDING;
import static org.occurrent.eventstore.mongodb.dcb.internal.DcbDocumentMapper.DCB_TAGS_INDEX_FIELD;
import static org.occurrent.eventstore.mongodb.internal.MongoExceptionTranslator.isDuplicateKeyErrorOnStreamVersionIndex;
import static org.occurrent.eventstore.mongodb.internal.MongoExceptionTranslator.translateException;
import static org.occurrent.eventstore.mongodb.internal.OccurrentCloudEventMongoDocumentMapper.convertToDocument;
import static org.occurrent.functionalsupport.internal.FunctionalSupport.autoClose;
import static org.occurrent.functionalsupport.internal.FunctionalSupport.mapWithIndex;
import static org.occurrent.mongodb.spring.sortconversion.internal.SortConverter.convertToSpringSort;
import static org.springframework.data.domain.Sort.Direction.DESC;
import static org.springframework.data.mongodb.SessionSynchronization.ALWAYS;
import static org.springframework.data.mongodb.SessionSynchronization.NEVER;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * This is an {@link EventStore} that stores events in MongoDB using Spring's {@link MongoTemplate}.
 * It also supports the {@link EventStoreOperations} and {@link EventStoreQueries} contracts.
 * <p>
 * By default, only stream-based event-store operations are enabled. Configure
 * {@link EventStoreConfig.Builder#eventStoreCapabilities(Set)} to enable DCB, or to enable both stream and DCB
 * operations. Occurrent creates missing indexes for enabled capabilities, but it never removes indexes automatically.
 * For large production collections, create new indexes out-of-band before enabling a new capability.
 * <p>
 * A DCB read that asks for marker versions runs in a read-only snapshot transaction of its own, on a session from the
 * template's {@link org.springframework.data.mongodb.MongoDatabaseFactory}, bounded by
 * {@link EventStoreConfig.Builder#markerVersionsCommitTimeout(Duration)}. Inside a Spring-managed transaction it reports
 * no marker versions, since that transaction's writes may still abort, and a read after marker versions is refused.
 * {@link org.occurrent.eventstore.api.dcb.DcbReadOptions} can say the read is the first operation of the transaction.
 * The store then reads the versions in that transaction on a replica set, and in a read-only snapshot transaction of
 * its own anywhere else. It can also say the caller confirms an append before saving. With synchronization active, no
 * transaction and no session bound, a DCB read, {@code exists} and {@code count} run in a session of the store's own and
 * bind nothing, with or without that mark. With synchronization active and a session already bound, a read with that
 * mark reports no versions. So does a read without it once a
 * store on the same database factory has written in that session, and a read after marker versions is refused there.
 * Without such a write in the bound session, a read without the mark reads in a snapshot transaction of its own. That
 * rests on nothing else writing event or marker documents through the template in that session. The store answers
 * {@link DcbAppendConfirmation} with a majority read on the primary, in a session of its own. On a template from
 * {@link MongoTemplate#withSession(ClientSession)} whose synchronization is {@code NEVER}, a stream {@code write} joins a
 * transaction started on that session. The position reservation and the counter read of {@code readInPositionOrder} run
 * in a session of the store's own, and a DCB append never joins that transaction. Such a store isn't supported for DCB
 * snapshot deciders.
 */
@NullMarked
public class SpringMongoEventStore implements EventStore, EventStoreOperations, EventStoreQueries, ReadEventStreamWithFilter, DcbEventStore, PositionOrderedReader, DcbAppendConfirmation, CatchupReads, DcbCatchupReads, DcbSynchronousDispatchTransaction {

    private static final Logger log = LoggerFactory.getLogger(SpringMongoEventStore.class);

    private static final String ID = "_id";

    // Sessions bound to a synchronization that a write of the store ran in, by identity, let go with the session
    private static final Set<Object> BOUND_SESSIONS_WRITTEN_IN = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

    private final MongoTemplate mongoTemplate;
    private final String eventStoreCollectionName;
    private final String dcbPositionCollectionName;
    private final String dcbCheckpointCollectionName;
    private final TimeRepresentation timeRepresentation;
    private final TransactionTemplate transactionTemplate;
    private final Function<Query, Query> queryOptions;
    private final Function<Query, Query> readOptions;
    private final Set<EventStoreCapability> eventStoreCapabilities;
    private final DcbStreamIdGenerator dcbStreamIdGenerator;
    private final boolean streamPositionEnabled;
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
     * Create a new instance of {@code SpringBlockingMongoEventStore}
     *
     * @param mongoTemplate The {@link MongoTemplate} that the {@code SpringBlockingMongoEventStore} will use
     * @param config        The {@link EventStoreConfig} that will be used
     */
    public SpringMongoEventStore(MongoTemplate mongoTemplate, EventStoreConfig config) {
        requireNonNull(mongoTemplate, MongoTemplate.class.getSimpleName() + " cannot be null");
        requireNonNull(config, EventStoreConfig.class.getSimpleName() + " cannot be null");
        this.mongoTemplate = mongoTemplate;
        this.queryMapper = new QueryMapper(mongoTemplate.getConverter());
        this.eventStoreCollectionName = config.eventStoreCollectionName;
        this.dcbPositionCollectionName = DcbMarkerModel.positionCollectionName(eventStoreCollectionName);
        this.dcbCheckpointCollectionName = DcbMarkerModel.checkpointCollectionName(eventStoreCollectionName);
        this.transactionTemplate = config.transactionTemplate;
        PlatformTransactionManager transactionManager = transactionTemplate.getTransactionManager();
        // A template without a manager fails on its first transaction anyway
        if (transactionManager != null && !(transactionManager instanceof CommitRetryingMongoTransactionManager)) {
            log.warn("The transaction manager of this SpringMongoEventStore is a {}, which does not send a commit again when MongoDB cannot say whether it succeeded. " +
                            "An append that may have been saved is then reported as a failure, and retrying it can write its events twice. " +
                            "Use a {} instead.", transactionManager.getClass().getName(), CommitRetryingMongoTransactionManager.class.getSimpleName());
        }
        this.timeRepresentation = config.timeRepresentation;
        this.queryOptions = config.queryOptions;
        this.readOptions = config.readOptions;
        this.eventStoreCapabilities = config.eventStoreCapabilities;
        Function<String, MongoCollection<Document>> startup = startupCollections(mongoTemplate, eventStoreCapabilities.contains(DCB));
        this.dcbStreamIdGenerator = config.dcbStreamIdGenerator;
        this.streamPositionEnabled = resolveStreamPositionEnabled(config, eventStoreCollectionName, mongoTemplate, startup);
        this.resumeFromMarkerVersions = config.resumeFromMarkerVersions;
        this.spreadTypeMarkerWrites = config.spreadTypeMarkerWrites;
        this.markerVersionsTransactionOptions = DcbMarkerVersionsDocuments.readOnlySnapshotTransactionOptions(config.markerVersionsCommitTimeout);
        this.markerVersionsCommitTimeout = config.markerVersionsCommitTimeout;
        boolean dcbEnabled = eventStoreCapabilities.contains(DCB);
        if (dcbEnabled && !resumeFromMarkerVersions) {
            log.warn("resumeFromMarkerVersions is off for this event store, so DCB reads report no marker versions and DCB reads after marker versions are refused.");
        }
        this.deployment = dcbEnabled ? MongoDeployment.detect(mongoTemplate::executeCommand) : MongoDeployment.OTHER;
        initializeEventStore(eventStoreCollectionName, dcbPositionCollectionName, dcbCheckpointCollectionName, eventStoreCapabilities, streamPositionEnabled, mongoTemplate);
        refusePreparedCollectionsOfAnotherDeployment(config.requireRepairedEvents);
        // After the indexes exist, since the probe is hinted on one, and on the store's own collection like the checks below
        if (dcbEnabled && !eventStoreCapabilities.contains(STREAM)) {
            warnOnPositionedStreamEventsWithoutDcbTagsIndex(startup.apply(eventStoreCollectionName), eventStoreCollectionName);
        }
        // Before the unpositioned check, which throws when requireBackfilledPosition is set. An event whose
        // position updateEvent dropped has no position field either, so that check would fail startup
        // naming the position backfill, and backfilling such an event assigns a wrong position for good.
        // requireRepairedEvents runs the damage check on a store that writes no position too, since the two ways
        // that happens are withoutStreamPosition() and the resolver turning position off over unpositioned
        // history, and an operator who asked to be refused meant both.
        if (writesPosition() || config.requireRepairedEvents) {
            warnOrFailOnEventsDamagedByUpdateEvent(eventStoreCollectionName, mongoTemplate, startup, config.requireRepairedEvents);
            // After the indexes exist, since a store that writes position hints the lookup on the position index
            failOnWrongCounter(startup, config.requireRepairedEvents);
        }
        if (writesPosition()) {
            checkForUnpositionedEvents(eventStoreCollectionName, mongoTemplate, startup, config.requireBackfilledPosition);
        }
    }

    @Override
    public EventStream<CloudEvent> read(String streamId, int skip, int limit) {
        requireStreamCapability();
        final EventStream<Document> eventStream = readEventStream(streamId, null, skip, limit);
        return requireNonNull(eventStream).map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
    }

    @SuppressWarnings("ConstantConditions")
    @Override
    public WriteResult write(String streamId, WriteCondition writeCondition, List<CloudEvent> events) {
        requireStreamCapability();
        if (writeCondition == null) {
            throw new IllegalArgumentException(WriteCondition.class.getSimpleName() + " cannot be null");
        }

        rejectDcbTaggedEvents(events);

        // Reserve the position block outside the transaction, like DCB does (see reservePositions), so the shared
        // counter does not become a transaction write-write conflict. The block is reused across retries, and a write
        // that never commits abandons it, so positions may have gaps. Reserve only when the store writes position and
        // there is at least one event.
        final long firstReservedPosition;
        if (writesPosition() && !events.isEmpty()) {
            firstReservedPosition = reservePositions(new OneDatabase(mongoTemplate.getMongoDatabaseFactory().getMongoDatabase(), null), events.size(), null);
        } else {
            firstReservedPosition = 0;
        }
        // Minted once, outside the retry, and reused across attempts like the reserved position block. Absent when
        // there is nothing to stamp it on, so a call that persists no events reports no append id (ADR 132, decision 4).
        final Optional<AppendId> appendId = events.isEmpty() ? Optional.empty() : Optional.of(AppendId.mint());

        TransactionCallback<StreamVersionDiff> writeLogic = transactionStatus -> {
            long currentStreamVersion = currentStreamVersion(streamId);

            if (!isFulfilled(currentStreamVersion, writeCondition)) {
                throw new WriteConditionNotFulfilledException(streamId, currentStreamVersion, writeCondition);
            }

            List<Document> cloudEventDocuments = convertCloudEventsToDocuments(streamId, events.stream(), currentStreamVersion);

            final long newStreamVersion;
            if (!cloudEventDocuments.isEmpty()) {
                if (writesPosition()) {
                    // Stamp the positions reserved outside the transaction (above), the same way DCB does, so stream
                    // and DCB events share one sequence.
                    long position = firstReservedPosition;
                    for (Document document : cloudEventDocuments) {
                        PositionDocumentMapper.addPosition(document, position);
                        position++;
                    }
                }
                appendId.ifPresent(id -> {
                    String appendIdValue = id.toString();
                    for (Document document : cloudEventDocuments) {
                        document.put(OccurrentCloudEventExtension.APPEND_ID, appendIdValue);
                    }
                });
                insertAll(streamId, currentStreamVersion, writeCondition, cloudEventDocuments);
                newStreamVersion = cloudEventDocuments.getLast().getLong(STREAM_VERSION);
            } else {
                newStreamVersion = currentStreamVersion;
            }
            return new StreamVersionDiff(currentStreamVersion, newStreamVersion);
        };

        // Retried only when this store owns the transaction. Joined to a caller's transaction, a thrown
        // WriteConditionNotFulfilledException marks it rollback-only, so a further attempt would participate in a
        // transaction whose inner commit is a no-op and could report a success the caller cannot keep. See ADR 0074.
        StreamVersionDiff streamVersion = recordingAWriteInABoundSession(() -> retryOnlyWhenThisStoreOwnsTheTransaction(
                RetryStrategy.retry().retryIf(e -> e instanceof WriteConditionNotFulfilledException && writeCondition.isAnyStreamVersion()),
                () -> transactionTemplate.execute(writeLogic)));
        return new WriteResult(streamId, streamVersion.oldStreamVersion, streamVersion.newStreamVersion, appendId);
    }

    @Override
    public WriteResult write(String streamId, List<CloudEvent> events) {
        return write(streamId, StreamVersionWriteCondition.any(), events);
    }

    @Override
    public DcbEventStream read(DcbCriteria criteria, DcbReadOptions options) {
        requireDcbOperation();
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        // Every command of the read runs on this database, the one its token names
        MongoDatabase database = mongoTemplate.getMongoDatabaseFactory().getMongoDatabase();
        ClientSession before = identifiedCallerTransactionSession();
        DcbTokenProvenance.Generation generation = before == null ? null : readableTransaction(before);
        DcbEventStream stream = options.versionsRequested() ? readWithMarkerVersions(criteria, options, database) : readWithoutMarkerVersions(criteria, options, database);
        // With no transaction bound before the read, one bound while it read is the one it read in.
        // The token holds what the caller's transaction saw, so it can only be used in that transaction.
        ClientSession after = identifiedCallerTransactionSession();
        return stampedAfterRead(stream, generation, after == null ? null : readableTransaction(after));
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

    // Recorded on a token read outside a caller's transaction, and what an append compares such a token with. Named
    // after the database the read or append took, the one every command of that operation runs on
    private DcbTokenProvenance.Owned ownedBy(MongoDatabase database, ClientSession session) {
        return new DcbTokenProvenance.Owned(DcbTokenProvenance.namespace(database.getName(), eventStoreCollectionName), session.getOriginator());
    }

    // Null only when no transaction is in force for the session the template's commands run in, so a token marked as
    // read outside a transaction really was read outside one
    private @Nullable ClientSession identifiedCallerTransactionSession() {
        ClientSession session = callerTransactionSession();
        DcbTokenProvenance.requireIdentifiedTransaction(session != null, mongoTemplate.getMongoDatabaseFactory().isTransactionActive());
        return session;
    }

    // The session of the transaction bound for this store's database factory, which the template's commands run in, or
    // null when none with a transaction in force is bound. It binds nothing.
    private @Nullable ClientSession callerTransactionSession() {
        ClientSession session = boundSession();
        return session != null && session.hasActiveTransaction() ? session : null;
    }

    // The session bound for this store's database factory, which the template's commands run in, with or without a
    // transaction. It binds nothing.
    private @Nullable ClientSession boundSession() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            return null;
        }
        Object holder = TransactionSynchronizationManager.getResource(mongoTemplate.getMongoDatabaseFactory());
        return holder != null && DcbTokenProvenance.sessionOfSpringResourceHolder(holder) instanceof ClientSession session ? session : null;
    }

    private DcbTokenProvenance.Generation readableTransaction(ClientSession session) {
        DcbTokenProvenance.requireReadableTransaction(session.getTransactionOptions(), deployment);
        return DcbTokenProvenance.Generation.of(session);
    }

    private boolean readsAtOnePointInTime(@Nullable ClientSession session) {
        return session != null && DcbTokenProvenance.readsAtOnePointInTime(session.getTransactionOptions(), deployment);
    }

    // Bound to the session of the transaction in force on this store's database, the one the token check reads. A
    // transaction on another resource gets a session bound the way the template binds one on
    // SessionSynchronization.ALWAYS, whatever the template is set to.
    private ClientSession sessionInTransaction() {
        ClientSession session = callerTransactionSession();
        if (session != null) {
            return session;
        }
        try {
            MongoDatabaseUtils.getDatabase(mongoTemplate.getMongoDatabaseFactory(), ALWAYS);
        } catch (RuntimeException e) {
            // Spring looks a database up after it binds the session. The store doesn't use that database, so its
            // failure doesn't fail the command once a session is bound.
            if (callerTransactionSession() == null) {
                throw e;
            }
        }
        session = callerTransactionSession();
        if (session == null) {
            throw new IllegalStateException("No transaction is in force on the event store's database, so a DCB operation that needs one can't run its commands in it. "
                    + "Give the store a TransactionTemplate whose manager opens or joins a transaction with transaction synchronization on.");
        }
        return session;
    }

    // Binds a session where the template's session synchronization binds one for its first command, so a read through the
    // driver runs in the session a read through the template would. Sends no command. The database the template looks up
    // after binding is dropped, so its failure doesn't fail the read. When nothing gets bound, the read takes a session of
    // its own.
    private @Nullable ClientSession sessionTheTemplateBinds() {
        ClientSession bound = boundSession();
        if (bound != null) {
            return bound;
        }
        try {
            mongoTemplate.execute(database -> null);
        } catch (RuntimeException e) {
            // Dropped with the database it was looking up
        }
        return boundSession();
    }

    // Also the full read a read with versions falls back to
    private DcbEventStream readWithoutMarkerVersions(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        ClientSession caller = callerTransactionSession();
        if (caller != null) {
            return readInCallerTransaction(new OneDatabase(database, caller), criteria, options);
        }
        // Without synchronization the template binds nothing, and the read takes one session for all its commands, whose
        // client the token names. So does a read where the template would bind a session and the store doesn't want it to.
        if (templateWouldBindASession() || !TransactionSynchronizationManager.isSynchronizationActive()) {
            return readOnSessionOfItsOwn(criteria, options, database);
        }
        ClientSession bound = sessionTheTemplateBinds();
        if (bound == null) {
            // Where the template would run without a session
            return readOnSessionOfItsOwn(criteria, options, database);
        }
        if (bound.hasActiveTransaction()) {
            return readInCallerTransaction(new OneDatabase(database, bound), criteria, options);
        }
        OneDatabase asTheTemplate = new OneDatabase(database, bound);
        return readWithoutMarkerVersions(criteria, options, () -> consistencyToken(criteria, asTheTemplate), () -> positionOf(asTheTemplate), asTheTemplate, queryOptions, false);
    }

    // At the read preference a read through the template would use. Where no session can start, the read runs without
    // one on the store's database, as 0.34.0 did, and no append accepts its token since its client isn't known.
    private DcbEventStream readOnSessionOfItsOwn(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        ClientSession started;
        try {
            started = sessionBindingNothing();
        } catch (RuntimeException e) {
            OneDatabase withoutSession = new OneDatabase(database, null);
            return readWithoutMarkerVersions(criteria, options, () -> consistencyToken(criteria, withoutSession), () -> positionOf(withoutSession), withoutSession, queryOptions, false);
        }
        try (ClientSession session = started) {
            OneDatabase inSession = new OneDatabase(database, session);
            return readWithoutMarkerVersions(criteria, options, () -> consistencyToken(criteria, inSession), () -> positionOf(inSession), inSession, queryOptions, false);
        }
    }

    // With synchronization active and no transaction or session bound for this store's database, a command through the
    // template binds a session transaction at the default options, which stays bound until the caller's scope ends
    private boolean templateWouldBindASession() {
        return TransactionSynchronizationManager.isSynchronizationActive()
                && !TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.getResource(mongoTemplate.getMongoDatabaseFactory()) == null;
    }

    // A session of the store's own that nothing binds. Causally consistent so the events read waits on a commit still
    // prepared on their shard that the markers read already shows.
    private ClientSession sessionBindingNothing() {
        return mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build());
    }

    // The collection as the template's prepareCollection returns it, which applies the read preference set on the
    // template and whatever a subclass that overrides it sets. MongoTemplate has no public way to apply it, so this calls
    // the protected method. It resolves no database and binds no session.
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

    // Follow MongoTemplate.ReadDocumentCallback so a listener can upcast an event without a second query
    // outside the session that read it.
    private Document applyReadCallbacks(Document document, String collectionName) {
        try {
            maybeEmitEvent.invoke(mongoTemplate, new AfterLoadEvent<>(document, Document.class, collectionName));
            var reader = mongoTemplate.getConverter();
            Document read = reader.read(Document.class, document);
            if (read == null) {
                throw new MappingException("EntityReader %s returned null".formatted(reader));
            }
            maybeEmitEvent.invoke(mongoTemplate, new AfterConvertEvent<>(document, read, collectionName));
            return (Document) requireNonNull(maybeCallAfterConvert.invoke(mongoTemplate, read, document, collectionName));
        } catch (InvocationTargetException e) {
            throw e.getCause() instanceof RuntimeException cause ? cause : new IllegalStateException(e.getCause());
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Method templateMethod(String name, Class<?>... parameterTypes) {
        try {
            Method method = MongoTemplate.class.getDeclaredMethod(name, parameterTypes);
            method.setAccessible(true);
            return method;
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Cannot call MongoTemplate." + name, e);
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

    @Override
    public DcbTokenProvenance.@Nullable Generation transactionInForce() {
        ClientSession bound = callerTransactionSession();
        return bound == null ? null : DcbTokenProvenance.Generation.of(bound);
    }

    @Override
    public void requireTransactionForSynchronousDispatch(boolean openedByExecutor, @Nullable Object inForceBeforeExecutor) {
        requireDcbOperation();
        ClientSession bound = callerTransactionSession();
        DcbTokenProvenance.requireTransactionForSynchronousDispatch(openedByExecutor, inForceBeforeExecutor, bound == null ? null : DcbTokenProvenance.Generation.of(bound), bound == null ? null : bound.getTransactionOptions(), deployment);
    }

    // The markers, the counter and the events are read in the session of the caller's transaction itself, not wherever
    // the template's session synchronization would send them. The explicit bounds alone select, so the transaction reads
    // back its own events, whose positions are above the counter it read.
    private DcbEventStream readInCallerTransaction(OneDatabase inTransaction, DcbCriteria criteria, DcbReadOptions options) {
        return readWithoutMarkerVersions(criteria, options, () -> consistencyToken(criteria, inTransaction), () -> positionOf(inTransaction), inTransaction, queryOptions, true);
    }

    // The token, the head, the database and the query options are passed in so a catch-up read scope, or a read in a session
    // the store opened, can read all of them through that session
    private DcbEventStream readWithoutMarkerVersions(DcbCriteria criteria, DcbReadOptions options, Supplier<DcbConsistencyToken> consistencyToken, LongSupplier currentPosition, OneDatabase database, Function<Query, Query> readQueryOptions, boolean inCallerTransaction) {
        // Snapshot the consistency token BEFORE reading the events. If an append commits between these two reads, the
        // events may include it while the token does not, which only makes a later conditional append over-cautious (a
        // false conflict that retries) rather than miss the conflict.
        DcbConsistencyToken readToken = consistencyToken.get();
        long highWatermark = currentPosition.getAsLong();
        // In a transaction every event above the counter it read is its own
        long readUpTo = inCallerTransaction ? Long.MAX_VALUE : highWatermark;
        long upperBound = Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
        Query mongoQuery = toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound);
        boolean backward = options.direction() == DcbReadOptions.Direction.BACKWARD;
        mongoQuery.with(Sort.by(backward ? Sort.Direction.DESC : Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
        if (options.skip() > 0) {
            mongoQuery.skip(options.skip());
        }
        if (options.limit().isPresent()) {
            mongoQuery.limit(options.limit().getAsInt());
        }
        List<CloudEvent> events = database.find(readQueryOptions.apply(mongoQuery), eventStoreCollectionName).stream()
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document))
                .collect(Collectors.toCollection(ArrayList::new));
        if (backward) {
            Collections.reverse(events);
        }
        return new DcbEventStream(events, highWatermark, readToken.withProvenance(database.provenance()));
    }

    // Markers, counter and events come from one point in time, so an event that commits after it is above the reported
    // versions. ADR 148 and ADR 149 say what a read after them can still miss. By default this runs in a read-only
    // snapshot transaction on a session of the store's own, never through the configured TransactionTemplate, and commits
    // it once by hand. The majority commit makes sure the snapshot was majority-committed. Inside a Spring-managed
    // transaction it reports no versions, since the transaction's own increments may still abort and a later append would
    // reuse them, unless the caller says the read is the transaction's first operation. Then it reads in that transaction
    // on a replica set, and in a snapshot transaction of its own anywhere else. With synchronization active and no
    // transaction, a read goes through a session already bound and gets no versions when the store wrote in that session,
    // since those writes may abort later. A read that confirms an append before saving gets none in any bound session.
    // A read without that mark in a bound session the store hasn't written in, and any read with no session bound, reads in
    // a transaction of its own and binds nothing. Where it reads versions in a transaction it doesn't own, a failure fails the read so the transaction's
    // owner can retry. Otherwise a failure reports no versions instead of failing the read. A read after versions can't fall back to a full read
    // without double-applying events, so markerVersionsUnavailable refuses it.
    private DcbEventStream readWithMarkerVersions(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        if (!resumeFromMarkerVersions) {
            if (afterVersions.isPresent()) {
                throw new DcbSnapshotInvalidException(criteria, afterVersions.get(), "Resuming from marker versions is turned off for this event store (resumeFromMarkerVersions)");
            }
            return readWithoutMarkerVersions(criteria, options, database);
        }
        if (criteria instanceof DcbCriteria.MatchAll) {
            afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, Map.of()));
            return readWithoutMarkerVersions(criteria, options, database);
        }

        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            if (!options.firstOperationOfTransaction()) {
                return markerVersionsUnavailable(criteria, options, database, "The read runs inside a transaction the caller owns, whose writes may still abort", null);
            }
            // Off a replica set nothing has run in the caller's transaction yet, so a snapshot of the store's own misses none of its writes
            return deployment == MongoDeployment.REPLICA_SET ? readMarkerVersionsWith(new OneDatabase(database, sessionInTransaction()), criteria, options) : readInOwnTransaction(criteria, options, database);
        }
        Object boundSession = TransactionSynchronizationManager.isSynchronizationActive() ? TransactionSynchronizationManager.getResource(mongoTemplate.getMongoDatabaseFactory()) : null;
        if (boundSession != null && BOUND_SESSIONS_WRITTEN_IN.contains(boundSession)) {
            // Through the template the read would join the bound session, which holds the store's writes
            return markerVersionsUnavailable(criteria, options, database, "The read runs in a session bound to the synchronization that the event store wrote in, whose writes may still abort", null);
        }
        if (boundSession != null && options.confirmsAppendBeforeSaving()) {
            return markerVersionsUnavailable(criteria, options, database, "The read runs in a session bound to the synchronization, whose writes may still abort", null);
        }
        return readInOwnTransaction(criteria, options, database);
    }

    private DcbEventStream readInOwnTransaction(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database) {
        final ClientSession clientSession;
        try {
            clientSession = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build());
        } catch (RuntimeException e) {
            return markerVersionsReadFailed(criteria, options, database, "start session", e);
        }
        String failedPhase = "read";
        RuntimeException failure = null;
        try (clientSession) {
            DcbEventStream eventStream = null;
            try {
                clientSession.startTransaction(markerVersionsTransactionOptions);
                eventStream = readMarkerVersionsWith(new OneDatabase(database, clientSession), criteria, options);
            } catch (DcbSnapshotInvalidException | NotTheStoresCollection e) {
                // Closing the session aborts the read-only transaction
                throw e;
            } catch (RuntimeException e) {
                failure = e;
            }
            if (eventStream != null) {
                try {
                    clientSession.commitTransaction();
                    return eventStream;
                } catch (RuntimeException e) {
                    // A failed commit leaves the session in the committed state, so closing it sends no abort
                    failedPhase = "commit";
                    failure = e;
                }
            }
        }
        return markerVersionsReadFailed(criteria, options, database, failedPhase, requireNonNull(failure));
    }

    private DcbEventStream readMarkerVersionsWith(OneDatabase database, DcbCriteria criteria, DcbReadOptions options) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        Map<String, Document> markers = DcbMarkerVersionsDocuments.markersByKey(database.find(markersQuery(markerKeys), dcbCheckpointCollectionName));
        Map<String, DcbConsistencyToken.MarkerObservation> observed = DcbMarkerVersionsDocuments.observe(markerKeys, markers);
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, observed));

        long highWatermark = positionOf(database);
        long upperBound = Math.min(highWatermark, options.upToPosition().orElse(highWatermark));
        Query mongoQuery = afterVersions
                .map(saved -> toDcbMongoQuery(criteria, 0, upperBound, item -> afterVersionsCriteria(item, markers, saved)))
                .orElseGet(() -> toDcbMongoQuery(criteria, options.afterPosition().orElse(0), upperBound));
        boolean backward = options.direction() == DcbReadOptions.Direction.BACKWARD;
        mongoQuery.with(Sort.by(backward ? Sort.Direction.DESC : Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
        if (options.skip() > 0) {
            mongoQuery.skip(options.skip());
        }
        if (options.limit().isPresent()) {
            mongoQuery.limit(options.limit().getAsInt());
        }
        List<CloudEvent> events = database.find(queryOptions.apply(mongoQuery), eventStoreCollectionName).stream()
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document))
                .collect(Collectors.toCollection(ArrayList::new));
        if (backward) {
            Collections.reverse(events);
        }
        Optional<DcbMarkerVersions> markerVersions = DcbMarkerVersionsSupport.mayReportVersions(options) ? DcbMarkerVersionsSupport.versionsOf(criteria, markerKeys, observed) : Optional.empty();
        return new DcbEventStream(events, highWatermark, DcbMarkerVersionsDocuments.consistencyToken(criteria, markers).withProvenance(database.provenance()), markerVersions);
    }

    private DcbEventStream markerVersionsReadFailed(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database, String phase, RuntimeException cause) {
        if (markerVersionsReadFailures.recordAndCheckFirst(phase, cause)) {
            log.warn(MarkerVersionsReadFailures.message(phase, cause, options.afterVersions().isPresent()), cause);
        } else if (log.isDebugEnabled()) {
            log.debug(MarkerVersionsReadFailures.message(phase, cause, options.afterVersions().isPresent()), cause);
        }
        return markerVersionsUnavailable(criteria, options, database, "The event store could not take a consistent snapshot to compare the saved marker versions against (" + phase + " failed)", cause);
    }

    private DcbEventStream markerVersionsUnavailable(DcbCriteria criteria, DcbReadOptions options, MongoDatabase database, String reason, @Nullable Throwable cause) {
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        if (afterVersions.isPresent()) {
            throw new DcbSnapshotInvalidException(criteria, afterVersions.get(), reason, cause);
        }
        return readWithoutMarkerVersions(criteria, options, database);
    }

    @Override
    public boolean isConfirmed(DcbAppendResult appendResult) {
        requireNonNull(appendResult, DcbAppendResult.class.getSimpleName() + " cannot be null");
        Optional<AppendId> appendId = appendResult.appendId();
        if (appendId.isEmpty()) {
            return false;
        }
        Bson filter = Filters.and(
                Filters.eq(OccurrentCloudEventExtension.APPEND_ID, appendId.get().toString()),
                Filters.gte(OccurrentCloudEventExtension.POSITION, appendResult.firstSequencePosition()),
                Filters.lte(OccurrentCloudEventExtension.POSITION, appendResult.lastSequencePosition()));
        // A session of the store's own, since the factory of a template from withSession reads in the caller's session and sees its uncommitted writes
        try (ClientSession session = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())) {
            return boundedWhenUnlimited(new OneDatabase(mongoTemplate.getMongoDatabaseFactory().withSession(session).getMongoDatabase(), session).collection(eventStoreCollectionName))
                    .withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary())
                    .find(session, filter).projection(Projections.include(ID)).limit(1).first() != null;
        } catch (NotTheStoresCollection e) {
            // A hook that moves the event collection is a configuration fault, not an append that failed to commit
            throw e;
        } catch (RuntimeException e) {
            log.debug("Could not confirm DCB append {}, so it counts as unconfirmed", appendId.get(), e);
            return false;
        }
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
    public DcbAppendResult append(List<CloudEvent> events) {
        requireDcbOperation();
        return appendDcb(events, null);
    }

    @Override
    public DcbAppendResult append(List<CloudEvent> events, DcbAppendCondition condition) {
        requireDcbOperation();
        requireNonNull(condition, "Append condition cannot be null");
        return appendDcb(events, condition);
    }

    @Override
    public boolean exists(DcbCriteria criteria, DcbReadOptions options) {
        requireDcbOperation();
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return inCallerTransactionOrBindingNothing((database, inTransaction) -> database.exists(queryOptions.apply(toDcbMongoQuery(criteria, lowerBound(options), upperBound(options, database, inTransaction))), eventStoreCollectionName));
    }

    @Override
    public long count(DcbCriteria criteria, DcbReadOptions options) {
        requireDcbOperation();
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return inCallerTransactionOrBindingNothing((database, inTransaction) -> database.count(queryOptions.apply(toDcbMongoQuery(criteria, lowerBound(options), upperBound(options, database, inTransaction))), eventStoreCollectionName));
    }

    // A count or an existence check in a caller's transaction reads in its session, so it takes the same transaction a read does.
    // Every command runs on the store's own database, as a read's do, and the second argument says whether the session is in a transaction.
    private <T> T inCallerTransactionOrBindingNothing(BiFunction<OneDatabase, Boolean, T> commands) {
        MongoDatabase database = mongoTemplate.getMongoDatabaseFactory().getMongoDatabase();
        ClientSession caller = identifiedCallerTransactionSession();
        if (caller != null) {
            readableTransaction(caller);
            return commands.apply(new OneDatabase(database, caller), true);
        }
        if (templateWouldBindASession()) {
            try (ClientSession session = sessionBindingNothing()) {
                return commands.apply(new OneDatabase(database, session), false);
            }
        }
        ClientSession bound = TransactionSynchronizationManager.isSynchronizationActive() ? sessionTheTemplateBinds() : null;
        boolean inTransaction = bound != null && bound.hasActiveTransaction();
        if (inTransaction) {
            // A transaction the template bound for this call gets the check a caller's gets, as it does on the next call
            readableTransaction(bound);
        }
        return commands.apply(new OneDatabase(database, bound), inTransaction);
    }

    private long lowerBound(DcbReadOptions options) {
        return options.afterPosition().orElse(0);
    }

    private long upperBound(DcbReadOptions options, OneDatabase database, boolean inTransaction) {
        requirePosition();
        long readUpTo = inTransaction ? Long.MAX_VALUE : positionOf(database);
        return Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
    }

    // A read through this store's template inside a MongoDB transaction on its database factory sees that transaction's
    // snapshot and its own appends, but only with synchronization active, without which a template on a plain factory
    // runs no session. A DCB count or existence check reads the same way on the store's own database, in the session of
    // that transaction.
    // A reservation commits before its events are inserted, so every event in the snapshot is at or below the
    // snapshot's counter, and anything above it is this transaction's own. The reported head stays the snapshot's
    // counter. On a sharded cluster below read concern snapshot the shards aren't guaranteed to be read from one
    // snapshot, so the counter and the events can come from different points in time. When the template isn't in a
    // transaction, the counter bounds the read, which is always safe.
    private long readUpTo(long highWatermark, MongoTemplate template) {
        return template == mongoTemplate && TransactionSynchronizationManager.isSynchronizationActive()
                && MongoDatabaseUtils.isTransactionActive(mongoTemplate.getMongoDatabaseFactory()) ? Long.MAX_VALUE : highWatermark;
    }

    @Override
    public boolean exists(String streamId) {
        requireStreamCapability();
        return mongoTemplate.exists(queryOptions.apply(streamIdEqualTo(streamId)), eventStoreCollectionName);
    }

    @Override
    public boolean exists(Filter filter) {
        requireStreamCapability();
        requireNonNull(filter, "Filter cannot be null");
        if (filter instanceof Filter.All) {
            return count() > 0;
        } else {
            final Query query = FilterConverter.convertFilterToQuery(timeRepresentation, filter);
            return mongoTemplate.exists(queryOptions.apply(query), eventStoreCollectionName);
        }
    }

    @Override
    public void deleteEventStream(String streamId) {
        requireStreamCapability();
        requireNonNull(streamId, "Stream id cannot be null");

        recordingAWriteInABoundSession(() -> transactionTemplate.execute(
                __ -> mongoTemplate.remove(Query.query(streamIdEqualToCriteria(streamId)), eventStoreCollectionName)
        ));
    }

    @Override
    public void deleteEvent(String cloudEventId, URI cloudEventSource) {
        requireStreamCapability();
        requireNonNull(cloudEventId, "Cloud event id cannot be null");
        requireNonNull(cloudEventSource, "Cloud event source cannot be null");

        recordingAWriteInABoundSession(() -> mongoTemplate.remove(cloudEventIdEqualTo(cloudEventId, cloudEventSource), eventStoreCollectionName));
    }

    @Override
    public void delete(Filter filter) {
        requireStreamCapability();
        requireNonNull(filter, "Filter cannot be null");
        final Query query = FilterConverter.convertFilterToQuery(timeRepresentation, filter);
        recordingAWriteInABoundSession(() -> mongoTemplate.remove(query, eventStoreCollectionName));
    }

    @Override
    public Optional<CloudEvent> updateEvent(String cloudEventId, URI cloudEventSource, Function<CloudEvent, CloudEvent> updateFunction) {
        requireStreamCapability();
        Function<Function<CloudEvent, CloudEvent>, Optional<CloudEvent>> logic = (fn) -> {
            Query cloudEventQuery = cloudEventIdEqualTo(cloudEventId, cloudEventSource);
            Document document = mongoTemplate.findOne(cloudEventQuery, Document.class, eventStoreCollectionName);
            if (document == null) {
                return Optional.empty();
            }

            CloudEvent currentCloudEvent = DcbDocumentMapper.toCloudEvent(timeRepresentation, document);
            CloudEvent updatedCloudEvent = fn.apply(currentCloudEvent);
            if (updatedCloudEvent == null) {
                throw UpdateEventFunctionValidator.updateFunctionReturnedNull();
            }
            updatedCloudEvent = OccurrentCloudEventExtension.preserveStreamIdentity(currentCloudEvent, updatedCloudEvent);
            updatedCloudEvent = OccurrentCloudEventExtension.preserveAppendId(currentCloudEvent, updatedCloudEvent);
            updatedCloudEvent = OccurrentCloudEventExtension.preservePosition(currentCloudEvent, updatedCloudEvent);
            updatedCloudEvent = DcbCloudEvents.preserveTags(currentCloudEvent, updatedCloudEvent);
            if (!Objects.equals(updatedCloudEvent, currentCloudEvent)) {
                String streamId = OccurrentExtensionGetter.getStreamId(currentCloudEvent);
                long streamVersion = OccurrentExtensionGetter.getStreamVersion(currentCloudEvent);
                Document updatedDocument = convertToDocument(timeRepresentation, streamId, streamVersion, updatedCloudEvent);
                DcbDocumentMapper.preservePositionAndDcbTags(currentCloudEvent, updatedDocument);
                DcbDocumentMapper.preserveMarkerVersions(document, updatedDocument);
                updatedDocument.put(ID, document.get(ID)); // Insert the Mongo ObjectID
                mongoTemplate.findAndReplace(cloudEventQuery, updatedDocument, eventStoreCollectionName);
            }
            return Optional.of(updatedCloudEvent);
        };

        return requireNonNull(recordingAWriteInABoundSession(() -> transactionTemplate.execute(__ -> logic.apply(updateFunction))));
    }

    @Override
    public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
        requireStreamCapability();
        requireNonNull(filter, Filter.class.getSimpleName() + " cannot be null");
        requireNonNull(sortBy, SortBy.class.getSimpleName() + " cannot be null");
        final Query query = queryOptions.apply(FilterConverter.convertFilterToQuery(timeRepresentation, filter));
        return readCloudEvents(query, skip, limit, sortBy)
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
    }

    /**
     * Internal. Opens a {@link CatchupReadScope}, see {@link CatchupReads#openCatchupReadScope(String)}. The scope
     * reads through a causally consistent session of its own, never the caller's transaction, and every read in it uses
     * read concern majority. The session is closed with the scope.
     */
    @Override
    public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
        return new SpringCatchupReadScope(notBefore);
    }

    /**
     * Internal. Opens a {@link DcbCatchupReadScope}, see {@link DcbCatchupReads#openDcbCatchupReadScope(String)}.
     *
     * @throws UnsupportedOperationException if this store does not have the DCB capability.
     */
    @Override
    public DcbCatchupReadScope openDcbCatchupReadScope(@Nullable String notBefore) {
        requireDcbCapability();
        return new SpringCatchupReadScope(notBefore);
    }

    // One causally consistent session for one replay attempt. The live start is the operation time of a majority read of
    // the position counter on the primary, plus one increment, and every replay read is a majority read in the same
    // session, so each of them sees every write that was majority-committed by then. The read concern is set after the
    // configured query options, so they can't lower it. A replay read runs at a read preference they set, else at the one
    // the template's collections get. The causally consistent session holds a read on a secondary until it has caught up.
    // The scope takes its database once, when it opens, and reads the live start, the heads and every replayed range on
    // it, so a factory that routes can't send the replay to another database. Every read runs in the
    // scope's session, never the session of a transaction the caller has open, since that transaction may abort.
    private final class SpringCatchupReadScope implements CatchupReadScope, DcbCatchupReadScope {
        private final ClientSession session;
        private final OneDatabase inScope;
        private final @Nullable String liveStart;

        SpringCatchupReadScope(@Nullable String notBefore) {
            this.session = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build());
            try {
                this.inScope = new OneDatabase(mongoTemplate.getMongoDatabaseFactory().getMongoDatabase(), session);
                if (notBefore != null) {
                    // Advances to just before the live start and not to it, since the cluster time may not have reached it yet
                    // and the replay only needs what committed before it
                    OperationTimeLiveStart.tryParse(notBefore).map(OperationTimeLiveStart::oneIncrementBefore).ifPresent(session::advanceOperationTime);
                }
                readCounter();
                BsonTimestamp t0 = session.getOperationTime();
                this.liveStart = OperationTimeLiveStart.liveStartAfterRead(t0);
            } catch (RuntimeException e) {
                session.close();
                throw e;
            }
        }

        private @Nullable Document readCounter() {
            return inScope.findOne(majorityCounterQuery(), dcbPositionCollectionName);
        }

        private static Query majorityCounterQuery() {
            return new Query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID)).withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary());
        }

        private Query majority(Query query) {
            return queryOptions.apply(query).withReadConcern(ReadConcern.MAJORITY);
        }

        @Override
        public @Nullable String liveStart() {
            return liveStart;
        }

        @Override
        public long currentPosition() {
            requirePosition();
            Document document = readCounter();
            return document == null ? 0 : ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            requirePosition();
            requireNonNull(filter, "Filter cannot be null");
            requireNonNull(range, "Position range cannot be null");
            return autoClose(inScope.stream(majority(positionOrderQuery(filter, range, currentPosition())), eventStoreCollectionName))
                    .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
        }

        @Override
        public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
            requireStreamCapability();
            requireNonNull(filter, Filter.class.getSimpleName() + " cannot be null");
            requireNonNull(sortBy, SortBy.class.getSimpleName() + " cannot be null");
            Query query = majority(FilterConverter.convertFilterToQuery(timeRepresentation, filter));
            return autoClose(inScope.stream(page(query, skip, limit, sortBy), eventStoreCollectionName))
                    .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
        }

        @Override
        public DcbEventStream read(DcbCriteria criteria, DcbReadOptions options) {
            requireDcbCapability();
            requireNonNull(criteria, "Criteria cannot be null");
            DcbCatchupReadScope.requirePositionRange(options);
            requirePosition();
            return readWithoutMarkerVersions(criteria, options, () -> consistencyToken(criteria, inScope), this::currentPosition, inScope, this::majority, false);
        }

        @Override
        public void close() {
            session.close();
        }
    }

    @Override
    public long count(Filter filter) {
        requireStreamCapability();
        requireNonNull(filter, "Filter cannot be null");
        if (filter instanceof Filter.All) {
            return mongoTemplate.execute(eventStoreCollectionName, MongoCollection::estimatedDocumentCount);
        } else {
            final Query query = queryOptions.apply(FilterConverter.convertFilterToQuery(timeRepresentation, filter));
            return mongoTemplate.count(query, eventStoreCollectionName);
        }
    }

    private List<Document> convertCloudEventsToDocuments(String streamId, Stream<CloudEvent> cloudEvents, long currentStreamVersion) {
        return mapWithIndex(cloudEvents, currentStreamVersion, pair -> convertToDocument(timeRepresentation, streamId, pair.t1, pair.t2)).toList();
    }

    private DcbAppendResult appendDcb(List<CloudEvent> events, @Nullable DcbAppendCondition condition) {
        List<CloudEvent> eventsToAppend = DcbMarkerModel.validateDcbEvents(events);
        // Place by the condition's boundary tags when it constrains tags, so the same boundary always lands
        // in the same partition regardless of per-event tags. Otherwise fall back to the events' tags, so
        // tagless boundaries do not all collapse onto one hot partition.
        Set<Tag> conditionTags = condition == null ? Set.of() : DcbCloudEvents.tagsOf(condition.criteria());
        Set<Tag> placementTags = conditionTags.isEmpty() ? DcbMarkerModel.tagsOf(eventsToAppend) : conditionTags;
        String streamId = requireNonNull(dcbStreamIdGenerator.generateStreamId(placementTags), "DcbStreamIdGenerator returned a null stream id");

        // Every command of the append runs on this database, and a token read on another database, or through another
        // client, is refused before the first. The reservation checks it before it reserves, so a token this append can't
        // use costs no positions. Neither does a prepareCollection that moves one of the append's collections, since all
        // three are prepared and checked here and every command of the append takes them from here.
        OneDatabase database = appendCollections(mongoTemplate.getMongoDatabaseFactory().getMongoDatabase());
        // Reserve the position block once, before the transaction body, outside the append's transaction and any
        // caller's. MongoDB serializes the counter findAndModify as one atomic document update without a transaction
        // conflict, and the block is reused across transient-transaction-error retries. A doomed or condition-failed
        // append abandons its block, so position may have gaps (DCB permits this, see ADR 0021).
        long firstPosition = reservePositions(database, eventsToAppend.size(), condition);
        long lastPosition = firstPosition + eventsToAppend.size() - 1;
        // A DCB append always persists at least one event (validateDcbEvents above refuses an empty list), so this
        // is minted unconditionally, unlike the stream write path.
        AppendId appendId = AppendId.mint();

        return recordingAWriteInABoundSession(() -> retryOnlyWhenThisStoreOwnsTheTransaction(transientConflictRetryWithDeadline(),
                () -> appendDcbInTransaction(database, streamId, eventsToAppend, condition, firstPosition, lastPosition, appendId)));
    }

    // A session still bound after a write held it, since a transaction of the store's own unbinds its session when it ends
    private <T> T recordingAWriteInABoundSession(Supplier<T> write) {
        try {
            return write.get();
        } finally {
            Object boundSession = TransactionSynchronizationManager.getResource(mongoTemplate.getMongoDatabaseFactory());
            if (boundSession != null) {
                BOUND_SESSIONS_WRITTEN_IN.add(boundSession);
            }
        }
    }

    /**
     * Runs the action, applying the retry strategy only when this store owns the transaction. When one is already
     * active, or a session bound for this store's database holds one, the template joins it, a conflict aborts it,
     * and every further attempt fails on its first read with {@code NoSuchTransaction}, so retrying could never commit.
     * Every retry of a transaction on the write path goes through here, the DCB append and the stream {@code write}
     * condition retry, so neither can be written without the check. The position counter's cold-start retry runs
     * outside any transaction and doesn't need it. See ADR 0074.
     */
    private <T> T retryOnlyWhenThisStoreOwnsTheTransaction(RetryStrategy retry, Supplier<T> action) {
        boolean joinsATransaction = TransactionSynchronizationManager.isActualTransactionActive()
                || TransactionSynchronizationManager.getResource(mongoTemplate.getMongoDatabaseFactory()) != null;
        return joinsATransaction ? action.get() : retry.execute(action);
    }

    // A token read in a caller's transaction can only be used in that transaction, which the append checks before it reserves
    // positions and again in the transaction it writes in, before it writes. Compared with the database and the client
    // the append's commands run on, the client being the one its session came from.
    private void requireUsableToken(@Nullable DcbAppendCondition condition, OneDatabase database) {
        if (condition != null) {
            condition.consistencyToken().ifPresent(token -> {
                ClientSession session = callerTransactionSession();
                DcbTokenProvenance.requireUsable(token, database.owner(), session == null ? null : DcbTokenProvenance.Generation.of(session));
            });
        }
    }

    private DcbAppendResult appendDcbInTransaction(OneDatabase database, String streamId, List<CloudEvent> eventsToAppend, @Nullable DcbAppendCondition condition, long firstPosition, long lastPosition, AppendId appendId) {
        return requireNonNull(transactionTemplate.execute(transactionStatus -> {
            OneDatabase inTransaction = database.inSession(sessionInTransaction());
            requireUsableToken(condition, inTransaction);
            long currentStreamVersion = currentStreamVersion(streamId, inTransaction);
            // The same stripe for every event and every attempt of this append, since the append id is created once
            int stripe = DcbMarkerModel.stripeOf(appendId, spreadTypeMarkerWrites);
            final Map<String, Document> markers;
            if (condition != null) {
                markers = enforceAppendCondition(condition, eventsToAppend, lastPosition, stripe, inTransaction);
            } else {
                // An unconditional append still increments its events' markers, so a concurrent conditional append whose
                // criteria match one of these events, other than DcbCriteria.all() (ADR 0030), shares a marker with it,
                // serializes against it, and its check observes it. Without this, nothing forces a write-write conflict
                // and a concurrent conditional append's snapshot could miss this append (write skew). See ADR 0021.
                markers = incrementConflictMarkers(DcbMarkerModel.eventMarkerKeys(eventsToAppend, stripe), lastPosition, inTransaction);
            }

            List<Document> documents = convertDcbCloudEventsToDocuments(streamId, eventsToAppend, currentStreamVersion, firstPosition, appendId);
            DcbMarkerVersionsDocuments.stampMarkerVersions(documents, eventsToAppend, markers, stripe);
            insertAllDcb(streamId, currentStreamVersion, documents, inTransaction);
            Optional<DcbMarkerVersions> markerVersions = resumeFromMarkerVersions ? DcbMarkerVersionsDocuments.appendedVersions(condition, markers) : Optional.empty();
            return new DcbAppendResult(firstPosition, lastPosition, eventsToAppend.size(), Optional.of(appendId), markerVersions);
        }));
    }

    /**
     * Retries the append transaction on a MongoDB {@code TransientTransactionError} (the error label is present when
     * two transactions conflict, e.g. a write-write conflict on a shared marker). The full cause chain is walked
     * because Spring wraps the {@link MongoException}. {@link DcbAppendConditionNotFulfilledException} is deliberately
     * NOT retried here: it propagates to the application service, which re-reads and retries the whole command.
     * <p>
     * Exponential backoff from 10 ms up to 500 ms over 240 attempts in total, which is about two minutes of waiting
     * with the time each attempt takes on top. That is the 120 seconds that each {@code ClientSession.withTransaction}
     * call gives the native store, which wraps that call in a retry of its own, so the native store can wait longer
     * overall. {@code MongoTransactionManager} retries no transient transaction error itself, so these attempts are the
     * whole budget. {@link #transientConflictRetryWithDeadline()} also schedules no retry once 120 seconds have
     * passed since the first attempt began, so attempts that are slow themselves, for example while MongoDB has no primary,
     * do not stretch the budget to hours. Appends that write one marker document, or that end up in
     * the same partition stream and serialize on stream_version, commit one at a time, so the last writer can need to
     * retry past all the others. A DuplicateKeyException is retried too: it is either two transactions
     * first-creating the same conflict marker at once, or two disjoint DCB boundaries hashing to the same partition
     * stream and losing on the unique streamid+streamversion index, and both are safe to rerun. A genuine duplicate
     * CloudEvent is translated to a domain exception in insertAllDcb and never reaches here.
     */
    static final RetryStrategy.Retry TRANSIENT_CONFLICT_RETRY = RetryStrategy
            .exponentialBackoff(Duration.ofMillis(10), Duration.ofMillis(500), 2.0f)
            .maxAttempts(240)
            .retryIf(throwable -> isTransientTransactionError(throwable) || isDuplicateKeyError(throwable));

    private static final Duration TRANSIENT_CONFLICT_DEADLINE = Duration.ofSeconds(120);

    /**
     * {@link #TRANSIENT_CONFLICT_RETRY} for one append, which also stops retrying once {@link #TRANSIENT_CONFLICT_DEADLINE}
     * has passed since this was called. The attempt count bounds the retry while each attempt is quick, and the
     * deadline bounds it when each one is slow, like the 30 seconds a transaction can wait to find a primary.
     */
    private static RetryStrategy transientConflictRetryWithDeadline() {
        return transientConflictRetryWithDeadline(TRANSIENT_CONFLICT_DEADLINE);
    }

    static RetryStrategy.Retry transientConflictRetryWithDeadline(Duration deadline) {
        long deadlineNanos = System.nanoTime() + deadline.toNanos();
        return TRANSIENT_CONFLICT_RETRY.mapRetryPredicate(retryable -> throwable -> retryable.test(throwable) && System.nanoTime() - deadlineNanos < 0);
    }

    private static final RetryStrategy COLD_START_COUNTER_RETRY = RetryStrategy.retry()
            .backoff(Backoff.fixed(20))
            .maxAttempts(5)
            .retryIf(SpringMongoEventStore::isDuplicateKeyError);

    private static boolean isTransientTransactionError(Throwable throwable) {
        // Bounded walk so a cyclic cause chain (self-cause or a longer A -> B -> A cycle) cannot spin forever.
        Throwable cause = throwable;
        for (int hops = 0; cause != null && hops < 64; cause = cause.getCause(), hops++) {
            if (cause instanceof MongoException mongoException && mongoException.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isDuplicateKeyError(Throwable throwable) {
        // A duplicate can surface wrapped rather than at the top, so walk the cause chain the same bounded way as the
        // transient-transaction check. The duplicate here is either the cold-marker race or a partition stream-version
        // collision, both retryable. A genuine duplicate CloudEvent is translated to a domain exception in insertAllDcb
        // and so never reaches this predicate.
        Throwable cause = throwable;
        for (int hops = 0; cause != null && hops < 64; cause = cause.getCause(), hops++) {
            if (cause instanceof DuplicateKeyException) {
                return true;
            }
        }
        return false;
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

    // Through a mongos an append's transaction at other options than read concern snapshot, the primary and write concern
    // majority reads each shard from when it first touched it, so it can miss an event that the markers it read reflect.
    // Its events are queried in a read-only snapshot transaction of the store's own instead, on a session no
    // synchronization binds, and the answer counts only when that snapshot holds the markers the append read. Anything
    // else refuses (ADR 175).
    private boolean conflictsInASnapshotOfItsOwn(DcbCriteria criteria, Map<String, DcbConsistencyToken.MarkerObservation> current, Query matchingEvent, OneDatabase database) {
        try (ClientSession snapshotSession = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())) {
            snapshotSession.startTransaction(markerVersionsTransactionOptions);
            OneDatabase inSnapshotSession = database.inSession(snapshotSession);
            Map<String, DcbConsistencyToken.MarkerObservation> inSnapshot = DcbMarkerVersionsDocuments.observe(current.keySet(), queryMarkers(criteria, inSnapshotSession));
            boolean conflict = !DcbAppendConditionCheck.snapshotHoldsTheAppendsRead(current, inSnapshot) || inSnapshotSession.exists(matchingEvent, eventStoreCollectionName);
            snapshotSession.commitTransaction();
            return conflict;
        } catch (NotTheStoresCollection e) {
            // Rethrown, so an application doesn't retry it as a conflict
            throw e;
        } catch (RuntimeException e) {
            return appendCheckFailed(e);
        }
    }

    private boolean appendCheckFailed(RuntimeException cause) {
        if (markerVersionsReadFailures.recordAndCheckFirst(MarkerVersionsReadFailures.APPEND_CHECK, cause)) {
            log.warn(MarkerVersionsReadFailures.appendCheckMessage(cause), cause);
        } else if (log.isDebugEnabled()) {
            log.debug(MarkerVersionsReadFailures.appendCheckMessage(cause), cause);
        }
        return true;
    }

    private Map<String, Document> enforceAppendCondition(DcbAppendCondition condition, List<CloudEvent> eventsToAppend, long lastPosition, int stripe, OneDatabase database) {
        Optional<DcbConsistencyToken> expectedToken = condition.consistencyToken();
        final boolean conflict;
        if (expectedToken.isPresent()) {
            // The condition carries the consistency token the command observed when it read the query
            // (DcbEventStream.consistencyToken()). The check compares each of the query's markers with what the read
            // saw of it, and then queries the events above those versions for an item that needs it (ADR 0149). This is
            // immune to read-watermark overshoot, unlike a position-based check, because marker versions bump inside the
            // append transaction at commit, not when positions are reserved.
            Map<String, Document> markers = queryMarkers(condition.criteria(), database);
            Map<String, DcbConsistencyToken.MarkerObservation> current = DcbMarkerVersionsDocuments.observe(DcbMarkerModel.queryMarkerKeys(condition.criteria()), markers);
            Scope scope = Scope.of(deployment);
            conflict = switch (DcbAppendConditionCheck.check(expectedToken.get(), condition.criteria(), current, scope)) {
                case DcbAppendConditionCheck.Pass ignored -> false;
                case DcbAppendConditionCheck.Refuse ignored -> true;
                case DcbAppendConditionCheck.QueryEvents query -> {
                    Query matchingEvent = new Query(new Criteria().orOperator(query.items().stream()
                            .map(item -> new Criteria().andOperator(toCriteria(item.item()), markerVersionsCriteria(DcbMarkerVersionsDocuments.selections(item, markers))))
                            .toList()));
                    if (scope == Scope.SNAPSHOT_THROUGH_MONGOS && !readsAtOnePointInTime(callerTransactionSession())) {
                        yield conflictsInASnapshotOfItsOwn(condition.criteria(), current, matchingEvent, database);
                    }
                    yield database.exists(matchingEvent, eventStoreCollectionName);
                }
            };
        } else {
            // No token: an absolute "fail if any matching event exists" guard. Checks the live events rather than
            // marker versions, so it means "currently exists" (surviving deletes and marker pruning) rather than
            // "ever appended". The marker increments below still serialize concurrent unconditional guards on the
            // same boundary, so two of them cannot both pass.
            conflict = database.exists(toDcbMongoQuery(condition.criteria(), 0, Long.MAX_VALUE), eventStoreCollectionName);
        }
        if (conflict) {
            // The append's own last reserved position, so the refusal reads nothing and checks out no connection
            throw new DcbAppendConditionNotFulfilledException(condition, lastPosition);
        }
        // Increment a marker per key for the union of the query's keys and the appended events' keys. The increment
        // forces a write-write conflict that serializes concurrent appends sharing a marker, so the loser re-runs
        // this check against the winner's committed increment. The query's markers are always incremented, so a
        // concurrent append whose events match the query is serialized even when this append's own events do not
        // match it. A query with DcbCriteria.all() is the exception, since no event has the match-all key among its
        // own keys (ADR 0030). An item without tags has every stripe of its types among the query's keys, so this
        // append shares a marker with an append of any of those types, whichever stripe that one writes.
        TreeSet<String> markerKeys = new TreeSet<>(DcbMarkerModel.queryMarkerKeys(condition.criteria()));
        markerKeys.addAll(DcbMarkerModel.eventMarkerKeys(eventsToAppend, stripe));
        return incrementConflictMarkers(markerKeys, lastPosition, database);
    }

    // Increment a conflict marker per key. An event that matches a condition has at least one of the condition's
    // query keys among its own keys (ADR 0021), so appending that event and the conditional append increment a
    // common marker. A condition with DcbCriteria.all() is the exception, since no event has the match-all key
    // among its own keys (ADR 0030). The in-transaction increment forces a MongoDB write-write conflict and they
    // serialize. The version is also the optimistic-concurrency token (see
    // consistencyToken): a reader snapshots a query's marker versions, and a conditional append compares them with the
    // current ones (ADR 149). The stored lastPosition is informational.
    // The marker collection holds one document per distinct tag that has taken part in an append, and up to eight
    // per type, and nothing reclaims them automatically, so a high-cardinality tag (a tag per entity) grows the collection
    // without bound. A marker may be deleted only in a transaction that also finds no event with its tag or type
    // (ADR 149), and a later append recreates any it still needs.
    // Returns the incremented markers as this transaction left them, keyed by marker key, so the append stamps its
    // events with the versions it gave them (ADR 148).
    private Map<String, Document> incrementConflictMarkers(Set<String> markerKeys, long lastPosition, OneDatabase database) {
        if (markerKeys.isEmpty()) {
            return Map.of();
        }
        // One unordered bulk write rather than one round trip per key, so a boundary with several tags and types costs
        // one round trip inside the transaction instead of K serial ones. Each marker gets its upsert and an update
        // that gives a marker an older writer created an epoch. In either order the two leave it with one epoch.
        List<WriteModel<Document>> updates = new ArrayList<>(markerKeys.size() * 2);
        for (String key : markerKeys) {
            updates.add(new UpdateOneModel<>(Filters.eq(ID, DcbMarkerModel.markerId(key)), DcbMarkerVersionsDocuments.markerIncrement(lastPosition), new UpdateOptions().upsert(true)));
            updates.add(new UpdateOneModel<>(DcbMarkerVersionsDocuments.markerWithoutEpoch(key), DcbMarkerVersionsDocuments.setEpoch()));
        }
        database.bulkWrite(updates, dcbCheckpointCollectionName);
        return DcbMarkerVersionsDocuments.markersByKey(database.find(markersQuery(markerKeys), dcbCheckpointCollectionName));
    }

    // The optimistic-concurrency token for a query: what the read saw of each of its conflict markers. Because versions
    // bump inside the append transaction, not when positions are reserved, this token is immune to the read-watermark
    // overshoot a position-based check suffers (ADR 0021). Outside a caller's transaction it reflects only committed
    // appends.
    private DcbConsistencyToken consistencyToken(DcbCriteria criteria, OneDatabase database) {
        return DcbMarkerVersionsDocuments.consistencyToken(criteria, queryMarkers(criteria, database));
    }

    // Read the query's markers in one query, which narrows the window a concurrent append can tear across and doesn't close
    // it. A find can yield between documents, and through a mongos it reads each shard on its own (ADR 0149).
    private Map<String, Document> queryMarkers(DcbCriteria criteria, OneDatabase database) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        if (markerKeys.isEmpty()) {
            return Map.of();
        }
        return DcbMarkerVersionsDocuments.markersByKey(database.find(markersQuery(markerKeys), dcbCheckpointCollectionName));
    }

    /**
     * Reserves a contiguous block of {@code eventCount} DCB positions by incrementing one global counter document. Every
     * DCB append passes through this single document, so it is a serialization point and an inherent throughput ceiling
     * for the store as a whole under very high append rates. It runs in a session of the store's own, outside
     * the append transaction and outside any transaction of the caller (ADR 0021), so it does not turn into transaction
     * conflicts, and so it waits for {@link DcbMarkerModel#reservationWriteConcern majority} for at most
     * {@code markerVersionsCommitTimeout}, or the client's {@code timeoutMS} when that is set and not 0. The global
     * monotonic sequence cannot be sharded away.
     */
    private long reservePositions(OneDatabase database, int eventCount, @Nullable DcbAppendCondition condition) {
        // Retry the cold-start race: when the counter document does not exist yet, concurrent upserts all try to insert
        // it and all but one get a duplicate key. On retry the document exists, so the upsert becomes an update. No
        // transaction holds the upsert, so the retry needs no ownership check.
        return COLD_START_COUNTER_RETRY.execute(
                () -> {
                    // In a session of the store's own. Through mongoTemplate the update would join a transaction open on
                    // this thread, and through the factory of a template from withSession it would join the caller's
                    // session. Its failures are translated the way mongoTemplate would, which the duplicate check of the
                    // retry needs.
                    Document updated;
                    try (ClientSession session = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())) {
                        // A token the condition holds is checked in the reservation's session, before it reserves
                        OneDatabase reservation = database.inSession(session);
                        requireUsableToken(condition, reservation);
                        updated = reservationCollection(reservation).findOneAndUpdate(session,
                                Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID),
                                Updates.inc(DcbMarkerModel.COUNTER_POSITION, eventCount),
                                new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));
                    } catch (RuntimeException e) {
                        throw translated(e);
                    }
                    long lastPosition = ((Number) requireNonNull(updated, "DCB position document cannot be null").get(DcbMarkerModel.COUNTER_POSITION)).longValue();
                    return lastPosition - eventCount + 1;
                });
    }

    // The counter, the markers and the events, each prepared and checked once for every command of one append
    private OneDatabase appendCollections(MongoDatabase database) {
        OneDatabase append = new OneDatabase(database, null);
        for (String collectionName : List.of(dcbPositionCollectionName, dcbCheckpointCollectionName, eventStoreCollectionName)) {
            append.collection(collectionName);
        }
        return append;
    }

    private MongoCollection<Document> reservationCollection(OneDatabase database) {
        MongoCollection<Document> collection = database.collection(dcbPositionCollectionName);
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
     * {@inheritDoc}
     */
    @Override
    public long currentPosition() {
        requirePosition();
        return positionOf(mongoTemplate);
    }

    private long positionOf(MongoTemplate template) {
        Document document = template.findById(DcbMarkerModel.POSITION_DOCUMENT_ID, Document.class, dcbPositionCollectionName);
        return document == null ? 0 : ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
    }

    private long positionOf(OneDatabase database) {
        Document document = database.findOne(new Query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID)), dcbPositionCollectionName);
        return document == null ? 0 : ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
    }

    private RuntimeException translated(RuntimeException e) {
        if (e instanceof NotTheStoresCollection) {
            return e;
        }
        NotTheStoresCollection ofAnotherClient = NotTheStoresCollection.ofAnotherClient(mongoTemplate, e);
        if (ofAnotherClient != null) {
            return ofAnotherClient;
        }
        DataAccessException translated = mongoTemplate.getExceptionTranslator().translateExceptionIfPossible(e);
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

        List<Document> find(Query query, String collectionName) {
            try (Stream<Document> documents = stream(query, collectionName)) {
                return documents.toList();
            }
        }

        @Nullable Document findOne(Query query, String collectionName) {
            Document document;
            try {
                document = cursor(query, collectionName).first();
            } catch (RuntimeException e) {
                throw translated(e);
            }
            return document == null ? null : applyReadCallbacks(document, collectionName);
        }

        // Reads the cursor as the stream is consumed and closes it with the stream, as the template's stream does. Like
        // the template's cursor adapter it has no more elements once closed. A stream that closes itself on its first
        // false hasNext, as autoClose does, is asked again by a stream consumed through iterator(), and the driver
        // throws on a closed cursor
        Stream<Document> stream(Query query, String collectionName) {
            MongoCursor<Document> cursor;
            try {
                cursor = cursor(query, collectionName).cursor();
            } catch (RuntimeException e) {
                throw translated(e);
            }
            AtomicBoolean closed = new AtomicBoolean();
            Iterator<Document> translating = new Iterator<>() {
                @Override
                public boolean hasNext() {
                    if (closed.get()) {
                        return false;
                    }
                    try {
                        return cursor.hasNext();
                    } catch (RuntimeException e) {
                        throw translated(e);
                    }
                }

                @Override
                public Document next() {
                    if (closed.get()) {
                        throw new NoSuchElementException();
                    }
                    Document document;
                    try {
                        document = cursor.next();
                    } catch (RuntimeException e) {
                        throw translated(e);
                    }
                    return applyReadCallbacks(document, collectionName);
                }
            };
            return StreamSupport.stream(Spliterators.spliteratorUnknownSize(translating, Spliterator.ORDERED), false).onClose(() -> {
                if (closed.compareAndSet(false, true)) {
                    try {
                        cursor.close();
                    } catch (RuntimeException e) {
                        throw translated(e);
                    }
                }
            });
        }

        // Counts at most one, as the template's exists does
        boolean exists(Query query, String collectionName) {
            DriverFind find = DriverFind.of(query, queryMapper, null);
            MongoCollection<Document> collection = collection(collectionName, find);
            CountOptions options = new CountOptions().limit(1).collation(find.collation());
            try {
                return (session == null ? collection.countDocuments(find.filter(), options) : collection.countDocuments(session, find.filter(), options)) > 0;
            } catch (RuntimeException e) {
                throw translated(e);
            }
        }

        long count(Query query, String collectionName) {
            DriverFind find = DriverFind.of(query, queryMapper, null);
            MongoCollection<Document> collection = collection(collectionName, find);
            // The options the template's count sends, so a hint or a maximum time of the query options bounds the count too
            CountOptions options = find.countOptions();
            try {
                return session == null ? collection.countDocuments(find.filter(), options) : collection.countDocuments(session, find.filter(), options);
            } catch (RuntimeException e) {
                throw translated(e);
            }
        }

        // Fails the way the template's bulk operations fail
        void bulkWrite(List<WriteModel<Document>> models, String collectionName) {
            MongoCollection<Document> collection = collection(collectionName);
            BulkWriteOptions options = new BulkWriteOptions().ordered(false);
            try {
                if (session == null) {
                    collection.bulkWrite(models, options);
                } else {
                    collection.bulkWrite(session, models, options);
                }
            } catch (MongoBulkWriteException e) {
                if (e.getWriteConcernError() != null) {
                    throw new DataIntegrityViolationException(e.getMessage(), e);
                }
                throw new BulkOperationException(e.getMessage(), e);
            } catch (RuntimeException e) {
                throw translated(e);
            }
        }

        void insertMany(List<Document> documents, String collectionName) {
            MongoCollection<Document> collection = collection(collectionName);
            try {
                if (session == null) {
                    collection.insertMany(documents);
                } else {
                    collection.insertMany(session, documents);
                }
            } catch (RuntimeException e) {
                throw translated(e);
            }
        }

        private FindIterable<Document> cursor(Query query, String collectionName) {
            DriverFind find = DriverFind.of(query, queryMapper, null);
            MongoCollection<Document> collection = collection(collectionName, find);
            FindIterable<Document> cursor = session == null ? collection.find(find.filter()) : collection.find(session, find.filter());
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

    /**
     * {@inheritDoc}
     * <p>
     * Sorts by position and clamps the upper bound to the store's highest written position at read time, so a
     * concurrent append is never partially visible. Inside a MongoDB transaction on this store's database factory, with
     * transaction synchronization active, the bound is the transaction's snapshot instead, which also holds the
     * transaction's own appends. On a sharded cluster below read concern snapshot the shards aren't guaranteed to be
     * read from one snapshot, so such a read can return events from different points in time.
     * <p>
     * The returned stream is backed by a live server cursor and is read one batch at a time, so a replay from the
     * beginning never holds the whole matched history in memory and the first event is available before the read has
     * finished. Close it, or consume it to exhaustion, so the cursor is released.
     */
    @Override
    public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
        requirePosition();
        // Inside a transaction on a withSession factory the template reads the counter as it was when the transaction
        // began, which can be below a reservation the store made in a session of its own
        LongSupplier head = mongoTemplate.getMongoDatabaseFactory().isTransactionActive() ? this::positionInSessionOfItsOwn : this::currentPosition;
        requireNonNull(filter, "Filter cannot be null");
        requireNonNull(range, "Position range cannot be null");
        Query query = positionOrderQuery(filter, range, readUpTo(head.getAsLong(), mongoTemplate));
        // stream() rather than find(): find decodes the entire result into a List before the first element is
        // consumed, and this read has no limit by default, so a replay from the beginning would hold the whole event
        // history as decoded documents at once and deliver nothing until it had.
        return autoClose(mongoTemplate.stream(queryOptions.apply(query), Document.class, eventStoreCollectionName))
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
    }

    private long positionInSessionOfItsOwn() {
        try (ClientSession session = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())) {
            Document document = boundedWhenUnlimited(new OneDatabase(mongoTemplate.getMongoDatabaseFactory().withSession(session).getMongoDatabase(), session).collection(dcbPositionCollectionName))
                    .withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary())
                    .find(session, Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID)).first();
            return document == null ? 0 : ((Number) document.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
        } catch (RuntimeException e) {
            throw translated(e);
        }
    }

    // The events in range that match the filter, in position order, up to the head read before them
    private Query positionOrderQuery(Filter filter, PositionRange range, long highWatermark) {
        long upperBound = Math.min(highWatermark, range.upToPosition().orElse(highWatermark));
        long lowerBound = range.afterPosition().orElse(0);
        Criteria positionCriteria = where(OccurrentCloudEventExtension.POSITION).gt(lowerBound).lte(upperBound);
        Criteria filterCriteria = FilterConverter.convertFilterToCriteria(null, timeRepresentation, filter);
        return new Query(new Criteria().andOperator(positionCriteria, filterCriteria))
                .with(Sort.by(Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
    }

    @Override
    public EventStream<CloudEvent> read(String streamId, StreamReadFilter filter, int skip, int limit) {
        requireStreamCapability();
        requireNonNull(streamId, "Stream id cannot be null");
        requireNonNull(filter, "filter cannot be null");
        final EventStream<Document> eventStream = readEventStream(streamId, filter, skip, limit);
        return requireNonNull(eventStream).map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
    }

    @NullUnmarked
    private static class EventStreamImpl<T> implements EventStream<T> {
        private String _id;
        private long version;
        private Stream<T> events;

        @SuppressWarnings("unused")
        EventStreamImpl() {
        }

        EventStreamImpl(String _id, long version, Stream<T> events) {
            this._id = _id;
            this.version = version;
            this.events = events;
        }

        @Override
        public String id() {
            return _id;
        }

        @Override
        public long version() {
            return version;
        }

        @Override
        public Stream<T> events() {
            return events;
        }

        @SuppressWarnings("unused")
        public void set_id(String _id) {
            this._id = _id;
        }

        public void setVersion(long version) {
            this.version = version;
        }

        public void setEvents(Stream<T> events) {
            this.events = events;
        }
    }

    private void insertAll(String streamId, long streamVersion, WriteCondition writeCondition, List<Document> documents) {
        try {
            mongoTemplate.insert(documents, eventStoreCollectionName);
        } catch (DataAccessException e) {
            final Throwable rootCause = e.getRootCause();
            if (rootCause instanceof MongoException) {
                throw translateException(new WriteContext(streamId, streamVersion, writeCondition), (MongoException) rootCause);
            } else {
                throw e;
            }
        }
    }

    // Inserts with the driver, so no entity callback or mapping event listener can change or drop an event after the
    // append computed its markers
    private void insertAllDcb(String streamId, long streamVersion, List<Document> documents, OneDatabase database) {
        try {
            database.insertMany(documents, eventStoreCollectionName);
        } catch (DataAccessException e) {
            final Throwable rootCause = e.getRootCause();
            if (rootCause instanceof MongoException mongoException) {
                // A transient transaction conflict is left for TRANSIENT_CONFLICT_RETRY rather than mapped to the
                // stream-path WriteConditionNotFulfilledException, which DCB does not use. It stays translated, so an
                // executor that owns the caller's transaction recognises it too.
                if (isTransientTransactionError(mongoException)) {
                    throw e;
                }
                // Two disjoint DCB boundaries that hash to the same partition stream race on the next stream version and
                // one loses on the unique streamid+streamversion index. This is not a duplicate CloudEvent, so rethrow
                // the duplicate-key error and let TRANSIENT_CONFLICT_RETRY rerun the read-decide-append cycle. Both
                // retries only run when this store owns the transaction, see retryOnlyWhenThisStoreOwnsTheTransaction.
                if (isDuplicateKeyErrorOnStreamVersionIndex(mongoException)) {
                    throw e;
                }
                throw translateException(new WriteContext(streamId, streamVersion, WriteCondition.anyStreamVersion()), mongoException);
            } else {
                throw e;
            }
        }
    }

    private static boolean isFulfilled(long currentStreamVersion, WriteCondition writeCondition) {
        if (writeCondition.isAnyStreamVersion()) {
            return true;
        }

        if (!(writeCondition instanceof StreamVersionWriteCondition)) {
            throw new IllegalArgumentException("Invalid " + WriteCondition.class.getSimpleName() + ": " + writeCondition);
        }

        Condition<Long> condition = ((StreamVersionWriteCondition) writeCondition).condition();
        return LongConditionEvaluator.evaluate(condition, currentStreamVersion);
    }

    private static Query streamIdEqualTo(String streamId) {
        return Query.query(streamIdEqualToCriteria(streamId));
    }

    private static Query toDcbMongoQuery(DcbCriteria criteria, long afterPosition, long upperSequencePosition) {
        return toDcbMongoQuery(criteria, afterPosition, upperSequencePosition, null);
    }

    // itemRestriction narrows each item's criteria, so a read after marker versions selects every item by its own mv element
    private static Query toDcbMongoQuery(DcbCriteria criteria, long afterPosition, long upperSequencePosition, @Nullable Function<DcbCriterion, Criteria> itemRestriction) {
        Criteria positionCriteria = where(OccurrentCloudEventExtension.POSITION).gt(afterPosition).lte(upperSequencePosition);
        Criteria dcbEventCriteria = where(DCB_TAGS_INDEX_FIELD).exists(true);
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
            criteria.add(where(DCB_TAGS_INDEX_FIELD).all(item.tags().stream().map(Tag::canonical).toList()));
        }
        return new Criteria().andOperator(criteria);
    }

    private static Criteria streamIdEqualToCriteria(String streamId) {
        return where(STREAM_ID).is(streamId);
    }

    private EventStreamImpl<Document> readEventStream(String streamId, @Nullable StreamReadFilter streamReadFilter, int skip, int limit) {
        if (skip < 0) {
            throw new IllegalArgumentException("skip cannot be negative");
        }
        long currentStreamVersion = currentStreamVersion(streamId);
        if (currentStreamVersion == 0) {
            return new EventStreamImpl<>(streamId, 0, Stream.empty());
        }

        // Uses "lte" currentStreamVersion instead of a transaction on read, so an event another thread inserts after
        // currentStreamVersion is read does not matter. "skip" is folded into the version bound here, before the
        // filter narrows the query, so it keeps counting stream positions instead of filtered documents.
        Query query = Query.query(streamIdEqualToCriteria(streamId).and(STREAM_VERSION).gt((long) skip).lte(currentStreamVersion));

        if (streamReadFilter != null) {
            StreamReadFilterValidator.validate(streamReadFilter);
            Filter filter = StreamReadFilterToFilterMapper.map(streamReadFilter);
            var criteria = FilterConverter.convertFilterToCriteria(null, timeRepresentation, filter);
            query.addCriteria(criteria);
        }

        Stream<Document> stream = readCloudEvents(readOptions.apply(query), 0, limit, SortBy.streamVersion(ASCENDING));
        return new EventStreamImpl<>(streamId, currentStreamVersion, stream);
    }

    private long currentStreamVersion(String streamId) {
        return currentStreamVersion(streamId, mongoTemplate);
    }

    private long currentStreamVersion(String streamId, MongoTemplate template) {
        Document documentWithLatestStreamVersion = template.findOne(latestStreamVersionQuery(streamId), Document.class, eventStoreCollectionName);
        return documentWithLatestStreamVersion == null ? 0 : documentWithLatestStreamVersion.getLong(STREAM_VERSION);
    }

    private long currentStreamVersion(String streamId, OneDatabase database) {
        Document documentWithLatestStreamVersion = database.findOne(latestStreamVersionQuery(streamId), eventStoreCollectionName);
        return documentWithLatestStreamVersion == null ? 0 : documentWithLatestStreamVersion.getLong(STREAM_VERSION);
    }

    private Query latestStreamVersionQuery(String streamId) {
        Query query = readOptions.apply(streamIdEqualTo(streamId));
        query.fields().include(STREAM_VERSION);
        return queryOptions.apply(query.with(Sort.by(DESC, STREAM_VERSION)).limit(1));
    }

    private Stream<Document> readCloudEvents(Query query, int skip, int limit, SortBy sortBy) {
        return autoClose(mongoTemplate.stream(page(query, skip, limit, sortBy), Document.class, eventStoreCollectionName));
    }

    private static Query page(Query query, int skip, int limit, SortBy sortBy) {
        if (skip != 0 || limit != Integer.MAX_VALUE) {
            query.skip(skip).limit(limit);
        }
        return query.with(convertToSpringSort(sortBy));
    }

    private static void initializeEventStore(String eventStoreCollectionName, String dcbPositionCollectionName, String dcbCheckpointCollectionName, Set<EventStoreCapability> eventStoreCapabilities, boolean streamPositionEnabled, MongoTemplate mongoTemplate) {
        if (!mongoTemplate.collectionExists(eventStoreCollectionName)) {
            mongoTemplate.createCollection(eventStoreCollectionName);
        }
        boolean dcbEnabled = eventStoreCapabilities.contains(DCB);
        // Position is written for DCB, or for STREAM when streamPositionEnabled. The DCB-named counter collection also
        // holds the shared sequence a STREAM-only positioned store reserves from, so it is needed whenever position is
        // written.
        boolean positionWritten = dcbEnabled || (eventStoreCapabilities.contains(STREAM) && streamPositionEnabled);
        if (positionWritten && !mongoTemplate.collectionExists(dcbPositionCollectionName)) {
            mongoTemplate.createCollection(dcbPositionCollectionName);
        }
        if (dcbEnabled && !mongoTemplate.collectionExists(dcbCheckpointCollectionName)) {
            mongoTemplate.createCollection(dcbCheckpointCollectionName);
        }

        MongoCollection<Document> eventStoreCollection = mongoTemplate.getCollection(eventStoreCollectionName);
        // The CloudEvent spec requires id + source to be unique.
        eventStoreCollection.createIndex(Indexes.compoundIndex(Indexes.ascending(CloudEventV1.ID), Indexes.ascending(CloudEventV1.SOURCE)), new IndexOptions().unique(true));
        // streamId + streamVersion uniqueness is a stream-mode invariant, but the DCB append path also looks up
        // the current stream version per partition, so it needs the same compound index to avoid a collection
        // scan. The index stays unique for DCB too, since DCB-only writes assign sequential per-partition stream
        // versions. The only collision is two disjoint DCB boundaries hashing to the same partition stream, which
        // the DCB append path treats as a retryable transient rather than a duplicate error. One identical unique
        // index for STREAM and DCB also means no capability combination or upgrade ever hits an IndexOptionsConflict.
        if (eventStoreCapabilities.contains(STREAM) || dcbEnabled) {
            // This compound index also covers queries on stream id alone, and MongoDB can traverse it in either
            // direction, so it serves both ascending and descending sorts.
            createStreamVersionIndex(eventStoreCollection, new IndexOptions().unique(true));
        }
        if (dcbEnabled && eventStoreCapabilities.contains(STREAM)) {
            // Only DCB events have dcbTags, so with stream events in the collection this index narrows a match-all
            // DcbCriteria to the DCB events. (dcbTags, position) also holds every stream event with a position. On a
            // DCB-only store whose collection holds only DCB events, this index holds the same events as the position
            // index, so it narrows nothing.
            eventStoreCollection.createIndex(Indexes.ascending(DCB_TAGS_INDEX_FIELD), new IndexOptions().sparse(true));
        }
        if (dcbEnabled) {
            // A type-only DcbCriteria has no tags to hit the dcbTags index with, so it falls back to the position
            // index with type checked as a residual FETCH filter, examining every DCB event in the position range.
            // A (type, position) compound index lets the planner satisfy the type equality and position sort
            // directly from the index, so keysExamined tracks nReturned instead of the full position range.
            // Evidence: explain("executionStats") on a 50k/50 skewed dataset showed docsExamined=50050 for
            // nReturned=50 without this index.
            eventStoreCollection.createIndex(Indexes.compoundIndex(Indexes.ascending(CloudEventV1.TYPE), Indexes.ascending(OccurrentCloudEventExtension.POSITION)), new IndexOptions().sparse(true));
            // The multikey dcbTags index alone cannot provide the position sort order, so a tag boundary read falls
            // back to an in-memory (or, on MongoDB 6.0+, disk-spilling) SORT after fetching every matching document.
            // A (dcbTags, position) compound index lets the planner read matches in position order directly instead.
            // Evidence: explain("executionStats") on a 5,000-of-305,000 skewed dataset (a plausible popular-tag
            // boundary) showed a winning SORT stage over the dcbTags index without this compound index.
            eventStoreCollection.createIndex(Indexes.compoundIndex(Indexes.ascending(DCB_TAGS_INDEX_FIELD), Indexes.ascending(OccurrentCloudEventExtension.POSITION)), new IndexOptions().sparse(true));
            // A read after marker versions selects events by one mv element per criteria item (ADR 148), and so does the check of a conditional append (ADR 149).
            eventStoreCollection.createIndex(DcbMarkerVersionsDocuments.markerVersionsIndex(), new IndexOptions().sparse(true));
        }
        // The position index is created whenever the store writes a position, so position-ordered reads and catch-up
        // have an index to sort on.
        if (positionWritten) {
            eventStoreCollection.createIndex(Indexes.ascending(OccurrentCloudEventExtension.POSITION), new IndexOptions().unique(true).sparse(true));
        }

        // SessionSynchronization must be ALWAYS for TransactionTemplate to work with MongoTemplate. See
        // https://docs.spring.io/spring-data/mongodb/docs/current/reference/html/#mongo.transactions.transaction-template
        mongoTemplate.setSessionSynchronization(ALWAYS);
    }

    // Runs after the (dcbTags, position) index exists, since the lookup is hinted on it. A failed check only logs, and
    // the collection is taken before the check, so a hook that moves the event collection fails startup.
    // The indexes are listed only when a stream event exists, so a collection without one needs no listIndexes privilege.
    private static void warnOnPositionedStreamEventsWithoutDcbTagsIndex(MongoCollection<Document> eventStoreCollection, String eventStoreCollectionName) {
        try {
            Document positionedStreamEvent = eventStoreCollection.find(DcbTagsIndexCheck.positionedStreamEvent())
                    .hint(DcbTagsIndexCheck.hint())
                    .min(DcbTagsIndexCheck.min())
                    .max(DcbTagsIndexCheck.max())
                    .limit(1)
                    .projection(Projections.include(ID))
                    .first();
            if (positionedStreamEvent == null) {
                return;
            }
            String warning = DcbTagsIndexCheck.warningFor(eventStoreCollectionName, eventStoreCollection.listIndexes().into(new ArrayList<>()));
            if (warning != null) {
                log.warn(warning);
            }
        } catch (RuntimeException e) {
            log.warn(DcbTagsIndexCheck.checkFailedMessage(eventStoreCollectionName), e);
        }
    }

    // The streamid+streamversion index already exists with options that clash with the unique one Occurrent needs
    // (older MongoDB reports this as error 85, 7.0+ as 86). Occurrent never replaces an index, so fail rather than
    // run without the uniqueness that stream and DCB writes depend on.
    private static void createStreamVersionIndex(MongoCollection<Document> eventStoreCollection, IndexOptions indexOptions) {
        try {
            eventStoreCollection.createIndex(Indexes.compoundIndex(Indexes.ascending(STREAM_ID), Indexes.ascending(STREAM_VERSION)), indexOptions);
        } catch (MongoCommandException e) {
            if (e.getErrorCode() == 85 || e.getErrorCode() == 86) {
                throw new IllegalStateException("The '" + STREAM_ID + "_1_" + STREAM_VERSION + "_1' index already exists with options incompatible with the unique index Occurrent requires. Occurrent does not drop or replace existing indexes automatically, so running with the existing index would silently lose the uniqueness guarantee that stream and DCB writes rely on. Drop and recreate the index as unique out-of-band, then restart.", e);
            } else {
                throw e;
            }
        }
    }

    // Decide at startup whether this store writes stream position. An explicit choice (withStreamPosition() or
    // withoutStreamPosition()) and DCB are honored as-is. When position is only on by default, turn it off if the
    // collection already holds events without a position, so upgrading an existing store does not build the position
    // index over the whole collection at startup. The user gets a warning naming how to turn it on and backfill.
    //
    // Turning position off here means writesPosition() is false, so the un-backfilled checks never run, and the damage
    // check runs only under requireRepairedEvents, where a damaged event fails startup instead of being warned about.
    // Without that setting this warning is the only one the operator sees. An event whose position updateEvent dropped
    // is enough to reach it, so the shared message includes the repair caveat rather than naming the backfill alone.
    private boolean resolveStreamPositionEnabled(EventStoreConfig config, String eventStoreCollectionName, MongoTemplate mongoTemplate, Function<String, MongoCollection<Document>> startup) {
        if (!config.streamPositionEnabled) {
            return false;
        }
        if (config.eventStoreCapabilities.contains(DCB) || config.streamPositionExplicitlyEnabled) {
            return true;
        }
        if (hasPreExistingUnpositionedEvents(eventStoreCollectionName, mongoTemplate, startup)) {
            log.warn(PositionBackfillValidator.positionDisabledByUnpositionedEventsMessage(eventStoreCollectionName));
            return false;
        }
        return true;
    }

    // A cheap probe for an existing un-backfilled store. Backfill assigns positions in _id order, oldest first, so if
    // the oldest event has no position the collection predates position and has not been backfilled.
    private boolean hasPreExistingUnpositionedEvents(String eventStoreCollectionName, MongoTemplate mongoTemplate, Function<String, MongoCollection<Document>> startup) {
        if (!mongoTemplate.collectionExists(eventStoreCollectionName)) {
            return false;
        }
        Document oldestEvent;
        try {
            oldestEvent = startup.apply(eventStoreCollectionName).find().sort(com.mongodb.client.model.Sorts.ascending(ID)).limit(1)
                    .projection(Projections.include(OccurrentCloudEventExtension.POSITION)).first();
        } catch (RuntimeException e) {
            throw translated(e);
        }
        return oldestEvent != null && !oldestEvent.containsKey(OccurrentCloudEventExtension.POSITION);
    }

    /**
     * Startup guard: when this store writes position but the event collection already has events without one, those
     * events are invisible to position-ordered reads and catch-up. Warns, or fails when {@code requireBackfilledPosition}
     * is set, so nobody silently runs with un-backfilled history.
     */
    private void checkForUnpositionedEvents(String eventStoreCollectionName, MongoTemplate mongoTemplate, Function<String, MongoCollection<Document>> startup, boolean requireBackfilledPosition) {
        if (!mongoTemplate.collectionExists(eventStoreCollectionName)) {
            return;
        }
        boolean hasUnpositionedEvents = hasAny(startup.apply(eventStoreCollectionName), Filters.exists(OccurrentCloudEventExtension.POSITION, false));
        if (!hasUnpositionedEvents) {
            return;
        }
        if (requireBackfilledPosition) {
            throw PositionBackfillValidator.unpositionedEventsExist(eventStoreCollectionName);
        }
        log.warn(PositionBackfillValidator.unpositionedEventsMessage(eventStoreCollectionName));
    }

    /**
     * Warns, or fails when {@code requireRepairedEvents} is set, when the collection holds events whose position or
     * tag index is wrong. The warning looks for a string position only, what {@code updateEvent} wrote before 0.34.0,
     * which reads no index keys on a store that was never damaged. {@code requireRepairedEvents} refuses every event
     * whose position is not a positive integer and every event whose tag fields are not what an append writes, at the
     * cost of a collection scan. {@link #failOnWrongCounter(Function, boolean)} checks the counter.
     */
    private void warnOrFailOnEventsDamagedByUpdateEvent(String eventStoreCollectionName, MongoTemplate mongoTemplate, Function<String, MongoCollection<Document>> startup, boolean requireRepairedEvents) {
        if (!mongoTemplate.collectionExists(eventStoreCollectionName)) {
            return;
        }
        Bson damaged = requireRepairedEvents ? UpdateEventDamage.wrongPositionOrTagIndex() : UpdateEventDamage.positionStoredAsString();
        if (!hasAny(startup.apply(eventStoreCollectionName), damaged)) {
            return;
        }
        if (requireRepairedEvents) {
            throw UpdateEventRepairValidator.damagedEventsExist(eventStoreCollectionName);
        }
        log.warn(UpdateEventRepairValidator.damagedEventsMessage(eventStoreCollectionName));
    }

    /**
     * Refuses to start when the position counter is missing, holds a value no writer stores, or is below the highest
     * numeric position or the highest position stored as a string, as
     * {@link UpdateEventDamage#counterRefusal(String, String, Document, Document, Document)} decides.
     * <p>
     * The check reads the highest numeric position, the highest string position and then the counter on the primary,
     * see {@link #startupCollections(MongoTemplate, boolean)}. It reads them twice, with local read concern and then
     * with majority read concern, and refuses when either set fails. So it refuses a counter lowered on the primary by
     * a write that hasn't reached a majority yet. It proves only what those reads show, which is a counter that
     * exists, is an int32 or an int64 of 0 or more, and is at least the highest numeric position and the highest
     * string that converts to a {@code long}. It can't see a counter lowered after startup, or a position a consumer
     * recorded from a reservation whose append failed. Occurrent's own writers raise the counter before a position
     * becomes visible and nothing in Occurrent lowers it, so a counter that ends up below a position needs a write
     * from outside Occurrent, such as a restore or a copy.
     * <p>
     * With no positioned event no counter is needed, so only {@code requireRepairedEvents} reads the counter then, to
     * refuse a value no writer stores. {@link UpdateEventDamage#counterMissing(String, String)} says why the events are
     * read first. A store that writes position hints both event reads on the position index, so it walks that index
     * from its highest number and reads only its string keys, instead of scanning the collection. With string positions
     * the string read fetches every event that has one, and no test measures that on a large collection. A store that writes
     * no position reads no string position here, since this check runs on it only under {@code requireRepairedEvents},
     * which refuses a string position before this check.
     */
    private void failOnWrongCounter(Function<String, MongoCollection<Document>> startup, boolean requireRepairedEvents) {
        for (ReadConcern readConcern : List.of(ReadConcern.LOCAL, ReadConcern.MAJORITY)) {
            failOnWrongCounterAt(startup.andThen(collection -> collection.withReadConcern(readConcern)), requireRepairedEvents);
        }
    }

    private void failOnWrongCounterAt(Function<String, MongoCollection<Document>> startup, boolean requireRepairedEvents) {
        Document highestPositioned;
        Document highestStoredAsString = null;
        Document counter = null;
        try {
            MongoCollection<Document> events = startup.apply(eventStoreCollectionName);
            Bson positionIndex = Indexes.ascending(OccurrentCloudEventExtension.POSITION);
            FindIterable<Document> highest = events.find(UpdateEventDamage.positionIsANumber())
                    .sort(com.mongodb.client.model.Sorts.descending(OccurrentCloudEventExtension.POSITION))
                    .limit(1)
                    .projection(Projections.include(OccurrentCloudEventExtension.POSITION));
            highestPositioned = (writesPosition() ? highest.hint(positionIndex) : highest).first();
            if (writesPosition()) {
                highestStoredAsString = events.aggregate(UpdateEventDamage.highestPositionStoredAsString()).hint(positionIndex).first();
            }
            if (highestPositioned != null || highestStoredAsString != null || requireRepairedEvents) {
                counter = startup.apply(dcbPositionCollectionName).find(Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID)).first();
            }
        } catch (RuntimeException e) {
            throw translated(e);
        }
        IllegalStateException refusal = UpdateEventDamage.counterRefusal(eventStoreCollectionName, dcbPositionCollectionName, highestPositioned, highestStoredAsString, counter);
        if (refusal != null) {
            throw refusal;
        }
    }

    // The collections the startup checks read. A store that serves DCB reads them like every DCB command does, from its
    // own database with only the hook's settings, so a hook can't make a check pass over history it never reads. A store
    // without DCB reads through the template, as its stream commands do. Every startup read then goes to the primary with
    // majority read concern, whatever the hook or the template sets, and failOnWrongCounter reads everything once at local
    // read concern before its pass at majority. Each pass reads the events first and the counter last, which is
    // inferred to give a counter read at least as recent as the event reads while one primary answers both at one read
    // concern. No test runs an append between them.
    private Function<String, MongoCollection<Document>> startupCollections(MongoTemplate mongoTemplate, boolean dcbEnabled) {
        Function<String, MongoCollection<Document>> collections;
        if (dcbEnabled) {
            OneDatabase own = new OneDatabase(mongoTemplate.getMongoDatabaseFactory().getMongoDatabase(), null);
            collections = own::collection;
        } else {
            collections = name -> mongoTemplate.execute(name, collection -> collection);
        }
        return collections.andThen(collection -> collection.withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY));
    }

    // A client session can rule out a second client. When the clients differ, compare the collections on
    // the primary. Separate deployments can have the same replica set name, host names and ports.
    private void refusePreparedCollectionsOfAnotherDeployment(boolean requireRepairedEvents) {
        MongoDatabase database = mongoTemplate.getMongoDatabaseFactory().getMongoDatabase();
        for (String name : storeCollectionNames(requireRepairedEvents)) {
            MongoCollection<Document> own = database.getCollection(name);
            MongoCollection<Document> prepared = preparedAsTheTemplate(own);
            if (!own.getNamespace().equals(prepared.getNamespace())) {
                throw new NotTheStoresCollection(mongoTemplate, own.getNamespace(), prepared.getNamespace());
            }
            if (prepared == own || sameClient(own, prepared)) {
                continue;
            }
            try {
                Set<BsonDocument> expected = catalogEntries(own);
                if (!expected.isEmpty() && expected.equals(catalogEntries(prepared))) {
                    continue;
                }
            } catch (RuntimeException e) {
                throw new NotTheStoresCollection(own.getNamespace(), mongoTemplate, e);
            }
            throw new NotTheStoresCollection(own.getNamespace(), mongoTemplate, null);
        }
    }

    private List<String> storeCollectionNames(boolean requireRepairedEvents) {
        List<String> names = new ArrayList<>(List.of(eventStoreCollectionName));
        if (writesPosition() || requireRepairedEvents) {
            names.add(dcbPositionCollectionName);
        }
        if (eventStoreCapabilities.contains(DCB)) {
            names.add(dcbCheckpointCollectionName);
        }
        return names;
    }

    private boolean sameClient(MongoCollection<Document> own, MongoCollection<Document> prepared) {
        ClientSession started;
        try {
            started = sessionBindingNothing();
        } catch (RuntimeException e) {
            return false;
        }
        try (ClientSession session = started) {
            own.withReadPreference(ReadPreference.primary()).find(session).limit(1).projection(Projections.include(ID)).first();
            prepared.withReadPreference(ReadPreference.primary()).find(session).limit(1).projection(Projections.include(ID)).first();
            return true;
        } catch (RuntimeException e) {
            if (NotTheStoresCollection.isSessionOfAnotherClient(e)) {
                return false;
            }
            throw translated(e);
        }
    }

    // A restore can preserve the UUID, so compare the storage identifier on each primary too.
    private Set<BsonDocument> catalogEntries(MongoCollection<Document> collection) {
        List<Document> pipeline = List.of(new Document("$listCatalog", new Document()),
                new Document("$project", new Document("uuid", "$md.options.uuid").append("ident", 1).append(ID, 0)));
        var entries = collection.withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.LOCAL)
                .aggregate(pipeline, BsonDocument.class);
        return entries.map(this::checkedEntry).into(new HashSet<>());
    }

    private BsonDocument checkedEntry(BsonDocument entry) {
        if (!entry.isBinary("uuid") || entry.getBinary("uuid").getData().length != 16 || !entry.isString("ident")) {
            throw new IllegalStateException("Missing collection UUID or storage identifier in $listCatalog");
        }
        return entry;
    }

    private boolean hasAny(MongoCollection<Document> collection, Bson filter) {
        try {
            return collection.find(filter).limit(1).projection(Projections.include(ID)).first() != null;
        } catch (RuntimeException e) {
            throw translated(e);
        }
    }

    private void requireStreamCapability() {
        requireCapability(STREAM);
    }

    /**
     * Rejects any DCB-tagged event on the stream write path, regardless of which capabilities are enabled. A
     * dcbtags-carrying event written through write(...) would get no derived dcbTags array and no DCB position, so it
     * would be silently invisible to DCB reads. Enforcing this keeps the dcbtags extension and the dcbTags array
     * equivalent, which the capability filter relies on.
     */
    private static void rejectDcbTaggedEvents(List<CloudEvent> events) {
        if (events.stream().anyMatch(DcbCloudEvents::isDcbEvent)) {
            throw new IllegalArgumentException("A DCB-tagged event cannot be written through the stream write(...) API, use the DCB append(...) API instead.");
        }
    }

    private void requireDcbCapability() {
        requireCapability(DCB);
    }

    private void requireDcbOperation() {
        requireDcbCapability();
    }

    private void requireCapability(EventStoreCapability capability) {
        if (!eventStoreCapabilities.contains(capability)) {
            throw new UnsupportedOperationException(capability + " capability is not enabled for this SpringMongoEventStore");
        }
    }

    /**
     * Returns whether this store writes a global position, so position-requiring APIs are safe to call.
     */
    @Override
    public boolean writesPosition() {
        return eventStoreCapabilities.contains(DCB) || (eventStoreCapabilities.contains(STREAM) && streamPositionEnabled);
    }

    private void requirePosition() {
        if (!writesPosition()) {
            throw new UnsupportedOperationException("This SpringMongoEventStore does not write a position. Enable DCB, or do not call withoutStreamPosition() on a STREAM-only store, to use position-requiring APIs.");
        }
    }

    private static Query cloudEventIdEqualTo(String cloudEventId, URI cloudEventSource) {
        return Query.query(where("id").is(cloudEventId).and("source").is(cloudEventSource));
    }

    // Its own type so the template's exception translation passes it through unchanged, and no fallback or conflict
    // check takes it for a failed command
    private static final class NotTheStoresCollection extends IllegalStateException {
        // The assertion the driver fails a command with when its session comes from another client than its collection
        // (MongoClusterImpl.OperationExecutorImpl.getClientSession, 5.8.0)
        private static final String SESSION_OF_ANOTHER_CLIENT = "state should be: ClientSession from same MongoClient";

        NotTheStoresCollection(MongoTemplate template, MongoNamespace expected, MongoNamespace prepared) {
            super(template.getClass().getName() + ".prepareCollection returns " + expected + " as " + prepared
                  + ", and a DCB command must run on the database and collection its consistency token names. Route to another database with a MongoDatabaseFactory instead.");
        }

        private NotTheStoresCollection(MongoTemplate template, IllegalStateException driverRefusal) {
            super(template.getMongoDatabaseFactory().getClass().getName() + " gives one DCB command a session of another MongoClient than its database, and every DCB command of one read, append or catch-up must run through one client. Have the MongoDatabaseFactory answer one client for the sessions and databases of one operation.", driverRefusal);
        }

        private NotTheStoresCollection(MongoNamespace collection, MongoTemplate template, @Nullable Throwable cause) {
            super(template.getClass().getName() + ".prepareCollection returned " + collection
                  + " but the store cannot verify that both clients reach the same collection. "
                  + "Apply settings to the supplied collection or check that both clients can read its $listCatalog entry on the same deployment.", cause);
        }

        static @Nullable NotTheStoresCollection ofAnotherClient(MongoTemplate template, RuntimeException e) {
            return isSessionOfAnotherClient(e) ? new NotTheStoresCollection(template, (IllegalStateException) e) : null;
        }

        static boolean isSessionOfAnotherClient(RuntimeException e) {
            return e instanceof IllegalStateException refusal && SESSION_OF_ANOTHER_CLIENT.equals(refusal.getMessage());
        }
    }
}
