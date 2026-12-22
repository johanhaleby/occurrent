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
import com.mongodb.ErrorCategory;
import com.mongodb.MongoCommandException;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.MongoException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.Updates;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.v1.CloudEventV1;
import org.bson.BsonTimestamp;
import org.bson.BsonType;
import org.bson.Document;
import org.bson.types.ObjectId;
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
import org.occurrent.eventstore.api.blocking.internal.CompleteHistoryRead;
import org.occurrent.eventstore.api.blocking.internal.CompleteHistoryReads;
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
import org.occurrent.mongodb.spring.filterqueryconversion.internal.FilterConverter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.RetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoDatabaseUtils;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.BulkOperations;
import org.springframework.data.mongodb.core.MongoDatabaseFactorySupport;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Meta;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigInteger;
import java.net.URI;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
 * A decision read uses a MongoDB snapshot to get the markers, position counter and events at one point in time.
 * It uses the MongoDB transaction bound to the template's database factory, if there is one. That transaction must
 * read from the primary with
 * {@link ReadConcern#SNAPSHOT} and, through a mongos, commit with majority write concern. The read sees the
 * transaction's own writes. Use its consistency token before that transaction ends.
 * <p>
 * With no bound transaction the store opens its own snapshot and commits it with majority write concern. If Spring
 * synchronization is active, a decision read binds a snapshot transaction for the append when the read asks for no
 * marker versions or uses {@link DcbReadOptions#confirmingAppendBeforeSaving()}.
 * <p>
 * Decision reads require Spring's session binding for the template and database factory. Query options that request
 * partial results, a secondary, or a read concern other than snapshot fail the read.
 * <p>
 * A read with an explicit upper position that asks for no marker versions is a replay. A conditional append refuses its token.
 * <p>
 * The store answers {@link DcbAppendConfirmation} with a majority read on the primary that joins no session.
 */
@NullMarked
public class SpringMongoEventStore implements EventStore, EventStoreOperations, EventStoreQueries, ReadEventStreamWithFilter, DcbEventStore, PositionOrderedReader, CompleteHistoryReads, DcbAppendConfirmation, CatchupReads, DcbCatchupReads {

    private static final Logger log = LoggerFactory.getLogger(SpringMongoEventStore.class);

    private static final String ID = "_id";
    private static final Set<String> TEMPLATE_SESSION_METHODS = Set.of(
            "getMongoDatabaseFactory", "getDb", "doGetDatabase", "getCollection", "withSession",
            "prepareDatabase", "prepareCollection", "find", "findOne", "findById", "doFind", "doFindOne",
            "exists", "insert", "doInsert", "doInsertBatch", "insertDocumentList", "bulkOps", "execute");

    // Sessions bound to a synchronization that a write of the store ran in, by identity, let go with the session
    private static final Set<Object> BOUND_SESSIONS_WRITTEN_IN = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

    private final MongoTemplate mongoTemplate;
    private final String eventStoreCollectionName;
    private final String dcbPositionCollectionName;
    private final String dcbCheckpointCollectionName;
    private final TimeRepresentation timeRepresentation;
    private final TransactionTemplate transactionTemplate;
    private final Function<Query, Query> queryOptions;
    // Marks, on the calling thread, a readInPositionOrder made for readCompleteInPositionOrder
    private final CompleteHistoryRead completeHistoryRead = new CompleteHistoryRead();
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
        this.dcbStreamIdGenerator = config.dcbStreamIdGenerator;
        this.streamPositionEnabled = resolveStreamPositionEnabled(config, eventStoreCollectionName, mongoTemplate);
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
        // Before the unpositioned check, which throws when requireBackfilledPosition is set. An event whose
        // position updateEvent dropped has no position field either, so that check would fail startup
        // naming the position backfill, and backfilling such an event assigns a wrong position for good.
        // requireRepairedEvents runs the damage check on a store that writes no position too, since the two ways
        // that happens are withoutStreamPosition() and the resolver turning position off over unpositioned
        // history, and an operator who asked to be refused meant both.
        if (writesPosition() || config.requireRepairedEvents) {
            warnOrFailOnEventsDamagedByUpdateEvent(eventStoreCollectionName, dcbPositionCollectionName, mongoTemplate, config.requireRepairedEvents);
        }
        if (writesPosition()) {
            checkForUnpositionedEvents(eventStoreCollectionName, mongoTemplate, config.requireBackfilledPosition);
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

        // Minted once, outside the retry, and reused across attempts. Absent when there is nothing to stamp it on, so a
        // call that persists no events reports no append id (ADR 132, decision 4).
        final Optional<AppendId> appendId = events.isEmpty() ? Optional.empty() : Optional.of(AppendId.mint());

        // Reserved before the transaction reads anything, so the counter update never waits for a second connection
        // while the transaction holds the first one, which a load-balanced client pins to the transaction
        boolean reservesPositions = writesPosition() && !events.isEmpty();
        LongSupplier reservePositions = () -> reservesPositions ? reservePositions(events.size()) : 0;
        boolean joinsATransaction = joinsATransaction();

        Function<Long, TransactionCallback<StreamVersionDiff>> writeLogic = reservedPosition -> transactionStatus -> {
            Document latestEvent = latestEventOfStream(streamId);
            long currentStreamVersion = latestEvent == null ? 0 : latestEvent.getLong(STREAM_VERSION);

            if (!isFulfilled(currentStreamVersion, writeCondition)) {
                throw new WriteConditionNotFulfilledException(streamId, currentStreamVersion, writeCondition);
            }

            // A write that committed between the reservation and the stream version read can hold higher positions,
            // and writing below it would put this stream's versions out of position order. Joined to a caller's
            // transaction there is no retry, so the block is replaced in place. An attempt that never commits leaves a
            // gap in the positions.
            long firstReservedPosition = reservedPosition;
            Long latestPosition = latestEvent == null || !reservesPositions ? null : positionOf(latestEvent);
            while (latestPosition != null && firstReservedPosition <= latestPosition) {
                if (!joinsATransaction) {
                    throw new ReservedPositionsBelowStreamException();
                }
                firstReservedPosition = reservePositions.getAsLong();
            }

            List<Document> cloudEventDocuments = convertCloudEventsToDocuments(streamId, events.stream(), currentStreamVersion);

            final long newStreamVersion;
            if (!cloudEventDocuments.isEmpty()) {
                if (writesPosition()) {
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
                RetryStrategy.retry().retryIf(e -> e instanceof ReservedPositionsBelowStreamException || (e instanceof WriteConditionNotFulfilledException && writeCondition.isAnyStreamVersion())),
                () -> transactionTemplate.execute(writeLogic.apply(reservePositions.getAsLong()))));
        return new WriteResult(streamId, streamVersion.oldStreamVersion, streamVersion.newStreamVersion, appendId);
    }

    @Override
    public WriteResult write(String streamId, List<CloudEvent> events) {
        return write(streamId, StreamVersionWriteCondition.any(), events);
    }

    @Override
    public DcbEventStream read(DcbCriteria criteria, DcbReadOptions options) {
        requireDcbCapability();
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        if (!options.versionsRequested() && options.upToPosition().isPresent()) {
            return readReplay(criteria, options, callerTransactionSession() != null);
        }
        requireVerifiableTemplate();
        ClientSession caller = callerTransactionSession();
        if (caller != null) {
            return readInCallerTransaction(caller, criteria, options, options.firstOperationOfTransaction());
        }
        if ((!options.versionsRequested() || options.confirmsAppendBeforeSaving()) && TransactionSynchronizationManager.isSynchronizationActive()) {
            return readInCallerTransaction(bindSnapshotToSynchronization(), criteria, options, true);
        }
        return readInOwnTransaction(criteria, options, wantsMarkerVersions(criteria, options));
    }

    private DcbEventStream readReplay(DcbCriteria criteria, DcbReadOptions options, boolean inCallerTransaction) {
        if (inCallerTransaction || (deployment != MongoDeployment.MONGOS && !TransactionSynchronizationManager.isSynchronizationActive())) {
            return replayWith(mongoTemplate, criteria, options, inCallerTransaction);
        }
        try (ClientSession session = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build())) {
            MongoTemplate sessionTemplate = mongoTemplate.withSession(session);
            sessionTemplate.setSessionSynchronization(NEVER);
            if (mongoTemplate.hasReadPreference()) {
                sessionTemplate.setReadPreference(mongoTemplate.getReadPreference());
            }
            return replayWith(sessionTemplate, criteria, options, false);
        }
    }

    private DcbEventStream replayWith(MongoTemplate template, DcbCriteria criteria, DcbReadOptions options, boolean inCallerTransaction) {
        return DcbTokenProvenance.replayOnly(readWithoutMarkerVersions(criteria, options, () -> consistencyToken(criteria, template),
                () -> positionOf(template), template, queryOptions, inCallerTransaction));
    }

    private ClientSession bindSnapshotToSynchronization() {
        MongoDatabaseFactory factory = mongoTemplate.getMongoDatabaseFactory();
        if (factory.getClass() != SimpleMongoClientDatabaseFactory.class || TransactionSynchronizationManager.hasResource(factory)) {
            throw new IllegalStateException("Cannot bind a new MongoDB snapshot transaction to this Spring synchronization for a DCB read");
        }

        // Spring registers commit and rollback for the session and acquires a database without running a command.
        // Set the transaction options on that same session before its first command.
        MongoDatabaseUtils.getDatabase(factory, ALWAYS);
        ClientSession session = requireNonNull(callerTransactionSession(), "Spring did not bind a MongoDB transaction for the DCB read");
        if (!DcbTokenProvenance.readsAtOnePointInTime(session.getTransactionOptions(), deployment)) {
            session.abortTransaction();
            session.startTransaction(DcbTokenProvenance.snapshotReadOptions());
        }
        return session;
    }

    private void requireVerifiableTemplate() {
        MongoDatabaseFactory factory = mongoTemplate.getMongoDatabaseFactory();
        if (!(factory instanceof MongoDatabaseFactorySupport<?>)) {
            throw new IllegalStateException("Cannot verify the MongoDB session a DCB operation uses. Use Spring's standard MongoDB database factory.");
        }
        for (Class<?> type = mongoTemplate.getClass(); type != MongoTemplate.class; type = type.getSuperclass()) {
            if (Arrays.stream(type.getDeclaredMethods()).anyMatch(method -> TEMPLATE_SESSION_METHODS.contains(method.getName()))) {
                throw new IllegalStateException("Cannot verify the MongoDB session a DCB operation uses through overrides on " + type.getName());
            }
        }
        try {
            Class<?> binding = factory.getClass().getMethod("withSession", ClientSession.class).getDeclaringClass();
            if (binding != SimpleMongoClientDatabaseFactory.class && binding != MongoDatabaseFactorySupport.class) {
                throw new IllegalStateException("Cannot verify a database factory that overrides withSession. Use Spring's standard MongoDB session binding for DCB.");
            }
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException("Cannot verify the MongoDB database factory's session binding for DCB", e);
        }
    }

    private @Nullable ClientSession callerTransactionSession() {
        MongoDatabaseFactory factory = mongoTemplate.getMongoDatabaseFactory();
        Object holder = TransactionSynchronizationManager.getResource(factory);
        ClientSession session = holder != null && DcbTokenProvenance.sessionOfSpringResourceHolder(holder) instanceof ClientSession bound
                && bound.hasActiveTransaction() ? bound : null;
        DcbTokenProvenance.requireIdentifiedTransaction(session != null, factory.isTransactionActive());
        if (session != null && (!TransactionSynchronizationManager.isSynchronizationActive() || !AopUtils.isJdkDynamicProxy(mongoTemplate.getDb()))) {
            throw new IllegalStateException("The MongoTemplate does not join the bound MongoDB transaction. Enable Spring session synchronization for DCB.");
        }
        return session;
    }

    private DcbEventStream readInCallerTransaction(ClientSession caller, DcbCriteria criteria, DcbReadOptions options, boolean mayReportVersions) {
        DcbTokenProvenance.requireReadableTransaction(caller.getTransactionOptions(), deployment);
        DcbTokenProvenance.Generation before = DcbTokenProvenance.Generation.of(caller);
        DcbEventStream stream;
        if (wantsMarkerVersions(criteria, options) && mayReportVersions) {
            stream = readMarkerVersionsWith(mongoTemplate, criteria, options, true);
        } else {
            if (options.afterVersions().isPresent()) {
                Object holder = TransactionSynchronizationManager.getResource(mongoTemplate.getMongoDatabaseFactory());
                String reason = holder != null && BOUND_SESSIONS_WRITTEN_IN.contains(holder)
                        ? "The read runs in a session that the event store wrote in, whose writes may still abort"
                        : "The read runs inside a transaction the caller owns, whose writes may still abort";
                throw new DcbSnapshotInvalidException(criteria, options.afterVersions().orElseThrow(), reason);
            }
            stream = readDecisionEvents(mongoTemplate, criteria, options, true);
        }
        ClientSession after = callerTransactionSession();
        return DcbTokenProvenance.stamped(stream, before, after == null ? null : DcbTokenProvenance.Generation.of(after));
    }

    private boolean wantsMarkerVersions(DcbCriteria criteria, DcbReadOptions options) {
        if (!options.versionsRequested()) {
            return false;
        }
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        if (!resumeFromMarkerVersions) {
            afterVersions.ifPresent(saved -> {
                throw new DcbSnapshotInvalidException(criteria, saved, "Resuming from marker versions is turned off for this event store (resumeFromMarkerVersions)");
            });
            return false;
        }
        if (criteria instanceof DcbCriteria.MatchAll) {
            afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, Map.of()));
            return false;
        }
        return true;
    }

    private DcbEventStream readDecisionEvents(MongoTemplate template, DcbCriteria criteria, DcbReadOptions options, boolean inCallerTransaction) {
        return readWithoutMarkerVersions(criteria, options, () -> DcbMarkerVersionsDocuments.consistencyToken(criteria, decisionMarkers(criteria, template)),
                () -> decisionPosition(template), template, this::decisionQuery, inCallerTransaction);
    }

    private Map<String, Document> decisionMarkers(DcbCriteria criteria, MongoTemplate template) {
        Set<String> keys = DcbMarkerModel.queryMarkerKeys(criteria);
        return keys.isEmpty() ? Map.of() : DcbMarkerVersionsDocuments.markersByKey(template.find(
                markersQuery(keys).withReadPreference(ReadPreference.primary()), Document.class, dcbCheckpointCollectionName));
    }

    private long decisionPosition(MongoTemplate template) {
        Document counter = template.findOne(Query.query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID)).withReadPreference(ReadPreference.primary()),
                Document.class, dcbPositionCollectionName);
        return counter == null ? 0 : ((Number) counter.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
    }

    private Query decisionQuery(Query query) {
        Query configured = queryOptions.apply(query);
        ReadPreference preference = configured.getReadPreference();
        if ((mongoTemplate.hasReadPreference() && !ReadPreference.primary().equals(mongoTemplate.getReadPreference()))
                || (preference != null && !ReadPreference.primary().equals(preference))) {
            throw new IllegalStateException("A DCB decision read requires primary read preference");
        }
        ReadConcern concern = configured.getReadConcern();
        if (concern != null && !ReadConcern.SNAPSHOT.equals(concern)) {
            throw new IllegalStateException("A DCB decision read requires snapshot read concern");
        }
        if (configured.getMeta().getFlags().contains(Meta.CursorOption.PARTIAL)) {
            throw new IllegalStateException("A DCB decision read cannot allow partial results");
        }
        return configured.withReadPreference(ReadPreference.primary());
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
        // A query that returns its own meta from getMeta() ignores the copy, and the read would still allow partial results
        if (query.getMeta().getFlags().contains(Meta.CursorOption.PARTIAL)) {
            throw new IllegalStateException("A catch-up history read cannot allow partial results, but the query options return a Query whose meta still does");
        }
        return query;
    }

    private DcbEventStream readWithoutMarkerVersions(DcbCriteria criteria, DcbReadOptions options, Supplier<DcbConsistencyToken> consistencyToken,
                                                     LongSupplier currentPosition, MongoTemplate template, Function<Query, Query> readQueryOptions,
                                                     boolean inCallerTransaction) {
        DcbConsistencyToken readToken = consistencyToken.get();
        long highWatermark = currentPosition.getAsLong();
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
        List<CloudEvent> events = template.find(readQueryOptions.apply(mongoQuery), Document.class, eventStoreCollectionName).stream()
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document))
                .collect(Collectors.toCollection(ArrayList::new));
        if (backward) {
            Collections.reverse(events);
        }
        return new DcbEventStream(events, highWatermark, readToken);
    }

    private DcbEventStream readInOwnTransaction(DcbCriteria criteria, DcbReadOptions options, boolean withVersions) {
        try (ClientSession clientSession = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())) {
            clientSession.startTransaction(markerVersionsTransactionOptions);
            MongoTemplate sessionTemplate = mongoTemplate.withSession(clientSession);
            sessionTemplate.setSessionSynchronization(NEVER);
            DcbEventStream stream = withVersions
                    ? readMarkerVersionsWith(sessionTemplate, criteria, options, false)
                    : readDecisionEvents(sessionTemplate, criteria, options, false);
            clientSession.commitTransaction();
            return stream;
        } catch (DcbSnapshotInvalidException e) {
            throw e;
        } catch (DataAccessException | MongoException e) {
            if (!withVersions) {
                throw e;
            }
            if (options.afterVersions().isPresent()) {
                throw new DcbSnapshotInvalidException(criteria, options.afterVersions().get(),
                        "The event store could not take a consistent snapshot to compare the saved marker versions against", e);
            }
            return readInOwnTransaction(criteria, options, false);
        }
    }

    private DcbEventStream readMarkerVersionsWith(MongoTemplate template, DcbCriteria criteria, DcbReadOptions options, boolean inCallerTransaction) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        Map<String, Document> markers = decisionMarkers(criteria, template);
        Map<String, DcbConsistencyToken.MarkerObservation> observed = DcbMarkerVersionsDocuments.observe(markerKeys, markers);
        Optional<DcbMarkerVersions> afterVersions = options.afterVersions();
        afterVersions.ifPresent(saved -> DcbMarkerVersionsSupport.requireResumable(criteria, saved, observed));

        long highWatermark = decisionPosition(template);
        long readUpTo = inCallerTransaction ? Long.MAX_VALUE : highWatermark;
        long upperBound = Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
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
        List<CloudEvent> events = template.find(decisionQuery(mongoQuery), Document.class, eventStoreCollectionName).stream()
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document))
                .collect(Collectors.toCollection(ArrayList::new));
        if (backward) {
            Collections.reverse(events);
        }
        Optional<DcbMarkerVersions> markerVersions = DcbMarkerVersionsSupport.mayReportVersions(options) ? DcbMarkerVersionsSupport.versionsOf(criteria, markerKeys, observed) : Optional.empty();
        return new DcbEventStream(events, highWatermark, DcbMarkerVersionsDocuments.consistencyToken(criteria, markers), markerVersions);
    }

    @Override
    public boolean isConfirmed(DcbAppendResult appendResult) {
        requireNonNull(appendResult, DcbAppendResult.class.getSimpleName() + " cannot be null");
        Optional<AppendId> appendId = appendResult.appendId();
        if (appendId.isEmpty()) {
            return false;
        }
        try {
            Bson filter = Filters.and(
                    Filters.eq(OccurrentCloudEventExtension.APPEND_ID, appendId.get().toString()),
                    Filters.gte(OccurrentCloudEventExtension.POSITION, appendResult.firstSequencePosition()),
                    Filters.lte(OccurrentCloudEventExtension.POSITION, appendResult.lastSequencePosition()));
            return mongoTemplate.getMongoDatabaseFactory().getMongoDatabase().getCollection(eventStoreCollectionName)
                    .withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary())
                    .find(filter).projection(Projections.include(ID)).limit(1).first() != null;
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
        requireDcbCapability();
        return appendDcb(events, null);
    }

    @Override
    public DcbAppendResult append(List<CloudEvent> events, DcbAppendCondition condition) {
        requireDcbCapability();
        requireNonNull(condition, "Append condition cannot be null");
        return appendDcb(events, condition);
    }

    @Override
    public boolean exists(DcbCriteria criteria, DcbReadOptions options) {
        requireDcbCapability();
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return mongoTemplate.exists(queryOptions.apply(toDcbMongoQuery(criteria, lowerBound(options), upperBound(options))), eventStoreCollectionName);
    }

    @Override
    public long count(DcbCriteria criteria, DcbReadOptions options) {
        requireDcbCapability();
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(options, "Read options cannot be null");
        return mongoTemplate.count(queryOptions.apply(toDcbMongoQuery(criteria, lowerBound(options), upperBound(options))), eventStoreCollectionName);
    }

    private long lowerBound(DcbReadOptions options) {
        return options.afterPosition().orElse(0);
    }

    private long upperBound(DcbReadOptions options) {
        long readUpTo = readUpTo(currentPosition(), mongoTemplate);
        return Math.min(readUpTo, options.upToPosition().orElse(readUpTo));
    }

    // A read through this store's template inside a MongoDB transaction on its database factory sees that transaction's
    // snapshot and its own appends, but only with synchronization active, without which a template on a plain factory
    // runs no session.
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
    // configured query options, so they can't lower it, and a read preference they set is kept for the replay reads.
    private final class SpringCatchupReadScope implements CatchupReadScope, DcbCatchupReadScope {
        private final ClientSession session;
        private final MongoTemplate template;
        private final @Nullable String liveStart;

        SpringCatchupReadScope(@Nullable String notBefore) {
            this.session = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().causallyConsistent(true).build());
            try {
                this.template = mongoTemplate.withSession(session);
                // Never the session of a transaction the caller has open, since that transaction may abort
                this.template.setSessionSynchronization(NEVER);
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
            Query counter = new Query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID)).withReadConcern(ReadConcern.MAJORITY).withReadPreference(ReadPreference.primary());
            return template.findOne(counter, Document.class, dcbPositionCollectionName);
        }

        private Query majority(Query query) {
            return withoutPartialResults(queryOptions.apply(query)).withReadConcern(ReadConcern.MAJORITY);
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
            return SpringMongoEventStore.this.readInPositionOrder(filter, range, this::currentPosition, template, this::majority);
        }

        @Override
        public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
            requireStreamCapability();
            requireNonNull(filter, Filter.class.getSimpleName() + " cannot be null");
            requireNonNull(sortBy, SortBy.class.getSimpleName() + " cannot be null");
            Query query = majority(FilterConverter.convertFilterToQuery(timeRepresentation, filter));
            return readCloudEvents(query, skip, limit, sortBy, template)
                    .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
        }

        @Override
        public DcbEventStream read(DcbCriteria criteria, DcbReadOptions options) {
            requireDcbCapability();
            requireNonNull(criteria, "Criteria cannot be null");
            DcbCatchupReadScope.requirePositionRange(options);
            return DcbTokenProvenance.replayOnly(readWithoutMarkerVersions(criteria, options,
                    () -> consistencyToken(criteria, template), this::currentPosition, template, this::majority, false));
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
        requireUsableToken(condition);

        // Reserve the position block once, before the transaction body, outside the append's transaction and any
        // caller's. MongoDB serializes the counter findAndModify as one atomic document update without a transaction
        // conflict, and the block is reused across transient-transaction-error retries. A doomed or condition-failed
        // append abandons its block, so position may have gaps (DCB permits this, see ADR 0021).
        long firstPosition = reservePositions(eventsToAppend.size());
        long lastPosition = firstPosition + (eventsToAppend.size() - 1);
        // A DCB append always persists at least one event (validateDcbEvents above refuses an empty list), so this
        // is minted unconditionally, unlike the stream write path.
        AppendId appendId = AppendId.mint();

        return recordingAWriteInABoundSession(() -> retryOnlyWhenThisStoreOwnsTheTransaction(transientConflictRetryWithDeadline(),
                () -> appendDcbInTransaction(streamId, eventsToAppend, condition, firstPosition, lastPosition, appendId)));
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
        return joinsATransaction() ? action.get() : retry.execute(action);
    }

    private boolean joinsATransaction() {
        return TransactionSynchronizationManager.isActualTransactionActive()
                || TransactionSynchronizationManager.getResource(mongoTemplate.getMongoDatabaseFactory()) != null;
    }

    private void requireUsableToken(@Nullable DcbAppendCondition condition) {
        if (condition != null) {
            condition.consistencyToken().ifPresent(token -> {
                if (!DcbTokenProvenance.isTransactionBound(token)) {
                    DcbTokenProvenance.requireUsable(token, null);
                    return;
                }
                requireVerifiableTemplate();
                ClientSession caller = callerTransactionSession();
                DcbTokenProvenance.requireUsable(token, caller == null ? null : DcbTokenProvenance.Generation.of(caller));
                requireTransactionTemplateThatJoins();
            });
        }
    }

    private void requireTransactionTemplateThatJoins() {
        int propagation = transactionTemplate.getPropagationBehavior();
        boolean joins = propagation == TransactionDefinition.PROPAGATION_REQUIRED
                || propagation == TransactionDefinition.PROPAGATION_SUPPORTS
                || propagation == TransactionDefinition.PROPAGATION_MANDATORY;
        if (!joins || !(transactionTemplate.getTransactionManager() instanceof MongoTransactionManager manager)
                || !mongoTemplate.getMongoDatabaseFactory().equals(manager.getDatabaseFactory())) {
            throw new IllegalStateException("The append must join the transaction that supplied the DCB token. Configure the TransactionTemplate to join it.");
        }
    }

    private DcbAppendResult appendDcbInTransaction(String streamId, List<CloudEvent> eventsToAppend, @Nullable DcbAppendCondition condition, long firstPosition, long lastPosition, AppendId appendId) {
        return requireNonNull(transactionTemplate.execute(transactionStatus -> {
            requireUsableToken(condition);
            long currentStreamVersion = currentStreamVersion(streamId);
            // The same stripe for every event and every attempt of this append, since the append id is created once
            int stripe = DcbMarkerModel.stripeOf(appendId, spreadTypeMarkerWrites);
            final Map<String, Document> markers;
            if (condition != null) {
                markers = enforceAppendCondition(condition, eventsToAppend, lastPosition, stripe);
            } else {
                // An unconditional append still increments its events' markers, so a concurrent conditional append whose
                // criteria match one of these events, other than DcbCriteria.all() (ADR 0030), shares a marker with it,
                // serializes against it, and its check observes it. Without this, nothing forces a write-write conflict
                // and a concurrent conditional append's snapshot could miss this append (write skew). See ADR 0021.
                markers = incrementConflictMarkers(DcbMarkerModel.eventMarkerKeys(eventsToAppend, stripe), lastPosition);
            }

            List<Document> documents = convertDcbCloudEventsToDocuments(streamId, eventsToAppend, currentStreamVersion, firstPosition, appendId);
            DcbMarkerVersionsDocuments.stampMarkerVersions(documents, eventsToAppend, markers, stripe);
            insertAllDcb(streamId, currentStreamVersion, documents);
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

    // Through a mongos the append's transaction reads each shard from when it first touched it, so it can miss an event
    // that the markers it read reflect. The events are queried in a read-only snapshot transaction of the store's own
    // instead, on a session no synchronization binds, and the answer counts only when that snapshot holds the markers
    // the append read. Anything else refuses (ADR 175).
    private boolean conflictsInASnapshotOfItsOwn(DcbCriteria criteria, Map<String, DcbConsistencyToken.MarkerObservation> current, Query matchingEvent) {
        try (ClientSession snapshotSession = mongoTemplate.getMongoDatabaseFactory().getSession(ClientSessionOptions.builder().build())) {
            snapshotSession.startTransaction(markerVersionsTransactionOptions);
            MongoTemplate sessionTemplate = mongoTemplate.withSession(snapshotSession);
            sessionTemplate.setSessionSynchronization(NEVER);
            Map<String, DcbConsistencyToken.MarkerObservation> inSnapshot = DcbMarkerVersionsDocuments.observe(current.keySet(), queryMarkers(criteria, sessionTemplate));
            boolean conflict = !DcbAppendConditionCheck.snapshotHoldsTheAppendsRead(current, inSnapshot) || sessionTemplate.exists(matchingEvent, eventStoreCollectionName);
            snapshotSession.commitTransaction();
            return conflict;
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

    private Map<String, Document> enforceAppendCondition(DcbAppendCondition condition, List<CloudEvent> eventsToAppend, long lastPosition, int stripe) {
        Optional<DcbConsistencyToken> expectedToken = condition.consistencyToken();
        final boolean conflict;
        if (expectedToken.isPresent()) {
            // The condition carries the consistency token the command observed when it read the query
            // (DcbEventStream.consistencyToken()). The check compares each of the query's markers with what the read
            // saw of it, and then queries the events above those versions for an item that needs it (ADR 0149). This is
            // immune to read-watermark overshoot, unlike a position-based check, because marker versions bump inside the
            // append transaction at commit, not when positions are reserved.
            Map<String, Document> markers = queryMarkers(condition.criteria(), mongoTemplate);
            Map<String, DcbConsistencyToken.MarkerObservation> current = DcbMarkerVersionsDocuments.observe(DcbMarkerModel.queryMarkerKeys(condition.criteria()), markers);
            Scope scope = Scope.of(deployment);
            conflict = switch (DcbAppendConditionCheck.check(expectedToken.get(), condition.criteria(), current, scope)) {
                case DcbAppendConditionCheck.Pass ignored -> false;
                case DcbAppendConditionCheck.Refuse ignored -> true;
                case DcbAppendConditionCheck.QueryEvents query -> {
                    Query matchingEvent = new Query(new Criteria().orOperator(query.items().stream()
                            .map(item -> new Criteria().andOperator(toCriteria(item.item()), markerVersionsCriteria(DcbMarkerVersionsDocuments.selections(item, markers))))
                            .toList()));
                    if (scope == Scope.SNAPSHOT_THROUGH_MONGOS && !DcbTokenProvenance.isTransactionBound(expectedToken.get())) {
                        yield conflictsInASnapshotOfItsOwn(condition.criteria(), current, matchingEvent);
                    }
                    yield mongoTemplate.exists(matchingEvent, eventStoreCollectionName);
                }
            };
        } else {
            // No token: an absolute "fail if any matching event exists" guard. Checks the live events rather than
            // marker versions, so it means "currently exists" (surviving deletes and marker pruning) rather than
            // "ever appended". The marker increments below still serialize concurrent unconditional guards on the
            // same boundary, so two of them cannot both pass.
            conflict = mongoTemplate.exists(toDcbMongoQuery(condition.criteria(), 0, Long.MAX_VALUE), eventStoreCollectionName);
        }
        if (conflict) {
            throw new DcbAppendConditionNotFulfilledException(condition, currentPosition());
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
        return incrementConflictMarkers(markerKeys, lastPosition);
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
    private Map<String, Document> incrementConflictMarkers(Set<String> markerKeys, long lastPosition) {
        if (markerKeys.isEmpty()) {
            return Map.of();
        }
        // One unordered bulk write rather than one round trip per key, so a boundary with several tags and types costs
        // one round trip inside the transaction instead of K serial ones. Each marker gets its upsert and an update
        // that gives a marker an older writer created an epoch. In either order the two leave it with one epoch.
        BulkOperations bulkOperations = mongoTemplate.bulkOps(BulkOperations.BulkMode.UNORDERED, dcbCheckpointCollectionName);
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
        bulkOperations.execute();
        return DcbMarkerVersionsDocuments.markersByKey(mongoTemplate.find(markersQuery(markerKeys), Document.class, dcbCheckpointCollectionName));
    }

    // The optimistic-concurrency token for a query: what the read saw of each of its conflict markers. Because versions
    // bump inside the append transaction, not when positions are reserved, this token is immune to the read-watermark
    // overshoot a position-based check suffers (ADR 0021). Outside a caller's transaction it reflects only committed
    // appends.
    private DcbConsistencyToken consistencyToken(DcbCriteria criteria, MongoTemplate template) {
        return DcbMarkerVersionsDocuments.consistencyToken(criteria, queryMarkers(criteria, template));
    }

    // Read the query's markers in one query, which narrows the window a concurrent append can tear across and doesn't close
    // it. A find can yield between documents, and through a mongos it reads each shard on its own (ADR 0149).
    private Map<String, Document> queryMarkers(DcbCriteria criteria, MongoTemplate template) {
        Set<String> markerKeys = DcbMarkerModel.queryMarkerKeys(criteria);
        if (markerKeys.isEmpty()) {
            return Map.of();
        }
        return DcbMarkerVersionsDocuments.markersByKey(template.find(markersQuery(markerKeys), Document.class, dcbCheckpointCollectionName));
    }

    /**
     * Reserves a contiguous block of {@code eventCount} DCB positions by incrementing one global counter document. Every
     * DCB append passes through this single document, so it is a serialization point and an inherent throughput ceiling
     * for the store as a whole under very high append rates. It runs on the database factory's own database, outside
     * the append transaction and outside any transaction of the caller (ADR 0021), so it does not turn into transaction
     * conflicts, and so it waits for {@link DcbMarkerModel#reservationWriteConcern majority} for at most
     * {@code markerVersionsCommitTimeout}, or the client's {@code timeoutMS} when that is set and not 0. The global
     * monotonic sequence cannot be sharded away.
     */
    private long reservePositions(int eventCount) {
        Bson counterId = Filters.eq(ID, DcbMarkerModel.POSITION_DOCUMENT_ID);
        Bson fits = Filters.and(counterId,
                Filters.gte(DcbMarkerModel.COUNTER_POSITION, 0L),
                Filters.lte(DcbMarkerModel.COUNTER_POSITION, Long.MAX_VALUE - eventCount),
                Filters.or(Filters.type(DcbMarkerModel.COUNTER_POSITION, BsonType.INT32),
                        Filters.type(DcbMarkerModel.COUNTER_POSITION, BsonType.INT64)),
                Filters.not(Filters.type(DcbMarkerModel.COUNTER_POSITION, BsonType.ARRAY)));
        Bson increment = Updates.inc(DcbMarkerModel.COUNTER_POSITION, (long) eventCount);
        FindOneAndUpdateOptions returnUpdatedCounter = new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER);
        Document updated;
        try {
            MongoCollection<Document> collection = reservationCollection();
            updated = collection.findOneAndUpdate(fits, increment, returnUpdatedCounter);
            if (updated == null) {
                // Match only the counter ID when creating it. If another writer inserts it, retry the guarded increment.
                try {
                    if (collection.updateOne(counterId, Updates.setOnInsert(DcbMarkerModel.COUNTER_POSITION, (long) eventCount),
                            new UpdateOptions().upsert(true)).getUpsertedId() != null) {
                        return 1;
                    }
                } catch (MongoException e) {
                    if (ErrorCategory.fromErrorCode(e.getCode()) != ErrorCategory.DUPLICATE_KEY) {
                        throw e;
                    }
                }
                updated = collection.findOneAndUpdate(fits, increment, returnUpdatedCounter);
            }
        } catch (RuntimeException e) {
            DataAccessException translated = mongoTemplate.getExceptionTranslator().translateExceptionIfPossible(e);
            throw translated == null ? e : translated;
        }
        if (updated == null) {
            throw new IllegalStateException("The position counter of the event collection '"
                    + eventStoreCollectionName + "' has too few positions left in the int64 range for a batch of size " + eventCount + ".");
        }
        long lastPosition = ((Number) updated.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
        return lastPosition - eventCount + 1;
    }

    private MongoCollection<Document> reservationCollection() {
        MongoCollection<Document> collection = mongoTemplate.getMongoDatabaseFactory().getMongoDatabase().getCollection(dcbPositionCollectionName);
        collection = collection.withWriteConcern(DcbMarkerModel.reservationWriteConcern(collection.getWriteConcern(), markerVersionsCommitTimeout));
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
        return readInPositionOrder(filter, range, this::currentPosition, mongoTemplate,
                completeHistoryRead.isActive() ? query -> withoutPartialResults(queryOptions.apply(query)) : queryOptions);
    }

    /**
     * Internal. Reads like {@link #readInPositionOrder(Filter, PositionRange)} with partial results turned off, see
     * {@link CompleteHistoryReads}. It goes through {@link #readInPositionOrder(Filter, PositionRange)} itself, so a
     * subclass that overrides that method decides what the read returns, as it does for any other caller. Partial
     * results are turned off for the reads the override makes on the calling thread, while it runs or while its stream
     * is traversed. A read the override makes on another thread gets the store's own options.
     */
    @Override
    public Stream<CloudEvent> readCompleteInPositionOrder(Filter filter, PositionRange range) {
        return completeHistoryRead.around(() -> readInPositionOrder(filter, range));
    }

    // The head, the template and the query options are passed in so a catch-up read scope can read through its own
    // session at its own read concern
    private Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range, LongSupplier currentPosition, MongoTemplate template, Function<Query, Query> readQueryOptions) {
        requireNonNull(filter, "Filter cannot be null");
        requireNonNull(range, "Position range cannot be null");

        long highWatermark = readUpTo(currentPosition.getAsLong(), template);
        long upperBound = Math.min(highWatermark, range.upToPosition().orElse(highWatermark));
        long lowerBound = range.afterPosition().orElse(0);

        Criteria positionCriteria = where(OccurrentCloudEventExtension.POSITION).gt(lowerBound).lte(upperBound);
        Criteria filterCriteria = FilterConverter.convertFilterToCriteria(null, timeRepresentation, filter);
        Query mongoQuery = new Query(new Criteria().andOperator(positionCriteria, filterCriteria))
                .with(Sort.by(Sort.Direction.ASC, OccurrentCloudEventExtension.POSITION));
        // stream() rather than find(): find decodes the entire result into a List before the first element is
        // consumed, and this read has no limit by default, so a replay from the beginning would hold the whole event
        // history as decoded documents at once and deliver nothing until it had.
        return autoClose(template.stream(readQueryOptions.apply(mongoQuery), Document.class, eventStoreCollectionName))
                .map(document -> DcbDocumentMapper.toCloudEvent(timeRepresentation, document));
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

    private void insertAllDcb(String streamId, long streamVersion, List<Document> documents) {
        try {
            mongoTemplate.insert(documents, eventStoreCollectionName);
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
        Query query = readOptions.apply(streamIdEqualTo(streamId));
        query.fields().include(STREAM_VERSION);
        Document documentWithLatestStreamVersion = mongoTemplate.findOne(queryOptions.apply(query.with(Sort.by(DESC, STREAM_VERSION)).limit(1)), Document.class, eventStoreCollectionName);
        final long currentStreamVersion;
        if (documentWithLatestStreamVersion == null) {
            currentStreamVersion = 0;
        } else {
            currentStreamVersion = documentWithLatestStreamVersion.getLong(STREAM_VERSION);
        }
        return currentStreamVersion;
    }

    private @Nullable Document latestEventOfStream(String streamId) {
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

    // Thrown inside the transaction, so it rolls back and the write retries with a new block
    private static final class ReservedPositionsBelowStreamException extends RuntimeException {
        ReservedPositionsBelowStreamException() {
            super("The reserved positions are below the latest event of the stream", null, false, false);
        }
    }

    private Stream<Document> readCloudEvents(Query query, int skip, int limit, SortBy sortBy) {
        return readCloudEvents(query, skip, limit, sortBy, mongoTemplate);
    }

    private Stream<Document> readCloudEvents(Query query, int skip, int limit, SortBy sortBy, MongoTemplate template) {
        if (skip != 0 || limit != Integer.MAX_VALUE) {
            query.skip(skip).limit(limit);
        }

        Sort sort = convertToSpringSort(sortBy);
        return autoClose(template.stream(query.with(sort), Document.class, eventStoreCollectionName));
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
        if (dcbEnabled && !eventStoreCapabilities.contains(STREAM)) {
            warnOnPositionedStreamEventsWithoutDcbTagsIndex(eventStoreCollection, eventStoreCollectionName);
        }

        // SessionSynchronization must be ALWAYS for TransactionTemplate to work with MongoTemplate. See
        // https://docs.spring.io/spring-data/mongodb/docs/current/reference/html/#mongo.transactions.transaction-template
        mongoTemplate.setSessionSynchronization(ALWAYS);
    }

    // Runs after the (dcbTags, position) index exists, since the lookup is hinted on it. A failed check only logs.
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
    private static boolean resolveStreamPositionEnabled(EventStoreConfig config, String eventStoreCollectionName, MongoTemplate mongoTemplate) {
        if (!config.streamPositionEnabled) {
            return false;
        }
        if (config.eventStoreCapabilities.contains(DCB) || config.streamPositionExplicitlyEnabled) {
            return true;
        }
        if (hasPreExistingUnpositionedEvents(eventStoreCollectionName, mongoTemplate)) {
            log.warn(PositionBackfillValidator.positionDisabledByUnpositionedEventsMessage(eventStoreCollectionName));
            return false;
        }
        return true;
    }

    // A cheap probe for an existing un-backfilled store. Backfill assigns positions in _id order, oldest first, so if
    // the oldest event has no position the collection predates position and has not been backfilled.
    private static boolean hasPreExistingUnpositionedEvents(String eventStoreCollectionName, MongoTemplate mongoTemplate) {
        if (!mongoTemplate.collectionExists(eventStoreCollectionName)) {
            return false;
        }
        Query oldest = new Query().with(Sort.by(Sort.Direction.ASC, "_id")).limit(1);
        oldest.fields().include(OccurrentCloudEventExtension.POSITION);
        Document oldestEvent = mongoTemplate.findOne(oldest, Document.class, eventStoreCollectionName);
        return oldestEvent != null && !oldestEvent.containsKey(OccurrentCloudEventExtension.POSITION);
    }

    /**
     * Startup guard: when this store writes position but the event collection already has events without one, those
     * events are invisible to position-ordered reads and catch-up. Warns, or fails when {@code requireBackfilledPosition}
     * is set, so nobody silently runs with un-backfilled history.
     */
    private static void checkForUnpositionedEvents(String eventStoreCollectionName, MongoTemplate mongoTemplate, boolean requireBackfilledPosition) {
        if (!mongoTemplate.collectionExists(eventStoreCollectionName)) {
            return;
        }
        Query unpositionedQuery = new Query(where(OccurrentCloudEventExtension.POSITION).exists(false));
        boolean hasUnpositionedEvents = mongoTemplate.exists(unpositionedQuery, eventStoreCollectionName);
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
     * whose position is not a positive integer, every event whose tag fields are not what an append writes, a counter
     * no writer would store and a position above the counter, a missing one counting as zero, at the cost of a
     * collection scan. A store that writes positions runs the counter checks regardless of
     * {@code requireRepairedEvents}.
     */
    private static void warnOrFailOnEventsDamagedByUpdateEvent(String eventStoreCollectionName, String positionCollectionName, MongoTemplate mongoTemplate, boolean requireRepairedEvents) {
        long majorityPosition = readCheckedPositionCounter(eventStoreCollectionName, positionCollectionName, mongoTemplate, requireRepairedEvents, ReadConcern.MAJORITY);
        long localPosition = readCheckedPositionCounter(eventStoreCollectionName, positionCollectionName, mongoTemplate, requireRepairedEvents, ReadConcern.LOCAL);
        if (localPosition < majorityPosition) {
            throw new IllegalStateException("The local position counter of the event collection '" + eventStoreCollectionName + "'"
                    + " (" + localPosition + ") is below the counter read at majority (" + majorityPosition + ")."
                    + " Follow the position counter section of doc/runbooks/update-event-repair.md.");
        }
        Bson damaged = requireRepairedEvents ? UpdateEventDamage.wrongPositionOrTagIndex() : UpdateEventDamage.positionStoredAsString();
        Boolean hasDamagedEvents = mongoTemplate.execute(eventStoreCollectionName, collection ->
                collection.find(damaged).limit(1).projection(Projections.include(ID)).first() != null);
        if (!Boolean.TRUE.equals(hasDamagedEvents)) {
            return;
        }
        if (requireRepairedEvents) {
            throw UpdateEventRepairValidator.damagedEventsExist(eventStoreCollectionName);
        }
        log.warn(UpdateEventRepairValidator.damagedEventsMessage(eventStoreCollectionName));
    }

    // Writers reserve a position before inserting the event, so read the highest position first.
    private static long readCheckedPositionCounter(String eventStoreCollectionName, String positionCollectionName, MongoTemplate mongoTemplate,
                                                   boolean requireRepairedEvents, ReadConcern readConcern) {
        // A numeric array element can match the number filter and sort above a scalar position.
        Bson scalarPositions = Filters.and(UpdateEventDamage.positionIsANumber(),
                Filters.not(Filters.type(OccurrentCloudEventExtension.POSITION, BsonType.ARRAY)));
        Document highestPositioned = mongoTemplate.execute(eventStoreCollectionName, collection ->
                collection.withReadConcern(readConcern).withReadPreference(ReadPreference.primary())
                        .find(scalarPositions)
                        .sort(com.mongodb.client.model.Sorts.descending(OccurrentCloudEventExtension.POSITION))
                        .limit(1)
                        .projection(Projections.include(OccurrentCloudEventExtension.POSITION))
                        .first());
        BigInteger highestStringPosition = requireNonNull(mongoTemplate.execute(eventStoreCollectionName, collection ->
                highestStringPosition(collection.withReadConcern(readConcern).withReadPreference(ReadPreference.primary()))));
        Query counterQuery = Query.query(where(ID).is(DcbMarkerModel.POSITION_DOCUMENT_ID))
                .withReadConcern(readConcern).withReadPreference(ReadPreference.primary());
        Document counter = mongoTemplate.findOne(counterQuery, Document.class, positionCollectionName);
        if (!requireRepairedEvents && UpdateEventDamage.negativeCounter(counter)) {
            throw UpdateEventRepairValidator.negativeCounter(eventStoreCollectionName);
        }
        // Positive infinity and numbers too large for a double exceed every valid counter.
        Object position = highestPositioned == null ? null : highestPositioned.get(OccurrentCloudEventExtension.POSITION);
        Long counterValue = counter == null ? Long.valueOf(0) : UpdateEventDamage.counterValue(counter.get(DcbMarkerModel.COUNTER_POSITION));
        if (counterValue == null || (position instanceof Number number && number.doubleValue() == Double.POSITIVE_INFINITY)
                || UpdateEventDamage.wrongCounter(highestPositioned, counter)
                || highestStringPosition.compareTo(BigInteger.valueOf(counterValue)) > 0) {
            throw requireRepairedEvents
                    ? UpdateEventRepairValidator.damagedEventsExist(eventStoreCollectionName)
                    : UpdateEventRepairValidator.counterBehindEvents(eventStoreCollectionName);
        }
        return counterValue;
    }

    // The position index finds the strings. Parse them as integers because the index orders them as text.
    private static BigInteger highestStringPosition(MongoCollection<Document> events) {
        BigInteger highest = BigInteger.ZERO;
        try (MongoCursor<Document> cursor = events.find(UpdateEventDamage.positionStoredAsString())
                .projection(Projections.include(OccurrentCloudEventExtension.POSITION)).iterator()) {
            while (cursor.hasNext()) {
                if (cursor.next().get(OccurrentCloudEventExtension.POSITION) instanceof String position) {
                    try {
                        highest = highest.max(new BigInteger(position));
                    } catch (NumberFormatException ignored) {
                        // The damaged-event check handles strings that hold no integer position.
                    }
                }
            }
        }
        return highest;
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
}
