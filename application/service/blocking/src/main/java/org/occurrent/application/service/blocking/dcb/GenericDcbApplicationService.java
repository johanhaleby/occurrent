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

package org.occurrent.application.service.blocking.dcb;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.service.ExecutorScope;
import org.occurrent.application.service.blocking.SynchronousEventDispatcher;
import org.occurrent.application.service.blocking.TransactionExecutor;
import org.occurrent.application.service.dcb.TagGenerator;
import org.occurrent.application.service.internal.FailureAfterWrite;
import org.occurrent.application.service.internal.WrittenEventTypes;
import org.occurrent.eventstore.api.dcb.*;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.retry.RetryStrategy.Retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;


/**
 * Default blocking {@link DcbApplicationService} implementation.
 * <p>
 * It coordinates a {@link DcbEventStore}, a {@link CloudEventConverter}, and a
 * {@link TagGenerator} so application code can keep domain decisions expressed in domain
 * events while DCB metadata is applied at the CloudEvent boundary. Storage stream
 * placement is configured on the {@link DcbEventStore}.
 * <p>
 * The converter's {@link CloudEventConverter#getCloudEventType(Class)} must return the CloudEvent type its
 * {@link CloudEventConverter#toCloudEvent(Object)} writes for that class, since a DCB criterion built from a class reads
 * by that type. {@code execute} refuses an append with an {@link IllegalStateException} when a converted event has
 * another type, or a blank type, before it writes any of the events.
 */
@NullMarked
public class GenericDcbApplicationService<E> implements DcbApplicationService<E> {
    // Without synchronous subscriptions no executor runs the attempt
    private static final ExecutorScope NO_EXECUTOR = new ExecutorScope(false, false);

    private final DcbEventStore eventStore;
    private final CloudEventConverter<E> cloudEventConverter;
    private final @Nullable TagGenerator<E> tagGenerator;
    private final RetryStrategy retryStrategy;
    private final @Nullable SynchronousEventDispatcher synchronousEventDispatcher;
    private final TransactionExecutor transactionExecutor;

    /**
     * Creates a service with the default retry strategy.
     */
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, TagGenerator<E> tagGenerator) {
        this(eventStore, cloudEventConverter, tagGenerator, defaultRetryStrategy());
    }

    /**
     * Creates a service with the default retry strategy and no global {@link TagGenerator}. Every call to
     * {@code execute} must then supply a {@link TagGenerator} via {@link DcbExecuteOptions#tagGenerator(TagGenerator)},
     * or use a domain function whose events already carry tags (e.g. a decider that carries its own tags).
     */
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter) {
        this(eventStore, cloudEventConverter, defaultRetryStrategy());
    }

    /**
     * Creates a service with explicit collaborators for event conversion, DCB tagging, and retries after DCB
     * append conflicts. Storage stream placement is configured on the {@link DcbEventStore}, not here.
     */
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, TagGenerator<E> tagGenerator, RetryStrategy retryStrategy) {
        this(eventStore, cloudEventConverter, requireTagGenerator(tagGenerator), retryStrategy, null, TransactionExecutor.noTransaction());
    }

    private static <E> TagGenerator<E> requireTagGenerator(TagGenerator<E> tagGenerator) {
        if (tagGenerator == null) throw new IllegalArgumentException(TagGenerator.class.getSimpleName() + " cannot be null");
        return tagGenerator;
    }

    private GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, @Nullable TagGenerator<E> tagGenerator, RetryStrategy retryStrategy,
                                         @Nullable SynchronousEventDispatcher synchronousEventDispatcher, TransactionExecutor transactionExecutor) {
        if (eventStore == null) throw new IllegalArgumentException(DcbEventStore.class.getSimpleName() + " cannot be null");
        if (cloudEventConverter == null) throw new IllegalArgumentException(CloudEventConverter.class.getSimpleName() + " cannot be null");
        if (retryStrategy == null) throw new IllegalArgumentException(RetryStrategy.class.getSimpleName() + " cannot be null");
        if (transactionExecutor == null) throw new IllegalArgumentException(TransactionExecutor.class.getSimpleName() + " cannot be null");

        this.eventStore = eventStore;
        this.cloudEventConverter = cloudEventConverter;
        this.tagGenerator = tagGenerator;
        this.retryStrategy = retryStrategy;
        this.synchronousEventDispatcher = synchronousEventDispatcher;
        this.transactionExecutor = transactionExecutor;
    }

    /**
     * Start building a {@link GenericDcbApplicationService}. Use this to configure synchronous subscriptions
     * ({@link Builder#synchronousSubscriptions(SynchronousEventDispatcher)}) or a {@link TransactionExecutor}
     * ({@link Builder#transactionExecutor(TransactionExecutor)}) in addition to the optional global tag generator and
     * retry strategy.
     *
     * @param eventStore          The DCB event store to use
     * @param cloudEventConverter The cloud event converter
     * @param <E>                 The domain event type
     * @return A new builder.
     */
    public static <E> Builder<E> builder(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter) {
        return new Builder<>(eventStore, cloudEventConverter);
    }

    /**
     * Creates a service with explicit collaborators for event conversion and retries after DCB append conflicts, but
     * no global {@link TagGenerator}. Every call to {@code execute} must then supply a {@link TagGenerator} via
     * {@link DcbExecuteOptions#tagGenerator(TagGenerator)}, or use a domain function whose events already carry tags
     * (e.g. a decider that carries its own tags). Storage stream placement is configured on the
     * {@link DcbEventStore}, not here.
     */
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, RetryStrategy retryStrategy) {
        this(eventStore, cloudEventConverter, (TagGenerator<E>) null, retryStrategy, null, TransactionExecutor.noTransaction());
    }

    /**
     * Executes a domain function against the events the DCB query reads and appends any produced events.
     */
    @Override
    public Optional<DcbAppendResult> execute(DcbCriteria criteria, DcbExecuteOptions<E> options, Function<List<E>, List<E>> functionThatCallsDomainModel) {
        Objects.requireNonNull(criteria, "Criteria cannot be null");
        Objects.requireNonNull(options, DcbExecuteOptions.class.getSimpleName() + " cannot be null");
        Objects.requireNonNull(functionThatCallsDomainModel, "Function that calls domain model cannot be null");

        @Nullable Consumer<List<E>> sideEffect = options.sideEffect();
        // Before anything is read, so a refused write reads nothing, see beforeWrite()
        SynchronousEventDispatcher.WriteCheck writeCheck = synchronousEventDispatcher == null ? SynchronousEventDispatcher.WriteCheck.NONE : synchronousEventDispatcher.beforeWrite();
        // Closed once the append and its dispatch are done, so a pause or a stop meanwhile waits for them
        Written<E> written;
        try (writeCheck) {
            written = executeAdmitted(criteria, options, functionThatCallsDomainModel, writeCheck);
        }
        // Once, after a successful append, with the newly written events. Not on the no-new-events path, and outside the
        // retry so it doesn't run per attempt. After the write check closed, so a side effect that waits for a pause or a
        // stop never waits for this append
        if (sideEffect != null && written.result().isPresent()) {
            sideEffect.accept(written.newDomainEvents());
        }
        return written.result();
    }

    private record Written<E>(Optional<DcbAppendResult> result, List<E> newDomainEvents) {
    }

    private Written<E> executeAdmitted(DcbCriteria criteria, DcbExecuteOptions<E> options, Function<List<E>, List<E>> functionThatCallsDomainModel,
                                       SynchronousEventDispatcher.WriteCheck writeCheck) {
        boolean dispatchSynchronously = synchronousEventDispatcher != null && synchronousEventDispatcher.hasSubscriptions();
        // Before the retry and the read, so a refused store reads and writes nothing
        @Nullable DcbSynchronousDispatchTransaction dispatchTransaction = dispatchSynchronously ? synchronousDispatchTransaction() : null;
        @Nullable DcbReadOptions readOptions = readOptions(options);
        boolean versionsRequested = options.versionsRequested();

        // @formatter:off
        record Attempt<T1, T2>(T1 v1, T2 v2) {}
        // @formatter:on

        // @formatter:off
        record Decision<T>(DcbEventStream eventStream, List<T> newDomainEvents, List<CloudEvent> dcbEvents) {}
        // @formatter:on

        FailureAfterWrite failureAfterWrite = new FailureAfterWrite();

        // Given what the executor set up for the attempt the read runs in
        Function<ExecutorScope, Optional<Decision<E>>> readAndDecide = scope -> {
            final DcbEventStream eventStream;
            try {
                if (readOptions == null) {
                    eventStream = eventStore.read(criteria);
                } else {
                    eventStream = eventStore.read(criteria, dispatchSynchronously ? inExecutor(readOptions, scope) : readOptions);
                }
                refuseEventBelowFoldedPosition(criteria, options, eventStream);
            } catch (DcbSnapshotInvalidException refused) {
                throw refused.beforeAppend(functionThatCallsDomainModel);
            }
            List<E> domainEvents = cloudEventConverter.toDomainEvents(eventStream.stream()).toList();
            List<E> newDomainEvents = functionThatCallsDomainModel.apply(domainEvents);
            if (newDomainEvents == null || newDomainEvents.isEmpty()) {
                return Optional.empty();
            }

            List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(newDomainEvents);
            WrittenEventTypes.requireTypesTheConverterGives(newDomainEvents, cloudEvents, this::cloudEventTypeOf);
            List<CloudEvent> taggedEvents = addTags(options.tagGenerator(), newDomainEvents, cloudEvents);
            writeCheck.check(taggedEvents);
            return Optional.of(new Decision<>(eventStream, newDomainEvents, taggedEvents));
        };
        BiFunction<Decision<E>, Boolean, Attempt<Optional<DcbAppendResult>, List<E>>> appendAndDispatch = (decision, openedTransaction) -> {
            if (failureAfterWrite.isHeld()) {
                // An executor that runs this again after the stand-in must not write a second time, and an empty attempt ends its retry
                return new Attempt<>(Optional.empty(), List.of());
            }
            // Asked inside the transaction, since the answer depends on what's open, and before the append, so a failure here undoes nothing
            boolean transactional = dispatchSynchronously && (openedTransaction || (transactionExecutor.isTransactional() && transactionExecutor.rollsBackAJoinedTransactionOnFailure()));
            DcbAppendResult appendResult = eventStore.append(decision.dcbEvents(), DcbAppendCondition.failIfEventsMatch(decision.eventStream().consistencyToken()));

            if (dispatchSynchronously) {
                try {
                    // A successful append is assigned a contiguous global-position block, so re-read exactly that block
                    // to get the events enriched with their positions, then dispatch on this thread, inside the transaction.
                    List<CloudEvent> writtenEnriched = eventStore.read(DcbCriteria.all(),
                            DcbReadOptions.between(appendResult.firstSequencePosition() - 1, appendResult.lastSequencePosition())).events();
                    synchronousEventDispatcher.dispatch(writtenEnriched, transactional);
                } catch (Throwable failure) {
                    throw failureAfterWrite.propagate(failure, openedTransaction);
                }
            }

            return new Attempt<>(Optional.of(withCheckedVersions(appendResult, versionsRequested, decision.eventStream())), decision.newDomainEvents());
        };

        Attempt<Optional<DcbAppendResult>, List<E>> result = retryStrategy.execute(() -> {
            if (failureAfterWrite.isHeld()) {
                // Only a strategy that can't take the shutdown predicate gets here, and the failure is thrown after it returns
                return new Attempt<>(Optional.empty(), List.of());
            }
            try {
                if (dispatchTransaction != null) {
                    // A failure of the domain function goes through the executor unless the executor reports a transaction both
                    // before and inside the action and didn't open it
                    boolean transactionalBefore = transactionExecutor.isTransactional();
                    // So the store's check can tell a transaction the executor opened from a caller's it left in force
                    Object storeTransactionBefore = dispatchTransaction.transactionInForce();
                    Attempt<Optional<DcbAppendResult>, List<E>> attempt = transactionExecutor.inTransactionTellingIfOpened(scope -> {
                        if (failureAfterWrite.isHeld()) {
                            // Before the read, so a run after the stand-in doesn't run the domain function again
                            return new Attempt<>(Optional.empty(), List.of());
                        }
                        // An executor can run this action again, so a failure kept from an earlier run must not be thrown after a later run appends
                        failureAfterWrite.keepBeforeWrite(null);
                        final Optional<Decision<E>> decision;
                        try {
                            // Before the read, so a refusal reserves no positions
                            dispatchTransaction.requireTransactionForSynchronousDispatch(scope.openedTransaction(), storeTransactionBefore);
                            decision = readAndDecide.apply(scope);
                        } catch (Throwable failure) {
                            // Throwable, since a domain function in Kotlin can throw a checked exception
                            if (scope.openedTransaction() || !transactionalBefore || !isTransactionalInside(failure)) {
                                throw FailureAfterWrite.<RuntimeException>sneakyThrow(failure);
                            }
                            // Going around the executor keeps the failure from marking a transaction it joined rollback-only
                            failureAfterWrite.keepBeforeWrite(failure);
                            return new Attempt<>(Optional.empty(), List.of());
                        }
                        return decision.map(it -> appendAndDispatch.apply(it, scope.openedTransaction())).orElseGet(() -> new Attempt<>(Optional.empty(), List.of()));
                    });
                    return failureAfterWrite.attemptOrFailure(attempt);
                }
                // Without synchronous subscriptions there's no transaction executor to open, and the append keeps its prior
                // semantics. The append's condition holds this read's token, and a failed condition goes to the retry
                // strategy around this.
                Optional<Decision<E>> decision = readAndDecide.apply(NO_EXECUTOR);
                if (decision.isEmpty()) {
                    return new Attempt<>(Optional.empty(), List.of());
                }
                return failureAfterWrite.attemptOrFailure(appendAndDispatch.apply(decision.get(), false));
            } catch (Throwable thrown) {
                // The retry gets the failure itself, so its listeners and error mapper see it. When it's held, nothing says a
                // transaction of this attempt undid the write, and the shutdown predicate stops the retry on it. A failure kept
                // before the append wins over one the executor threw on the way out, which stays as a suppressed exception.
                throw FailureAfterWrite.<RuntimeException>sneakyThrow(Objects.requireNonNull(failureAfterWrite.failureOfAttempt(thrown)));
            }
        }, __ -> !failureAfterWrite.isHeld());

        failureAfterWrite.rethrowIfHeld();

        return new Written<>(result.v1, result.v2);
    }

    // The store object the service was given, so a wrapper that doesn't forward the check is refused
    private DcbSynchronousDispatchTransaction synchronousDispatchTransaction() {
        if (eventStore instanceof DcbSynchronousDispatchTransaction transaction) {
            return transaction;
        }
        throw new IllegalStateException("A DCB application service dispatches to synchronous subscriptions only over an event store that implements "
                + DcbSynchronousDispatchTransaction.class.getName() + ", and " + eventStore.getClass().getName() + " doesn't. "
                + "A store that wraps another implements it and forwards both methods to the store it wraps.");
    }

    @Override
    public boolean isAppendConfirmed(DcbAppendResult appendResult) {
        Objects.requireNonNull(appendResult, "appendResult cannot be null");
        return eventStore instanceof DcbAppendConfirmation confirmation && confirmation.isConfirmed(appendResult);
    }

    /**
     * Returns the CloudEvent type the {@link CloudEventConverter} of this service gives for {@code type}, with
     * {@link CloudEventConverter#getCloudEventType(Class)}.
     */
    @Override
    public String getCloudEventType(Class<? extends E> type) {
        Objects.requireNonNull(type, "type cannot be null");
        return cloudEventConverter.getCloudEventType(type);
    }

    // The domain failure reaches the caller even when asking the executor fails too
    private boolean isTransactionalInside(Throwable failure) {
        try {
            return transactionExecutor.isTransactional();
        } catch (Throwable askFailure) {
            if (askFailure != failure) {
                failure.addSuppressed(askFailure);
            }
            return false;
        }
    }

    private static void refuseEventBelowFoldedPosition(DcbCriteria criteria, DcbExecuteOptions<?> options, DcbEventStream eventStream) {
        @Nullable DcbMarkerVersions fromVersions = options.fromVersions();
        if (fromVersions != null && eventStream.hasEventBelow(options.highestFoldedPosition())) {
            throw DcbSnapshotInvalidException.eventBelowFoldedPosition(criteria, fromVersions, options.highestFoldedPosition());
        }
    }

    // A read in the executor tells the store it's the first operation of a transaction the executor opened, or else that
    // the caller saves at versions only after confirming an append when the executor started the synchronization the read
    // runs in. A session that a read binds to a synchronization the caller started stays bound until the caller's scope
    // ends, so that read stays unmarked and the store reads in a transaction of its own
    private static DcbReadOptions inExecutor(DcbReadOptions readOptions, ExecutorScope scope) {
        if (!readOptions.versionsRequested()) {
            return readOptions;
        } else if (scope.openedTransaction()) {
            return readOptions.asFirstOperationOfTransaction();
        }
        return scope.startedSynchronization() ? readOptions.confirmingAppendBeforeSaving() : readOptions;
    }

    @SuppressWarnings("removal")
    private static @Nullable DcbReadOptions readOptions(DcbExecuteOptions<?> options) {
        @Nullable Long fromPosition = options.fromPosition();
        @Nullable DcbMarkerVersions fromVersions = options.fromVersions();
        if (fromPosition != null) {
            return DcbReadOptions.afterPosition(fromPosition);
        } else if (fromVersions != null) {
            return DcbReadOptions.afterVersions(fromVersions);
        } else if (options.versionsRequested()) {
            return DcbReadOptions.fromBeginning().withVersions();
        }
        return null;
    }

    // The append's versions are kept only when the read of the same attempt reported every marker key with the same
    // epoch, since a marker created again in between has a new epoch, and versions under it don't describe what the
    // read returned. A key the read reported as absent has no epoch, so it never matches
    private static DcbAppendResult withCheckedVersions(DcbAppendResult appendResult, boolean versionsRequested, DcbEventStream eventStream) {
        if (appendResult.markerVersions().isEmpty()) {
            return appendResult;
        }
        DcbMarkerVersions appended = appendResult.markerVersions().get();
        boolean sameEpochs = versionsRequested && eventStream.markerVersions()
                .map(read -> appended.markers().entrySet().stream().allMatch(entry -> read.get(entry.getKey())
                        .map(readVersion -> readVersion.epoch() != null && readVersion.epoch().equals(entry.getValue().epoch()))
                        .orElse(false)))
                .orElse(false);
        return sameEpochs ? appendResult : new DcbAppendResult(appendResult.firstSequencePosition(), appendResult.lastSequencePosition(),
                appendResult.eventCount(), appendResult.appendId(), Optional.empty());
    }

    private List<CloudEvent> addTags(@Nullable TagGenerator<E> perExecuteTagger, List<E> domainEvents, List<CloudEvent> cloudEvents) {
        if (domainEvents.size() != cloudEvents.size()) {
            throw new IllegalStateException(CloudEventConverter.class.getSimpleName() + " must preserve the number of events when converting to CloudEvents");
        }
        TagGenerator<E> effective = perExecuteTagger != null ? perExecuteTagger : this.tagGenerator;
        if (effective == null) {
            throw new IllegalStateException("No TagGenerator available to tag DCB events. Supply one when constructing GenericDcbApplicationService, pass DcbExecuteOptions.tagGenerator(...), or use a DcbDecider that carries its tags.");
        }
        ArrayList<CloudEvent> dcbEvents = new ArrayList<>(domainEvents.size());
        for (int i = 0; i < domainEvents.size(); i++) {
            dcbEvents.add(DcbCloudEvents.withTags(cloudEvents.get(i), effective.tags(domainEvents.get(i))));
        }
        return dcbEvents;
    }

    @SuppressWarnings("unchecked")
    private String cloudEventTypeOf(E domainEvent) {
        return cloudEventConverter.getCloudEventType((Class<? extends E>) domainEvent.getClass());
    }


    /**
     * Returns the default retry policy for optimistic DCB conflicts. It makes up to five attempts in total for a
     * {@link DcbAppendConditionNotFulfilledException}, with exponential backoff and no jitter. This matches the
     * reactive counterpart's {@code defaultRetry}, which also allows five attempts in total with the same backoff
     * and no jitter.
     */
    public static Retry defaultRetryStrategy() {
        return RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f).maxAttempts(5).retryIf(DcbAppendConditionNotFulfilledException.class::isInstance);
    }

    /**
     * Fluent builder for {@link GenericDcbApplicationService}. Only {@code eventStore} and {@code cloudEventConverter}
     * are required; the global {@link TagGenerator} is optional (supply one per-execute instead), and the retry
     * strategy, synchronous subscriptions, and {@link TransactionExecutor} all default sensibly.
     *
     * @param <E> The domain event type.
     */
    public static final class Builder<E> {
        private final DcbEventStore eventStore;
        private final CloudEventConverter<E> cloudEventConverter;
        private @Nullable TagGenerator<E> tagGenerator;
        private RetryStrategy retryStrategy = defaultRetryStrategy();
        private @Nullable SynchronousEventDispatcher synchronousEventDispatcher;
        private TransactionExecutor transactionExecutor = TransactionExecutor.noTransaction();

        private Builder(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter) {
            this.eventStore = eventStore;
            this.cloudEventConverter = cloudEventConverter;
        }

        /**
         * Set the global {@link TagGenerator} (optional; if omitted, tags must come per-execute or from a decider).
         */
        public Builder<E> tagGenerator(TagGenerator<E> tagGenerator) {
            this.tagGenerator = Objects.requireNonNull(tagGenerator, "tagGenerator cannot be null");
            return this;
        }

        /**
         * Override the {@link RetryStrategy} (defaults to {@link #defaultRetryStrategy()}).
         */
        public Builder<E> retryStrategy(RetryStrategy retryStrategy) {
            this.retryStrategy = Objects.requireNonNull(retryStrategy, "retryStrategy cannot be null");
            return this;
        }

        /**
         * Register the synchronous subscription dispatcher. When set, after every successful append the service
         * re-reads the just-appended global-position block (enriched with positions) and dispatches to it synchronously
         * before {@code execute} returns. Adds one read per append while at least one synchronous subscription is
         * registered. It is not free.
         * <p>
         * While a synchronous subscription is registered, {@code execute} throws {@link IllegalStateException} before it
         * reads unless the event store the service was given implements {@link DcbSynchronousDispatchTransaction}. A
         * store that wraps another implements it and forwards both methods to the store it wraps.
         */
        public Builder<E> synchronousSubscriptions(SynchronousEventDispatcher synchronousEventDispatcher) {
            this.synchronousEventDispatcher = Objects.requireNonNull(synchronousEventDispatcher, "synchronousEventDispatcher cannot be null");
            return this;
        }

        /**
         * Set the {@link TransactionExecutor} spanning the append and synchronous subscription handlers (defaults to
         * {@link TransactionExecutor#noTransaction()}).
         * <p>
         * Over a MongoDB event store, an execute that dispatches to synchronous subscriptions throws
         * {@link IllegalStateException} before it reads unless this executor opens the transaction the append runs in,
         * on the event store's database, with {@code ReadConcern.SNAPSHOT} and {@code WriteConcern.MAJORITY}. So
         * {@link TransactionExecutor#noTransaction()} and an executor that joins a transaction the caller opened are
         * refused there, since a handler that throws couldn't roll the append back.
         * <p>
         * A Spring MongoDB event store binds its own commands to that transaction itself, whatever session
         * synchronization its template is set to. A handler's writes join the transaction only through a template that
         * follows it. A {@code MongoTemplate} follows it on Spring's default,
         * {@code SessionSynchronization.ON_ACTUAL_TRANSACTION}, and on {@code ALWAYS}, and not on {@code NEVER}.
         */
        public Builder<E> transactionExecutor(TransactionExecutor transactionExecutor) {
            this.transactionExecutor = Objects.requireNonNull(transactionExecutor, "transactionExecutor cannot be null");
            return this;
        }

        public GenericDcbApplicationService<E> build() {
            return new GenericDcbApplicationService<>(eventStore, cloudEventConverter, tagGenerator, retryStrategy, synchronousEventDispatcher, transactionExecutor);
        }
    }
}
