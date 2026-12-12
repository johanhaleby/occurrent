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

package org.occurrent.application.service.reactor.dcb;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.service.ExecutorScope;
import org.occurrent.application.service.dcb.TagGenerator;
import org.occurrent.application.service.internal.FailureAfterWrite;
import org.occurrent.application.service.internal.WrittenEventTypes;
import org.occurrent.application.service.reactor.ReactiveSynchronousEventDispatcher;
import org.occurrent.application.service.reactor.ReactiveTransactionExecutor;
import org.occurrent.eventstore.api.dcb.*;
import org.occurrent.eventstore.api.dcb.reactor.DcbAppendConfirmation;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.dcb.reactor.DcbSynchronousDispatchTransaction;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Default reactive {@link DcbApplicationService} implementation.
 * <p>
 * It coordinates a reactive {@link DcbEventStore}, a {@link CloudEventConverter}, and a {@link TagGenerator} so
 * application code keeps domain decisions expressed in domain events while DCB metadata is applied at the CloudEvent
 * boundary. Storage stream placement is configured on the {@link DcbEventStore}.
 * <p>
 * The converter's {@link CloudEventConverter#getCloudEventType(Class)} must return the CloudEvent type its
 * {@link CloudEventConverter#toCloudEvent(Object)} writes for that class, since a DCB criterion built from a class reads
 * by that type. {@code execute} signals an {@link IllegalStateException} when a converted event has another type, or a
 * blank type, before it writes any of the events.
 */
@NullMarked
public class GenericDcbApplicationService<E> implements DcbApplicationService<E> {
    // Without synchronous subscriptions no executor runs the attempt
    private static final ExecutorScope NO_EXECUTOR = new ExecutorScope(false, false);

    private final DcbEventStore eventStore;
    private final CloudEventConverter<E> cloudEventConverter;
    private final @Nullable TagGenerator<E> tagGenerator;
    private final Retry retry;
    private final @Nullable ReactiveSynchronousEventDispatcher synchronousEventDispatcher;
    private final ReactiveTransactionExecutor transactionExecutor;

    /**
     * Creates a service with the default retry policy for optimistic DCB conflicts.
     */
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, TagGenerator<E> tagGenerator) {
        this(eventStore, cloudEventConverter, tagGenerator, defaultRetry());
    }

    /**
     * Creates a service with the default retry policy for optimistic DCB conflicts and no global
     * {@link TagGenerator}. Every call to {@code execute} must then supply a {@link TagGenerator} via
     * {@link DcbExecuteOptions#tagGenerator(TagGenerator)}, or use a domain function whose events already carry tags
     * (e.g. a decider that carries its own tags).
     */
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter) {
        this(eventStore, cloudEventConverter, defaultRetry());
    }

    /**
     * Creates a service with explicit collaborators for event conversion, DCB tagging, and retries after DCB append
     * conflicts. Storage stream placement is configured on the {@link DcbEventStore}, not here.
     */
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, TagGenerator<E> tagGenerator, Retry retry) {
        this(eventStore, cloudEventConverter, requireTagGenerator(tagGenerator), retry, null, ReactiveTransactionExecutor.noTransaction());
    }

    private static <E> TagGenerator<E> requireTagGenerator(TagGenerator<E> tagGenerator) {
        if (tagGenerator == null) throw new IllegalArgumentException(TagGenerator.class.getSimpleName() + " cannot be null");
        return tagGenerator;
    }

    private GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, @Nullable TagGenerator<E> tagGenerator, Retry retry,
                                         @Nullable ReactiveSynchronousEventDispatcher synchronousEventDispatcher, ReactiveTransactionExecutor transactionExecutor) {
        if (eventStore == null) throw new IllegalArgumentException(DcbEventStore.class.getSimpleName() + " cannot be null");
        if (cloudEventConverter == null) throw new IllegalArgumentException(CloudEventConverter.class.getSimpleName() + " cannot be null");
        if (retry == null) throw new IllegalArgumentException(Retry.class.getSimpleName() + " cannot be null");
        if (transactionExecutor == null) throw new IllegalArgumentException(ReactiveTransactionExecutor.class.getSimpleName() + " cannot be null");

        this.eventStore = eventStore;
        this.cloudEventConverter = cloudEventConverter;
        this.tagGenerator = tagGenerator;
        this.retry = retry;
        this.synchronousEventDispatcher = synchronousEventDispatcher;
        this.transactionExecutor = transactionExecutor;
    }

    /**
     * Start building a reactive {@link GenericDcbApplicationService}. Use this to configure synchronous subscriptions
     * ({@link Builder#synchronousSubscriptions(ReactiveSynchronousEventDispatcher)}) or a
     * {@link ReactiveTransactionExecutor} ({@link Builder#transactionExecutor(ReactiveTransactionExecutor)}) in
     * addition to the optional global tag generator and retry policy.
     *
     * @param eventStore          The reactive DCB event store to use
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
    public GenericDcbApplicationService(DcbEventStore eventStore, CloudEventConverter<E> cloudEventConverter, Retry retry) {
        this(eventStore, cloudEventConverter, (TagGenerator<E>) null, retry, null, ReactiveTransactionExecutor.noTransaction());
    }

    @Override
    public Mono<DcbAppendResult> execute(DcbCriteria criteria, DcbExecuteOptions<E> options, Function<List<E>, List<E>> functionThatCallsDomainModel) {
        Objects.requireNonNull(criteria, "Criteria cannot be null");
        Objects.requireNonNull(options, DcbExecuteOptions.class.getSimpleName() + " cannot be null");
        Objects.requireNonNull(functionThatCallsDomainModel, "Function that calls domain model cannot be null");

        @Nullable Function<List<E>, Mono<Void>> sideEffect = options.sideEffect();
        @Nullable DcbReadOptions readOptions = readOptions(options);
        boolean versionsRequested = options.versionsRequested();

        // An empty Mono here means the domain function produced no new events (a no-op), so nothing is appended and no
        // side-effect runs. The append-produced path carries a Result so the side-effect can fire once after the retry.
        // Asked per subscription and before anything is read, see beforeWrite(), so a Mono built before a stop or before
        // the first synchronous handler registered answers for the moment it runs. Closed before the result or the
        // error reaches the subscriber, and when building the rest throws, so a pause or a stop that the subscriber
        // makes once the write is done doesn't wait for it.
        // The side effect runs after the write check closed, so one that pauses or stops a subscription model, or
        // waits for something that does, never waits for this write
        return Mono.using(() -> synchronousEventDispatcher == null ? ReactiveSynchronousEventDispatcher.WriteCheck.NONE : synchronousEventDispatcher.beforeWrite(), writeCheck -> {
            boolean dispatchSynchronously = synchronousEventDispatcher != null && synchronousEventDispatcher.hasSubscriptions();
            // Before the retry and the read, so a refused store reads and writes nothing. Mono.using closes the write check
            // and emits what this throws.
            @Nullable DcbSynchronousDispatchTransaction dispatchTransaction = dispatchSynchronously ? synchronousDispatchTransaction() : null;
            FailureAfterWrite failureAfterWrite = new FailureAfterWrite();
            // Given what the executor set up for the attempt the read runs in
            Function<ExecutorScope, Mono<Decision<E>>> readAndDecide = scope -> Mono.defer(() -> readOptions == null
                            ? eventStore.read(criteria)
                            : eventStore.read(criteria, dispatchSynchronously ? inExecutor(readOptions, scope) : readOptions))
                    .doOnNext(eventStream -> refuseEventBelowFoldedPosition(criteria, options, eventStream))
                    .onErrorMap(DcbSnapshotInvalidException.class, refused -> refused.beforeAppend(functionThatCallsDomainModel))
                    .flatMap(eventStream -> {
                        List<E> domainEvents = cloudEventConverter.toDomainEvents(eventStream.stream()).toList();
                        List<E> newDomainEvents = functionThatCallsDomainModel.apply(domainEvents);
                        if (newDomainEvents == null || newDomainEvents.isEmpty()) {
                            return Mono.empty();
                        }
                        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(newDomainEvents);
                        WrittenEventTypes.requireTypesTheConverterGives(newDomainEvents, cloudEvents, this::cloudEventTypeOf);
                        List<CloudEvent> taggedEvents = addTags(options.tagGenerator(), newDomainEvents, cloudEvents);
                        writeCheck.check(taggedEvents);
                        return Mono.just(new Decision<>(eventStream, newDomainEvents, taggedEvents));
                    });
            BiFunction<Decision<E>, Boolean, Mono<Result<E>>> appendAndDispatch = (decision, openedTransaction) -> Mono.defer(() -> {
                if (failureAfterWrite.isHeld()) {
                    // An executor that runs this again after the stand-in must not write a second time, and an empty attempt ends its retry
                    return Mono.empty();
                }
                DcbAppendCondition appendCondition = DcbAppendCondition.failIfEventsMatch(decision.eventStream().consistencyToken());
                // Asked inside the transaction, since the answer depends on what's open, and before the append, so a failure here undoes nothing
                Mono<DcbAppendResult> appended = !dispatchSynchronously ? eventStore.append(decision.dcbEvents(), appendCondition) : reportsTransaction(dispatchSynchronously).flatMap(transactional ->
                        eventStore.append(decision.dcbEvents(), appendCondition).flatMap(appendResult ->
                                // A successful append is assigned a contiguous global-position block, so re-read exactly that block to
                                // get the events enriched with their positions, then dispatch inside the transaction.
                                Mono.defer(() -> eventStore.read(DcbCriteria.all(), DcbReadOptions.between(appendResult.firstSequencePosition() - 1, appendResult.lastSequencePosition())))
                                        .flatMap(enrichedStream -> synchronousEventDispatcher.dispatch(enrichedStream.events(), openedTransaction || (transactional && transactionExecutor.rollsBackAJoinedTransactionOnFailure())))
                                        .onErrorMap(failure -> !openedTransaction, failureAfterWrite::hold)
                                        .thenReturn(appendResult)));
                return appended.map(appendResult -> new Result<>(withCheckedVersions(appendResult, versionsRequested, decision.eventStream()), decision.newDomainEvents()));
            });

            // With synchronous subscriptions the read and the decision run in the executor, as in 0.34.0. Without them there's no
            // transaction executor to open, and the append keeps its prior semantics. The append's condition holds the read's
            // token, and a failed condition goes to the retry around this, which can read and decide again.
            // Outside the executor, so the store's check can tell a transaction the executor opened from a caller's it left in force
            Mono<Result<E>> attempt = dispatchTransaction != null
                    ? dispatchTransaction.transactionInForce()
                    // Completing empty would skip the command and report it as one that wrote nothing
                    .switchIfEmpty(Mono.error(() -> new IllegalStateException("The event store's transactionInForce() completed empty, so the command can't tell whether a transaction is in force. It must emit an Optional, empty when no transaction is.")))
                    .flatMap(before -> transactionExecutor.inTransactionTellingIfOpened(scope -> Mono.defer(() -> failureAfterWrite.isHeld()
                            // Before the read, so a run after the stand-in doesn't run the domain function again
                            ? Mono.<Result<E>>empty()
                            // The store's check runs before the read, so a refusal reserves no positions
                            : dispatchTransaction.requireTransactionForSynchronousDispatch(scope.openedTransaction(), before)
                            .then(readAndDecide.apply(scope)).flatMap(decision -> appendAndDispatch.apply(decision, scope.openedTransaction())))))
                    : readAndDecide.apply(NO_EXECUTOR).flatMap(decision -> appendAndDispatch.apply(decision, false));
            // Nothing says a transaction of this attempt undid the write, so running the command again could write the events twice. The retry must not see this.
            return attempt.onErrorResume(failureAfterWrite::isHeldAfter, failure -> Mono.empty())
                    .retryWhen(retry)
                    // An executor can swallow the stand-in and return a value, which says nothing about the failure
                    .filter(result -> !failureAfterWrite.isHeld())
                    .switchIfEmpty(Mono.defer(() -> failureAfterWrite.isHeld() ? Mono.error(failureAfterWrite.failure()) : Mono.empty()));
        }, ReactiveSynchronousEventDispatcher.WriteCheck::close, true)
                .flatMap(result -> {
                    if (sideEffect == null) {
                        return Mono.just(result.appendResult());
                    }
                    return Mono.defer(() -> sideEffect.apply(result.newDomainEvents())).thenReturn(result.appendResult());
                });
    }

    private Mono<Boolean> reportsTransaction(boolean dispatchSynchronously) {
        return dispatchSynchronously ? transactionExecutor.isTransactional().defaultIfEmpty(false) : Mono.just(false);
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
    public Mono<Boolean> isAppendConfirmed(DcbAppendResult appendResult) {
        Objects.requireNonNull(appendResult, "appendResult cannot be null");
        return eventStore instanceof DcbAppendConfirmation confirmation ? confirmation.isConfirmed(appendResult) : Mono.just(false);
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

    /**
     * Returns the CloudEvent type the {@link CloudEventConverter} of this service gives for {@code type}, with
     * {@link CloudEventConverter#getCloudEventType(Class)}.
     */
    @Override
    public String getCloudEventType(Class<? extends E> type) {
        Objects.requireNonNull(type, "type cannot be null");
        return cloudEventConverter.getCloudEventType(type);
    }

    @SuppressWarnings("unchecked")
    private String cloudEventTypeOf(E domainEvent) {
        return cloudEventConverter.getCloudEventType((Class<? extends E>) domainEvent.getClass());
    }

    /**
     * Returns the default reactive retry policy for optimistic DCB conflicts. It makes up to five attempts in total
     * (the initial attempt plus up to four retries) for a {@link DcbAppendConditionNotFulfilledException}, with
     * exponential backoff and no jitter, and rethrows the original failure when the attempts are exhausted. This
     * matches the blocking counterpart's {@code defaultRetryStrategy}, which also allows five attempts in total with
     * the same backoff and no jitter.
     */
    public static Retry defaultRetry() {
        return Retry.backoff(4, Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(2))
                .jitter(0.0)
                .filter(DcbAppendConditionNotFulfilledException.class::isInstance)
                .onRetryExhaustedThrow((spec, signal) -> signal.failure());
    }

    private record Decision<E>(DcbEventStream eventStream, List<E> newDomainEvents, List<CloudEvent> dcbEvents) {
    }

    private record Result<E>(DcbAppendResult appendResult, List<E> newDomainEvents) {
    }

    /**
     * Fluent builder for the reactive {@link GenericDcbApplicationService}. Only {@code eventStore} and
     * {@code cloudEventConverter} are required; the global {@link TagGenerator} is optional, and the retry policy,
     * synchronous subscriptions, and {@link ReactiveTransactionExecutor} default sensibly.
     *
     * @param <E> The domain event type.
     */
    public static final class Builder<E> {
        private final DcbEventStore eventStore;
        private final CloudEventConverter<E> cloudEventConverter;
        private @Nullable TagGenerator<E> tagGenerator;
        private Retry retry = defaultRetry();
        private @Nullable ReactiveSynchronousEventDispatcher synchronousEventDispatcher;
        private ReactiveTransactionExecutor transactionExecutor = ReactiveTransactionExecutor.noTransaction();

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
         * Override the reactor {@link Retry} policy (defaults to {@link #defaultRetry()}).
         */
        public Builder<E> retry(Retry retry) {
            this.retry = Objects.requireNonNull(retry, "retry cannot be null");
            return this;
        }

        /**
         * Register the reactive synchronous subscription dispatcher. When set, after every successful append the
         * service re-reads the just-appended global-position block (enriched with positions) and composes a dispatch to
         * it before {@code execute} completes. Adds one read per append while at least one synchronous subscription is
         * registered. It is not free.
         * <p>
         * While a synchronous subscription is registered, {@code execute} fails with {@link IllegalStateException}
         * before it reads unless the event store the service was given implements
         * {@link DcbSynchronousDispatchTransaction}. A store that wraps another implements it and forwards both methods
         * to the store it wraps.
         */
        public Builder<E> synchronousSubscriptions(ReactiveSynchronousEventDispatcher synchronousEventDispatcher) {
            this.synchronousEventDispatcher = Objects.requireNonNull(synchronousEventDispatcher, "synchronousEventDispatcher cannot be null");
            return this;
        }

        /**
         * Set the {@link ReactiveTransactionExecutor} spanning the append and synchronous subscription handlers
         * (defaults to {@link ReactiveTransactionExecutor#noTransaction()}).
         * <p>
         * Over a MongoDB event store, an execute that dispatches to synchronous subscriptions fails with
         * {@link IllegalStateException} before it reads unless this executor opens the transaction the append runs in,
         * on the event store's database, with {@code ReadConcern.SNAPSHOT} and {@code WriteConcern.MAJORITY}. So
         * {@link ReactiveTransactionExecutor#noTransaction()} and an executor that joins a transaction the caller opened
         * are refused there, since a handler that throws couldn't roll the append back.
         * <p>
         * A Spring MongoDB event store binds its own commands to that transaction itself, whatever session
         * synchronization its template is set to. A handler's writes join the transaction only through a template that
         * follows it. A {@code ReactiveMongoTemplate} follows it on Spring's default,
         * {@code SessionSynchronization.ON_ACTUAL_TRANSACTION}, and on {@code ALWAYS}, and not on {@code NEVER}.
         */
        public Builder<E> transactionExecutor(ReactiveTransactionExecutor transactionExecutor) {
            this.transactionExecutor = Objects.requireNonNull(transactionExecutor, "transactionExecutor cannot be null");
            return this;
        }

        public GenericDcbApplicationService<E> build() {
            return new GenericDcbApplicationService<>(eventStore, cloudEventConverter, tagGenerator, retry, synchronousEventDispatcher, transactionExecutor);
        }
    }
}
