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

package org.occurrent.application.service.spring.reactor;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.generic.GenericCloudEventConverter;
import org.occurrent.application.service.reactor.ReactiveSynchronousEventDispatcher;
import org.occurrent.application.service.reactor.dcb.GenericDcbApplicationService;
import org.occurrent.application.service.reactor.generic.GenericApplicationService;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.DomainEventConverter;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.WriteConditionNotFulfilledException;
import org.occurrent.eventstore.api.WriteResult;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendConditionNotFulfilledException;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.dcb.reactor.DcbSynchronousDispatchTransaction;
import org.occurrent.eventstore.api.reactor.EventStore;
import org.occurrent.eventstore.api.reactor.EventStream;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.reactive.AbstractReactiveTransactionManager;
import org.springframework.transaction.reactive.GenericReactiveTransaction;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.DefaultTransactionDefinition;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.dcb.DcbCriteria.tags;

/**
 * The executor's own conflict retry matches the exceptions Spring uses for transient data access failures. With an
 * operator that opens no transaction, a synchronous handler failing with one of them after the write must not make that
 * retry run the command, and so the write, again. The same goes for a handler failing after the write inside a transaction
 * the caller opened, since the executor only joins that one and its rollback is not this command's to undo.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringReactiveTransactionExecutorFailureAfterWriteTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final Tag TAG = Tag.parse("name:1");
    private static final DcbCriteria CRITERIA = tags(TAG);

    private InMemoryEventStore inMemoryEventStore;
    private ReactiveInMemoryEventStore eventStore;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private StubReactiveTransactionManager transactionManager;
    private SpringReactiveTransactionExecutor executor;
    private String streamId;
    private final AtomicInteger decisions = new AtomicInteger();
    private final List<String> decidedEventIds = new CopyOnWriteArrayList<>();

    @BeforeEach
    void initialize() {
        DomainEventConverter domainEventConverter = new DomainEventConverter(new ObjectMapper());
        cloudEventConverter = new GenericCloudEventConverter<>(domainEventConverter::convertToDomainEvent, domainEventConverter::convertToCloudEvent, Class::getName);
        inMemoryEventStore = new InMemoryEventStore();
        eventStore = new ReactiveInMemoryEventStore(inMemoryEventStore);
        DefaultTransactionDefinition definition = new DefaultTransactionDefinition();
        definition.setPropagationBehavior(TransactionDefinition.PROPAGATION_NOT_SUPPORTED);
        transactionManager = new StubReactiveTransactionManager();
        executor = new SpringReactiveTransactionExecutor(TransactionalOperator.create(transactionManager, definition));
        streamId = UUID.randomUUID().toString();
    }

    @Test
    void a_transient_data_access_failure_in_a_handler_after_the_write_reaches_the_caller_without_running_the_command_again_under_propagation_not_supported() {
        TransientHandlerFailure failure = new TransientHandlerFailure();
        var applicationService = GenericApplicationService.builder(eventStore, cloudEventConverter)
                .synchronousSubscriptions(new FailingOnceDispatcher(failure))
                .transactionExecutor(executor)
                .build();

        Throwable thrown = failureOf(applicationService.execute(streamId, this::decide));

        assertThat(thrown).as("exception reaching the caller").isSameAs(failure);
        assertThat(decisions.get()).as("domain function runs").isEqualTo(1);
        assertThat(eventsInStream()).as("events in the stream").hasSize(1).isEqualTo(decidedEventIds);
    }

    @Test
    void a_transient_data_access_failure_in_a_handler_after_the_append_reaches_the_caller_without_running_the_command_again_under_propagation_not_supported() {
        TransientHandlerFailure failure = new TransientHandlerFailure();
        var applicationService = GenericDcbApplicationService.builder(eventStore, cloudEventConverter)
                .tagGenerator(event -> Set.of(TAG))
                .synchronousSubscriptions(new FailingOnceDispatcher(failure))
                .transactionExecutor(executor)
                .build();

        Throwable thrown = failureOf(applicationService.execute(CRITERIA, this::decide));

        assertThat(thrown).as("exception reaching the caller").isSameAs(failure);
        assertThat(decisions.get()).as("domain function runs").isEqualTo(1);
        assertThat(eventsInBoundary()).as("events in the boundary").hasSize(1).isEqualTo(decidedEventIds);
    }

    @Test
    void a_retried_conflict_thrown_by_a_handler_after_the_write_reaches_the_caller_without_running_the_command_again_in_the_callers_open_transaction() {
        WriteConditionNotFulfilledException conflict = new WriteConditionNotFulfilledException(streamId, 1, WriteCondition.anyStreamVersion());
        var applicationService = GenericApplicationService.builder(eventStore, cloudEventConverter)
                .synchronousSubscriptions(new FailingOnceDispatcher(conflict))
                .transactionExecutor(new SpringReactiveTransactionExecutor(transactionManager))
                .build();

        Throwable thrown = failureOf(TransactionalOperator.create(transactionManager).transactional(applicationService.execute(streamId, this::decide)));

        assertThat(thrown).as("[exception reaching the caller]").isSameAs(conflict);
        assertThat(decisions.get()).as("[domain function runs]").isEqualTo(1);
        assertThat(transactionManager.begun.get()).as("[transactions begun]").isEqualTo(1);
    }

    @Test
    void a_retried_conflict_thrown_by_a_handler_after_the_append_reaches_the_caller_without_running_the_command_again_in_the_callers_open_transaction() {
        DcbAppendConditionNotFulfilledException conflict = new DcbAppendConditionNotFulfilledException(DcbAppendCondition.failIfEventsMatch(CRITERIA), 1);
        var applicationService = GenericDcbApplicationService.builder(eventStore, cloudEventConverter)
                .tagGenerator(event -> Set.of(TAG))
                .synchronousSubscriptions(new FailingOnceDispatcher(conflict))
                .transactionExecutor(new SpringReactiveTransactionExecutor(transactionManager))
                .build();

        Throwable thrown = failureOf(TransactionalOperator.create(transactionManager).transactional(applicationService.execute(CRITERIA, this::decide)));

        assertThat(thrown).as("[exception reaching the caller]").isSameAs(conflict);
        assertThat(decisions.get()).as("[domain function runs]").isEqualTo(1);
        assertThat(transactionManager.begun.get()).as("[transactions begun]").isEqualTo(1);
    }

    private List<DomainEvent> decide(List<DomainEvent> events) {
        decisions.incrementAndGet();
        DomainEvent decided = new NameWasChanged(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "Johan");
        decidedEventIds.add(decided.eventId());
        return List.of(decided);
    }

    private List<String> eventsInStream() {
        return inMemoryEventStore.read(streamId).events().map(CloudEvent::getId).toList();
    }

    private List<String> eventsInBoundary() {
        return inMemoryEventStore.read(CRITERIA).events().stream().map(CloudEvent::getId).toList();
    }

    private static @Nullable Throwable failureOf(Mono<?> execution) {
        return execution.then(Mono.<Throwable>empty()).onErrorResume(Mono::just).block(TIMEOUT);
    }

    private static final class TransientHandlerFailure extends TransientDataAccessException {
        TransientHandlerFailure() {
            super("handler failed");
        }
    }

    // Fails the first dispatch, which would make a second attempt succeed if the retry ran the command again
    private static final class FailingOnceDispatcher implements ReactiveSynchronousEventDispatcher {

        @Override
        public WriteCheck beforeWrite() {
            return WriteCheck.NONE;
        }

        private final AtomicBoolean failed = new AtomicBoolean();
        private final RuntimeException failure;

        FailingOnceDispatcher(RuntimeException failure) {
            this.failure = failure;
        }

        @Override
        public Mono<Void> dispatch(List<CloudEvent> writtenCloudEvents, boolean transactional) {
            return Mono.defer(() -> failed.compareAndSet(false, true) ? Mono.error(failure) : Mono.empty());
        }

        @Override
        public boolean hasSubscriptions() {
            return true;
        }
    }

    // The module has no reactive event store to run against, so this puts the in-memory one behind the reactive APIs
    private record ReactiveInMemoryEventStore(InMemoryEventStore delegate) implements EventStore, DcbEventStore, DcbSynchronousDispatchTransaction {

        @Override
        public Mono<EventStream<CloudEvent>> read(String streamId, int skip, int limit) {
            return Mono.fromCallable(() -> {
                var stream = delegate.read(streamId, skip, limit);
                List<CloudEvent> events = stream.events().toList();
                return new EventStream<CloudEvent>() {
                    @Override
                    public String id() {
                        return stream.id();
                    }

                    @Override
                    public long version() {
                        return stream.version();
                    }

                    @Override
                    public Flux<CloudEvent> events() {
                        return Flux.fromIterable(events);
                    }
                };
            });
        }

        @Override
        public Mono<WriteResult> write(String streamId, WriteCondition writeCondition, Flux<CloudEvent> events) {
            return events.collectList().map(list -> delegate.write(streamId, writeCondition, list));
        }

        @Override
        public Mono<WriteResult> write(String streamId, Flux<CloudEvent> events) {
            return events.collectList().map(list -> delegate.write(streamId, list));
        }

        @Override
        public Mono<Boolean> exists(String streamId) {
            return Mono.fromCallable(() -> delegate.exists(streamId));
        }

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            return Mono.fromCallable(() -> delegate.read(criteria, options));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events) {
            return Mono.fromCallable(() -> delegate.append(events));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
            return Mono.fromCallable(() -> delegate.append(events, condition));
        }

        @Override
        public Mono<Optional<Object>> transactionInForce() {
            return Mono.just(Optional.empty());
        }

        @Override
        public Mono<Void> requireTransactionForSynchronousDispatch(boolean openedByExecutor, Optional<Object> inForceBeforeExecutor) {
            return Mono.empty();
        }
    }

    // A transaction manager with no real resource to manage. PROPAGATION_NOT_SUPPORTED never begins a transaction on it.
    // While one is open it binds a marker, so an operator with PROPAGATION_REQUIRED joins it rather than beginning another.
    private static final class StubReactiveTransactionManager extends AbstractReactiveTransactionManager {
        private static final Object OPEN = new Object();
        final AtomicInteger begun = new AtomicInteger();

        @Override
        protected Object doGetTransaction(TransactionSynchronizationManager synchronizationManager) {
            return synchronizationManager.hasResource(this) ? OPEN : new Object();
        }

        @Override
        protected boolean isExistingTransaction(Object transaction) {
            return transaction == OPEN;
        }

        @Override
        protected Mono<Void> doBegin(TransactionSynchronizationManager synchronizationManager, Object transaction, TransactionDefinition definition) {
            return Mono.fromRunnable(() -> {
                begun.incrementAndGet();
                synchronizationManager.bindResource(this, OPEN);
            });
        }

        @Override
        protected Mono<Void> doSetRollbackOnly(TransactionSynchronizationManager synchronizationManager, GenericReactiveTransaction status) {
            return Mono.empty();
        }

        @Override
        protected Mono<Void> doCommit(TransactionSynchronizationManager synchronizationManager, GenericReactiveTransaction status) {
            return Mono.empty();
        }

        @Override
        protected Mono<Void> doRollback(TransactionSynchronizationManager synchronizationManager, GenericReactiveTransaction status) {
            return Mono.empty();
        }

        @Override
        protected Mono<Void> doCleanupAfterCompletion(TransactionSynchronizationManager synchronizationManager, Object transaction) {
            return Mono.fromRunnable(() -> synchronizationManager.unbindResource(this));
        }
    }
}
