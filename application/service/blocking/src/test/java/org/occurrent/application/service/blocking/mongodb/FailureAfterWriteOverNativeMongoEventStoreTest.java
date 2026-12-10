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

package org.occurrent.application.service.blocking.mongodb;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.generic.GenericCloudEventConverter;
import org.occurrent.application.service.ExecutorScope;
import org.occurrent.application.service.blocking.SynchronousEventDispatcher;
import org.occurrent.application.service.blocking.TransactionExecutor;
import org.occurrent.application.service.blocking.dcb.GenericDcbApplicationService;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.DomainEventConverter;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.api.blocking.EventStore;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.nativedriver.ClientSessionHolder;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbCriteria.tags;

@DisplayName("Failure after the write over MongoEventStore")
class FailureAfterWriteOverNativeMongoEventStoreTest extends MongoBackedFailureAfterWriteTest {

    private static final Tag TAG = Tag.parse("name:1");
    private static final DcbCriteria CRITERIA = tags(TAG);
    private static final TransactionOptions SNAPSHOT_AND_MAJORITY = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build();

    @Override
    @SuppressWarnings("unchecked")
    <S extends EventStore & DcbEventStore> S eventStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build();
        return (S) new MongoEventStore(mongoClient, databaseName, "events", config);
    }

    @Test
    void a_failing_synchronous_handler_is_refused_before_it_decides_when_the_executor_reports_a_transaction_it_opened_on_another_resource_in_a_callers_session_on_a_dcb_boundary() {
        DcbEventStore eventStore = eventStore();
        DomainEventConverter domainEventConverter = new DomainEventConverter(new ObjectMapper());
        CloudEventConverter<DomainEvent> cloudEventConverter = new GenericCloudEventConverter<>(domainEventConverter::convertToDomainEvent, domainEventConverter::convertToCloudEvent, Class::getName);
        AtomicInteger decisions = new AtomicInteger();
        AtomicInteger handlerRuns = new AtomicInteger();
        var applicationService = GenericDcbApplicationService.builder(eventStore, cloudEventConverter)
                .tagGenerator(event -> Set.of(TAG))
                .synchronousSubscriptions(new FailingDispatcher(handlerRuns))
                .transactionExecutor(new ExecutorOpeningATransactionOnAnotherResource())
                .build();
        Throwable thrown;

        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction(SNAPSHOT_AND_MAJORITY);
            ClientSessionHolder.set(session);
            try {
                thrown = catchThrowable(() -> applicationService.execute(CRITERIA, events -> {
                    decisions.incrementAndGet();
                    return List.of(new NameWasChanged(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "Johan"));
                }));
            } finally {
                ClientSessionHolder.remove();
            }
            session.commitTransaction();
        }

        assertAll(
                () -> assertThat(thrown).as("exception caught by the caller").isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("still in the transaction that was in force before the executor ran"),
                () -> assertThat(decisions.get()).as("domain function runs").isZero(),
                () -> assertThat(handlerRuns.get()).as("handler runs").isZero(),
                () -> assertThat(eventStore.read(CRITERIA).events()).as("events in the boundary after the caller committed").isEmpty());
    }

    // Stands for an executor that opens a transaction on a resource other than the store's MongoDB session
    private static final class ExecutorOpeningATransactionOnAnotherResource implements TransactionExecutor {

        @Override
        public <T> T inTransaction(Supplier<T> action) {
            return action.get();
        }

        @Override
        public <T> T inTransactionTellingIfOpened(Function<ExecutorScope, T> action) {
            return action.apply(new ExecutorScope(true, false));
        }
    }

    private record FailingDispatcher(AtomicInteger runs) implements SynchronousEventDispatcher {

        @Override
        public WriteCheck beforeWrite() {
            return WriteCheck.NONE;
        }

        @Override
        public void dispatch(List<CloudEvent> writtenCloudEvents, boolean transactional) {
            runs.incrementAndGet();
            throw new IllegalArgumentException("handler failed");
        }

        @Override
        public boolean hasSubscriptions() {
            return true;
        }
    }
}
