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

package org.occurrent.application.service.spring;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.generic.GenericCloudEventConverter;
import org.occurrent.application.service.blocking.SynchronousEventDispatcher;
import org.occurrent.application.service.blocking.dcb.GenericDcbApplicationService;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.DomainEventConverter;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.api.dcb.*;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbCriteria.tags;

/**
 * A store that wraps the real one and doesn't forward the synchronous dispatch check can't tell the service whether the
 * append and the handlers share a transaction, so the service refuses before it reads, decides or writes.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SynchronousSubscriptionsOverAStoreThatDoesNotForwardTheTransactionCheckTest {

    private static final Tag TAG = Tag.parse("name:1");
    private static final DcbCriteria CRITERIA = tags(TAG);
    private static final TransactionOptions SNAPSHOT_AND_MAJORITY = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build();

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flush = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private MongoTransactionManager transactionManager;
    private SpringMongoEventStore eventStore;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private final AtomicInteger decisions = new AtomicInteger();

    @BeforeEach
    void initialize() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".nonforwardingwrapper");
        mongoClient = MongoClients.create(connectionString);
        SimpleMongoClientDatabaseFactory databaseFactory = new SimpleMongoClientDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase()));
        transactionManager = new MongoTransactionManager(databaseFactory, SNAPSHOT_AND_MAJORITY);
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build();
        eventStore = new SpringMongoEventStore(new MongoTemplate(databaseFactory), config);
        DomainEventConverter domainEventConverter = new DomainEventConverter(new ObjectMapper());
        cloudEventConverter = new GenericCloudEventConverter<>(domainEventConverter::convertToDomainEvent, domainEventConverter::convertToCloudEvent, Class::getName);
    }

    @AfterEach
    void closeClient() {
        mongoClient.close();
    }

    @Test
    void a_command_with_synchronous_subscriptions_over_a_store_that_does_not_forward_the_transaction_check_is_refused_before_it_reads() {
        CountingStore wrapper = new CountingStore(eventStore);
        CountingHandler handler = new CountingHandler(null);
        var applicationService = GenericDcbApplicationService.builder(wrapper, cloudEventConverter)
                .tagGenerator(event -> Set.of(TAG))
                .synchronousSubscriptions(handler)
                .transactionExecutor(new SpringTransactionExecutor(transactionManager))
                .build();

        Throwable thrown = catchThrowable(() -> applicationService.execute(CRITERIA, this::decide));

        assertThat(thrown).as("[exception reaching the caller]").isInstanceOf(IllegalStateException.class).hasMessageContaining("DcbSynchronousDispatchTransaction");
        assertThat(wrapper.reads.get()).as("[reads through the wrapper]").isZero();
        assertThat(decisions.get()).as("[domain function runs]").isZero();
        assertThat(handler.dispatches.get()).as("[handler runs]").isZero();
        assertThat(eventsInBoundary()).as("[events in the boundary]").isEmpty();
    }

    private List<DomainEvent> decide(List<DomainEvent> events) {
        decisions.incrementAndGet();
        return List.of(new NameWasChanged(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "Johan"));
    }

    private List<String> eventsInBoundary() {
        return eventStore.read(CRITERIA).events().stream().map(CloudEvent::getId).toList();
    }

    // Counts what reaches it, so a test can tell that a refused command never read
    private static final class CountingHandler implements SynchronousEventDispatcher {
        final AtomicInteger dispatches = new AtomicInteger();
        private final RuntimeException failure;

        CountingHandler(RuntimeException failure) {
            this.failure = failure;
        }

        @Override
        public WriteCheck beforeWrite() {
            return WriteCheck.NONE;
        }

        @Override
        public void dispatch(List<CloudEvent> writtenCloudEvents, boolean transactional) {
            dispatches.incrementAndGet();
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public boolean hasSubscriptions() {
            return true;
        }
    }

    private static class CountingStore implements DcbEventStore {
        final AtomicInteger reads = new AtomicInteger();
        final DcbEventStore delegate;

        CountingStore(DcbEventStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public DcbEventStream read(DcbCriteria criteria, DcbReadOptions options) {
            reads.incrementAndGet();
            return delegate.read(criteria, options);
        }

        @Override
        public boolean exists(DcbCriteria criteria, DcbReadOptions options) {
            reads.incrementAndGet();
            return delegate.exists(criteria, options);
        }

        @Override
        public long count(DcbCriteria criteria, DcbReadOptions options) {
            reads.incrementAndGet();
            return delegate.count(criteria, options);
        }

        @Override
        public DcbAppendResult append(List<CloudEvent> events) {
            return delegate.append(events);
        }

        @Override
        public DcbAppendResult append(List<CloudEvent> events, DcbAppendCondition condition) {
            return delegate.append(events, condition);
        }
    }
}
