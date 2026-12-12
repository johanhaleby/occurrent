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
package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.reactive.AbstractReactiveTransactionManager;
import org.springframework.transaction.reactive.GenericReactiveTransaction;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A DCB exists or count that is the first MongoDB call in a Spring transaction on another resource runs in the MongoDB
 * transaction the template binds for it, which has the default transaction options. It is refused for lacking read
 * concern snapshot, as the next call in that transaction is, and not answered from a read that is not at one point in time.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbTransactionOnAnotherResourceTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final DcbCriteria ALL = DcbCriteria.all();

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private TransactionalOperator transactionOnAnotherResource;
    private ReactorMongoEventStore store;

    @BeforeEach
    void create_the_event_store_and_a_transaction_on_a_resource_that_is_not_mongodb() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        SimpleReactiveMongoDatabaseFactory databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, connectionString.getDatabase());
        store = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build());
        transactionOnAnotherResource = TransactionalOperator.create(new TransactionManagerOfAnotherResource());
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void refuses_a_first_dcb_exists_in_a_transaction_on_another_resource_for_lacking_read_concern_snapshot() {
        AtomicReference<Throwable> refusal = new AtomicReference<>();

        transactionOnAnotherResource.execute(status -> store.exists(ALL, DcbReadOptions.fromBeginning()).doOnError(refusal::set).onErrorResume(e -> Mono.empty()))
                .then().block(TIMEOUT);

        assertThat(refusal.get()).as("The first exists in a transaction on another resource, in the MongoDB transaction the template binds with the default options")
                .isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot");
    }

    @Test
    void refuses_a_first_dcb_count_in_a_transaction_on_another_resource_for_lacking_read_concern_snapshot() {
        AtomicReference<Throwable> refusal = new AtomicReference<>();

        transactionOnAnotherResource.execute(status -> store.count(ALL, DcbReadOptions.fromBeginning()).doOnError(refusal::set).onErrorResume(e -> Mono.empty()))
                .then().block(TIMEOUT);

        assertThat(refusal.get()).as("The first count in a transaction on another resource, in the MongoDB transaction the template binds with the default options")
                .isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot");
    }

    private static final class TransactionManagerOfAnotherResource extends AbstractReactiveTransactionManager {
        @Override
        protected Object doGetTransaction(TransactionSynchronizationManager synchronizationManager) {
            return new Object();
        }

        @Override
        protected Mono<Void> doBegin(TransactionSynchronizationManager synchronizationManager, Object transaction, TransactionDefinition definition) {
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
    }
}
