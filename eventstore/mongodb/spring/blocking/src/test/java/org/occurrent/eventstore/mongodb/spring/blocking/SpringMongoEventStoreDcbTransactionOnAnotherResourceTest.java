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
package org.occurrent.eventstore.mongodb.spring.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A DCB exists or count that is the first MongoDB call in a Spring transaction on another resource runs in the MongoDB
 * transaction the template binds for it, which has the default transaction options. It is refused for lacking read
 * concern snapshot, as the next call in that transaction is, and not answered from a read that is not at one point in time.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbTransactionOnAnotherResourceTest {

    private static final DcbCriteria ALL = DcbCriteria.all();

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private TransactionTemplate transactionOnAnotherResource;
    private SpringMongoEventStore store;

    @BeforeEach
    void create_the_event_store_and_a_transaction_on_a_resource_that_is_not_mongodb() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        SimpleMongoClientDatabaseFactory databaseFactory = new SimpleMongoClientDatabaseFactory(client, connectionString.getDatabase());
        store = new SpringMongoEventStore(new MongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build());
        transactionOnAnotherResource = new TransactionTemplate(new TransactionManagerOfAnotherResource());
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void refuses_a_first_dcb_exists_in_a_transaction_on_another_resource_for_lacking_read_concern_snapshot() {
        transactionOnAnotherResource.executeWithoutResult(status -> assertThatThrownBy(() -> store.exists(ALL))
                .as("The first exists in a transaction on another resource, in the MongoDB transaction the template binds with the default options")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read concern snapshot"));
    }

    @Test
    void refuses_a_first_dcb_count_in_a_transaction_on_another_resource_for_lacking_read_concern_snapshot() {
        transactionOnAnotherResource.executeWithoutResult(status -> assertThatThrownBy(() -> store.count(ALL))
                .as("The first count in a transaction on another resource, in the MongoDB transaction the template binds with the default options")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read concern snapshot"));
    }

    private static final class TransactionManagerOfAnotherResource extends AbstractPlatformTransactionManager {
        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
        }
    }
}
