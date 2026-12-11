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

import com.mongodb.ClientSessionOptions;
import com.mongodb.ConnectionString;
import com.mongodb.MongoTimeoutException;
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.dao.DataAccessException;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * Checks that a driver failure while {@code readInPositionOrder} reads the position counter in a session of its own
 * reaches the caller as a Spring {@link DataAccessException}, the way a failed position reservation does.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreReadInPositionOrderTranslationTest {

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.droppingTheDatabaseIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private ReactorMongoEventStore eventStore;

    @BeforeEach
    void create_event_store_inside_a_transaction_whose_own_session_cannot_be_opened() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".position_order_translation");
        mongoClient = MongoClients.create(connectionString);
        String databaseName = requireNonNull(connectionString.getDatabase());
        SessionsThatCannotBeOpenedFactory factory = new SessionsThatCannotBeOpenedFactory(mongoClient, databaseName);
        eventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(factory), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .build());
        factory.insideATransaction();
    }

    @AfterEach
    void close_mongo_client() {
        mongoClient.close();
    }

    @Test
    void a_driver_failure_reading_the_position_counter_inside_a_transaction_is_emitted_as_a_data_access_exception() {
        StepVerifier.create(eventStore.readInPositionOrder(Filter.all(), PositionRange.fromBeginning()))
                .expectErrorSatisfies(error -> assertThat(error).isInstanceOf(DataAccessException.class).hasCauseInstanceOf(MongoTimeoutException.class))
                .verify();
    }

    private static final class SessionsThatCannotBeOpenedFactory extends SimpleReactiveMongoDatabaseFactory {
        private volatile boolean insideATransaction;

        SessionsThatCannotBeOpenedFactory(MongoClient client, String databaseName) {
            super(client, databaseName);
        }

        void insideATransaction() {
            insideATransaction = true;
        }

        @Override
        public boolean isTransactionActive() {
            return insideATransaction;
        }

        @Override
        public Mono<ClientSession> getSession(ClientSessionOptions options) {
            if (insideATransaction) {
                return Mono.error(new MongoTimeoutException("No server available to open a session"));
            }
            return super.getSession(options);
        }
    }
}
