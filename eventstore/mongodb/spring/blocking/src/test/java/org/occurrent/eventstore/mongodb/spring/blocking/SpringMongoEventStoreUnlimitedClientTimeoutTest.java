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
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.ConnectionCheckedOutEvent;
import com.mongodb.event.ConnectionPoolListener;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.dao.DataAccessException;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * Checks that with a client whose {@code timeoutMS} is 0 (unlimited) and its only pooled connection busy, the position
 * counter read of {@code readInPositionOrder} and the read of {@code isConfirmed} end within the store's
 * {@code markerVersionsCommitTimeout} instead of waiting for the connection.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreUnlimitedClientTimeoutTest {

    private static final Duration CONNECTION_HELD_FOR = Duration.ofSeconds(6);
    private static final Duration MUST_END_WITHIN = Duration.ofSeconds(3);
    private static final String HOLDER_THREAD_NAME = "connection-holder";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.droppingTheDatabaseIn(MongoTestDatabase.of(mongoDBContainer));

    private final CountDownLatch holderHasTheConnection = new CountDownLatch(1);
    private ExecutorService holder;
    private Future<?> holdingTheConnection;
    private MongoClient mongoClient;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void hold_the_only_pooled_connection_of_a_client_without_timeout_and_create_event_store_inside_a_transaction() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".unlimited_client_timeout?maxPoolSize=1&timeoutMS=0");
        mongoClient = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(connectionString)
                .applyToConnectionPoolSettings(pool -> pool.addConnectionPoolListener(new ConnectionPoolListener() {
                    @Override
                    public void connectionCheckedOut(ConnectionCheckedOutEvent event) {
                        if (HOLDER_THREAD_NAME.equals(Thread.currentThread().getName())) {
                            holderHasTheConnection.countDown();
                        }
                    }
                }))
                .build());
        String databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient.getDatabase(databaseName).getCollection("held").insertOne(new Document("_id", 1));

        eventStore = new SpringMongoEventStore(new MongoTemplate(new InsideATransactionFactory(mongoClient, databaseName)), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .markerVersionsCommitTimeout(Duration.ofMillis(500))
                .build());

        holder = Executors.newSingleThreadExecutor(runnable -> new Thread(runnable, HOLDER_THREAD_NAME));
        holdingTheConnection = holder.submit(() -> mongoClient.getDatabase(databaseName).getCollection("held")
                .find(new Document("$where", "sleep(" + CONNECTION_HELD_FOR.toMillis() + ") || true")).first());
        awaitHolderHasTheConnection();
    }

    @AfterEach
    void let_the_holder_finish_and_close_mongo_client() throws Exception {
        try {
            holdingTheConnection.get(CONNECTION_HELD_FOR.toSeconds() * 2, TimeUnit.SECONDS);
        } finally {
            holder.shutdownNow();
            mongoClient.close();
        }
    }

    @Test
    void reading_the_position_counter_inside_a_transaction_while_the_only_connection_is_busy_ends_as_a_data_access_exception_within_the_commit_timeout() {
        long startedAt = System.nanoTime();
        Throwable thrown = catchThrowable(() -> eventStore.readInPositionOrder(Filter.all(), PositionRange.fromBeginning()));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        assertThat(thrown).isInstanceOf(DataAccessException.class).hasCauseInstanceOf(MongoTimeoutException.class);
        assertThat(elapsed).isLessThan(MUST_END_WITHIN);
    }

    @Test
    void an_append_is_unconfirmed_within_the_commit_timeout_when_the_only_connection_is_busy() {
        DcbAppendResult appendResult = new DcbAppendResult(1, 1, 1, Optional.of(AppendId.mint()));

        long startedAt = System.nanoTime();
        boolean confirmed = eventStore.isConfirmed(appendResult);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        assertThat(confirmed).isFalse();
        assertThat(elapsed).isLessThan(MUST_END_WITHIN);
    }

    private void awaitHolderHasTheConnection() {
        try {
            assertThat(holderHasTheConnection.await(10, TimeUnit.SECONDS)).as("holder checked out the only connection").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class InsideATransactionFactory extends SimpleMongoClientDatabaseFactory {
        InsideATransactionFactory(MongoClient client, String databaseName) {
            super(client, databaseName);
        }

        @Override
        public boolean isTransactionActive() {
            return true;
        }
    }
}
