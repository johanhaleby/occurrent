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

package org.occurrent.dsl.snapshot.mongodb.spring.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.snapshot.Snapshot;
import org.occurrent.mongodb.deployment.internal.MongoTransientFailure;
import org.occurrent.retry.RetryStrategy;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A real server fails the commands a snapshot store sends on purpose. The driver's own retry of a read and of a write is
 * off, so a failure that the store survives was retried by the store.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class SpringMongoSnapshotStoreRetryTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private static final String COLLECTION = "snapshots";
    private static final String KEY = "account-1";
    private static final Snapshot<String> SNAPSHOT = new Snapshot<>("state", 3L, 1);
    private static final int UNAUTHORIZED = 13;
    private static final int INTERRUPTED_AT_SHUTDOWN = 11600;

    private final ConcurrentHashMap<String, AtomicInteger> commandsStarted = new ConcurrentHashMap<>();
    private final AtomicInteger retries = new AtomicInteger();
    private MongoClient client;
    private MongoTemplate template;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("snapshot-retry-" + UUID.randomUUID().toString().substring(0, 8)));
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).retryReads(false).retryWrites(false)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if (COLLECTION.equals(event.getCommand().get(event.getCommandName()) instanceof org.bson.BsonString name ? name.getValue() : null)) {
                            commandsStarted.computeIfAbsent(event.getCommandName(), command -> new AtomicInteger()).incrementAndGet();
                        }
                    }
                }).build());
        template = new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
    }

    @AfterEach
    void close() {
        FailPoint.off(client);
        client.close();
    }

    @Test
    void findLatest_retries_a_lost_connection_with_the_strategy_it_was_given_and_answers_the_snapshot() {
        SpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        store.save(KEY, SNAPSHOT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        Optional<Snapshot<String>> found = store.findLatest(KEY);

        assertThat(found).contains(SNAPSHOT);
        assertThat(retries).hasValue(1);
        assertThat(started("find")).isEqualTo(2);
    }

    @Test
    void save_retries_a_lost_connection_with_the_strategy_it_was_given_and_stores_the_snapshot() {
        SpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        store.save(KEY, SNAPSHOT);

        assertThat(storeWith(RetryStrategy.none()).findLatest(KEY)).contains(SNAPSHOT);
        assertThat(retries).hasValue(1);
        assertThat(started("update")).isEqualTo(2);
    }

    @Test
    void delete_retries_a_command_failure_that_passes_on_its_own_with_the_strategy_it_was_given_and_removes_the_snapshot() {
        SpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        store.save(KEY, SNAPSHOT);
        FailPoint.failing(client, "delete", FailPoint.times(1), INTERRUPTED_AT_SHUTDOWN);

        store.delete(KEY);

        assertThat(storeWith(RetryStrategy.none()).findLatest(KEY)).isEmpty();
        assertThat(retries).hasValue(1);
        assertThat(started("delete")).isEqualTo(2);
    }

    @Test
    void findLatest_throws_a_lost_connection_at_once_when_the_strategy_does_not_retry() {
        SpringMongoSnapshotStore<String> store = storeWith(RetryStrategy.none());
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        assertThatThrownBy(() -> store.findLatest(KEY)).satisfies(e -> assertThat(MongoTransientFailure.isTransient(e)).isTrue());
        assertThat(started("find")).isEqualTo(1);
    }

    @Test
    void save_throws_a_lost_connection_at_once_when_the_strategy_does_not_retry() {
        SpringMongoSnapshotStore<String> store = storeWith(RetryStrategy.none());
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        assertThatThrownBy(() -> store.save(KEY, SNAPSHOT)).satisfies(e -> assertThat(MongoTransientFailure.isTransient(e)).isTrue());
        assertThat(started("update")).isEqualTo(1);
    }

    @Test
    void delete_throws_a_lost_connection_at_once_when_the_strategy_does_not_retry() {
        SpringMongoSnapshotStore<String> store = storeWith(RetryStrategy.none());
        FailPoint.closingTheConnectionOf(client, "delete", FailPoint.times(1));

        assertThatThrownBy(() -> store.delete(KEY)).satisfies(e -> assertThat(MongoTransientFailure.isTransient(e)).isTrue());
        assertThat(started("delete")).isEqualTo(1);
    }

    @Test
    void findLatest_throws_a_command_failure_that_stays_the_same_after_one_attempt_even_when_the_strategy_retries_every_error() {
        // The store lets only a failure that passes on its own through to the strategy, so a strategy that retries everything cannot widen that
        SpringMongoSnapshotStore<String> store = storeWith(retryingEveryError());
        FailPoint.failing(client, "find", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertThatThrownBy(() -> store.findLatest(KEY)).satisfies(e -> assertThat(MongoTransientFailure.isTransient(e)).isFalse());
        assertThat(started("find")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void save_throws_a_command_failure_that_stays_the_same_after_one_attempt_even_when_the_strategy_retries_every_error() {
        SpringMongoSnapshotStore<String> store = storeWith(retryingEveryError());
        FailPoint.failing(client, "update", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertThatThrownBy(() -> store.save(KEY, SNAPSHOT)).satisfies(e -> assertThat(MongoTransientFailure.isTransient(e)).isFalse());
        assertThat(started("update")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void delete_throws_a_command_failure_that_stays_the_same_after_one_attempt_even_when_the_strategy_retries_every_error() {
        SpringMongoSnapshotStore<String> store = storeWith(retryingEveryError());
        FailPoint.failing(client, "delete", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertThatThrownBy(() -> store.delete(KEY)).satisfies(e -> assertThat(MongoTransientFailure.isTransient(e)).isFalse());
        assertThat(started("delete")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void the_store_made_without_a_strategy_retries_a_lost_connection_by_default() {
        SpringMongoSnapshotStore<String> store = new SpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        store.save(KEY, SNAPSHOT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        Optional<Snapshot<String>> found = store.findLatest(KEY);

        assertThat(found).contains(SNAPSHOT);
        assertThat(started("find")).isEqualTo(2);
    }

    @Test
    void the_store_made_without_a_strategy_throws_a_command_failure_that_stays_the_same_after_one_attempt() {
        SpringMongoSnapshotStore<String> store = new SpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        FailPoint.failing(client, "find", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertThatThrownBy(() -> store.findLatest(KEY)).satisfies(e -> assertThat(MongoTransientFailure.isTransient(e)).isFalse());
        assertThat(started("find")).isEqualTo(1);
    }

    private SpringMongoSnapshotStore<String> storeWith(RetryStrategy retryStrategy) {
        return new SpringMongoSnapshotStore<>(template, String.class, COLLECTION, retryStrategy);
    }

    // Counts every retry the strategy makes, so a test sees that the strategy it passed is the one that ran
    private RetryStrategy countedRetry() {
        return RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(5).onBeforeRetry((info, error) -> retries.incrementAndGet());
    }

    private RetryStrategy retryingEveryError() {
        return RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(5).retryIf(error -> true).onBeforeRetry((info, error) -> retries.incrementAndGet());
    }

    private int started(String command) {
        AtomicInteger started = commandsStarted.get(command);
        return started == null ? 0 : started.get();
    }
}
