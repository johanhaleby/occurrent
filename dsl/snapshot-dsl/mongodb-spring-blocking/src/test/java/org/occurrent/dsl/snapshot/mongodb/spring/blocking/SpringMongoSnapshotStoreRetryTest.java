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
import com.mongodb.MongoCommandException;
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandSucceededEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.snapshot.Snapshot;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.occurrent.retry.RetryStrategy;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.UncategorizedMongoDbException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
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
    private static final int SHUTDOWN_IN_PROGRESS = 91;

    private final ConcurrentHashMap<String, AtomicInteger> commandsStarted = new ConcurrentHashMap<>();
    private final AtomicInteger retries = new AtomicInteger();
    private final AtomicInteger resets = new AtomicInteger();
    private final AtomicReference<Runnable> afterTheNextUpdateIsAnswered = new AtomicReference<>();
    private ConnectionString connectionString;
    private MongoClient client;
    private MongoClient resettingClient;
    private MongoTemplate template;

    @BeforeEach
    void connect() {
        connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("snapshot-retry-" + UUID.randomUUID().toString().substring(0, 8)));
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).retryReads(false).retryWrites(false)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if (isOnTheSnapshotCollection(event)) {
                            commandsStarted.computeIfAbsent(event.getCommandName(), command -> new AtomicInteger()).incrementAndGet();
                        }
                    }

                    @Override
                    public void commandSucceeded(CommandSucceededEvent event) {
                        runAfterAnUpdateIsAnswered(event.getCommandName());
                    }

                    @Override
                    public void commandFailed(CommandFailedEvent event) {
                        runAfterAnUpdateIsAnswered(event.getCommandName());
                    }
                }).build());
        resettingClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).retryReads(false).retryWrites(false).build());
        template = new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
    }

    // Runs once, on the thread that got the answer of the update, before the call that sent it sees that answer
    private void runAfterAnUpdateIsAnswered(String commandName) {
        if ("update".equals(commandName)) {
            Runnable hook = afterTheNextUpdateIsAnswered.getAndSet(null);
            if (hook != null) {
                hook.run();
            }
        }
    }

    @AfterEach
    void close() {
        FailPoint.off(client);
        client.close();
        resettingClient.close();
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
    void save_sends_the_write_once_and_throws_a_lost_connection_even_when_the_strategy_retries() {
        // A save that MongoDB applied and answered with an error would undo a delete made in between if it were sent again, so the caller gets the error
        SpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        assertLostConnection(() -> store.save(KEY, SNAPSHOT));
        assertThat(started("update")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void save_leaves_a_delete_made_after_the_write_was_applied_and_answered_with_a_retryable_error_in_place() {
        // The reset's delete runs after the attempt MongoDB applied and before the one a retrying store would send next
        SpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        SpringMongoSnapshotStore<String> reset = new SpringMongoSnapshotStore<>(new MongoTemplate(resettingClient, requireNonNull(connectionString.getDatabase())), String.class, COLLECTION, RetryStrategy.none());
        FailPoint.answeringWithAWriteConcernError(client, "update", FailPoint.times(1), SHUTDOWN_IN_PROGRESS);
        afterTheNextUpdateIsAnswered.set(() -> {
            reset.delete(KEY);
            resets.incrementAndGet();
        });

        Throwable thrown = catchThrowable(() -> store.save(KEY, SNAPSHOT));

        assertThat(resets).as("deletes made after the update was answered").hasValue(1);
        assertThat(storeWith(RetryStrategy.none()).findLatest(KEY)).as("snapshot after the reset").isEmpty();
        // MongoDB answered the save with a write concern error, which is the outcome the caller gets, and the save is not sent again
        assertThat(thrown).isInstanceOf(DataAccessResourceFailureException.class).cause().isInstanceOf(MongoWriteConcernException.class);
        assertThat(started("update")).isEqualTo(1);
        assertThat(retries).hasValue(0);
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

        assertLostConnection(() -> store.findLatest(KEY));
        assertThat(started("find")).isEqualTo(1);
    }

    @Test
    void save_throws_a_lost_connection_at_once_when_the_strategy_does_not_retry() {
        SpringMongoSnapshotStore<String> store = storeWith(RetryStrategy.none());
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        assertLostConnection(() -> store.save(KEY, SNAPSHOT));
        assertThat(started("update")).isEqualTo(1);
    }

    @Test
    void delete_throws_a_lost_connection_at_once_when_the_strategy_does_not_retry() {
        SpringMongoSnapshotStore<String> store = storeWith(RetryStrategy.none());
        FailPoint.closingTheConnectionOf(client, "delete", FailPoint.times(1));

        assertLostConnection(() -> store.delete(KEY));
        assertThat(started("delete")).isEqualTo(1);
    }

    @Test
    void findLatest_throws_a_command_failure_that_stays_the_same_after_one_attempt_even_when_the_strategy_retries_every_error() {
        // The store lets only a failure that passes on its own through to the strategy, so a strategy that retries everything cannot widen that
        SpringMongoSnapshotStore<String> store = storeWith(retryingEveryError());
        FailPoint.failing(client, "find", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertRefusedAsUnauthorized(() -> store.findLatest(KEY));
        assertThat(started("find")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void save_throws_a_command_failure_that_stays_the_same_after_one_attempt_even_when_the_strategy_retries_every_error() {
        SpringMongoSnapshotStore<String> store = storeWith(retryingEveryError());
        FailPoint.failing(client, "update", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertRefusedAsUnauthorized(() -> store.save(KEY, SNAPSHOT));
        assertThat(started("update")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void delete_throws_a_command_failure_that_stays_the_same_after_one_attempt_even_when_the_strategy_retries_every_error() {
        SpringMongoSnapshotStore<String> store = storeWith(retryingEveryError());
        FailPoint.failing(client, "delete", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertRefusedAsUnauthorized(() -> store.delete(KEY));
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
    void the_store_made_without_a_strategy_throws_a_lost_connection_of_a_save_after_one_attempt() {
        SpringMongoSnapshotStore<String> store = new SpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        assertLostConnection(() -> store.save(KEY, SNAPSHOT));
        assertThat(started("update")).isEqualTo(1);
    }

    @Test
    void the_store_made_without_a_strategy_throws_a_command_failure_that_stays_the_same_after_one_attempt() {
        SpringMongoSnapshotStore<String> store = new SpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        FailPoint.failing(client, "find", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertRefusedAsUnauthorized(() -> store.findLatest(KEY));
        assertThat(started("find")).isEqualTo(1);
    }

    @Test
    void the_store_made_without_a_strategy_succeeds_on_the_tenth_attempt_after_nine_lost_connections() {
        SpringMongoSnapshotStore<String> store = new SpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        store.save(KEY, SNAPSHOT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(9));

        Optional<Snapshot<String>> found = store.findLatest(KEY);

        assertThat(found).contains(SNAPSHOT);
        assertThat(started("find")).isEqualTo(10);
    }

    @Test
    void the_store_made_without_a_strategy_throws_the_lost_connection_after_ten_attempts_when_ten_connections_are_lost() {
        SpringMongoSnapshotStore<String> store = new SpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        store.save(KEY, SNAPSHOT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(10));

        assertLostConnection(() -> store.findLatest(KEY));
        assertThat(started("find")).isEqualTo(10);
    }

    @Test
    void the_store_made_without_a_strategy_throws_an_operation_timeout_after_one_attempt() {
        // The fail point holds only the first find, so an attempt after the timeout would find the snapshot, and the call failing shows there was none
        AtomicInteger findsStarted = new AtomicInteger();
        try (MongoClient timingOutClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString)
                .retryReads(false).retryWrites(false).timeout(300, TimeUnit.MILLISECONDS)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if ("find".equals(event.getCommandName()) && isOnTheSnapshotCollection(event)) {
                            findsStarted.incrementAndGet();
                        }
                    }
                }).build())) {
            SpringMongoSnapshotStore<String> store = new SpringMongoSnapshotStore<>(new MongoTemplate(timingOutClient, requireNonNull(connectionString.getDatabase())), String.class, COLLECTION);
            // Saved without the 300 ms timeout, which a slow runner can exceed
            storeWith(RetryStrategy.none()).save(KEY, SNAPSHOT);
            // Opens a pooled connection under a long timeout, so connection setup does not use up the 300 ms of the find
            timingOutClient.getDatabase("admin").withTimeout(30, TimeUnit.SECONDS).runCommand(new Document("ping", 1));
            long timesEnteredBefore = turnOffFailPointAndCountTimesEntered();
            FailPoint.blocking(client, "find", FailPoint.times(1), 3_000);

            assertThatThrownBy(() -> store.findLatest(KEY))
                    .isInstanceOf(UncategorizedMongoDbException.class)
                    .hasCauseInstanceOf(MongoOperationTimeoutException.class);
            assertThat(findsStarted).hasValue(1);
            assertThat(turnOffFailPointAndCountTimesEntered() - timesEnteredBefore).as("finds held by the fail point").isEqualTo(1);
        }
    }

    // The count MongoDB answers with covers the whole life of the server, so only a difference between two counts says something about one test
    private long turnOffFailPointAndCountTimesEntered() {
        Document answer = client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
        return ((Number) requireNonNull(answer.get("count"))).longValue();
    }

    private static boolean isOnTheSnapshotCollection(CommandStartedEvent event) {
        return event.getCommand().get(event.getCommandName()) instanceof org.bson.BsonString name && COLLECTION.equals(name.getValue());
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

    private static void assertLostConnection(ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOf(DataAccessResourceFailureException.class).cause().isInstanceOf(MongoSocketReadException.class);
    }

    private static void assertRefusedAsUnauthorized(ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOf(UncategorizedMongoDbException.class).cause()
                .isInstanceOfSatisfying(MongoCommandException.class, refused -> assertThat(refused.getErrorCode()).isEqualTo(UNAUTHORIZED));
    }

    private int started(String command) {
        AtomicInteger started = commandsStarted.get(command);
        return started == null ? 0 : started.get();
    }
}
