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

package org.occurrent.dsl.snapshot.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandSucceededEvent;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.bson.BsonString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.occurrent.dsl.snapshot.Snapshot;
import org.occurrent.mongodb.deployment.internal.MongoTransientFailure;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.UncategorizedMongoDbException;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.Exceptions;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A real server fails the commands a reactive snapshot store sends on purpose. The driver's own retry of a read and of
 * a write is off, so a failure that the store survives was retried by the store.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class ReactiveSpringMongoSnapshotStoreRetryTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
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
    private ReactiveMongoTemplate template;

    @BeforeEach
    void connect() {
        connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("snapshot-retry-" + UUID.randomUUID().toString().substring(0, 8)));
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).retryReads(false).retryWrites(false)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if (event.getCommand().get(event.getCommandName()) instanceof BsonString name && COLLECTION.equals(name.getValue())) {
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
        template = new ReactiveMongoTemplate(client, requireNonNull(connectionString.getDatabase()));
    }

    // Runs once, off the driver thread, and holds the answer of the update back from the call that sent it until it is done
    private void runAfterAnUpdateIsAnswered(String commandName) {
        if ("update".equals(commandName)) {
            Runnable hook = afterTheNextUpdateIsAnswered.getAndSet(null);
            if (hook != null) {
                CompletableFuture.runAsync(hook).join();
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
    void findLatest_retries_a_lost_connection_with_the_retry_it_was_given_and_emits_the_snapshot() {
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        store.save(KEY, SNAPSHOT).block(TIMEOUT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        Snapshot<String> found = store.findLatest(KEY).block(TIMEOUT);

        assertThat(found).isEqualTo(SNAPSHOT);
        assertThat(retries).hasValue(1);
        assertThat(started("find")).isEqualTo(2);
    }

    @Test
    void save_sends_the_write_once_and_fails_with_a_lost_connection_even_when_the_retry_retries() {
        // A save that MongoDB applied and answered with an error would undo a delete made in between if it were sent again, so the caller gets the error
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        assertLostConnection(() -> store.save(KEY, SNAPSHOT).block(TIMEOUT));
        assertThat(started("update")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void save_leaves_a_delete_made_after_the_write_was_applied_and_answered_with_a_retryable_error_in_place() {
        // The reset's delete runs after the attempt MongoDB applied and before the one a retrying store would send next
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        ReactiveSpringMongoSnapshotStore<String> reset = new ReactiveSpringMongoSnapshotStore<>(new ReactiveMongoTemplate(resettingClient, requireNonNull(connectionString.getDatabase())), String.class, COLLECTION, Retry.max(0).filter(error -> false));
        FailPoint.answeringWithAWriteConcernError(client, "update", FailPoint.times(1), SHUTDOWN_IN_PROGRESS);
        afterTheNextUpdateIsAnswered.set(() -> {
            reset.delete(KEY).block(TIMEOUT);
            resets.incrementAndGet();
        });

        Throwable thrown = catchThrowable(() -> store.save(KEY, SNAPSHOT).block(TIMEOUT));

        assertThat(resets).as("deletes made after the update was answered").hasValue(1);
        assertThat(storeWith(Retry.max(0).filter(error -> false)).findLatest(KEY).block(TIMEOUT)).as("snapshot after the reset").isNull();
        // MongoDB answered the save with a write concern error, which is the outcome the caller gets, and the save is not sent again
        assertThat(thrown).isInstanceOf(DataAccessResourceFailureException.class).cause().isInstanceOf(MongoWriteConcernException.class);
        assertThat(started("update")).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void delete_retries_a_command_failure_that_passes_on_its_own_with_the_retry_it_was_given_and_removes_the_snapshot() {
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(countedRetry());
        store.save(KEY, SNAPSHOT).block(TIMEOUT);
        FailPoint.failing(client, "delete", FailPoint.times(1), INTERRUPTED_AT_SHUTDOWN);

        store.delete(KEY).block(TIMEOUT);

        assertThat(storeWith(Retry.max(0)).findLatest(KEY).block(TIMEOUT)).isNull();
        assertThat(retries).hasValue(1);
        assertThat(started("delete")).isEqualTo(2);
    }

    @Test
    void findLatest_fails_after_one_attempt_when_the_retry_allows_none() {
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(Retry.max(0).filter(error -> false));
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        assertLostConnection(() -> store.findLatest(KEY).block(TIMEOUT));
        assertThat(started("find")).isEqualTo(1);
    }

    @Test
    void save_fails_after_one_attempt_when_the_retry_allows_none() {
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(Retry.max(0).filter(error -> false));
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        assertLostConnection(() -> store.save(KEY, SNAPSHOT).block(TIMEOUT));
        assertThat(started("update")).isEqualTo(1);
    }

    @Test
    void delete_fails_after_one_attempt_when_the_retry_allows_none() {
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(Retry.max(0).filter(error -> false));
        FailPoint.closingTheConnectionOf(client, "delete", FailPoint.times(1));

        assertLostConnection(() -> store.delete(KEY).block(TIMEOUT));
        assertThat(started("delete")).isEqualTo(1);
    }

    @Test
    void findLatest_fails_after_one_attempt_for_a_command_failure_that_stays_the_same_with_the_default_retry() {
        ReactiveSpringMongoSnapshotStore<String> store = new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        FailPoint.failing(client, "find", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertRefusedAsUnauthorized(() -> store.findLatest(KEY).block(TIMEOUT));
        assertThat(started("find")).isEqualTo(1);
    }

    @Test
    void save_fails_after_one_attempt_for_a_command_failure_that_stays_the_same_with_the_default_retry() {
        ReactiveSpringMongoSnapshotStore<String> store = new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        FailPoint.failing(client, "update", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertRefusedAsUnauthorized(() -> store.save(KEY, SNAPSHOT).block(TIMEOUT));
        assertThat(started("update")).isEqualTo(1);
    }

    @Test
    void delete_fails_after_one_attempt_for_a_command_failure_that_stays_the_same_with_the_default_retry() {
        ReactiveSpringMongoSnapshotStore<String> store = new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        FailPoint.failing(client, "delete", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertRefusedAsUnauthorized(() -> store.delete(KEY).block(TIMEOUT));
        assertThat(started("delete")).isEqualTo(1);
    }

    @Test
    void findLatest_fails_with_the_exhausted_error_of_reactor_wrapping_the_lost_connection_when_the_retry_allows_none_and_does_not_filter() {
        ReactiveSpringMongoSnapshotStore<String> store = storeWith(Retry.max(0));
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        assertThatThrownBy(() -> store.findLatest(KEY).block(TIMEOUT))
                .satisfies(e -> assertThat(Exceptions.isRetryExhausted(e)).as("retry exhausted").isTrue())
                .cause().isInstanceOf(DataAccessResourceFailureException.class).cause().isInstanceOf(MongoSocketReadException.class);
        assertThat(started("find")).isEqualTo(1);
    }

    @Test
    void the_store_made_without_a_retry_fails_a_save_with_the_lost_connection_after_one_attempt() {
        ReactiveSpringMongoSnapshotStore<String> store = new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        assertLostConnection(() -> store.save(KEY, SNAPSHOT).block(TIMEOUT));
        assertThat(started("update")).isEqualTo(1);
    }

    @Test
    void the_store_made_without_a_retry_retries_a_lost_connection_by_default() {
        ReactiveSpringMongoSnapshotStore<String> store = new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        store.save(KEY, SNAPSHOT).block(TIMEOUT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        Snapshot<String> found = store.findLatest(KEY).block(TIMEOUT);

        assertThat(found).isEqualTo(SNAPSHOT);
        assertThat(started("find")).isEqualTo(2);
    }

    @Test
    void the_store_made_without_a_retry_succeeds_on_the_tenth_attempt_after_nine_lost_connections() {
        ReactiveSpringMongoSnapshotStore<String> store = new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        store.save(KEY, SNAPSHOT).block(TIMEOUT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(9));

        Snapshot<String> found = store.findLatest(KEY).block(TIMEOUT);

        assertThat(found).isEqualTo(SNAPSHOT);
        assertThat(started("find")).isEqualTo(10);
    }

    @Test
    void the_store_made_without_a_retry_fails_with_the_lost_connection_itself_after_ten_attempts_when_ten_connections_are_lost() {
        ReactiveSpringMongoSnapshotStore<String> store = new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION);
        store.save(KEY, SNAPSHOT).block(TIMEOUT);
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(10));

        assertLostConnection(() -> store.findLatest(KEY).block(TIMEOUT));
        assertThat(started("find")).isEqualTo(10);
    }

    private ReactiveSpringMongoSnapshotStore<String> storeWith(Retry retry) {
        return new ReactiveSpringMongoSnapshotStore<>(template, String.class, COLLECTION, retry);
    }

    // Counts every retry, so a test sees that the retry it passed is the one that ran
    private Retry countedRetry() {
        return Retry.fixedDelay(5, Duration.ofMillis(10)).filter(MongoTransientFailure::isTransient).doBeforeRetry(signal -> retries.incrementAndGet());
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
