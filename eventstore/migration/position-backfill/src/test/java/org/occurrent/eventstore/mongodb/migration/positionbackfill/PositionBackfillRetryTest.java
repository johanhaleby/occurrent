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

package org.occurrent.eventstore.mongodb.migration.positionbackfill;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.retry.RetryStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A real server fails the commands of a position backfill on purpose. The driver's own retry of a read and of a write
 * is off, so a failure that the backfill survives was retried by the backfill.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class PositionBackfillRetryTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private static final String COLLECTION = "events";
    private static final int UNAUTHORIZED = 13;
    private static final int INTERRUPTED_AT_SHUTDOWN = 11600;
    private static final int EVENTS = 3;

    private final ConcurrentHashMap<String, AtomicInteger> commandsStarted = new ConcurrentHashMap<>();
    private final AtomicInteger retries = new AtomicInteger();
    private MongoClient client;
    private MongoDatabase database;

    @BeforeEach
    void connect_and_write_events_without_a_position() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("backfill-retry-" + UUID.randomUUID().toString().substring(0, 8)));
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).retryReads(false).retryWrites(false)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if (event.getCommand().get(event.getCommandName()) instanceof BsonString collection) {
                            commandsStarted.computeIfAbsent(event.getCommandName() + ":" + collection.getValue(), key -> new AtomicInteger()).incrementAndGet();
                        }
                    }
                }).build());
        database = client.getDatabase(requireNonNull(connectionString.getDatabase()));
        for (int id = 1; id <= EVENTS; id++) {
            database.getCollection(COLLECTION).insertOne(new Document("_id", id));
        }
    }

    @AfterEach
    void close() {
        FailPoint.off(client);
        client.close();
    }

    @Test
    void backfillBatch_retries_a_lost_connection_on_the_batch_find_with_the_strategy_it_was_given_and_positions_every_event() {
        // The batch find is the second find of a batch, after the one that reads the checkpoint. The strategy switches the fail point off when it retries, so only that find fails
        PositionBackfill backfill = backfillWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(5).onBeforeRetry((info, error) -> {
            FailPoint.off(client);
            retries.incrementAndGet();
        }));
        backfill.seedCounter();
        FailPoint.closingTheConnectionOf(client, "find", new Document("skip", 1));

        long positioned = backfill.backfillBatch();

        assertThat(positioned).isEqualTo(EVENTS);
        assertThat(retries).hasValue(1);
        assertThat(started("find:" + COLLECTION)).isEqualTo(2);
        assertThat(positions()).hasSize(EVENTS).doesNotHaveDuplicates();
    }

    @Test
    void run_retries_a_lost_connection_with_the_strategy_it_was_given_and_positions_every_event() {
        PositionBackfill backfill = backfillWith(countedRetry());
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        PositionBackfillResult result = backfill.run();

        assertThat(result.eventsPositioned()).isEqualTo(EVENTS);
        assertThat(positions()).hasSize(EVENTS).doesNotHaveDuplicates();
        assertThat(retries).hasValue(1);
    }

    @Test
    void backfillBatch_retries_a_lost_connection_on_the_update_of_an_event_and_positions_every_event() {
        PositionBackfill backfill = backfillWith(countedRetry());
        backfill.seedCounter();
        FailPoint.closingTheConnectionOf(client, "update", FailPoint.times(1));

        long positioned = backfill.backfillBatch();

        assertThat(positioned).isEqualTo(EVENTS);
        assertThat(positions()).hasSize(EVENTS).doesNotHaveDuplicates();
        assertThat(retries).hasValue(1);
        assertThat(started("update")).isEqualTo(EVENTS + 1);
    }

    @Test
    void backfillBatch_retries_a_command_failure_that_passes_on_its_own_on_the_reservation_of_positions_and_positions_every_event() {
        PositionBackfill backfill = backfillWith(countedRetry());
        backfill.seedCounter();
        // The first findAndModify of the batch reserves the positions
        FailPoint.failing(client, "findAndModify", FailPoint.times(1), INTERRUPTED_AT_SHUTDOWN);

        long positioned = backfill.backfillBatch();

        assertThat(positioned).isEqualTo(EVENTS);
        assertThat(positions()).hasSize(EVENTS).doesNotHaveDuplicates();
        assertThat(retries).hasValue(1);
    }

    @Test
    void seedCounter_retries_a_lost_connection_on_the_update_of_the_counter() {
        PositionBackfill backfill = backfillWith(countedRetry());
        FailPoint.closingTheConnectionOf(client, "findAndModify", FailPoint.times(1));

        long seededTo = backfill.seedCounter();

        assertThat(seededTo).isGreaterThanOrEqualTo(EVENTS);
        assertThat(retries).hasValue(1);
    }

    @Test
    void run_throws_a_lost_connection_at_once_when_the_strategy_does_not_retry() {
        PositionBackfill backfill = backfillWith(RetryStrategy.none());
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        assertThatThrownBy(backfill::run).isInstanceOf(MongoSocketReadException.class);
        assertThat(startedOnAnyCollection("find")).isEqualTo(1);
        assertThat(positions()).isEmpty();
    }

    @Test
    void backfillBatch_throws_a_lost_connection_on_the_batch_find_at_once_when_the_strategy_does_not_retry() {
        PositionBackfill backfill = backfillWith(RetryStrategy.none());
        backfill.seedCounter();
        FailPoint.closingTheConnectionOf(client, "find", new Document("skip", 1));

        assertThatThrownBy(backfill::backfillBatch).isInstanceOf(MongoSocketReadException.class);
        assertThat(started("find:" + COLLECTION)).isEqualTo(1);
        FailPoint.off(client);
        assertThat(positions()).isEmpty();
    }

    @Test
    void backfillBatch_throws_a_command_failure_that_stays_the_same_after_one_attempt_even_when_the_strategy_retries_every_error() {
        // The backfill lets only a failure that passes on its own through to the strategy, so a strategy that retries everything cannot widen that
        PositionBackfill backfill = backfillWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(5).retryIf(error -> true).onBeforeRetry((info, error) -> retries.incrementAndGet()));
        backfill.seedCounter();
        FailPoint.failing(client, "update", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertThatThrownBy(backfill::backfillBatch).isInstanceOfSatisfying(MongoCommandException.class, refused -> assertThat(refused.getErrorCode()).isEqualTo(UNAUTHORIZED));
        assertThat(started("update:" + COLLECTION)).isEqualTo(1);
        assertThat(retries).hasValue(0);
    }

    @Test
    void the_backfill_made_without_a_strategy_retries_a_lost_connection_by_default() {
        PositionBackfill backfill = new PositionBackfill(database, COLLECTION, PositionBackfillOptions.defaults());
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        PositionBackfillResult result = assertTimeoutPreemptively(Duration.ofSeconds(30), backfill::run);

        assertThat(result.eventsPositioned()).isEqualTo(EVENTS);
        assertThat(positions()).hasSize(EVENTS).doesNotHaveDuplicates();
    }

    @Test
    void the_backfill_made_without_a_strategy_throws_a_command_failure_that_stays_the_same_after_one_attempt() {
        // The default has no limit on attempts, so one that retried this would never return
        PositionBackfill backfill = new PositionBackfill(database, COLLECTION, PositionBackfillOptions.defaults());
        FailPoint.failing(client, "find", FailPoint.ALWAYS_ON, UNAUTHORIZED);

        assertTimeoutPreemptively(Duration.ofSeconds(30), () ->
                assertThatThrownBy(backfill::run).isInstanceOfSatisfying(MongoCommandException.class, refused -> assertThat(refused.getErrorCode()).isEqualTo(UNAUTHORIZED)));
        assertThat(startedOnAnyCollection("find")).isEqualTo(1);
    }

    @Test
    void seedCounter_retries_a_lost_connection_on_the_count_of_the_events() {
        PositionBackfill backfill = backfillWith(countedRetry());
        FailPoint.closingTheConnectionOf(client, "aggregate", FailPoint.times(1));

        Throwable thrown = catchThrowable(backfill::seedCounter);

        assertThat(thrown).as("thrown by seedCounter").isNull();
        assertThat(retries).hasValue(1);
        assertThat(started("aggregate")).isEqualTo(2);
    }

    @Test
    void backfillBatch_retries_a_lost_connection_on_the_read_of_the_checkpoint_and_positions_every_event() {
        // The first find of a batch reads the checkpoint, and the counter was seeded before the fail point was set
        PositionBackfill backfill = backfillWith(countedRetry());
        backfill.seedCounter();
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(1));

        Throwable thrown = catchThrowable(backfill::backfillBatch);

        assertThat(thrown).as("thrown by backfillBatch").isNull();
        assertThat(retries).hasValue(1);
        assertThat(started("find:" + COLLECTION + "_position_backfill_checkpoint")).isEqualTo(2);
        assertThat(positions()).hasSize(EVENTS).doesNotHaveDuplicates();
    }

    @Test
    void backfillBatch_retries_a_lost_connection_on_the_write_of_the_checkpoint_and_leaves_one_checkpoint_with_the_batch_counted() {
        // The first findAndModify of a batch reserves the positions and the second writes the checkpoint. The strategy switches the fail point off when it retries, so only the checkpoint write fails
        PositionBackfill backfill = backfillWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(5).onBeforeRetry((info, error) -> {
            FailPoint.off(client);
            retries.incrementAndGet();
        }));
        backfill.seedCounter();
        FailPoint.closingTheConnectionOf(client, "findAndModify", new Document("skip", 1));

        Throwable thrown = catchThrowable(backfill::backfillBatch);

        assertThat(thrown).as("thrown by backfillBatch").isNull();
        assertThat(retries).hasValue(1);
        assertThat(started("findAndModify:" + COLLECTION + "_position_backfill_checkpoint")).isEqualTo(2);
        assertThat(database.getCollection(COLLECTION + "_position_backfill_checkpoint").find().into(new java.util.ArrayList<>()))
                .singleElement().satisfies(checkpoint -> assertThat(((Number) checkpoint.get(PositionBackfillCheckpoint.FIELD_PROCESSED_COUNT)).intValue()).isEqualTo(EVENTS));
    }

    @Test
    void run_retries_a_lost_connection_on_the_removal_of_the_checkpoint_and_leaves_none_behind() {
        PositionBackfill backfill = backfillWith(countedRetry());
        backfill.seedCounter();
        FailPoint.closingTheConnectionOf(client, "delete", FailPoint.times(1));

        Throwable thrown = catchThrowable(backfill::run);

        assertThat(thrown).as("thrown by run").isNull();
        assertThat(retries).hasValue(1);
        assertThat(started("delete:" + COLLECTION + "_position_backfill_checkpoint")).isEqualTo(2);
        assertThat(database.getCollection(COLLECTION + "_position_backfill_checkpoint").countDocuments()).isZero();
    }

    @Test
    void the_backfill_made_without_a_strategy_keeps_retrying_one_operation_past_ten_attempts_until_it_succeeds() {
        // A default with a limit on attempts, ten or fewer, would end the run on or before the twelfth lost connection
        PositionBackfill backfill = new PositionBackfill(database, COLLECTION, PositionBackfillOptions.defaults());
        FailPoint.closingTheConnectionOf(client, "find", FailPoint.times(12));

        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> assertThatCode(backfill::run).as("run after twelve lost connections").doesNotThrowAnyException());

        assertThat(positions()).hasSize(EVENTS).doesNotHaveDuplicates();
        assertThat(startedOnAnyCollection("find")).isGreaterThanOrEqualTo(13);
    }

    private PositionBackfill backfillWith(RetryStrategy retryStrategy) {
        return new PositionBackfill(database, COLLECTION, PositionBackfillOptions.defaults(), retryStrategy);
    }

    // Counts every retry the strategy makes, so a test sees that the strategy it passed is the one that ran
    private RetryStrategy countedRetry() {
        return RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(5).onBeforeRetry((info, error) -> retries.incrementAndGet());
    }

    private List<Long> positions() {
        MongoCollection<Document> events = database.getCollection(COLLECTION);
        return events.find(Filters.exists(OccurrentCloudEventExtension.POSITION)).into(new java.util.ArrayList<>()).stream()
                .map(event -> ((Number) event.get(OccurrentCloudEventExtension.POSITION)).longValue())
                .collect(Collectors.toList());
    }

    private int startedOnAnyCollection(String command) {
        return commandsStarted.entrySet().stream().filter(entry -> entry.getKey().startsWith(command + ":")).mapToInt(entry -> entry.getValue().get()).sum();
    }

    private int started(String command) {
        AtomicInteger started = commandsStarted.get(command.contains(":") ? command : command + ":" + COLLECTION);
        return started == null ? 0 : started.get();
    }
}
