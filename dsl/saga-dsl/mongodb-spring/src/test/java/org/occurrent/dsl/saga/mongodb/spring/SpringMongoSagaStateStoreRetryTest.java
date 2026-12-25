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

package org.occurrent.dsl.saga.mongodb.spring;

import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.saga.SagaEnvelope;
import org.occurrent.dsl.saga.SagaEnvelope.TimerEntry;
import org.occurrent.dsl.saga.SagaInstance;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.RetryStrategy;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Tests retry behaviour with MongoDB running in Docker. A fail point or a {@link FlakyMongoTemplate} makes a call fail.
 * The delete tests also check what happens when another write reaches MongoDB during the delete.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class SpringMongoSagaStateStoreRetryTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final String COLLECTION = "saga-retry";

    private static final int HOST_UNREACHABLE = 6;
    private static final int WRITE_CONFLICT = 112;

    private final AtomicInteger finds = new AtomicInteger();
    private final AtomicInteger deletes = new AtomicInteger();
    private final AtomicInteger transactionalDeletes = new AtomicInteger();
    private final AtomicReference<Runnable> beforeRemoval = new AtomicReference<>();
    private final AtomicReference<Exception> beforeRemovalFailure = new AtomicReference<>();
    private MongoClient client;
    private String database;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("saga-retry-" + UUID.randomUUID().toString().substring(0, 8)));
        // Let the store handle the first failed read or write.
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).retryReads(false).retryWrites(false).addCommandListener(new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                if (event.getCommandName().equals("find") && event.getCommand().getString("find").getValue().equals(COLLECTION)) {
                    finds.incrementAndGet();
                }
                if (event.getCommandName().equals("delete") && event.getCommand().getString("delete").getValue().equals(COLLECTION)) {
                    deletes.incrementAndGet();
                    runBeforeRemoval();
                }
                if (event.getCommandName().equals("findAndModify") && event.getCommand().getString("findAndModify").getValue().equals(COLLECTION)
                        && event.getCommand().containsKey("remove")) {
                    transactionalDeletes.incrementAndGet();
                    runBeforeRemoval();
                }
            }
        }).build());
        database = requireNonNull(connectionString.getDatabase());
    }

    @AfterEach
    void close() {
        client.close();
        assertThat(beforeRemovalFailure.get()).as("failure of the write made before the removal").isNull();
        assertThat(beforeRemoval.get()).as("write armed before the removal that never ran").isNull();
    }

    private FlakyMongoTemplate failing(String methodName, int failures) {
        return new FlakyMongoTemplate(client, database, methodName, failures);
    }

    record Payment(long amount) {
    }

    private static SagaEnvelope<Payment> payment(String sagaId) {
        return new SagaEnvelope<>(sagaId, new Payment(12L), SagaStatus.ACTIVE, 1,
                List.of(new TimerEntry("payment", NOW.toEpochMilli())), Map.of(), null, NOW.minusSeconds(600),
                NOW, null, null, true, null, Map.of(), null);
    }

    private static SagaEnvelope<Payment> replacementPayment(String sagaId) {
        return new SagaEnvelope<>(sagaId, new Payment(99L), SagaStatus.ACTIVE, 2,
                List.of(new TimerEntry("payment", NOW.toEpochMilli())), Map.of(), null, NOW.minusSeconds(600),
                NOW, null, null, true, null, Map.of(), null);
    }

    private static SagaEnvelope<Payment> newPayment(String sagaId) {
        return new SagaEnvelope<>(sagaId, new Payment(99L), SagaStatus.ACTIVE, 1, List.of(), Map.of(), null, NOW,
                NOW, null, null, true, null, Map.of(), null);
    }

    private FlakyMongoTemplate healthy() {
        return failing("none", 0);
    }

    @Test
    void a_transient_failure_on_a_read_is_retried_rather_than_reaching_the_caller() {
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class);
        SagaEnvelopes.of(store, null).compareAndSave("order-1", payment("order-1"), 0);
        finds.set(0);

        SagaEnvelope<Payment> read;
        try (FailPoint failure = FailPoint.failing(client, "find", 1, HOST_UNREACHABLE)) {
            read = SagaEnvelopes.of(store, null).find("order-1").orElseThrow();
        }

        assertAll(
                () -> assertThat(read.state()).isEqualTo(new Payment(12L)),
                () -> assertThat(finds.get()).as("find commands, the failed one and its retry").isEqualTo(2)
        );
    }

    @Test
    void a_transient_failure_inserting_a_new_instance_is_retried_and_the_instance_is_still_saved() {
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(failing("execute", 1), COLLECTION, Payment.class);

        boolean saved = SagaEnvelopes.of(store, null).compareAndSave("order-2", payment("order-2"), 0);

        assertThat(saved).isTrue();
    }

    @Test
    void a_transient_failure_replacing_an_existing_instance_is_retried_and_the_replacement_is_still_saved() {
        SagaStateStore<Payment> setup = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class);
        SagaEnvelopes.of(setup, null).compareAndSave("order-3", payment("order-3"), 0);
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(failing("execute", 1), COLLECTION, Payment.class);

        boolean saved = SagaEnvelopes.of(store, null).compareAndSave("order-3", replacementPayment("order-3"), 1);

        assertAll(
                () -> assertThat(saved).isTrue(),
                () -> assertThat(SagaEnvelopes.of(store, null).find("order-3").orElseThrow().state()).isEqualTo(new Payment(99L))
        );
    }

    @Test
    void a_transient_failure_finding_due_timers_is_retried_and_the_instance_is_still_found() {
        SagaStateStore<Payment> setup = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class);
        SagaEnvelopes.of(setup, null).compareAndSave("order-4", payment("order-4"), 0);
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(failing("find", 1), COLLECTION, Payment.class);

        List<SagaEnvelope<Payment>> due = SagaEnvelopes.of(store, null).findWithDueTimers(NOW.plusSeconds(60), 10);

        assertThat(due).extracting(SagaInstance::sagaId).containsExactly("order-4");
    }

    @Test
    void a_transient_failure_deleting_an_instance_is_retried_and_the_instance_is_still_gone() {
        SagaStateStore<Payment> setup = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class);
        SagaEnvelopes.of(setup, null).compareAndSave("order-5", payment("order-5"), 0);
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class);

        try (FailPoint failure = FailPoint.failing(client, "findAndModify", 1, WRITE_CONFLICT, "TransientTransactionError")) {
            store.delete("order-5");
        }

        assertThat(transactionalDeletes.get()).as("instance deletes sent, including the retry").isEqualTo(2);
        assertThat(SagaEnvelopes.of(store, null).find("order-5")).isEmpty();
    }

    @Test
    void a_delete_transaction_run_again_keeps_the_instance_that_replaced_the_selected_one() {
        String sagaId = "order-9";
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        assertThat(envelopes.compareAndSave(sagaId, payment(sagaId), 0)).isTrue();
        AtomicInteger retries = new AtomicInteger();
        RetryStrategy retry = RetryStrategy.retry().maxAttempts(2).onBeforeRetry(failure -> {
            retries.incrementAndGet();
            // Another delete removes the selected instance and a new one is created, before the transaction runs again
            client.getDatabase(database).getCollection(COLLECTION).deleteOne(Filters.eq("_id", sagaId));
            assertThat(envelopes.compareAndSave(sagaId, newPayment(sagaId), 0)).isTrue();
        });
        var store = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class, null, retry);

        try (FailPoint failure = FailPoint.failing(client, "findAndModify", 1, WRITE_CONFLICT, "TransientTransactionError")) {
            store.delete(sagaId);
        }

        assertThat(retries.get()).isEqualTo(1);
        assertThat(transactionalDeletes.get()).as("instance deletes sent, including the retry").isEqualTo(2);
        assertThat(envelopes.find(sagaId)).as("the instance created before the retry")
                .hasValueSatisfying(instance -> assertThat(instance.state()).isEqualTo(new Payment(99L)));
    }

    @Test
    void a_delete_transaction_run_again_keeps_a_new_instance_with_the_same_creation_time() {
        // Given
        String sagaId = "order-12";
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        assertThat(envelopes.compareAndSave(sagaId, payment(sagaId), 0)).isTrue();
        var sameCreationTime = new SagaEnvelope<>(sagaId, new Payment(99L), SagaStatus.ACTIVE, 1, List.of(), Map.of(), null,
                payment(sagaId).createdAt(), NOW, null, null, true, null, Map.of(), null);
        AtomicInteger retries = new AtomicInteger();
        RetryStrategy retry = RetryStrategy.retry().maxAttempts(2).onBeforeRetry(failure -> {
            retries.incrementAndGet();
            client.getDatabase(database).getCollection(COLLECTION).deleteOne(Filters.eq("_id", sagaId));
            assertThat(envelopes.compareAndSave(sagaId, sameCreationTime, 0)).isTrue();
        });
        var store = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class, null, retry);

        // When
        try (FailPoint failure = FailPoint.failing(client, "findAndModify", 1, WRITE_CONFLICT, "TransientTransactionError")) {
            store.delete(sagaId);
        }

        // Then
        assertAll(
                () -> assertThat(retries.get()).isEqualTo(1),
                () -> assertThat(transactionalDeletes.get()).as("instance deletes sent, including the retry").isEqualTo(2),
                () -> assertThat(envelopes.find(sagaId)).as("the instance created before the retry")
                        .hasValueSatisfying(instance -> assertThat(instance.state()).isEqualTo(new Payment(99L)))
        );
    }

    @Test
    void a_delete_that_selected_no_instance_keeps_an_instance_created_before_its_write() {
        String sagaId = "order-10";
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        AtomicInteger readsBeforeWrite = new AtomicInteger();
        var store = deletingAfter(() -> {
            readsBeforeWrite.set(finds.get());
            assertThat(envelopes.compareAndSave(sagaId, newPayment(sagaId), 0)).isTrue();
        });
        finds.set(0);

        store.delete(sagaId);

        assertThat(deletes.get()).as("a delete command is still sent").isEqualTo(1);
        assertThat(envelopes.find(sagaId)).as("the instance created before the write").isPresent();
        assertThat(readsBeforeWrite.get()).as("the read before the delete command").isEqualTo(1);
    }

    @Test
    void a_save_between_selection_and_removal_still_leaves_the_instance_deleted() {
        String sagaId = "order-11";
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        assertThat(envelopes.compareAndSave(sagaId, payment(sagaId), 0)).isTrue();
        var store = deletingAfter(() -> assertThat(envelopes.compareAndSave(sagaId, replacementPayment(sagaId), 1)).isTrue());

        store.delete(sagaId);

        assertThat(transactionalDeletes.get()).isEqualTo(1);
        assertThat(envelopes.find(sagaId)).as("the selected instance after a save").isEmpty();
    }

    // Saves an instance and removes its instance id, so the document is stored as 0.34.0 wrote it
    private void saveAsFrom0_34(SagaEnvelope<Payment> instance) {
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        assertThat(envelopes.compareAndSave(instance.sagaId(), instance, 0)).isTrue();
        client.getDatabase(database).getCollection(COLLECTION).updateOne(Filters.eq("_id", instance.sagaId()), Updates.unset("instanceId"));
    }

    @Test
    void a_delete_that_read_a_0_34_0_document_still_deletes_it_after_a_replacement() {
        // Given
        String sagaId = "order-13";
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        saveAsFrom0_34(payment(sagaId));
        var store = deletingAfter(() -> assertThat(envelopes.compareAndSave(sagaId, replacementPayment(sagaId), 1)).isTrue());

        // When
        store.delete(sagaId);

        // Then
        assertThat(envelopes.find(sagaId)).as("the selected instance after a replacement").isEmpty();
    }

    @Test
    void a_delete_that_read_a_0_34_0_document_keeps_an_instance_inserted_since_with_the_same_creation_time() {
        // Given
        String sagaId = "order-14";
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        saveAsFrom0_34(payment(sagaId));
        var sameCreationTime = new SagaEnvelope<>(sagaId, new Payment(99L), SagaStatus.ACTIVE, 1, List.of(), Map.of(), null,
                payment(sagaId).createdAt(), NOW, null, null, true, null, Map.of(), null);
        var store = deletingAfter(() -> {
            client.getDatabase(database).getCollection(COLLECTION).deleteOne(Filters.eq("_id", sagaId));
            assertThat(envelopes.compareAndSave(sagaId, sameCreationTime, 0)).isTrue();
        });

        // When
        store.delete(sagaId);

        // Then
        assertThat(envelopes.find(sagaId)).as("the instance inserted after the read")
                .hasValueSatisfying(instance -> assertThat(instance.state()).isEqualTo(new Payment(99L)));
    }

    @Test
    void a_delete_that_read_a_replaced_0_34_0_document_keeps_a_later_replaced_one_with_another_creation_time() {
        // Given
        String sagaId = "order-15";
        var envelopes = SagaEnvelopes.of(new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class), null);
        saveAsFrom0_34(payment(sagaId));
        assertThat(envelopes.compareAndSave(sagaId, replacementPayment(sagaId), 1)).isTrue();
        var later = new SagaEnvelope<>(sagaId, new Payment(7L), SagaStatus.ACTIVE, 1, List.of(), Map.of(), null,
                NOW, NOW, null, null, true, null, Map.of(), null);
        var laterReplaced = new SagaEnvelope<>(sagaId, new Payment(8L), SagaStatus.ACTIVE, 2, List.of(), Map.of(), null,
                NOW, NOW, null, null, true, null, Map.of(), null);
        var store = deletingAfter(() -> {
            client.getDatabase(database).getCollection(COLLECTION).deleteOne(Filters.eq("_id", sagaId));
            saveAsFrom0_34(later);
            assertThat(envelopes.compareAndSave(sagaId, laterReplaced, 1)).isTrue();
        });

        // When
        store.delete(sagaId);

        // Then
        assertThat(envelopes.find(sagaId)).as("the instance created after the read")
                .hasValueSatisfying(instance -> assertThat(instance.state()).isEqualTo(new Payment(8L)));
    }

    // Runs beforeWrite once, just before the next command that removes an instance is sent, so after the reads of the delete
    private SpringMongoSagaStateStore<Payment> deletingAfter(Runnable beforeWrite) {
        SpringMongoSagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class, null, RetryStrategy.none());
        beforeRemoval.set(beforeWrite);
        return store;
    }

    // Another thread, so a write made here does not join the transaction the delete runs in
    private void runBeforeRemoval() {
        Runnable beforeWrite = beforeRemoval.getAndSet(null);
        if (beforeWrite != null) {
            try {
                CompletableFuture.runAsync(beforeWrite).get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                // The driver swallows what a command listener throws, so close() checks this
                beforeRemovalFailure.set(e);
            }
        }
    }

    @Test
    void a_transient_failure_creating_the_indexes_at_construction_is_retried_and_the_store_is_still_usable() {
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(failing("getCollection", 1), COLLECTION, Payment.class);

        assertThat(SagaEnvelopes.of(store, null).compareAndSave("order-6", payment("order-6"), 0)).isTrue();
    }

    @Test
    void an_outage_that_never_clears_stops_after_the_shipped_number_of_attempts_instead_of_calling_mongodb_forever() {
        // The shipped policy with its backoff swapped for a fast one, so this exercises the attempt limit the store
        // actually ships rather than a limit the test invented. The limit is what keeps a sustained outage from
        // retrying without end, since this store has no shutdown flag to stop one.
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class, null,
                SpringMongoSagaStateStore.defaultRetryStrategy().backoff(Backoff.fixed(1)));
        finds.set(0);

        Throwable thrown;
        try (FailPoint outage = FailPoint.failing(client, "find", Integer.MAX_VALUE, HOST_UNREACHABLE)) {
            thrown = catchThrowable(() -> SagaEnvelopes.of(store, null).find("order-8"));
        }

        assertAll(
                () -> assertThat(finds.get())
                        .as("the shipped default must give up after exactly %s attempts, so an outage that never clears cannot retry without end", SpringMongoSagaStateStore.DEFAULT_MAX_ATTEMPTS)
                        .isEqualTo(SpringMongoSagaStateStore.DEFAULT_MAX_ATTEMPTS),
                () -> assertThat(thrown)
                        .as("the failure that exhausted the attempts must reach the caller rather than being swallowed")
                        .isInstanceOf(DataAccessResourceFailureException.class)
        );
    }

    @Test
    void the_constructor_that_accepts_a_retry_strategy_is_honoured_and_a_transient_failure_reaches_the_caller() {
        SagaStateStore<Payment> store = new SpringMongoSagaStateStore<>(healthy(), COLLECTION, Payment.class, null, RetryStrategy.none());
        finds.set(0);

        Throwable thrown;
        try (FailPoint failure = FailPoint.failing(client, "find", 1, HOST_UNREACHABLE)) {
            thrown = catchThrowable(() -> SagaEnvelopes.of(store, null).find("order-7"));
        }

        assertAll(
                () -> assertThat(thrown).isInstanceOf(DataAccessResourceFailureException.class),
                () -> assertThat(finds.get()).as("find commands, with no retry").isEqualTo(1)
        );
    }
}
