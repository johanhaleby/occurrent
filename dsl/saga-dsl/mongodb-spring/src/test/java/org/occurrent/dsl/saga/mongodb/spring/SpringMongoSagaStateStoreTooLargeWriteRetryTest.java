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

import com.mongodb.ConnectionString;
import com.mongodb.MongoServerException;
import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteError;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Updates;
import org.bson.BsonDocument;
import org.bson.BsonMaximumSizeExceededException;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.saga.SagaEnvelope;
import org.occurrent.dsl.saga.SagaFailure;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import org.occurrent.retry.Backoff;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.CollectionCallback;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Docker-based. A write MongoDB refuses as larger than 16 MiB is as large on every attempt, so the store hands it to the
 * caller after one attempt, whatever its retry strategy retries. The attempts are counted as the calls of the
 * {@link FlakyMongoTemplate} that reach {@code execute}, which every write goes through, and a control shows that a
 * transient failure of the same write is counted twice, so the count tells a retry from none. The driver refuses to
 * insert a document over the limit before it sends it, the server refuses an update whose statement is small but whose
 * resulting document would go over it, and it refuses a replacement of a stored instance that holds a string of 16 MiB
 * or more.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class SpringMongoSagaStateStoreTooLargeWriteRetryTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final String COLLECTION = "saga-too-large-write-retry";
    private static final int MAX_DOCUMENT_SIZE = 16 * 1024 * 1024;
    // The instanceId element of a document, a type byte, the name with its terminator and the ObjectId
    private static final int INSTANCE_ID_FIELD_SIZE = 1 + "instanceId".length() + 1 + 12;
    private static final int RETRIES_THE_STRATEGY_WOULD_MAKE = 5;
    // The server's refusal of an update whose resulting document is over 16 MiB
    private static final int UPDATE_RESULT_TOO_LARGE = 17419;
    // The server's refusal of a replacement holding a string of 16 MiB or more, RCString too large
    private static final int STRING_TOO_LARGE = 16493;
    // What MongoDB 8.3 and later answers instead of 17419, BSONObjectTooLarge
    private static final int BSON_OBJECT_TOO_LARGE = 10334;
    // Any other server refusal, which the strategy retries
    private static final int SOME_OTHER_SERVER_ERROR = 9999;

    /**
     * Answers every write with a write error of the code set, as a {@link MongoWriteException} thrown inside the callback of
     * {@code execute}, so Spring translates it the way it translates the server's own reply. The test container runs
     * MongoDB 8.0, which never answers 10334, so this is how an 8.3 server's answer reaches the store.
     */
    private static final class ServerRefusingMongoTemplate extends MongoTemplate {
        private final AtomicInteger calls = new AtomicInteger();
        private volatile int refusingWithCode = -1;

        ServerRefusingMongoTemplate(MongoClient client, String database) {
            super(client, database);
        }

        void refuseWith(int code) {
            refusingWithCode = code;
        }

        int calls() {
            return calls.get();
        }

        @Override
        public <T> T execute(String collectionName, CollectionCallback<T> callback) {
            calls.incrementAndGet();
            int code = refusingWithCode;
            if (code < 0) {
                return super.execute(collectionName, callback);
            }
            return super.execute(collectionName, collection -> {
                throw new MongoWriteException(new WriteError(code, "write refused with code " + code, new BsonDocument()), new ServerAddress(), Set.of());
            });
        }
    }

    private MongoClient client;
    private String database;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("saga-too-large-retry-" + UUID.randomUUID().toString().substring(0, 8)));
        client = MongoClients.create(connectionString);
        database = requireNonNull(connectionString.getDatabase());
    }

    @AfterEach
    void close() {
        client.close();
    }

    private FlakyMongoTemplate counting(int transientFailures) {
        return new FlakyMongoTemplate(client, database, "execute", transientFailures);
    }

    // A store whose strategy would retry any failure up to the number of attempts above, quickly
    private static SpringMongoSagaStateStore<String> store(MongoTemplate template) {
        return new SpringMongoSagaStateStore<>(template, COLLECTION, String.class, null,
                org.occurrent.retry.RetryStrategy.fixed(1).maxAttempts(RETRIES_THE_STRATEGY_WOULD_MAKE).backoff(Backoff.fixed(1)));
    }

    private static SagaEnvelope<String> instance(String sagaId, String state, long version, SagaFailure failure) {
        return new SagaEnvelope<>(sagaId, state, SagaStatus.ACTIVE, version, List.of(), Map.of(), null, NOW, NOW, null, null, true, failure, Map.of(), null);
    }

    private static SagaEnvelope<String> instance(String sagaId, String state, long version) {
        return instance(sagaId, state, version, null);
    }

    private int storedSize(String sagaId) {
        return requireNonNull(client.getDatabase(database).getCollection(COLLECTION)
                .aggregate(List.of(Aggregates.match(new Document("_id", sagaId)), Aggregates.project(Projections.computed("size", new Document("$bsonSize", "$$ROOT")))))
                .first()).getInteger("size");
    }

    // Saves an instance of the given stored size, which takes one call to measure the size of an instance with no state
    private void saveInstanceOfSize(SpringMongoSagaStateStore<String> store, String sagaId, int size) {
        SagaEnvelopes<String> envelopes = SagaEnvelopes.of(store, null);
        assertThat(envelopes.compareAndSave(sagaId, instance(sagaId, "", 1), 0)).isTrue();
        int empty = storedSize(sagaId);
        assertThat(envelopes.compareAndSave(sagaId, instance(sagaId, "x".repeat(size - empty), 2), 1)).isTrue();
        assertThat(storedSize(sagaId)).as("control: the instance is stored at the size asked for").isEqualTo(size);
    }

    private static MongoServerException serverFailure(Throwable thrown) {
        for (Throwable cause = thrown; cause != null; cause = cause.getCause()) {
            if (cause instanceof MongoServerException serverException) {
                return serverException;
            }
        }
        return null;
    }

    // Saves an instance with an empty state and removes its instance id, as 0.34.0 wrote it, then answers the next
    // version of it, whose document without an instance id takes the given size
    private SagaEnvelope<String> replacementOfSizeForADocumentFrom0_34(SpringMongoSagaStateStore<String> store, String sagaId, int size) {
        assertThat(SagaEnvelopes.of(store, null).compareAndSave(sagaId, instance(sagaId, "", 1), 0)).isTrue();
        client.getDatabase(database).getCollection(COLLECTION).updateOne(Filters.eq("_id", sagaId), Updates.unset("instanceId"));
        int empty = storedSize(sagaId);
        return instance(sagaId, "x".repeat(size - empty), 2);
    }

    private boolean hasAnInstanceId(String sagaId) {
        return requireNonNull(client.getDatabase(database).getCollection(COLLECTION)
                .find(Filters.eq("_id", sagaId)).projection(Projections.include("instanceId")).first()).containsKey("instanceId");
    }

    @Test
    void a_replacement_of_a_0_34_0_document_that_takes_exactly_16_MiB_without_an_instance_id_fits_and_is_stored_without_one() {
        a_replacement_of_a_0_34_0_document_of_the_size_fits_and_is_stored_without_an_instance_id(MAX_DOCUMENT_SIZE);
    }

    @Test
    void a_replacement_of_a_0_34_0_document_that_would_take_more_than_16_MiB_only_with_an_instance_id_fits_and_is_stored_without_one() {
        a_replacement_of_a_0_34_0_document_of_the_size_fits_and_is_stored_without_an_instance_id(MAX_DOCUMENT_SIZE - INSTANCE_ID_FIELD_SIZE + 1);
    }

    private void a_replacement_of_a_0_34_0_document_of_the_size_fits_and_is_stored_without_an_instance_id(int size) {
        // Given
        SpringMongoSagaStateStore<String> store = store(counting(0));
        SagaEnvelopes<String> envelopes = SagaEnvelopes.of(store, null);
        SagaEnvelope<String> candidate = replacementOfSizeForADocumentFrom0_34(store, "legacy-full", size);
        AtomicBoolean saved = new AtomicBoolean();

        // When
        boolean fits = envelopes.fits(store, candidate);
        Throwable thrown = catchThrowable(() -> saved.set(envelopes.compareAndSave("legacy-full", candidate, 1)));

        // Then
        assertAll(
                () -> assertThat(fits).as("fits").isTrue(),
                () -> assertThat(thrown).as("the write").isNull(),
                () -> assertThat(saved).as("saved").isTrue(),
                () -> assertThat(storedSize("legacy-full")).as("stored size").isEqualTo(size),
                () -> assertThat(hasAnInstanceId("legacy-full")).as("the stored document has an instance id").isFalse()
        );
    }

    @Test
    void a_replacement_of_a_0_34_0_document_that_takes_more_than_16_MiB_without_an_instance_id_does_not_fit_and_is_refused() {
        // Given
        SpringMongoSagaStateStore<String> store = store(counting(0));
        SagaEnvelopes<String> envelopes = SagaEnvelopes.of(store, null);
        SagaEnvelope<String> candidate = replacementOfSizeForADocumentFrom0_34(store, "legacy-over", MAX_DOCUMENT_SIZE + 1);
        int before = storedSize("legacy-over");

        // When
        boolean fits = envelopes.fits(store, candidate);
        Throwable thrown = catchThrowable(() -> envelopes.compareAndSave("legacy-over", candidate, 1));

        // Then
        assertAll(
                () -> assertThat(thrown == null).as("the write is stored exactly when fits says so, fits=%s", fits).isEqualTo(fits),
                () -> assertThat(fits).isFalse(),
                () -> assertThat(serverFailure(thrown)).as("the server refused it").isNotNull()
                        .extracting(MongoServerException::getCode).isIn(UPDATE_RESULT_TOO_LARGE, BSON_OBJECT_TOO_LARGE),
                () -> assertThat(storedSize("legacy-over")).as("the stored document is as it was").isEqualTo(before)
        );
    }

    @Test
    void a_replacement_that_fits_only_without_an_instance_id_is_a_conflict_when_the_0_34_0_document_was_replaced_by_a_new_instance() {
        // Given
        SpringMongoSagaStateStore<String> store = store(counting(0));
        SagaEnvelopes<String> envelopes = SagaEnvelopes.of(store, null);
        SagaEnvelope<String> candidate = replacementOfSizeForADocumentFrom0_34(store, "recreated", MAX_DOCUMENT_SIZE - INSTANCE_ID_FIELD_SIZE + 1);
        boolean fits = envelopes.fits(store, candidate);
        client.getDatabase(database).getCollection(COLLECTION).deleteOne(Filters.eq("_id", "recreated"));
        assertThat(envelopes.compareAndSave("recreated", instance("recreated", "new", 1), 0)).isTrue();
        Document recreated = client.getDatabase(database).getCollection(COLLECTION).find(Filters.eq("_id", "recreated")).first();
        AtomicBoolean saved = new AtomicBoolean();

        // When
        Throwable thrown = catchThrowable(() -> saved.set(envelopes.compareAndSave("recreated", candidate, 1)));

        // Then
        assertAll(
                () -> assertThat(fits).as("fits, asked before the document was replaced").isTrue(),
                () -> assertThat(thrown).as("the write").isNull(),
                () -> assertThat(saved).as("saved").isFalse(),
                () -> assertThat(hasAnInstanceId("recreated")).as("the recreated instance has an instance id").isTrue(),
                () -> assertThat(client.getDatabase(database).getCollection(COLLECTION).find(Filters.eq("_id", "recreated")).first())
                        .as("the recreated instance is as it was").isEqualTo(recreated)
        );
    }

    @Test
    void a_replacement_of_a_document_with_an_instance_id_that_takes_more_than_16_MiB_only_with_it_does_not_fit_and_is_a_lost_compare_and_set() {
        // Given
        SpringMongoSagaStateStore<String> store = store(counting(0));
        SagaEnvelopes<String> envelopes = SagaEnvelopes.of(store, null);
        assertThat(envelopes.compareAndSave("current-over", instance("current-over", "", 1), 0)).isTrue();
        int before = storedSize("current-over");
        // One byte over with the instance id, and so within 16 MiB without it
        SagaEnvelope<String> candidate = instance("current-over", "x".repeat(MAX_DOCUMENT_SIZE + 1 - before), 2);
        AtomicBoolean saved = new AtomicBoolean();

        // When
        boolean fits = envelopes.fits(store, candidate);
        Throwable thrown = catchThrowable(() -> saved.set(envelopes.compareAndSave("current-over", candidate, 1)));

        // Then
        assertAll(
                () -> assertThat(fits).as("fits").isFalse(),
                () -> assertThat(thrown).as("the write").isNull(),
                () -> assertThat(saved).as("saved").isFalse(),
                () -> assertThat(storedSize("current-over")).as("the stored document is as it was").isEqualTo(before),
                () -> assertThat(hasAnInstanceId("current-over")).as("the stored document has an instance id").isTrue()
        );
    }

    @Test
    void a_new_instance_that_takes_more_than_16_MiB_only_with_the_instance_id_an_insert_writes_does_not_fit_and_is_refused() {
        // Given
        SpringMongoSagaStateStore<String> store = store(counting(0));
        SagaEnvelopes<String> envelopes = SagaEnvelopes.of(store, null);
        SagaEnvelope<String> sized = replacementOfSizeForADocumentFrom0_34(store, "new-over", MAX_DOCUMENT_SIZE - INSTANCE_ID_FIELD_SIZE + 1);
        client.getDatabase(database).getCollection(COLLECTION).deleteOne(Filters.eq("_id", "new-over"));
        SagaEnvelope<String> candidate = instance("new-over", sized.state(), 1);

        // When
        boolean fits = envelopes.fits(store, candidate);
        Throwable thrown = catchThrowable(() -> envelopes.compareAndSave("new-over", candidate, 0));

        // Then
        assertAll(
                () -> assertThat(fits).as("fits").isFalse(),
                () -> assertThat(thrown).as("the insert").isInstanceOf(BsonMaximumSizeExceededException.class),
                () -> assertThat(client.getDatabase(database).getCollection(COLLECTION).countDocuments(Filters.eq("_id", "new-over"))).as("stored documents").isZero()
        );
    }

    @Test
    void control_a_transient_failure_of_a_write_is_retried_and_counted_as_a_second_attempt() {
        FlakyMongoTemplate template = counting(1);
        SpringMongoSagaStateStore<String> store = store(template);
        int before = template.calls();

        boolean saved = SagaEnvelopes.of(store, null).compareAndSave("small", instance("small", "x", 1), 0);

        assertAll(
                () -> assertThat(saved).isTrue(),
                () -> assertThat(template.calls() - before).as("the failed attempt and its retry").isEqualTo(2)
        );
    }

    @Test
    void an_insert_over_16_MiB_is_refused_by_the_driver_after_one_attempt_though_the_strategy_would_retry() {
        FlakyMongoTemplate template = counting(0);
        SpringMongoSagaStateStore<String> store = store(template);
        int before = template.calls();

        Throwable thrown = catchThrowable(() -> SagaEnvelopes.of(store, null).compareAndSave("big", instance("big", "x".repeat(MAX_DOCUMENT_SIZE + 1024), 1), 0));

        assertAll(
                () -> assertThat(thrown).isInstanceOf(BsonMaximumSizeExceededException.class),
                () -> assertThat(template.calls() - before).as("one attempt, never retried").isEqualTo(1)
        );
    }

    @Test
    void a_replacement_that_leaves_the_stored_document_over_16_MiB_is_refused_by_the_server_after_one_attempt_though_the_strategy_would_retry() {
        FlakyMongoTemplate template = counting(0);
        SpringMongoSagaStateStore<String> store = store(template);
        SagaEnvelopes.of(store, null).compareAndSave("big-replaced", instance("big-replaced", "x", 1), 0);
        int before = template.calls();

        Throwable thrown = catchThrowable(() -> SagaEnvelopes.of(store, null).compareAndSave("big-replaced", instance("big-replaced", "x".repeat(MAX_DOCUMENT_SIZE + 1024), 2), 1));

        assertAll(
                () -> assertThat(serverFailure(thrown)).as("the server refused it").isNotNull(),
                () -> assertThat(serverFailure(thrown).getCode()).isEqualTo(STRING_TOO_LARGE),
                () -> assertThat(template.calls() - before).as("one attempt, never retried").isEqualTo(1)
        );
    }

    @Test
    void control_a_write_the_server_refuses_with_another_code_is_retried_up_to_the_attempts_of_the_strategy() {
        ServerRefusingMongoTemplate template = new ServerRefusingMongoTemplate(client, database);
        SpringMongoSagaStateStore<String> store = store(template);
        SagaEnvelopes.of(store, null).compareAndSave("refused", instance("refused", "x", 1), 0);
        template.refuseWith(SOME_OTHER_SERVER_ERROR);
        int before = template.calls();

        Throwable thrown = catchThrowable(() -> SagaEnvelopes.of(store, null).compareAndSave("refused", instance("refused", "xx", 2), 1));

        assertAll(
                () -> assertThat(serverFailure(thrown)).as("the refusal reached the caller").isNotNull(),
                () -> assertThat(serverFailure(thrown).getCode()).isEqualTo(SOME_OTHER_SERVER_ERROR),
                () -> assertThat(template.calls() - before).as("every attempt the strategy allows").isEqualTo(RETRIES_THE_STRATEGY_WOULD_MAKE)
        );
    }

    @Test
    void a_write_the_server_refuses_with_the_code_of_MongoDB_8_3_and_later_for_a_document_over_16_MiB_is_thrown_after_one_attempt_though_the_strategy_would_retry() {
        ServerRefusingMongoTemplate template = new ServerRefusingMongoTemplate(client, database);
        SpringMongoSagaStateStore<String> store = store(template);
        SagaEnvelopes.of(store, null).compareAndSave("too-large", instance("too-large", "x", 1), 0);
        template.refuseWith(BSON_OBJECT_TOO_LARGE);
        int before = template.calls();

        Throwable thrown = catchThrowable(() -> SagaEnvelopes.of(store, null).compareAndSave("too-large", instance("too-large", "xx", 2), 1));

        assertAll(
                () -> assertThat(serverFailure(thrown)).as("the refusal reached the caller").isNotNull(),
                () -> assertThat(serverFailure(thrown).getCode()).isEqualTo(BSON_OBJECT_TOO_LARGE),
                () -> assertThat(template.calls() - before).as("one attempt, never retried").isEqualTo(1)
        );
    }

    @Test
    void an_update_that_leaves_the_stored_document_over_16_MiB_is_refused_by_the_server_after_one_attempt_though_the_strategy_would_retry() {
        FlakyMongoTemplate template = counting(0);
        SpringMongoSagaStateStore<String> store = store(template);
        saveInstanceOfSize(store, "nearly-full", MAX_DOCUMENT_SIZE - 40);
        SagaFailure failure = new SagaFailure("orders@2", 2L, NOW, IllegalStateException.class.getName(), "m".repeat(500), null, null);
        SagaEnvelope<String> withFailure = instance("nearly-full", "", 3, failure);
        int before = template.calls();

        Throwable thrown = catchThrowable(() -> SagaEnvelopes.of(store, null).compareAndSaveWithoutState("nearly-full", withFailure, 2));

        MongoServerException server = serverFailure(thrown);
        assertAll(
                () -> assertThat(thrown).isNotNull(),
                () -> assertThat(server).as("the server refused it").isNotNull(),
                () -> assertThat(server.getCode()).isEqualTo(UPDATE_RESULT_TOO_LARGE),
                () -> assertThat(template.calls() - before).as("one attempt, never retried").isEqualTo(1),
                () -> assertThat(storedSize("nearly-full")).as("the stored document is as it was").isEqualTo(MAX_DOCUMENT_SIZE - 40)
        );
    }
}
