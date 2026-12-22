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
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.Updates;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonReader;
import org.bson.BsonWriter;
import org.bson.Document;
import org.bson.codecs.Codec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistries;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.saga.SagaEnvelope;
import org.occurrent.dsl.saga.SagaFailure;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.dsl.saga.SkippedInput;
import org.occurrent.dsl.saga.codec.EncodedSaga;
import org.occurrent.dsl.saga.codec.StoredSaga;
import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Docker-based. A replacement measures the instance it writes against the 16 MiB limit, and far below that limit it must
 * not encode the instance again for it.
 */
@Testcontainers
@DisplayName("SpringMongoSagaStateStoreReplacementSizing")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class SpringMongoSagaStateStoreReplacementSizingTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final String COLLECTION = "saga-replacement-sizing";
    private static final int MAX_DOCUMENT_SIZE = 16 * 1024 * 1024;
    // The instanceId element of a document, a type byte, the name with its terminator and the ObjectId
    private static final int INSTANCE_ID_FIELD_SIZE = 1 + "instanceId".length() + 1 + 12;

    // A state that counts each time the saga document holding it is encoded, whichever way the encode is asked for
    private record CountedState(String value) {
    }

    private static final class CountingCodec implements Codec<CountedState> {
        private final AtomicInteger encodes = new AtomicInteger();

        @Override
        public void encode(BsonWriter writer, CountedState state, EncoderContext context) {
            encodes.incrementAndGet();
            writer.writeString(state.value());
        }

        @Override
        public CountedState decode(BsonReader reader, DecoderContext context) {
            return new CountedState(reader.readString());
        }

        @Override
        public Class<CountedState> getEncoderClass() {
            return CountedState.class;
        }
    }

    private final CountingCodec codec = new CountingCodec();
    private MongoClient client;
    private String database;
    private SpringMongoSagaStateStore<String> store;
    private SagaEnvelopes<String> envelopes;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("saga-sizing-" + UUID.randomUUID().toString().substring(0, 8)));
        client = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(connectionString)
                .codecRegistry(CodecRegistries.fromRegistries(CodecRegistries.fromCodecs(codec), MongoClientSettings.getDefaultCodecRegistry()))
                .build());
        database = requireNonNull(connectionString.getDatabase());
        store = new SpringMongoSagaStateStore<>(new MongoTemplate(client, database), COLLECTION, String.class);
        envelopes = SagaEnvelopes.of(store, null);
    }

    @AfterEach
    void close() {
        client.close();
    }

    @Test
    void a_save_that_follows_fits_encodes_a_small_saga_only_to_write_it() {
        // Given
        assertThat(envelopes.compareAndSave("small", instance("small", "first", 1), 0)).isTrue();
        StoredSaga replacement = counted(instance("small", "second", 2), 1);
        assertThat(store.fits(replacement)).isTrue();
        int before = codec.encodes.get();

        // When
        boolean saved = store.compareAndSave(replacement, 1);

        // Then
        assertAll(
                () -> assertThat(saved).isTrue(),
                () -> assertThat(codec.encodes.get() - before).as("encodes of the saga by the save, the write's own").isEqualTo(1)
        );
    }

    @Test
    void a_replayed_save_that_follows_fits_of_an_equal_saga_encodes_it_only_to_write_it() {
        // Given
        var input = new SkippedInput(0, "replayed@2", CloudEventBuilder.v1().withId("replayed@2").withSource(URI.create("urn:test")).withType("test").build());
        assertThat(envelopes.compareAndSave("replayed", quarantined("replayed", 1), 0)).isTrue();
        assertThat(envelopes.compareAndSaveSkipped(store, quarantined("replayed", 2), 1, "q-sizing", input)).isTrue();
        assertThat(store.fits(counted(quarantined("replayed", 3), 2))).isTrue();
        StoredSaga replacement = counted(quarantined("replayed", 3), 2);
        int before = codec.encodes.get();

        // When
        boolean saved = store.compareAndSaveReplayed(replacement, 2, "q-sizing", input);

        // Then
        assertAll(
                () -> assertThat(saved).isTrue(),
                () -> assertThat(codec.encodes.get() - before).as("encodes of the saga by the save, the write's own").isEqualTo(1)
        );
    }

    @Test
    void a_save_that_fits_did_not_measure_encodes_a_small_saga_at_most_once_besides_writing_it() {
        // Given
        assertThat(envelopes.compareAndSave("unmeasured", instance("unmeasured", "first", 1), 0)).isTrue();
        StoredSaga replacement = counted(instance("unmeasured", "second", 2), 1);
        int before = codec.encodes.get();

        // When
        boolean saved = store.compareAndSave(replacement, 1);

        // Then
        assertAll(
                () -> assertThat(saved).isTrue(),
                () -> assertThat(codec.encodes.get() - before).as("the write and at most one measurement").isBetween(1, 2)
        );
    }

    // The exact check starts where the size with an instance id plus 3 bytes per char of the saga id passes 16 MiB. The id
    // is made of 3 byte chars, so the statements are as large as that bound allows them to be
    @Test
    void a_replacement_of_a_document_with_an_instance_id_just_below_where_the_exact_check_starts_is_saved() {
        a_replacement_next_to_where_the_exact_check_starts_is_saved(true, 0);
    }

    @Test
    void a_replacement_of_a_document_with_an_instance_id_just_above_where_the_exact_check_starts_is_saved() {
        a_replacement_next_to_where_the_exact_check_starts_is_saved(true, 1);
    }

    @Test
    void a_replacement_of_a_0_34_0_document_just_below_where_the_exact_check_starts_is_saved_without_an_instance_id() {
        a_replacement_next_to_where_the_exact_check_starts_is_saved(false, 0);
    }

    @Test
    void a_replacement_of_a_0_34_0_document_just_above_where_the_exact_check_starts_is_saved_without_an_instance_id() {
        a_replacement_next_to_where_the_exact_check_starts_is_saved(false, 1);
    }

    private void a_replacement_next_to_where_the_exact_check_starts_is_saved(boolean storedWithInstanceId, int bytesOver) {
        // Given
        String sagaId = "€".repeat(500);
        assertThat(envelopes.compareAndSave(sagaId, instance(sagaId, "", 1), 0)).isTrue();
        if (!storedWithInstanceId) {
            removeInstanceId(sagaId);
        }
        int sizeWithInstanceId = MAX_DOCUMENT_SIZE - 3 * sagaId.length() + bytesOver;
        int storedSize = sizeWithInstanceId - (storedWithInstanceId ? 0 : INSTANCE_ID_FIELD_SIZE);
        SagaEnvelope<String> replacement = instance(sagaId, "x".repeat(storedSize - storedSize(sagaId)), 2);

        // When
        boolean saved = envelopes.compareAndSave(sagaId, replacement, 1);

        // Then
        assertAll(
                () -> assertThat(saved).isTrue(),
                () -> assertThat(storedSize(sagaId)).isEqualTo(storedSize),
                () -> assertThat(stored(sagaId).containsKey("instanceId")).isEqualTo(storedWithInstanceId)
        );
    }

    @Test
    void the_size_fits_measured_for_one_saga_is_not_used_to_save_another_that_is_near_16_MiB() {
        // Given a 0.34.0 document, a replacement that fits only without an instance id, and a new instance in its place
        assertThat(envelopes.compareAndSave("swapped", instance("swapped", "", 1), 0)).isTrue();
        removeInstanceId("swapped");
        SagaEnvelope<String> large = instance("swapped", "x".repeat(MAX_DOCUMENT_SIZE - INSTANCE_ID_FIELD_SIZE + 1 - storedSize("swapped")), 2);
        client.getDatabase(database).getCollection(COLLECTION).deleteOne(Filters.eq("_id", "swapped"));
        assertThat(envelopes.compareAndSave("swapped", instance("swapped", "new", 1), 0)).isTrue();
        Document recreated = stored("swapped");
        assertThat(envelopes.fits(store, instance("swapped", "small", 2))).isTrue();
        AtomicBoolean saved = new AtomicBoolean();

        // When
        Throwable thrown = catchThrowable(() -> saved.set(envelopes.compareAndSave("swapped", large, 1)));

        // Then
        assertAll(
                () -> assertThat(thrown).as("the write").isNull(),
                () -> assertThat(saved).as("saved").isFalse(),
                () -> assertThat(stored("swapped")).as("the recreated instance is as it was").isEqualTo(recreated)
        );
    }

    private StoredSaga counted(SagaEnvelope<String> envelope, long expectedVersion) {
        StoredSaga encoded = envelopes.encode(envelope.sagaId(), envelope, expectedVersion);
        Map<String, Object> fields = new LinkedHashMap<>(encoded.encoded().fields());
        fields.put("state", new CountedState(envelope.state()));
        return new StoredSaga(encoded.sagaId(), encoded.version(), new EncodedSaga(fields), encoded.index());
    }

    private Document stored(String sagaId) {
        return requireNonNull(client.getDatabase(database).getCollection(COLLECTION).find(Filters.eq("_id", sagaId)).first());
    }

    private int storedSize(String sagaId) {
        return requireNonNull(client.getDatabase(database).getCollection(COLLECTION)
                .aggregate(List.of(Aggregates.match(new Document("_id", sagaId)), Aggregates.project(Projections.computed("size", new Document("$bsonSize", "$$ROOT")))))
                .first()).getInteger("size");
    }

    private void removeInstanceId(String sagaId) {
        client.getDatabase(database).getCollection(COLLECTION).updateOne(Filters.eq("_id", sagaId), Updates.unset("instanceId"));
    }

    private static SagaEnvelope<String> instance(String sagaId, String state, long version) {
        return new SagaEnvelope<>(sagaId, state, SagaStatus.ACTIVE, version, List.of(), Map.of(), null, NOW, NOW, null, null, true, null, Map.of(), null);
    }

    private static SagaEnvelope<String> quarantined(String sagaId, long version) {
        return new SagaEnvelope<>(sagaId, "kept", SagaStatus.QUARANTINED, version, List.of(), Map.of(), null, NOW, NOW, null, null, true,
                new SagaFailure(sagaId + "@1", 1L, NOW, IllegalStateException.class.getName(), "boom", null, "q-sizing"), Map.of(), 0L);
    }
}
