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
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.saga.SagaEnvelope;
import org.occurrent.dsl.saga.SagaEnvelope.StreamMarks;
import org.occurrent.dsl.saga.SagaEnvelope.TypeMark;
import org.occurrent.dsl.saga.SagaFailure;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.BasicQuery;
import org.springframework.data.mongodb.core.query.Query;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * Docker-based. Since 0.35.0 a saga stores, next to the highest version it has folded per stream, which versions it has
 * folded per stream and cloud event type, as {@code streamMarks}. A stream id and a cloud event type are free text and
 * can hold dots, so they are stored as values rather than as field names. A document written before 0.35.0 has no
 * {@code streamMarks} and has to keep loading.
 */
@Testcontainers
@DisplayName("SpringMongoSagaStateStore stream marks")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class SpringMongoSagaStateStoreStreamMarksTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static final String COLLECTION = "saga-stream-marks";
    private static final String SAGA_ID = "order-1";
    private static final String STREAM_ID = "orders.2026.order-1";
    private static final String PLACED_TYPE = "com.example.orders.OrderPlaced";
    private static final String PAID_TYPE = "com.example.orders.Payment$Reserved";
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final Map<String, StreamMarks> MARKS = Map.of(
            STREAM_ID, new StreamMarks(3, Map.of(
                    PLACED_TYPE, new TypeMark(12, List.of(9L, 10L, 11L), 8),
                    PAID_TYPE, new TypeMark(5, List.of(), 1)), Map.of(), List.of(), Map.of(), 4L),
            "other", new StreamMarks(Long.MIN_VALUE, Map.of(PLACED_TYPE, new TypeMark(1, List.of(), Long.MIN_VALUE))));
    // Stream "other" is what the failure of a first event inserts, a stream with a floor of nothing seen, no type marks and a pending version.
    private static final Map<String, StreamMarks> PENDING_MARKS = Map.of(
            STREAM_ID, new StreamMarks(3, Map.of(
                    PLACED_TYPE, new TypeMark(12, List.of(9L, 10L, 11L), 8),
                    PAID_TYPE, new TypeMark(5, List.of(), 1)),
                    Map.of(PLACED_TYPE, List.of(4L, 6L), PAID_TYPE, List.of(2L))),
            "other", new StreamMarks(Long.MIN_VALUE, Map.of(), Map.of(PLACED_TYPE, List.of(1L))));
    // Versions that failed before the event type was listed with them, next to versions that are pending and so have a type.
    private static final Map<String, StreamMarks> LEGACY_FAILED_MARKS = Map.of(
            STREAM_ID, new StreamMarks(3, Map.of(
                    PLACED_TYPE, new TypeMark(12, List.of(9L, 10L, 11L), 8)),
                    Map.of(PLACED_TYPE, List.of(4L)), List.of(5L, 7L)),
            "other", new StreamMarks(Long.MIN_VALUE, Map.of(), Map.of(), List.of(2L)));

    private MongoOperations mongoOperations;
    private SagaStateStore<String> stateStore;

    @BeforeEach
    void createInstances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("saga-marks-" + UUID.randomUUID()));
        mongoOperations = new MongoTemplate(MongoClients.create(connectionString), requireNonNull(connectionString.getDatabase()));
        stateStore = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, String.class);
    }

    private static SagaEnvelope<String> instanceWith(Map<String, StreamMarks> marks, long version) {
        return new SagaEnvelope<>(SAGA_ID, "awaiting-payment", SagaStatus.ACTIVE, version, List.of(), Map.of(STREAM_ID, 12L, "other", 1L), null,
                NOW, NOW, null, null, true, null, marks, null);
    }

    private void save(SagaEnvelope<String> envelope, long expectedVersion) {
        assertThat(SagaEnvelopes.of(stateStore, null).compareAndSave(SAGA_ID, envelope, expectedVersion)).isTrue();
    }

    private Document rawDocument() {
        return requireNonNull(mongoOperations.findOne(Query.query(where("_id").is(SAGA_ID)), Document.class, COLLECTION));
    }

    // Exactly the fields the store wrote in 0.34.0 for an active instance, which has no streamMarks.
    private static Document documentWrittenBy0_34() {
        return new Document("_id", SAGA_ID)
                .append("status", "ACTIVE")
                .append("version", 1L)
                .append("timers", List.of())
                .append("streamWatermarks", new Document("order-stream", 7L))
                .append("positionWatermark", 3L)
                .append("createdAt", NOW.toEpochMilli())
                .append("updatedAt", NOW.toEpochMilli())
                .append("state", "awaiting-payment");
    }

    @Nested
    @DisplayName("when an instance with marks is saved")
    class WhenAnInstanceWithMarksIsSaved {

        @Test
        void find_reads_back_the_marks_of_every_stream_and_type() {
            // Given
            save(instanceWith(MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks()).isEqualTo(MARKS);
        }

        @Test
        void a_stream_id_and_a_type_with_dots_are_stored_as_values_and_not_as_field_names() {
            // Given
            save(instanceWith(MARKS, 1), 0);

            // When
            Document raw = rawDocument();

            // Then
            List<Document> streams = raw.getList("streamMarks", Document.class);
            Document stream = streams.stream().filter(s -> STREAM_ID.equals(s.getString("streamId"))).findFirst().orElseThrow();
            List<Document> types = stream.getList("types", Document.class);
            assertAll(
                    () -> assertThat(streams).hasSize(2),
                    () -> assertThat(stream.getLong("floor")).isEqualTo(3L),
                    () -> assertThat(types).extracting(t -> t.getString("type")).containsExactlyInAnyOrder(PLACED_TYPE, PAID_TYPE),
                    () -> assertThat(types).filteredOn(t -> PLACED_TYPE.equals(t.getString("type"))).singleElement().satisfies(placed -> {
                        assertThat(placed.getLong("mark")).isEqualTo(12L);
                        assertThat(placed.getList("applied", Long.class)).containsExactly(9L, 10L, 11L);
                    })
            );
        }

        @Test
        void the_horizon_of_every_type_round_trips() {
            // Given
            save(instanceWith(MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.streamMarks().get(STREAM_ID).byType().get(PLACED_TYPE).horizon()).isEqualTo(8L),
                    () -> assertThat(read.streamMarks().get(STREAM_ID).byType().get(PAID_TYPE).horizon()).isEqualTo(1L),
                    () -> assertThat(read.streamMarks().get("other").byType().get(PLACED_TYPE).horizon()).isEqualTo(Long.MIN_VALUE)
            );
        }

        @Test
        void the_horizon_is_stored_as_a_field_of_the_type_entry() {
            // Given
            save(instanceWith(MARKS, 1), 0);

            // When
            Document raw = rawDocument();

            // Then
            Document stream = raw.getList("streamMarks", Document.class).stream().filter(s -> STREAM_ID.equals(s.getString("streamId"))).findFirst().orElseThrow();
            Document placed = stream.getList("types", Document.class).stream().filter(t -> PLACED_TYPE.equals(t.getString("type"))).findFirst().orElseThrow();
            assertThat(placed.getLong("horizon")).isEqualTo(8L);
        }

        @Test
        void the_lowest_possible_floor_round_trips() {
            // Given
            save(instanceWith(MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks().get("other").floor()).isEqualTo(Long.MIN_VALUE);
        }

        @Test
        void an_update_replaces_the_marks_it_had_before() {
            // Given
            save(instanceWith(MARKS, 1), 0);
            Map<String, StreamMarks> later = Map.of(STREAM_ID, new StreamMarks(3, Map.of(PLACED_TYPE, new TypeMark(13, List.of(10L, 12L), 9))));

            // When
            save(instanceWith(later, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(later);
        }

        @Test
        void findWithoutState_returns_the_marks() {
            // Given
            save(instanceWith(MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.state()).isNull(),
                    () -> assertThat(read.streamMarks()).isEqualTo(MARKS)
            );
        }
    }

    @Nested
    @DisplayName("when an instance without marks is saved")
    class WhenAnInstanceWithoutMarksIsSaved {

        @Test
        void no_streamMarks_field_is_written() {
            // Given
            save(instanceWith(Map.of(), 1), 0);

            // When
            Document raw = rawDocument();

            // Then
            assertThat(raw.containsKey("streamMarks")).isFalse();
        }

        @Test
        void a_save_with_empty_marks_takes_away_the_marks_the_document_had() {
            // Given
            save(instanceWith(MARKS, 1), 0);

            // When
            save(instanceWith(Map.of(), 2), 1);

            // Then
            assertAll(
                    () -> assertThat(rawDocument().containsKey("streamMarks")).isFalse(),
                    () -> assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEmpty()
            );
        }
    }

    @Nested
    @DisplayName("when the document was written before 0.35.0")
    class WhenTheDocumentWasWrittenBefore0_35_0 {

        @Test
        void find_loads_it_with_empty_marks_and_its_watermarks() {
            // Given
            mongoOperations.insert(documentWrittenBy0_34(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.streamMarks()).isEmpty(),
                    () -> assertThat(read.streamWatermarks()).isEqualTo(Map.of("order-stream", 7L)),
                    () -> assertThat(read.state()).isEqualTo("awaiting-payment")
            );
        }

        @Test
        void findWithoutState_loads_it_with_empty_marks() {
            // Given
            mongoOperations.insert(documentWrittenBy0_34(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks()).isEmpty();
        }

        @Test
        void the_first_save_after_it_writes_the_marks() {
            // Given
            mongoOperations.insert(documentWrittenBy0_34(), COLLECTION);

            // When
            save(instanceWith(MARKS, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(MARKS);
        }
    }

    @Nested
    @DisplayName("when a stored type entry has no horizon")
    class WhenAStoredTypeEntryHasNoHorizon {

        // A type entry as the store wrote it before it kept a horizon, with a mark and applied versions only.
        private Document documentWithATypeEntryWithoutAHorizon() {
            Document typeEntry = new Document("type", PLACED_TYPE).append("mark", 12L).append("applied", List.of(9L, 10L, 11L));
            Document stream = new Document("streamId", STREAM_ID).append("floor", 3L).append("types", List.of(typeEntry));
            return documentWrittenBy0_34().append("streamMarks", List.of(stream));
        }

        @Test
        void find_reads_the_horizon_as_the_lowest_possible_version() {
            // Given
            mongoOperations.insert(documentWithATypeEntryWithoutAHorizon(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks().get(STREAM_ID).byType().get(PLACED_TYPE)).isEqualTo(new TypeMark(12, List.of(9L, 10L, 11L), Long.MIN_VALUE));
        }

        @Test
        void findWithoutState_reads_the_horizon_as_the_lowest_possible_version() {
            // Given
            mongoOperations.insert(documentWithATypeEntryWithoutAHorizon(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks().get(STREAM_ID).byType().get(PLACED_TYPE).horizon()).isEqualTo(Long.MIN_VALUE);
        }
    }

    @Nested
    @DisplayName("when a failure is written without the state")
    class WhenAFailureIsWrittenWithoutTheState {

        private SagaEnvelope<String> failureRecordFor(SagaEnvelope<String> read) {
            return new SagaEnvelope<>(SAGA_ID, read.state(), SagaStatus.QUARANTINED, read.version() + 1, read.timers(), read.streamWatermarks(), null,
                    read.createdAt(), NOW.plusSeconds(60), null, read.currentStep(), read.started(),
                    new SagaFailure(STREAM_ID + "@13", null, NOW, IllegalStateException.class.getName(), "boom", null, null), read.streamMarks(), null);
        }

        @Test
        void the_marks_the_record_carries_over_are_kept() {
            // Given
            save(instanceWith(MARKS, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // When
            boolean written = SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, failureRecordFor(read), read.version());

            // Then
            SagaEnvelope<String> after = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(written).isTrue(),
                    () -> assertThat(after.status()).isEqualTo(SagaStatus.QUARANTINED),
                    () -> assertThat(after.streamMarks()).isEqualTo(MARKS),
                    () -> assertThat(after.state()).isEqualTo("awaiting-payment")
            );
        }

        @Test
        void the_marks_are_among_the_fields_the_write_replaces() {
            // Given
            save(instanceWith(MARKS, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();
            Map<String, StreamMarks> other = Map.of(STREAM_ID, new StreamMarks(3, Map.of(PLACED_TYPE, new TypeMark(99, List.of(), 95))));
            SagaEnvelope<String> record = failureRecordFor(read);
            SagaEnvelope<String> withOtherMarks = new SagaEnvelope<>(SAGA_ID, record.state(), record.status(), record.version(), record.timers(),
                    record.streamWatermarks(), null, record.createdAt(), record.updatedAt(), null, record.currentStep(), record.started(),
                    record.failure(), other, null);

            // When
            SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, withOtherMarks, read.version());

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(other);
        }
    }

    @Nested
    @DisplayName("when an instance with pending versions is saved")
    class WhenAnInstanceWithPendingVersionsIsSaved {

        private Document streamDocument(Document raw, String streamId) {
            return raw.getList("streamMarks", Document.class).stream().filter(s -> streamId.equals(s.getString("streamId"))).findFirst().orElseThrow();
        }

        @Test
        void find_reads_back_the_pending_versions_of_every_stream_and_type() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks()).isEqualTo(PENDING_MARKS);
        }

        @Test
        void findWithoutState_reads_back_the_pending_versions() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.state()).isNull(),
                    () -> assertThat(read.streamMarks()).isEqualTo(PENDING_MARKS)
            );
        }

        @Test
        void the_pending_versions_are_stored_as_a_pending_array_of_type_and_versions_on_each_stream() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);

            // When
            Document raw = rawDocument();

            // Then
            List<Document> pending = streamDocument(raw, STREAM_ID).getList("pending", Document.class);
            assertThat(pending).isNotNull();
            assertAll(
                    () -> assertThat(pending).extracting(entry -> entry.getString("type")).containsExactlyInAnyOrder(PLACED_TYPE, PAID_TYPE),
                    () -> assertThat(pending).filteredOn(entry -> PLACED_TYPE.equals(entry.getString("type"))).singleElement()
                            .satisfies(entry -> assertThat(entry.getList("versions", Long.class)).containsExactly(4L, 6L)),
                    () -> assertThat(pending).filteredOn(entry -> PAID_TYPE.equals(entry.getString("type"))).singleElement()
                            .satisfies(entry -> assertThat(entry.getList("versions", Long.class)).containsExactly(2L))
            );
        }

        @Test
        void a_stream_that_holds_nothing_but_a_pending_version_is_stored_and_read_back() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);

            // When
            Document raw = rawDocument();
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            Document other = streamDocument(raw, "other");
            assertAll(
                    () -> assertThat(other.getList("pending", Document.class)).hasSize(1),
                    () -> assertThat(read.streamMarks().get("other").byType()).isEmpty(),
                    () -> assertThat(read.streamMarks().get("other").pending()).isEqualTo(Map.of(PLACED_TYPE, List.of(1L))),
                    () -> assertThat(read.streamMarks().get("other").floor()).isEqualTo(Long.MIN_VALUE)
            );
        }

        @Test
        void an_update_replaces_the_pending_versions_it_had_before() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);
            Map<String, StreamMarks> later = Map.of(STREAM_ID, new StreamMarks(3,
                    Map.of(PLACED_TYPE, new TypeMark(13, List.of(10L, 12L), 9)), Map.of(PLACED_TYPE, List.of(6L))));

            // When
            save(instanceWith(later, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(later);
        }

        @Test
        void a_save_with_nothing_pending_takes_away_the_pending_versions_the_document_had() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);
            SagaEnvelope<String> before = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // When
            save(instanceWith(MARKS, 2), 1);

            // Then
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(before.streamMarks().get(STREAM_ID).pending()).isNotEmpty(),
                    () -> assertThat(read.streamMarks()).isEqualTo(MARKS),
                    () -> assertThat(read.streamMarks().get(STREAM_ID).pending()).isEmpty()
            );
        }

        @Test
        void a_later_write_that_changes_other_fields_and_carries_the_marks_over_keeps_the_pending_versions() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            SagaEnvelope<String> changed = new SagaEnvelope<>(SAGA_ID, "paid", SagaStatus.ACTIVE, 2, read.timers(), Map.of(STREAM_ID, 13L, "other", 1L),
                    null, NOW, NOW.plusSeconds(60), null, null, true, null, read.streamMarks(), null);

            // When
            save(changed, 1);

            // Then
            SagaEnvelope<String> after = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(after.state()).isEqualTo("paid"),
                    () -> assertThat(after.streamMarks()).isEqualTo(PENDING_MARKS)
            );
        }
    }

    @Nested
    @DisplayName("when a stored stream entry has no pending field")
    class WhenAStoredStreamEntryHasNoPendingField {

        private Document typeEntry() {
            return new Document("type", PLACED_TYPE).append("mark", 12L).append("applied", List.of(9L, 10L, 11L)).append("horizon", 8L);
        }

        private Document documentWithAStreamEntryWithoutPending() {
            Document stream = new Document("streamId", STREAM_ID).append("floor", 3L).append("types", List.of(typeEntry()));
            return documentWrittenBy0_34().append("streamMarks", List.of(stream));
        }

        // A stream entry as the store writes it once a version is pending, written by hand so the shape is pinned from the reading side too.
        private Document documentWithAStreamEntryWithPending() {
            Document pending = new Document("type", PLACED_TYPE).append("versions", List.of(4L, 6L));
            Document stream = new Document("streamId", STREAM_ID).append("floor", 3L).append("types", List.of(typeEntry())).append("pending", List.of(pending));
            return documentWrittenBy0_34().append("streamMarks", List.of(stream));
        }

        @Test
        void find_reads_it_with_nothing_pending() {
            // Given
            mongoOperations.insert(documentWithAStreamEntryWithoutPending(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.streamMarks().get(STREAM_ID).pending()).isEmpty(),
                    () -> assertThat(read.streamMarks().get(STREAM_ID).byType().get(PLACED_TYPE)).isEqualTo(new TypeMark(12, List.of(9L, 10L, 11L), 8))
            );
        }

        @Test
        void findWithoutState_reads_it_with_nothing_pending() {
            // Given
            mongoOperations.insert(documentWithAStreamEntryWithoutPending(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks().get(STREAM_ID).pending()).isEmpty();
        }

        @Test
        void a_stream_entry_written_by_hand_with_a_pending_field_reads_its_versions_per_type() {
            // Given
            mongoOperations.insert(documentWithAStreamEntryWithPending(), COLLECTION);

            // When
            SagaEnvelope<String> viaFind = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            SagaEnvelope<String> viaFindWithoutState = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(viaFind.streamMarks().get(STREAM_ID).pending()).isEqualTo(Map.of(PLACED_TYPE, List.of(4L, 6L))),
                    () -> assertThat(viaFindWithoutState.streamMarks().get(STREAM_ID).pending()).isEqualTo(Map.of(PLACED_TYPE, List.of(4L, 6L)))
            );
        }

        @Test
        void the_first_save_after_it_writes_the_pending_versions() {
            // Given
            mongoOperations.insert(documentWithAStreamEntryWithoutPending(), COLLECTION);

            // When
            save(instanceWith(PENDING_MARKS, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(PENDING_MARKS);
        }
    }

    @Nested
    @DisplayName("when a pending version is written without the state")
    class WhenAPendingVersionIsWrittenWithoutTheState {

        private SagaEnvelope<String> withMarks(SagaEnvelope<String> read, Map<String, StreamMarks> marks) {
            return new SagaEnvelope<>(SAGA_ID, read.state(), read.status(), read.version() + 1, read.timers(), read.streamWatermarks(), null,
                    read.createdAt(), NOW.plusSeconds(60), null, read.currentStep(), read.started(), read.failure(), marks, null);
        }

        @Test
        void the_pending_version_is_stored_and_the_state_stays_where_it_was() {
            // Given
            save(instanceWith(MARKS, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // When
            boolean written = SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, withMarks(read, PENDING_MARKS), read.version());

            // Then
            SagaEnvelope<String> after = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(written).isTrue(),
                    () -> assertThat(after.streamMarks()).isEqualTo(PENDING_MARKS),
                    () -> assertThat(after.state()).isEqualTo("awaiting-payment"),
                    () -> assertThat(after.status()).isEqualTo(SagaStatus.ACTIVE),
                    () -> assertThat(after.failure()).isNull()
            );
        }

        @Test
        void a_write_that_carries_the_pending_versions_over_keeps_them() {
            // Given
            save(instanceWith(PENDING_MARKS, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // When
            SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, withMarks(read, read.streamMarks()), read.version());

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(PENDING_MARKS);
        }

        @Test
        void an_insert_of_an_instance_whose_first_event_failed_stores_the_pending_version() {
            // Given
            Map<String, StreamMarks> insertedMarks = Map.of(STREAM_ID, new StreamMarks(Long.MIN_VALUE, Map.of(), Map.of(PLACED_TYPE, List.of(1L))));
            SagaEnvelope<String> inserted = new SagaEnvelope<>(SAGA_ID, "initial", SagaStatus.ACTIVE, 1, List.of(), Map.of(), null,
                    NOW, NOW, null, null, false, null, insertedMarks, null);

            // When
            boolean written = SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, inserted, 0);

            // Then
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(written).isTrue(),
                    () -> assertThat(read.started()).isFalse(),
                    () -> assertThat(read.streamMarks()).isEqualTo(insertedMarks)
            );
        }
    }

    @Nested
    @DisplayName("when an instance with failed versions of unknown type is saved")
    class WhenAnInstanceWithFailedVersionsOfUnknownTypeIsSaved {

        private Document streamDocument(Document raw, String streamId) {
            return raw.getList("streamMarks", Document.class).stream().filter(s -> streamId.equals(s.getString("streamId"))).findFirst().orElseThrow();
        }

        @Test
        void find_reads_back_the_failed_versions_of_every_stream() {
            // Given
            save(instanceWith(LEGACY_FAILED_MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks()).isEqualTo(LEGACY_FAILED_MARKS);
        }

        @Test
        void findWithoutState_reads_back_the_failed_versions() {
            // Given
            save(instanceWith(LEGACY_FAILED_MARKS, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.state()).isNull(),
                    () -> assertThat(read.streamMarks()).isEqualTo(LEGACY_FAILED_MARKS)
            );
        }

        @Test
        void the_failed_versions_are_stored_as_a_legacyFailed_array_of_versions_on_each_stream() {
            // Given
            save(instanceWith(LEGACY_FAILED_MARKS, 1), 0);

            // When
            Document raw = rawDocument();

            // Then
            assertAll(
                    () -> assertThat(streamDocument(raw, STREAM_ID).getList("legacyFailed", Long.class)).containsExactly(5L, 7L),
                    () -> assertThat(streamDocument(raw, "other").getList("legacyFailed", Long.class)).containsExactly(2L)
            );
        }

        @Test
        void an_update_replaces_the_failed_versions_it_had_before() {
            // Given
            save(instanceWith(LEGACY_FAILED_MARKS, 1), 0);
            Map<String, StreamMarks> later = Map.of(STREAM_ID, new StreamMarks(3,
                    Map.of(PLACED_TYPE, new TypeMark(13, List.of(10L, 12L), 9)), Map.of(), List.of(7L)));

            // When
            save(instanceWith(later, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(later);
        }

        @Test
        void a_save_with_no_failed_versions_takes_away_the_ones_the_document_had() {
            // Given
            save(instanceWith(LEGACY_FAILED_MARKS, 1), 0);

            // When
            save(instanceWith(MARKS, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks().get(STREAM_ID).legacyFailed()).isEmpty();
        }

        @Test
        void a_write_without_the_state_that_carries_the_marks_over_keeps_the_failed_versions() {
            // Given
            save(instanceWith(LEGACY_FAILED_MARKS, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();
            SagaEnvelope<String> carried = new SagaEnvelope<>(SAGA_ID, read.state(), read.status(), read.version() + 1, read.timers(), read.streamWatermarks(),
                    null, read.createdAt(), NOW.plusSeconds(60), null, read.currentStep(), read.started(), read.failure(), read.streamMarks(), null);

            // When
            boolean written = SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, carried, read.version());

            // Then
            assertAll(
                    () -> assertThat(written).isTrue(),
                    () -> assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(LEGACY_FAILED_MARKS)
            );
        }
    }

    @Nested
    @DisplayName("when a stored stream entry has no legacyFailed field")
    class WhenAStoredStreamEntryHasNoLegacyFailedField {

        private Document typeEntry() {
            return new Document("type", PLACED_TYPE).append("mark", 12L).append("applied", List.of(9L, 10L, 11L)).append("horizon", 8L);
        }

        // A stream entry as an earlier 0.35.0 build wrote it, with pending versions and no legacyFailed.
        private Document documentWithPendingAndNoLegacyFailed() {
            Document pending = new Document("type", PLACED_TYPE).append("versions", List.of(4L, 6L));
            Document stream = new Document("streamId", STREAM_ID).append("floor", 3L).append("types", List.of(typeEntry())).append("pending", List.of(pending));
            return documentWrittenBy0_34().append("streamMarks", List.of(stream));
        }

        private Document documentWithLegacyFailedWrittenAsIntegers() {
            Document stream = new Document("streamId", STREAM_ID).append("floor", 3L).append("types", List.of(typeEntry()))
                    .append("pending", List.of()).append("legacyFailed", List.of(5, 7));
            return documentWrittenBy0_34().append("streamMarks", List.of(stream));
        }

        @Test
        void find_reads_it_with_no_failed_versions_and_keeps_its_pending_versions() {
            // Given
            mongoOperations.insert(documentWithPendingAndNoLegacyFailed(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            StreamMarks marks = read.streamMarks().get(STREAM_ID);
            assertAll(
                    () -> assertThat(marks.legacyFailed()).isEmpty(),
                    () -> assertThat(marks.pending()).isEqualTo(Map.of(PLACED_TYPE, List.of(4L, 6L)))
            );
        }

        @Test
        void findWithoutState_reads_it_with_no_failed_versions_and_keeps_its_pending_versions() {
            // Given
            mongoOperations.insert(documentWithPendingAndNoLegacyFailed(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            StreamMarks marks = read.streamMarks().get(STREAM_ID);
            assertAll(
                    () -> assertThat(marks.legacyFailed()).isEmpty(),
                    () -> assertThat(marks.pending()).isEqualTo(Map.of(PLACED_TYPE, List.of(4L, 6L)))
            );
        }

        @Test
        void a_stream_entry_written_by_hand_with_integer_versions_reads_them_as_longs() {
            // Given
            mongoOperations.insert(documentWithLegacyFailedWrittenAsIntegers(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks().get(STREAM_ID).legacyFailed()).containsExactly(5L, 7L);
        }

        @Test
        void the_first_save_after_it_writes_the_failed_versions() {
            // Given
            mongoOperations.insert(documentWithPendingAndNoLegacyFailed(), COLLECTION);

            // When
            save(instanceWith(LEGACY_FAILED_MARKS, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(LEGACY_FAILED_MARKS);
        }
    }

    @Nested
    @DisplayName("when an instance with pending since instants is saved")
    class WhenAnInstanceWithPendingSinceIsSaved {

        private final Instant since4 = Instant.parse("2026-01-01T00:01:00.123Z");
        private final Instant since6 = Instant.parse("2026-01-01T00:02:00.456Z");
        private final Instant since1 = Instant.parse("2026-01-01T00:03:00.789Z");

        private final Map<String, StreamMarks> pendingSinceMarks = Map.of(
                STREAM_ID, new StreamMarks(3, Map.of(PLACED_TYPE, new TypeMark(12, List.of(9L, 10L, 11L), 8)),
                        Map.of(PLACED_TYPE, List.of(4L, 6L)), List.of(), Map.of(4L, since4, 6L, since6)),
                "other", new StreamMarks(Long.MIN_VALUE, Map.of(), Map.of(PLACED_TYPE, List.of(1L)), List.of(), Map.of(1L, since1)));

        private SagaEnvelope<String> withMarks(SagaEnvelope<String> read, Map<String, StreamMarks> marks) {
            return new SagaEnvelope<>(SAGA_ID, read.state(), read.status(), read.version() + 1, read.timers(), read.streamWatermarks(), null,
                    read.createdAt(), NOW.plusSeconds(60), null, read.currentStep(), read.started(), read.failure(), marks, null);
        }

        @Test
        void find_reads_back_the_pending_since_of_every_stream() {
            // Given
            save(instanceWith(pendingSinceMarks, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.streamMarks().get(STREAM_ID).pendingSince()).isEqualTo(Map.of(4L, since4, 6L, since6)),
                    () -> assertThat(read.streamMarks().get("other").pendingSince()).isEqualTo(Map.of(1L, since1)),
                    () -> assertThat(read.streamMarks()).isEqualTo(pendingSinceMarks)
            );
        }

        @Test
        void findWithoutState_reads_back_the_pending_since() {
            // Given
            save(instanceWith(pendingSinceMarks, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(read.state()).isNull(),
                    () -> assertThat(read.streamMarks().get(STREAM_ID).pendingSince()).isEqualTo(Map.of(4L, since4, 6L, since6)),
                    () -> assertThat(read.streamMarks()).isEqualTo(pendingSinceMarks)
            );
        }

        @Test
        void the_pending_since_is_stored_as_a_list_of_version_and_date_on_each_stream() {
            // Given
            save(instanceWith(pendingSinceMarks, 1), 0);

            // When
            Document raw = rawDocument();

            // Then
            Document stream = raw.getList("streamMarks", Document.class).stream().filter(s -> STREAM_ID.equals(s.getString("streamId"))).findFirst().orElseThrow();
            List<Document> pendingSince = stream.getList("pendingSince", Document.class);
            assertThat(pendingSince).isNotNull();
            assertAll(
                    () -> assertThat(pendingSince).extracting(entry -> entry.getLong("version")).containsExactlyInAnyOrder(4L, 6L),
                    () -> assertThat(pendingSince).filteredOn(entry -> entry.getLong("version") == 4L).singleElement()
                            .satisfies(entry -> assertThat(entry.getDate("since")).isEqualTo(Date.from(since4)))
            );
        }

        @Test
        void an_instant_is_stored_at_millisecond_precision() {
            // Given
            Instant precise = Instant.parse("2026-01-01T00:01:00.123456789Z");
            Map<String, StreamMarks> marks = Map.of(STREAM_ID, new StreamMarks(3, Map.of(), Map.of(PLACED_TYPE, List.of(4L)), List.of(), Map.of(4L, precise)));
            save(instanceWith(marks, 1), 0);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertThat(read.streamMarks().get(STREAM_ID).pendingSince()).isEqualTo(Map.of(4L, precise.truncatedTo(ChronoUnit.MILLIS)));
        }

        @Test
        void an_update_replaces_the_pending_since_it_had_before() {
            // Given
            save(instanceWith(pendingSinceMarks, 1), 0);
            Map<String, StreamMarks> later = Map.of(STREAM_ID, new StreamMarks(3, Map.of(), Map.of(PLACED_TYPE, List.of(6L)), List.of(), Map.of(6L, since6)));

            // When
            save(instanceWith(later, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks().get(STREAM_ID).pendingSince()).isEqualTo(Map.of(6L, since6));
        }

        @Test
        void a_save_with_nothing_pending_takes_away_the_pending_since_the_document_had() {
            // Given
            save(instanceWith(pendingSinceMarks, 1), 0);
            SagaEnvelope<String> before = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // When
            save(instanceWith(MARKS, 2), 1);

            // Then
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(before.streamMarks().get(STREAM_ID).pendingSince()).isNotEmpty(),
                    () -> assertThat(read.streamMarks().get(STREAM_ID).pendingSince()).isEmpty()
            );
        }

        @Test
        void a_write_without_the_state_stores_the_pending_since_and_leaves_the_state_where_it_was() {
            // Given
            save(instanceWith(MARKS, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // When
            boolean written = SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, withMarks(read, pendingSinceMarks), read.version());

            // Then
            SagaEnvelope<String> after = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(written).isTrue(),
                    () -> assertThat(after.streamMarks()).isEqualTo(pendingSinceMarks),
                    () -> assertThat(after.state()).isEqualTo("awaiting-payment")
            );
        }

        @Test
        void an_insert_without_the_state_of_an_instance_whose_first_event_failed_stores_the_pending_since() {
            // Given
            Map<String, StreamMarks> insertedMarks = Map.of(STREAM_ID,
                    new StreamMarks(Long.MIN_VALUE, Map.of(), Map.of(PLACED_TYPE, List.of(1L)), List.of(), Map.of(1L, since1)));
            SagaEnvelope<String> inserted = new SagaEnvelope<>(SAGA_ID, "initial", SagaStatus.ACTIVE, 1, List.of(), Map.of(), null,
                    NOW, NOW, null, null, false, null, insertedMarks, null);

            // When
            boolean written = SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, inserted, 0);

            // Then
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();
            assertAll(
                    () -> assertThat(written).isTrue(),
                    () -> assertThat(read.streamMarks().get(STREAM_ID).pendingSince()).isEqualTo(Map.of(1L, since1))
            );
        }

        @Test
        void a_write_without_the_state_that_carries_the_marks_over_keeps_the_pending_since() {
            // Given
            save(instanceWith(pendingSinceMarks, 1), 0);
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // When
            SagaEnvelopes.of(stateStore, null).compareAndSaveWithoutState(SAGA_ID, withMarks(read, read.streamMarks()), read.version());

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks()).isEqualTo(pendingSinceMarks);
        }
    }

    @Nested
    @DisplayName("when a stored stream entry has no pendingSince field")
    class WhenAStoredStreamEntryHasNoPendingSinceField {

        private Document documentWithPendingAndNoPendingSince() {
            Document type = new Document("type", PLACED_TYPE).append("mark", 12L).append("applied", List.of(9L, 10L, 11L)).append("horizon", 8L);
            Document pending = new Document("type", PLACED_TYPE).append("versions", List.of(4L, 6L));
            Document stream = new Document("streamId", STREAM_ID).append("floor", 3L).append("types", List.of(type))
                    .append("pending", List.of(pending)).append("legacyFailed", List.of(5L));
            return documentWrittenBy0_34().append("streamMarks", List.of(stream));
        }

        private void assertEmptyPendingSinceAndOtherMarksIntact(SagaEnvelope<String> read) {
            StreamMarks marks = read.streamMarks().get(STREAM_ID);
            assertAll(
                    () -> assertThat(marks.pendingSince()).isEmpty(),
                    () -> assertThat(marks.floor()).isEqualTo(3L),
                    () -> assertThat(marks.byType().get(PLACED_TYPE)).isEqualTo(new TypeMark(12, List.of(9L, 10L, 11L), 8)),
                    () -> assertThat(marks.pending()).isEqualTo(Map.of(PLACED_TYPE, List.of(4L, 6L))),
                    () -> assertThat(marks.legacyFailed()).containsExactly(5L)
            );
        }

        @Test
        void find_reads_it_with_an_empty_pending_since_and_the_other_marks_intact() {
            // Given
            mongoOperations.insert(documentWithPendingAndNoPendingSince(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow();

            // Then
            assertEmptyPendingSinceAndOtherMarksIntact(read);
        }

        @Test
        void findWithoutState_reads_it_with_an_empty_pending_since_and_the_other_marks_intact() {
            // Given
            mongoOperations.insert(documentWithPendingAndNoPendingSince(), COLLECTION);

            // When
            SagaEnvelope<String> read = SagaEnvelopes.of(stateStore, null).findWithoutState(SAGA_ID).orElseThrow();

            // Then
            assertEmptyPendingSinceAndOtherMarksIntact(read);
        }

        @Test
        void the_first_save_after_it_writes_the_pending_since() {
            // Given
            mongoOperations.insert(documentWithPendingAndNoPendingSince(), COLLECTION);
            Instant since = Instant.parse("2026-01-01T00:01:00.123Z");
            Map<String, StreamMarks> marks = Map.of(STREAM_ID, new StreamMarks(3, Map.of(), Map.of(PLACED_TYPE, List.of(4L, 6L)), List.of(), Map.of(4L, since)));

            // When
            save(instanceWith(marks, 2), 1);

            // Then
            assertThat(SagaEnvelopes.of(stateStore, null).find(SAGA_ID).orElseThrow().streamMarks().get(STREAM_ID).pendingSince()).isEqualTo(Map.of(4L, since));
        }
    }

    @Nested
    @DisplayName("when the instances that lose a version on a downgrade are listed")
    class WhenTheInstancesThatLoseAVersionOnADowngradeAreListed {

        private static final String GUIDE = "doc/migration/upgrading-to-0.35.0.md";
        private static final String GUIDE_ANCHOR = "so it lists more instances than the ones that lose one:";
        private static final String GUIDE_UPDATE_ANCHOR = "Give every `ACTIVE_MARKED` instance back its plain status before a 0.34.0 node starts:";
        private static final Map<String, StreamMarks> LEGACY_FAILED_ONLY_MARKS = Map.of(
                STREAM_ID, new StreamMarks(3, Map.of(PLACED_TYPE, new TypeMark(12, List.of(9L, 10L, 11L), 8)), Map.of(), List.of(5L, 7L)),
                "other", new StreamMarks(Long.MIN_VALUE, Map.of(), Map.of(), List.of()));

        /**
         * Reads the javascript block that follows the anchor sentence in the migration guide, so the tests fail when
         * the guide changes. Never falls back to a default.
         */
        private static String guideBlockAfter(String anchorSentence) {
            Path directory = Path.of("").toAbsolutePath();
            while (directory != null && !Files.isRegularFile(directory.resolve(GUIDE))) {
                directory = directory.getParent();
            }
            assertThat(directory).as("a directory above %s that holds %s", Path.of("").toAbsolutePath(), GUIDE).isNotNull();
            String guide;
            try {
                guide = Files.readString(directory.resolve(GUIDE));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            int anchor = guide.indexOf(anchorSentence);
            assertThat(anchor).as("the sentence \"%s\" in %s", anchorSentence, GUIDE).isNotNegative();
            int fence = guide.indexOf("```javascript", anchor);
            assertThat(fence).as("a fenced javascript block after the sentence \"%s\" in %s", anchorSentence, GUIDE).isNotNegative();
            int blockEnd = guide.indexOf("```", fence + 3);
            assertThat(blockEnd).as("the closing fence of the javascript block after \"%s\" in %s", anchorSentence, GUIDE).isNotNegative();
            return guide.substring(fence + "```javascript".length(), blockEnd);
        }

        /** The object literal that opens at the first brace at or after {@code from}, braces balanced, and the index after it. */
        private static String[] objectAfter(String block, int from, String what) {
            int start = block.indexOf('{', from);
            assertThat(start).as("the object after %s in %s", what, GUIDE).isNotNegative();
            int depth = 0;
            for (int i = start; i < block.length(); i++) {
                char c = block.charAt(i);
                if (c == '{') {
                    depth++;
                } else if (c == '}' && --depth == 0) {
                    return new String[]{block.substring(start, i + 1), String.valueOf(i + 1)};
                }
            }
            throw new AssertionError("the object after " + what + " in " + GUIDE + " has no closing brace");
        }

        private static String guideFilter() {
            String block = guideBlockAfter(GUIDE_ANCHOR);
            int find = block.indexOf(".find(");
            assertThat(find).as("a .find( call in the javascript block after the anchor in %s", GUIDE).isNotNegative();
            return objectAfter(block, find, ".find(")[0];
        }

        /** The filter and the update of the {@code updateMany} in the guide's block that gives marked instances back their plain status. */
        private static String[] guideUpdateMany() {
            String block = guideBlockAfter(GUIDE_UPDATE_ANCHOR);
            int updateMany = block.indexOf(".updateMany(");
            assertThat(updateMany).as("an .updateMany( call in the javascript block after the update anchor in %s", GUIDE).isNotNegative();
            String[] filter = objectAfter(block, updateMany, ".updateMany(");
            String[] update = objectAfter(block, Integer.parseInt(filter[1]), "the .updateMany( filter");
            return new String[]{filter[0], update[0]};
        }

        private void saveWithId(String id, Map<String, StreamMarks> marks) {
            SagaEnvelope<String> envelope = new SagaEnvelope<>(id, "awaiting-payment", SagaStatus.ACTIVE, 1, List.of(), Map.of(STREAM_ID, 12L, "other", 1L), null,
                    NOW, NOW, null, null, true, null, marks, null);
            assertThat(SagaEnvelopes.of(stateStore, null).compareAndSave(id, envelope, 0)).isTrue();
        }

        private Document rawDocument(String id) {
            return requireNonNull(mongoOperations.findOne(Query.query(where("_id").is(id)), Document.class, COLLECTION));
        }

        private void saveQuarantinedWithMarks(String id) {
            saveWithId(id, PENDING_MARKS);
            mongoOperations.getCollection(COLLECTION).updateOne(Document.parse("{ _id: '" + id + "' }"), Document.parse("{ $set: { status: 'QUARANTINED' } }"));
        }

        @Test
        void the_guide_filter_lists_exactly_the_marked_instances_with_a_pending_or_legacy_failed_version() {
            // Given
            saveWithId("1", PENDING_MARKS);
            saveWithId("2", LEGACY_FAILED_ONLY_MARKS);
            saveWithId("3", MARKS);
            saveWithId("4", Map.of());
            saveQuarantinedWithMarks("5");

            // When
            List<Document> listed = mongoOperations.find(new BasicQuery(guideFilter(), "{ state: 0 }"), Document.class, COLLECTION);

            // Then
            assertAll(
                    () -> assertThat(rawDocument("1").getString("status")).isEqualTo("ACTIVE_MARKED"),
                    () -> assertThat(rawDocument("2").getString("status")).isEqualTo("ACTIVE_MARKED"),
                    () -> assertThat(rawDocument("3").getString("status")).isEqualTo("ACTIVE_MARKED"),
                    () -> assertThat(rawDocument("4").getString("status")).isEqualTo("ACTIVE"),
                    () -> assertThat(rawDocument("5").getString("status")).isEqualTo("QUARANTINED"),
                    () -> assertThat(listed).extracting(d -> d.getString("_id")).containsExactlyInAnyOrder("1", "2")
            );
        }
        @Test
        void the_guide_update_many_gives_only_the_active_marked_instances_their_plain_status_back() {
            // Given
            saveWithId("1", PENDING_MARKS);
            saveWithId("2", LEGACY_FAILED_ONLY_MARKS);
            saveWithId("3", MARKS);
            saveWithId("4", Map.of());
            saveQuarantinedWithMarks("5");
            Document activeBefore = rawDocument("4");
            Document quarantinedBefore = rawDocument("5");
            String[] updateMany = guideUpdateMany();

            // When
            mongoOperations.getCollection(COLLECTION).updateMany(Document.parse(updateMany[0]), Document.parse(updateMany[1]));

            // Then
            assertAll(
                    () -> assertThat(rawDocument("1").getString("status")).isEqualTo("ACTIVE"),
                    () -> assertThat(rawDocument("2").getString("status")).isEqualTo("ACTIVE"),
                    () -> assertThat(rawDocument("3").getString("status")).isEqualTo("ACTIVE"),
                    () -> assertThat(rawDocument("4")).isEqualTo(activeBefore),
                    () -> assertThat(rawDocument("5")).isEqualTo(quarantinedBefore)
            );
        }
    }
}
