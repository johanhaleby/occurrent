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
import com.mongodb.client.MongoClients;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.saga.SagaEnvelope;
import org.occurrent.dsl.saga.SagaFailure;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.dsl.saga.SkippedInput;
import org.occurrent.dsl.saga.flow.FlowState;
import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import org.occurrent.dsl.saga.mongodb.spring.SagaDocumentFixtures.OrderState;
import org.occurrent.dsl.saga.mongodb.spring.SagaDocumentFixtures.ReviewEvent;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.MongoOperations;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Docker-based. Each committed document must decode to its envelope and that envelope must encode back to the same
 * document, compared as canonical extended JSON.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class SagaDocumentLayoutTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static final Path FIXTURE_DIRECTORY = Path.of("src/test/resources/saga-document-fixtures");
    private static final String COLLECTION = "saga-fixtures";
    private static final Instant NOTE_TIME = Instant.parse("2026-01-01T00:00:00Z");
    private static final JsonWriterSettings CANONICAL_EXTENDED_JSON = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).indent(true).build();

    private MongoOperations mongoOperations() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("saga-layout-" + UUID.randomUUID()));
        return new MongoTemplate(MongoClients.create(connectionString), requireNonNull(connectionString.getDatabase()));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Class<FlowState<ReviewEvent>> rawFlowStateType() {
        return (Class) FlowState.class;
    }

    @Test
    void core_active_with_timers_document_decodes_to_the_expected_envelope() {
        verifyDecodes(SagaDocumentFixtures.CORE_ACTIVE_WITH_TIMERS, SagaDocumentFixtures.coreActiveWithTimers());
    }

    @Test
    void core_active_with_timers_envelope_encodes_to_the_committed_document() {
        verifyEncodes(SagaDocumentFixtures.CORE_ACTIVE_WITH_TIMERS, SagaDocumentFixtures.coreActiveWithTimers());
    }

    @Test
    void flow_active_document_decodes_to_the_expected_envelope() {
        verifyFlowDecodes(SagaDocumentFixtures.FLOW_ACTIVE, SagaDocumentFixtures.flowActive());
    }

    @Test
    void flow_active_envelope_encodes_to_the_committed_document() {
        verifyFlowEncodes(SagaDocumentFixtures.FLOW_ACTIVE, SagaDocumentFixtures.flowActive());
    }

    @Test
    void active_marked_document_decodes_to_the_expected_envelope() {
        verifyDecodes(SagaDocumentFixtures.ACTIVE_MARKED, SagaDocumentFixtures.activeMarked());
    }

    @Test
    void active_marked_envelope_encodes_to_the_committed_document() {
        verifyEncodes(SagaDocumentFixtures.ACTIVE_MARKED, SagaDocumentFixtures.activeMarked());
    }

    @Test
    void quarantined_recording_document_decodes_to_the_expected_envelope() {
        verifyDecodes(SagaDocumentFixtures.QUARANTINED_RECORDING, SagaDocumentFixtures.quarantinedRecording());
    }

    @Test
    void quarantined_recording_envelope_encodes_to_the_committed_document() {
        verifyEncodes(SagaDocumentFixtures.QUARANTINED_RECORDING, SagaDocumentFixtures.quarantinedRecording());
    }

    @Test
    void releasing_document_decodes_to_the_expected_envelope() {
        verifyDecodes(SagaDocumentFixtures.RELEASING, SagaDocumentFixtures.releasing());
    }

    @Test
    void releasing_envelope_encodes_to_the_committed_document() {
        verifyEncodes(SagaDocumentFixtures.RELEASING, SagaDocumentFixtures.releasing());
    }

    @Test
    void completed_document_decodes_to_the_expected_envelope() {
        verifyDecodes(SagaDocumentFixtures.COMPLETED, SagaDocumentFixtures.completed());
    }

    @Test
    void completed_envelope_encodes_to_the_committed_document() {
        verifyEncodes(SagaDocumentFixtures.COMPLETED, SagaDocumentFixtures.completed());
    }

    @Test
    void not_started_document_decodes_to_the_expected_envelope() {
        verifyDecodes(SagaDocumentFixtures.NOT_STARTED, SagaDocumentFixtures.notStarted());
    }

    @Test
    void not_started_envelope_encodes_to_the_committed_document() {
        verifyEncodes(SagaDocumentFixtures.NOT_STARTED, SagaDocumentFixtures.notStarted());
    }

    @Test
    void quarantined_0_34_0_document_decodes_to_the_expected_envelope() {
        verifyDecodes(SagaDocumentFixtures.QUARANTINED_0_34_0, SagaDocumentFixtures.quarantined034());
    }

    @Test
    void quarantined_0_34_0_envelope_encodes_to_the_committed_document() {
        verifyEncodes(SagaDocumentFixtures.QUARANTINED_0_34_0, SagaDocumentFixtures.quarantined034());
    }

    @Test
    void a_document_written_without_an_instance_id_is_deleted() {
        // Given
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<OrderState> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, OrderState.class);
        String sagaId = SagaDocumentFixtures.quarantined034().sagaId();
        mongoOperations.getCollection(COLLECTION).insertOne(Document.parse(read(SagaDocumentFixtures.QUARANTINED_0_34_0)));

        // When
        store.delete(sagaId);

        // Then
        assertThat(store.find(sagaId)).isEmpty();
    }

    @Test
    void a_replaced_instance_keeps_its_instance_id_and_is_still_deleted() {
        // Given
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<Note> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, Note.class);
        var envelopes = SagaEnvelopes.of(store, null);
        assertThat(envelopes.compareAndSave("note-1", note("note-1", "first", 1), 0)).isTrue();
        Object inserted = instanceId(mongoOperations, "note-1");
        assertThat(envelopes.compareAndSave("note-1", note("note-1", "second", 2), 1)).isTrue();
        Object replaced = instanceId(mongoOperations, "note-1");

        // When
        store.delete("note-1");

        // Then
        assertAll(
                () -> assertThat(inserted).isInstanceOf(ObjectId.class),
                () -> assertThat(replaced).isEqualTo(inserted),
                () -> assertThat(store.find("note-1")).isEmpty()
        );
    }

    @Test
    void a_replacement_stores_strings_starting_with_a_dollar_sign_as_written() {
        // Given
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<Note> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, Note.class);
        var envelopes = SagaEnvelopes.of(store, null);
        List<String> texts = List.of("$instanceId", "$$ROOT", "$missing");

        // When
        List<Note> found = texts.stream().map(text -> {
            String sagaId = "note-2-" + text;
            assertThat(envelopes.compareAndSave(sagaId, note(sagaId, "first", 1), 0)).isTrue();
            assertThat(envelopes.compareAndSave(sagaId, note(sagaId, text, 2), 1)).isTrue();
            return envelopes.find(sagaId).orElseThrow().state();
        }).toList();

        // Then
        assertThat(found).extracting(Note::text).containsExactlyElementsOf(texts);
    }

    @Test
    void a_replayed_skipped_input_keeps_the_instance_id() {
        // Given
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<Note> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, Note.class);
        var envelopes = SagaEnvelopes.of(store, null);
        var skipped = new SkippedInput(0, "note-3@2", CloudEventBuilder.v1().withId("note-3@2").withSource(URI.create("urn:test")).withType("test").build());
        assertThat(envelopes.compareAndSave("note-3", quarantinedNote("note-3", 1), 0)).isTrue();
        assertThat(envelopes.compareAndSaveSkipped(store, quarantinedNote("note-3", 2), 1, "q-note", skipped)).isTrue();
        Object inserted = instanceId(mongoOperations, "note-3");

        // When
        assertThat(envelopes.compareAndSaveReplayed(store, quarantinedNote("note-3", 3), 2, "q-note", skipped)).isTrue();

        // Then
        assertAll(
                () -> assertThat(inserted).isInstanceOf(ObjectId.class),
                () -> assertThat(instanceId(mongoOperations, "note-3")).isEqualTo(inserted)
        );
    }

    record Note(String text) {
    }

    private static SagaEnvelope<Note> note(String sagaId, String text, long version) {
        return new SagaEnvelope<>(sagaId, new Note(text), SagaStatus.ACTIVE, version, List.of(), Map.of(), null,
                NOTE_TIME, NOTE_TIME, null, null, true, null, Map.of(), null);
    }

    private static SagaEnvelope<Note> quarantinedNote(String sagaId, long version) {
        return new SagaEnvelope<>(sagaId, new Note("kept"), SagaStatus.QUARANTINED, version, List.of(), Map.of(), null,
                NOTE_TIME, NOTE_TIME, null, null, true,
                new SagaFailure(sagaId + "@1", 1L, NOTE_TIME, IllegalStateException.class.getName(), "boom", null, "q-note"), Map.of(), 0L);
    }

    private static Object instanceId(MongoOperations mongoOperations, String sagaId) {
        return requireNonNull(mongoOperations.findById(sagaId, Document.class, COLLECTION), "no document stored for " + sagaId).get("instanceId");
    }

    private void verifyDecodes(String name, SagaEnvelope<OrderState> expected) {
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<OrderState> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, OrderState.class);
        mongoOperations.getCollection(COLLECTION).insertOne(Document.parse(read(name)));

        assertThat(SagaEnvelopes.of(store, null).find(expected.sagaId())).as("the envelope the committed document %s decodes to", name).contains(expected);
    }

    private void verifyEncodes(String name, SagaEnvelope<OrderState> expected) {
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<OrderState> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, OrderState.class);

        assertThat(SagaEnvelopes.of(store, null).compareAndSave(expected.sagaId(), expected, 0)).as("the save of %s", name).isTrue();

        assertThat(storedJson(mongoOperations, expected.sagaId(), name)).as("the document written for %s against the committed one", name).isEqualTo(read(name));
    }

    private void verifyFlowDecodes(String name, SagaEnvelope<FlowState<ReviewEvent>> expected) {
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<FlowState<ReviewEvent>> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, rawFlowStateType(), SagaDocumentFixtures.reviewEventConverter());
        mongoOperations.getCollection(COLLECTION).insertOne(Document.parse(read(name)));

        assertThat(SagaEnvelopes.of(store, SagaDocumentFixtures.reviewEventConverter()).find(expected.sagaId()))
                .as("the envelope the committed document %s decodes to", name).contains(expected);
    }

    private void verifyFlowEncodes(String name, SagaEnvelope<FlowState<ReviewEvent>> expected) {
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<FlowState<ReviewEvent>> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, rawFlowStateType(), SagaDocumentFixtures.reviewEventConverter());

        assertThat(SagaEnvelopes.of(store, SagaDocumentFixtures.reviewEventConverter()).compareAndSave(expected.sagaId(), expected, 0)).as("the save of %s", name).isTrue();

        assertThat(storedJson(mongoOperations, expected.sagaId(), name)).as("the document written for %s against the committed one", name).isEqualTo(read(name));
    }

    private static String storedJson(MongoOperations mongoOperations, String sagaId, String name) {
        Document written = requireNonNull(mongoOperations.findById(sagaId, Document.class, COLLECTION), "no document stored for " + name);
        return StoredInstanceIds.withoutInstanceId(written).toJson(CANONICAL_EXTENDED_JSON);
    }

    private static String read(String name) {
        try {
            return Files.readString(FIXTURE_DIRECTORY.resolve(name + ".json"), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
