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
import org.bson.Document;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.saga.SagaEnvelope;
import org.occurrent.dsl.saga.SagaStateStoreActivations.SagaActivation;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.dsl.saga.codec.SagaCodec;
import org.occurrent.dsl.saga.codec.StoredSaga;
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

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Docker-based. {@link SpringMongoSagaStateStore} through the {@code SagaStateStore} SPI.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class SpringMongoSagaStateStoreSpiTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static final String COLLECTION = "saga-spi";

    private MongoOperations mongoOperations() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("saga-spi-" + UUID.randomUUID()));
        return new MongoTemplate(MongoClients.create(connectionString), requireNonNull(connectionString.getDatabase()));
    }

    @Test
    void a_save_without_the_state_at_version_0_is_refused_naming_the_instance_and_stores_nothing() {
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<OrderState> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, OrderState.class);
        SagaEnvelope<OrderState> envelope = SagaDocumentFixtures.coreActiveWithTimers();
        StoredSaga insert = SagaCodec.of(store.stateCodec(), null).encodeWithoutState(envelope);

        assertThatThrownBy(() -> store.compareAndSaveWithoutState(insert, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(envelope.sagaId())
                .hasMessageContaining("compareAndSave");
        assertThat(mongoOperations.findAll(Document.class, COLLECTION)).isEmpty();
    }

    @Test
    void the_envelope_level_save_without_the_state_at_version_0_inserts_the_whole_instance() {
        MongoOperations mongoOperations = mongoOperations();
        SpringMongoSagaStateStore<OrderState> store = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, OrderState.class);
        SagaEnvelope<OrderState> envelope = SagaDocumentFixtures.coreActiveWithTimers();

        boolean saved = SagaEnvelopes.of(store, null).compareAndSaveWithoutState(envelope.sagaId(), envelope, 0);

        assertThat(saved).isTrue();
        assertThat(SagaEnvelopes.of(store, null).find(envelope.sagaId())).contains(envelope);
    }

    @Test
    void a_store_given_a_converter_reads_a_flow_state_whatever_state_type_it_was_declared_with() {
        MongoOperations mongoOperations = mongoOperations();
        SagaEnvelope<FlowState<ReviewEvent>> expected = SagaDocumentFixtures.flowActive();
        SpringMongoSagaStateStore<FlowState<ReviewEvent>> writer = flowStore(mongoOperations);
        SagaEnvelopes.of(writer, SagaDocumentFixtures.reviewEventConverter()).compareAndSave(expected.sagaId(), expected, 0);
        SpringMongoSagaStateStore<Object> reader = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, Object.class, SagaDocumentFixtures.reviewEventConverter());

        SagaEnvelope<Object> read = SagaEnvelopes.of(reader, SagaDocumentFixtures.reviewEventConverter()).find(expected.sagaId()).orElseThrow();

        assertThat(read.state()).isEqualTo(expected.state());
        assertThat(read.status()).isEqualTo(SagaStatus.ACTIVE);
    }

    @Test
    void a_store_without_a_converter_leaves_the_received_events_of_a_stored_state_as_they_are_stored() {
        MongoOperations mongoOperations = mongoOperations();
        SagaEnvelope<FlowState<ReviewEvent>> expected = SagaDocumentFixtures.flowActive();
        SagaEnvelopes.of(flowStore(mongoOperations), SagaDocumentFixtures.reviewEventConverter()).compareAndSave(expected.sagaId(), expected, 0);
        SpringMongoSagaStateStore<Object> reader = new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, Object.class);

        StoredSaga stored = reader.find(expected.sagaId()).orElseThrow();

        Object state = stored.encoded().fields().get(SagaCodec.STATE);
        assertThat(((Map<?, ?>) state).get(SagaCodec.FLOW_RECEIVED)).asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.LIST)
                .isNotEmpty().allSatisfy(event -> assertThat(event).isInstanceOf(String.class));
    }

    @Test
    void the_store_refuses_a_flow_state_type_without_a_converter() {
        MongoOperations mongoOperations = mongoOperations();

        assertThatThrownBy(() -> new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, rawFlowStateType()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("CloudEventConverter");
    }

    @Nested
    class activations {

        private static final Instant FAR_FUTURE = Instant.parse("9999-01-01T00:00:00Z");

        private final MongoOperations mongoOperations = mongoOperations();

        @Test
        void a_store_holding_no_instance_activates_a_saga_as_replaying_history() {
            assertThat(store().activate("orders"))
                    .as("a saga that has applied nothing has no live delivery to keep, so its replay is history")
                    .isEqualTo(SagaActivation.HISTORY);
        }

        @Test
        void a_store_holding_a_saga_instance_activates_a_saga_as_live() {
            saveAnInstance(store());

            assertThat(store().activate("orders"))
                    .as("an instance saved before activations were recorded may still owe commands, so the saga is live")
                    .isEqualTo(SagaActivation.LIVE);
        }

        @Test
        void the_recorded_activation_is_what_a_new_store_over_the_same_collection_answers() {
            SpringMongoSagaStateStore<OrderState> first = store();
            first.activate("orders");
            saveAnInstance(first);

            assertThat(store().activate("orders"))
                    .as("a restart in the middle of the first replay must go on folding history, although an instance exists by then")
                    .isEqualTo(SagaActivation.HISTORY);
        }

        @Test
        void going_live_is_what_every_later_activation_answers() {
            SpringMongoSagaStateStore<OrderState> first = store();
            first.activate("orders");

            first.goLive("orders");

            assertThat(first.activate("orders"))
                    .as("the store that recorded going live must answer it")
                    .isEqualTo(SagaActivation.LIVE);
            assertThat(store().activate("orders"))
                    .as("a restart after going live must never treat a replayed event as history again")
                    .isEqualTo(SagaActivation.LIVE);
        }

        @Test
        void the_activations_of_two_subscriptions_in_one_collection_are_independent() {
            SpringMongoSagaStateStore<OrderState> store = store();
            store.activate("orders");

            assertThat(store.activate("payments"))
                    .as("another subscription's activation record is not a saga instance")
                    .isEqualTo(SagaActivation.HISTORY);

            store.goLive("orders");

            assertThat(store().activate("payments"))
                    .as("one subscription going live must not take another one live")
                    .isEqualTo(SagaActivation.HISTORY);
        }

        @Test
        void no_read_of_saga_instances_returns_the_activation_record() {
            SpringMongoSagaStateStore<OrderState> store = store();
            store.activate("orders");
            store.goLive("orders");
            SagaEnvelope<OrderState> instance = saveAnInstance(store);

            assertThat(store.find("orders"))
                    .as("the subscription id of an activation record must not be found as a saga id")
                    .isEmpty();
            for (SagaStatus status : SagaStatus.values()) {
                assertThat(store.findByStatus(status, FAR_FUTURE, 10))
                        .as("the activation record must not be listed as an instance with status %s", status)
                        .extracting(StoredSaga::sagaId)
                        .containsExactlyElementsOf(status == instance.status() ? List.of(instance.sagaId()) : List.of());
            }
            assertThat(store.findWithDueTimers(FAR_FUTURE, 10))
                    .as("the activation record must not be handed to the timer poll")
                    .extracting(StoredSaga::sagaId)
                    .containsExactly(instance.sagaId());
        }

        private SpringMongoSagaStateStore<OrderState> store() {
            return new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, OrderState.class);
        }

        private SagaEnvelope<OrderState> saveAnInstance(SpringMongoSagaStateStore<OrderState> store) {
            SagaEnvelope<OrderState> envelope = SagaDocumentFixtures.coreActiveWithTimers();
            assertThat(SagaEnvelopes.of(store, null).compareAndSave(envelope.sagaId(), envelope, 0)).isTrue();
            return envelope;
        }
    }

    private static SpringMongoSagaStateStore<FlowState<ReviewEvent>> flowStore(MongoOperations mongoOperations) {
        return new SpringMongoSagaStateStore<>(mongoOperations, COLLECTION, rawFlowStateType(), SagaDocumentFixtures.reviewEventConverter());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Class<FlowState<ReviewEvent>> rawFlowStateType() {
        return (Class) FlowState.class;
    }
}
