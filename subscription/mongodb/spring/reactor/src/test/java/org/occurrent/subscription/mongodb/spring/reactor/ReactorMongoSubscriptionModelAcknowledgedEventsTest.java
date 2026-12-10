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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonBinarySubType;
import org.bson.UuidRepresentation;
import org.bson.types.Binary;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.condition.Condition;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.DcbSubscriptionFilter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Key;
import org.occurrent.subscription.internal.CheckpointCandidate;
import org.occurrent.subscription.internal.GoverningCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.spring.internal.ApplyFilterToChangeStreamOptionsBuilder;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.core.aggregation.AggregationOperationContext;
import org.springframework.data.mongodb.core.aggregation.FieldLookupPolicy;
import org.springframework.data.mongodb.core.aggregation.TypeBasedAggregationOperationContext;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.convert.QueryMapper;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A subscription started from a checkpoint a durable subscription read back with the events its catch-up acknowledged
 * next to it, see ADR 192. The live copy of an acknowledged event is not delivered, the checkpoint stored for an event
 * delivered before it still holds it, and the one stored for an event after it is the plain position.
 */
@Timeout(30)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorMongoSubscriptionModelAcknowledgedEventsTest {

    private static final String SUBSCRIPTION_ID = "acknowledging";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private MongoClient mongoClient;
    private ReactiveMongoTemplate template;
    private ReactorMongoSubscriptionModel subscriptionModel;
    private ReactorMongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        String database = requireNonNull(connectionString.getDatabase());
        template = new ReactiveMongoTemplate(mongoClient, database);
        String eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new ReactorMongoSubscriptionModel(template, eventCollection, TimeRepresentation.RFC_3339_STRING);
        EventStoreConfig config = new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, database)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        eventStore = new ReactorMongoEventStore(template, config);
    }

    @AfterEach
    void shut_down() {
        subscriptionModel.shutdown();
        mongoClient.close();
    }

    @Test
    void an_event_before_the_acknowledged_one_stores_it_and_an_event_after_it_stores_the_plain_position() {
        // Given
        Checkpoint beforeTheEvents = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        CloudEvent a = event("a");
        CloudEvent b = event("b");
        CloudEvent c = event("c");
        AcknowledgedEvidence acknowledgedB = AcknowledgedEvidence.none(subscriptionModel.acknowledgementScope(SUBSCRIPTION_ID, "stream", null)).with(Key.of(b), 10);
        StartAt readByADurableSubscription = GoverningCheckpoint.governing(StartAt.checkpoint(AcknowledgedCheckpoint.of(beforeTheEvents, acknowledgedB)), SUBSCRIPTION_ID);
        eventStore.write("stream", Flux.just(a, b, c)).block(Duration.ofSeconds(10));
        List<String> delivered = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, null, readByADurableSubscription, cloudEvent -> Mono.deferContextual(context -> {
            String stored = context.<CheckpointCandidate>getOrEmpty(CheckpointCandidate.CONTEXT_KEY)
                    .filter(candidate -> candidate.isFor(cloudEvent))
                    .map(CheckpointCandidate::checkpoint)
                    .map(ReactorMongoSubscriptionModelAcknowledgedEventsTest::describe)
                    .orElseGet(() -> describe(CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent)));
            delivered.add(cloudEvent.getId() + " stores " + stored);
            return Mono.empty();
        }));
        subscription.waitUntilStarted(Duration.ofSeconds(10)).block();

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(delivered).hasSize(2));
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(delivered).containsExactly("a stores a resume token with [b]", "c stores a plain resume token"));
    }

    @Nested
    class A_filter_whose_values_come_from_a_set {

        @Test
        void restarts_from_the_checkpoint_stored_with_it_when_the_set_is_iterated_in_another_order() {
            // Given
            SubscriptionFilter storedWith = typeIn(new LinkedHashSet<>(List.of("Something", "Other")));
            SubscriptionFilter restartedWith = typeIn(new LinkedHashSet<>(List.of("Other", "Something")));
            assertThat(rendered(restartedWith)).as("the two filters render in different orders").isNotEqualTo(rendered(storedWith));
            Checkpoint beforeTheEvents = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
            CloudEvent a = event("a");
            CloudEvent b = event("b");
            CloudEvent c = event("c");
            StartAt acknowledgedB = startAtWithAcknowledged(beforeTheEvents, storedWith, b);
            eventStore.write("stream", Flux.just(a, b, c)).block(Duration.ofSeconds(10));
            List<String> delivered = new CopyOnWriteArrayList<>();

            // When
            assertThatCode(() -> subscribeTo(restartedWith, acknowledgedB, delivered).waitUntilStarted(Duration.ofSeconds(10)).block()).doesNotThrowAnyException();

            // Then
            await().atMost(Duration.ofSeconds(10)).until(() -> delivered.contains("c"));
            assertThat(delivered).containsExactly("a", "c");
        }

        @Test
        void restarts_from_the_checkpoint_stored_with_it_when_the_alternatives_of_a_dcb_criteria_come_from_a_set_iterated_in_another_order() {
            // Given
            DcbSubscriptionFilter storedWith = dcbAnyOf(new LinkedHashSet<>(List.of(DcbCriteria.type("Something"), DcbCriteria.type("Other"))));
            DcbSubscriptionFilter restartedWith = dcbAnyOf(new LinkedHashSet<>(List.of(DcbCriteria.type("Other"), DcbCriteria.type("Something"))));
            assertThat(rendered(restartedWith)).as("the two filters render in different orders").isNotEqualTo(rendered(storedWith));
            Checkpoint beforeTheEvents = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
            StartAt acknowledgedB = startAtWithAcknowledged(beforeTheEvents, storedWith, event("b"));

            // When
            assertThatCode(() -> subscribeTo(restartedWith, acknowledgedB, new CopyOnWriteArrayList<>()).waitUntilStarted(Duration.ofSeconds(10)).block()).doesNotThrowAnyException();

            // Then
            assertThat(subscriptionModel.isRunning(SUBSCRIPTION_ID)).isTrue();
        }

        private static SubscriptionFilter typeIn(Set<String> types) {
            return StreamSubscriptionFilter.filter(Filter.type(Condition.in(types)));
        }

        private static DcbSubscriptionFilter dcbAnyOf(Set<? extends DcbCriteria> alternatives) {
            return DcbSubscriptionFilter.filter(DcbCriteria.anyOf(alternatives));
        }

        private StartAt startAtWithAcknowledged(Checkpoint cursor, SubscriptionFilter storedWith, CloudEvent acknowledged) {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(subscriptionModel.acknowledgementScope(SUBSCRIPTION_ID, "stream", storedWith)).with(Key.of(acknowledged), 10);
            return GoverningCheckpoint.governing(StartAt.checkpoint(AcknowledgedCheckpoint.of(cursor, evidence)), SUBSCRIPTION_ID);
        }

        private Subscription subscribeTo(SubscriptionFilter filter, StartAt startAt, List<String> delivered) {
            return subscriptionModel.subscribe(SUBSCRIPTION_ID, filter, startAt, cloudEvent -> {
                delivered.add(cloudEvent.getId());
                return Mono.empty();
            });
        }

        // The pipeline the filter makes for the change stream
        private String rendered(SubscriptionFilter filter) {
            MongoConverter converter = template.getConverter();
            AggregationOperationContext context = new TypeBasedAggregationOperationContext(Object.class, converter.getMappingContext(), new QueryMapper(converter), FieldLookupPolicy.relaxed());
            return ApplyFilterToChangeStreamOptionsBuilder.changeStreamPipeline(TimeRepresentation.RFC_3339_STRING, filter, context).toString();
        }
    }

    @Nested
    class Events_acknowledged_past_the_size_a_checkpoint_stores {

        private static final int ACKNOWLEDGED = 400;

        @Test
        void are_all_suppressed_when_the_change_stream_delivers_them() {
            // Given
            Checkpoint beforeTheEvents = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
            List<CloudEvent> acknowledged = new ArrayList<>();
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(subscriptionModel.acknowledgementScope(SUBSCRIPTION_ID, "stream", null));
            for (int i = 0; i < ACKNOWLEDGED; i++) {
                CloudEvent event = event(String.format("e%03d", i) + "x".repeat(200));
                acknowledged.add(event);
                evidence = evidence.with(Key.of(event), Integer.MAX_VALUE);
            }
            StartAt handedOver = GoverningCheckpoint.governing(StartAt.checkpoint(AcknowledgedCheckpoint.of(beforeTheEvents, evidence)), SUBSCRIPTION_ID);
            List<CloudEvent> written = new ArrayList<>();
            written.add(event("first"));
            written.addAll(acknowledged);
            written.add(event("last"));
            eventStore.write("stream", Flux.fromIterable(written)).block(Duration.ofSeconds(20));
            List<String> delivered = new CopyOnWriteArrayList<>();
            List<Integer> storedEvidenceLengths = new CopyOnWriteArrayList<>();

            // When
            Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, null, handedOver, cloudEvent -> Mono.deferContextual(context -> {
                Checkpoint stored = context.<CheckpointCandidate>getOrEmpty(CheckpointCandidate.CONTEXT_KEY)
                        .filter(candidate -> candidate.isFor(cloudEvent))
                        .map(CheckpointCandidate::checkpoint)
                        .orElseGet(() -> CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent));
                storedEvidenceLengths.add(AcknowledgedCheckpoint.encodedEvidenceIn(stored.asString()).map(String::length).orElse(0));
                delivered.add(cloudEvent.getId().substring(0, Math.min(5, cloudEvent.getId().length())));
                return Mono.empty();
            }));
            subscription.waitUntilStarted(Duration.ofSeconds(10)).block();

            // Then
            await().atMost(Duration.ofSeconds(20)).until(() -> delivered.contains("last"));
            assertThat(delivered).as("the events delivered").containsExactly("first", "last");
            assertThat(storedEvidenceLengths.getFirst()).as("the encoded evidence stored for the first event").isPositive().isLessThanOrEqualTo(AcknowledgedEvidence.MAX_ENCODED_LENGTH);
            assertThat(storedEvidenceLengths.getLast()).as("the encoded evidence stored for the last event").isZero();
        }
    }

    @Nested
    class A_filter_with_a_uuid_operand_on_a_java_legacy_client {

        @Test
        void is_refused_from_the_checkpoint_stored_with_it_when_it_restarts_with_the_same_uuid_as_a_subtype_4_binary() {
            // Given
            ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
            MongoClient legacyClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).uuidRepresentation(UuidRepresentation.JAVA_LEGACY).build());
            ReactorMongoSubscriptionModel legacyModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(legacyClient, requireNonNull(connectionString.getDatabase())),
                    "events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING);
            try {
                UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
                ByteBuffer standardOrder = ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits());
                SubscriptionFilter storedWith = StreamSubscriptionFilter.filter(Filter.filter("data.id", Condition.in(List.of(uuid))));
                SubscriptionFilter restartedWith = StreamSubscriptionFilter.filter(Filter.filter("data.id", Condition.in(List.of(new Binary(BsonBinarySubType.UUID_STANDARD, standardOrder.array())))));
                Checkpoint beforeTheEvents = requireNonNull(legacyModel.globalCheckpoint().block(Duration.ofSeconds(10)));
                AcknowledgedEvidence evidence = AcknowledgedEvidence.none(legacyModel.acknowledgementScope(SUBSCRIPTION_ID, "stream", storedWith)).with(Key.of(event("b")), 10);
                StartAt readByADurableSubscription = GoverningCheckpoint.governing(StartAt.checkpoint(AcknowledgedCheckpoint.of(beforeTheEvents, evidence)), SUBSCRIPTION_ID);

                // When
                assertThatThrownBy(() -> legacyModel.subscribe(SUBSCRIPTION_ID, restartedWith, readByADurableSubscription, cloudEvent -> Mono.<Void>empty()).waitUntilStarted(Duration.ofSeconds(10)).block())
                        // Then
                        .as("a restart whose filter holds the UUID as a subtype 4 Binary, which a JAVA_LEGACY client sends unlike the UUID it was stored with")
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("another filter");
            } finally {
                legacyModel.shutdown();
                legacyClient.close();
            }
        }
    }

    private static String describe(Checkpoint checkpoint) {
        Checkpoint cursor = AcknowledgedCheckpoint.cursorOf(checkpoint);
        String kind = cursor instanceof MongoResumeTokenCheckpoint ? "resume token" : cursor.getClass().getSimpleName();
        return AcknowledgedCheckpoint.evidenceOf(checkpoint)
                .map(evidence -> "a " + kind + " with " + evidence.keys().stream().map(Key::id).toList())
                .orElse("a plain " + kind);
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("Something")
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }
}
