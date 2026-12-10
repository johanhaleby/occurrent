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
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Key;
import org.occurrent.subscription.internal.CheckpointCandidate;
import org.occurrent.subscription.internal.GoverningCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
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
    private ReactorMongoSubscriptionModel subscriptionModel;
    private ReactorMongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        String database = requireNonNull(connectionString.getDatabase());
        ReactiveMongoTemplate template = new ReactiveMongoTemplate(mongoClient, database);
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
