/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.subscription.reactor.durable;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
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
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.time.ZoneOffset.UTC;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A dynamic {@code StartAt} is application code. When it blocks for one subscription of a durable model that drives
 * its subscriptions itself, the other subscriptions of the model must still receive events.
 */
@Testcontainers
@Timeout(20)
class ReactorDurableSubscriptionModelFaultyStartDoesNotBlockOtherSubscriptionsTest {

    private static final Duration WAIT = Duration.ofSeconds(2);
    // Longer than WAIT, so that the blocked callback can't return while a test still waits for a delivery
    private static final Duration LONGEST_BLOCK = Duration.ofSeconds(8);

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion()
                    .withReuse(true);

    private final Map<String, CountDownLatch> deliveries = Map.of("first", new CountDownLatch(1), "second", new CountDownLatch(1));
    private final AtomicBoolean modelIsStarting = new AtomicBoolean();
    private final AtomicReference<String> faultyId = new AtomicReference<>();
    private final CountDownLatch faultReached = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    private MongoClient mongoClient;
    private ReactorMongoSubscriptionModel mongoModel;
    private ReactorMongoEventStore eventStore;
    private ReactorDurableSubscriptionModel subscriptionModel;

    @BeforeEach
    void createModelAndEventStore() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".durablefaultystart");
        String database = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        ReactiveMongoTemplate mongoTemplate = new ReactiveMongoTemplate(mongoClient, database);
        String eventCollection = "events-" + UUID.randomUUID();
        mongoModel = new ReactorMongoSubscriptionModel(mongoTemplate, eventCollection, TimeRepresentation.RFC_3339_STRING);
        subscriptionModel = new ReactorDurableSubscriptionModel(new FeedOnly(mongoModel), new InMemoryCheckpointStorage());
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollection)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, database)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .build();
        eventStore = new ReactorMongoEventStore(mongoTemplate, eventStoreConfig);
    }

    @AfterEach
    void shutdown() {
        release.countDown();
        subscriptionModel.shutdown();
        mongoModel.shutdown();
        mongoClient.close();
    }

    @Test
    void every_subscription_receives_the_event_when_no_start_callback_is_faulty() throws InterruptedException {
        // Given
        subscribeBothWhileStopped(() -> {
        });

        // When
        Thread starter = startInBackground();
        starter.join(WAIT.toMillis());
        writeEvent();

        // Then
        assertThat(deliveries.get("first").await(WAIT.toMillis(), MILLISECONDS)).as("first received the event").isTrue();
        assertThat(deliveries.get("second").await(WAIT.toMillis(), MILLISECONDS)).as("second received the event").isTrue();
    }

    @Test
    void a_blocked_start_callback_does_not_keep_another_subscription_from_receiving_events() throws InterruptedException {
        // Given
        subscribeBothWhileStopped(this::blockUntilReleased);

        // When
        Thread starter = startInBackground();
        try {
            assertThat(faultReached.await(WAIT.toMillis(), MILLISECONDS)).as("a start callback is blocked").isTrue();
            writeEvent();

            // Then
            String healthy = faultyId.get().equals("first") ? "second" : "first";
            assertThat(deliveries.get(healthy).await(WAIT.toMillis(), MILLISECONDS))
                    .as("healthy subscription '%s' received the event (isRunning=%s)", healthy, subscriptionModel.isRunning(healthy))
                    .isTrue();
        } finally {
            release.countDown();
            starter.join(WAIT.toMillis());
        }
    }

    // The faulty subscription is the one that start(true) asks for its position first, whatever order it uses
    private void subscribeBothWhileStopped(Runnable fault) {
        StartAt beforeWrite = StartAt.checkpoint(requireNonNull(mongoModel.globalCheckpoint().block(WAIT)));
        subscriptionModel.stop();
        deliveries.forEach((id, delivery) -> {
            StartAt startAt = StartAt.dynamic(() -> {
                if (modelIsStarting.get()) {
                    faultyId.compareAndSet(null, id);
                    if (id.equals(faultyId.get())) {
                        faultReached.countDown();
                        fault.run();
                    }
                }
                return beforeWrite;
            });
            subscriptionModel.subscribe(id, startAt, __ -> {
                delivery.countDown();
                return Mono.empty();
            });
        });
    }

    private Thread startInBackground() {
        modelIsStarting.set(true);
        Thread thread = new Thread(() -> subscriptionModel.start(true), "model-starter");
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private void blockUntilReleased() {
        try {
            release.await(LONGEST_BLOCK.toMillis(), MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private void writeEvent() {
        CloudEvent event = CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(URI.create("urn:occurrent:test"))
                .withType("NameDefined")
                .withTime(OffsetDateTime.now(UTC))
                .build();
        eventStore.write("stream", 0, Flux.just(event)).block(WAIT);
    }

    // Only the feed, so the durable model drives its subscriptions itself
    private static final class FeedOnly implements CheckpointAwareSubscriptionModel {
        private final ReactorMongoSubscriptionModel model;

        private FeedOnly(ReactorMongoSubscriptionModel model) {
            this.model = model;
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return model.subscribe(filter, startAt);
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return model.globalCheckpoint();
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return model.globalCheckpointAsOfNow();
        }
    }
}
