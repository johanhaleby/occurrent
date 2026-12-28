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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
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
 * A dynamic {@code StartAt} is application code. When it blocks or throws for one subscription, the other subscriptions
 * of the model must still receive events and respond to lifecycle calls.
 */
@Testcontainers
@Timeout(20)
class ReactorMongoSubscriptionModelFaultyStartDoesNotBlockOtherSubscriptionsTest {

    private static final Duration WAIT = Duration.ofSeconds(2);
    // Longer than WAIT, so that the blocked callback can't return while a test still waits for a delivery
    private static final Duration LONGEST_BLOCK = Duration.ofSeconds(8);
    // After another subscription received the same event, so a change stream opened by mistake would have delivered it by then
    private static final Duration NOTHING_ARRIVES = Duration.ofSeconds(1);

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion()
                    .withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final Map<String, CountDownLatch> deliveries = Map.of("first", new CountDownLatch(1), "second", new CountDownLatch(1));
    private final AtomicBoolean modelIsStarting = new AtomicBoolean();
    private final AtomicReference<String> faultyId = new AtomicReference<>();
    private final CountDownLatch faultReached = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);

    private MongoClient mongoClient;
    private ReactorMongoEventStore eventStore;
    private ReactorMongoSubscriptionModel subscriptionModel;

    @BeforeEach
    void createModelAndEventStore() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactivefaultystart");
        String database = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        ReactiveMongoTemplate mongoTemplate = new ReactiveMongoTemplate(mongoClient, database);
        String eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new ReactorMongoSubscriptionModel(mongoTemplate, eventCollection, TimeRepresentation.RFC_3339_STRING);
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
            assertTheOtherSubscriptionReceivesTheEvent();
        } finally {
            release.countDown();
            starter.join(WAIT.toMillis());
        }
    }

    @Test
    void a_throwing_start_callback_does_not_keep_another_subscription_from_receiving_events() throws InterruptedException {
        // Given
        subscribeBothWhileStopped(() -> {
            throw new IllegalStateException("Faulty start callback");
        });

        // When
        Thread starter = startInBackground();
        assertThat(faultReached.await(WAIT.toMillis(), MILLISECONDS)).as("a start callback has thrown").isTrue();
        starter.join(WAIT.toMillis());
        writeEvent();

        // Then
        assertTheOtherSubscriptionReceivesTheEvent();
    }

    @Test
    void a_blocked_start_position_passed_to_resume_does_not_keep_another_subscription_from_being_paused() throws InterruptedException {
        // Given
        deliveries.keySet().forEach(id -> subscriptionModel.subscribe(id, __ -> Mono.empty()).waitUntilStarted().block(WAIT));
        subscriptionModel.pauseSubscription("first");
        StartAt blocking = StartAt.dynamic(() -> {
            faultReached.countDown();
            blockUntilReleased();
            return StartAt.now();
        });
        Thread resumer = inBackground("resumer", () -> subscriptionModel.resumeSubscription("first", blocking));
        CountDownLatch secondPaused = new CountDownLatch(1);

        try {
            assertThat(faultReached.await(WAIT.toMillis(), MILLISECONDS)).as("a start callback is blocked").isTrue();

            // When
            inBackground("pauser", () -> {
                subscriptionModel.pauseSubscription("second");
                secondPaused.countDown();
            });

            // Then
            assertThat(secondPaused.await(WAIT.toMillis(), MILLISECONDS)).as("'second' was paused").isTrue();
        } finally {
            release.countDown();
            resumer.join(WAIT.toMillis());
        }
    }

    @Test
    void a_start_position_that_answers_now_late_still_delivers_an_event_written_after_subscribe_returned() throws InterruptedException {
        // Given
        StartAt lateNow = StartAt.dynamic(() -> {
            faultReached.countDown();
            blockUntilReleased();
            return StartAt.now();
        });
        CountDownLatch subscribed = new CountDownLatch(1);
        Thread subscriber = inBackground("subscriber", () -> {
            subscribeCounting("first", lateNow);
            subscribed.countDown();
        });

        try {
            assertThat(subscribed.await(WAIT.toMillis(), MILLISECONDS)).as("subscribe(..) returned").isTrue();
            assertThat(faultReached.await(WAIT.toMillis(), MILLISECONDS)).as("the start position is being asked").isTrue();

            // When
            writeEvent();
            release.countDown();

            // Then
            assertThat(deliveries.get("first").await(WAIT.toMillis(), MILLISECONDS)).as("'first' received the event written while its start position was asked").isTrue();
        } finally {
            release.countDown();
            subscriber.join(WAIT.toMillis());
        }
    }

    @Test
    void a_subscription_cancelled_while_its_start_position_is_asked_receives_nothing_once_it_answers() throws InterruptedException {
        // Given
        CountDownLatch answered = new CountDownLatch(1);
        StartAt lateNow = StartAt.dynamic(() -> {
            faultReached.countDown();
            blockUntilReleased();
            answered.countDown();
            return StartAt.now();
        });
        Thread subscriber = inBackground("subscriber", () -> subscribeCounting("first", lateNow));

        try {
            assertThat(faultReached.await(WAIT.toMillis(), MILLISECONDS)).as("the start position is being asked").isTrue();
            subscribeCounting("second", StartAt.now()).waitUntilStarted().block(WAIT);

            // When
            subscriptionModel.cancelSubscription("first");
            writeEvent();
            release.countDown();

            // Then
            assertThat(answered.await(WAIT.toMillis(), MILLISECONDS)).as("the start position answered").isTrue();
            assertThat(deliveries.get("second").await(WAIT.toMillis(), MILLISECONDS)).as("'second' received the event").isTrue();
            assertThat(deliveries.get("first").await(NOTHING_ARRIVES.toMillis(), MILLISECONDS)).as("cancelled 'first' received the event").isFalse();
        } finally {
            release.countDown();
            subscriber.join(WAIT.toMillis());
        }
    }

    private Subscription subscribeCounting(String id, StartAt startAt) {
        return subscriptionModel.subscribe(id, startAt, __ -> {
            deliveries.get(id).countDown();
            return Mono.empty();
        });
    }

    // The faulty subscription is the one that start(true) asks for its position first, whatever order it uses
    private void subscribeBothWhileStopped(Runnable fault) {
        StartAt beforeWrite = StartAt.checkpoint(requireNonNull(subscriptionModel.globalCheckpoint().block(WAIT)));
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
        return inBackground("model-starter", () -> subscriptionModel.start(true));
    }

    private static Thread inBackground(String name, Runnable runnable) {
        Thread thread = new Thread(runnable, name);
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

    private void assertTheOtherSubscriptionReceivesTheEvent() throws InterruptedException {
        String healthy = faultyId.get().equals("first") ? "second" : "first";
        boolean received = deliveries.get(healthy).await(WAIT.toMillis(), MILLISECONDS);
        assertThat(received)
                .as("healthy subscription '%s' received the event (isRunning=%s)", healthy, subscriptionModel.isRunning(healthy))
                .isTrue();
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
}
