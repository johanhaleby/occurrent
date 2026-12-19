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

package org.occurrent.subscription.mongodb.spring.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A subscription made at {@link StartAt#now()} on a stopped model is held paused, and the position of the present is
 * the one MongoDB reports when subscribe is called, not the one it reports when the executor gets round to asking.
 * The executor here holds every task it is given, so an event written right after subscribe returns is written before
 * any question the executor would have asked.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoSubscriptionModelStartAtNowWhileStoppedTest {

    private static final String DATABASE = "startatnowwhilestopped";

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private final HeldExecutor executor = new HeldExecutor();
    private final List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
    private MongoClient mongoClient;
    private MongoTemplate mongoTemplate;
    private String eventCollectionName;
    private SpringMongoSubscriptionModel model;

    @BeforeEach
    void create_instances() {
        mongoClient = MongoClients.create(new ConnectionString(mongoDBContainer.getReplicaSetUrl(DATABASE)));
        mongoTemplate = new MongoTemplate(mongoClient, DATABASE);
        eventCollectionName = "events-" + UUID.randomUUID();
    }

    @AfterEach
    void shut_down() {
        FailPoint.off(mongoClient);
        executor.release();
        if (model != null) {
            model.shutdown();
        }
        executor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void an_event_written_right_after_subscribe_returns_at_now_on_a_stopped_model_is_delivered_once_the_model_starts() {
        // Given
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(100)));
        model.subscribe(UUID.randomUUID().toString(), StartAt.now(), delivered::add);
        CloudEvent event = anEvent();

        // When
        eventStore().write(UUID.randomUUID().toString(), 0, List.of(event));
        executor.release();
        model.start(true);

        // Then
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId).containsExactly(event.getId()));
    }

    @Test
    void an_event_written_right_after_subscribe_paused_returns_at_now_is_delivered_once_the_subscription_resumes() {
        // Given
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(100)));
        String subscriptionId = UUID.randomUUID().toString();
        model.subscribePaused(subscriptionId, null, StartAt.now(), delivered::add);
        CloudEvent event = anEvent();

        // When
        eventStore().write(UUID.randomUUID().toString(), 0, List.of(event));
        executor.release();
        model.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(15));

        // Then
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId).containsExactly(event.getId()));
    }

    @Test
    void cancelling_a_paused_subscription_whose_attempt_at_the_present_failed_returns_without_waiting_for_the_retries() {
        // Given
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(100)));
        executor.release();
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.ALWAYS_ON);
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = assertTimeoutPreemptively(Duration.ofSeconds(30), () -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));

        // When
        long startedAt = System.nanoTime();
        model.cancelSubscription(subscriptionId);
        Duration cancelTook = Duration.ofNanos(System.nanoTime() - startedAt);

        // Then
        assertThat(subscription).as("subscription returned while the attempt at the present failed").isNotNull();
        assertThat(cancelTook).as("time the cancel took").isLessThan(Duration.ofSeconds(5));
        assertThat(model.subscriptionIds()).as("subscriptions left after the cancel").doesNotContain(subscriptionId);
    }

    private SpringMongoSubscriptionModel modelWith(RetryStrategy retryStrategy) {
        return new SpringMongoSubscriptionModel(mongoTemplate, SpringMongoSubscriptionModelConfig.withConfig(eventCollectionName, TimeRepresentation.RFC_3339_STRING)
                .retryStrategy(retryStrategy).autoStartup(false).executor(executor));
    }

    private SpringMongoEventStore eventStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollectionName)
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, DATABASE)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .build();
        return new SpringMongoEventStore(mongoTemplate, config);
    }

    private static CloudEvent anEvent() {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(URI.create("urn:occurrent:test"))
                .withType("SomethingHappened")
                .withTime(OffsetDateTime.now().truncatedTo(ChronoUnit.MILLIS))
                .build();
    }

    /**
     * Holds every task it is given until {@link #release()}, then runs the held ones and every later one on a thread
     * of its own, so the model works as it would on a plain cached pool once the test lets it.
     */
    private static final class HeldExecutor extends ThreadPoolExecutor {
        private final List<Runnable> held = new ArrayList<>();
        private boolean holding = true;

        HeldExecutor() {
            super(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>());
        }

        @Override
        public void execute(Runnable task) {
            synchronized (this) {
                if (holding) {
                    held.add(task);
                    return;
                }
            }
            super.execute(task);
        }

        void release() {
            List<Runnable> toRun;
            synchronized (this) {
                holding = false;
                toRun = new ArrayList<>(held);
                held.clear();
            }
            for (Runnable task : toRun) {
                super.execute(task);
            }
        }
    }
}
