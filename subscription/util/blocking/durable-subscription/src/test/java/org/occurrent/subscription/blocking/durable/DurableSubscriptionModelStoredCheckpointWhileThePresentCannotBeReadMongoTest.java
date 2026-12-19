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

package org.occurrent.subscription.blocking.durable;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModelConfig;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.RFC_3339_STRING;
import static org.occurrent.tck.ConformanceEvents.event;

/**
 * A {@link DurableSubscriptionModel} over a {@code NativeMongoSubscriptionModel}, with a checkpoint stored for the
 * subscription and MongoDB failing every ping, which is how the MongoDB model asks where the present is. The durable
 * model hands the MongoDB model a dynamic start that resolves to the stored checkpoint, which needs no present, so the
 * subscription opens there and consumes what was written after it.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class DurableSubscriptionModelStoredCheckpointWhileThePresentCannotBeReadMongoTest {

    private static final String DATABASE = "durablestoredcheckpointnopresent";
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final int BAD_VALUE = 2;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    private final ExecutorThatKnowsWhenItIsIdle executor = new ExecutorThatKnowsWhenItIsIdle();
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final List<CloudEvent> handled = new CopyOnWriteArrayList<>();
    private MongoClient mongoClient;
    private MongoEventStore eventStore;
    private NativeMongoSubscriptionModel nativeModel;
    private DurableSubscriptionModel durable;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(DATABASE));
        mongoClient = MongoClients.create(connectionString);
        MongoDatabase database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        MongoCollection<Document> eventCollection = database.getCollection("events-" + UUID.randomUUID());
        eventStore = new MongoEventStore(mongoClient, database, eventCollection, new EventStoreConfig(RFC_3339_STRING));
        nativeModel = new NativeMongoSubscriptionModel(database, eventCollection, RFC_3339_STRING, executor,
                NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(2)));
        durable = new DurableSubscriptionModel(nativeModel, storage);
    }

    @AfterEach
    void shut_down() {
        pingsAnswered();
        durable.shutdown();
        nativeModel.shutdown();
        executor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void a_subscription_made_on_a_stopped_model_while_the_present_cannot_be_read_consumes_the_events_after_its_stored_checkpoint_once_the_model_starts() {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        storage.save(subscriptionId, aCheckpointWithAnEventWrittenAfterIt());
        nativeModel.stop();
        pingsFail();
        durable.subscribe(subscriptionId, handled::add);
        await().atMost(TIMEOUT).until(executor::isIdle);
        pingsAnswered();

        // When
        Throwable thrown = catchThrowable(() -> durable.start(true));

        // Then
        assertThat(thrown).as("thrown by start").isNull();
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly("written-after-the-checkpoint"));
    }

    @Test
    void a_subscription_made_on_a_running_model_whose_retry_strategy_gives_up_asking_for_the_present_consumes_the_events_after_its_stored_checkpoint() {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        storage.save(subscriptionId, aCheckpointWithAnEventWrittenAfterIt());
        pingsFail();

        // When
        durable.subscribe(subscriptionId, handled::add);

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly("written-after-the-checkpoint"));
    }

    private Checkpoint aCheckpointWithAnEventWrittenAfterIt() {
        List<CloudEvent> seen = new CopyOnWriteArrayList<>();
        String helperId = UUID.randomUUID().toString();
        nativeModel.subscribe(helperId, StartAt.now(), seen::add).waitUntilStarted(TIMEOUT);
        eventStore.write("stream", List.of(event("written-before-the-checkpoint", "SomethingHappened")));
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(seen).isNotEmpty());
        nativeModel.cancelSubscription(helperId);
        eventStore.write("stream", List.of(event("written-after-the-checkpoint", "SomethingHappened")));
        return CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(seen.getFirst());
    }

    private void pingsFail() {
        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                .append("data", new Document("failCommands", List.of("ping")).append("errorCode", BAD_VALUE)));
    }

    private void pingsAnswered() {
        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
    }

    /**
     * A cached pool that tells whether every task it was given has ended, so a test can wait for what the model handed
     * it without knowing whether it handed it anything.
     */
    private static final class ExecutorThatKnowsWhenItIsIdle extends ThreadPoolExecutor {
        private final AtomicInteger unfinished = new AtomicInteger();

        ExecutorThatKnowsWhenItIsIdle() {
            super(0, Integer.MAX_VALUE, 60, SECONDS, new SynchronousQueue<>());
        }

        @Override
        public void execute(Runnable task) {
            unfinished.incrementAndGet();
            try {
                super.execute(task);
            } catch (RuntimeException e) {
                unfinished.decrementAndGet();
                throw e;
            }
        }

        @Override
        protected void afterExecute(Runnable task, Throwable thrown) {
            unfinished.decrementAndGet();
        }

        boolean isIdle() {
            return unfinished.get() == 0;
        }
    }
}
