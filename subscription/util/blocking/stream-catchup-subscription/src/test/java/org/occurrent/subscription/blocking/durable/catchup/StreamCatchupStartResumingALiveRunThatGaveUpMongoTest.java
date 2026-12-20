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

package org.occurrent.subscription.blocking.durable.catchup;

import com.mongodb.ConnectionString;
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoCheckpointStorage;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModelConfig;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.THROWABLE;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupStartResumingALiveRunThatGaveUpMongoTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final AtomicBoolean changeStreamsFail = new AtomicBoolean();
    private final List<Throwable> thrownOnTheDispatcher = new CopyOnWriteArrayList<>();
    private final AtomicBoolean replaceTheRunAtTheStartupCheck = new AtomicBoolean();
    private final AtomicBoolean replacementMade = new AtomicBoolean();
    private final CountDownLatch replacementInstalled = new CountDownLatch(1);
    private final AtomicBoolean changeStreamsHeld = new AtomicBoolean();
    private final CountDownLatch changeStreamsReleased = new CountDownLatch(1);
    private final String subscriptionId = UUID.randomUUID().toString();

    private MongoClient mongoClient;
    private ExecutorService dispatcher;
    private MongoDatabase database;
    private MongoEventStore eventStore;
    private NativeMongoSubscriptionModel liveDelegate;
    private StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        String databaseName = requireNonNull(connectionString.getDatabase());
        String collectionName = requireNonNull(connectionString.getCollection());
        database = mongoClient.getDatabase(databaseName);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        eventStore = new MongoEventStore(mongoClient, databaseName, collectionName, eventStoreConfig);
        dispatcher = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable);
            thread.setUncaughtExceptionHandler((t, throwable) -> {
                if (replaceTheRunAtTheStartupCheck.get()) {
                    try {
                        replacementInstalled.await(10, SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                thrownOnTheDispatcher.add(throwable);
            });
            return thread;
        });
        liveDelegate = new NativeMongoSubscriptionModel(database, collectionRefusingChangeStreamsWhileFlagged(database.getCollection(collectionName)),
                TimeRepresentation.RFC_3339_STRING, dispatcher,
                NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)).maxAttempts(2))) {
            @Override
            public boolean hasStoppedOpening(String id, Subscription resumed) {
                if (replaceTheRunAtTheStartupCheck.get() && replacementMade.compareAndSet(false, true)) {
                    try {
                        await("the run start(true) waits for gave up opening its change stream").atMost(10, SECONDS).until(() -> super.hasStoppedOpening(id, resumed));
                        CompletableFuture.runAsync(() -> {
                            changeStreamsFail.set(false);
                            changeStreamsHeld.set(true);
                            pauseSubscription(id);
                            resumeSubscription(id);
                        }).orTimeout(10, SECONDS).join();
                    } finally {
                        replacementInstalled.countDown();
                    }
                }
                return super.hasStoppedOpening(id, resumed);
            }
        };
        catchup = new StreamCatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void shutdown() {
        replacementInstalled.countDown();
        changeStreamsReleased.countDown();
        if (catchup != null) {
            catchup.shutdown();
        }
        if (dispatcher != null) {
            dispatcher.shutdownNow();
        }
        if (mongoClient != null) {
            mongoClient.close();
        }
    }

    @Test
    void start_returns_once_the_live_delegate_gave_up_opening_the_change_stream_of_a_subscription_it_resumes() {
        // Given a live subscription stopped with the model, whose next change streams cannot be opened
        catchup.subscribe(subscriptionId, StartAt.now(), event -> {
        }).waitUntilStarted();
        catchup.stop();
        changeStreamsFail.set(true);

        // When
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> catchup.start(true));

        // Then
        assertThat(start).as("start(true) once the live delegate gave up opening the resumed change stream").succeedsWithin(Duration.ofSeconds(10));
        await("the live delegate gives up opening the change stream").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(thrownOnTheDispatcher).singleElement(THROWABLE).isInstanceOf(MongoTimeoutException.class));
        assertThat(catchup.isRunning(subscriptionId)).as("running after the give-up").isTrue();
    }

    @Test
    void start_returns_once_another_thread_replaced_the_run_it_waits_for_by_pausing_and_resuming_the_subscription_after_the_live_delegate_gave_up_opening_its_change_stream() {
        // Given a live subscription stopped with the model, whose next change streams cannot be opened
        catchup.subscribe(subscriptionId, StartAt.now(), event -> {
        }).waitUntilStarted();
        catchup.stop();
        changeStreamsFail.set(true);

        // When the startup wait evaluates the run the live delegate resumed, the subscription is paused and resumed on the live delegate once
        // that run gave up opening its change stream, the replacement run not yet having opened its. The dispatcher records the give-up only
        // after the replacement is installed, so the run signals it stopped before its exception is recorded
        replaceTheRunAtTheStartupCheck.set(true);
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> catchup.start(true));

        // Then
        assertThat(start).as("start(true) once the run it waited for was replaced while the replacement run has not opened").succeedsWithin(Duration.ofSeconds(10));
        assertThat(replacementMade).as("the subscription was paused and resumed after the give-up").isTrue();
        await("the live delegate gives up opening the change stream").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(thrownOnTheDispatcher).singleElement(THROWABLE).isInstanceOf(MongoTimeoutException.class));
        assertThat(catchup.isRunning(subscriptionId)).as("running with the replacement run").isTrue();
    }

    @Test
    void start_returns_once_another_thread_replaced_the_run_it_waits_for_after_the_live_delegate_that_gave_up_opening_its_change_stream_sits_behind_a_durable_model() {
        // Given a live subscription behind a durable model, stopped with the model, whose next change streams cannot be opened
        catchup = new StreamCatchupSubscriptionModel(new DurableSubscriptionModel(liveDelegate, new NativeMongoCheckpointStorage(database, "checkpoints")), eventStore,
                new CatchupSubscriptionModelConfig(100));
        catchup.subscribe(subscriptionId, StartAt.now(), event -> {
        }).waitUntilStarted();
        catchup.stop();
        changeStreamsFail.set(true);

        // When the startup wait evaluates the run the durable model resumed, the subscription is paused and resumed on the model under the durable
        // one once that run gave up opening its change stream, the replacement run not yet having opened its. The dispatcher records the
        // give-up only after the replacement is installed, so the run signals it stopped before its exception is recorded
        replaceTheRunAtTheStartupCheck.set(true);
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> catchup.start(true));

        // Then
        assertThat(start).as("start(true) once the run it waited for behind a durable model was replaced while the replacement run has not opened").succeedsWithin(Duration.ofSeconds(10));
        assertThat(replacementMade).as("the subscription was paused and resumed after the give-up").isTrue();
        await("the live delegate gives up opening the change stream").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(thrownOnTheDispatcher).singleElement(THROWABLE).isInstanceOf(MongoTimeoutException.class));
        assertThat(catchup.isRunning(subscriptionId)).as("running with the replacement run").isTrue();
    }

    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionRefusingChangeStreamsWhileFlagged(MongoCollection<Document> collection) {
        return (MongoCollection<Document>) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
            if (method.getName().equals("watch") && changeStreamsFail.get()) {
                throw new MongoTimeoutException("Change streams cannot be opened");
            }
            if (method.getName().equals("watch") && changeStreamsHeld.get()) {
                changeStreamsReleased.await(30, SECONDS);
            }
            try {
                return method.invoke(collection, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }
}
