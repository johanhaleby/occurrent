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

package org.occurrent.subscription.mongodb.nativedriver.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import org.bson.BsonDocument;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoFilterSpecification.MongoBsonFilterSpecification;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A filter stage, the {@code asString()} of a checkpoint that is not one of the library's own, and an executor that runs
 * a task on the thread that hands it over are all application code that can wait. A subscribe runs the first two, and
 * start(true) hands the subscriptions it resumed to the executor, without the model's monitor, so a pause or a cancel of
 * another subscription and subscriptionIds() answer while that code waits.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class NativeMongoSubscriptionModelSlowCallerCodeOutsideTheMonitorTest {

    private static final String TO_PAUSE = "to-pause";
    private static final String TO_CANCEL = "to-cancel";
    private static final String SLOW = "slow";
    private static final Duration ANSWERS_WITHIN = Duration.ofSeconds(5);
    private static final Duration STARTS_WITHIN = Duration.ofSeconds(10);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final CountDownLatch theSlowCodeIsWaiting = new CountDownLatch(1);
    private final CountDownLatch theSlowCodeMayReturn = new CountDownLatch(1);
    private final List<NativeMongoSubscriptionModel> models = new CopyOnWriteArrayList<>();
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private MongoClient mongoClient;
    private MongoDatabase database;

    @BeforeEach
    void create_the_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("slowcallercode"));
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
    }

    @AfterEach
    void shut_down_without_waiting_for_a_model_that_is_stuck() {
        theSlowCodeMayReturn.countDown();
        List<CompletableFuture<Void>> shutdowns = models.stream().map(model -> runOnADaemonThread(model::shutdown)).toList();
        for (CompletableFuture<Void> shutdown : shutdowns) {
            try {
                shutdown.get(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException ignored) {
                // A model that is stuck cannot shut down, and the thread that waits for it is a daemon thread
            }
        }
        executor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void a_pause_a_cancel_and_subscription_ids_answer_while_a_subscribe_waits_in_a_filter_stage_of_its_own() {
        // Given two running subscriptions, and a filter stage that waits for the test when the model builds the pipeline from it
        NativeMongoSubscriptionModel model = modelOn(executor);
        startASubscriptionToPauseAndOneToCancel(model);
        Bson stageThatWaits = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(Class<TDocument> documentClass, CodecRegistry codecRegistry) {
                waitForTheTest();
                return new BsonDocument("$match", new BsonDocument());
            }
        };

        // When a third subscription is made with that filter on a thread of its own
        CompletableFuture<Subscription> subscribing = supplyOnADaemonThread(() -> model.subscribe(SLOW, MongoBsonFilterSpecification.filter(stageThatWaits), StartAt.now(), __ -> {
        }));

        // Then
        theOtherSubscriptionsAnswerWhileTheSlowCodeWaits(model, subscribing);
    }

    @Test
    void a_pause_a_cancel_and_subscription_ids_answer_while_a_subscribe_waits_in_the_string_of_a_custom_checkpoint() {
        // Given two running subscriptions, and a checkpoint that is not one of the library's own and waits for the test when it is asked for its string
        NativeMongoSubscriptionModel model = modelOn(executor);
        startASubscriptionToPauseAndOneToCancel(model);
        Checkpoint custom = () -> {
            waitForTheTest();
            return "custom-position";
        };

        // When a third subscription is made at that checkpoint on a thread of its own
        CompletableFuture<Subscription> subscribing = supplyOnADaemonThread(() -> model.subscribe(SLOW, StartAt.checkpoint(custom), __ -> {
        }));

        // Then
        theOtherSubscriptionsAnswerWhileTheSlowCodeWaits(model, subscribing);
    }

    @Test
    void a_pause_a_cancel_and_subscription_ids_answer_while_start_hands_a_resumed_subscription_to_an_executor_that_runs_it_on_the_calling_thread() {
        // Given a model on an executor that runs every task on the thread that hands it over, and two paused subscriptions
        NativeMongoSubscriptionModel model = modelOn(new ExecutorThatRunsEachTaskOnTheCallingThread(theSlowCodeIsWaiting));
        model.subscribePaused(TO_PAUSE, null, StartAt.now(), __ -> {
        });
        model.subscribePaused(TO_CANCEL, null, StartAt.now(), __ -> {
        });

        // When the model starts on a thread of its own and resumes them, so each change stream runs on the thread that handed it over
        CompletableFuture<Void> starting = runOnADaemonThread(() -> model.start(true));

        // Then
        theOtherSubscriptionsAnswerWhileTheSlowCodeWaits(model, starting);
    }

    private void theOtherSubscriptionsAnswerWhileTheSlowCodeWaits(NativeMongoSubscriptionModel model, CompletableFuture<?> slowCall) {
        try {
            assertThat(theSlowCodeIsWaiting.await(10, TimeUnit.SECONDS)).as("the call reached the code of the application within 10 seconds").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        assertThat(runOnADaemonThread(() -> model.pauseSubscription(TO_PAUSE))).as("pauseSubscription(..) of another subscription while the code of the application waits").succeedsWithin(ANSWERS_WITHIN);
        assertThat(runOnADaemonThread(() -> model.cancelSubscription(TO_CANCEL))).as("cancelSubscription(..) of another subscription while the code of the application waits").succeedsWithin(ANSWERS_WITHIN);
        CompletableFuture<Set<String>> subscriptionIds = supplyOnADaemonThread(model::subscriptionIds);
        assertThat(subscriptionIds).as("subscriptionIds() while the code of the application waits").succeedsWithin(ANSWERS_WITHIN);
        assertThat(subscriptionIds.join()).as("the subscription ids while the code of the application waits").contains(TO_PAUSE).doesNotContain(TO_CANCEL);
        assertThat(model.isPaused(TO_PAUSE)).as("the paused subscription is paused").isTrue();

        theSlowCodeMayReturn.countDown();
        assertThat(slowCall).as("the call that waited in the code of the application, once that code returns").succeedsWithin(STARTS_WITHIN);
    }

    private void startASubscriptionToPauseAndOneToCancel(NativeMongoSubscriptionModel model) {
        assertThat(model.subscribe(TO_PAUSE, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).as("the subscription to pause started").isTrue();
        assertThat(model.subscribe(TO_CANCEL, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).as("the subscription to cancel started").isTrue();
    }

    private void waitForTheTest() {
        theSlowCodeIsWaiting.countDown();
        try {
            theSlowCodeMayReturn.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private NativeMongoSubscriptionModel modelOn(ExecutorService subscriptionExecutor) {
        NativeMongoSubscriptionModel model = new NativeMongoSubscriptionModel(database, "events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor, RetryStrategy.none());
        models.add(model);
        return model;
    }

    private static CompletableFuture<Void> runOnADaemonThread(Runnable task) {
        return supplyOnADaemonThread(() -> {
            task.run();
            return null;
        });
    }

    // A daemon thread, so a call that never returns does not keep the JVM alive
    private static <T> CompletableFuture<T> supplyOnADaemonThread(Supplier<T> task) {
        CompletableFuture<T> done = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                done.complete(task.get());
            } catch (Throwable t) {
                done.completeExceptionally(t);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return done;
    }

    // Runs every task on the thread that hands it over, as a pool whose threads are all busy does with CallerRunsPolicy,
    // and counts hands-over down on the latch it is given
    private static final class ExecutorThatRunsEachTaskOnTheCallingThread extends ThreadPoolExecutor {
        private final CountDownLatch handedOver;

        ExecutorThatRunsEachTaskOnTheCallingThread(CountDownLatch handedOver) {
            super(0, 1, 0, TimeUnit.SECONDS, new SynchronousQueue<>());
            this.handedOver = handedOver;
        }

        @Override
        public void execute(Runnable task) {
            handedOver.countDown();
            task.run();
        }
    }
}
