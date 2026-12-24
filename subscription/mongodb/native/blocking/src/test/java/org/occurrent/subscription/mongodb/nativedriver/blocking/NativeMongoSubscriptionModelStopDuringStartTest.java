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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A start(true) resumes every paused subscription in one hold of the model's monitor, and hands them to the executor
 * after it lets the monitor go. A stop() that comes while start(true) hands them over pauses every one, and start(true)
 * does not resume any of them again.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class NativeMongoSubscriptionModelStopDuringStartTest {

    private static final String FIRST_ID = "first";
    private static final String SECOND_ID = "second";
    private static final Duration ANSWERS_WITHIN = Duration.ofSeconds(10);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ExecutorThatHoldsTheFirstHandOff executor = new ExecutorThatHoldsTheFirstHandOff();
    private MongoClient mongoClient;
    private NativeMongoSubscriptionModel model;

    @BeforeEach
    void create_the_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("stopduringstart"));
        mongoClient = MongoClients.create(connectionString);
        MongoDatabase database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        model = new NativeMongoSubscriptionModel(database, "events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING, executor, RetryStrategy.none());
    }

    @AfterEach
    void shut_down() {
        executor.theHandOffMayGoOn.countDown();
        model.shutdown();
        executor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void a_stop_while_start_hands_the_resumed_subscriptions_to_the_executor_leaves_every_one_paused_and_the_model_stopped() throws InterruptedException {
        // Given two paused subscriptions, and an executor that holds the first task handed to it until the test lets it go
        model.subscribePaused(FIRST_ID, null, StartAt.now(), __ -> {
        });
        model.subscribePaused(SECOND_ID, null, StartAt.now(), __ -> {
        });
        executor.holdTheNextHandOff.set(true);

        // When the model starts on a thread of its own, and stops while the first hand-off is held
        CompletableFuture<Void> starting = CompletableFuture.runAsync(() -> model.start(true), command -> {
            Thread thread = new Thread(command);
            thread.setDaemon(true);
            thread.start();
        });
        assertThat(executor.aHandOffIsHeld.await(10, TimeUnit.SECONDS)).as("the start handed a subscription to the executor within 10 seconds").isTrue();
        model.stop();
        executor.theHandOffMayGoOn.countDown();

        // Then the start returns, and the stop is not undone for either subscription
        assertThat(starting).as("start(true) once the held hand-off goes on").succeedsWithin(ANSWERS_WITHIN);
        assertThat(model.isPaused(FIRST_ID)).as("whether the first subscription is paused after the start returned").isTrue();
        assertThat(model.isPaused(SECOND_ID)).as("whether the second subscription is paused after the start returned").isTrue();
        assertThat(model.isRunning()).as("whether the model runs after the start returned").isFalse();
    }

    // A pool with a thread for every task, which holds the next task after holdTheNextHandOff is set until the test lets it go
    private static final class ExecutorThatHoldsTheFirstHandOff extends ThreadPoolExecutor {
        final AtomicBoolean holdTheNextHandOff = new AtomicBoolean();
        final CountDownLatch aHandOffIsHeld = new CountDownLatch(1);
        final CountDownLatch theHandOffMayGoOn = new CountDownLatch(1);

        ExecutorThatHoldsTheFirstHandOff() {
            super(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), task -> {
                Thread thread = new Thread(task);
                thread.setDaemon(true);
                return thread;
            });
        }

        @Override
        public void execute(Runnable task) {
            if (holdTheNextHandOff.compareAndSet(true, false)) {
                aHandOffIsHeld.countDown();
                try {
                    theHandOffMayGoOn.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            super.execute(task);
        }
    }
}
