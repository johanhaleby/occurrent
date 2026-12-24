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
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A start(true) whose resume of one paused subscription is refused, since its position is one the change stream can't
 * open at, still resumes every other paused subscription, waits until they have started, and then throws the refusal.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class NativeMongoSubscriptionModelStartAfterARefusalTest {

    // Ids the model's map of subscriptions visits in this order, so start(true) comes to the refused one first
    private static final String REFUSED_ID = "refused";
    private static final List<String> RESUMED_IDS = List.of("resumed-1", "resumed-2");
    private static final Duration STARTS_WITHIN = Duration.ofSeconds(10);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ExecutorThatHoldsTheHandOffsOfOtherSubscriptions executor = new ExecutorThatHoldsTheHandOffsOfOtherSubscriptions(REFUSED_ID);
    private MongoClient mongoClient;
    private NativeMongoSubscriptionModel model;

    @BeforeEach
    void create_the_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("startafterarefusal"));
        mongoClient = MongoClients.create(connectionString);
        MongoDatabase database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        model = new NativeMongoSubscriptionModel(database, "events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING, executor, RetryStrategy.none());
    }

    @AfterEach
    void shut_down() {
        executor.theHandOffsMayGoOn.countDown();
        model.shutdown();
        executor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void start_resumes_and_waits_for_every_other_paused_subscription_before_it_throws_the_refusal_of_the_first_one_it_resumed() {
        // Given a stopped model with a subscription whose dynamic position answers a global checkpoint, which the change stream can't open at, and two
        // that open at the present, and an executor that holds the hand-offs of those two until the test lets them go
        model.stop();
        Subscription refused = model.subscribe(REFUSED_ID, StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(7))), __ -> {
        });
        List<Subscription> resumed = RESUMED_IDS.stream().map(subscriptionId -> model.subscribe(subscriptionId, StartAt.now(), __ -> {
        })).toList();

        // When the model starts on a thread of its own, and the refused subscription fails
        CompletableFuture<Void> starting = CompletableFuture.runAsync(() -> model.start(true), command -> {
            Thread thread = new Thread(command);
            thread.setDaemon(true);
            thread.start();
        });
        await().atMost(STARTS_WITHIN).until(() -> catchThrowable(() -> refused.waitUntilStarted(Duration.ZERO)) instanceof UnsupportedStartAtException);

        // Then the start still waits for the other subscriptions it resumed
        assertThat(starting).as("start(true) while the subscriptions it resumed after the refused one have not started").isNotDone();

        // And once they are handed to the executor, they start and the start throws the refusal
        executor.theHandOffsMayGoOn.countDown();
        assertThat(starting).as("start(true) once the other subscriptions started").failsWithin(STARTS_WITHIN).withThrowableOfType(ExecutionException.class).havingCause().isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(resumed).as("whether the handles of the other subscriptions answer that they started").allSatisfy(subscription -> assertThat(subscription.waitUntilStarted(Duration.ZERO)).isTrue());
        assertThat(RESUMED_IDS).as("whether the other subscriptions run").allMatch(model::isRunning);
    }

    // A pool with a thread for every task. Holds every task that start(true) hands over for a subscription other than the one it is given, until the test lets
    // them go, and knows the subscription by the name start(true) gives the thread it hands it over from
    private static final class ExecutorThatHoldsTheHandOffsOfOtherSubscriptions extends ThreadPoolExecutor {
        final CountDownLatch theHandOffsMayGoOn = new CountDownLatch(1);
        private final String notHeld;

        ExecutorThatHoldsTheHandOffsOfOtherSubscriptions(String notHeld) {
            super(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), task -> {
                Thread thread = new Thread(task);
                thread.setDaemon(true);
                return thread;
            });
            this.notHeld = notHeld;
        }

        @Override
        public void execute(Runnable task) {
            String handedOverFrom = Thread.currentThread().getName();
            if (handedOverFrom.startsWith("occurrent-start-") && !handedOverFrom.equals("occurrent-start-" + notHeld)) {
                try {
                    theHandOffsMayGoOn.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            super.execute(task);
        }
    }
}
