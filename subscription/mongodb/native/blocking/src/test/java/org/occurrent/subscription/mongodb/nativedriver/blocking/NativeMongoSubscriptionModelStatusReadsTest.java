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
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.awaitility.Durations.FIVE_SECONDS;

/**
 * {@code isRunning(id)} and {@code isPaused(id)} wait for no lifecycle call of the model, and a subscription that is
 * paused or resumed is running or paused at every moment.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class NativeMongoSubscriptionModelStatusReadsTest {

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ExecutorService subscriptionExecutor = Executors.newCachedThreadPool();
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private MongoClient mongoClient;
    private MongoDatabase database;
    private MongoCollection<Document> eventCollection;

    @BeforeEach
    void create_the_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        eventCollection = database.getCollection("events");
    }

    @AfterEach
    void shut_down() {
        threads.shutdownNow();
        subscriptionExecutor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void a_resume_whose_caller_holds_the_monitor_and_waits_for_isRunning_from_another_thread_sees_the_run_end_with_the_refusal() {
        // Given a paused subscription whose dynamic position answers a global checkpoint
        String subscriptionId = UUID.randomUUID().toString();
        NativeMongoSubscriptionModel model = new NativeMongoSubscriptionModel(database, eventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor, NativeMongoSubscriptionModelConfig.withConfig());
        try {
            model.stop();
            model.subscribePaused(subscriptionId, null, StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(7))), cloudEvent -> {
            });

            // When a thread that holds the monitor of the model resumes it and waits, from another thread, for it to stop running
            Subscription resumed;
            synchronized (model) {
                resumed = model.resumeSubscription(subscriptionId);
                await().atMost(FIVE_SECONDS).pollInterval(Duration.ofMillis(10)).until(() -> !model.isRunning(subscriptionId));
            }

            // Then
            Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(5)));
            assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("subscription \"" + subscriptionId + "\"");
        } finally {
            model.shutdown();
        }
    }

    @Test
    void a_subscription_is_never_neither_running_nor_paused_for_a_reader_while_it_is_paused_and_resumed() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        NativeMongoSubscriptionModel model = new NativeMongoSubscriptionModel(database, eventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor, NativeMongoSubscriptionModelConfig.withConfig());
        try {
            model.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
            }).waitUntilStarted(Duration.ofSeconds(10));
            AtomicBoolean cyclesAreDone = new AtomicBoolean();
            AtomicLong samples = new AtomicLong();
            AtomicLong lifecycleCallsReturned = new AtomicLong();
            Future<Long> samplesFoundNeither = threads.submit(() -> {
                long neither = 0;
                while (!cyclesAreDone.get()) {
                    // A pause moves running to paused and a resume moves paused to running, and the reads are not
                    // atomic, so one order can't be right for both. Reading running, paused and running again finds
                    // neither when a resume runs between the first two reads and a pause between the last two, which
                    // is legal since the resume has returned by then. So a sample counts only when no pause or resume
                    // returned meanwhile. At most one pause or resume then changed the state during the three reads,
                    // and with a single change one of them answers true
                    long cyclesBefore = lifecycleCallsReturned.get();
                    boolean runningBefore = model.isRunning(subscriptionId);
                    boolean paused = model.isPaused(subscriptionId);
                    boolean runningAfter = model.isRunning(subscriptionId);
                    if (!runningBefore && !paused && !runningAfter && lifecycleCallsReturned.get() == cyclesBefore) {
                        neither++;
                    }
                    samples.incrementAndGet();
                }
                return neither;
            });

            // When
            try {
                for (int i = 0; i < 100; i++) {
                    model.pauseSubscription(subscriptionId);
                    lifecycleCallsReturned.incrementAndGet();
                    model.resumeSubscription(subscriptionId);
                    lifecycleCallsReturned.incrementAndGet();
                }
            } finally {
                cyclesAreDone.set(true);
            }

            // Then
            assertThat(samplesFoundNeither.get(10, TimeUnit.SECONDS)).as("samples that found the subscription neither running nor paused").isZero();
            assertThat(samples.get()).as("samples taken while it was paused and resumed").isGreaterThan(1_000);
            assertThat(model.isRunning(subscriptionId)).as("running after the last resume").isTrue();
        } finally {
            model.shutdown();
        }
    }
}
