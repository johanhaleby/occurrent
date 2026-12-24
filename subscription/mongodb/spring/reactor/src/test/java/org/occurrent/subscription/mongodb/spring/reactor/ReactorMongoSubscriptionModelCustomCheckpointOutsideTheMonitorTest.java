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
import org.bson.json.JsonParseException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A checkpoint that is not one of the library's own is read with its {@code asString()}, which is application code that
 * can wait on a lock. A subscribe or a resume at such a checkpoint reads it before the model's monitor is taken, so a
 * call that enters another synchronized method of the model while it is read does not wait for it.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorMongoSubscriptionModelCustomCheckpointOutsideTheMonitorTest {

    private static final String SUBSCRIPTION_ID = "custom-checkpoint";

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private MongoClient mongoClient;
    private ReactorMongoSubscriptionModel subscriptionModel;

    @BeforeEach
    void create_the_subscription_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("customcheckpoint"));
        mongoClient = MongoClients.create(connectionString);
        subscriptionModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase())), "events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING);
    }

    @AfterEach
    void shut_down() {
        subscriptionModel.shutdown();
        mongoClient.close();
    }

    @Test
    void subscription_ids_returns_while_a_subscribe_at_a_custom_checkpoint_waits_on_a_lock_in_its_string() {
        // Given a checkpoint that is not one of the library's own and waits on a lock when it is asked for its string
        CheckpointThatWaitsOnALock custom = new CheckpointThatWaitsOnALock();

        // When, and then
        subscriptionIdsReturnsWhileTheCallWaits(custom, () -> subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(custom), __ -> Mono.empty()));
    }

    @Test
    void subscription_ids_returns_while_a_resume_at_a_custom_checkpoint_waits_on_a_lock_in_its_string() {
        // Given a paused subscription, and a checkpoint that is not one of the library's own and waits on a lock when it is asked for its string
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> Mono.empty()).waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        CheckpointThatWaitsOnALock custom = new CheckpointThatWaitsOnALock();

        // When, and then
        subscriptionIdsReturnsWhileTheCallWaits(custom, () -> subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.checkpoint(custom)));
    }

    @Test
    void a_subscribe_with_an_id_that_is_taken_throws_duplicate_subscription_id_even_when_the_custom_checkpoint_cannot_be_parsed() {
        // Given a subscription with the id, and a checkpoint that is not one of the library's own and names a resume token it does not contain
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> Mono.empty()).waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        Checkpoint malformed = () -> "resumeToken";

        // When, and then the id is refused before the checkpoint
        assertThatThrownBy(() -> subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(malformed), __ -> Mono.empty())).isExactlyInstanceOf(DuplicateSubscriptionIdException.class);
    }

    @Test
    void a_subscribe_with_a_new_id_throws_the_parse_error_of_a_custom_checkpoint_that_cannot_be_parsed() {
        // Given a checkpoint that is not one of the library's own and names a resume token it does not contain
        Checkpoint malformed = () -> "resumeToken";

        // When, and then
        assertThatThrownBy(() -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(malformed), __ -> Mono.empty())).isInstanceOf(JsonParseException.class);
    }

    @Test
    void a_subscribe_with_an_id_that_is_taken_throws_duplicate_subscription_id_without_reading_a_custom_checkpoint_that_waits() {
        // Given a subscription with the id, and a checkpoint that is not one of the library's own and waits on a latch when it is asked for its string
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> Mono.empty()).waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        CheckpointThatWaitsOnALatch custom = new CheckpointThatWaitsOnALatch();

        // When, and then the id is refused without the checkpoint's string having been asked for
        refusesWithoutReadingTheCheckpoint(custom, () -> subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(custom), __ -> Mono.empty()), DuplicateSubscriptionIdException.class);
    }

    @Test
    void a_subscribe_after_shutdown_throws_subscription_model_shutdown_without_reading_a_custom_checkpoint_that_waits() {
        // Given a model that has shut down, and a checkpoint that is not one of the library's own and waits on a latch when it is asked for its string
        subscriptionModel.shutdown();
        CheckpointThatWaitsOnALatch custom = new CheckpointThatWaitsOnALatch();

        // When, and then the model's shutdown is refused without the checkpoint's string having been asked for
        refusesWithoutReadingTheCheckpoint(custom, () -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(custom), __ -> Mono.empty()), SubscriptionModelShutdownException.class);
    }

    private <T> void refusesWithoutReadingTheCheckpoint(CheckpointThatWaitsOnALatch custom, Supplier<T> subscribe, Class<? extends Throwable> expected) {
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            CompletableFuture<T> called = CompletableFuture.supplyAsync(subscribe, callers);

            assertThat(called).as("the subscribe is refused while the checkpoint's string would wait").failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class).havingCause().isExactlyInstanceOf(expected);
            assertThat(custom.asStringInvoked).as("the checkpoint's string was asked for").isFalse();
        } finally {
            custom.release.countDown();
            callers.shutdownNow();
        }
    }

    private void subscriptionIdsReturnsWhileTheCallWaits(CheckpointThatWaitsOnALock custom, Supplier<Subscription> call) {
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            // The call is started on a thread of its own, and the checkpoint waits for the test when that thread asks it for its string
            CompletableFuture<Subscription> called = CompletableFuture.supplyAsync(() -> {
                custom.waitOnTheLockOnThisThreadFromNowOn();
                return call.get();
            }, callers);
            int reads = 0;
            try {
                // Then subscriptionIds() returns at every read of the checkpoint's string, since the call does not hold the model's monitor for it
                while (!called.isDone()) {
                    if (custom.readsWaiting.tryAcquire(50, TimeUnit.MILLISECONDS)) {
                        reads++;
                        CompletableFuture<Set<String>> subscriptionIds = CompletableFuture.supplyAsync(subscriptionModel::subscriptionIds, callers);
                        assertThat(subscriptionIds).as("subscriptionIds() returns while the call waits for the checkpoint's string").succeedsWithin(Duration.ofSeconds(5));
                        custom.readsAllowed.release();
                    }
                }
            } finally {
                custom.readsAllowed.release(1000);
            }
            assertThat(reads).as("the number of times the call asked the checkpoint for its string").isPositive();
            assertThat(called).as("the call completes once the checkpoint answers").succeedsWithin(Duration.ofSeconds(10));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        } finally {
            callers.shutdownNow();
        }
    }

    // A checkpoint that is not one of the library's own, with a position the model does not recognise so it opens at the present.
    // The thread that waits on the lock is held at every read of the string until the test lets it go on.
    private static final class CheckpointThatWaitsOnALock implements Checkpoint {
        final Semaphore readsWaiting = new Semaphore(0);
        final Semaphore readsAllowed = new Semaphore(0);
        private final AtomicReference<Thread> waitingThread = new AtomicReference<>();

        void waitOnTheLockOnThisThreadFromNowOn() {
            waitingThread.set(Thread.currentThread());
        }

        @Override
        public String asString() {
            if (Thread.currentThread() == waitingThread.get()) {
                readsWaiting.release();
                try {
                    readsAllowed.tryAcquire(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return "custom-position";
        }
    }

    // A checkpoint that is not one of the library's own. Asked for its string it records that and waits for the test to release it.
    private static final class CheckpointThatWaitsOnALatch implements Checkpoint {
        final AtomicBoolean asStringInvoked = new AtomicBoolean();
        final CountDownLatch release = new CountDownLatch(1);

        @Override
        public String asString() {
            asStringInvoked.set(true);
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "custom-position";
        }
    }
}
