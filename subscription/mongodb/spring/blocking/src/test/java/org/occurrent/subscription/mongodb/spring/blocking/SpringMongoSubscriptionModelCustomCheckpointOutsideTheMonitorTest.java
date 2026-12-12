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
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.bson.json.JsonParseException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoFilterSpecification.MongoBsonFilterSpecification;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A checkpoint that is not one of the library's own is read with its {@code asString()}, which is application code that
 * can wait on a lock. A subscribe or a resume at such a checkpoint reads it before the model's monitor is taken, so a
 * call that enters another synchronized method of the model while it is read does not wait for it.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class SpringMongoSubscriptionModelCustomCheckpointOutsideTheMonitorTest {

    private static final String SUBSCRIPTION_ID = "custom-checkpoint";

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private MongoClient mongoClient;
    private SpringMongoSubscriptionModel subscriptionModel;

    @BeforeEach
    void create_the_subscription_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("customcheckpoint"));
        mongoClient = MongoClients.create(connectionString);
        subscriptionModel = new SpringMongoSubscriptionModel(new MongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase())), "events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING);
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
        subscriptionIdsReturnsWhileTheCallWaits(custom, () -> subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(custom), __ -> {
        }));
    }

    @Test
    void subscription_ids_returns_while_a_resume_at_a_custom_checkpoint_waits_on_a_lock_in_its_string() {
        // Given a paused subscription, and a checkpoint that is not one of the library's own and waits on a lock when it is asked for its string
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        CheckpointThatWaitsOnALock custom = new CheckpointThatWaitsOnALock();

        // When, and then
        subscriptionIdsReturnsWhileTheCallWaits(custom, () -> subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.checkpoint(custom)));
    }

    @Test
    void a_subscribe_with_an_id_that_is_taken_throws_duplicate_subscription_id_even_when_the_custom_checkpoint_cannot_be_parsed() {
        // Given a subscription with the id, and a checkpoint that is not one of the library's own and names a resume token it does not contain
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        Checkpoint malformed = () -> "resumeToken";

        // When, and then the id is refused before the checkpoint
        assertThatThrownBy(() -> subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(malformed), __ -> {
        })).isExactlyInstanceOf(DuplicateSubscriptionIdException.class);
    }

    @Test
    void a_subscribe_with_a_new_id_throws_the_parse_error_of_a_custom_checkpoint_that_cannot_be_parsed() {
        // Given a checkpoint that is not one of the library's own and names a resume token it does not contain
        Checkpoint malformed = () -> "resumeToken";

        // When, and then
        assertThatThrownBy(() -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(malformed), __ -> {
        })).isInstanceOf(JsonParseException.class);
    }

    @Test
    void a_subscribe_on_a_shut_down_model_throws_the_parse_error_of_a_custom_checkpoint_that_cannot_be_parsed() {
        // Given a shut down model, and a checkpoint that is not one of the library's own and names a resume token it does not contain
        subscriptionModel.shutdown();
        Checkpoint malformed = () -> "resumeToken";

        // When, and then the checkpoint is refused before the shutdown
        assertThatThrownBy(() -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(malformed), __ -> {
        })).isInstanceOf(JsonParseException.class);
    }

    @Test
    void a_subscribe_paused_on_a_shut_down_model_throws_the_parse_error_of_a_custom_checkpoint_that_cannot_be_parsed() {
        // Given a shut down model, and a checkpoint that is not one of the library's own and names a resume token it does not contain
        subscriptionModel.shutdown();
        Checkpoint malformed = () -> "resumeToken";

        // When, and then the checkpoint is refused before the shutdown
        assertThatThrownBy(() -> subscriptionModel.subscribePaused("another-id", null, StartAt.checkpoint(malformed), __ -> {
        })).isInstanceOf(JsonParseException.class);
    }

    @Test
    void a_subscribe_with_a_filter_on_a_shut_down_model_throws_the_parse_error_of_a_custom_checkpoint_that_cannot_be_parsed() {
        // Given a shut down model, a supported filter, and a checkpoint that is not one of the library's own and names a resume token it does not contain
        subscriptionModel.shutdown();
        Checkpoint malformed = () -> "resumeToken";
        SubscriptionFilter filter = StreamSubscriptionFilter.filter(Filter.type("Something"));

        // When, and then the checkpoint is refused before the shutdown
        assertThatThrownBy(() -> subscriptionModel.subscribe("another-id", filter, StartAt.checkpoint(malformed), __ -> {
        })).isInstanceOf(JsonParseException.class);
    }

    @Test
    void a_subscribe_on_a_shut_down_model_throws_illegal_state_when_the_start_position_is_valid() {
        // Given a shut down model
        subscriptionModel.shutdown();

        // When, and then
        assertThatThrownBy(() -> subscriptionModel.subscribe("another-id", StartAt.now(), __ -> {
        })).isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_subscribe_on_a_shut_down_model_throws_illegal_state_for_a_global_checkpoint() {
        // Given a shut down model
        subscriptionModel.shutdown();

        // When, and then the shutdown is refused before the catch-up position
        assertThatThrownBy(() -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(GlobalCheckpoint.of(7)), __ -> {
        })).isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_subscribe_paused_on_a_shut_down_model_throws_illegal_state_for_a_global_checkpoint() {
        // Given a shut down model
        subscriptionModel.shutdown();

        // When, and then the shutdown is refused before the catch-up position
        assertThatThrownBy(() -> subscriptionModel.subscribePaused("another-id", null, StartAt.checkpoint(GlobalCheckpoint.of(7)), __ -> {
        })).isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_subscribe_on_a_shut_down_model_does_not_read_the_live_start_of_a_global_checkpoint() {
        // Given a shut down model, and a global checkpoint whose live start counts the times it is asked for its string
        subscriptionModel.shutdown();
        AtomicInteger liveFromReads = new AtomicInteger();
        Checkpoint liveFrom = () -> {
            liveFromReads.incrementAndGet();
            return "custom-position";
        };
        Checkpoint global = GlobalCheckpoint.of(7, liveFrom, 3, 9);

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(global), __ -> {
        }));

        // Then
        assertThat(liveFromReads).as("the number of times the live start was asked for its string").hasValue(0);
        assertThat(thrown).as("what the call threw").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_subscribe_paused_on_a_shut_down_model_does_not_read_the_live_start_of_a_global_checkpoint() {
        // Given a shut down model, and a global checkpoint whose live start counts the times it is asked for its string
        subscriptionModel.shutdown();
        AtomicInteger liveFromReads = new AtomicInteger();
        Checkpoint liveFrom = () -> {
            liveFromReads.incrementAndGet();
            return "custom-position";
        };
        Checkpoint global = GlobalCheckpoint.of(7, liveFrom, 3, 9);

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.subscribePaused("another-id", null, StartAt.checkpoint(global), __ -> {
        }));

        // Then
        assertThat(liveFromReads).as("the number of times the live start was asked for its string").hasValue(0);
        assertThat(thrown).as("what the call threw").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_subscribe_on_a_running_model_throws_unsupported_start_at_for_a_global_checkpoint() {
        // When, and then
        assertThatThrownBy(() -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(GlobalCheckpoint.of(7)), __ -> {
        })).isExactlyInstanceOf(UnsupportedStartAtException.class);
    }

    @Test
    void a_resume_at_a_custom_checkpoint_that_waits_while_the_model_shuts_down_throws_unknown_subscription() {
        // Given a paused subscription, and a checkpoint that is not one of the library's own and waits inside the resume until the model has shut down
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        CheckpointThatWaitsInsideTheResume custom = new CheckpointThatWaitsInsideTheResume();
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            // When the resume has passed its own checks and waits for the checkpoint's string, and the model shuts down meanwhile
            CompletableFuture<Subscription> resumed = CompletableFuture.supplyAsync(() -> subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.checkpoint(custom)), callers);
            assertThat(custom.waiting.await(10, TimeUnit.SECONDS)).as("the resume waits for the checkpoint's string").isTrue();
            assertThat(CompletableFuture.runAsync(subscriptionModel::shutdown, callers)).as("shutdown() returns while the resume waits").succeedsWithin(Duration.ofSeconds(10));
            custom.shutDown.countDown();

            // Then the resume answers as one that came after the shutdown does
            assertThat(resumed).failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class).havingCause().isExactlyInstanceOf(UnknownSubscriptionException.class);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        } finally {
            custom.shutDown.countDown();
            callers.shutdownNow();
        }
    }

    @Test
    void a_subscribe_with_an_id_that_is_taken_throws_duplicate_subscription_id_without_reading_a_custom_checkpoint_that_waits() {
        // Given a subscription with the id, and a checkpoint that is not one of the library's own and waits on a latch when it is asked for its string
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        CheckpointThatWaitsOnALatch custom = new CheckpointThatWaitsOnALatch();

        // When, and then the id is refused without the checkpoint's string having been asked for
        refusesWithoutReadingTheCheckpoint(custom, () -> subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(custom), __ -> {
        }), DuplicateSubscriptionIdException.class);
    }

    @Test
    void a_subscribe_whose_task_a_full_executor_runs_on_the_calling_thread_does_not_hold_the_monitor_while_it_reads_a_custom_checkpoint() throws InterruptedException {
        // Given a model on an executor that runs a task on the calling thread when its only thread is busy, and a checkpoint that waits when the executor's rejection handler runs the task that reads it
        SaturatedCallerRunsExecutor saturated = new SaturatedCallerRunsExecutor();
        SpringMongoSubscriptionModel model = modelOn(saturated.pool);
        CheckpointThatWaitsWhenReadByTheRejectedTask custom = new CheckpointThatWaitsWhenReadByTheRejectedTask(saturated);
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            saturated.occupyTheOnlyThread();

            // When the subscribe hands its task to the executor, which runs it on the subscribing thread, and the checkpoint waits there
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(custom), __ -> {
            }), callers);
            assertThat(custom.reached.await(10, TimeUnit.SECONDS)).as("the task that runs on the subscribing thread reached the checkpoint's string").isTrue();

            // Then another subscribe, a call that lists the ids and a shutdown all return without waiting for it. The other subscribe is held paused, since the executor would
            // run the change stream of a running one on the calling thread for as long as it lives. The busy task is let go right before the shutdown so that an
            // executor that has to terminate first, as the native model's does, doesn't count against the bound
            CompletableFuture<Subscription> another = CompletableFuture.supplyAsync(() -> model.subscribePaused("another-id", null, StartAt.now(), __ -> {
            }), callers);
            assertThat(another).as("a subscribe of another id returns while the checkpoint's string is read").succeedsWithin(Duration.ofSeconds(5));
            CompletableFuture<Set<String>> subscriptionIds = CompletableFuture.supplyAsync(model::subscriptionIds, callers);
            assertThat(subscriptionIds).as("subscriptionIds() returns while the checkpoint's string is read").succeedsWithin(Duration.ofSeconds(5));
            saturated.busyTask.countDown();
            CompletableFuture<Void> shuttingDown = CompletableFuture.runAsync(model::shutdown, callers);
            assertThat(shuttingDown).as("shutdown() returns while the checkpoint's string is read").succeedsWithin(Duration.ofSeconds(5));

            // And the subscribing thread finishes once the checkpoint answers
            custom.release.countDown();
            assertThat(subscribing).as("the subscribe returns once the checkpoint's string is answered").succeedsWithin(Duration.ofSeconds(10));
        } finally {
            custom.release.countDown();
            saturated.busyTask.countDown();
            callers.shutdownNow();
            model.shutdown();
            saturated.pool.shutdownNow();
        }
    }

    @Test
    void a_subscribe_paused_whose_task_a_full_executor_runs_on_the_calling_thread_does_not_hold_the_monitor_while_it_reads_a_custom_checkpoint() throws InterruptedException {
        // Given a model on an executor that runs a task on the calling thread when its only thread is busy, and a checkpoint that waits when the executor's rejection handler runs the task that reads it
        SaturatedCallerRunsExecutor saturated = new SaturatedCallerRunsExecutor();
        SpringMongoSubscriptionModel model = modelOn(saturated.pool);
        CheckpointThatWaitsWhenReadByTheRejectedTask custom = new CheckpointThatWaitsWhenReadByTheRejectedTask(saturated);
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            saturated.occupyTheOnlyThread();

            // When the subscribe hands its task to the executor, which runs it on the subscribing thread, and the checkpoint waits there
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> model.subscribePaused(SUBSCRIPTION_ID, null, StartAt.checkpoint(custom), __ -> {
            }), callers);
            assertThat(custom.reached.await(10, TimeUnit.SECONDS)).as("the task that runs on the subscribing thread reached the checkpoint's string").isTrue();

            // Then another subscribe, a call that lists the ids and a shutdown all return without waiting for it. The busy task is let go right before the shutdown so that an
            // executor that has to terminate first, as the native model's does, doesn't count against the bound
            CompletableFuture<Subscription> another = CompletableFuture.supplyAsync(() -> model.subscribePaused("another-id", null, StartAt.now(), __ -> {
            }), callers);
            assertThat(another).as("a subscribe of another id returns while the checkpoint's string is read").succeedsWithin(Duration.ofSeconds(5));
            CompletableFuture<Set<String>> subscriptionIds = CompletableFuture.supplyAsync(model::subscriptionIds, callers);
            assertThat(subscriptionIds).as("subscriptionIds() returns while the checkpoint's string is read").succeedsWithin(Duration.ofSeconds(5));
            saturated.busyTask.countDown();
            CompletableFuture<Void> shuttingDown = CompletableFuture.runAsync(model::shutdown, callers);
            assertThat(shuttingDown).as("shutdown() returns while the checkpoint's string is read").succeedsWithin(Duration.ofSeconds(5));

            // And the subscribing thread finishes once the checkpoint answers
            custom.release.countDown();
            assertThat(subscribing).as("the subscribe returns once the checkpoint's string is answered").succeedsWithin(Duration.ofSeconds(10));
        } finally {
            custom.release.countDown();
            saturated.busyTask.countDown();
            callers.shutdownNow();
            model.shutdown();
            saturated.pool.shutdownNow();
        }
    }

    @Test
    void a_subscribe_on_a_shut_down_model_throws_illegal_state_without_reading_the_string_of_a_resume_token_checkpoint() {
        // Given a shut down model, and a resume token checkpoint that counts the times it is asked for its string
        subscriptionModel.shutdown();
        ResumeTokenCheckpointThatCountsItsStringReads resumeToken = new ResumeTokenCheckpointThatCountsItsStringReads();

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.subscribe("another-id", StartAt.checkpoint(resumeToken), __ -> {
        }));

        // Then
        assertThat(resumeToken.stringReads).as("the number of times the resume token checkpoint was asked for its string").hasValue(0);
        assertThat(thrown).as("what the call threw").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_subscribe_paused_on_a_shut_down_model_throws_illegal_state_without_reading_the_string_of_a_resume_token_checkpoint() {
        // Given a shut down model, and a resume token checkpoint that counts the times it is asked for its string
        subscriptionModel.shutdown();
        ResumeTokenCheckpointThatCountsItsStringReads resumeToken = new ResumeTokenCheckpointThatCountsItsStringReads();

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.subscribePaused("another-id", null, StartAt.checkpoint(resumeToken), __ -> {
        }));

        // Then
        assertThat(resumeToken.stringReads).as("the number of times the resume token checkpoint was asked for its string").hasValue(0);
        assertThat(thrown).as("what the call threw").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_subscribe_whose_id_is_taken_while_its_filter_is_built_throws_duplicate_subscription_id_without_reading_the_string_of_a_resume_token_checkpoint() {
        // Given a resume token checkpoint that counts the times it is asked for its string, and a filter that subscribes the same id, once, on the calling thread as the model builds the pipeline
        ResumeTokenCheckpointThatCountsItsStringReads resumeToken = new ResumeTokenCheckpointThatCountsItsStringReads();
        AtomicBoolean subscribed = new AtomicBoolean();
        Bson stageThatTakesTheId = new Bson() {
            @Override
            public <TDocument> BsonDocument toBsonDocument(Class<TDocument> documentClass, CodecRegistry codecRegistry) {
                if (subscribed.compareAndSet(false, true)) {
                    subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> {
                    });
                }
                return new BsonDocument("$match", new BsonDocument());
            }
        };

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.subscribe(SUBSCRIPTION_ID, MongoBsonFilterSpecification.filter(stageThatTakesTheId), StartAt.checkpoint(resumeToken), __ -> {
        }));

        // Then
        assertThat(resumeToken.stringReads).as("the number of times the resume token checkpoint was asked for its string").hasValue(0);
        assertThat(thrown).as("what the call threw").isExactlyInstanceOf(DuplicateSubscriptionIdException.class);
    }

    @Test
    void a_resume_that_started_while_the_subscribe_paused_hands_its_task_to_the_executor_keeps_running_when_the_executor_rejects_that_task() throws InterruptedException {
        // Given a model on an executor that holds the next hand-off until the test lets it go, and then rejects it
        HandOffGate gate = new HandOffGate(true);
        String eventCollection = "events-" + UUID.randomUUID();
        SpringMongoSubscriptionModel model = new SpringMongoSubscriptionModel(templateOn(mongoClient), SpringMongoSubscriptionModelConfig.withConfig(eventCollection, TimeRepresentation.RFC_3339_STRING).executor(gate.pool));
        ActionThatRecordsItsThread action = new ActionThatRecordsItsThread();
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            gate.holdTheNextHandOff();
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> model.subscribePaused(SUBSCRIPTION_ID, null, StartAt.now(), action), callers);
            assertThat(gate.handOffHeld.await(10, TimeUnit.SECONDS)).as("the subscribe paused handed its task to the executor").isTrue();

            // When the subscription is resumed and starts, and the executor then rejects the task of the subscribe paused
            Subscription resumed = model.resumeSubscription(SUBSCRIPTION_ID);
            assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("the resumed subscription started").isTrue();
            gate.letTheHandOffGo.countDown();

            // Then the subscribe paused throws, and the resumed subscription keeps running and gets an event written afterwards
            assertThat(subscribing).as("the subscribe paused whose task the executor rejected").failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class).havingCause().isInstanceOf(RejectedExecutionException.class);
            assertThat(model.subscriptionIds()).as("the subscription ids once the executor rejected the task of the subscribe paused").contains(SUBSCRIPTION_ID);
            assertThat(model.isRunning(SUBSCRIPTION_ID)).as("whether the resumed subscription runs once the executor rejected the task of the subscribe paused").isTrue();
            writeAnEventTo(eventCollection);
            assertThat(action.delivered.await(10, TimeUnit.SECONDS)).as("the resumed subscription got the event written after the rejection").isTrue();
        } finally {
            gate.letTheHandOffGo.countDown();
            callers.shutdownNow();
            model.shutdown();
            gate.pool.shutdownNow();
        }
    }

    @Test
    void a_subscribe_whose_hand_off_to_a_caller_runs_executor_comes_after_a_shutdown_throws_illegal_state() throws InterruptedException {
        // Given a model on an executor that runs a task it has no thread for on the calling thread, drops one once it is shut down, and holds the next hand-off until the test lets it go
        HandOffGate gate = new HandOffGate(false);
        SpringMongoSubscriptionModel model = modelOn(gate.pool);
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            gate.holdTheNextHandOff();
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, StartAt.now(), __ -> {
            }), callers);
            assertThat(gate.handOffHeld.await(10, TimeUnit.SECONDS)).as("the subscribe registered and handed its task to the executor").isTrue();

            // When the model shuts down, and the test shuts down the executor the model was given, before the held hand-off reaches the executor. The model does not shut down an executor it was given
            assertThat(CompletableFuture.runAsync(model::shutdown, callers)).as("shutdown() returns while the hand-off is held").succeedsWithin(Duration.ofSeconds(10));
            gate.pool.shutdown();
            gate.letTheHandOffGo.countDown();

            // Then the subscribe throws, since the executor dropped its task
            assertThat(subscribing).as("the subscribe whose task the shut down executor dropped").failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class).havingCause().isExactlyInstanceOf(IllegalStateException.class);
        } finally {
            gate.letTheHandOffGo.countDown();
            callers.shutdownNow();
            model.shutdown();
            gate.pool.shutdownNow();
        }
    }

    @Test
    void a_pause_returns_while_a_resume_runs_the_change_stream_on_the_resuming_thread_because_the_executor_is_full() throws InterruptedException {
        callReturnsWhileTheChangeStreamRuns(false, true, model -> model.resumeSubscription(SUBSCRIPTION_ID), model -> model.pauseSubscription(SUBSCRIPTION_ID), "pauseSubscription(..)");
    }

    @Test
    void a_cancel_returns_while_a_start_hands_a_resumed_subscription_to_the_full_executor_from_a_thread_of_its_own() throws InterruptedException {
        callReturnsWhileTheChangeStreamRuns(true, false, model -> model.start(true), model -> model.cancelSubscription(SUBSCRIPTION_ID), "cancelSubscription(..)");
    }

    // The resumed change stream runs until the call from another thread pauses or cancels it, on the resuming thread when it is a plain resume and on a thread of its own when start(true) resumes it under the monitor
    private void callReturnsWhileTheChangeStreamRuns(boolean stopFirst, boolean onTheResumingThread, Consumer<SpringMongoSubscriptionModel> resume, Consumer<SpringMongoSubscriptionModel> call, String callName) throws InterruptedException {
        // Given a model on an executor whose only thread is busy and that runs a task it has no thread for on the calling thread, and a subscription held paused with an event written after it
        SaturatedCallerRunsExecutor saturated = new SaturatedCallerRunsExecutor();
        MongoClient subscriberClient = MongoClients.create(mongoDBContainer.getReplicaSetUrl("customcheckpoint"));
        String eventCollection = "events-" + UUID.randomUUID();
        SpringMongoSubscriptionModel model = new SpringMongoSubscriptionModel(templateOn(subscriberClient), SpringMongoSubscriptionModelConfig.withConfig(eventCollection, TimeRepresentation.RFC_3339_STRING)
                .executor(saturated.pool).retryStrategy(RetryStrategy.none()));
        ActionThatRecordsItsThread action = new ActionThatRecordsItsThread();
        ExecutorService resuming = Executors.newSingleThreadExecutor();
        ExecutorService callers = Executors.newCachedThreadPool();
        try {
            saturated.occupyTheOnlyThread();
            model.subscribePaused(SUBSCRIPTION_ID, null, StartAt.now(), action);
            if (stopFirst) {
                model.stop();
            }
            writeAnEventTo(eventCollection);

            // When the subscription is resumed on a thread of its own, and the full executor runs the change stream on the resuming thread or, for start(true), on the thread the resume was handed to
            AtomicReference<Thread> resumingThread = new AtomicReference<>();
            CompletableFuture<Void> resumed = CompletableFuture.runAsync(() -> {
                resumingThread.set(Thread.currentThread());
                resume.accept(model);
            }, resuming);
            assertThat(action.delivered.await(10, TimeUnit.SECONDS)).as("the resumed change stream delivered the event").isTrue();
            if (onTheResumingThread) {
                assertThat(action.thread.get()).as("the thread the resumed change stream delivered the event on").isSameAs(resumingThread.get());
            } else {
                assertThat(action.thread.get()).as("the thread the resumed change stream delivered the event on, which is not the thread holding the monitor").isNotSameAs(resumingThread.get());
            }

            // Then the call on another thread returns while that change stream runs, and the resume returns once the call has closed it or, for start(true), once it has handed the resume over
            assertThat(CompletableFuture.runAsync(() -> call.accept(model), callers)).as(callName + " returns while the resumed change stream runs").succeedsWithin(Duration.ofSeconds(5));
            assertThat(resumed).as("the resume returns").succeedsWithin(Duration.ofSeconds(10));
        } finally {
            // Ends a change stream still running on the resuming thread, since the model gives up on the first failure
            subscriberClient.close();
            saturated.busyTask.countDown();
            resuming.shutdownNow();
            callers.shutdownNow();
            model.shutdown();
            saturated.pool.shutdownNow();
        }
    }

    private void writeAnEventTo(String eventCollection) {
        String databaseName = templateOn(mongoClient).getDb().getName();
        SpringMongoEventStore eventStore = new SpringMongoEventStore(templateOn(mongoClient), new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build());
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("Something")
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event));
    }

    private static MongoTemplate templateOn(MongoClient client) {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("customcheckpoint"));
        return new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
    }

    private SpringMongoSubscriptionModel modelOn(Executor modelExecutor) {
        return new SpringMongoSubscriptionModel(templateOn(mongoClient), SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(modelExecutor));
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

    // Waits only for a read made from inside ChangeStreamSubscriptions.resumeSubscription, which is after the model's own
    // shutdown check and before it takes its monitor. The test lets it go on once shutdown() has returned.
    private static final class CheckpointThatWaitsInsideTheResume implements Checkpoint {
        final CountDownLatch waiting = new CountDownLatch(1);
        final CountDownLatch shutDown = new CountDownLatch(1);

        @Override
        public String asString() {
            boolean insideTheResume = Arrays.stream(Thread.currentThread().getStackTrace())
                    .anyMatch(frame -> frame.getClassName().endsWith("ChangeStreamSubscriptions") && frame.getMethodName().equals("resumeSubscription"));
            if (insideTheResume) {
                waiting.countDown();
                try {
                    shutDown.await(30, TimeUnit.SECONDS);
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

    // An executor with one thread, no queue, and a rejection handler that runs a task that finds the thread busy on the calling thread, as CallerRunsPolicy does.
    // The handler marks the thread it runs the task on, so a checkpoint can tell a read made by that task from any other read.
    private static final class SaturatedCallerRunsExecutor {
        final ThreadLocal<Boolean> insideTheRejectionHandler = ThreadLocal.withInitial(() -> false);
        final CountDownLatch busyTaskStarted = new CountDownLatch(1);
        final CountDownLatch busyTask = new CountDownLatch(1);
        final ThreadPoolExecutor pool;

        SaturatedCallerRunsExecutor() {
            ThreadPoolExecutor.CallerRunsPolicy callerRuns = new ThreadPoolExecutor.CallerRunsPolicy();
            RejectedExecutionHandler marking = (task, executor) -> {
                insideTheRejectionHandler.set(true);
                try {
                    callerRuns.rejectedExecution(task, executor);
                } finally {
                    insideTheRejectionHandler.set(false);
                }
            };
            pool = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new SynchronousQueue<>(), marking);
        }

        // Keeps the only thread busy until the test counts down busyTask, so the next task handed to the executor is rejected
        void occupyTheOnlyThread() throws InterruptedException {
            pool.execute(() -> {
                busyTaskStarted.countDown();
                try {
                    busyTask.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            if (!busyTaskStarted.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("The task that occupies the executor's only thread did not start");
            }
        }
    }

    // A checkpoint that is not one of the library's own, with a position the model does not recognise so it opens at the present. Asked for its string by a task the
    // executor's rejection handler runs on the calling thread, it tells the test and waits for it. Asked by anything else, which includes the subscribe's own validation
    // of it, it answers at once.
    private static final class CheckpointThatWaitsWhenReadByTheRejectedTask implements Checkpoint {
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private final SaturatedCallerRunsExecutor saturated;

        CheckpointThatWaitsWhenReadByTheRejectedTask(SaturatedCallerRunsExecutor saturated) {
            this.saturated = saturated;
        }

        @Override
        public String asString() {
            if (saturated.insideTheRejectionHandler.get()) {
                reached.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return "custom-position";
        }
    }

    // A pool with a thread for every task and CallerRunsPolicy, which drops a task once the pool is shut down. The next task handed to it after holdTheNextHandOff()
    // is held before it reaches the pool until the test lets it go, and is then rejected or handed on.
    private static final class HandOffGate {
        final CountDownLatch handOffHeld = new CountDownLatch(1);
        final CountDownLatch letTheHandOffGo = new CountDownLatch(1);
        private final AtomicBoolean holdsTheNextHandOff = new AtomicBoolean();
        final ThreadPoolExecutor pool;

        HandOffGate(boolean rejectsTheHeldHandOff) {
            pool = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), new ThreadPoolExecutor.CallerRunsPolicy()) {
                @Override
                public void execute(Runnable task) {
                    if (holdsTheNextHandOff.compareAndSet(true, false)) {
                        handOffHeld.countDown();
                        try {
                            letTheHandOffGo.await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        if (rejectsTheHeldHandOff) {
                            throw new RejectedExecutionException("Rejected by the test");
                        }
                    }
                    super.execute(task);
                }
            };
        }

        void holdTheNextHandOff() {
            holdsTheNextHandOff.set(true);
        }
    }

    // Records the thread it gets its first event on
    private static final class ActionThatRecordsItsThread implements Consumer<CloudEvent> {
        final CountDownLatch delivered = new CountDownLatch(1);
        final AtomicReference<Thread> thread = new AtomicReference<>();

        @Override
        public void accept(CloudEvent cloudEvent) {
            thread.compareAndSet(null, Thread.currentThread());
            delivered.countDown();
        }
    }

    // A library checkpoint whose string a model has no reason to read, since the position is a resume token whatever its string says
    private static final class ResumeTokenCheckpointThatCountsItsStringReads extends MongoResumeTokenCheckpoint {
        final AtomicInteger stringReads = new AtomicInteger();

        ResumeTokenCheckpointThatCountsItsStringReads() {
            super(new BsonDocument("_data", new BsonString("8263F0000000000000012B0229296E04")));
        }

        @Override
        public String asString() {
            stringReads.incrementAndGet();
            throw new IllegalArgumentException("The string of this checkpoint cannot be formatted");
        }
    }
}
