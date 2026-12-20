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
import com.mongodb.MongoCommandException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A subscription made at {@link StartAt#now()} on a stopped model is held paused, and the position of the present is
 * the one MongoDB reports when subscribe is called, not the one it reports when the dispatcher gets round to asking.
 * The dispatcher here holds every task it is given, so an event written right after subscribe returns is written
 * before any question the dispatcher would have asked.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class NativeMongoSubscriptionModelStartAtNowWhileStoppedTest {

    private static final int BAD_VALUE = 2;

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private final HeldExecutor executor = new HeldExecutor();
    private final List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
    private volatile Runnable onPing = () -> {
    };
    private MongoClient mongoClient;
    private MongoDatabase database;
    private MongoCollection<Document> eventCollection;
    private NativeMongoSubscriptionModel model;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        eventCollection = database.getCollection("events-" + UUID.randomUUID());
        model = new NativeMongoSubscriptionModel(databaseThatRunsOnPingBeforeEachPing(), eventCollection, TimeRepresentation.RFC_3339_STRING, executor,
                NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
    }

    @AfterEach
    void shut_down() {
        FailPoint.off(mongoClient);
        executor.release();
        model.shutdown();
        executor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void an_event_written_right_after_subscribe_returns_at_now_on_a_stopped_model_is_delivered_once_the_model_starts() {
        // Given
        model.stop();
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
    void subscribe_at_now_on_a_stopped_model_throws_the_failure_of_the_attempt_at_the_present_and_frees_the_id_when_an_event_is_written_before_mongodb_answers_again() {
        // Given: MongoDB fails the subscribe's ping and answers every later one
        model.stop();
        executor.release();
        FailPoint.failing(mongoClient, "ping", FailPoint.times(1), BAD_VALUE);
        String subscriptionId = UUID.randomUUID().toString();

        // When
        Throwable thrown = catchThrowable(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));
        eventStore().write(UUID.randomUUID().toString(), 0, List.of(anEvent()));

        // Then
        assertThat(thrown).as("thrown by subscribe").isInstanceOf(MongoCommandException.class);
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(catchThrowable(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add))).as("thrown by a second subscribe with the same id once MongoDB answers").isNull();
    }

    @Test
    void start_throws_an_UnsupportedStartAtException_when_the_attempt_at_the_present_failed_and_the_dynamic_position_resolves_to_the_present_even_after_mongodb_can_be_reached_again() {
        // Given: MongoDB fails the subscribe's ping and answers every later one
        model.stop();
        executor.release();
        FailPoint.failing(mongoClient, "ping", FailPoint.times(1), BAD_VALUE);
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = model.subscribe(subscriptionId, StartAt.dynamic(StartAt::now), delivered::add);

        // When
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then
        assertThat(thrown).as("thrown by start").isInstanceOf(UnsupportedStartAtException.class).rootCause().isInstanceOf(MongoCommandException.class);
        assertThat(catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)))).as("thrown by waiting for the subscription to start").isInstanceOf(UnsupportedStartAtException.class);
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void a_resume_at_a_fixed_checkpoint_while_subscribe_asks_for_the_present_delivers_nothing_when_the_attempt_fails_and_subscribe_throws() throws Exception {
        // Given: an event written after the checkpoint, and the subscribe's ping held until the resumed run had time to deliver it
        model.stop();
        executor.release();
        StartAt checkpointBeforeTheEvent = aCheckpointAtTheCurrentOperationTime();
        eventStore().write(UUID.randomUUID().toString(), 0, List.of(anEvent()));
        CountDownLatch pinging = new CountDownLatch(1);
        CountDownLatch pingFails = new CountDownLatch(1);
        CountDownLatch handled = new CountDownLatch(1);
        MongoTimeoutException pingFailure = new MongoTimeoutException("MongoDB cannot be reached");
        onPing = () -> {
            pinging.countDown();
            awaitUninterruptibly(pingFails);
            throw pingFailure;
        };
        String subscriptionId = UUID.randomUUID().toString();
        FutureTask<Subscription> subscribing = new FutureTask<>(() -> model.subscribe(subscriptionId, StartAt.now(), event -> {
            delivered.add(event);
            handled.countDown();
        }));
        Thread.ofPlatform().start(subscribing);

        // When
        try {
            assertThat(awaitUninterruptibly(pinging)).as("the subscribe pinged").isTrue();
            model.resumeSubscription(subscriptionId, checkpointBeforeTheEvent);
            handled.await(5, TimeUnit.SECONDS);
        } finally {
            pingFails.countDown();
        }
        Throwable thrown = catchThrowable(() -> subscribing.get(30, TimeUnit.SECONDS));
        await().atMost(Duration.ofSeconds(10)).until(() -> executor.getCompletedTaskCount() == executor.getTaskCount());

        // Then
        assertThat(delivered).as("events delivered to the action").isEmpty();
        assertThat(thrown).as("thrown by subscribe").hasCauseReference(pingFailure);
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void a_resume_interrupted_while_subscribe_asks_for_the_present_leaves_the_subscription_paused_without_refusing_it_and_a_later_resume_delivers() throws Exception {
        // Given: the subscribe's ping held until the resumed run was interrupted while it waited for the attempt at the present
        model.stop();
        executor.release();
        List<String> toldTheListener = new CopyOnWriteArrayList<>();
        model.addStartRefusalListener(listenerThatRecordsEachCallIn(toldTheListener));
        CountDownLatch pinging = new CountDownLatch(1);
        CountDownLatch pingAnswers = new CountDownLatch(1);
        onPing = () -> {
            pinging.countDown();
            awaitUninterruptibly(pingAnswers);
        };
        String subscriptionId = UUID.randomUUID().toString();
        FutureTask<Subscription> subscribing = new FutureTask<>(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));
        Thread.ofPlatform().start(subscribing);

        // When
        Subscription resumed;
        try {
            assertThat(awaitUninterruptibly(pinging)).as("the subscribe pinged").isTrue();
            int tasksBefore = executor.tasks.size();
            resumed = model.resumeSubscription(subscriptionId);
            interruptWhileItWaits(executor.taskStartedAfter(tasksBefore));
        } finally {
            pingAnswers.countDown();
        }
        subscribing.get(30, TimeUnit.SECONDS);
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(5)));

        // Then
        assertThat(model.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(model.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(thrown).as("thrown by waiting for the interrupted resume to start").isInstanceOf(UnsupportedStartAtException.class);
        assertThat(toldTheListener).as("calls to the start refusal listener").containsExactly("held paused " + subscriptionId);
        assertThat(model.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(15))).as("a later resume started").isTrue();
        CloudEvent event = anEvent();
        eventStore().write(UUID.randomUUID().toString(), 0, List.of(event));
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId).containsExactly(event.getId()));
    }

    @Test
    void start_throws_an_UnsupportedStartAtException_when_its_run_is_interrupted_while_subscribe_asks_for_the_present() throws Exception {
        // Given: the subscribe's ping held until the started run was interrupted while it waited for the attempt at the present
        model.stop();
        executor.release();
        List<String> toldTheListener = new CopyOnWriteArrayList<>();
        model.addStartRefusalListener(listenerThatRecordsEachCallIn(toldTheListener));
        CountDownLatch pinging = new CountDownLatch(1);
        CountDownLatch pingAnswers = new CountDownLatch(1);
        onPing = () -> {
            pinging.countDown();
            awaitUninterruptibly(pingAnswers);
        };
        String subscriptionId = UUID.randomUUID().toString();
        FutureTask<Subscription> subscribing = new FutureTask<>(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));
        Thread.ofPlatform().start(subscribing);
        FutureTask<Void> starting = new FutureTask<>(() -> {
            model.start(true);
            return null;
        });

        // When
        try {
            assertThat(awaitUninterruptibly(pinging)).as("the subscribe pinged").isTrue();
            int tasksBefore = executor.tasks.size();
            Thread.ofPlatform().start(starting);
            interruptWhileItWaits(executor.taskStartedAfter(tasksBefore));
        } finally {
            pingAnswers.countDown();
        }
        subscribing.get(30, TimeUnit.SECONDS);
        Throwable thrown = catchThrowable(() -> starting.get(10, TimeUnit.SECONDS));

        // Then
        assertThat(thrown).as("thrown by start").isInstanceOf(ExecutionException.class).cause().isInstanceOf(UnsupportedStartAtException.class);
        assertThat(model.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(toldTheListener).as("calls to the start refusal listener").containsExactly("held paused " + subscriptionId);
    }

    /**
     * Interrupts the thread of {@code task} once it waits, which is where its run waits for the subscribe's attempt at
     * the present, and returns once the run has ended.
     */
    private static void interruptWhileItWaits(Task task) throws InterruptedException {
        await().atMost(Duration.ofSeconds(10)).until(() -> task.thread().getState() == Thread.State.TIMED_WAITING);
        task.thread().interrupt();
        assertThat(task.ended().await(10, TimeUnit.SECONDS)).as("the interrupted run ended").isTrue();
    }

    private static StartRefusalListener listenerThatRecordsEachCallIn(List<String> calls) {
        return new StartRefusalListener() {
            @Override
            public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
                calls.add("start refusal of " + subscriptionId);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
                calls.add("held paused " + subscriptionId);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
                calls.add("held paused " + subscriptionId + " for a catch-up");
            }

            @Override
            public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
                calls.add("stored position moved earlier for " + subscriptionId);
            }
        };
    }

    /**
     * Runs {@link #onPing} before each ping the model sends to ask for the present, so a test can hold or fail it.
     * Every other call goes to the database as it is.
     */
    private MongoDatabase databaseThatRunsOnPingBeforeEachPing() {
        MongoDatabase target = database;
        return (MongoDatabase) Proxy.newProxyInstance(MongoDatabase.class.getClassLoader(), new Class<?>[]{MongoDatabase.class}, (proxy, method, args) -> {
            if (method.getName().equals("runCommand") && args != null && args.length == 1 && MongoCommons.CURRENT_OPERATION_TIME_COMMAND.equals(args[0])) {
                onPing.run();
            }
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    // Asked through the database itself, so onPing doesn't see it
    private StartAt aCheckpointAtTheCurrentOperationTime() {
        BsonTimestamp operationTime = database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND).get(MongoCommons.OPERATION_TIME, BsonTimestamp.class);
        return StartAt.checkpoint(new MongoOperationTimeCheckpoint(operationTime));
    }

    private static boolean awaitUninterruptibly(CountDownLatch latch) {
        try {
            return latch.await(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private MongoEventStore eventStore() {
        return new MongoEventStore(mongoClient, database, eventCollection, new EventStoreConfig(TimeRepresentation.RFC_3339_STRING));
    }

    private static CloudEvent anEvent() {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(URI.create("urn:occurrent:test"))
                .withType("SomethingHappened")
                .withTime(OffsetDateTime.now().truncatedTo(ChronoUnit.MILLIS))
                .build();
    }

    private record Task(Thread thread, CountDownLatch ended) {
    }

    /**
     * Holds every task it is given until {@link #release()}, then runs the held ones and every later one on a thread
     * of its own, so the model works as it would on a plain cached pool once the test lets it. Each task records the
     * thread it runs on and when it ends.
     */
    private static final class HeldExecutor extends ThreadPoolExecutor {
        private final List<Runnable> held = new ArrayList<>();
        private final List<Task> tasks = new CopyOnWriteArrayList<>();
        private boolean holding = true;

        HeldExecutor() {
            super(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>());
        }

        @Override
        public void execute(Runnable command) {
            Runnable task = () -> {
                Task started = new Task(Thread.currentThread(), new CountDownLatch(1));
                tasks.add(started);
                try {
                    command.run();
                } finally {
                    started.ended().countDown();
                }
            };
            synchronized (this) {
                if (holding) {
                    held.add(task);
                    return;
                }
            }
            super.execute(task);
        }

        Task taskStartedAfter(int tasksBefore) {
            await().atMost(Duration.ofSeconds(10)).until(() -> tasks.size() > tasksBefore);
            return tasks.get(tasksBefore);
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
