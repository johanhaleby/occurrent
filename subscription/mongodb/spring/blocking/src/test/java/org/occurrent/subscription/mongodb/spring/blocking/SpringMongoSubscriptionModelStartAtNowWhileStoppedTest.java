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
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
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
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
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
    private final RefusingAfterTheFirstTask refusingExecutor = new RefusingAfterTheFirstTask();
    private final ThreadPoolExecutor singleThread = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    private final List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
    private final AtomicInteger pings = new AtomicInteger();
    private volatile IntConsumer onPing = ping -> {
    };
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
        refusingExecutor.shutdownNow();
        singleThread.shutdownNow();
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
    void cancelling_a_paused_subscription_whose_attempt_at_the_present_failed_returns_without_waiting_for_the_retries_and_stops_them() {
        // Given: every ping loses its connection, and the first retry on the executor is held while it pings
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(100)));
        executor.release();
        FailPoint.closingTheConnectionOf(mongoClient, pingCommandName(), FailPoint.ALWAYS_ON);
        CountDownLatch retrying = new CountDownLatch(1);
        CountDownLatch retryGoesOn = new CountDownLatch(1);
        onPing = ping -> {
            if (ping == 2) {
                retrying.countDown();
                awaitUninterruptibly(retryGoesOn);
            }
        };
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = assertTimeoutPreemptively(Duration.ofSeconds(30), () -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));
        assertThat(awaitUninterruptibly(retrying)).as("the executor retried the failed attempt of the subscribe").isTrue();

        // When
        Duration cancelTook;
        try {
            long startedAt = System.nanoTime();
            model.cancelSubscription(subscriptionId);
            cancelTook = Duration.ofNanos(System.nanoTime() - startedAt);
        } finally {
            retryGoesOn.countDown();
        }
        longEnoughForAnotherRetryToPing();

        // Then
        assertThat(subscription).as("subscription returned while the attempt at the present failed").isNotNull();
        assertThat(cancelTook).as("time the cancel took").isLessThan(Duration.ofSeconds(5));
        assertThat(pings).as("pings, the subscribe's and the retry's the cancel came during").hasValue(2);
        assertThat(model.subscriptionIds()).as("subscriptions left after the cancel").doesNotContain(subscriptionId);
    }

    @Test
    void an_executor_that_refuses_the_retry_of_a_failed_attempt_at_the_present_makes_subscribe_throw_and_frees_the_id_even_after_a_resume_and_a_pause_meanwhile() {
        // Given: the executor runs the resume's run and refuses what comes after it, and the subscribe's ping is held until the resume and the pause are done
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)), refusingExecutor);
        CountDownLatch pinging = new CountDownLatch(1);
        CountDownLatch pingFails = new CountDownLatch(1);
        onPing = ping -> {
            pinging.countDown();
            awaitUninterruptibly(pingFails);
            throw new MongoTimeoutException("MongoDB cannot be reached");
        };
        String subscriptionId = UUID.randomUUID().toString();
        FutureTask<Subscription> subscribing = new FutureTask<>(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));
        Thread.ofPlatform().start(subscribing);

        // When
        try {
            assertThat(awaitUninterruptibly(pinging)).as("the subscribe pinged").isTrue();
            model.resumeSubscription(subscriptionId);
            model.pauseSubscription(subscriptionId);
        } finally {
            pingFails.countDown();
        }
        Throwable thrown = catchThrowable(() -> subscribing.get(30, TimeUnit.SECONDS));

        // Then
        assertThat(thrown).as("thrown by subscribe").hasCauseReference(refusingExecutor.refusal);
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void an_error_from_the_attempt_at_the_present_is_thrown_by_subscribe_and_frees_the_id() {
        // Given
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)));
        executor.release();
        AttemptError error = new AttemptError();
        onPing = ping -> {
            throw error;
        };
        String subscriptionId = UUID.randomUUID().toString();

        // When
        Throwable thrown = catchThrowable(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));

        // Then
        assertThat(thrown).as("thrown by subscribe").isSameAs(error);
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        onPing = ping -> {
        };
        assertThat(catchThrowable(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add))).as("thrown by a second subscribe with the same id").isNull();
    }

    @Test
    void a_retry_strategy_that_does_not_retry_makes_the_failed_attempt_of_the_subscribe_the_only_ping() {
        // Given
        model = modelWith(RetryStrategy.none());
        executor.release();
        onPing = ping -> {
            throw new MongoTimeoutException("ping " + ping);
        };

        // When
        model.subscribe(UUID.randomUUID().toString(), StartAt.now(), delivered::add);
        await().atMost(Duration.ofSeconds(10)).until(() -> executor.getCompletedTaskCount() == 1);

        // Then
        assertThat(pings).as("pings").hasValue(1);
    }

    @Test
    void a_retry_strategy_of_two_attempts_counts_the_failed_attempt_of_the_subscribe_as_its_first_and_tells_its_error_listener_of_it() {
        // Given
        List<String> errorsTold = new CopyOnWriteArrayList<>();
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(2).onError(e -> errorsTold.add(e.getMessage())));
        executor.release();
        onPing = ping -> {
            throw new MongoTimeoutException("ping " + ping);
        };

        // When
        model.subscribe(UUID.randomUUID().toString(), StartAt.now(), delivered::add);
        await().atMost(Duration.ofSeconds(10)).until(() -> executor.getCompletedTaskCount() == 1);

        // Then
        assertThat(pings).as("pings").hasValue(2);
        assertThat(errorsTold).as("errors told to the error listener").contains("ping 1");
    }

    @Test
    void start_throws_an_UnsupportedStartAtException_when_the_retry_strategy_gave_up_asking_for_the_present_even_after_mongodb_can_be_reached_again() {
        // Given
        model = modelWith(RetryStrategy.none());
        executor.release();
        MongoTimeoutException pingFailure = new MongoTimeoutException("MongoDB cannot be reached");
        onPing = ping -> {
            throw pingFailure;
        };
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = model.subscribe(subscriptionId, StartAt.now(), delivered::add);
        await().atMost(Duration.ofSeconds(10)).until(() -> executor.getCompletedTaskCount() == 1);
        onPing = ping -> {
        };

        // When
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then
        assertThat(thrown).as("thrown by start").isInstanceOf(UnsupportedStartAtException.class).rootCause().isSameAs(pingFailure);
        assertThat(catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)))).as("thrown by waiting for the subscription to start").isInstanceOf(UnsupportedStartAtException.class);
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(pings).as("pings").hasValue(1);
    }

    @Test
    void a_resume_queued_ahead_of_the_retry_of_the_failed_attempt_at_the_present_is_refused_and_a_retry_strategy_that_does_not_retry_pings_once() throws Exception {
        // Given: the one thread of the executor is held until the subscribe's ping has failed, so the resume's run is queued ahead of the retry the subscribe hands off
        model = modelWith(RetryStrategy.none(), singleThread);
        CountDownLatch threadGoesOn = new CountDownLatch(1);
        singleThread.execute(() -> awaitUninterruptibly(threadGoesOn));
        CountDownLatch pinging = new CountDownLatch(1);
        CountDownLatch pingFails = new CountDownLatch(1);
        onPing = ping -> {
            pinging.countDown();
            awaitUninterruptibly(pingFails);
            throw new MongoTimeoutException("ping " + ping);
        };
        String subscriptionId = UUID.randomUUID().toString();
        FutureTask<Subscription> subscribing = new FutureTask<>(() -> model.subscribe(subscriptionId, StartAt.now(), delivered::add));
        Thread.ofPlatform().start(subscribing);
        Subscription resumed;
        try {
            assertThat(awaitUninterruptibly(pinging)).as("the subscribe pinged").isTrue();
            resumed = model.resumeSubscription(subscriptionId);
        } finally {
            pingFails.countDown();
        }
        subscribing.get(30, TimeUnit.SECONDS);

        // When
        threadGoesOn.countDown();
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(5)));
        await().atMost(Duration.ofSeconds(10)).until(() -> singleThread.getCompletedTaskCount() == singleThread.getTaskCount());

        // Then
        assertThat(pings).as("pings, across the subscribe, the resume and the retry").hasValue(1);
        assertThat(thrown).as("thrown by waiting for the resumed subscription to start").isInstanceOf(UnsupportedStartAtException.class);
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void a_resume_after_a_paused_run_missed_the_give_up_of_the_retry_strategy_is_refused_without_asking_for_the_present_again() {
        // Given: the retry on the executor is held while it pings, a resume's run waits for it and is paused, and then the retry fails too
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(2));
        executor.release();
        CountDownLatch retrying = new CountDownLatch(1);
        CountDownLatch retryFails = new CountDownLatch(1);
        onPing = ping -> {
            if (ping == 2) {
                retrying.countDown();
                awaitUninterruptibly(retryFails);
            }
            throw new MongoTimeoutException("ping " + ping);
        };
        String subscriptionId = UUID.randomUUID().toString();
        model.subscribe(subscriptionId, StartAt.now(), delivered::add);
        assertThat(awaitUninterruptibly(retrying)).as("the executor retried the failed attempt of the subscribe").isTrue();
        try {
            model.resumeSubscription(subscriptionId);
            await().atMost(Duration.ofSeconds(10)).until(() -> executor.getActiveCount() == 2);
            model.pauseSubscription(subscriptionId);
        } finally {
            retryFails.countDown();
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> executor.getActiveCount() == 0);

        // When
        Subscription resumed = model.resumeSubscription(subscriptionId);
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(5)));

        // Then
        assertThat(pings).as("pings, the subscribe's and the retry's").hasValue(2);
        assertThat(thrown).as("thrown by waiting for the resumed subscription to start").isInstanceOf(UnsupportedStartAtException.class).rootCause().hasMessage("ping 2");
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void a_subscription_at_now_on_a_running_model_is_refused_once_its_retry_strategy_gives_up_asking_for_the_present() {
        // Given
        model = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(2));
        executor.release();
        model.start(false);
        onPing = ping -> {
            throw new MongoTimeoutException("ping " + ping);
        };
        String subscriptionId = UUID.randomUUID().toString();

        // When
        Subscription subscription = model.subscribe(subscriptionId, StartAt.now(), delivered::add);
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));

        // Then
        assertThat(thrown).as("thrown by waiting for the subscription to start").isInstanceOf(UnsupportedStartAtException.class).rootCause().hasMessage("ping 2");
        assertThat(model.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(pings).as("pings, one for each attempt of the retry strategy").hasValue(2);
    }

    @Test
    void a_resume_at_now_after_the_retry_strategy_gave_up_asking_for_the_present_starts_at_its_own_present_and_delivers_an_event_written_after_it_started() {
        // Given
        model = modelWith(RetryStrategy.none());
        executor.release();
        onPing = ping -> {
            throw new MongoTimeoutException("ping " + ping);
        };
        String subscriptionId = UUID.randomUUID().toString();
        model.subscribe(subscriptionId, StartAt.now(), delivered::add);
        await().atMost(Duration.ofSeconds(10)).until(() -> executor.getCompletedTaskCount() == 1);
        onPing = ping -> {
        };

        // When
        boolean started = model.resumeSubscription(subscriptionId, StartAt.now()).waitUntilStarted(Duration.ofSeconds(15));
        CloudEvent event = anEvent();
        eventStore().write(UUID.randomUUID().toString(), 0, List.of(event));

        // Then
        assertThat(started).as("the resume started").isTrue();
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId).containsExactly(event.getId()));
    }

    private SpringMongoSubscriptionModel modelWith(RetryStrategy retryStrategy) {
        return modelWith(retryStrategy, executor);
    }

    private SpringMongoSubscriptionModel modelWith(RetryStrategy retryStrategy, ThreadPoolExecutor executor) {
        return new SpringMongoSubscriptionModel(templateThatCountsEachPing(), SpringMongoSubscriptionModelConfig.withConfig(eventCollectionName, TimeRepresentation.RFC_3339_STRING)
                .retryStrategy(retryStrategy).autoStartup(false).executor(executor));
    }

    /**
     * Counts every ping the model sends to ask for the present, and runs {@link #onPing} with its number before the
     * server gets it, so a test can hold or fail it. Every other command goes to the server as it is.
     */
    private MongoTemplate templateThatCountsEachPing() {
        return new MongoTemplate(mongoClient, DATABASE) {
            @Override
            public Document executeCommand(Document command) {
                if (MongoCommons.CURRENT_OPERATION_TIME_COMMAND.equals(command)) {
                    onPing.accept(pings.incrementAndGet());
                }
                return super.executeCommand(command);
            }
        };
    }

    private static String pingCommandName() {
        return MongoCommons.CURRENT_OPERATION_TIME_COMMAND.keySet().iterator().next();
    }

    private static boolean awaitUninterruptibly(CountDownLatch latch) {
        try {
            return latch.await(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void longEnoughForAnotherRetryToPing() {
        await().pollDelay(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(2)).until(() -> true);
    }

    private static final class AttemptError extends Error {
        AttemptError() {
            super("The attempt at the present failed with an error");
        }
    }

    /**
     * Runs the first task it is given on a thread of its own and refuses every later one.
     */
    private static final class RefusingAfterTheFirstTask extends ThreadPoolExecutor {
        final RejectedExecutionException refusal = new RejectedExecutionException("Refused every task after the first");
        private boolean ranOne;

        RefusingAfterTheFirstTask() {
            super(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>());
        }

        @Override
        public void execute(Runnable task) {
            synchronized (this) {
                if (ranOne) {
                    throw refusal;
                }
                ranOne = true;
            }
            super.execute(task);
        }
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
