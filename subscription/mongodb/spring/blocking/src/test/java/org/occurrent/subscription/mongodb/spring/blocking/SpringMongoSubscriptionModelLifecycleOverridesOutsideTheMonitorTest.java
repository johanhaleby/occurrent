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
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A start(true), a stop() and a shutdown() of the model decide under the model's monitor and then call the model's own
 * resumeSubscription(String), pauseSubscription(String) and cancelSubscription(String) without it. So an override of
 * one of them, which is application code, does not run with the monitor held, and a start or a stop it makes itself
 * neither fails nor waits for the call that made it.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class SpringMongoSubscriptionModelLifecycleOverridesOutsideTheMonitorTest {

    private static final String FIRST_ID = "first";
    private static final String SECOND_ID = "second";
    private static final String ANOTHER_ID = "another";
    private static final Duration STARTS_WITHIN = Duration.ofSeconds(10);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final AtomicReference<Object> theModel = new AtomicReference<>();
    private final List<SpringMongoSubscriptionModel> models = new CopyOnWriteArrayList<>();
    private MongoClient mongoClient;
    private MongoTemplate template;
    private ExecutorThatObservesItsCallers observedExecutor;

    @BeforeEach
    void create_the_executor_and_the_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("lifecycleoverrides"));
        mongoClient = MongoClients.create(connectionString);
        template = new MongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        observedExecutor = new ExecutorThatObservesItsCallers(theModel::get);
    }

    @AfterEach
    void shut_down_without_waiting_for_a_model_that_is_stuck() {
        List<CompletableFuture<Void>> shutdowns = models.stream().map(model -> runOnADaemonThread(model::shutdown)).toList();
        for (CompletableFuture<Void> shutdown : shutdowns) {
            try {
                shutdown.get(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException ignored) {
                // A model that is stuck cannot shut down, and its threads are daemon threads
            }
        }
        observedExecutor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void start_resumes_a_subscription_without_the_monitor_held_in_an_override_that_subscribes_at_a_custom_checkpoint_first() {
        // Given a model whose override of resumeSubscription subscribes another id at a custom checkpoint before it delegates, and a paused subscription
        List<Boolean> overrideHoldsTheMonitor = new CopyOnWriteArrayList<>();
        List<Boolean> checkpointReadHoldsTheMonitor = new CopyOnWriteArrayList<>();
        Checkpoint custom = () -> {
            checkpointReadHoldsTheMonitor.add(Thread.holdsLock(theModel.get()));
            return "custom-position";
        };
        AtomicBoolean subscribedAnother = new AtomicBoolean();
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public Subscription resumeSubscription(String subscriptionId) {
                if (subscribedAnother.compareAndSet(false, true)) {
                    overrideHoldsTheMonitor.add(Thread.holdsLock(this));
                    subscribe(ANOTHER_ID, StartAt.checkpoint(custom), __ -> {
                    });
                }
                return super.resumeSubscription(subscriptionId);
            }
        });
        model.subscribePaused(FIRST_ID, null, StartAt.now(), __ -> {
        });

        // When the model starts and resumes the paused subscription
        model.start(true);

        // Then the override, the read of the custom checkpoint and every hand-off to the executor ran without the monitor
        assertThat(model.isRunning(FIRST_ID)).as("the resumed subscription is running").isTrue();
        assertThat(overrideHoldsTheMonitor).as("whether the thread in resumeSubscription(..) holds the monitor").isNotEmpty().containsOnly(false);
        assertThat(checkpointReadHoldsTheMonitor).as("whether the thread that reads the custom checkpoint holds the monitor").isNotEmpty().containsOnly(false);
        assertThat(observedExecutor.calledWhileHoldingTheMonitor).as("whether the thread that hands a task to the executor holds the monitor").isNotEmpty().containsOnly(false);
    }

    @Test
    void stop_pauses_a_running_subscription_without_the_monitor_held_in_an_override_of_pause_subscription() {
        // Given a model whose override of pauseSubscription records whether the monitor is held, and a running subscription
        List<Boolean> overrideHoldsTheMonitor = new CopyOnWriteArrayList<>();
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public void pauseSubscription(String subscriptionId) {
                overrideHoldsTheMonitor.add(Thread.holdsLock(this));
                super.pauseSubscription(subscriptionId);
            }
        });
        assertThat(model.subscribe(FIRST_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).isTrue();

        // When the model stops
        model.stop();

        // Then the override ran without the monitor and the subscription is paused
        assertThat(overrideHoldsTheMonitor).as("whether the thread in pauseSubscription(..) holds the monitor").isNotEmpty().containsOnly(false);
        assertThat(model.isPaused(FIRST_ID)).as("the subscription is paused").isTrue();
    }

    @Test
    void shutdown_cancels_a_running_subscription_without_the_monitor_held_in_an_override_of_cancel_subscription() {
        // Given a model whose override of cancelSubscription records whether the monitor is held, and a running subscription
        List<Boolean> overrideHoldsTheMonitor = new CopyOnWriteArrayList<>();
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public void cancelSubscription(String subscriptionId) {
                overrideHoldsTheMonitor.add(Thread.holdsLock(this));
                super.cancelSubscription(subscriptionId);
            }
        });
        assertThat(model.subscribe(FIRST_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).isTrue();

        // When the model shuts down
        model.shutdown();

        // Then the override ran without the monitor
        assertThat(overrideHoldsTheMonitor).as("whether the thread in cancelSubscription(..) holds the monitor").isNotEmpty().containsOnly(false);
    }

    @Test
    void a_resume_throws_the_failure_of_the_executor_when_the_override_is_synchronized_and_a_second_resume_starts_the_subscription() {
        // Given a model whose override of resumeSubscription is synchronized, and a subscription held paused
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public synchronized Subscription resumeSubscription(String subscriptionId) {
                return super.resumeSubscription(subscriptionId);
            }
        });
        Subscription paused = model.subscribePaused(FIRST_ID, null, StartAt.now(), __ -> {
        });
        IllegalStateException failure = new IllegalStateException("Failed by the test");

        // When the executor fails the hand-off of the resume
        observedExecutor.failTheNextExecuteWith(failure);

        // Then the resume throws that failure rather than returning a subscription that never starts
        assertThatThrownBy(() -> model.resumeSubscription(FIRST_ID)).as("what the resume threw").isSameAs(failure);

        // And a second resume on the healthy executor starts the subscription, for the handle it returns and for the handle the subscribe returned
        Subscription resumedAgain = model.resumeSubscription(FIRST_ID);
        assertThat(resumedAgain.waitUntilStarted(STARTS_WITHIN)).as("the second resume's handle started").isTrue();
        assertThat(paused.waitUntilStarted(STARTS_WITHIN)).as("the handle of the paused subscription started").isTrue();
    }

    @Test
    void start_does_not_throw_when_an_override_of_resume_subscription_calls_start_after_it_resumed() {
        // Given a paused subscription and a model whose override of resumeSubscription starts the model once, after it resumed
        AtomicBoolean startedAgain = new AtomicBoolean();
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public Subscription resumeSubscription(String subscriptionId) {
                Subscription resumed = super.resumeSubscription(subscriptionId);
                if (startedAgain.compareAndSet(false, true)) {
                    start(true);
                }
                return resumed;
            }
        });
        model.subscribePaused(FIRST_ID, null, StartAt.now(), __ -> {
        });

        // When the model starts and resumes the subscription
        CompletableFuture<Void> start = runOnADaemonThread(() -> model.start(true));

        // Then the start completes and the subscription is running
        assertThat(start).as("the outer start(true)").succeedsWithin(STARTS_WITHIN);
        assertThat(startedAgain).as("the override started the model").isTrue();
        assertThat(model.isRunning(FIRST_ID)).as("the subscription is running").isTrue();
    }

    @Test
    void start_returns_when_an_override_of_resume_subscription_calls_start_and_the_executor_fails_the_hand_off_of_that_start() throws InterruptedException {
        // Given two paused subscriptions and a model whose override of resumeSubscription, once, resumes and waits until the executor has taken
        // the run, then makes the next hand-off to the executor fail and starts the model
        AtomicBoolean startedAgain = new AtomicBoolean();
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public Subscription resumeSubscription(String subscriptionId) {
                if (startedAgain.compareAndSet(false, true)) {
                    int handedOverBefore = observedExecutor.executeCalls.get();
                    Subscription resumed = super.resumeSubscription(subscriptionId);
                    await().atMost(STARTS_WITHIN).until(() -> observedExecutor.executeCalls.get() > handedOverBefore);
                    observedExecutor.failTheNextExecuteWith(new IllegalStateException("Failed by the test"));
                    start(true);
                    return resumed;
                }
                return super.resumeSubscription(subscriptionId);
            }
        });
        model.subscribePaused(FIRST_ID, null, StartAt.now(), __ -> {
        });
        model.subscribePaused(SECOND_ID, null, StartAt.now(), __ -> {
        });

        // When the model starts on another thread
        CountDownLatch returned = new CountDownLatch(1);
        runOnADaemonThread(() -> {
            try {
                model.start(true);
            } finally {
                returned.countDown();
            }
        });

        // Then the outer start returns, normally or with the failure, rather than waiting for a hand-off that waits for it
        assertThat(returned.await(10, TimeUnit.SECONDS)).as("the outer start(true) returned within 10 seconds").isTrue();
    }

    @Test
    void stop_does_not_throw_when_an_override_of_pause_subscription_calls_stop_after_it_paused() {
        // Given two running subscriptions and a model whose override of pauseSubscription stops the model once, after it paused
        AtomicBoolean stoppedAgain = new AtomicBoolean();
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public void pauseSubscription(String subscriptionId) {
                super.pauseSubscription(subscriptionId);
                if (stoppedAgain.compareAndSet(false, true)) {
                    stop();
                }
            }
        });
        assertThat(model.subscribe(FIRST_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).isTrue();
        assertThat(model.subscribe(SECOND_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).isTrue();

        // When the model stops
        CompletableFuture<Void> stop = runOnADaemonThread(model::stop);

        // Then the stop completes and both subscriptions are paused
        assertThat(stop).as("the outer stop()").succeedsWithin(STARTS_WITHIN);
        assertThat(stoppedAgain).as("the override stopped the model").isTrue();
        assertThat(model.isPaused(FIRST_ID)).as("the first subscription is paused").isTrue();
        assertThat(model.isPaused(SECOND_ID)).as("the second subscription is paused").isTrue();
    }

    @Test
    void a_start_returns_while_a_stop_waits_in_an_override_of_pause_subscription_and_the_subscriptions_end_up_as_if_the_stop_ran_first() {
        // Given two running subscriptions and a model whose override of pauseSubscription waits for the test before it pauses, the first time
        CountDownLatch enteredThePause = new CountDownLatch(1);
        CountDownLatch letThePauseGo = new CountDownLatch(1);
        AtomicBoolean firstPause = new AtomicBoolean(true);
        SpringMongoSubscriptionModel model = track(new SpringMongoSubscriptionModel(template, SpringMongoSubscriptionModelConfig.withConfig("events-" + UUID.randomUUID(), TimeRepresentation.RFC_3339_STRING).executor(observedExecutor).retryStrategy(RetryStrategy.none())) {
            @Override
            public void pauseSubscription(String subscriptionId) {
                if (firstPause.compareAndSet(true, false)) {
                    enteredThePause.countDown();
                    awaitUpToTenSeconds(letThePauseGo);
                }
                super.pauseSubscription(subscriptionId);
            }
        });
        assertThat(model.subscribe(FIRST_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).isTrue();
        assertThat(model.subscribe(SECOND_ID, StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).isTrue();
        try {
            // When one thread stops the model and waits in the override, and another thread starts the model
            CompletableFuture<Void> stop = runOnADaemonThread(model::stop);
            assertThat(awaitUpToTenSeconds(enteredThePause)).as("the stop reached the override of pauseSubscription(..)").isTrue();
            CompletableFuture<Void> start = runOnADaemonThread(() -> model.start(true));

            // Then the start returns while the stop waits
            assertThat(start).as("start(true) while a stop waits in pauseSubscription(..)").succeedsWithin(Duration.ofSeconds(5));

            // And once the stop goes on it returns, and the subscriptions are running as if the stop had run before the start
            letThePauseGo.countDown();
            assertThat(stop).as("the stop()").succeedsWithin(STARTS_WITHIN);
            assertThat(model.isRunning()).as("the model is running").isTrue();
            assertThat(model.isRunning(FIRST_ID)).as("the first subscription is running").isTrue();
            assertThat(model.isPaused(FIRST_ID)).as("the first subscription is paused").isFalse();
            assertThat(model.isRunning(SECOND_ID)).as("the second subscription is running").isTrue();
            assertThat(model.isPaused(SECOND_ID)).as("the second subscription is paused").isFalse();
        } finally {
            letThePauseGo.countDown();
        }
    }

    private <M extends SpringMongoSubscriptionModel> M track(M model) {
        theModel.set(model);
        models.add(model);
        return model;
    }

    private static boolean awaitUpToTenSeconds(CountDownLatch latch) {
        try {
            return latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // A daemon thread, so a call that never returns does not keep the JVM alive
    private static CompletableFuture<Void> runOnADaemonThread(Runnable task) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                task.run();
                done.complete(null);
            } catch (Throwable t) {
                done.completeExceptionally(t);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return done;
    }

    // A pool with a thread for every task. Counts the tasks handed to it, records for each whether the calling thread holds the monitor of the model, and
    // throws from the next execute after failTheNextExecuteWith(..).
    private static final class ExecutorThatObservesItsCallers extends ThreadPoolExecutor {
        final List<Boolean> calledWhileHoldingTheMonitor = new CopyOnWriteArrayList<>();
        final AtomicInteger executeCalls = new AtomicInteger();
        private final Supplier<Object> model;
        private final AtomicReference<RuntimeException> failureOfTheNextExecute = new AtomicReference<>();

        ExecutorThatObservesItsCallers(Supplier<Object> model) {
            super(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>(), daemonThreads(), new ThreadPoolExecutor.CallerRunsPolicy());
            this.model = model;
        }

        void failTheNextExecuteWith(RuntimeException failure) {
            failureOfTheNextExecute.set(failure);
        }

        @Override
        public void execute(Runnable task) {
            executeCalls.incrementAndGet();
            Object monitor = model.get();
            if (monitor != null) {
                calledWhileHoldingTheMonitor.add(Thread.holdsLock(monitor));
            }
            RuntimeException failure = failureOfTheNextExecute.getAndSet(null);
            if (failure != null) {
                throw failure;
            }
            super.execute(task);
        }

        private static ThreadFactory daemonThreads() {
            return task -> {
                Thread thread = new Thread(task);
                thread.setDaemon(true);
                return thread;
            };
        }
    }
}
