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

package org.occurrent.subscription.inmemory;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.internal.WorkerThreads;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

public class InMemorySubscriptionCancelledBeforeStartTest {

    private final HoldingWorkerThreads holdingWorkerThreads = new HoldingWorkerThreads();
    private InMemorySubscriptionModel model;

    @AfterEach
    void shutdown() {
        holdingWorkerThreads.release();
        if (model != null) {
            model.shutdown();
        }
    }

    @Test
    void a_subscription_cancelled_before_its_task_ran_does_not_report_started_once_the_task_runs() throws InterruptedException {
        // Given
        model = new InMemorySubscriptionModel(RetryStrategy.none(), DataFieldReader.refusing(), holdingWorkerThreads);
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = model.subscribe(subscriptionId, __ -> {
        });
        assertThat(holdingWorkerThreads.held).hasSize(1);

        // When
        model.cancelSubscription(subscriptionId);
        holdingWorkerThreads.runHeldWorkersToTheirEnd();

        // Then
        assertThat(subscription.waitUntilStarted(Duration.ofMillis(200))).isFalse();
    }

    @Test
    void a_subscription_that_started_still_reports_started_after_it_is_cancelled() {
        // Given
        model = new InMemorySubscriptionModel();
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = model.subscribe(subscriptionId, __ -> {
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).isTrue();

        // When
        model.cancelSubscription(subscriptionId);

        // Then
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
    }

    @Test
    void waiting_for_a_subscription_cancelled_before_its_task_ran_returns_false_without_waiting_out_the_timeout() {
        // Given
        model = new InMemorySubscriptionModel(RetryStrategy.none(), DataFieldReader.refusing(), holdingWorkerThreads);
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = model.subscribe(subscriptionId, __ -> {
        });
        model.cancelSubscription(subscriptionId);

        // When
        long startedAt = System.nanoTime();
        boolean started = subscription.waitUntilStarted(Duration.ofSeconds(10));
        Duration waited = Duration.ofNanos(System.nanoTime() - startedAt);

        // Then
        assertThat(started).isFalse();
        assertThat(waited).isLessThan(Duration.ofSeconds(5));
    }

    @Test
    void a_subscription_whose_worker_thread_cannot_be_created_leaves_no_subscription_behind() {
        IllegalStateException failure = new IllegalStateException("no worker thread");

        assertThatAFailedLaunchLeavesNoSubscription(failure, (subscriptionId, worker) -> {
            throw failure;
        });
    }

    @Test
    void a_subscription_whose_worker_thread_cannot_be_started_leaves_no_subscription_behind() {
        IllegalStateException failure = new IllegalStateException("thread did not start");

        assertThatAFailedLaunchLeavesNoSubscription(failure, (subscriptionId, worker) -> new Thread(worker) {
            @Override
            public void start() {
                throw failure;
            }
        });
    }

    private void assertThatAFailedLaunchLeavesNoSubscription(RuntimeException failure, WorkerThreads failingLaunch) {
        // Given a model whose first worker launch fails and whose later ones succeed
        AtomicBoolean firstLaunch = new AtomicBoolean(true);
        WorkerThreads platform = WorkerThreads.platform();
        model = new InMemorySubscriptionModel(RetryStrategy.none(), DataFieldReader.refusing(),
                (id, worker) -> (firstLaunch.getAndSet(false) ? failingLaunch : platform).newWorker(id, worker));
        String subscriptionId = UUID.randomUUID().toString();
        List<String> handledByFailed = new CopyOnWriteArrayList<>();
        List<String> handledBySecond = new CopyOnWriteArrayList<>();

        // When
        Throwable thrown = catchThrowable(() -> model.subscribe(subscriptionId, cloudEvent -> handledByFailed.add(cloudEvent.getId())));
        boolean knownAfterFailure = model.subscriptionIds().contains(subscriptionId);
        boolean runningAfterFailure = model.isRunning(subscriptionId);
        model.accept(List.of(cloudEvent("before")));
        model.subscribe(subscriptionId, cloudEvent -> handledBySecond.add(cloudEvent.getId()));
        model.accept(List.of(cloudEvent("after")));
        model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));

        // Then
        assertAll(
                () -> assertThat(thrown).isSameAs(failure),
                () -> assertThat(knownAfterFailure).as("the id is known after the failed subscribe").isFalse(),
                () -> assertThat(runningAfterFailure).as("running after the failed subscribe").isFalse(),
                () -> assertThat(handledByFailed).as("handled by the action of the failed subscribe").isEmpty(),
                () -> assertThat(handledBySecond).containsExactly("after")
        );
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Test")
                .build();
    }

    /** Keeps each worker thread from running its subscription until the test releases it. */
    private static final class HoldingWorkerThreads implements WorkerThreads {
        final List<Thread> held = new CopyOnWriteArrayList<>();
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public Thread newWorker(String subscriptionId, Runnable worker) {
            Thread thread = new Thread(() -> {
                try {
                    if (release.await(10, SECONDS)) {
                        worker.run();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            thread.setDaemon(true);
            held.add(thread);
            return thread;
        }

        void release() {
            release.countDown();
        }

        void runHeldWorkersToTheirEnd() throws InterruptedException {
            release();
            for (Thread thread : held) {
                thread.join(SECONDS.toMillis(5));
                assertThat(thread.isAlive()).as("the worker is still running").isFalse();
            }
        }
    }
}
