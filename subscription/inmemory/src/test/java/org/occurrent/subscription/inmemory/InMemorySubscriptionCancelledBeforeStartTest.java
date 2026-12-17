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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.api.blocking.Subscription;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

public class InMemorySubscriptionCancelledBeforeStartTest {

    private InMemorySubscriptionModel model;

    @AfterEach
    void shutdown() {
        if (model != null) {
            model.shutdown();
        }
    }

    @Test
    void a_subscription_cancelled_before_its_task_ran_does_not_report_started_once_the_task_runs() {
        // Given
        HoldingDispatcher dispatcher = new HoldingDispatcher();
        model = new InMemorySubscriptionModel(dispatcher, RetryStrategy.none());
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = model.subscribe(subscriptionId, __ -> {
        });
        assertThat(dispatcher.held).hasSize(1);

        // When
        model.cancelSubscription(subscriptionId);
        dispatcher.held.get(0).run();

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
        model = new InMemorySubscriptionModel(new HoldingDispatcher(), RetryStrategy.none());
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

    /** Keeps the submitted task instead of running it, so a test decides when, and whether, it runs. */
    private static class HoldingDispatcher extends AbstractExecutorService {
        final List<Runnable> held = new CopyOnWriteArrayList<>();

        @Override
        public void execute(Runnable command) {
            held.add(command);
        }

        @Override
        public void shutdown() {
        }

        @Override
        public List<Runnable> shutdownNow() {
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }
    }
}
