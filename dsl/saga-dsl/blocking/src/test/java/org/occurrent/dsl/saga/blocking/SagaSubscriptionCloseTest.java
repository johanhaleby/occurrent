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

package org.occurrent.dsl.saga.blocking;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.dsl.saga.SagaInstances;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.Subscription;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * {@link SagaSubscription#close()} releases the timer lease only once no poll is running and none can start, and always
 * releases it in the end.
 * <p>
 * Releasing the timer lease is best effort, so whatever it throws, close still has to return normally with the timer
 * poller stopped. A {@code RetryStrategy} configured with {@code mapError} can map a failure to a checked exception,
 * which the retry loop rethrows without wrapping, so what arrives here is not always a {@code RuntimeException}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@DisplayName("closing a saga subscription")
class SagaSubscriptionCloseTest {

    @Nested
    class While_a_poll_is_running {

        @Test
        void releases_the_lease_only_after_the_poll_ends() throws InterruptedException {
            // Given
            CountDownLatch shutdownRequested = new CountDownLatch(1);
            ExecutorService timerPoller = new ShutdownSignallingPoller(shutdownRequested);
            RecordingLease lease = new RecordingLease(timerPoller);
            CountDownLatch endPoll = new CountDownLatch(1);
            Thread closer = new Thread(subscriptionOf(timerPoller, lease)::close);
            try {
                holdPoll(timerPoller, endPoll);

                // When
                closer.start();
                assertThat(shutdownRequested.await(10, TimeUnit.SECONDS)).isTrue();
                boolean releasedWhilePollWasHeld = lease.released.getCount() == 0;
                endPoll.countDown();

                // Then
                assertAll(
                        () -> assertThat(releasedWhilePollWasHeld).as("lease released while a poll was running").isFalse(),
                        () -> assertThat(lease.released.await(10, TimeUnit.SECONDS)).as("lease released").isTrue(),
                        () -> assertThat(lease.pollerTerminatedAtRelease).as("poller terminated at release").isTrue()
                );
            } finally {
                endPoll.countDown();
                closer.join(Duration.ofSeconds(10));
                timerPoller.shutdownNow();
            }
        }

        @Test
        void releases_the_lease_after_close_has_returned_when_the_poll_outlasts_the_wait() throws InterruptedException {
            // Given
            ExecutorService timerPoller = Executors.newSingleThreadExecutor();
            RecordingLease lease = new RecordingLease(timerPoller);
            CountDownLatch endPoll = new CountDownLatch(1);
            Thread closer = new Thread(subscriptionOf(timerPoller, lease)::close);
            try {
                holdPoll(timerPoller, endPoll);

                // When
                closer.start();
                boolean closeReturned = closer.join(Duration.ofSeconds(30));
                boolean releasedWhilePollWasHeld = lease.released.getCount() == 0;
                endPoll.countDown();

                // Then
                assertAll(
                        () -> assertThat(closeReturned).as("close returned while the poll was running").isTrue(),
                        () -> assertThat(releasedWhilePollWasHeld).as("lease released while a poll was running").isFalse(),
                        () -> assertThat(lease.released.await(10, TimeUnit.SECONDS)).as("lease released").isTrue(),
                        () -> assertThat(lease.pollerTerminatedAtRelease).as("poller terminated at release").isTrue()
                );
            } finally {
                endPoll.countDown();
                timerPoller.shutdownNow();
            }
        }
    }

    @Test
    void stops_the_timer_poller_when_the_release_throws_a_checked_exception() {
        ExecutorService timerPoller = Executors.newSingleThreadExecutor();
        SagaSubscription sagaSubscription = new SagaSubscription(new NeverStartedSubscription(), timerPoller,
                SagaInstances.of(SagaStateStore.inMemory()), new ReleaseThrows(new IOException("mapped to a checked exception")),
                "a-lease-key", "a-holder");

        assertThatCode(sagaSubscription::close).doesNotThrowAnyException();

        assertThat(timerPoller.isShutdown())
                .as("the poller shutdown comes after the release, so a throw the catch misses skips it entirely")
                .isTrue();
    }

    @Test
    void stops_the_timer_poller_when_the_release_throws_an_unchecked_exception() {
        ExecutorService timerPoller = Executors.newSingleThreadExecutor();
        SagaSubscription sagaSubscription = new SagaSubscription(new NeverStartedSubscription(), timerPoller,
                SagaInstances.of(SagaStateStore.inMemory()), new ReleaseThrows(new IllegalStateException("MongoDB is not answering")),
                "a-lease-key", "a-holder");

        assertThatCode(sagaSubscription::close).doesNotThrowAnyException();

        assertThat(timerPoller.isShutdown()).isTrue();
    }

    private static SagaSubscription subscriptionOf(ExecutorService timerPoller, CompetingConsumerStrategy strategy) {
        return new SagaSubscription(new NeverStartedSubscription(), timerPoller,
                SagaInstances.of(SagaStateStore.inMemory()), strategy, "a-lease-key", "a-holder");
    }

    /** Returns once a poll is running that ends only when {@code endPoll} is counted down, whatever interrupts it. */
    private static void holdPoll(ExecutorService timerPoller, CountDownLatch endPoll) throws InterruptedException {
        CountDownLatch pollStarted = new CountDownLatch(1);
        timerPoller.execute(() -> {
            pollStarted.countDown();
            boolean ended = false;
            while (!ended) {
                try {
                    endPoll.await();
                    ended = true;
                } catch (InterruptedException ignored) {
                    // The poll under test ignores the interrupt
                }
            }
        });
        assertThat(pollStarted.await(10, TimeUnit.SECONDS)).isTrue();
    }

    private static final class ShutdownSignallingPoller extends ThreadPoolExecutor {
        private final CountDownLatch shutdownRequested;

        private ShutdownSignallingPoller(CountDownLatch shutdownRequested) {
            super(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
            this.shutdownRequested = shutdownRequested;
        }

        @Override
        public void shutdown() {
            super.shutdown();
            shutdownRequested.countDown();
        }
    }

    private static final class RecordingLease implements CompetingConsumerStrategy {
        private final ExecutorService timerPoller;
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicBoolean pollerTerminatedAtRelease = new AtomicBoolean();

        private RecordingLease(ExecutorService timerPoller) {
            this.timerPoller = timerPoller;
        }

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            return true;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            pollerTerminatedAtRelease.set(timerPoller.isTerminated());
            released.countDown();
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            return true;
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
        }
    }

    /**
     * Throws {@code failure} from the unregister, the way a retry strategy that has given up rethrows the failure it
     * gave up on. Rethrown unwrapped, so a checked one arrives at the caller as a checked one.
     */
    private record ReleaseThrows(Throwable failure) implements CompetingConsumerStrategy {
        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            return true;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            sneakyThrow(failure);
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            return true;
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
        }

        @SuppressWarnings("unchecked")
        private static <T extends Throwable> void sneakyThrow(Throwable throwable) throws T {
            throw (T) throwable;
        }
    }

    private record NeverStartedSubscription() implements Subscription {
        @Override
        public String id() {
            return "a-subscription";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return true;
        }
    }
}
