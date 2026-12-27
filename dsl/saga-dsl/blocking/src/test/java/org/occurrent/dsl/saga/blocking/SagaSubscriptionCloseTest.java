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

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.command.CommandDispatcher;
import org.occurrent.dsl.saga.Saga;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.saga.SagaEnvelope;
import org.occurrent.dsl.saga.SagaEnvelope.TimerEntry;
import org.occurrent.dsl.saga.SagaInstances;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * {@link SagaSubscription#close()} waits a bounded time for a running poll and then releases the timer lease in the
 * calling thread, whether or not the poll has ended, so that another instance can drain the saga's timers. A poll that
 * is still running starts no further timer fire once close has been called.
 * <p>
 * Releasing the timer lease is best effort, so whatever it throws, close still has to return normally with the timer
 * poller stopped. A {@code RetryStrategy} configured with {@code mapError} can map a failure to a checked exception,
 * which the retry loop rethrows without wrapping, so what arrives here is not always a {@code RuntimeException}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@DisplayName("closing a saga subscription")
class SagaSubscriptionCloseTest {

    @Nested
    class While_no_poll_is_running {

        @Test
        void releases_the_lease_in_the_calling_thread_before_returning() {
            // Given
            ExecutorService timerPoller = Executors.newSingleThreadExecutor();
            RecordingLease lease = new RecordingLease(timerPoller);

            // When
            subscriptionOf(timerPoller, lease).close();

            // Then
            assertAll(
                    () -> assertThat(lease.released.getCount()).as("releases still missing").isZero(),
                    () -> assertThat(lease.releasingThread.get()).isSameAs(Thread.currentThread()),
                    () -> assertThat(lease.pollerTerminatedAtRelease).as("poller terminated at release").isTrue()
            );
        }
    }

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
        void releases_the_lease_only_after_the_release_poll_ends() throws InterruptedException {
            // Given
            CountDownLatch shutdownRequested = new CountDownLatch(1);
            ExecutorService releasePoller = new ShutdownSignallingPoller(shutdownRequested);
            RecordingLease lease = new RecordingLease(releasePoller);
            CountDownLatch endPoll = new CountDownLatch(1);
            Thread closer = new Thread(subscriptionOf(Executors.newSingleThreadExecutor(), releasePoller, lease)::close);
            try {
                holdPoll(releasePoller, endPoll);

                // When
                closer.start();
                assertThat(shutdownRequested.await(10, TimeUnit.SECONDS)).isTrue();
                // Well inside the 5 seconds close waits, and long enough for a close that doesn't wait to release
                boolean releasedWhilePollWasHeld = lease.released.await(500, TimeUnit.MILLISECONDS);
                endPoll.countDown();

                // Then
                assertAll(
                        () -> assertThat(releasedWhilePollWasHeld).as("lease released while a release poll was running").isFalse(),
                        () -> assertThat(lease.released.await(10, TimeUnit.SECONDS)).as("lease released").isTrue(),
                        () -> assertThat(lease.pollerTerminatedAtRelease).as("release poller terminated at release").isTrue()
                );
            } finally {
                endPoll.countDown();
                closer.join(Duration.ofSeconds(10));
                releasePoller.shutdownNow();
            }
        }

        @Test
        void releases_the_lease_only_after_a_poll_that_ends_after_the_interrupt() throws InterruptedException {
            // Given
            ExecutorService timerPoller = Executors.newSingleThreadExecutor();
            RecordingLease lease = new RecordingLease(timerPoller);
            CountDownLatch endPoll = new CountDownLatch(1);
            Thread closer = new Thread(subscriptionOf(timerPoller, lease)::close);
            try {
                CountDownLatch pollInterrupted = holdPoll(timerPoller, endPoll);

                // When
                closer.start();
                assertThat(pollInterrupted.await(20, TimeUnit.SECONDS)).as("poll interrupted").isTrue();
                boolean releasedWhilePollWasHeld = lease.released.getCount() == 0;
                endPoll.countDown();
                boolean closeReturned = closer.join(Duration.ofSeconds(30));

                // Then
                assertAll(
                        () -> assertThat(releasedWhilePollWasHeld).as("lease released while a poll was running").isFalse(),
                        () -> assertThat(closeReturned).as("close returned").isTrue(),
                        () -> assertThat(lease.released.await(10, TimeUnit.SECONDS)).as("lease released").isTrue(),
                        () -> assertThat(lease.pollerTerminatedAtRelease).as("poller terminated at release").isTrue()
                );
            } finally {
                endPoll.countDown();
                timerPoller.shutdownNow();
            }
        }

        @Test
        void releases_the_lease_in_the_calling_thread_before_returning_when_the_poll_never_ends() throws InterruptedException {
            // Given
            ExecutorService timerPoller = Executors.newSingleThreadExecutor();
            RecordingLease lease = new RecordingLease(timerPoller);
            CountDownLatch endPoll = new CountDownLatch(1);
            Thread closer = new Thread(subscriptionOf(timerPoller, lease)::close);
            try {
                CountDownLatch pollInterrupted = holdPoll(timerPoller, endPoll);

                // When
                closer.start();
                boolean closeReturned = closer.join(Duration.ofSeconds(30));
                boolean releasedWhenCloseReturned = lease.released.getCount() == 0;

                // Then
                assertAll(
                        () -> assertThat(closeReturned).as("close returned while the poll was running").isTrue(),
                        () -> assertThat(releasedWhenCloseReturned).as("lease released when close returned").isTrue(),
                        () -> assertThat(lease.releasingThread.get()).as("releasing thread").isSameAs(closer),
                        () -> assertThat(pollInterrupted.getCount()).as("interrupts still missing").isZero()
                );
            } finally {
                endPoll.countDown();
                timerPoller.shutdownNow();
            }
        }
    }

    @Nested
    class By_an_interrupted_thread {

        @Test
        void releases_the_lease_before_returning_and_keeps_the_interrupt_flag_when_the_poll_never_ends() throws InterruptedException {
            // Given
            ExecutorService timerPoller = Executors.newSingleThreadExecutor();
            RecordingLease lease = new RecordingLease(timerPoller);
            CountDownLatch endPoll = new CountDownLatch(1);
            SagaSubscription sagaSubscription = subscriptionOf(timerPoller, lease);
            AtomicBoolean releasedWhenCloseReturned = new AtomicBoolean();
            AtomicBoolean interruptedWhenCloseReturned = new AtomicBoolean();
            Thread closer = new Thread(() -> {
                Thread.currentThread().interrupt();
                sagaSubscription.close();
                interruptedWhenCloseReturned.set(Thread.currentThread().isInterrupted());
                releasedWhenCloseReturned.set(lease.released.getCount() == 0);
            });
            try {
                CountDownLatch pollInterrupted = holdPoll(timerPoller, endPoll);

                // When
                closer.start();
                boolean closeReturned = closer.join(Duration.ofSeconds(30));

                // Then
                assertAll(
                        () -> assertThat(closeReturned).as("close returned while the poll was running").isTrue(),
                        () -> assertThat(releasedWhenCloseReturned).as("lease released when close returned").isTrue(),
                        () -> assertThat(interruptedWhenCloseReturned).as("interrupt flag kept").isTrue(),
                        () -> assertThat(pollInterrupted.await(10, TimeUnit.SECONDS)).as("poll interrupted").isTrue()
                );
            } finally {
                endPoll.countDown();
                timerPoller.shutdownNow();
            }
        }

        @Test
        void still_waits_for_the_poll_to_end_before_releasing_the_lease() throws InterruptedException {
            // Given
            ExecutorService timerPoller = Executors.newSingleThreadExecutor();
            RecordingLease lease = new RecordingLease(timerPoller);
            CountDownLatch endPoll = new CountDownLatch(1);
            SagaSubscription sagaSubscription = subscriptionOf(timerPoller, lease);
            AtomicBoolean interruptedWhenCloseReturned = new AtomicBoolean();
            Thread closer = new Thread(() -> {
                Thread.currentThread().interrupt();
                sagaSubscription.close();
                interruptedWhenCloseReturned.set(Thread.currentThread().isInterrupted());
            });
            try {
                CountDownLatch pollInterrupted = holdPoll(timerPoller, endPoll);

                // When
                closer.start();
                assertThat(pollInterrupted.await(20, TimeUnit.SECONDS)).as("poll interrupted").isTrue();
                awaitTimedWaitingOrTerminated(closer);
                boolean releasedWhilePollWasHeld = lease.released.getCount() == 0;
                endPoll.countDown();
                boolean closeReturned = closer.join(Duration.ofSeconds(30));

                // Then
                assertAll(
                        () -> assertThat(releasedWhilePollWasHeld).as("lease released while a poll was running").isFalse(),
                        () -> assertThat(closeReturned).as("close returned").isTrue(),
                        () -> assertThat(lease.released.await(10, TimeUnit.SECONDS)).as("lease released").isTrue(),
                        () -> assertThat(interruptedWhenCloseReturned).as("interrupt flag kept").isTrue()
                );
            } finally {
                endPoll.countDown();
                timerPoller.shutdownNow();
            }
        }
    }

    @Nested
    class While_the_poll_is_firing_a_due_timer {

        private final SagaStateStore<String> store = SagaStateStore.inMemory();
        private final List<CancelOrder> dispatched = new CopyOnWriteArrayList<>();

        @Test
        void does_not_fire_the_due_timer_of_the_next_instance() throws InterruptedException {
            // Given
            seed("first", new TimerEntry("expiry", 1));
            seed("second", new TimerEntry("expiry", 2));

            // When
            closeWhileTheFirstFireIsDispatching();

            // Then
            assertAll(
                    () -> assertThat(dispatched).containsExactly(new CancelOrder("first", "expiry")),
                    () -> assertThat(timersOf("first")).as("timers of the instance whose fire was in flight").isEmpty(),
                    () -> assertThat(timersOf("second")).containsExactly(new TimerEntry("expiry", 2))
            );
        }

        @Test
        void does_not_fire_the_next_due_timer_of_the_same_instance() throws InterruptedException {
            // Given
            seed("first", new TimerEntry("expiry", 1), new TimerEntry("reminder", 2));

            // When
            closeWhileTheFirstFireIsDispatching();

            // Then
            assertAll(
                    () -> assertThat(dispatched).containsExactly(new CancelOrder("first", "expiry")),
                    () -> assertThat(timersOf("first")).containsExactly(new TimerEntry("reminder", 2))
            );
        }

        @Test
        void leaves_a_timer_that_the_new_holder_re_armed_at_a_later_instant_for_the_new_holder_to_fire() throws InterruptedException {
            // Given
            seed("first", new TimerEntry("expiry", 1));

            // When
            closeWhileTheFirstFireIsDispatching(() -> fireAndReArmAsTheNewHolder("first", new TimerEntry("expiry", 2)));

            // Then
            assertAll(
                    () -> assertThat(dispatched).containsExactly(new CancelOrder("first", "expiry")),
                    () -> assertThat(timersOf("first")).containsExactly(new TimerEntry("expiry", 2))
            );
        }

        @Test
        void leaves_a_timer_that_the_new_holder_re_armed_at_the_same_instant_for_the_new_holder_to_fire() throws InterruptedException {
            // Given
            seed("first", new TimerEntry("expiry", 1));

            // When
            closeWhileTheFirstFireIsDispatching(() -> fireAndReArmAsTheNewHolder("first", new TimerEntry("expiry", 1)));

            // Then
            assertAll(
                    () -> assertThat(dispatched).containsExactly(new CancelOrder("first", "expiry")),
                    () -> assertThat(timersOf("first")).containsExactly(new TimerEntry("expiry", 1))
            );
        }

        private void closeWhileTheFirstFireIsDispatching() throws InterruptedException {
            closeWhileTheFirstFireIsDispatching(() -> {
            });
        }

        // Replaces the instance the way another timer lease holder does when it fires the due timer and arms a new one
        private void fireAndReArmAsTheNewHolder(String sagaId, TimerEntry reArmed) {
            SagaEnvelope<String> current = SagaEnvelopes.of(store, null).find(sagaId).orElseThrow();
            SagaEnvelopes.of(store, null).compareAndSave(sagaId, new SagaEnvelope<>(sagaId, "expired", SagaStatus.ACTIVE, current.version() + 1, List.of(reArmed),
                    Map.of(), null, current.createdAt(), current.updatedAt(), null, null, true, null, Map.of(), null), current.version());
        }

        // Returns once the poll thread has ended, so whatever the poll was going to fire has been fired.
        // The other writer runs while the first dispatch is blocked and close is already waiting for the poll.
        private void closeWhileTheFirstFireIsDispatching(Runnable otherWriter) throws InterruptedException {
            CountDownLatch dispatching = new CountDownLatch(1);
            CountDownLatch mayFinish = new CountDownLatch(1);
            AtomicReference<Thread> pollThread = new AtomicReference<>();
            CommandDispatcher<CancelOrder> dispatcher = command -> {
                dispatched.add(command);
                if (pollThread.compareAndSet(null, Thread.currentThread())) {
                    dispatching.countDown();
                    awaitUninterruptibly(mayFinish);
                }
            };
            CloudEventConverter<OrderEvent> converter =
                    new JacksonCloudEventConverter.Builder<OrderEvent>(new ObjectMapper(), URI.create("urn:occurrent:saga-close-test")).build();
            InMemorySubscriptionModel subscriptionModel = new InMemorySubscriptionModel();
            SagaSubscription sagaSubscription = SagaRunner.<OrderEvent, CancelOrder>agnostic(subscriptionModel, converter)
                    .run("saga-close", timeoutSaga(), store, dispatcher, null,
                            SagaRunnerConfig.defaults().withTimerPollInterval(Duration.ofMillis(20)));
            Thread closer = new Thread(sagaSubscription::close);
            try {
                assertThat(dispatching.await(10, TimeUnit.SECONDS)).as("first timer fired").isTrue();
                closer.start();
                awaitTimedWaitingOrTerminated(closer);
                otherWriter.run();
                mayFinish.countDown();
                assertThat(closer.join(Duration.ofSeconds(30))).as("close returned").isTrue();
                assertThat(pollThread.get().join(Duration.ofSeconds(10))).as("poll ended").isTrue();
            } finally {
                mayFinish.countDown();
                sagaSubscription.close();
                subscriptionModel.shutdown();
            }
        }

        private Saga<OrderEvent, String, CancelOrder> timeoutSaga() {
            return Saga.<OrderEvent, String, CancelOrder>builder("waiting")
                    .correlate(OrderPlaced.class, OrderPlaced::orderId)
                    .startsOn(OrderPlaced.class)
                    .evolve(OrderPlaced.class, (state, event) -> "waiting")
                    .evolveOnTimeout("expiry", (state, timeout) -> "expired")
                    .reactOnTimeout("expiry", (state, timeout) -> List.of(SagaEffect.issue(new CancelOrder(timeout.sagaId(), "expiry"))))
                    .evolveOnTimeout("reminder", (state, timeout) -> "reminded")
                    .reactOnTimeout("reminder", (state, timeout) -> List.of(SagaEffect.issue(new CancelOrder(timeout.sagaId(), "reminder"))))
                    .build();
        }

        private void seed(String sagaId, TimerEntry... timers) {
            SagaEnvelopes.of(store, null).compareAndSave(sagaId, new SagaEnvelope<>(sagaId, "waiting", SagaStatus.ACTIVE, 1, List.of(timers),
                    Map.of(), null, Instant.ofEpochMilli(1), Instant.ofEpochMilli(1), null, null, true, null, Map.of(), null), 0);
        }

        private List<TimerEntry> timersOf(String sagaId) {
            return SagaEnvelopes.of(store, null).find(sagaId).orElseThrow().timers();
        }
    }

    @Test
    void stops_the_timer_poller_when_the_release_throws_a_checked_exception() {
        ExecutorService timerPoller = Executors.newSingleThreadExecutor();
        SagaSubscription sagaSubscription = new SagaSubscription(new NeverStartedSubscription(), timerPoller, Executors.newSingleThreadExecutor(),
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
        SagaSubscription sagaSubscription = new SagaSubscription(new NeverStartedSubscription(), timerPoller, Executors.newSingleThreadExecutor(),
                SagaInstances.of(SagaStateStore.inMemory()), new ReleaseThrows(new IllegalStateException("MongoDB is not answering")),
                "a-lease-key", "a-holder");

        assertThatCode(sagaSubscription::close).doesNotThrowAnyException();

        assertThat(timerPoller.isShutdown()).isTrue();
    }

    private static SagaSubscription subscriptionOf(ExecutorService timerPoller, CompetingConsumerStrategy strategy) {
        return subscriptionOf(timerPoller, Executors.newSingleThreadExecutor(), strategy);
    }

    private static SagaSubscription subscriptionOf(ExecutorService timerPoller, ExecutorService releasePoller, CompetingConsumerStrategy strategy) {
        return new SagaSubscription(new NeverStartedSubscription(), timerPoller, releasePoller,
                SagaInstances.of(SagaStateStore.inMemory()), strategy, "a-lease-key", "a-holder");
    }

    /**
     * Returns once a poll is running that ends only when {@code endPoll} is counted down, whatever interrupts it. The
     * returned latch is counted down when the poll is interrupted.
     */
    private static CountDownLatch holdPoll(ExecutorService timerPoller, CountDownLatch endPoll) throws InterruptedException {
        CountDownLatch pollStarted = new CountDownLatch(1);
        CountDownLatch pollInterrupted = new CountDownLatch(1);
        timerPoller.execute(() -> {
            pollStarted.countDown();
            boolean ended = false;
            while (!ended) {
                try {
                    endPoll.await();
                    ended = true;
                } catch (InterruptedException ignored) {
                    // The poll under test ignores the interrupt
                    pollInterrupted.countDown();
                }
            }
        });
        assertThat(pollStarted.await(10, TimeUnit.SECONDS)).isTrue();
        return pollInterrupted;
    }

    static void awaitUninterruptibly(CountDownLatch latch) {
        boolean ended = false;
        while (!ended) {
            try {
                if (!latch.await(30, TimeUnit.SECONDS)) {
                    throw new AssertionError("latch not released in time");
                }
                ended = true;
            } catch (InterruptedException ignored) {
                // The dispatch under test ignores the interrupt
            }
        }
    }

    /** A closer in a timed wait has called close() and is waiting for the poll. A terminated one did not wait. */
    static void awaitTimedWaitingOrTerminated(Thread closer) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        Thread.State state = closer.getState();
        while (state != Thread.State.TIMED_WAITING && state != Thread.State.TERMINATED) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("closer neither waiting nor terminated, but " + state);
            }
            Thread.onSpinWait();
            state = closer.getState();
        }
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
        private final AtomicReference<Thread> releasingThread = new AtomicReference<>();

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
            releasingThread.set(Thread.currentThread());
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

    sealed interface OrderEvent permits OrderPlaced {
    }

    record OrderPlaced(String orderId) implements OrderEvent {
    }

    record CancelOrder(String orderId, String timer) {
    }
}
