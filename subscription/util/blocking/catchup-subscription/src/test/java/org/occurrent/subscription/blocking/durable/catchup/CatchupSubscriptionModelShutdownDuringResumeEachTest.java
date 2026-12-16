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

package org.occurrent.subscription.blocking.durable.catchup;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.PreparedResumeSubscriptions;
import org.occurrent.subscription.api.blocking.StartWithoutResumingSubscriptions;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.HookedSubscriptionModel.awaitLatch;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupSubscriptionModelShutdownDuringResumeEachTest {

    private static final String CANCELLED = "cancelled";
    private static final String FIRST = "first";
    private static final String SECOND = "second";

    private InMemorySubscriptionModel inMemory;
    private ReportsTwoAsPaused wrapped;
    private CatchupSubscriptionModel model;
    private final List<CallOnAThread> calls = new ArrayList<>();

    @BeforeEach
    void create_a_model_over_a_wrapped_model_that_reports_two_subscriptions_as_paused_and_holds_a_cancel() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new ReportsTwoAsPaused(inMemory);
        model = new CatchupSubscriptionModel(wrapped, new InMemoryEventStore(inMemory).withoutStreamPosition(), new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_everything_and_shut_down() {
        try {
            wrapped.releaseTheCancel();
            wrapped.resumeReadsReleased.countDown();
            calls.forEach(CallOnAThread::awaitEnded);
        } finally {
            model.shutdown();
            inMemory.shutdown();
        }
    }

    @Test
    @Timeout(40)
    void a_start_that_waits_for_a_cancel_resumes_the_paused_subscriptions_once_the_cancel_has_returned() throws InterruptedException {
        // Given
        CallOnAThread start = aStartWaitingForACancel();

        // When
        wrapped.releaseTheCancel();

        // Then
        start.awaitEnded();
        assertThat(wrapped.resumed).as("the subscriptions resumed on the wrapped model").contains(FIRST, SECOND);
    }

    @Test
    @Timeout(40)
    void a_shutdown_while_start_resumes_are_preparing_keeps_them_from_opening_subscriptions() throws InterruptedException {
        wrapped.holdResumeReads = true;
        aStartWaitingForACancel();
        assertThat(wrapped.resumeReadsEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CallOnAThread shutdown = new CallOnAThread(model::shutdown);
        calls.add(shutdown);
        shutdown.awaitEnded();
        wrapped.releaseTheCancel();
        wrapped.resumeReadsReleased.countDown();

        // Then
        calls.forEach(CallOnAThread::awaitEnded);
        assertThat(wrapped.resumed).as("subscriptions resumed after shutdown").doesNotContain(FIRST, SECOND);
    }

    private CallOnAThread aStartWaitingForACancel() throws InterruptedException {
        model.subscribe(CANCELLED, null, StartAt.now(), event -> {
        });
        model.subscribe(FIRST, null, StartAt.now(), event -> {
        });
        model.subscribe(SECOND, null, StartAt.now(), event -> {
        });
        model.pauseSubscription(FIRST);
        model.pauseSubscription(SECOND);
        model.stop();
        calls.add(new CallOnAThread(() -> model.cancelSubscription(CANCELLED)));
        assertThat(wrapped.cancelEntered.await(5, TimeUnit.SECONDS)).as("the cancel is inside the wrapped model's cancel").isTrue();
        CallOnAThread start = new CallOnAThread(() -> model.start(true));
        calls.add(start);
        start.awaitReturnedOrWaiting();
        return start;
    }

    // One call on a thread of its own, which fails awaitEnded() when it threw
    private static final class CallOnAThread {
        private final Thread thread;
        private final AtomicReference<@Nullable Throwable> thrown = new AtomicReference<>();

        private CallOnAThread(Runnable body) {
            thread = new Thread(() -> {
                try {
                    body.run();
                } catch (Throwable e) {
                    thrown.set(e);
                }
            }, "call-on-a-thread");
            thread.setDaemon(true);
            thread.start();
        }

        // Returns once the call has ended or its thread waits or is blocked, as a call that waits for a lock does
        void awaitReturnedOrWaiting() {
            Set<Thread.State> waiting = Set.of(Thread.State.WAITING, Thread.State.TIMED_WAITING, Thread.State.BLOCKED, Thread.State.TERMINATED);
            await().atMost(Duration.ofSeconds(10)).until(() -> waiting.contains(thread.getState()));
        }

        void awaitEnded() {
            try {
                thread.join(15_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            assertThat(thread.isAlive()).as("whether the call is still running 15 seconds after the test released what held it").isFalse();
            assertThat(thrown.get()).as("what the call threw").isNull();
        }
    }

    // It reports FIRST and SECOND as paused, in that order, and holds the cancel of CANCELLED until it is released
    private static final class ReportsTwoAsPaused implements CheckpointAwareSubscriptionModel, IntrospectableSubscriptions, StartWithoutResumingSubscriptions {
        private final InMemorySubscriptionModel delegate;
        final CountDownLatch cancelEntered = new CountDownLatch(1);
        final List<String> resumed = new CopyOnWriteArrayList<>();
        private volatile boolean holdResumeReads;
        private final CountDownLatch resumeReadsEntered = new CountDownLatch(3);
        private final CountDownLatch resumeReadsReleased = new CountDownLatch(1);
        private final CountDownLatch cancelReleased = new CountDownLatch(1);
        private final Set<String> paused = ConcurrentHashMap.newKeySet();

        private ReportsTwoAsPaused(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        void releaseTheCancel() {
            cancelReleased.countDown();
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
            if (holdResumeReads && type == PreparedResumeSubscriptions.class) {
                resumeReadsEntered.countDown();
                awaitLatch(resumeReadsReleased);
            }
            return CheckpointAwareSubscriptionModel.super.capability(type);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public Set<String> subscriptionIds() {
            return new LinkedHashSet<>(List.of(FIRST, SECOND));
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return !isPaused(subscriptionId) && delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            resumed.add(subscriptionId);
            paused.remove(subscriptionId);
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            paused.add(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            if (CANCELLED.equals(subscriptionId)) {
                cancelEntered.countDown();
                try {
                    if (!cancelReleased.await(30, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("cancel not released");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }
}
