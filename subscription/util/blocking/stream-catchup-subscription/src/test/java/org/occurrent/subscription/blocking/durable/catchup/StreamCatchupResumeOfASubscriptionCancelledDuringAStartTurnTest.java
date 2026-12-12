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
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.StartWithoutResumingSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A {@code start(true)} owes a resume only to a subscription that has a record when its turn ends. A cancel of b that is
 * under way while the start lists what to resume, and that returns before the turn ends, takes b's record, so the start
 * owes b nothing and a resume of b made meanwhile finds b unknown, as it does without the start, and does not report b
 * running when the model neither runs nor holds it paused.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupResumeOfASubscriptionCancelledDuringAStartTurnTest {

    private static final String A = "a";
    private static final String B = "b";
    private static final long BOUND_SECONDS = 10;

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final HoldingLiveModel live = new HoldingLiveModel(inMemory);
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final StreamCatchupSubscriptionModel model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));

    @BeforeEach
    void a_and_b_run() {
        model.subscribe(A, StartAtTime.beginningOfTime(), event -> {
        });
        model.subscribe(B, StartAtTime.beginningOfTime(), event -> {
        });
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> model.isRunning(A) && model.isRunning(B));
    }

    @AfterEach
    void shut_down() {
        shutDownOnADaemonThread(model::shutdown);
        shutDownOnADaemonThread(inMemory::shutdown);
    }

    @Test
    void a_resume_of_a_subscription_cancelled_inside_a_start_turn_throws_that_it_is_unknown_and_it_neither_runs_nor_is_paused() throws Exception {
        // Given a cancel of b held in the live delegate, released by the live start of a start(true) that waits there for the cancel to return
        CountDownLatch cancelInTheLiveDelegate = new CountDownLatch(1);
        CountDownLatch releaseTheCancel = new CountDownLatch(1);
        CountDownLatch cancelReturned = new CountDownLatch(1);
        AtomicBoolean cancelReturnedInTheStartTurn = new AtomicBoolean();
        CountDownLatch owedResumeOfBHeld = new CountDownLatch(1);
        CountDownLatch releaseTheOwedResume = new CountDownLatch(1);
        AtomicBoolean holdTheOwedResume = new AtomicBoolean(true);
        live.before = (call, id) -> {
            if (call.equals("cancelSubscription") && B.equals(id)) {
                cancelInTheLiveDelegate.countDown();
                awaitLatch(releaseTheCancel);
            } else if (call.equals("start")) {
                releaseTheCancel.countDown();
                cancelReturnedInTheStartTurn.set(awaitLatch(cancelReturned));
            } else if (B.equals(id) && Thread.currentThread().getName().startsWith("occurrent-catchup-start-resume") && holdTheOwedResume.compareAndSet(true, false)) {
                owedResumeOfBHeld.countDown();
                awaitLatch(releaseTheOwedResume);
            }
        };
        CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> {
            model.cancelSubscription(B);
            cancelReturned.countDown();
        }, daemonExecutor("cancel-of-b"));
        assertThat(cancelInTheLiveDelegate.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the cancel of b reached the live delegate").isTrue();
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-true"));
        // The start's resume of b is held in the live delegate when the start owes b one, and the start is done when it owes b none.
        // A start(true) off the lifecycle thread waits for its resumes, so it is not done while one is held
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> owedResumeOfBHeld.getCount() == 0 || start.isDone());
        assertThat(cancel).as("the cancel of b").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(cancelReturnedInTheStartTurn.get()).as("whether the cancel of b returned inside the start's turn").isTrue();

        // When b is resumed, with the start's resume of b held if the start owes b one
        Throwable thrown = catchThrowable(() -> model.resumeSubscription(B));
        releaseTheOwedResume.countDown();

        // Then the resume finds b unknown, as it does without the start, and b neither runs nor is paused once the start returned
        assertThat(thrown).as("what the resume of the cancelled b threw").isInstanceOf(UnknownSubscriptionException.class);
        assertThat(start).as("the start(true)").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(model.isRunning(B)).as("whether b runs").isFalse();
        assertThat(model.isPaused(B)).as("whether b is paused").isFalse();
    }

    @Test
    void a_start_true_resumes_nothing_for_a_paused_subscription_a_cancel_removed_inside_its_turn() throws Exception {
        // Given b is paused, and a cancel of b held in the live delegate, released by the live start of a start(true) that waits there for the cancel to return
        model.pauseSubscription(B);
        CountDownLatch cancelInTheLiveDelegate = new CountDownLatch(1);
        CountDownLatch releaseTheCancel = new CountDownLatch(1);
        CountDownLatch cancelReturned = new CountDownLatch(1);
        AtomicBoolean cancelReturnedInTheStartTurn = new AtomicBoolean();
        List<String> resumesInTheLiveDelegate = new CopyOnWriteArrayList<>();
        live.before = (call, id) -> {
            if (call.equals("cancelSubscription") && B.equals(id)) {
                cancelInTheLiveDelegate.countDown();
                awaitLatch(releaseTheCancel);
            } else if (call.equals("start")) {
                releaseTheCancel.countDown();
                cancelReturnedInTheStartTurn.set(awaitLatch(cancelReturned));
            } else if (call.equals("resumeSubscription")) {
                resumesInTheLiveDelegate.add(id);
            }
        };
        CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> {
            model.cancelSubscription(B);
            cancelReturned.countDown();
        }, daemonExecutor("cancel-of-b"));
        assertThat(cancelInTheLiveDelegate.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the cancel of b reached the live delegate").isTrue();

        // When the model is started with its subscriptions resumed
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-true"));

        // Then the cancel returned inside the start's turn, the start returns without throwing, and the live delegate got no resume of b
        assertThat(cancel).as("the cancel of b").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(cancelReturnedInTheStartTurn.get()).as("whether the cancel of b returned inside the start's turn").isTrue();
        assertThat(start).as("the start(true) whose turn the cancel of the paused b returned in").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resumesInTheLiveDelegate).as("the resumes the live delegate got").doesNotContain(B);
        assertThat(model.isRunning(B)).as("whether b runs").isFalse();
        assertThat(model.isPaused(B)).as("whether b is paused").isFalse();
    }

    private static boolean awaitLatch(CountDownLatch latch) {
        try {
            return latch.await(BOUND_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static void shutDownOnADaemonThread(Runnable shutdown) {
        try {
            CompletableFuture.runAsync(shutdown, daemonExecutor("shutdown")).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            // A call held for good holds the shutdown up, and the daemon threads end with the test JVM
        }
    }

    // The in-memory model as the live delegate, running a hook of the test with the name and the id of each call before it delegates
    private static final class HoldingLiveModel implements CheckpointAwareSubscriptionModel, StartWithoutResumingSubscriptions {
        private final InMemorySubscriptionModel delegate;
        volatile BiConsumer<String, @Nullable String> before = (call, id) -> {
        };

        HoldingLiveModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            before.accept("subscribe", subscriptionId);
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public void stop() {
            before.accept("stop", null);
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            before.accept("start", null);
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            before.accept("isRunning", subscriptionId);
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            before.accept("isPaused", subscriptionId);
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            before.accept("resumeSubscription", subscriptionId);
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            before.accept("pauseSubscription", subscriptionId);
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            before.accept("cancelSubscription", subscriptionId);
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }
}
