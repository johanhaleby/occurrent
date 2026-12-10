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
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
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
import org.occurrent.subscription.api.blocking.GateOnlyStartSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A resume of a paused subscription that waits for the handover lock the children share can get it while a
 * {@code shutdown()} forgets the catch-ups, before the shutdown has shut the live delegate down. The shutdown counts as
 * begun from the moment it flags the model, so the resume must see it then and resume nothing, or it resumes the
 * subscription in a live delegate that is being torn down.
 */
@DisplayName("CatchupSubscriptionModelShutdownWhileItForgetsTheCatchupsResumesNothing")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelShutdownWhileItForgetsTheCatchupsResumesNothingTest {

    private static final String X = "x";

    private final CountDownLatch handoverLockHeld = new CountDownLatch(1);
    private final CountDownLatch releaseTheHandoverLock = new CountDownLatch(1);
    private InMemorySubscriptionModel inMemory;
    private RecordingSubscriptionModel liveDelegate;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_records_its_resumes() {
        inMemory = new InMemorySubscriptionModel();
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        liveDelegate = new RecordingSubscriptionModel(inMemory);
        model = new CatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheHandoverLock.countDown();
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model"));
        try {
            shutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs is left on its daemon thread, the assertions of the test have already reported it
        }
    }

    @Test
    void a_resume_that_gets_the_handover_lock_while_the_shutdown_forgets_the_catchups_leaves_the_handle_unstarted_and_the_live_delegate_untouched() throws Exception {
        // Given a paused x whose handover lock another thread holds, and a resume of x waiting for that lock
        Subscription subscribed = model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
        });
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("whether x started").isTrue();
        model.pauseSubscription(X);
        AbstractCatchupSubscriptionModel streamChild = streamChildOf(model);
        CompletableFuture<Void> holder = holdTheHandoverLockOfX(streamChild);
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        eventually(5, () -> assertThat(waitsForTheHandoverLock(resumingThread.getNow(null))).as("whether the resume of x waits for its handover lock").isTrue());

        // When a shutdown gives the lock back while it forgets the catch-ups, and lets the resume run to its end there
        AtomicBoolean firstShutdown = new AtomicBoolean(true);
        streamChild.betweenShutdownMarksAndClear = () -> {
            if (firstShutdown.getAndSet(false)) {
                releaseTheHandoverLock.countDown();
                awaitQuietly(resume);
            }
        };
        CompletableFuture<Void> shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);

        // Then the resume returns a handle that never starts, and the live delegate was not asked to resume x
        assertThat(holder).as("the holder of the handover lock of x once released").succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(resume).as("the resume of x once the handover lock was given back").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(shutdown).as("the shutdown once the resume of x returned").succeedsWithin(10, TimeUnit.SECONDS);
        Subscription resumed = resume.get();
        assertAll(
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty(),
                () -> assertThat(resumed.waitUntilStarted(Duration.ofSeconds(1))).as("whether the handle the resume of x returned started").isFalse()
        );
    }

    private CompletableFuture<Void> holdTheHandoverLockOfX(AbstractCatchupSubscriptionModel child) throws InterruptedException {
        CompletableFuture<Void> holder = onAnotherThread("holder-of-the-handover-lock-of-x", () -> {
            try (AbstractCatchupSubscriptionModel.HandoverLock ignored = child.lockHandover(X)) {
                handoverLockHeld.countDown();
                awaitLatch(releaseTheHandoverLock);
            }
        });
        assertThat(handoverLockHeld.await(10, TimeUnit.SECONDS)).as("whether the handover lock of x is held").isTrue();
        return holder;
    }

    // Bounded, so a resume held up by the shutdown lets the shutdown go on and the assertions report what it did
    private static void awaitQuietly(CompletableFuture<?> future) {
        try {
            future.get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (TimeoutException | ExecutionException ignored) {
            // Reported by the assertions on the future
        }
    }

    // The children share their handover locks, so the lock of the child a subscribe with no filter routes to is the one
    private static AbstractCatchupSubscriptionModel streamChildOf(CatchupSubscriptionModel model) throws Exception {
        Field child = CatchupSubscriptionModel.class.getDeclaredField("streamCatchupSubscriptionModel");
        child.setAccessible(true);
        return (AbstractCatchupSubscriptionModel) child.get(model);
    }

    // Polls the lock with a timed try, so the thread is seen between polls as timed waiting
    private static boolean waitsForTheHandoverLock(Thread thread) {
        return thread != null
                && (thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.WAITING)
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("lockHandover"));
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static <T> CompletableFuture<T> supplyOnAnotherThread(String name, Supplier<T> call) {
        return CompletableFuture.supplyAsync(call, daemonExecutor(name));
    }

    private static void eventually(long seconds, Runnable assertion) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).untilAsserted(assertion::run);
        } catch (ConditionTimeoutException e) {
            // Awaitility wraps the last failed assertion, which is the one to report
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // Wraps the in-memory model, which a catch-up model needs to ask for a global checkpoint, and records the resumes,
    // starts and shutdowns asked of it
    private static final class RecordingSubscriptionModel implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        private final InMemorySubscriptionModel delegate;
        private final List<String> resumed = new CopyOnWriteArrayList<>();
        private final AtomicInteger starts = new AtomicInteger();
        private final AtomicInteger shutdowns = new AtomicInteger();

        private RecordingSubscriptionModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            starts.incrementAndGet();
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public void startGateOnly() {
            starts.incrementAndGet();
            GateOnlyStartSubscriptions.findIn(delegate).orElseThrow().startGateOnly();
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            resumed.add(subscriptionId);
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            shutdowns.incrementAndGet();
            delegate.shutdown();
        }
    }
}
