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
import io.cloudevents.core.builder.CloudEventBuilder;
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

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code stop()} that gives up waiting for the handover lock a replay of x holds leaves the children stopped and x not
 * paused, and the replay parks in its child before it lets the lock go. A resume of x that waits for that lock meanwhile
 * has to decide whether to start the children only once it holds the lock, where it finds x parked on a stopped child.
 * Had it decided before, it would run the replay again on the stopped child, where it parks once more and its handle
 * never starts.
 */
@DisplayName("CatchupSubscriptionModelResumeWhileAStoppedReplayHandsOverStartsTheModel")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelResumeWhileAStoppedReplayHandsOverStartsTheModelTest {

    private static final String X = "x";

    private final CountDownLatch inTheHandover = new CountDownLatch(1);
    private final CountDownLatch releaseTheHandover = new CountDownLatch(1);
    private final AtomicBoolean handoverHeld = new AtomicBoolean();
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_first_replay_of_x_is_held_in_its_handover_with_the_handover_lock_held() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(new DelegatingSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        model.runBetweenTheHandoverLockAndTheHandover(() -> {
            if (handoverHeld.compareAndSet(false, true)) {
                inTheHandover.countDown();
                awaitLatch(releaseTheHandover);
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheHandover.countDown();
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
    void a_resume_that_waited_for_the_handover_lock_starts_the_stopped_children_and_runs_the_replay() throws Exception {
        // Given a history for x, a replay of x held in its handover with the handover lock held, and a stop that gave up
        // waiting for that lock
        List<CloudEvent> history = new ArrayList<>(writeEvents(2));
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToX.add(event.getId()));
        assertThat(inTheHandover.await(10, TimeUnit.SECONDS)).as("whether the replay of x was held in its handover").isTrue();
        CompletableFuture<@Nullable Throwable> stop = supplyOnAnotherThread("stop-of-the-model", () -> {
            try {
                model.stop();
                return null;
            } catch (Throwable e) {
                return e;
            }
        });
        assertThat(stop.get(30, TimeUnit.SECONDS)).as("what the stop threw once it gave up on the handover lock of x").isInstanceOf(IllegalStateException.class);

        // When a resume of x waits for the handover lock, and the replay lets it go
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        eventually(5, () -> assertThat(waitsForTheHandoverLock(resumingThread.getNow(null))).as("whether the resume of x waits for the handover lock the replay of x holds").isTrue());
        releaseTheHandover.countDown();
        assertThat(resume).as("the resume of x once the replay of x let the handover lock go").succeedsWithin(15, TimeUnit.SECONDS);
        Subscription resumed = resume.get();

        // Then the handle the resume returned starts, the replay hands x over to the live model, and x delivers its
        // whole history, an event written after the handover included. The live model here subscribes from now, so
        // that event is written only once it runs x. The replay the resume runs again may deliver the events it
        // delivered before it parked a second time
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("whether the handle the resume of x returned started").isTrue();
        eventually(10, () -> assertThat(inMemory.isRunning(X)).as("whether the live model runs x").isTrue());
        history.addAll(writeEvents(1));
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered by the end of its resume").containsAll(idsOf(history)));
    }

    // Parked in the handover lock's timed wait, which gives up after ten seconds, so the replay is released well within that
    private static boolean waitsForTheHandoverLock(@Nullable Thread thread) {
        return thread != null
                && (thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.WAITING)
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("lockHandover"));
    }

    private List<CloudEvent> writeEvents(int count) {
        List<CloudEvent> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            events.add(event);
        }
        return events;
    }

    private static List<String> idsOf(List<CloudEvent> events) {
        return events.stream().map(CloudEvent::getId).toList();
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

    // Wraps the in-memory model, which a catch-up model needs to ask for a global checkpoint
    private static final class DelegatingSubscriptionModel implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        private final InMemorySubscriptionModel delegate;

        private DelegatingSubscriptionModel(InMemorySubscriptionModel delegate) {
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
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public void startGateOnly() {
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
            delegate.shutdown();
        }
    }
}
