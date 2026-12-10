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

import java.lang.reflect.Field;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A replay of x that reads the child it runs on as stopped parks itself under its handover lock, moving from the current
 * attempts to the parked replays. A {@code stop()} that set the flag before the replay read it, and lists the current attempts while
 * the replay goes to park, must find the replay in one of the two, so it waits for the park, and a resume of x after it
 * finds x paused on a stopped model and starts the model. Had the replay been in neither, the stop would miss it and
 * return, and the resume would read x as not paused, leave the model stopped and run the replay again on it, where it
 * parks once more and its handle never starts.
 */
@DisplayName("CatchupSubscriptionModelResumeAfterAStopWhileAReplayParksItselfRunsTheReplay")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelResumeAfterAStopWhileAReplayParksItselfRunsTheReplayTest {

    private static final String X = "x";

    private final CountDownLatch inTheAction = new CountDownLatch(1);
    private final CountDownLatch releaseTheAction = new CountDownLatch(1);
    private final CountDownLatch inTheStopBeforeItLists = new CountDownLatch(1);
    private final CountDownLatch releaseTheStop = new CountDownLatch(1);
    private final CountDownLatch inThePark = new CountDownLatch(1);
    private final CountDownLatch releaseThePark = new CountDownLatch(1);
    private final AtomicBoolean stopHeld = new AtomicBoolean();
    private final AtomicBoolean parkHeld = new AtomicBoolean();
    private final AtomicInteger actionCalls = new AtomicInteger();
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_stop_and_whose_replay_can_be_held_as_the_replay_parks_itself() throws Exception {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(new DelegatingSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        model.runBetweenStoppedAndTheList(() -> {
            if (stopHeld.compareAndSet(false, true)) {
                inTheStopBeforeItLists.countDown();
                awaitLatch(releaseTheStop);
            }
        });
        streamChildOf(model).runBeforeThePark(() -> {
            if (parkHeld.compareAndSet(false, true)) {
                inThePark.countDown();
                awaitLatch(releaseThePark);
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheAction.countDown();
        releaseTheStop.countDown();
        releaseThePark.countDown();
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
    void a_resume_after_a_stop_that_listed_as_the_replay_parked_itself_starts_the_model_and_runs_the_replay() throws Exception {
        // Given a history for x, a replay of x held in its action after the first event, and a stop held once it set the
        // stopped flag and before it lists the current attempts
        List<CloudEvent> history = writeEvents(2);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
            idsDeliveredToX.add(event.getId());
            if (actionCalls.incrementAndGet() == 1) {
                inTheAction.countDown();
                awaitLatch(releaseTheAction);
            }
        });
        assertThat(inTheAction.await(10, TimeUnit.SECONDS)).as("whether the replay of x was held in its action").isTrue();
        CompletableFuture<Thread> stoppingThread = new CompletableFuture<>();
        CompletableFuture<Void> stop = onAnotherThread("stop-of-the-model", () -> {
            stoppingThread.complete(Thread.currentThread());
            model.stop();
        });
        assertThat(inTheStopBeforeItLists.await(10, TimeUnit.SECONDS)).as("whether the stop set the stopped flag and is held before it lists the current attempts").isTrue();

        // And the replay reads the model as stopped and is held as it goes to park, with its handover lock held
        releaseTheAction.countDown();
        assertThat(inThePark.await(10, TimeUnit.SECONDS)).as("whether the replay of x is held as it goes to park").isTrue();

        // When the stop lists the current attempts, a resume of x follows it, and the replay parks once the stop or the
        // resume waits for its handover lock
        releaseTheStop.countDown();
        eventually(10, () -> assertThat(stop.isDone() || waitsForTheHandoverLock(stoppingThread.getNow(null))).as("whether the stop returned or waits for the handover lock of x").isTrue());
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        eventually(10, () -> assertThat(waitsForTheHandoverLock(stoppingThread.getNow(null)) || waitsForTheHandoverLock(resumingThread.getNow(null)))
                .as("whether the stop or the resume of x waits for the handover lock the replay of x holds").isTrue());
        releaseThePark.countDown();
        assertThat(stop).as("the stop once the replay of x parked").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(resume).as("the resume of x once the replay of x parked").succeedsWithin(10, TimeUnit.SECONDS);
        Subscription resumed = resume.get();

        // Then the handle the resume returned starts and the replay delivers the event it had not reached
        assertAll(
                () -> assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("whether the handle the resume of x returned started").isTrue(),
                () -> eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its resume").contains(history.get(1).getId()))
        );
    }

    // Parked in the handover lock's timed wait, which gives up after ten seconds, so the replay is released well within that
    private static boolean waitsForTheHandoverLock(@Nullable Thread thread) {
        return thread != null
                && (thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.WAITING)
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("lockHandover"));
    }

    // The child that replays x, which a subscribe with no filter and no position routes to
    private static AbstractCatchupSubscriptionModel streamChildOf(CatchupSubscriptionModel model) throws Exception {
        Field child = CatchupSubscriptionModel.class.getDeclaredField("streamCatchupSubscriptionModel");
        child.setAccessible(true);
        return (AbstractCatchupSubscriptionModel) child.get(model);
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
