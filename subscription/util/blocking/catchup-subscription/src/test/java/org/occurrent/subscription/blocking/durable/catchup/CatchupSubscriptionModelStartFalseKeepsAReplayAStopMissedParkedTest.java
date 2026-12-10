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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A replay of x parks itself once it reads the model as stopped, which can come after a {@code stop()} set the flag and
 * before that stop lists the current attempts. The stop then misses the replay, but it owes the park all the same, so a
 * {@code start(false)} that comes after the park and before the replay checks whether to run again must not run it
 * again. A {@code start(true)} does run it, as it runs what a stop parked. The replay parks either from the check before an event,
 * where the stop does not wait for it, or from the end of the replay, under the handover lock, where the stop waits for
 * the handover and gives up after the lifecycle wait of 10 s, which the give-up tests here take.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelStartFalseKeepsAReplayAStopMissedParkedTest {

    private static final String X = "x";
    private static final Duration LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER = Duration.ofSeconds(2);

    private final CountDownLatch inTheAction = new CountDownLatch(1);
    private final CountDownLatch releaseTheAction = new CountDownLatch(1);
    private final CountDownLatch inTheStopBeforeItLists = new CountDownLatch(1);
    private final CountDownLatch releaseTheStop = new CountDownLatch(1);
    private final CountDownLatch heldBeforeTheCheck = new CountDownLatch(1);
    private final CountDownLatch releaseTheCheck = new CountDownLatch(1);
    private final AtomicBoolean stopHeld = new AtomicBoolean();
    private final AtomicBoolean checkHeld = new AtomicBoolean();
    private final AtomicInteger actionCalls = new AtomicInteger();
    private final AtomicReference<List<String>> framesOfThePark = new AtomicReference<>(List.of());
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_stop_and_whose_replay_can_be_held_where_they_miss_each_other() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(new DelegatingSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        model.runBetweenStoppedAndTheList(() -> {
            if (stopHeld.compareAndSet(false, true)) {
                inTheStopBeforeItLists.countDown();
                awaitLatch(releaseTheStop);
            }
        });
        model.runBetweenTheParkAndTheCheck(() -> {
            if (checkHeld.compareAndSet(false, true)) {
                framesOfThePark.set(Arrays.stream(Thread.currentThread().getStackTrace()).map(StackTraceElement::getMethodName).toList());
                heldBeforeTheCheck.countDown();
                awaitLatch(releaseTheCheck);
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheAction.countDown();
        releaseTheStop.countDown();
        releaseTheCheck.countDown();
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
    void start_false_does_not_run_a_replay_that_ends_under_the_handover_lock_when_a_stop_that_gave_up_missed_it() throws Exception {
        // Given a replay of x that parks from the end of the replay, which a stop that gave up on its handover missed
        List<CloudEvent> history = writeEvents(1);
        CompletableFuture<@Nullable Throwable> stop = aStopThatMissesTheReplayOfX(history, "endReplayIfStillCurrent");
        releaseTheStop.countDown();
        assertThat(stop.get(30, TimeUnit.SECONDS)).as("what the stop threw once it gave up on the handover").isInstanceOf(IllegalStateException.class);
        List<String> deliveredBeforeStart = List.copyOf(idsDeliveredToX);

        // When start(false) comes after the park, and then the replay checks whether to run again
        model.start(false);
        releaseTheCheck.countDown();

        // Then x stays parked and delivers nothing more
        assertThatXStaysParkedAndDeliversNothingMoreThan(deliveredBeforeStart);

        // And a resume of x runs the replay again
        model.resumeSubscription(X);
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its own resume").hasSizeGreaterThan(deliveredBeforeStart.size()));
    }

    @Test
    void start_true_runs_a_replay_that_ends_under_the_handover_lock_when_a_stop_that_gave_up_missed_it() throws Exception {
        // Given a replay of x that parks from the end of the replay, which a stop that gave up on its handover missed
        List<CloudEvent> history = writeEvents(1);
        CompletableFuture<@Nullable Throwable> stop = aStopThatMissesTheReplayOfX(history, "endReplayIfStillCurrent");
        releaseTheStop.countDown();
        assertThat(stop.get(30, TimeUnit.SECONDS)).as("what the stop threw once it gave up on the handover").isInstanceOf(IllegalStateException.class);
        int deliveredBeforeStart = idsDeliveredToX.size();

        // When start(true) comes after the park, and then the replay checks whether to run again
        CompletableFuture<Void> start = aStartTrueWhoseResumeOfXWaitsForTheHandoverLockOfX();
        releaseTheCheck.countDown();
        assertThat(start).as("start(true) once the replay of x gave its handover lock back").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay runs again and x is not left parked
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after start(true)").hasSizeGreaterThan(deliveredBeforeStart));
        assertThat(model.isPaused(X)).as("whether x reads as paused after start(true)").isFalse();
    }

    @Test
    void start_false_does_not_run_a_replay_that_parks_before_an_event_when_a_stop_that_returned_missed_it() throws Exception {
        // Given a replay of x that parks from the check before an event, which a stop that returned missed
        List<CloudEvent> history = writeEvents(2);
        CompletableFuture<@Nullable Throwable> stop = aStopThatMissesTheReplayOfX(history, "shouldKeepReplaying");
        releaseTheStop.countDown();
        assertThat(stop.get(30, TimeUnit.SECONDS)).as("what the stop threw").isNull();
        List<String> deliveredBeforeStart = List.copyOf(idsDeliveredToX);

        // When start(false) comes after the park, and then the replay checks whether to run again
        model.start(false);
        releaseTheCheck.countDown();

        // Then x stays parked and delivers nothing more
        assertThatXStaysParkedAndDeliversNothingMoreThan(deliveredBeforeStart);

        // And a resume of x delivers the event the replay had not reached
        model.resumeSubscription(X);
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its own resume").contains(history.get(1).getId()));
    }

    @Test
    void start_true_runs_a_replay_that_parks_before_an_event_when_a_stop_that_returned_missed_it() throws Exception {
        // Given a replay of x that parks from the check before an event, which a stop that returned missed
        List<CloudEvent> history = writeEvents(2);
        CompletableFuture<@Nullable Throwable> stop = aStopThatMissesTheReplayOfX(history, "shouldKeepReplaying");
        releaseTheStop.countDown();
        assertThat(stop.get(30, TimeUnit.SECONDS)).as("what the stop threw").isNull();

        // When start(true) comes after the park, and then the replay checks whether to run again
        CompletableFuture<Void> start = aStartTrueWhoseResumeOfXWaitsForTheHandoverLockOfX();
        releaseTheCheck.countDown();
        assertThat(start).as("start(true) once the replay of x gave its handover lock back").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay runs again, delivers the event it had not reached, and x is not left parked
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after start(true)").contains(history.get(1).getId()));
        assertThat(model.isPaused(X)).as("whether x reads as paused after start(true)").isFalse();
    }

    // A fresh model has begun no relaunch, so the count a stop snapshots when it lists equals the count the replay reads
    // afterwards whether or not the stop snapshots it. One stop and start(true) with no replay moves the count above that
    // initial 0, so only a snapshot taken at the listing keeps the two apart. The one-shot hold of the stop is spent
    // for the cycle and given back
    private void beginARelaunchBeforeTheRace() {
        stopHeld.set(true);
        model.stop();
        model.start(true);
        stopHeld.set(false);
    }

    // The replay of x is held in its action after its first event, or in the handover under its lock. A stop then sets
    // the stopped flag and is held before it lists the current attempts, and the replay reads the model as stopped,
    // parks and is held before it checks whether to run again, with its handover lock held. The stop comes back still
    // held, so the caller releases it, after which it lists no replay of x.
    private CompletableFuture<@Nullable Throwable> aStopThatMissesTheReplayOfX(List<CloudEvent> history, String parkedFrom) throws Exception {
        beginARelaunchBeforeTheRace();
        boolean fromTheEnd = parkedFrom.equals("endReplayIfStillCurrent");
        if (fromTheEnd) {
            AtomicBoolean heldInTheHandover = new AtomicBoolean();
            model.runBetweenTheHandoverLockAndTheHandover(() -> {
                if (heldInTheHandover.compareAndSet(false, true)) {
                    holdTheReplay();
                }
            });
        }
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
            idsDeliveredToX.add(event.getId());
            if (!fromTheEnd && actionCalls.incrementAndGet() == 1) {
                holdTheReplay();
            }
        });
        assertThat(inTheAction.await(10, TimeUnit.SECONDS)).as("whether the replay of x was held where its next step is the one that parks it").isTrue();
        CompletableFuture<@Nullable Throwable> stop = CompletableFuture.supplyAsync(() -> {
            try {
                model.stop();
                return null;
            } catch (Throwable e) {
                return e;
            }
        }, daemonExecutor("stop-of-the-model"));
        assertThat(inTheStopBeforeItLists.await(10, TimeUnit.SECONDS)).as("whether the stop set the stopped flag and is held before it lists the current attempts").isTrue();
        releaseTheAction.countDown();
        assertThat(heldBeforeTheCheck.await(10, TimeUnit.SECONDS)).as("whether the replay of x parked and is held before it checks whether to run again").isTrue();
        assertThat(framesOfThePark.get()).as("the frames of the park of x").contains(parkedFrom);
        if (!parkedFrom.equals("endReplayIfStillCurrent")) {
            assertThat(framesOfThePark.get()).as("the frames of the park of x").doesNotContain("endReplayIfStillCurrent");
        }
        assertThat(idsDeliveredToX).as("the events x delivered before it parked").containsExactly(history.get(0).getId());
        return stop;
    }

    // start(true) finds x parked and owes it a resume after its turn, whose thread waits for the handover lock the held
    // replay has, so the replay is released once it waits there
    private CompletableFuture<Void> aStartTrueWhoseResumeOfXWaitsForTheHandoverLockOfX() {
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        eventually(5, () -> assertThat(Thread.getAllStackTraces().keySet().stream().anyMatch(thread -> thread.getName().startsWith("occurrent-catchup-start-resume") && waitsForTheHandoverLock(thread)))
                .as("whether the resume start(true) owes x waits for the handover lock of x").isTrue());
        return start;
    }

    // Parked in the handover lock's timed wait, which gives up after ten seconds, so the replay is released well within that
    private static boolean waitsForTheHandoverLock(@Nullable Thread thread) {
        return thread != null
                && (thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.WAITING)
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("lockHandover"));
    }

    private void holdTheReplay() {
        inTheAction.countDown();
        awaitLatch(releaseTheAction);
    }

    // A parked replay stays put once the replay thread has put it there, and a replay that runs again delivers within the
    // time given, so a replay that was let through is seen either way
    private void assertThatXStaysParkedAndDeliversNothingMoreThan(List<String> delivered) {
        eventually(10, () -> assertThat(model.isPaused(X) || idsDeliveredToX.size() > delivered.size()).as("whether x reads as paused or its replay ran").isTrue());
        try {
            await().during(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(idsDeliveredToX).as("the events x delivered though start(false) allows no replay of it to run").containsExactlyElementsOf(delivered);
                assertThat(model.isPaused(X)).as("whether x reads as paused").isTrue();
            });
        } catch (ConditionTimeoutException e) {
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private List<CloudEvent> writeEvents(int count) {
        List<CloudEvent> events = new java.util.ArrayList<>();
        for (int i = 0; i < count; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            events.add(event);
        }
        return events;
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
