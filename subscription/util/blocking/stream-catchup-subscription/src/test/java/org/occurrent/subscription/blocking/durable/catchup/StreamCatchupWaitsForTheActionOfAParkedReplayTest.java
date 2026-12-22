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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #1886. A replay lets an event through, and a stop or a pause parks the replay before it calls the action. A
 * cancel, stop or pause made after that must still wait for the action the replay let through, not return ahead of it.
 * That holds while the replay is parked, and also once a start or a resume has run it again as a new attempt that has
 * let nothing through.
 */
@DisplayName("StreamCatchupWaitsForTheActionOfAParkedReplay")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupWaitsForTheActionOfAParkedReplayTest {

    private static final String B = "b";
    private static final String ACTION_STILL_RAN = "still ran for an event its catch-up replay delivered";

    private final CountDownLatch heldInTheGap = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch parkedByTheStop = new CountDownLatch(1);
    private final CountDownLatch actionEntered = new CountDownLatch(1);
    private final AtomicBoolean heldOnce = new AtomicBoolean();
    private final AtomicBoolean callReturned = new AtomicBoolean();
    private final List<Boolean> actionsStartedAfterTheCallReturned = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_replay_of_b_is_held_between_letting_its_first_event_through_and_calling_the_action() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        model.runBetweenHandoverLockAndAction(() -> {
            if (heldOnce.compareAndSet(false, true)) {
                heldInTheGap.countDown();
                awaitLatch(release);
            }
        });
        model.runBetweenTheParkAndTheCheck(parkedByTheStop::countDown);
    }

    @AfterEach
    void release_everything_and_shut_down() {
        release.countDown();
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
    void a_cancel_made_while_a_stop_waits_for_the_action_a_parked_replay_let_through_does_not_return_before_that_action_starts() throws Exception {
        // Given a history for b, and a replay of b held after it let the first event through and before the action
        writeEvents(2);
        CompletableFuture<Subscription> subscribe = supplyOnAnotherThread("subscribe-of-b", () -> model.subscribe(B, StartAtTime.beginningOfTime(), event -> {
            actionsStartedAfterTheCallReturned.add(callReturned.get());
            actionEntered.countDown();
        }));
        try {
            assertThat(heldInTheGap.await(10, TimeUnit.SECONDS)).as("whether the replay of b let its first event through and is held before the action").isTrue();

            // And a stop that parked the replay of b and waits for the action it let through
            CompletableFuture<Void> stop = onAnotherThread("stop-of-the-model", model::stop);
            assertThat(parkedByTheStop.await(10, TimeUnit.SECONDS)).as("whether the stop parked the replay of b").isTrue();

            // When b is cancelled, and the replay calls the action once the cancel returned or a while has passed
            CompletableFuture<Void> cancel = onAnotherThread("cancel-of-b", () -> {
                model.cancelSubscription(B);
                callReturned.set(true);
            });
            try {
                cancel.get(300, TimeUnit.MILLISECONDS);
            } catch (TimeoutException waitsForTheAction) {
                // The cancel waits for the action the replay let through, which the release below lets run
            }
            release.countDown();

            // Then the action for the first event started before the cancel returned
            assertThat(cancel).as("the cancel of b").succeedsWithin(10, TimeUnit.SECONDS);
            assertThat(stop).as("the stop made while the replay of b was held").succeedsWithin(10, TimeUnit.SECONDS);
            assertThat(actionEntered.await(10, TimeUnit.SECONDS)).as("whether the action for the event the replay of b let through ran").isTrue();
            assertThat(actionsStartedAfterTheCallReturned).as("for each call to the action of b, whether it started after the cancel of b returned").containsOnly(false);
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_cancel_made_after_a_stop_and_a_start_does_not_return_before_the_action_the_earlier_attempt_let_through_starts() throws Exception {
        // Given a replay of b held after it let the first event through and before the action
        CompletableFuture<Subscription> subscribe = subscribeBAndHoldItBeforeTheAction();
        try {
            // And a stop that gave up waiting for the action, and a start that runs the parked replay again
            stopTheModel();
            startTheModel();

            // When b is cancelled
            // Then the action for the first event starts before the cancel returns
            assertDoesNotReturnBeforeTheActionStarts("cancel of b", () -> model.cancelSubscription(B));
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_cancel_made_after_a_pause_and_a_resume_does_not_return_before_the_action_the_earlier_attempt_let_through_starts() throws Exception {
        // Given a replay of b held after it let the first event through and before the action
        CompletableFuture<Subscription> subscribe = subscribeBAndHoldItBeforeTheAction();
        try {
            // And a pause that gave up waiting for the action, and a resume that runs the parked replay again
            pauseB();
            resumeB();

            // When b is cancelled
            // Then the action for the first event starts before the cancel returns
            assertDoesNotReturnBeforeTheActionStarts("cancel of b", () -> model.cancelSubscription(B));
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_stop_made_after_a_stop_and_a_start_does_not_return_before_the_action_the_earlier_attempt_let_through_starts() throws Exception {
        // Given a replay of b held after it let the first event through and before the action
        CompletableFuture<Subscription> subscribe = subscribeBAndHoldItBeforeTheAction();
        try {
            // And a stop that gave up waiting for the action, and a start that runs the parked replay again
            stopTheModel();
            startTheModel();

            // When the model is stopped again
            // Then the action for the first event starts before that stop returns
            assertDoesNotReturnBeforeTheActionStarts("second stop of the model", model::stop);
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_pause_made_after_a_pause_and_a_resume_does_not_return_before_the_action_the_earlier_attempt_let_through_starts() throws Exception {
        // Given a replay of b held after it let the first event through and before the action
        CompletableFuture<Subscription> subscribe = subscribeBAndHoldItBeforeTheAction();
        try {
            // And a pause that gave up waiting for the action, and a resume that runs the parked replay again
            pauseB();
            resumeB();

            // When b is paused again
            // Then the action for the first event starts before that pause returns
            assertDoesNotReturnBeforeTheActionStarts("second pause of b", () -> model.pauseSubscription(B));
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_cancel_made_from_the_action_of_an_earlier_attempt_does_not_wait_for_that_action_once_the_replay_runs_again() throws Exception {
        // Given a replay of b whose action cancels b, held after it let the first event through and before the action
        writeEvents(2);
        CountDownLatch cancelFromTheActionReturned = new CountDownLatch(1);
        CompletableFuture<Subscription> subscribe = supplyOnAnotherThread("subscribe-of-b", () -> model.subscribe(B, StartAtTime.beginningOfTime(), event -> {
            model.cancelSubscription(B);
            cancelFromTheActionReturned.countDown();
        }));
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);
        try {
            assertThat(heldInTheGap.await(10, TimeUnit.SECONDS)).as("whether the replay of b let its first event through and is held before the action").isTrue();

            // And a stop that gave up waiting for the action, and a start that runs the parked replay again
            stopTheModel();
            startTheModel();
            assertThat(warningsThatAnActionStillRan(logged)).as("the warnings of the stop, which gave up waiting for the action").hasSize(1);
            logged.list.clear();

            // When the action is called and cancels b
            release.countDown();

            // Then the cancel returns without waiting for the action it is made from
            assertThat(cancelFromTheActionReturned.await(10, TimeUnit.SECONDS)).as("whether the cancel made from the action returned").isTrue();
            assertThat(warningsThatAnActionStillRan(logged)).as("the warnings of the cancel made from the action").isEmpty();
        } finally {
            catchupLog.detachAppender(logged);
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_stop_made_while_an_earlier_stop_waits_for_the_held_action_does_not_return_before_that_action_starts() throws Exception {
        // Given a replay of b held after it let the first event through and before the action
        CompletableFuture<Subscription> subscribe = subscribeBAndHoldItBeforeTheAction();
        try {
            // And a stop that parked the replay of b and still waits for the action it let through
            CompletableFuture<Void> firstStop = onAnotherThread("first-stop-of-the-model", model::stop);
            assertThat(parkedByTheStop.await(10, TimeUnit.SECONDS)).as("whether the first stop parked the replay of b").isTrue();
            assertThat(firstStop).as("the first stop, which still waits").isNotDone();

            // When the model is stopped again
            // Then the action for the first event starts before that stop returns
            assertDoesNotReturnBeforeTheActionStarts("second stop of the model", model::stop);
            assertThat(firstStop).as("the first stop of the model").succeedsWithin(10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_stop_made_while_a_pause_waits_for_the_held_action_does_not_return_before_that_action_starts() throws Exception {
        // Given a replay of b held after it let the first event through and before the action
        CompletableFuture<Subscription> subscribe = subscribeBAndHoldItBeforeTheAction();
        try {
            // And a pause that parked the replay of b and still waits for the action it let through
            CompletableFuture<Void> pause = onAnotherThread("pause-of-b", () -> model.pauseSubscription(B));
            waitUntilBIsPaused();
            assertThat(pause).as("the pause of b, which still waits").isNotDone();

            // When the model is stopped
            // Then the action for the first event starts before the stop returns
            assertDoesNotReturnBeforeTheActionStarts("stop of the model", model::stop);
            assertThat(pause).as("the pause of b").succeedsWithin(10, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_cancel_made_after_two_stops_and_starts_does_not_return_before_the_action_the_first_attempt_let_through_starts() throws Exception {
        // Given a replay of b held after it let the first event through and before the action
        CompletableFuture<Subscription> subscribe = subscribeBAndHoldItBeforeTheAction();
        try {
            // And the model stopped and started twice, so the replay runs as its third attempt
            stopTheModel();
            startTheModel();
            stopTheModel();
            startTheModel();

            // When b is cancelled
            // Then the action for the first event starts before the cancel returns
            assertDoesNotReturnBeforeTheActionStarts("cancel of b", () -> model.cancelSubscription(B));
        } finally {
            release.countDown();
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_stop_made_while_a_parked_replay_is_being_run_again_does_not_return_before_the_action_of_the_earlier_attempt_returns() throws Exception {
        // Given a listener that holds the second time b is told that its catch-up started
        CountDownLatch relaunchHeldInTheListener = new CountDownLatch(1);
        CountDownLatch releaseTheListener = new CountDownLatch(1);
        AtomicInteger catchupsStarted = new AtomicInteger();
        model.listenForCatchup(B, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (catchupsStarted.incrementAndGet() == 2) {
                    relaunchHeldInTheListener.countDown();
                    awaitLatch(releaseTheListener);
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        // And an action of b that keeps running
        heldOnce.set(true);
        CountDownLatch releaseTheAction = new CountDownLatch(1);
        AtomicBoolean firstCall = new AtomicBoolean(true);
        AtomicBoolean firstCallReturned = new AtomicBoolean();
        writeEvents(2);
        CompletableFuture<Subscription> subscribe = supplyOnAnotherThread("subscribe-of-b", () -> model.subscribe(B, StartAtTime.beginningOfTime(), event -> {
            if (firstCall.compareAndSet(true, false)) {
                actionEntered.countDown();
                awaitLatch(releaseTheAction);
                firstCallReturned.set(true);
            }
        }));
        CompletableFuture<Void> relaunch = null;
        CompletableFuture<Void> stop = null;
        try {
            assertThat(actionEntered.await(10, TimeUnit.SECONDS)).as("whether the action of b is running").isTrue();

            // And a stop of the replays that gave up waiting for the action and parked the replay of b
            assertThat(onAnotherThread("stop-of-the-replays", model::stopReplay)).as("the stop of the replays").succeedsWithin(10, TimeUnit.SECONDS);

            // And a start(false) that lets replays run again and leaves the replay of b parked
            assertThat(onAnotherThread("start-false-of-the-model", () -> model.start(false))).as("the start(false) of the model").succeedsWithin(10, TimeUnit.SECONDS);
            assertThat(catchupsStarted).as("how many times b was told that its catch-up started after the start(false)").hasValue(1);

            // And another thread running the parked replay again, held in the listener
            relaunch = onAnotherThread("relaunch-of-parked-replays", model::relaunchParkedReplays);
            assertThat(relaunchHeldInTheListener.await(10, TimeUnit.SECONDS)).as("whether the relaunch of b is held in its listener").isTrue();
            assertThat(firstCallReturned).as("whether the action of b returned before the stop").isFalse();
            assertThat(relaunch).as("the relaunch held in the listener").isNotDone();

            // When the model is stopped
            stop = onAnotherThread("stop-of-the-model", model::stop);
            // Shorter than ACTION_WAIT, after which a stop that waits for the action gives up
            try {
                stop.get(500, TimeUnit.MILLISECONDS);
            } catch (TimeoutException waitsForTheAction) {
                // The stop waits for the action, which is released below
            }

            // Then the stop has not returned while the action is still running
            assertThat(stop.isDone()).as("whether stop() returned while the action of b let through before it was still running").isFalse();
            releaseTheAction.countDown();
            releaseTheListener.countDown();
            assertThat(stop).as("the stop of the model").succeedsWithin(10, TimeUnit.SECONDS);
        } finally {
            releaseTheListener.countDown();
            releaseTheAction.countDown();
            if (relaunch != null) {
                assertThat(relaunch).as("the relaunch of the parked replays").succeedsWithin(10, TimeUnit.SECONDS);
            }
            if (stop != null) {
                assertThat(stop).as("the stop of the model").succeedsWithin(15, TimeUnit.SECONDS);
            }
            assertThat(subscribe).as("the subscribe of b").succeedsWithin(10, TimeUnit.SECONDS);
        }
    }

    private void waitUntilBIsPaused() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!model.isPaused(B) && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(model.isPaused(B)).as("whether b is paused").isTrue();
    }

    // Subscribes b over two events and returns once its replay is held between letting the first one through and the action
    private CompletableFuture<Subscription> subscribeBAndHoldItBeforeTheAction() throws InterruptedException {
        writeEvents(2);
        CompletableFuture<Subscription> subscribe = supplyOnAnotherThread("subscribe-of-b", () -> model.subscribe(B, StartAtTime.beginningOfTime(), event -> {
            actionsStartedAfterTheCallReturned.add(callReturned.get());
            actionEntered.countDown();
        }));
        assertThat(heldInTheGap.await(10, TimeUnit.SECONDS)).as("whether the replay of b let its first event through and is held before the action").isTrue();
        return subscribe;
    }

    private void stopTheModel() {
        assertThat(onAnotherThread("stop-of-the-model", model::stop)).as("the stop of the model").succeedsWithin(10, TimeUnit.SECONDS);
    }

    private void startTheModel() {
        assertThat(onAnotherThread("start-of-the-model", model::start)).as("the start of the model").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(model.isRunning(B)).as("whether b runs again after the start").isTrue();
    }

    private void pauseB() {
        assertThat(onAnotherThread("pause-of-b", () -> model.pauseSubscription(B))).as("the pause of b").succeedsWithin(10, TimeUnit.SECONDS);
    }

    private void resumeB() {
        assertThat(onAnotherThread("resume-of-b", () -> model.resumeSubscription(B))).as("the resume of b").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(model.isRunning(B)).as("whether b runs again after the resume").isTrue();
    }

    // Makes the call, lets the held replay call the action once the call returned or a while has passed, and asserts
    // that the action started first
    private void assertDoesNotReturnBeforeTheActionStarts(String description, Runnable call) throws Exception {
        CompletableFuture<Void> underTest = onAnotherThread(description, () -> {
            call.run();
            callReturned.set(true);
        });
        try {
            underTest.get(300, TimeUnit.MILLISECONDS);
        } catch (TimeoutException waitsForTheAction) {
            // The call waits for the action the replay let through, which the release below lets run
        }
        release.countDown();

        assertThat(underTest).as("the " + description).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(actionEntered.await(10, TimeUnit.SECONDS)).as("whether the action for the event the replay of b let through ran").isTrue();
        assertThat(actionsStartedAfterTheCallReturned).as("for each call to the action of b, whether it started after the " + description + " returned").containsOnly(false);
    }

    private static List<String> warningsThatAnActionStillRan(ListAppender<ILoggingEvent> logged) {
        return new ArrayList<>(logged.list).stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .filter(message -> message.contains(ACTION_STILL_RAN))
                .toList();
    }

    private void writeEvents(int count) {
        for (int i = 0; i < count; i++) {
            eventStore.write(UUID.randomUUID().toString(), List.of(CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build()));
        }
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static <T> CompletableFuture<T> supplyOnAnotherThread(String name, Supplier<T> call) {
        return CompletableFuture.supplyAsync(call, daemonExecutor(name));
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
}
