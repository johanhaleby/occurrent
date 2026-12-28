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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A replay of x parks itself once it reads the model as stopped, which can come after a {@code stop()} set the flag and
 * before that stop lists the current attempts. The stop then misses the replay, but it owes the park all the same, so a
 * {@code start(false)} that comes after the park and before the replay checks whether to run again must not run it
 * again. A {@code start(true)} does run it, as it runs what a stop parked. The replay parks either from the check before an event,
 * where the stop does not wait for it, or from the end of the replay, under the handover lock, where the stop waits for
 * the handover and gives up after the lifecycle wait of 10 s, which the give-up tests here take.
 * <p>
 * A {@code start(true)} keeps x paused when a pause holds the replay of x after the start let replays run again, both
 * when the start finds the replay parked in its turn and when it finds the claim of x busy and owes x the resume.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupStartFalseKeepsAReplayAStopMissedParkedTest {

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
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_stop_and_whose_replay_can_be_held_where_they_miss_each_other() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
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
        CompletableFuture<Void> start = aStartTrueWaitingForTheHandoverLockOfX();
        releaseTheCheck.countDown();
        assertThat(start).as("start(true) once the replay of x gave its handover lock back").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay runs again and x is not left parked
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after start(true)").hasSizeGreaterThan(deliveredBeforeStart));
        assertThat(model.hasParkedReplay(X)).as("whether the replay of x is parked after start(true)").isFalse();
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
        CompletableFuture<Void> start = aStartTrueWaitingForTheHandoverLockOfX();
        releaseTheCheck.countDown();
        assertThat(start).as("start(true) once the replay of x gave its handover lock back").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay runs again, delivers the event it had not reached, and x is not left parked
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after start(true)").contains(history.get(1).getId()));
        assertThat(model.hasParkedReplay(X)).as("whether the replay of x is parked after start(true)").isFalse();
    }

    @Test
    void start_true_leaves_x_paused_when_a_pause_of_its_replay_returned_before_the_start_resumes_it_in_its_turn() throws Exception {
        // Given a history for x and a stopped model
        List<CloudEvent> history = writeEvents(2);
        stopWithoutHoldingTheStop();

        // And, once start(true) lets replays run again and before it resumes anything, a subscribe of x whose replay is
        // held in its action after the first event, and a pause of x that holds the replay and returns
        AtomicReference<@Nullable Throwable> pauseThrew = new AtomicReference<>();
        AtomicBoolean pausedInTheTurn = new AtomicBoolean();
        model.runBetweenTheLiveStartAndTheResumes(once(() -> {
            subscribeXHeldInItsActionAfterTheFirstEvent();
            assertThat(onAnotherThread("pause-of-x", () -> pauseX(pauseThrew))).as("the pause of x made after start(true) let replays run again").succeedsWithin(10, TimeUnit.SECONDS);
            releaseTheAction.countDown();
            pausedInTheTurn.set(true);
        }));
        AtomicBoolean deferred = new AtomicBoolean();
        model.runBeforeAStartDefersAResume(() -> deferred.set(true));

        // When start(true) resumes what it finds parked
        model.start(true);

        // Then the start asked about x in its turn, the pause returned normally, and x stays paused and gets no event
        // written after the pause
        assertThat(pausedInTheTurn).as("whether x was subscribed and paused in the turn of start(true)").isTrue();
        assertThat(deferred).as("whether start(true) left a resume until after its turn").isFalse();
        assertThat(pauseThrew.get()).as("what the pause of x threw").isNull();
        assertThatXStaysPausedAndGetsNothingPastTheFirstEventOf(history);
    }

    @Test
    void start_true_leaves_x_paused_when_a_pause_of_its_replay_counts_itself_before_the_start_records_the_resume_it_owes_x() throws Exception {
        // Given a history for x and a stopped model
        List<CloudEvent> history = writeEvents(2);
        stopWithoutHoldingTheStop();

        // And a pause of x held once it took effect and before it counts itself, with the claim of x held
        CountDownLatch pauseTookEffect = new CountDownLatch(1);
        CountDownLatch releaseThePause = new CountDownLatch(1);
        model.runBetweenAPauseAndItsCount(once(() -> {
            pauseTookEffect.countDown();
            awaitLatch(releaseThePause, 10);
        }));

        // And, once start(true) lets replays run again and before it resumes anything, a subscribe of x whose replay is
        // held in its action after the first event, and that pause of x, which holds the replay and parks it
        AtomicReference<@Nullable Throwable> pauseThrew = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> pause = new AtomicReference<>();
        model.runBetweenTheLiveStartAndTheResumes(once(() -> {
            subscribeXHeldInItsActionAfterTheFirstEvent();
            pause.set(onAnotherThread("pause-of-x", () -> pauseX(pauseThrew)));
            awaitLatch(pauseTookEffect, 10);
            releaseTheAction.countDown();
            eventually(10, () -> assertThat(model.hasParkedReplay(X)).as("whether the pause of x parked its replay").isTrue());
        }));

        // And the start finds the claim of x busy, asks whether it still resumes x, and is held before it records the
        // resume it owes x, while the pause counts itself and returns
        AtomicBoolean deferred = new AtomicBoolean();
        model.runBeforeAStartDefersAResume(once(() -> {
            releaseThePause.countDown();
            assertThat(pause.get()).as("the pause of x once it counted itself").succeedsWithin(10, TimeUnit.SECONDS);
            deferred.set(true);
        }));

        // When start(true) records the resume it owes x and runs it after its turn
        model.start(true);

        // Then the start left the resume of x until after its turn, the pause returned normally, and x stays paused and
        // gets no event written after the pause
        assertThat(deferred).as("whether start(true) left the resume of x until after its turn once the pause had returned").isTrue();
        assertThat(pauseThrew.get()).as("what the pause of x threw").isNull();
        assertThatXStaysPausedAndGetsNothingPastTheFirstEventOf(history);
    }

    // The one-shot holds of the stop and of the check after a park are spent, so the stop returns at once and a replay
    // the pause holds is not held again
    private void stopWithoutHoldingTheStop() {
        stopHeld.set(true);
        checkHeld.set(true);
        model.stop();
    }

    // Subscribes x on its own thread, since the caller is the start(true) the hook holds, and returns once the replay of
    // x is held in its action after the first event
    private void subscribeXHeldInItsActionAfterTheFirstEvent() {
        CompletableFuture<Void> subscribe = onAnotherThread("subscribe-of-x", () -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
            idsDeliveredToX.add(event.getId());
            if (actionCalls.incrementAndGet() == 1) {
                holdTheReplay();
            }
        }));
        assertThat(subscribe).as("the subscribe of x made after start(true) let replays run again").succeedsWithin(10, TimeUnit.SECONDS);
        awaitLatch(inTheAction, 10);
    }

    private void pauseX(AtomicReference<@Nullable Throwable> threw) {
        try {
            model.pauseSubscription(X);
        } catch (Throwable e) {
            threw.set(e);
        }
    }

    // The pause holds the replay before its second event, so x has the first event only, and a start that ran the
    // replay again would deliver the second and the one written here within the time given
    private void assertThatXStaysPausedAndGetsNothingPastTheFirstEventOf(List<CloudEvent> history) {
        String writtenAfterThePause = writeEvents(1).get(0).getId();
        try {
            await().during(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(model.isPaused(X)).as("whether x is paused after start(true)").isTrue();
                assertThat(model.isRunning(X)).as("whether x runs after start(true)").isFalse();
                assertThat(idsDeliveredToX).as("the events x delivered, of which the pause let only the first through").containsExactly(history.get(0).getId())
                        .doesNotContain(writtenAfterThePause);
            });
        } catch (ConditionTimeoutException e) {
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private static Runnable once(Runnable hook) {
        AtomicBoolean ran = new AtomicBoolean();
        return () -> {
            if (ran.compareAndSet(false, true)) {
                hook.run();
            }
        };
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

    // start(true) finds x parked and waits for the handover lock the held replay has, so it runs on its own thread and
    // the replay is released once it waits there
    private CompletableFuture<Void> aStartTrueWaitingForTheHandoverLockOfX() {
        CompletableFuture<Thread> startingThread = new CompletableFuture<>();
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> {
            startingThread.complete(Thread.currentThread());
            model.start(true);
        }, daemonExecutor("start-of-the-model"));
        eventually(5, () -> assertThat(waitsForTheHandoverLock(startingThread.getNow(null))).as("whether start(true) waits for the handover lock of x").isTrue());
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
        eventually(10, () -> assertThat(model.hasParkedReplay(X) || idsDeliveredToX.size() > delivered.size()).as("whether the replay of x parked or ran").isTrue());
        try {
            await().during(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(idsDeliveredToX).as("the events x delivered though start(false) allows no replay of it to run").containsExactlyElementsOf(delivered);
                assertThat(model.hasParkedReplay(X)).as("whether the replay of x is parked").isTrue();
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

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static void awaitLatch(CountDownLatch latch) {
        awaitLatch(latch, 60);
    }

    private static void awaitLatch(CountDownLatch latch, long seconds) {
        try {
            if (!latch.await(seconds, TimeUnit.SECONDS)) {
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
