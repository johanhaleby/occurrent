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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code start(true)} whose wrapped model throws after it started runs the replays a stop parked again and still
 * throws what the wrapped model threw. One whose wrapped model throws before it started leaves the model stopped and
 * runs nothing. A {@code start(false)} runs no parked replay either way.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupStartThatThrowsRunsParkedReplaysTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final String W = "w";
    private static final Duration LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER = Duration.ofSeconds(2);

    private final CountDownLatch inTheListener = new CountDownLatch(1);
    private final CountDownLatch releaseTheListener = new CountDownLatch(1);
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private final AtomicBoolean throwAfterStarting = new AtomicBoolean();
    private final AtomicBoolean throwBeforeStarting = new AtomicBoolean();
    private final AtomicBoolean failNextCatchupStarted = new AtomicBoolean();
    private final IllegalStateException failure = new IllegalStateException("the wrapped model failed to start");
    private final CountDownLatch checkpointReadEntered = new CountDownLatch(1);
    private final CountDownLatch releaseCheckpointRead = new CountDownLatch(1);
    private final AtomicBoolean holdNextCheckpointRead = new AtomicBoolean();
    private final IllegalStateException checkpointReadFailure = new IllegalStateException("checkpoint storage failed for the parked replay");
    private volatile boolean holdCheckpointRead;
    private volatile boolean failCheckpointReadWhileParked;
    private volatile @Nullable RuntimeException failureOfTheCheckpointReadOfX;
    private volatile Runnable inTheStartBeforeItThrows = () -> {
    };
    private volatile boolean resumeLeavesTheWrappedModelStopped;
    private volatile CountDownLatch releaseTheWrappedResume = new CountDownLatch(0);
    private final CountDownLatch wrappedResumeEntered = new CountDownLatch(1);
    private final AtomicBoolean failTheProbeAfterTheNextResume = new AtomicBoolean();
    private final AtomicReference<Thread> threadWhoseNextProbeFails = new AtomicReference<>();
    private final CountDownLatch probeAfterTheResumeThrew = new CountDownLatch(1);
    private final IllegalStateException probeFailure = new IllegalStateException("the wrapped model couldn't tell whether it runs");
    private HookedSubscriptionModel wrapped;
    private InMemorySubscriptionModel inMemory;
    private InMemoryCheckpointStorage storage;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_wrapped_model_can_throw_from_its_start() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        wrapped = new RepositionableHookedModel(inMemory) {
            @Override
            public void start(boolean resumeSubscriptionsAutomatically) {
                if (throwBeforeStarting.get()) {
                    inTheStartBeforeItThrows.run();
                    throw failure;
                }
                super.start(resumeSubscriptionsAutomatically);
                if (throwAfterStarting.get()) {
                    throw failure;
                }
            }

            @Override
            public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
                wrappedResumeEntered.countDown();
                awaitLatch(releaseTheWrappedResume);
                Subscription resumed = super.resumeSubscription(subscriptionId, startAt);
                if (resumeLeavesTheWrappedModelStopped) {
                    inMemory.stop();
                }
                if (failTheProbeAfterTheNextResume.compareAndSet(true, false)) {
                    threadWhoseNextProbeFails.set(Thread.currentThread());
                }
                return resumed;
            }

            @Override
            public boolean isRunning() {
                if (threadWhoseNextProbeFails.compareAndSet(Thread.currentThread(), null)) {
                    probeAfterTheResumeThrew.countDown();
                    throw probeFailure;
                }
                return super.isRunning();
            }
        };
        storage = new InMemoryCheckpointStorage() {
            @Override
            public @Nullable Checkpoint read(String subscriptionId) {
                if (X.equals(subscriptionId) && (holdCheckpointRead || holdNextCheckpointRead.compareAndSet(true, false))) {
                    checkpointReadEntered.countDown();
                    awaitLatch(releaseCheckpointRead);
                }
                if (failCheckpointReadWhileParked && X.equals(subscriptionId) && model.hasParkedReplay(X)) {
                    throw checkpointReadFailure;
                }
                RuntimeException readOfXFails = failureOfTheCheckpointReadOfX;
                if (readOfXFails != null && X.equals(subscriptionId)) {
                    throw readOfXFails;
                }
                return super.read(subscriptionId);
            }
        };
        model = new StreamCatchupSubscriptionModel(wrapped, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        model.listenForCatchup(X, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (failNextCatchupStarted.compareAndSet(true, false)) {
                    throw new IllegalStateException("the listener parks the first attempt at the resume replay");
                }
                inTheListener.countDown();
                awaitLatch(releaseTheListener);
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheListener.countDown();
        releaseCheckpointRead.countDown();
        releaseTheWrappedResume.countDown();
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
    void start_true_whose_wrapped_model_throws_after_it_started_runs_the_parked_replay_again_and_throws_what_the_wrapped_model_threw() throws Exception {
        // Given a history for x, and a replay of x that a stop parked
        List<CloudEvent> history = writeEvents(2);
        givenTheReplayOfXParkedByAStop();

        // When start(true) is made and the wrapped model throws after it started
        throwAfterStarting.set(true);
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then start(true) throws that failure, the model runs, and the replay of x runs again and delivers the history
        assertThat(thrown).as("what start(true) threw").isSameAs(failure);
        assertThat(model.isRunning()).as("whether the model runs").isTrue();
        eventually(10, () -> assertThat(model.isRunning(X)).as("whether x runs").isTrue());
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after start(true)").containsExactlyElementsOf(idsOf(history)));
        assertThat(model.hasParkedReplay(X)).as("whether the replay of x is parked after start(true)").isFalse();
    }

    @Test
    void start_true_whose_wrapped_model_throws_before_it_started_leaves_the_model_stopped_and_runs_no_parked_replay() throws Exception {
        // Given a history for x, and a replay of x that a stop parked
        writeEvents(2);
        givenTheReplayOfXParkedByAStop();

        // When start(true) is made and the wrapped model throws before it started
        throwBeforeStarting.set(true);
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then start(true) throws that failure, the model stays stopped, and the replay of x stays parked
        assertThat(thrown).as("what start(true) threw").isSameAs(failure);
        assertThat(model.isRunning()).as("whether the model runs").isFalse();
        assertThatXStaysParkedAndDeliversNothingFor(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER);
    }

    @Test
    void start_true_after_a_stop_and_a_resume_replay_whose_wrapped_model_throws_before_it_started_runs_no_parked_replay() throws Exception {
        // Given a history for x, and a replay of x that a stop parked and a resumeReplay let run again
        List<CloudEvent> history = writeEvents(2);
        givenTheReplayOfXParkedByAStop();
        model.resumeReplay();

        // When start(true) is made and the wrapped model throws before it started
        throwBeforeStarting.set(true);
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then start(true) throws that failure and the replay of x stays parked
        assertThat(thrown).as("what start(true) threw").isSameAs(failure);
        assertThatXStaysParkedAndDeliversNothingFor(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER);

        // And a later start(true) that succeeds delivers the history
        throwBeforeStarting.set(false);
        model.start(true);
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after the start that succeeded").containsExactlyElementsOf(idsOf(history)));
    }

    @Test
    void start_true_reports_a_parked_replay_that_could_not_run_again_and_resumes_the_other_subscription() throws Exception {
        String other = "other";
        model.subscribe(other, StartAt.now(), event -> {
        });
        model.pauseSubscription(other);
        List<CloudEvent> history = writeEvents(2);
        givenTheReplayOfXParkedByAStop();

        try (AbstractCatchupSubscriptionModel.Claim ignored = model.claim(X)) {
            CompletableFuture<Throwable> start = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(true)), daemonExecutor("start-of-the-model"));

            assertThat(start.get(20, TimeUnit.SECONDS)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("subscription " + X)
                    .hasMessageContaining("The catch-up replay held for the subscription wasn't run again")
                    .hasMessageContaining("a model it started")
                    .hasMessageNotContaining("Nothing was changed")
                    .hasMessageNotContaining("its stop");
            assertThat(model.isRunning()).isTrue();
            assertThat(model.isRunning(other)).isTrue();
            assertThat(model.hasParkedReplay(X)).isTrue();
            assertThat(idsDeliveredToX).isEmpty();
        }

        model.resumeSubscription(X);
        eventually(10, () -> assertThat(idsDeliveredToX).containsExactlyElementsOf(idsOf(history)));
    }

    @Test
    void start_true_runs_a_parked_resume_replay_when_its_checkpoint_read_would_throw() {
        List<CloudEvent> history = writeEvents(2);
        model.subscribe(X, StartAt.now(), event -> idsDeliveredToX.add(event.getId()));
        model.pauseSubscription(X);
        storage.save(X, TimeBasedCheckpoint.beginningOfTime());

        releaseTheListener.countDown();
        failNextCatchupStarted.set(true);
        model.resumeSubscription(X);
        assertThat(model.hasParkedReplay(X)).as("the resume replay is parked").isTrue();
        assertThat(wrapped.isPaused(X)).as("the live delegate still holds x paused").isTrue();
        assertThat(idsDeliveredToX).isEmpty();

        failCheckpointReadWhileParked = true;
        assertThat(catchThrowable(() -> model.start(true))).as("start uses the position held by the parked resume replay").isNull();
        eventually(5, () -> assertThat(idsDeliveredToX).containsExactlyElementsOf(idsOf(history)));
        eventually(5, () -> assertThat(wrapped.isRunning(X)).as("the replay hands x back to the live delegate").isTrue());
        assertThat(model.hasParkedReplay(X)).isFalse();
    }

    @Test
    void start_true_relaunches_a_busy_parked_replay_without_waiting_for_its_checkpoint_read() throws Exception {
        String other = "other";
        model.subscribe(other, StartAt.now(), event -> {
        });
        model.pauseSubscription(other);
        List<CloudEvent> history = writeEvents(2);
        givenTheReplayOfXParkedByAStop();
        holdCheckpointRead = true;
        CompletableFuture<Void> start;

        try (AbstractCatchupSubscriptionModel.Claim ignored = model.claim(X)) {
            start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
            eventually(5, () -> assertThat(model.isRunning(other)).as("the other subscription resumes while x holds its claim").isTrue());
            assertThat(model.hasParkedReplay(X)).isTrue();
        }

        assertThat(start).as("start returns after x's claim is released while its checkpoint read is still held").succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(checkpointReadEntered.await(5, TimeUnit.SECONDS)).as("the replay of x has reached the held checkpoint read").isTrue();
        releaseCheckpointRead.countDown();
        eventually(5, () -> assertThat(idsDeliveredToX).containsExactlyElementsOf(idsOf(history)));
        assertThat(model.hasParkedReplay(X)).isFalse();
    }

    @Test
    void start_true_resumes_another_subscription_when_a_replay_parks_during_its_checkpoint_read() throws Exception {
        // Given other and x paused, and an event written after the checkpoint of x
        String other = "other";
        model.subscribe(other, StartAt.now(), event -> {
        });
        model.pauseSubscription(other);
        CountDownLatch inTheAction = new CountDownLatch(1);
        CountDownLatch releaseTheAction = new CountDownLatch(1);
        model.subscribe(X, StartAt.now(), event -> {
            inTheAction.countDown();
            awaitLatch(releaseTheAction);
        });
        model.pauseSubscription(X);
        writeEvents(1);
        storage.save(X, TimeBasedCheckpoint.beginningOfTime());
        releaseTheListener.countDown();

        CompletableFuture<Void> start;
        try {
            // And the resume replay of x in its action while the live delegate still holds x paused
            model.resumeSubscription(X);
            assertThat(inTheAction.await(5, TimeUnit.SECONDS)).as("the replay of x has entered its action").isTrue();
            assertThat(wrapped.isPaused(X)).as("the live delegate still holds x paused").isTrue();
            holdCheckpointRead = true;

            // When start(true) is held in its checkpoint read for x and a pause parks the replay of x
            start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
            assertThat(checkpointReadEntered.await(5, TimeUnit.SECONDS)).as("the start has entered the checkpoint read for x").isTrue();
            try (AbstractCatchupSubscriptionModel.Claim ignored = model.claim(X)) {
                model.pauseSubscription(X);
                assertThat(model.hasParkedReplay(X)).as("the pause has parked the replay of x").isTrue();

                // Then other resumes, and start(true) returns while that read is still held
                eventually(5, () -> assertThat(wrapped.isRunning(other))
                        .as("the other subscription resumes while the checkpoint read for x is blocked").isTrue());
            }
        } finally {
            releaseTheAction.countDown();
        }

        assertThat(start).as("start returns while the checkpoint read for x is blocked").succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    void start_true_resumes_the_other_paused_subscriptions_and_throws_the_failed_checkpoint_read_of_the_one_that_could_not_resume() {
        // Given w, x and y paused and the model stopped, w and y on either side of x in the order the model holds them,
        // and the checkpoint read of x failing
        releaseTheListener.countDown();
        CopyOnWriteArrayList<String> idsDeliveredToW = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> idsDeliveredToY = new CopyOnWriteArrayList<>();
        givenPaused(W, idsDeliveredToW);
        givenPaused(X, idsDeliveredToX);
        givenPaused(Y, idsDeliveredToY);
        model.stop();
        IllegalStateException readOfXFailed = new IllegalStateException("checkpoint storage failed for x");
        failureOfTheCheckpointReadOfX = readOfXFailed;

        // When start(true) is made
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then start(true) throws what the read of x threw, and w and y resume and deliver what is written after the start
        assertThat(thrown).as("what start(true) threw").isSameAs(readOfXFailed);
        assertThat(model.isRunning()).as("whether the model runs after start(true)").isTrue();
        eventually(10, () -> {
            assertThat(model.isRunning(W)).as("whether w runs").isTrue();
            assertThat(model.isRunning(Y)).as("whether y runs").isTrue();
        });
        List<String> written = idsOf(writeEvents(1));
        eventually(10, () -> {
            assertThat(idsDeliveredToW).as("the events w delivered after start(true)").containsExactlyElementsOf(written);
            assertThat(idsDeliveredToY).as("the events y delivered after start(true)").containsExactlyElementsOf(written);
        });
    }

    private void givenPaused(String subscriptionId, List<String> idsDelivered) {
        model.subscribe(subscriptionId, StartAt.now(), event -> idsDelivered.add(event.getId()));
        eventually(10, () -> assertThat(model.isRunning(subscriptionId)).as("whether %s runs", subscriptionId).isTrue());
        model.pauseSubscription(subscriptionId);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void start_true_returns_when_a_pause_parks_the_replay_after_checkpoint_preparation_times_out(boolean resumeAfterTheDeadline) throws Exception {
        // Given
        String other = "other";
        CountDownLatch inTheAction = new CountDownLatch(1);
        CountDownLatch releaseTheAction = new CountDownLatch(1);
        model.subscribe(other, StartAt.now(), event -> {
        });
        model.pauseSubscription(other);
        model.subscribe(X, StartAt.now(), event -> {
            inTheAction.countDown();
            awaitLatch(releaseTheAction);
        });
        model.pauseSubscription(X);
        writeEvents(1);
        storage.save(X, TimeBasedCheckpoint.beginningOfTime());
        releaseTheListener.countDown();
        try {
            if (!resumeAfterTheDeadline) {
                model.resumeSubscription(X);
                assertThat(inTheAction.await(5, TimeUnit.SECONDS)).as("the replay of x has entered its action").isTrue();
            }
            holdNextCheckpointRead.set(true);
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
            assertThat(checkpointReadEntered.await(5, TimeUnit.SECONDS)).as("the start has entered the checkpoint read for x").isTrue();
            eventually(20, () -> assertThat(wrapped.isRunning(other))
                    .as("the start resumes the other subscription after the preparation deadline").isTrue());
            eventually(5, () -> assertThat(Thread.getAllStackTraces().keySet())
                    .as("the deferred resume is waiting for its checkpoint read")
                    .anyMatch(thread -> thread.getName().startsWith(OwedResumeStreamFixture.OWED_RESUME_THREAD_PREFIX)
                            && thread.getState() == Thread.State.WAITING));
            assertThat(start).as("the start still waits for the read of x").isNotDone();

            // When
            if (resumeAfterTheDeadline) {
                model.stop();
                model.resumeSubscription(X);
                assertThat(inTheAction.await(5, TimeUnit.SECONDS)).as("the explicit resume starts a replay of x").isTrue();
            }
            CompletableFuture<Void> pause = CompletableFuture.runAsync(() -> model.pauseSubscription(X), daemonExecutor("pause-of-x"));
            eventually(5, () -> assertThat(model.hasParkedReplay(X)).as("the pause parks the replay of x").isTrue());
            releaseTheAction.countDown();
            assertThat(pause).as("the pause of x returns").succeedsWithin(5, TimeUnit.SECONDS);

            // Then
            assertThat(start).as("start returns while the original checkpoint read of x is still blocked").succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(model.hasParkedReplay(X)).as("the replay stays parked").isTrue();
        } finally {
            releaseTheAction.countDown();
        }
    }

    @Test
    void start_true_stops_waiting_for_a_checkpoint_when_an_explicit_resume_completes_during_preparation() throws Exception {
        // Given
        model.subscribe(X, StartAt.now(), event -> {
        });
        model.pauseSubscription(X);
        holdNextCheckpointRead.set(true);
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(checkpointReadEntered.await(5, TimeUnit.SECONDS)).as("the start has entered the checkpoint read for x").isTrue();

        // When
        model.resumeSubscription(X);

        // Then
        assertThat(start).as("start returns before the preparation deadline while the first read is still blocked").succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(model.isRunning(X)).as("the explicit resume leaves x running").isTrue();
    }

    @Test
    void start_true_stops_waiting_for_a_fresh_checkpoint_read_when_a_pause_takes_off_the_resume() throws Exception {
        // Given
        model.subscribe(X, StartAt.now(), event -> {
        });
        model.pauseSubscription(X);
        wrapped.beforeStart = () -> {
            storage.save(X, TimeBasedCheckpoint.beginningOfTime());
            model.positionMayHaveMoved(X);
            holdNextCheckpointRead.set(true);
        };
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(checkpointReadEntered.await(5, TimeUnit.SECONDS)).as("the start has entered its fresh checkpoint read for x").isTrue();

        // When
        model.pauseSubscription(X);

        // Then
        assertThat(start).as("start returns while its fresh checkpoint read is still blocked").succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(model.isPaused(X)).as("x stays paused").isTrue();
    }

    @Test
    void a_nested_start_true_leaves_the_busy_parked_replay_until_the_outer_start_releases_the_lock() throws Exception {
        List<CloudEvent> history = writeEvents(2);
        givenTheReplayOfXParkedByAStop();
        holdCheckpointRead = true;
        AtomicBoolean nested = new AtomicBoolean();
        wrapped.beforeStart = () -> {
            if (nested.compareAndSet(false, true)) {
                model.start(true);
            }
        };

        try (AbstractCatchupSubscriptionModel.Claim ignored = model.claim(X)) {
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(false), daemonExecutor("outer-start-of-the-model"));
            assertThat(start).as("the outer start returns with x's claim and checkpoint read still held").succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(model.hasParkedReplay(X)).isTrue();
        }

        releaseCheckpointRead.countDown();
        eventually(5, () -> assertThat(idsDeliveredToX).containsExactlyElementsOf(idsOf(history)));
        assertThat(model.hasParkedReplay(X)).isFalse();
    }

    @Test
    void start_false_whose_wrapped_model_throws_after_it_started_keeps_the_replay_parked() throws Exception {
        // Given a history for x, and a replay of x that a stop parked
        List<CloudEvent> history = writeEvents(2);
        givenTheReplayOfXParkedByAStop();

        // When start(false) is made and the wrapped model throws after it started
        throwAfterStarting.set(true);
        Throwable thrown = catchThrowable(() -> model.start(false));

        // Then start(false) throws that failure and the replay of x stays parked
        assertThat(thrown).as("what start(false) threw").isSameAs(failure);
        assertThatXStaysParkedAndDeliversNothingFor(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER);

        // And a resume of x delivers the history
        throwAfterStarting.set(false);
        model.resumeSubscription(X);
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its own resume").containsExactlyElementsOf(idsOf(history)));
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_start_whose_wrapped_model_throws_before_it_started_stays_stopped_after_a_resume_on_its_own_thread_left_the_wrapped_model_stopped(boolean resumeSubscriptionsAutomatically) {
        // Given y paused and the model stopped, and a resume of y at a position whose wrapped resume leaves the wrapped model stopped
        givenYPausedAndTheModelStopped();
        resumeLeavesTheWrappedModelStopped = true;
        AtomicReference<Object> resumeOutcome = new AtomicReference<>();
        inTheStartBeforeItThrows = () -> resumeOutcome.set(outcomeOf(() -> model.resumeSubscription(Y, StartAt.now())));

        // When the start is made and the wrapped model throws before it started, after that resume returned
        throwBeforeStarting.set(true);
        Throwable thrown = catchThrowable(() -> model.start(resumeSubscriptionsAutomatically));

        // Then the start throws that failure and the model stays stopped like the wrapped model
        assertThat(resumeOutcome.get()).as("what the resume of y made during the start returned").isInstanceOf(Subscription.class);
        assertThat(thrown).as("what the start threw").isSameAs(failure);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isFalse();
        assertThat(model.isRunning()).as("whether the model runs").isFalse();
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_start_whose_wrapped_model_throws_before_it_started_stays_stopped_after_a_resume_on_another_thread_returned_leaving_the_wrapped_model_stopped(boolean resumeSubscriptionsAutomatically) {
        // Given y paused and the model stopped, and a resume of y at a position whose wrapped resume leaves the wrapped model stopped
        givenYPausedAndTheModelStopped();
        resumeLeavesTheWrappedModelStopped = true;
        AtomicReference<CompletableFuture<Subscription>> resume = new AtomicReference<>();
        AtomicBoolean resumeReturnedDuringTheStart = new AtomicBoolean();
        AtomicReference<String> resumeStack = new AtomicReference<>("");
        inTheStartBeforeItThrows = () -> {
            resume.set(CompletableFuture.supplyAsync(() -> model.resumeSubscription(Y, StartAt.now()), daemonExecutor("resume-of-y")));
            resumeReturnedDuringTheStart.set(completesWithin(resume.get(), Duration.ofSeconds(10)));
            if (!resumeReturnedDuringTheStart.get()) {
                resumeStack.set(stackOfThreadNamed("resume-of-y"));
            }
        };

        // When the start is made and the wrapped model throws before it started, after that resume returned on its own thread
        throwBeforeStarting.set(true);
        CompletableFuture<Throwable> start = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(resumeSubscriptionsAutomatically)), daemonExecutor("start-of-the-model"));
        assertThat(start).as("the start whose wrapped model threw").succeedsWithin(20, TimeUnit.SECONDS);

        // Then the start threw that failure and the model stays stopped like the wrapped model
        assertThat(resumeReturnedDuringTheStart).as("whether the resume of y returned while the start ran, its stack otherwise:%n%s", resumeStack.get()).isTrue();
        assertThat(resume.get()).as("the resume of y").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(start.join()).as("what the start threw").isSameAs(failure);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isFalse();
        assertThat(model.isRunning()).as("whether the model runs").isFalse();
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_subscribe_after_a_start_that_threw_with_a_resume_on_another_thread_leaving_the_wrapped_model_stopped_parks_its_replay(boolean resumeSubscriptionsAutomatically) {
        // Given y paused and the model stopped, and a start that threw before it started, after a resume of y on another thread left the wrapped model stopped
        givenYPausedAndTheModelStopped();
        resumeLeavesTheWrappedModelStopped = true;
        AtomicReference<CompletableFuture<Subscription>> resume = new AtomicReference<>();
        AtomicBoolean resumeReturnedDuringTheStart = new AtomicBoolean();
        inTheStartBeforeItThrows = () -> {
            resume.set(CompletableFuture.supplyAsync(() -> model.resumeSubscription(Y, StartAt.now()), daemonExecutor("resume-of-y")));
            resumeReturnedDuringTheStart.set(completesWithin(resume.get(), Duration.ofSeconds(10)));
        };
        throwBeforeStarting.set(true);
        CompletableFuture<Throwable> start = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(resumeSubscriptionsAutomatically)), daemonExecutor("start-of-the-model"));
        assertThat(start).as("the start whose wrapped model threw").succeedsWithin(20, TimeUnit.SECONDS);
        assertThat(resumeReturnedDuringTheStart).as("whether the resume of y returned while the start ran").isTrue();
        assertThat(resume.get()).as("the resume of y").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(start.join()).as("what the start threw").isSameAs(failure);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isFalse();

        // When z is subscribed, Then its replay is parked and delivers nothing
        assertThatASubscribeOfZParksItsReplay();
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_subscribe_after_a_start_that_threw_with_no_resume_parks_its_replay(boolean resumeSubscriptionsAutomatically) {
        // Given y paused and the model stopped, and a start that threw before it started with no resume made
        givenYPausedAndTheModelStopped();
        throwBeforeStarting.set(true);
        Throwable thrown = catchThrowable(() -> model.start(resumeSubscriptionsAutomatically));
        assertThat(thrown).as("what the start threw").isSameAs(failure);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isFalse();

        // When z is subscribed, Then its replay is parked and delivers nothing
        assertThatASubscribeOfZParksItsReplay();
    }

    private void assertThatASubscribeOfZParksItsReplay() {
        String z = "z";
        CopyOnWriteArrayList<String> idsDeliveredToZ = new CopyOnWriteArrayList<>();
        writeEvents(2);
        CompletableFuture<Subscription> subscribe = CompletableFuture.supplyAsync(() -> model.subscribe(z, StartAtTime.beginningOfTime(), event -> idsDeliveredToZ.add(event.getId())),
                daemonExecutor("subscribe-of-z"));
        eventually(10, () -> assertThat(model.hasParkedReplay(z)).as("whether the replay of z parked, z delivered %s", idsDeliveredToZ).isTrue());
        assertThat(subscribe).as("the subscribe of z").succeedsWithin(10, TimeUnit.SECONDS);
        await().during(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(idsDeliveredToZ).as("the events z delivered though no replay of it may run").isEmpty();
            assertThat(model.hasParkedReplay(z)).as("whether the replay of z is parked").isTrue();
        });
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_start_whose_wrapped_model_throws_before_it_started_stays_stopped_when_a_resume_under_way_returns_afterwards_leaving_the_wrapped_model_stopped(boolean resumeSubscriptionsAutomatically) {
        // Given y paused and the model stopped, and a resume of y at a position whose wrapped resume is held and then leaves the wrapped model stopped
        givenYPausedAndTheModelStopped();
        resumeLeavesTheWrappedModelStopped = true;
        releaseTheWrappedResume = new CountDownLatch(1);
        AtomicReference<CompletableFuture<Subscription>> resume = new AtomicReference<>();
        AtomicBoolean resumeReachedTheWrappedModelDuringTheStart = new AtomicBoolean();
        inTheStartBeforeItThrows = () -> {
            resume.set(CompletableFuture.supplyAsync(() -> model.resumeSubscription(Y, StartAt.now()), daemonExecutor("resume-of-y")));
            resumeReachedTheWrappedModelDuringTheStart.set(awaitFor(wrappedResumeEntered, Duration.ofSeconds(10)));
        };

        // When the start is made and the wrapped model throws before it started, while that resume is under way
        throwBeforeStarting.set(true);
        CompletableFuture<Throwable> start = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(resumeSubscriptionsAutomatically)), daemonExecutor("start-of-the-model"));
        assertThat(start).as("the start whose wrapped model threw").succeedsWithin(10, TimeUnit.SECONDS);
        boolean runsWhileTheResumeIsUnderWay = model.isRunning();
        releaseTheWrappedResume.countDown();
        assertThat(resume.get()).as("the resume of y once its wrapped resume returned").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the start threw that failure, and the model stays stopped like the wrapped model once the resume returned
        assertThat(resumeReachedTheWrappedModelDuringTheStart).as("whether the resume of y reached the wrapped model during the start").isTrue();
        assertThat(start.join()).as("what the start threw").isSameAs(failure);
        assertThat(runsWhileTheResumeIsUnderWay).as("whether the model runs while the resume of y is under way").isFalse();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isFalse();
        assertThat(model.isRunning()).as("whether the model runs once the resume of y returned").isFalse();
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_subscribe_after_a_start_whose_wrapped_model_threw_before_it_started_parks_its_replay_when_a_resume_under_way_returned_afterwards_leaving_the_wrapped_model_stopped(boolean resumeSubscriptionsAutomatically) {
        // Given y paused and the model stopped, and a resume of y at a position whose wrapped resume is held and then leaves the wrapped model stopped
        givenYPausedAndTheModelStopped();
        resumeLeavesTheWrappedModelStopped = true;
        releaseTheWrappedResume = new CountDownLatch(1);
        AtomicReference<CompletableFuture<Subscription>> resume = new AtomicReference<>();
        AtomicBoolean resumeReachedTheWrappedModelDuringTheStart = new AtomicBoolean();
        inTheStartBeforeItThrows = () -> {
            resume.set(CompletableFuture.supplyAsync(() -> model.resumeSubscription(Y, StartAt.now()), daemonExecutor("resume-of-y")));
            resumeReachedTheWrappedModelDuringTheStart.set(awaitFor(wrappedResumeEntered, Duration.ofSeconds(10)));
        };

        // When the start is made and the wrapped model throws before it started, while that resume is under way, and the resume returns afterwards
        throwBeforeStarting.set(true);
        CompletableFuture<Throwable> start = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(resumeSubscriptionsAutomatically)), daemonExecutor("start-of-the-model"));
        assertThat(start).as("the start whose wrapped model threw").succeedsWithin(10, TimeUnit.SECONDS);
        releaseTheWrappedResume.countDown();
        assertThat(resume.get()).as("the resume of y once its wrapped resume returned").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the start threw that failure, the wrapped model doesn't run, and a subscribe of z parks its replay
        assertThat(resumeReachedTheWrappedModelDuringTheStart).as("whether the resume of y reached the wrapped model during the start").isTrue();
        assertThat(start.join()).as("what the start threw").isSameAs(failure);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isFalse();
        assertThatASubscribeOfZParksItsReplay();
    }

    @Test
    void start_false_whose_wrapped_model_throws_before_it_started_runs_after_a_resume_at_a_position_that_started_the_wrapped_model() {
        // Given y paused and the model stopped, and a resume of y at a position whose wrapped resume starts the wrapped model
        givenYPausedAndTheModelStopped();
        AtomicReference<Object> resumeOutcome = new AtomicReference<>();
        inTheStartBeforeItThrows = () -> resumeOutcome.set(outcomeOf(() -> model.resumeSubscription(Y, StartAt.now())));

        // When start(false) is made and the wrapped model throws before it started, after that resume returned
        throwBeforeStarting.set(true);
        Throwable thrown = catchThrowable(() -> model.start(false));

        // Then start(false) throws that failure and the model runs like the wrapped model
        assertThat(resumeOutcome.get()).as("what the resume of y made during the start returned").isInstanceOf(Subscription.class);
        assertThat(thrown).as("what start(false) threw").isSameAs(failure);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isTrue();
        assertThat(model.isRunning()).as("whether the model runs").isTrue();
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_subscribe_after_a_start_that_threw_parks_its_replay_when_the_later_of_two_resumes_during_the_start_left_the_wrapped_model_stopped(boolean resumeSubscriptionsAutomatically) {
        // Given y and w paused and the model stopped
        givenYAndWPausedAndTheModelStopped();

        // When a start is made whose wrapped model throws before it started, once a resume of y left the wrapped model running and a later resume of w left it stopped
        startThrowingAfterAResumeOfYAndThenOneOfW(resumeSubscriptionsAutomatically, false, true);

        // Then the wrapped model doesn't run, and a subscribe of z parks its replay
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isFalse();
        assertThat(model.isRunning()).as("whether the model runs").isFalse();
        assertThatASubscribeOfZParksItsReplay();
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {false, true})
    void a_subscribe_after_a_start_that_threw_replays_and_goes_live_when_the_later_of_two_resumes_during_the_start_left_the_wrapped_model_running(boolean resumeSubscriptionsAutomatically) {
        // Given y and w paused and the model stopped
        givenYAndWPausedAndTheModelStopped();

        // When a start is made whose wrapped model throws before it started, once a resume of y left the wrapped model stopped and a later resume of w left it running
        startThrowingAfterAResumeOfYAndThenOneOfW(resumeSubscriptionsAutomatically, true, false);

        // Then the model runs like the wrapped model, and a subscribe of z replays its history and goes live
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isTrue();
        assertThat(model.isRunning()).as("whether the model runs").isTrue();
        assertThatASubscribeOfZReplaysAndGoesLive();
    }

    @Test
    void a_subscribe_after_a_start_that_threw_replays_when_a_later_resume_restarted_the_wrapped_model_and_the_probe_of_whether_it_runs_threw() {
        // Given y paused and the model stopped, and a start that threw before it started with no resume made
        givenYPausedAndTheModelStopped();
        throwBeforeStarting.set(true);
        assertThat(catchThrowable(() -> model.start(true))).as("what the start threw").isSameAs(failure);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs after the start").isFalse();

        // When y is resumed at a position, which starts the wrapped model, and the first probe of whether the wrapped model runs after that resume throws
        failTheProbeAfterTheNextResume.set(true);
        Object resumeOutcome = outcomeOf(() -> model.resumeSubscription(Y, StartAt.now()));

        // Then the resume returns, the model runs like the wrapped model, and a subscribe of z replays its history and goes live
        assertThat(probeAfterTheResumeThrew.getCount()).as("the probes after the resume of y that are still to throw").isZero();
        assertThat(resumeOutcome).as("what the resume of y returned").isInstanceOf(Subscription.class);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs").isTrue();
        assertThat(model.isRunning()).as("whether the model runs").isTrue();
        assertThatASubscribeOfZReplaysAndGoesLive();
    }

    private void givenYAndWPausedAndTheModelStopped() {
        model.subscribe(W, StartAt.now(), event -> {
        });
        eventually(10, () -> assertThat(model.isRunning(W)).as("whether w runs").isTrue());
        model.pauseSubscription(W);
        givenYPausedAndTheModelStopped();
    }

    // The wrapped start holds until the resume of y returned and then the resume of w did, each on its own thread, and only then throws
    private void startThrowingAfterAResumeOfYAndThenOneOfW(boolean resumeSubscriptionsAutomatically, boolean resumeOfYLeavesTheWrappedModelStopped, boolean resumeOfWLeavesTheWrappedModelStopped) {
        AtomicReference<CompletableFuture<Subscription>> resumeOfY = new AtomicReference<>();
        AtomicReference<CompletableFuture<Subscription>> resumeOfW = new AtomicReference<>();
        AtomicBoolean resumeOfYReturnedDuringTheStart = new AtomicBoolean();
        AtomicBoolean resumeOfWReturnedDuringTheStart = new AtomicBoolean();
        inTheStartBeforeItThrows = () -> {
            resumeLeavesTheWrappedModelStopped = resumeOfYLeavesTheWrappedModelStopped;
            resumeOfY.set(CompletableFuture.supplyAsync(() -> model.resumeSubscription(Y, StartAt.now()), daemonExecutor("resume-of-y")));
            resumeOfYReturnedDuringTheStart.set(completesWithin(resumeOfY.get(), Duration.ofSeconds(10)));
            resumeLeavesTheWrappedModelStopped = resumeOfWLeavesTheWrappedModelStopped;
            resumeOfW.set(CompletableFuture.supplyAsync(() -> model.resumeSubscription(W, StartAt.now()), daemonExecutor("resume-of-w")));
            resumeOfWReturnedDuringTheStart.set(completesWithin(resumeOfW.get(), Duration.ofSeconds(10)));
        };
        throwBeforeStarting.set(true);
        CompletableFuture<Throwable> start = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(resumeSubscriptionsAutomatically)), daemonExecutor("start-of-the-model"));
        assertThat(start).as("the start whose wrapped model threw").succeedsWithin(30, TimeUnit.SECONDS);
        assertThat(resumeOfYReturnedDuringTheStart).as("whether the resume of y returned while the start ran").isTrue();
        assertThat(resumeOfWReturnedDuringTheStart).as("whether the resume of w returned while the start ran").isTrue();
        assertThat(resumeOfY.get()).as("the resume of y").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(resumeOfW.get()).as("the resume of w").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(start.join()).as("what the start threw").isSameAs(failure);
    }

    private void assertThatASubscribeOfZReplaysAndGoesLive() {
        String z = "z";
        CopyOnWriteArrayList<String> idsDeliveredToZ = new CopyOnWriteArrayList<>();
        List<String> history = idsOf(writeEvents(2));
        CompletableFuture<Subscription> subscribe = CompletableFuture.supplyAsync(() -> model.subscribe(z, StartAtTime.beginningOfTime(), event -> idsDeliveredToZ.add(event.getId())),
                daemonExecutor("subscribe-of-z"));
        assertThat(subscribe).as("the subscribe of z").succeedsWithin(10, TimeUnit.SECONDS);
        eventually(10, () -> assertThat(idsDeliveredToZ).as("the events z replayed, its replay parked: %s", model.hasParkedReplay(z)).containsExactlyElementsOf(history));
        eventually(10, () -> assertThat(model.isRunning(z)).as("whether z runs live").isTrue());
        List<String> live = idsOf(writeEvents(1));
        List<String> all = new ArrayList<>(history);
        all.addAll(live);
        eventually(10, () -> assertThat(idsDeliveredToZ).as("the events z delivered once live").containsExactlyElementsOf(all));
        assertThat(model.hasParkedReplay(z)).as("whether the replay of z is parked").isFalse();
    }

    private void givenYPausedAndTheModelStopped() {
        model.subscribe(Y, StartAt.now(), event -> {
        });
        eventually(10, () -> assertThat(model.isRunning(Y)).as("whether y runs").isTrue());
        model.pauseSubscription(Y);
        model.stop();
        assertThat(model.isRunning()).as("whether the model runs before the start").isFalse();
    }

    private static Object outcomeOf(Supplier<?> call) {
        try {
            return call.get();
        } catch (Throwable t) {
            return t;
        }
    }

    private static String stackOfThreadNamed(String name) {
        StringBuilder stack = new StringBuilder();
        Thread.getAllStackTraces().forEach((thread, frames) -> {
            if (thread.getName().equals(name)) {
                for (StackTraceElement frame : frames) {
                    stack.append("  at ").append(frame).append(System.lineSeparator());
                }
            }
        });
        return stack.toString();
    }

    private static boolean completesWithin(CompletableFuture<?> future, Duration duration) {
        try {
            future.get(duration.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            return future.isDone();
        }
    }

    private static boolean awaitFor(CountDownLatch latch, Duration duration) {
        try {
            return latch.await(duration.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // A stop while the listener of x holds the replay lists no replay to park, the replay parks itself once the listener returns
    private void givenTheReplayOfXParkedByAStop() throws InterruptedException {
        CompletableFuture<Void> subscribe = CompletableFuture.runAsync(() -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToX.add(event.getId())),
                daemonExecutor("subscribe-of-x"));
        assertThat(inTheListener.await(10, TimeUnit.SECONDS)).as("whether the listener of x holds the replay").isTrue();
        assertThat(CompletableFuture.runAsync(model::stop, daemonExecutor("stop-of-the-model"))).as("the stop made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        releaseTheListener.countDown();
        assertThat(subscribe).as("the subscribe of x once its listener returned").succeedsWithin(10, TimeUnit.SECONDS);
        eventually(10, () -> assertThat(model.hasParkedReplay(X)).as("whether the replay of x parked").isTrue());
        assertThat(idsDeliveredToX).as("the events x delivered before the start").isEmpty();
    }

    private void assertThatXStaysParkedAndDeliversNothingFor(Duration duration) {
        try {
            await().during(duration).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(idsDeliveredToX).as("the events x delivered though no replay of it may run").isEmpty();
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

    private static class RepositionableHookedModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        RepositionableHookedModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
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
