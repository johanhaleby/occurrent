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
                    throw failure;
                }
                super.start(resumeSubscriptionsAutomatically);
                if (throwAfterStarting.get()) {
                    throw failure;
                }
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
        String other = "other";
        model.subscribe(other, StartAt.now(), event -> {
        });
        model.pauseSubscription(other);
        writeEvents(1);
        CountDownLatch inTheAction = new CountDownLatch(1);
        CountDownLatch releaseTheAction = new CountDownLatch(1);
        releaseTheListener.countDown();
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
            inTheAction.countDown();
            awaitLatch(releaseTheAction);
        });

        CompletableFuture<Void> start;
        try {
            assertThat(inTheAction.await(5, TimeUnit.SECONDS)).as("the replay of x has entered its action").isTrue();
            holdCheckpointRead = true;
            start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
            assertThat(checkpointReadEntered.await(5, TimeUnit.SECONDS)).as("the start has entered the checkpoint read for x").isTrue();
            try (AbstractCatchupSubscriptionModel.Claim ignored = model.claim(X)) {
                model.pauseSubscription(X);
                assertThat(model.hasParkedReplay(X)).as("the pause has parked the replay of x").isTrue();
                eventually(5, () -> assertThat(wrapped.isRunning(other))
                        .as("the other subscription resumes while the checkpoint read for x is blocked").isTrue());
            }
        } finally {
            releaseTheAction.countDown();
        }

        assertThat(start).as("start returns while the checkpoint read for x is blocked").succeedsWithin(5, TimeUnit.SECONDS);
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
