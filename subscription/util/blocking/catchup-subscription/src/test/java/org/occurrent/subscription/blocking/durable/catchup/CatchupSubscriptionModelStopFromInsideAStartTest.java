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
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code stop()} made on the thread of a {@code start(true)}, either from a {@code StartAt.dynamic} function the
 * start asks for a subscription the live delegate holds paused, or from inside the wrapped model's own {@code start(..)}.
 * No serial order of a start and a stop leaves the wrapped model running while the catch-up children are stopped, so
 * once a start whose wrapped start called the stop returned each child must be stopped and the wrapped model not
 * running, as when the stop came right after the start. A later start must then behave as it does after that order. The function is asked by the
 * subscription's resume after the start's turn, under the subscription's claim, so a {@code stop()} made there throws
 * and changes nothing, a {@code start(..)} made there returns at once and runs on a thread of its own, and the start
 * still resumes the subscription.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupSubscriptionModelStopFromInsideAStartTest {

    private InMemorySubscriptionModel inMemory;
    private HookedLiveSubscriptionModel wrapped;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;
    private ExecutorService executor;
    private final AtomicBoolean acted = new AtomicBoolean();
    private final AtomicReference<@Nullable Throwable> actionThrew = new AtomicReference<>();
    private final AtomicReference<@Nullable Throwable> nestedStartFailure = new AtomicReference<>();
    private final List<String> delivered = new CopyOnWriteArrayList<>();
    private final List<String> deliveredToTheFunctionsSubscription = new CopyOnWriteArrayList<>();
    private int wrappedStopsBeforeTheStart;

    @BeforeEach
    void create_a_model_over_a_wrapped_model() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedLiveSubscriptionModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(wrapped, eventStore, new CatchupSubscriptionModelConfig(100));
        executor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "call-on-a-thread");
            thread.setDaemon(true);
            return thread;
        });
    }

    @AfterEach
    void shut_down() {
        try {
            executor.shutdownNow();
        } finally {
            model.shutdown();
            inMemory.shutdown();
        }
    }

    @Test
    @Timeout(40)
    void a_stop_called_from_a_start_at_function_the_start_asks_throws_changes_nothing_and_the_start_resumes_the_subscription() throws Exception {
        // Given
        givenAStoppedModelWhoseHeldPausedSubscriptionHasAStartAtFunctionThatRuns(model::stop);

        // When
        start();

        // Then the resume asks the function under the subscription's claim, so its stop throws and the start goes on
        assertThat(acted).as("whether the start asked the function, which called the catch-up model's stop").isTrue();
        assertThat(actionThrew.get()).as("what the stop called from the function threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("in the middle of a call for one of its subscriptions");
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs exactly when the children are not stopped, stopped being %s", stoppedOfEachChild()).isEqualTo(!allChildrenStopped());
        assertThatTheFunctionsCallChangedNothing(1);
        assertThatTheFunctionsSubscriptionResumedAndGetsWhatIsWritten();
    }

    @Test
    @Timeout(40)
    void a_start_after_a_stop_called_from_a_start_at_function_replays_the_history_of_a_new_subscription_and_goes_live() throws Exception {
        // Given
        givenAStoppedModelWhoseHeldPausedSubscriptionHasAStartAtFunctionThatRuns(model::stop);
        start();
        assertThat(acted).as("whether the first start asked the function, which called the catch-up model's stop").isTrue();
        String history = write();
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> delivered.add(event.getId()));

        // When
        start();

        // Then
        assertThatTheHistoryIsReplayedAndTheSubscriptionIsLive(history);
    }

    @Test
    @Timeout(40)
    void a_stop_called_from_inside_the_wrapped_start_leaves_each_child_stopped_and_the_wrapped_model_not_running_once_the_start_returns() throws Exception {
        // Given
        givenAStoppedModelWhoseWrappedStartRuns(model::stop);

        // When
        start();

        // Then
        assertThat(acted).as("whether the wrapped start ran the stop of the catch-up model").isTrue();
        assertThat(actionThrew.get()).as("what the stop called from inside the wrapped start threw").isNull();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs exactly when the children are not stopped, stopped being %s", stoppedOfEachChild()).isEqualTo(!allChildrenStopped());
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the start returned").containsOnly(true);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start returned").isFalse();
    }

    @Test
    @Timeout(40)
    void a_start_after_a_stop_called_from_inside_the_wrapped_start_replays_the_history_of_a_new_subscription_and_goes_live() throws Exception {
        // Given
        givenAStoppedModelWhoseWrappedStartRuns(model::stop);
        start();
        assertThat(acted).as("whether the wrapped start ran the stop of the catch-up model").isTrue();
        String history = write();
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> delivered.add(event.getId()));

        // When
        start();

        // Then
        assertThatTheHistoryIsReplayedAndTheSubscriptionIsLive(history);
    }

    @Test
    @Timeout(40)
    void a_stop_from_a_start_at_function_the_start_asks_throws_and_changes_nothing_a_start_from_it_runs_on_a_thread_of_its_own_and_each_child_stays_started() throws Exception {
        // Given
        AtomicReference<@Nullable Throwable> startThrew = new AtomicReference<>();
        AtomicReference<@Nullable String> functionsStartRanOn = new AtomicReference<>();
        CountDownLatch functionsStartReachedTheWrappedStart = new CountDownLatch(1);
        givenAStoppedModelWhoseHeldPausedSubscriptionHasAStartAtFunctionThatRuns(() -> {
            runCatching(model::stop);
            wrapped.beforeStart = () -> {
                functionsStartRanOn.set(Thread.currentThread().getName());
                functionsStartReachedTheWrappedStart.countDown();
            };
            try {
                model.start(true);
            } catch (Throwable e) {
                startThrew.set(e);
            }
        });

        // When
        start();

        // Then the resume asks the function under the subscription's claim, so its stop throws and changes nothing, its
        // start returns at once and runs on a thread of its own, and the start goes on
        assertThat(acted).as("whether the start asked the function, which called stop and then start").isTrue();
        assertThat(actionThrew.get()).as("what the stop called from the function threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("in the middle of a call for one of its subscriptions");
        assertThat(startThrew.get()).as("what the start called from the function threw").isNull();
        assertThat(functionsStartReachedTheWrappedStart.await(10, TimeUnit.SECONDS)).as("whether the start from the function reached the wrapped start").isTrue();
        assertThat(functionsStartRanOn.get()).as("the thread the start from the function ran on").isEqualTo("occurrent-catchup-start-from-a-subscription-call");
        assertThatTheFunctionsCallChangedNothing(2);
        assertThatTheFunctionsSubscriptionResumedAndGetsWhatIsWritten();
    }

    @Test
    @Timeout(40)
    void a_stop_called_while_the_start_lists_the_subscriptions_the_wrapped_model_holds_paused_leaves_each_child_stopped_and_those_subscriptions_not_resumed() throws Exception {
        // Given
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        model = new CatchupSubscriptionModel(wrapped, new InMemoryEventStore(inMemory), new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        AtomicBoolean armed = new AtomicBoolean();
        for (String id : List.of("first", "second")) {
            // A non-null position and a stored one make the start resume this subscription itself, until the wrapped start has run
            model.subscribe(id, null, StartAt.dynamic(() -> armed.get() && wrapped.starts.get() == 0 ? StartAtTime.beginningOfTime() : null), event -> {
            });
            model.pauseSubscription(id);
            storage.save(id, new StringBasedCheckpoint(CatchupCheckpoints.format(1, 1, 3, new StringBasedCheckpoint("token-1"))));
        }
        model.stop();
        armed.set(true);
        AtomicReference<@Nullable Integer> wrappedStartsWhenTheStopWasCalled = new AtomicReference<>();
        // Installed after the setup calls, so only the start's own listing reaches it
        wrapped.beforeIsPaused = () -> {
            if (acted.compareAndSet(false, true)) {
                wrappedStartsWhenTheStopWasCalled.set(wrapped.starts.get());
                runCatching(model::stop);
            }
        };

        // When
        start();

        // Then
        assertThat(acted).as("whether the start asked the wrapped model about a paused subscription, which called the catch-up model's stop").isTrue();
        assertThat(wrappedStartsWhenTheStopWasCalled.get()).as("the starts the wrapped model had got when the stop was called while the start listed the paused subscriptions").isEqualTo(0);
        assertThat(wrapped.starts.get()).as("the starts the wrapped model got, which a stop made while the start lists the paused subscriptions must leave at none").isEqualTo(0);
        assertThat(actionThrew.get()).as("what the stop called while the start listed the paused subscriptions threw").isNull();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs exactly when the children are not stopped, stopped being %s", stoppedOfEachChild()).isEqualTo(!allChildrenStopped());
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the start returned").containsOnly(true);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start returned").isFalse();
        assertThat(model.isRunning("first")).as("whether first runs once the start returned").isFalse();
        assertThat(model.isRunning("second")).as("whether second runs once the start returned").isFalse();
    }

    @Test
    @Timeout(40)
    void a_failed_start_made_from_inside_the_wrapped_start_after_a_stop_leaves_each_child_stopped_and_the_wrapped_model_not_running_once_the_outer_wrapped_start_went_on_and_returned() throws Exception {
        // Given
        givenAWrappedStartThatStopsTheModelAndRunsAStartWhoseWrappedStartFails();

        // When
        start();

        // Then
        assertThat(acted).as("whether the wrapped start of the outer start ran the stop and the nested start").isTrue();
        assertThat(actionThrew.get()).as("what the stop and the nested start called from inside the wrapped start threw").isNull();
        assertThat(nestedStartFailure.get()).as("what the nested start threw, which it must for the model to stop again").isNotNull();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the outer start returned, after its own wrapped start went on past the nested start").isFalse();
        assertThat(wrapped.stops.get()).as("the stops the wrapped model got, one from the stop and one after the outer wrapped start went on").isEqualTo(2);
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the outer start returned").containsOnly(true);
    }

    @Test
    @Timeout(40)
    void a_start_after_a_failed_start_made_from_inside_the_wrapped_start_after_a_stop_starts_the_wrapped_model_and_each_child_again() throws Exception {
        // Given
        givenAWrappedStartThatStopsTheModelAndRunsAStartWhoseWrappedStartFails();
        start();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs after the outer start").isFalse();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped after the outer start").containsOnly(true);

        // When
        start();

        // Then
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the later start returned").containsOnly(false);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the later start returned").isTrue();
    }

    @Test
    @Timeout(40)
    void a_stop_called_from_inside_the_wrapped_start_of_a_start_made_after_a_completed_shutdown_leaves_each_child_stopped_and_the_wrapped_model_not_running() throws Exception {
        // Given
        givenAShutdownThatCompletedAndAWrappedStartThatStopsTheModel();

        // When
        start();

        // Then
        assertThat(acted).as("whether the wrapped start ran the stop of the catch-up model").isTrue();
        assertThat(actionThrew.get()).as("what the stop called from inside the wrapped start threw").isNull();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start returned, after its own start went on past the stop").isFalse();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the start returned").containsOnly(true);
    }

    @Test
    @Timeout(40)
    void a_start_after_a_stop_called_from_inside_the_wrapped_start_of_a_start_made_after_a_completed_shutdown_starts_the_wrapped_model_and_each_child_again() throws Exception {
        // Given
        givenAShutdownThatCompletedAndAWrappedStartThatStopsTheModel();
        start();
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs after the start that stopped the model").isFalse();

        // When
        start();

        // Then
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the later start returned").containsOnly(false);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the later start returned").isTrue();
    }

    @Test
    @Timeout(40)
    void a_stop_replay_of_each_child_called_from_inside_the_wrapped_start_leaves_each_child_started_and_resumes_the_subscription_the_wrapped_model_holds_paused_when_the_start_resumes_it_one_at_a_time() throws Exception {
        // Given
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        model = new CatchupSubscriptionModel(wrapped, new InMemoryEventStore(inMemory), new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        AtomicBoolean armed = new AtomicBoolean();
        // A non-null position and a stored one make the start resume this subscription itself, one at a time, after the wrapped start
        model.subscribe("subscription", null, StartAt.dynamic(() -> armed.get() && wrapped.starts.get() == 0 ? StartAtTime.beginningOfTime() : null), event -> {
        });
        model.pauseSubscription("subscription");
        storage.save("subscription", new StringBasedCheckpoint(CatchupCheckpoints.format(1, 1, 3, new StringBasedCheckpoint("token-1"))));
        model.stop();
        armed.set(true);
        int stopsBeforeTheStart = wrapped.stops.get();
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                runCatching(() -> children().forEach(AbstractCatchupSubscriptionModel::stopReplay));
            }
        };

        // When
        start();

        // Then
        assertThat(acted).as("whether the wrapped start ran the stopReplay of each child").isTrue();
        assertThat(actionThrew.get()).as("what the stopReplay of each child called from inside the wrapped start threw").isNull();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the start returned, the stopReplay having come before the start in the serial order").containsOnly(false);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start returned").isTrue();
        assertThat(wrapped.resumed).as("the subscriptions the start resumed after the stopReplay").contains("subscription");
        assertThat(wrapped.stops.get()).as("the stops the wrapped model got during the start").isEqualTo(stopsBeforeTheStart);
    }

    @Test
    @Timeout(40)
    void a_stop_replay_of_each_child_called_from_inside_the_wrapped_start_leaves_each_child_stopped_for_replays_and_the_wrapped_model_running_when_the_start_resumes_no_subscription_one_at_a_time() throws Exception {
        // Given
        int stopsBeforeTheStart = wrapped.stops.get();
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                runCatching(() -> children().forEach(AbstractCatchupSubscriptionModel::stopReplay));
            }
        };

        // When
        start();

        // Then
        assertThat(acted).as("whether the wrapped start ran the stopReplay of each child").isTrue();
        assertThat(actionThrew.get()).as("what the stopReplay of each child called from inside the wrapped start threw").isNull();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped for replays once the start returned, the stopReplay having come after the start in the serial order").containsOnly(true);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start returned, a stopReplay not stopping it").isTrue();
        assertThat(wrapped.stops.get()).as("the stops the wrapped model got during the start").isEqualTo(stopsBeforeTheStart);

        // And when a later start runs
        String history = write();
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> delivered.add(event.getId()));
        start();
        assertThatTheHistoryIsReplayedAndTheSubscriptionIsLive(history);
    }


    @Test
    @Timeout(40)
    void a_stop_followed_by_a_resume_replay_of_each_child_from_inside_the_wrapped_start_leaves_the_wrapped_model_stopped_and_each_child_not_stopped_once_the_start_returns() throws Exception {
        // Given
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                runCatching(() -> {
                    model.stop();
                    children().forEach(AbstractCatchupSubscriptionModel::resumeReplay);
                });
            }
        };
        String history = write();

        // When
        start();

        // Then
        assertThat(acted).as("whether the wrapped start ran the stop and the resumeReplay of each child").isTrue();
        assertThat(actionThrew.get()).as("what the stop and the resumeReplay of each child called from inside the wrapped start threw").isNull();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the start returned, a replay a subscribe starts having to run at once").containsOnly(false);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start returned, after its own start went on past the stop").isFalse();
        assertThat(wrapped.stops.get()).as("the stops the wrapped model got, one from the stop and one after the wrapped start went on").isEqualTo(2);
        model.subscribe("late", null, StartAtTime.beginningOfTime(), event -> delivered.add(event.getId()));
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(delivered).as("the events a replay delivered to a subscription made after the start").contains(history));
    }

    private void givenAWrappedStartThatStopsTheModelAndRunsAStartWhoseWrappedStartFails() {
        wrapped.beforeStart = () -> {
            int call = wrapped.starts.get();
            if (call == 1) {
                acted.set(true);
                runCatching(() -> {
                    model.stop();
                    try {
                        model.start(false);
                    } catch (IllegalStateException e) {
                        nestedStartFailure.set(e);
                    }
                });
            } else if (call == 2) {
                throw new IllegalStateException("the wrapped start of the nested start fails");
            }
        };
    }

    private void givenAShutdownThatCompletedAndAWrappedStartThatStopsTheModel() throws Exception {
        start();
        model.shutdown();
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                runCatching(model::stop);
            }
        };
    }

    private List<AbstractCatchupSubscriptionModel> children() {
        return Stream.of("streamCatchupSubscriptionModel", "agnosticCatchupSubscriptionModel").map(name -> {
            try {
                Field field = CatchupSubscriptionModel.class.getDeclaredField(name);
                field.setAccessible(true);
                return (AbstractCatchupSubscriptionModel) field.get(model);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }).toList();
    }

    private void givenAStoppedModelWhoseHeldPausedSubscriptionHasAStartAtFunctionThatRuns(Runnable onTheFirstAsk) throws Exception {
        AtomicBoolean armed = new AtomicBoolean();
        model.subscribe("subscription", null, StartAt.dynamic(() -> {
            if (armed.get() && acted.compareAndSet(false, true)) {
                runCatching(onTheFirstAsk);
            }
            return null;
        }), event -> deliveredToTheFunctionsSubscription.add(event.getId()));
        model.pauseSubscription("subscription");
        assertThat(model.isPaused("subscription")).as("whether the subscription is paused before the start").isTrue();
        model.stop();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped before the start").containsOnly(true);
        wrappedStopsBeforeTheStart = wrapped.stops.get();
        armed.set(true);
    }

    private void assertThatTheFunctionsCallChangedNothing(int wrappedStarts) throws Exception {
        assertThat(stoppedOfEachChild()).as("whether each child is stopped once the start returned").containsOnly(false);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the start returned").isTrue();
        assertThat(wrapped.starts.get()).as("the starts the wrapped model got").isEqualTo(wrappedStarts);
        assertThat(wrapped.stops.get()).as("the stops the wrapped model got, which the function's stop must not have added to").isEqualTo(wrappedStopsBeforeTheStart);
    }

    private void assertThatTheFunctionsSubscriptionResumedAndGetsWhatIsWritten() {
        assertThat(model.isPaused("subscription")).as("whether the function's subscription is paused once the start returned").isFalse();
        String live = write();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToTheFunctionsSubscription).as("the events the function's subscription got once the start returned").containsExactly(live));
    }

    private void givenAStoppedModelWhoseWrappedStartRuns(Runnable onTheFirstStart) throws Exception {
        model.stop();
        assertThat(stoppedOfEachChild()).as("whether each child is stopped before the start").containsOnly(true);
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                runCatching(onTheFirstStart);
            }
        };
    }

    private void runCatching(Runnable runnable) {
        try {
            runnable.run();
        } catch (Throwable e) {
            actionThrew.set(e);
        }
    }

    private void start() throws Exception {
        Future<?> start = executor.submit(() -> model.start(true));
        start.get(10, TimeUnit.SECONDS);
    }

    private String write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    private void assertThatTheHistoryIsReplayedAndTheSubscriptionIsLive(String history) throws Exception {
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(delivered).as("the events delivered to the new subscription after the later start").contains(history));
        String live = write();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(delivered).as("the events delivered to the new subscription once it is live").contains(live));
        assertThat(stoppedOfEachChild()).as("whether each child is stopped after the later start").containsOnly(false);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs after the later start").isTrue();
    }

    private boolean allChildrenStopped() throws Exception {
        return stoppedOfEachChild().stream().allMatch(stopped -> stopped);
    }

    // The children are private, and each keeps its own stopped flag
    private List<Boolean> stoppedOfEachChild() throws Exception {
        return Stream.of("streamCatchupSubscriptionModel", "agnosticCatchupSubscriptionModel").map(name -> {
            try {
                Field field = CatchupSubscriptionModel.class.getDeclaredField(name);
                field.setAccessible(true);
                return ((AbstractCatchupSubscriptionModel) field.get(model)).stopped;
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }).toList();
    }

    // Runs a hook of the test before its own start(..) and before it reports a subscription paused, and otherwise passes on to the in-memory model
    private static final class HookedLiveSubscriptionModel implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        private final InMemorySubscriptionModel delegate;
        final AtomicInteger starts = new AtomicInteger();
        final AtomicInteger stops = new AtomicInteger();
        final List<String> resumed = new CopyOnWriteArrayList<>();
        volatile Runnable beforeStart = () -> {
        };
        volatile Runnable beforeIsPaused = () -> {
        };

        private HookedLiveSubscriptionModel(InMemorySubscriptionModel delegate) {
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
            stops.incrementAndGet();
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            starts.incrementAndGet();
            beforeStart.run();
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public void startGateOnly() {
            starts.incrementAndGet();
            beforeStart.run();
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
            beforeIsPaused.run();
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
            delegate.shutdown();
        }
    }
}
