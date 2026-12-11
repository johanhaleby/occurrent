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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.ControllableLiveModel.InjectedStartFailure;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;

/**
 * A catch-up {@code start(..)} starts its live delegate with {@code start(false)}, the start that resumes nothing, and
 * then resumes each subscription it holds paused beneath on its own. A live start that throws puts the catch-up model
 * back as the start found it and resumes nothing, a {@code start(false)} resumes nothing either, and a subscription
 * made on the live delegate directly is the delegate's own, so no catch-up start resumes it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupStartThroughTheLiveStartTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final Duration LONG_ENOUGH_FOR_A_RESUME_TO_ACT = Duration.ofSeconds(1);

    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
    private final Map<String, List<String>> received = new ConcurrentHashMap<>();
    private final CountDownLatch release = new CountDownLatch(1);
    private SubscriptionModel model;

    static Stream<Arguments> models() {
        BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> stream = (live, history) -> new StreamCatchupSubscriptionModel(live, history, new CatchupSubscriptionModelConfig(1000));
        BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> dispatcher = CatchupSubscriptionModel::new;
        return Stream.of(Arguments.of("stream", stream), Arguments.of("dispatcher", dispatcher));
    }

    @AfterEach
    void release_and_shut_down() throws Exception {
        release.countDown();
        history.gate.countDown();
        if (model != null) {
            CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void a_live_start_that_throws_before_it_took_effect_leaves_the_model_stopped_and_resumes_nothing(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) {
        // Given x handed over to the live delegate, and the model stopped
        model = modelOver.apply(live, history);
        handOver(X);
        model.stop();

        // When a start(true) finds the live start throwing before it took effect
        live.failStartOnThisThread.set(StartFailure.BEFORE_EFFECT);
        Throwable thrown = catchThrowable(() -> model.start(true));
        live.failStartOnThisThread.set(StartFailure.NONE);

        // Then it throws the live start's failure, and the model and x stay stopped
        assertThat(thrown).as("what the start threw").isInstanceOf(InjectedStartFailure.class);
        assertThat(model.isRunning()).as("whether the model runs after the live start threw").isFalse();
        assertXStaysPausedBeneath();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void a_live_start_that_throws_after_it_took_effect_leaves_the_model_stopped_and_the_start_reads_no_state_from_the_live_delegate(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) {
        // Given x handed over to the live delegate, the model stopped, and the live delegate's state unreadable
        model = modelOver.apply(live, history);
        handOver(X);
        model.stop();
        IllegalStateException unreadable = new IllegalStateException("the live delegate's state can't be read");
        live.isRunningFailure = unreadable;

        // When a start(true) finds the live start throwing after it took effect
        live.failStartOnThisThread.set(StartFailure.AFTER_EFFECT);
        Throwable thrown = catchThrowable(() -> model.start(true));
        live.failStartOnThisThread.set(StartFailure.NONE);
        live.isRunningFailure = null;

        // Then it throws the live start's failure with nothing added to it, since the start reads no state from the live delegate, and resumes nothing, and the model stays stopped though the live delegate runs
        assertThat(thrown).as("what the start threw").isInstanceOf(InjectedStartFailure.class);
        assertThat(thrown.getSuppressed()).as("the failures added to the live start's failure").isEmpty();
        assertThat(live.isRunning()).as("whether the live delegate runs, since its start took effect").isTrue();
        model.subscribe(Y, StartAtTime.beginningOfTime(), event -> receivedBy(Y).add(event.getId()));
        assertThat(model.isPaused(Y)).as("whether y, made on the model after the failed start, is paused since the model is stopped").isTrue();
        assertXStaysPausedBeneath();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void a_live_start_failure_is_thrown_as_it_is_with_nothing_added_to_it(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) {
        // Given x handed over to the live delegate, the model stopped, and a live delegate that throws one failure from its start and from every read of its state
        model = modelOver.apply(live, history);
        handOver(X);
        model.stop();
        IllegalStateException liveStartFailure = new IllegalStateException("the live start failed");
        live.startFailureAfterTheEffect = liveStartFailure;
        live.isRunningFailure = liveStartFailure;

        // When a start(true) is made
        int isRunningReadsBefore = live.isRunningReads.get();
        Throwable thrown = catchThrowable(() -> model.start(true));
        int isRunningReadsByTheStart = live.isRunningReads.get() - isRunningReadsBefore;
        live.isRunningFailure = null;

        // Then it throws that failure as it is, without it added to itself, reads no state from the live delegate, and resumes nothing
        assertThat(thrown).as("what the start threw").isSameAs(liveStartFailure);
        assertThat(thrown.getSuppressed()).as("the failures added to the live start's failure").isEmpty();
        assertThat(isRunningReadsByTheStart).as("the reads of the live delegate's state by the failing start").isZero();
        assertXStaysPausedBeneath();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void a_live_start_that_throws_while_the_model_already_runs_leaves_it_running_and_the_replay_a_stop_parked_parked(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) {
        // Given a replay of x that a stop parked, and the model started again with start(false), which leaves it parked
        model = modelOver.apply(live, history);
        history.gate = new CountDownLatch(1);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> receivedBy(X).add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> history.readsInFlight.get() > 0);
        model.stop();
        history.gate.countDown();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(model.isPaused(X)).as("whether the replay of x parked").isTrue());
        model.start(false);
        assertThat(model.isRunning()).as("whether the model runs after start(false)").isTrue();
        List<String> receivedBeforeTheStart = List.copyOf(receivedBy(X));
        history.gate = new CountDownLatch(1);

        // When a start(true) finds the live delegate, which already runs, throwing after it took effect
        live.failStartOnThisThread.set(StartFailure.AFTER_EFFECT);
        Throwable thrown = catchThrowable(() -> model.start(true));
        live.failStartOnThisThread.set(StartFailure.NONE);

        // Then it throws the live start's own failure, the model runs, and the replay of x stays parked, neither reading nor opening x
        assertThat(thrown).as("what the start threw").isInstanceOf(InjectedStartFailure.class);
        assertThat(model.isRunning()).as("whether the model runs after the live start threw while running").isTrue();
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(model.isPaused(X)).as("whether the replay of x stays parked").isTrue();
            assertThat(history.readsInFlight.get()).as("the reads of the history in flight, which a replay of x run again would make").isZero();
            assertThat(live.opensOf(X)).as("the opens of x in the live delegate").isZero();
            assertThat(receivedBy(X)).as("the events x got since the start").isEqualTo(receivedBeforeTheStart);
        });
        assertThat(live.resumingStarts.get()).as("the starts of the live delegate that resume").isZero();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void start_false_starts_the_model_and_resumes_no_subscription_held_paused_beneath(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) {
        // Given x handed over to the live delegate, and the model stopped
        model = modelOver.apply(live, history);
        handOver(X);
        model.stop();

        // When the model is started with start(false)
        model.start(false);

        // Then the model runs and x stays paused
        assertThat(model.isRunning()).as("whether the model runs after start(false)").isTrue();
        assertXStaysPausedBeneath();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void start_true_leaves_a_subscription_made_on_the_live_delegate_directly_paused(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) {
        // Given x handed over to the live delegate, y made paused on the live delegate directly, and the model stopped
        model = modelOver.apply(live, history);
        handOver(X);
        live.subscribePaused(Y, null, StartAt.now(), event -> receivedBy(Y).add(event.getId()));
        model.stop();

        // When the model is started with start(true)
        model.start(true);

        // Then x, which the catch-up model holds, runs, and y, which only the live delegate knows, stays paused there
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate after start(true)").isTrue());
        assertThat(live.isPaused(Y)).as("whether y, made on the live delegate directly, stays paused").isTrue();
        assertThat(live.resumingStarts.get()).as("the starts of the live delegate that resume").isZero();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void start_true_resumes_y_while_the_live_resume_of_x_is_held(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) throws Exception {
        // Given x and y handed over to the live delegate, the model stopped, and the live resume of x held
        model = modelOver.apply(live, history);
        handOver(X);
        handOver(Y);
        model.stop();
        CountDownLatch resumeOfXEntered = new CountDownLatch(1);
        live.beforeResumeOf = id -> {
            if (X.equals(id)) {
                resumeOfXEntered.countDown();
                awaitLatch(release);
            }
        };

        // When start(true) is made on another thread and the live resume of x is held
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(resumeOfXEntered.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the start reached the live resume of x").isTrue();

        // Then y runs and gets a live event while x is held
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(Y)).as("whether y runs while the resume of x is held").isTrue());
        live.publish(cloudEvent("3"));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(receivedBy(Y)).as("the events y got while the resume of x is held").containsExactly("1", "2", "3"));
        assertThat(receivedBy(X)).as("the events x got while its resume is held").containsExactly("1", "2");

        // And once released, x runs and gets the event it missed
        release.countDown();
        assertThat(start).as("the start once the resume of x is released").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(receivedBy(X)).as("the events x got once its resume was released").containsExactly("1", "2", "3"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void start_true_resumes_y_while_the_listener_of_the_relaunched_replay_of_x_is_held(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) throws Exception {
        // Given y handed over to the live delegate, and a replay of x that a stop parked
        model = modelOver.apply(live, history);
        handOver(Y);
        CountDownLatch inTheListener = new CountDownLatch(1);
        CatchupListenerThatHolds listener = new CatchupListenerThatHolds(inTheListener);
        assertThat(((ReplayAwareSubscriptions) model).listenForCatchup(X, listener)).as("whether the listener of x was taken").isTrue();
        history.gate = new CountDownLatch(1);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> receivedBy(X).add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> history.readsInFlight.get() > 0);
        model.stop();
        history.gate.countDown();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(model.isPaused(X)).as("whether the replay of x parked").isTrue());

        // When start(true) is made on another thread, and the listener of the replay of x it runs again is held
        listener.holds = true;
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(inTheListener.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of x run again reached its listener").isTrue();

        // Then y runs and gets a live event while x is held, which is written to the history first, so the replay of x reads it
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(Y)).as("whether y runs while the listener of x is held").isTrue());
        CloudEvent three = cloudEvent("3");
        history.append(three);
        live.publish(three);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(receivedBy(Y)).as("the events y got while the listener of x is held").containsExactly("1", "2", "3"));

        // And once released, x catches up
        release.countDown();
        assertThat(start).as("the start once the listener of x is released").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(receivedBy(X)).as("the events x got once its listener was released").containsExactly("1", "2", "3"));
    }

    private final class CatchupListenerThatHolds implements CatchupListener {
        private final CountDownLatch entered;
        volatile boolean holds = false;

        CatchupListenerThatHolds(CountDownLatch entered) {
            this.entered = entered;
        }

        @Override
        public void catchupStarted(Object episode) {
            if (holds) {
                entered.countDown();
                awaitLatch(release);
            }
        }

        @Override
        public void historyRead(Object episode) {
        }
    }

    private void handOver(String id) {
        model.subscribe(id, StartAtTime.beginningOfTime(), event -> receivedBy(id).add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(live.isRunning(id)).as("whether " + id + " runs in the live delegate").isTrue();
            assertThat(receivedBy(id)).as("the history " + id + " got").containsExactly("1", "2");
        });
    }

    private void assertXStaysPausedBeneath() {
        int opensBefore = live.opensOf(X);
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(live.isPaused(X)).as("whether x stays paused in the live delegate").isTrue();
            assertThat(live.opensOf(X)).as("the opens of x in the live delegate").isEqualTo(opensBefore);
        });
        assertThat(live.resumingStarts.get()).as("the starts of the live delegate that resume").isZero();
    }

    private List<String> receivedBy(String id) {
        return received.computeIfAbsent(id, __ -> new CopyOnWriteArrayList<>());
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await(80, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
