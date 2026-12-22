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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * What {@code start(..)} and {@code resumeSubscription(..)} do on a stopped blocking catch-up model, for both
 * {@link CatchupSubscriptionModel} and {@link StreamCatchupSubscriptionModel}, over a live model that holds what it
 * has not started and hands it the events published meanwhile once it starts.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupSubscriptionModelStopAndStartTest {

    private static final Duration STARTED_WITHIN = Duration.ofSeconds(5);

    static Stream<Named<BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel>>> models() {
        return Stream.of(
                Named.of("CatchupSubscriptionModel", (live, history) -> new CatchupSubscriptionModel(live, history)),
                Named.of("StreamCatchupSubscriptionModel", (live, history) -> new StreamCatchupSubscriptionModel(live, history, new CatchupSubscriptionModelConfig(1000))));
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_resume_after_a_start_that_threw_starts_the_live_model_and_hands_the_replay_over(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        List<String> received = new CopyOnWriteArrayList<>();
        model.stop();
        model.subscribe("a", StartAtTime.beginningOfTime(), e -> received.add(e.getId()));
        live.failNextStart = FailMode.BEFORE_EFFECT;
        assertThat(catchThrowable(() -> model.start(false))).isInstanceOf(IllegalStateException.class);

        Subscription resumed = model.resumeSubscription("a");

        assertThat(resumed.waitUntilStarted(STARTED_WITHIN)).as("resumed subscription started").isTrue();
        assertThat(live.isRunning()).as("live model running").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(received).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_start_that_throws_on_a_running_model_leaves_it_running(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        List<String> received = new CopyOnWriteArrayList<>();
        live.failNextStart = FailMode.BEFORE_EFFECT;
        assertThat(catchThrowable(() -> model.start(false))).isInstanceOf(IllegalStateException.class);

        Subscription subscription = model.subscribe("a", StartAtTime.beginningOfTime(), e -> received.add(e.getId()));

        assertThat(subscription.waitUntilStarted(STARTED_WITHIN)).as("subscription started").isTrue();
        assertThat(received).containsExactly("1", "2");
    }

    @ParameterizedTest
    @MethodSource("models")
    void resuming_a_handed_over_subscription_on_a_stopped_model_starts_it_so_a_later_subscription_replays_at_once(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        Subscription a = model.subscribe("a", StartAtTime.beginningOfTime(), e -> {});
        assertThat(a.waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        model.stop();
        model.resumeSubscription("a");
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started without a start or a resume of its own").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void resuming_a_handed_over_subscription_on_a_stopped_model_resumes_nothing_else(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        List<String> receivedByB = new CopyOnWriteArrayList<>();
        List<String> receivedByC = new CopyOnWriteArrayList<>();
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).isTrue();
        assertThat(model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId())).waitUntilStarted(STARTED_WITHIN)).isTrue();
        model.stop();
        model.subscribe("c", StartAtTime.beginningOfTime(), e -> receivedByC.add(e.getId()));

        model.resumeSubscription("a");
        live.publish(cloudEvent("3"));

        assertThat(model.isPaused("b")).as("b paused").isTrue();
        assertThat(model.isPaused("c")).as("c paused").isTrue();
        assertThat(receivedByB).containsExactly("1", "2");
        assertThat(receivedByC).isEmpty();
        model.resumeSubscription("b");
        // c replays the history, which this fake does not add event 3 to
        assertThat(model.resumeSubscription("c").waitUntilStarted(STARTED_WITHIN)).as("c started").isTrue();
        assertThat(receivedByB).containsExactly("1", "2", "3");
        assertThat(receivedByC).containsExactly("1", "2");
    }

    @ParameterizedTest
    @MethodSource("models")
    void resuming_an_unknown_subscription_on_a_stopped_model_leaves_it_stopped(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        model.stop();

        Throwable thrown = catchThrowable(() -> model.resumeSubscription("unknown"));

        assertThat(thrown).isInstanceOf(UnknownSubscriptionException.class);
        assertThat(live.startCalls).isEmpty();
        model.subscribe("a", StartAtTime.beginningOfTime(), e -> {});
        assertThat(model.isPaused("a")).as("a made afterwards is paused").isTrue();
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_start_true_that_throws_after_starting_the_live_model_keeps_the_model_started(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        model.stop();
        live.failNextStart = FailMode.AFTER_EFFECT;
        assertThat(catchThrowable(() -> model.start(true))).isInstanceOf(IllegalStateException.class);
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started on a model whose live model runs").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_start_false_that_throws_after_starting_the_live_model_keeps_the_model_started(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        model.stop();
        live.failNextStart = FailMode.AFTER_EFFECT;
        assertThat(catchThrowable(() -> model.start(false))).isInstanceOf(IllegalStateException.class);
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started on a model whose live model runs").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_start_that_throws_after_the_wrapped_model_resumed_one_subscription_keeps_the_model_started_and_resumes_the_others(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        List<String> receivedByC = new CopyOnWriteArrayList<>();
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        assertThat(model.subscribe("c", StartAtTime.beginningOfTime(), e -> receivedByC.add(e.getId())).waitUntilStarted(STARTED_WITHIN)).as("c handed over").isTrue();
        model.stop();
        live.failNextStart = FailMode.AFTER_RESUMING_ONE;
        live.resumedBeforeFailing = "a";
        assertThat(catchThrowable(() -> model.start(true))).isInstanceOf(IllegalStateException.class);
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started on a model whose live model runs").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
        await().atMost(STARTED_WITHIN).untilAsserted(() -> assertThat(receivedByC).as("c, which the failing start resumed").containsExactly("1", "2", "3"));
        assertThat(model.isPaused("c")).as("c paused").isFalse();
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_start_true_that_waited_for_a_failing_start_while_it_was_starting_the_live_model_leaves_the_model_started(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        model.stop();
        Subscription a = model.subscribe("a", StartAtTime.beginningOfTime(), e -> {});
        CountDownLatch release = new CountDownLatch(1);
        live.blockNextStartUntil = release;
        live.failNextStart = FailMode.BEFORE_EFFECT;
        CompletableFuture<Throwable> failing = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(false)));
        awaitWithin(live.startEntered);
        CompletableFuture<Void> starting = callOnAnotherThread(() -> model.start(true));
        assertThat(starting).as("the start(true) while the failing start is under way").isNotDone();
        release.countDown();
        assertThat(failing.join()).isInstanceOf(IllegalStateException.class);
        assertThat(starting).as("the start(true)").succeedsWithin(STARTED_WITHIN);
        assertThat(a.waitUntilStarted(STARTED_WITHIN)).as("a started by the start(true)").isTrue();
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started after a start(true) that returned").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_resume_from_another_thread_made_while_a_failing_start_was_starting_the_live_model_waits_for_it_and_then_starts_the_model(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        model.stop();
        AtomicReference<Subscription> resumed = new AtomicReference<>();
        failStartWhileAnotherCallWaits(model, live, () -> resumed.set(model.resumeSubscription("a")));
        assertThat(resumed.get().waitUntilStarted(STARTED_WITHIN)).as("a resumed once the failing start had returned").isTrue();
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started after a resume that started the live model").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_catchup_listener_of_a_replay_subscribed_while_a_failing_start_starts_the_live_model_does_not_run_and_the_model_ends_stopped(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        CountDownLatch listenerRan = new CountDownLatch(1);
        listenForTheHistoryReadOfC(model, () -> {
            listenerRan.countDown();
            model.resumeSubscription("a");
        });
        model.stop();
        AtomicReference<Boolean> listenerRanWhileStarting = new AtomicReference<>();
        failStartWhile(model, live, () -> {
            model.subscribe("c", StartAtTime.beginningOfTime(), e -> {});
            try {
                listenerRanWhileStarting.set(listenerRan.await(500, TimeUnit.MILLISECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        });

        model.subscribe("b", StartAtTime.beginningOfTime(), e -> {});

        assertThat(listenerRanWhileStarting.get()).as("whether the listener of c ran while the failing start was under way").isFalse();
        assertThat(listenerRan.getCount()).as("runs of the listener of c left").isEqualTo(1);
        assertThat(model.isPaused("a")).as("a paused").isTrue();
        assertThat(model.isPaused("c")).as("c paused").isTrue();
        assertThat(model.isPaused("b")).as("b paused").isTrue();
        assertThat(live.isRunning()).as("live model running").isFalse();
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_replay_that_a_resume_from_another_thread_ran_after_waiting_for_a_failing_start_delivers_the_history_and_hands_over(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        model.stop();
        List<String> receivedByA = new CopyOnWriteArrayList<>();
        model.subscribe("a", StartAtTime.beginningOfTime(), e -> receivedByA.add(e.getId()));
        AtomicReference<Subscription> resumed = new AtomicReference<>();

        failStartWhileAnotherCallWaits(model, live, () -> resumed.set(model.resumeSubscription("a")));

        assertThat(resumed.get().waitUntilStarted(STARTED_WITHIN)).as("a resumed once the failing start had returned").isTrue();
        assertThat(receivedByA).as("history replayed to a").containsExactly("1", "2");
        assertThat(live.startCalls).as("start calls on the live model").containsExactly(false, false);
        live.publish(cloudEvent("3"));
        assertThat(receivedByA).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_resume_of_an_unknown_subscription_made_while_a_failing_start_was_starting_the_live_model_waits_for_it_and_keeps_the_model_stopped(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        model.stop();
        List<String> receivedByA = new CopyOnWriteArrayList<>();
        model.subscribe("a", StartAtTime.beginningOfTime(), e -> receivedByA.add(e.getId()));
        failStartWhileAnotherCallWaits(model, live, () -> assertThat(catchThrowable(() -> model.resumeSubscription("unknown"))).isInstanceOf(UnknownSubscriptionException.class));
        assertThat(model.isPaused("a")).as("a paused after the failing start and the resume of an unknown subscription").isTrue();
        assertThat(receivedByA).as("history replayed to a while the model is stopped").isEmpty();

        Subscription resumed = model.resumeSubscription("a");

        assertThat(resumed.waitUntilStarted(STARTED_WITHIN)).as("a started by its resume").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByA).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_resume_of_a_running_subscription_made_while_a_failing_start_was_starting_the_live_model_waits_for_it_and_keeps_the_model_stopped(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        assertThat(model.subscribe("running", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("running handed over").isTrue();
        model.stop();
        // The live model is stopped but says the subscription named running still runs, so resuming it throws
        live.subscriptions.get("running").started = true;
        List<String> receivedByA = new CopyOnWriteArrayList<>();
        model.subscribe("a", StartAtTime.beginningOfTime(), e -> receivedByA.add(e.getId()));
        failStartWhileAnotherCallWaits(model, live, () -> assertThat(catchThrowable(() -> model.resumeSubscription("running"))).isInstanceOf(SubscriptionAlreadyRunningException.class));
        assertThat(model.isPaused("a")).as("a paused after the failing start and the refused resume").isTrue();
        assertThat(receivedByA).as("history replayed to a while the model is stopped").isEmpty();

        Subscription resumed = model.resumeSubscription("a");

        assertThat(resumed.waitUntilStarted(STARTED_WITHIN)).as("a started by its resume").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByA).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_subscription_made_after_a_failing_start_that_a_resume_of_an_unknown_subscription_waited_for_stays_paused(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        model.stop();
        failStartWhileAnotherCallWaits(model, live, () -> assertThat(catchThrowable(() -> model.resumeSubscription("unknown"))).isInstanceOf(UnknownSubscriptionException.class));
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(model.isPaused("b")).as("b paused").isTrue();
        assertThat(b.waitUntilStarted(Duration.ofMillis(500))).as("b started").isFalse();
        assertThat(receivedByB).as("history replayed to b").isEmpty();
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_stop_that_waited_for_a_failing_start_while_it_was_starting_the_live_model_keeps_the_model_stopped(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        model.stop();
        List<String> receivedByA = new CopyOnWriteArrayList<>();
        model.subscribe("a", StartAtTime.beginningOfTime(), e -> receivedByA.add(e.getId()));
        failStartWhileAnotherCallWaits(model, live, model::stop);

        model.subscribe("b", StartAtTime.beginningOfTime(), e -> {});

        assertThat(model.isPaused("b")).as("b paused").isTrue();
        assertThat(model.resumeSubscription("a").waitUntilStarted(STARTED_WITHIN)).as("a resumed").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByA).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_failing_start_on_a_running_model_and_a_resume_from_a_catchup_listener_whose_action_stops_the_model_both_return_when_the_live_model_answers_isRunning_under_the_lock_it_delivers_with(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) throws InterruptedException {
        FakeLiveModel live = new FakeLiveModel();
        GatedHistory history = history();
        SubscriptionModel model = modelOver.apply(live, history);
        AtomicReference<Thread> failingStart = new AtomicReference<>();
        CountDownLatch resumeReturned = new CountDownLatch(1);
        CountDownLatch delivering = new CountDownLatch(1);
        CountDownLatch failingStartReturned = new CountDownLatch(1);
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {
            if (e.getId().equals("3")) {
                delivering.countDown();
                awaitBlockedOrReturned(failingStart.get(), failingStartReturned);
                model.stop();
            }
        }).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        Runnable startTheReplayOfC = resumeFromTheReplayOfCWhenItHasReadTheHistory(model, "a", new AtomicReference<>(), resumeReturned);
        model.pauseSubscription("a");
        assertThat(live.isPaused("a")).as("a paused in the live model").isTrue();
        live.publish(cloudEvent("3"));
        live.isRunningTakesTheMonitor = true;
        CountDownLatch release = new CountDownLatch(1);
        live.blockNextStartUntil = release;
        live.failNextStart = FailMode.BEFORE_EFFECT;
        Thread failing = Thread.ofPlatform().daemon().unstarted(() -> {
            try {
                catchThrowable(() -> model.start(false));
            } finally {
                failingStartReturned.countDown();
            }
        });
        failingStart.set(failing);
        failing.start();
        try {
            awaitWithin(live.startEntered);
            // The model runs, so the replay of c runs while the start is under way, and its listener calls outside the
            // action without the lock. Its resume reaches the live model, which hands it 3 while it holds its monitor
            startTheReplayOfC.run();
            awaitWithin(delivering);
        } finally {
            release.countDown();
        }

        failing.join(STARTED_WITHIN.toMillis());
        assertThat(failing.isAlive()).as("failing start still waiting").isFalse();
        assertThat(resumeReturned.await(STARTED_WITHIN.toMillis(), TimeUnit.MILLISECONDS)).as("whether the resume from the listener returned").isTrue();
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_resume_after_a_start_that_threw_starts_the_model_so_a_later_subscription_replays_at_once(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        SubscriptionModel model = modelOver.apply(live, history());
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        model.stop();
        live.failNextStart = FailMode.BEFORE_EFFECT;
        assertThat(catchThrowable(() -> model.start(false))).isInstanceOf(IllegalStateException.class);
        model.resumeSubscription("a");
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started after a resume").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
    }

    @Test
    void a_resume_at_a_position_after_a_start_that_threw_starts_the_model_so_a_later_subscription_replays_at_once() {
        FakeLiveModel live = new FakeLiveModel();
        CatchupSubscriptionModel model = new CatchupSubscriptionModel(live, history());
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        model.stop();
        live.failNextStart = FailMode.BEFORE_EFFECT;
        assertThat(catchThrowable(() -> model.start(false))).isInstanceOf(IllegalStateException.class);
        model.resumeSubscription("a", StartAt.now());
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(b.waitUntilStarted(STARTED_WITHIN)).as("b started after a resume at a position that started the live model").isTrue();
        live.publish(cloudEvent("3"));
        assertThat(receivedByB).containsExactly("1", "2", "3");
    }

    @Test
    void a_subscription_made_after_a_stop_and_a_resume_at_a_position_stays_paused() {
        FakeLiveModel live = new FakeLiveModel();
        CatchupSubscriptionModel model = new CatchupSubscriptionModel(live, history());
        assertThat(model.subscribe("a", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(STARTED_WITHIN)).as("a handed over").isTrue();
        model.stop();
        model.resumeSubscription("a", StartAt.now());
        List<String> receivedByB = new CopyOnWriteArrayList<>();

        Subscription b = model.subscribe("b", StartAtTime.beginningOfTime(), e -> receivedByB.add(e.getId()));

        assertThat(model.isPaused("b")).as("b paused").isTrue();
        assertThat(b.waitUntilStarted(Duration.ofMillis(500))).as("b started").isFalse();
        assertThat(receivedByB).as("history replayed to b").isEmpty();
    }

    @Test
    void start_resumes_another_subscription_while_a_positioned_resume_waits_for_the_held_replay() {
        FakeLiveModel live = new FakeLiveModel();
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("history", List.of(cloudEvent("1"), cloudEvent("2")));
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        CatchupSubscriptionModel model = new CatchupSubscriptionModel(live, store, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        CountDownLatch actionEntered = new CountDownLatch(1);
        CountDownLatch releaseAction = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();
        AtomicInteger activeActions = new AtomicInteger();
        AtomicInteger maxActiveActions = new AtomicInteger();
        try {
            model.subscribePaused("a", null, StartAt.subscriptionModelDefault(), event -> {
                maxActiveActions.accumulateAndGet(activeActions.incrementAndGet(), Math::max);
                try {
                    delivered.add(event.getId());
                    if (event.getId().equals("1")) {
                        actionEntered.countDown();
                        awaitWithin(releaseAction, Duration.ofSeconds(15));
                    }
                } finally {
                    activeActions.decrementAndGet();
                }
            });
            Subscription other = model.subscribePaused("b", null, StartAt.now(), event -> {});
            storage.save("a", GlobalCheckpoint.of(0));
            model.resumeSubscription("a");
            awaitWithin(actionEntered);
            model.stop();
            model.start(false);

            AtomicReference<Thread> repositioningThread = new AtomicReference<>();
            CompletableFuture<Subscription> repositioning = CompletableFuture.supplyAsync(() -> {
                repositioningThread.set(Thread.currentThread());
                return model.resumeSubscription("a", StartAt.checkpoint(new StringBasedCheckpoint("present")));
            });
            await("the positioned resume reaches the replay wait").atMost(STARTED_WITHIN).until(() -> {
                Thread thread = repositioningThread.get();
                return thread != null && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("awaitTheActions"));
            });
            CompletableFuture<Void> starting = CompletableFuture.runAsync(() -> model.start(true));

            assertThat(other.waitUntilStarted(STARTED_WITHIN)).as("the other subscription runs while the positioned resume holds the claim").isTrue();
            assertThat(repositioning).isNotDone();
            assertThat(starting).isNotDone();
            assertThat(delivered).containsExactly("1");
            assertThat(maxActiveActions).hasValue(1);

            releaseAction.countDown();
            assertThat(repositioning).succeedsWithin(STARTED_WITHIN);
            assertThat(starting).succeedsWithin(STARTED_WITHIN);
            live.publish(cloudEvent("3"));
            assertThat(delivered).containsExactly("1", "3");
            assertThat(maxActiveActions).hasValue(1);
        } finally {
            releaseAction.countDown();
            model.shutdown();
        }
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_subscription_made_while_a_failing_start_starts_the_live_model_parks_without_reading_history_until_a_start_that_resumes_automatically(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        ParkedByAFailingStart parked = subscribeWhileAFailingStartStartsTheLiveModel(modelOver);

        parked.model().start(true);

        assertThat(parked.a().waitUntilStarted(STARTED_WITHIN)).as("a started").isTrue();
        parked.live().publish(cloudEvent("3"));
        assertThat(parked.receivedByA()).containsExactly("1", "2", "3");
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_subscription_made_while_a_failing_start_starts_the_live_model_parks_without_reading_history_until_a_resume_after_a_start_that_does_not_resume_automatically(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        ParkedByAFailingStart parked = subscribeWhileAFailingStartStartsTheLiveModel(modelOver);
        parked.model().start(false);
        assertThat(parked.model().isPaused("a")).as("a, which a start that does not resume automatically leaves parked").isTrue();

        parked.model().resumeSubscription("a");

        assertThat(parked.a().waitUntilStarted(STARTED_WITHIN)).as("a started").isTrue();
        parked.live().publish(cloudEvent("3"));
        assertThat(parked.receivedByA()).containsExactly("1", "2", "3");
    }

    private record ParkedByAFailingStart(FakeLiveModel live, SubscriptionModel model, Subscription a, List<String> receivedByA) {
    }

    // Subscribes a on a stopped model while a start that fails before taking effect starts the live model, and returns
    // once that start has thrown, with the history read open again
    private static ParkedByAFailingStart subscribeWhileAFailingStartStartsTheLiveModel(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        GatedHistory history = history();
        SubscriptionModel model = modelOver.apply(live, history);
        model.stop();
        List<String> receivedByA = new CopyOnWriteArrayList<>();
        AtomicReference<Subscription> a = new AtomicReference<>();
        // A replay that runs waits in the history read, so a reads as not paused until it is parked
        history.gate = new CountDownLatch(1);
        try {
            failStartWhile(model, live, () -> {
                a.set(model.subscribe("a", StartAtTime.beginningOfTime(), e -> receivedByA.add(e.getId())));
                assertThat(model.isPaused("a")).as("a, subscribed while the live model starts, paused").isTrue();
            });
            assertThat(history.queried.getCount()).as("history reads for a before the failing start returned").isEqualTo(1);
            assertThat(model.isPaused("a")).as("a paused after the failing start").isTrue();
        } finally {
            history.gate.countDown();
        }
        return new ParkedByAFailingStart(live, model, a.get(), receivedByA);
    }

    @ParameterizedTest
    @MethodSource("models")
    void a_start_that_throws_while_the_live_model_cannot_tell_whether_it_runs_throws_its_own_failure_and_keeps_the_model_stopped(BiFunction<FakeLiveModel, EventStoreQueries, SubscriptionModel> modelOver) {
        FakeLiveModel live = new FakeLiveModel();
        GatedHistory history = history();
        SubscriptionModel model = modelOver.apply(live, history);
        model.stop();
        live.failNextStart = FailMode.BEFORE_EFFECT;
        live.isRunningThrows = true;

        Throwable thrown = catchThrowable(() -> model.start(false));

        live.isRunningThrows = false;
        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessage("start failed before taking effect");
        assertThat(thrown.getSuppressed()).singleElement().isInstanceOf(IllegalArgumentException.class);
        // A replay that runs waits in the history read, so a reads as not paused until it is parked
        history.gate = new CountDownLatch(1);
        model.subscribe("a", StartAtTime.beginningOfTime(), e -> {});
        assertThat(model.isPaused("a")).as("a paused").isTrue();
        history.gate.countDown();
    }

    @Test
    void a_start_that_throws_while_the_live_model_cannot_tell_whether_it_runs_keeps_every_catch_up_model_of_the_composite_stopped() {
        FakeLiveModel live = new FakeLiveModel();
        GatedHistory history = history();
        CatchupSubscriptionModel model = new CatchupSubscriptionModel(live, history);
        model.stop();
        live.failNextStart = FailMode.BEFORE_EFFECT;
        live.isRunningThrows = true;
        assertThat(catchThrowable(() -> model.start(false))).as("start failure").isNotNull();
        live.isRunningThrows = false;
        history.gate = new CountDownLatch(1);

        model.subscribe("stream", StartAtTime.beginningOfTime(), e -> {});
        model.subscribe("agnostic", AgnosticSubscriptionFilter.filter(Filter.all()), StartAtTime.beginningOfTime(), e -> {});

        assertThat(model.isPaused("stream")).as("stream paused").isTrue();
        assertThat(model.isPaused("agnostic")).as("agnostic paused").isTrue();
        history.gate.countDown();
    }

    // Waits up to the given time for thread to block on a monitor or for returned to count down, and returns either way.
    // The composite's failing start(false) of started children never asks the live model isRunning(), so it never blocks
    private static void awaitBlockedOrReturned(Thread thread, CountDownLatch returned) {
        long until = System.nanoTime() + STARTED_WITHIN.toNanos();
        while (thread.getState() != Thread.State.BLOCKED && returned.getCount() > 0 && System.nanoTime() < until) {
            Thread.onSpinWait();
        }
    }

    // Listens for the replay of c, from the beginning of time, to resume the subscription once it has read the history,
    // and returns what subscribes c from another thread. On a running model the replay of c runs the listener on its own
    // thread, outside the action, without the model lock
    private static Runnable resumeFromTheReplayOfCWhenItHasReadTheHistory(SubscriptionModel model, String subscriptionId,
                                                                          AtomicReference<Subscription> resumed, CountDownLatch listenerReturned) {
        listenForTheHistoryReadOfC(model, () -> {
            resumed.set(model.resumeSubscription(subscriptionId));
            listenerReturned.countDown();
        });
        return () -> CompletableFuture.runAsync(() -> model.subscribe("c", StartAtTime.beginningOfTime(), e -> {}));
    }

    private static void listenForTheHistoryReadOfC(SubscriptionModel model, Runnable historyRead) {
        CatchupListener listener = new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
                historyRead.run();
            }
        };
        if (model instanceof CatchupSubscriptionModel catchup) {
            catchup.listenForCatchup("c", listener);
        } else {
            ((StreamCatchupSubscriptionModel) model).listenForCatchup("c", listener);
        }
    }

    // Runs start(false) on another thread with a live model whose start fails before it takes effect, and runs
    // whileStarting after that start has begun and before it throws
    private static void failStartWhile(SubscriptionModel model, FakeLiveModel live, Runnable whileStarting) {
        CountDownLatch release = new CountDownLatch(1);
        live.blockNextStartUntil = release;
        live.failNextStart = FailMode.BEFORE_EFFECT;
        CompletableFuture<Throwable> failing = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(false)));
        awaitWithin(live.startEntered);
        try {
            whileStarting.run();
        } finally {
            release.countDown();
        }
        assertThat(failing.join()).as("the failing start threw").isInstanceOf(IllegalStateException.class);
    }

    // Runs start(false) on another thread with a live model whose start fails before it takes effect, calls waitingCall on
    // a third thread once that start has begun, and returns when both have returned. The call has to wait for the start
    private static void failStartWhileAnotherCallWaits(SubscriptionModel model, FakeLiveModel live, Runnable waitingCall) {
        CountDownLatch release = new CountDownLatch(1);
        live.blockNextStartUntil = release;
        live.failNextStart = FailMode.BEFORE_EFFECT;
        CompletableFuture<Throwable> failing = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.start(false)));
        awaitWithin(live.startEntered);
        CompletableFuture<Void> waiting = callOnAnotherThread(waitingCall);
        try {
            assertThat(waiting).as("the call while the failing start is under way").isNotDone();
        } finally {
            release.countDown();
        }
        assertThat(failing.join()).as("the failing start threw").isInstanceOf(IllegalStateException.class);
        assertThat(waiting).as("the call that waited for the failing start").succeedsWithin(STARTED_WITHIN);
    }

    // Runs the call on another thread and returns once it has returned or waits, so a test can tell the call is held back
    private static CompletableFuture<Void> callOnAnotherThread(Runnable call) {
        CompletableFuture<Void> returned = new CompletableFuture<>();
        Thread thread = Thread.ofPlatform().daemon().start(() -> {
            try {
                call.run();
                returned.complete(null);
            } catch (Throwable e) {
                returned.completeExceptionally(e);
            }
        });
        await().atMost(STARTED_WITHIN).until(() -> returned.isDone() || thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.BLOCKED);
        return returned;
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    private static GatedHistory history() {
        return new GatedHistory(List.of(cloudEvent("1"), cloudEvent("2")));
    }

    private static void awaitWithin(CountDownLatch latch) {
        awaitWithin(latch, STARTED_WITHIN);
    }

    private static void awaitWithin(CountDownLatch latch, Duration timeout) {
        try {
            assertThat(latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS)).as("latch counted down in time").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // A history read waits until the gate opens, which it is unless a test closes it, and counts down queried first
    private static final class GatedHistory implements EventStoreQueries, CatchupReads {
        private final List<CloudEvent> events;
        volatile CountDownLatch gate = new CountDownLatch(0);
        final CountDownLatch queried = new CountDownLatch(1);

        private GatedHistory(List<CloudEvent> events) {
            this.events = events;
        }

        // The fake serves its list directly and has no position, so the scope reads it as the time-ordered path does
        @Override
        public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
            return TimeOrderedCatchupReads.over(this).openCatchupReadScope(notBefore);
        }

        @Override
        public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
            queried.countDown();
            awaitWithin(gate);
            return events.stream().skip(skip).limit(limit);
        }

        @Override
        public long count(Filter filter) {
            return events.size();
        }

        @Override
        public boolean exists(Filter filter) {
            return !events.isEmpty();
        }
    }

    enum FailMode {NONE, BEFORE_EFFECT, AFTER_EFFECT, AFTER_RESUMING_ONE}

    // Behaves as a change-stream model does. A subscription made while stopped is held, a resume starts the model and
    // that one subscription, start(true) starts every held subscription, start(false) none, and a held subscription
    // gets the events published meanwhile once it starts. A start can fail before it takes effect, or after it, as
    // ChangeStreamSubscriptions.start(..) marks the model running before a resume in it throws.
    static final class FakeLiveModel implements CheckpointAwareSubscriptionModel, RepositionableSubscriptions {
        private volatile boolean running = true;
        // isRunning() takes the monitor that publish(..), stop() and a resume hold while they deliver
        volatile boolean isRunningTakesTheMonitor = false;
        volatile boolean isRunningThrows = false;
        volatile FailMode failNextStart = FailMode.NONE;
        // With FailMode.AFTER_RESUMING_ONE, the one subscription the failing start resumes
        volatile @Nullable String resumedBeforeFailing = null;
        // A start that finds this set waits for it before doing anything else, and counts down startEntered
        volatile @Nullable CountDownLatch blockNextStartUntil = null;
        final CountDownLatch startEntered = new CountDownLatch(1);
        // The same for a resume, which counts down resumeEntered
        volatile @Nullable CountDownLatch blockNextResumeUntil = null;
        final CountDownLatch resumeEntered = new CountDownLatch(1);
        final List<Boolean> startCalls = new CopyOnWriteArrayList<>();
        private final Map<String, FakeSubscription> subscriptions = new ConcurrentHashMap<>();

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return TimeBasedCheckpoint.beginningOfTime();
        }

        @Override
        public synchronized Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            FakeSubscription subscription = new FakeSubscription(subscriptionId, action);
            subscription.started = running;
            subscriptions.put(subscriptionId, subscription);
            return subscription;
        }

        @Override
        public synchronized Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            FakeSubscription subscription = new FakeSubscription(subscriptionId, action);
            subscriptions.put(subscriptionId, subscription);
            return subscription;
        }

        synchronized void publish(CloudEvent event) {
            subscriptions.values().forEach(subscription -> subscription.receive(event));
        }

        @Override
        public synchronized void stop() {
            running = false;
            subscriptions.values().forEach(subscription -> subscription.started = false);
        }

        // Not synchronized as a whole, so a start blocked by blockNextStartUntil does not hold up another start
        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            startCalls.add(resumeSubscriptionsAutomatically);
            FailMode failMode = failNextStart;
            failNextStart = FailMode.NONE;
            CountDownLatch block = blockNextStartUntil;
            if (block != null) {
                blockNextStartUntil = null;
                startEntered.countDown();
                awaitWithin(block);
            }
            if (failMode == FailMode.BEFORE_EFFECT) {
                throw new IllegalStateException("start failed before taking effect");
            }
            synchronized (this) {
                running = true;
                if (failMode == FailMode.AFTER_RESUMING_ONE) {
                    subscriptions.get(resumedBeforeFailing).go();
                } else if (resumeSubscriptionsAutomatically) {
                    subscriptions.values().forEach(FakeSubscription::go);
                }
            }
            if (failMode != FailMode.NONE) {
                throw new IllegalStateException("start failed after taking effect");
            }
        }

        @Override
        public boolean isRunning() {
            if (isRunningThrows) {
                throw new IllegalArgumentException("isRunning() failed");
            }
            if (isRunningTakesTheMonitor) {
                synchronized (this) {
                    return running;
                }
            }
            return running;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            FakeSubscription subscription = subscriptions.get(subscriptionId);
            return subscription != null && subscription.started;
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            FakeSubscription subscription = subscriptions.get(subscriptionId);
            return subscription != null && !subscription.started;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            CountDownLatch block = blockNextResumeUntil;
            if (block != null) {
                blockNextResumeUntil = null;
                resumeEntered.countDown();
                awaitWithin(block);
            }
            synchronized (this) {
                FakeSubscription subscription = subscriptions.get(subscriptionId);
                if (subscription == null) {
                    throw new UnknownSubscriptionException(subscriptionId);
                }
                if (subscription.started) {
                    throw new SubscriptionAlreadyRunningException(subscriptionId);
                }
                running = true;
                subscription.go();
                return subscription;
            }
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }

        @Override
        public synchronized void pauseSubscription(String subscriptionId) {
            FakeSubscription subscription = subscriptions.get(subscriptionId);
            if (subscription != null) {
                subscription.started = false;
            }
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            subscriptions.remove(subscriptionId);
        }
    }

    private static final class FakeSubscription implements Subscription {
        private final String id;
        private final Consumer<CloudEvent> action;
        private final List<CloudEvent> held = new ArrayList<>();
        private final CountDownLatch goneLive = new CountDownLatch(1);
        private volatile boolean started = false;

        private FakeSubscription(String id, Consumer<CloudEvent> action) {
            this.id = id;
            this.action = action;
        }

        private void receive(CloudEvent event) {
            if (started) {
                action.accept(event);
            } else {
                held.add(event);
            }
        }

        private void go() {
            if (!started) {
                started = true;
                held.forEach(action);
                held.clear();
                goneLive.countDown();
            }
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            if (started) {
                return true;
            }
            long nanos;
            try {
                nanos = timeout.toNanos();
            } catch (ArithmeticException e) {
                nanos = Long.MAX_VALUE;
            }
            try {
                return goneLive.await(nanos, TimeUnit.NANOSECONDS) && started;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }
}
