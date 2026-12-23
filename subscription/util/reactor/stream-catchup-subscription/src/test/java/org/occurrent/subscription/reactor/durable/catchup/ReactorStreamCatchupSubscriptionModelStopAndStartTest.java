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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.Awaitility;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.core.publisher.Sinks;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A subscription whose replay {@code stop()} interrupted, or that was made while the model was stopped, is paused
 * until {@code start(true)} or {@code resumeSubscription(id)} runs its replay again from where it started.
 * {@code start(false)} keeps it paused.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorStreamCatchupSubscriptionModelStopAndStartTest {

    private static final String SUBSCRIPTION_ID = "sub";

    @Test
    void start_false_keeps_a_replay_that_was_running_at_stop_paused_until_it_is_resumed() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        Subscription subscription = subscribe(catchup, delivered);

        catchup.stop();
        catchup.start(false);
        reader.release();

        assertThat(delivered).as("events delivered after start(false) without resumeSubscription").isEmpty();
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("isPaused(sub) after stop then start(false)").isTrue();
        assertThat(catchup.isRunning(SUBSCRIPTION_ID)).as("isRunning(sub) after stop then start(false)").isFalse();
        assertThat(wrapped.subscribeCalls).isEmpty();

        catchup.resumeSubscription(SUBSCRIPTION_ID);

        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID);
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isFalse();
    }

    @Test
    void start_false_keeps_a_subscription_made_while_the_model_was_stopped_paused_until_it_is_resumed() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        catchup.stop();
        Subscription subscription = subscribe(catchup, delivered);

        catchup.start(false);

        assertThat(delivered).isEmpty();
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isTrue();
        assertThat(outcomeOf(subscription)).isEqualTo("waiting");

        catchup.resumeSubscription(SUBSCRIPTION_ID);

        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID);
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
    }

    @Test
    void start_true_runs_a_replay_that_stop_interrupted_again_from_where_it_started_and_undoes_a_pause() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        Subscription subscription = subscribe(catchup, delivered);
        catchup.pauseSubscription(SUBSCRIPTION_ID);

        catchup.stop();
        catchup.start(true);
        reader.release();

        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID);
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isFalse();
        assertThat(catchup.isRunning(SUBSCRIPTION_ID)).isTrue();
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
    }

    @Test
    void resuming_a_paused_replay_while_the_model_is_stopped_starts_the_model_without_resuming_the_others() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        List<String> deliveredToOther = new CopyOnWriteArrayList<>();
        catchup.stop();
        subscribe(catchup, delivered);
        catchup.subscribe("other", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> deliveredToOther.add(cloudEvent.getId())));

        catchup.resumeSubscription(SUBSCRIPTION_ID);

        assertThat(wrapped.startCalls).containsExactly(false);
        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(deliveredToOther).isEmpty();
        assertThat(catchup.isPaused("other")).isTrue();
    }

    @Test
    void pausing_a_replay_that_stop_interrupted_throws_since_it_is_already_paused() {
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(new WrappedModel(), new GatedReader());
        subscribe(catchup, new CopyOnWriteArrayList<>());
        catchup.stop();
        catchup.start(false);

        assertThatThrownBy(() -> catchup.pauseSubscription(SUBSCRIPTION_ID))
                .isExactlyInstanceOf(SubscriptionNotRunningException.class);
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isTrue();
    }

    @Test
    void a_cancelled_replay_that_stop_interrupted_is_not_run_again() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        Subscription subscription = subscribe(catchup, delivered);
        catchup.stop();

        catchup.cancelSubscription(SUBSCRIPTION_ID);
        catchup.start(true);
        reader.release();

        assertThat(delivered).isEmpty();
        assertThat(wrapped.subscribeCalls).isEmpty();
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isFalse();
        assertThat(outcomeOf(subscription)).isEqualTo("error");
        assertThatThrownBy(() -> catchup.resumeSubscription(SUBSCRIPTION_ID)).isExactlyInstanceOf(UnknownSubscriptionException.class);
    }

    // The history read ends before the reconciliation read, so a stop from the listener comes after every replayed
    // event was delivered and before the handover.
    @Test
    void a_stop_after_the_history_is_read_keeps_the_subscription_paused_through_start_false() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        AtomicReference<Boolean> stopOnHistoryRead = new AtomicReference<>(true);
        catchup.listenForCatchup(SUBSCRIPTION_ID, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
                if (stopOnHistoryRead.getAndSet(false)) {
                    catchup.stop();
                }
            }
        });
        List<String> delivered = new CopyOnWriteArrayList<>();

        Subscription subscription = subscribe(catchup, delivered);
        catchup.start(false);

        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(wrapped.subscribeCalls).isEmpty();
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isTrue();
        assertThat(outcomeOf(subscription)).isEqualTo("waiting");

        catchup.resumeSubscription(SUBSCRIPTION_ID);

        // Run again from where it started, so the replayed events are delivered a second time
        assertThat(delivered).containsExactly("e1", "e2", "e3", "e1", "e2", "e3");
        assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID);
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
    }

    // The wrapped model's subscribe(..) runs while the handover holds the subscription's lock, and it returns only once
    // a stop on another thread is waiting for that lock. The handover went first, so the wrapped model owns the
    // subscription.
    @Test
    void a_stop_that_waits_for_the_handover_leaves_the_subscription_to_the_wrapped_model() throws InterruptedException {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        Thread stopping = new Thread(catchup::stop);
        wrapped.whileSubscribing = () -> {
            stopping.start();
            awaitBlocked(stopping);
        };
        Subscription subscription = subscribe(catchup, delivered);

        reader.release();
        stopping.join(5_000);
        catchup.start(false);

        assertThat(stopping.isAlive()).isFalse();
        assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID);
        assertThat(wrapped.stopCalls).hasSize(1);
        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(catchup.isCatchingUp(SUBSCRIPTION_ID)).isFalse();
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("answered by the wrapped model, which stop() paused").isTrue();
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
    }

    @Test
    void a_resume_whose_start_of_the_model_throws_keeps_the_model_stopped_so_the_next_resume_starts_it_before_the_replay() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        catchup.stop();
        Subscription subscription = subscribe(catchup, delivered);
        wrapped.failNextStart = true;

        assertThatThrownBy(() -> catchup.resumeSubscription(SUBSCRIPTION_ID)).hasMessage(WrappedModel.START_FAILED);
        assertThat(delivered).isEmpty();
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isTrue();

        catchup.resumeSubscription(SUBSCRIPTION_ID);

        assertThat(wrapped.subscribedWhileStopped).as("handovers to a wrapped model that was not started").isEmpty();
        assertThat(wrapped.startCalls).as("starts of the wrapped model that went through").containsExactly(false);
        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID);
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
    }

    @Test
    void resuming_a_handed_over_subscription_while_the_model_is_stopped_starts_the_model_so_a_subscription_made_then_runs() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        subscribe(catchup, "a", delivered);
        catchup.stop();

        catchup.resumeSubscription("a");
        subscribe(catchup, "b", delivered);

        assertThat(delivered).as("delivered once a was resumed and b subscribed").containsExactly("a:e1", "a:e2", "a:e3", "b:e1", "b:e2", "b:e3");
        assertThat(wrapped.startCalls).containsExactly(false);
        assertThat(wrapped.subscribeCalls).containsExactly("a", "b");
        assertThat(catchup.isPaused("a")).isFalse();
        assertThat(catchup.isPaused("b")).isFalse();
    }

    // The stop comes before the replay reads anything, so the replay delivers nothing and goes straight to the
    // handover on another thread, which it reaches only once the start(false) has run on this thread.
    @Test
    void a_replay_that_stop_cut_short_does_not_hand_over_when_start_false_runs_before_it_reaches_the_handover() throws InterruptedException {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> replaying = replayOnAnotherThread(wrapped, catchup::stop, () -> catchup.start(false));

        Subscription subscription = subscribe(catchup, delivered);
        replaying.get().join(5_000);

        assertThat(wrapped.subscribeCalls).as("handovers after stop and start(false)").isEmpty();
        assertThat(replaying.get().isAlive()).isFalse();
        assertThat(delivered).isEmpty();
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isTrue();
        assertThat(outcomeOf(subscription)).isEqualTo("waiting");

        catchup.resumeSubscription(SUBSCRIPTION_ID);

        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID);
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
    }

    // As above, but start(true) runs the replay again on this thread, and that run hands over
    @Test
    void a_replay_that_stop_cut_short_leaves_the_handover_to_the_replay_that_start_true_runs_before_it_reaches_the_handover() throws InterruptedException {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> replaying = replayOnAnotherThread(wrapped, catchup::stop, () -> catchup.start(true));

        Subscription subscription = subscribe(catchup, delivered);
        replaying.get().join(5_000);

        assertThat(wrapped.subscribeCalls).as("handovers after stop and start(true)").containsExactly(SUBSCRIPTION_ID);
        assertThat(replaying.get().isAlive()).isFalse();
        assertThat(delivered).containsExactly("e1", "e2", "e3");
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isFalse();
        assertThat(outcomeOf(subscription)).isEqualTo("complete");
    }

    @Test
    void start_true_while_a_replay_paused_during_its_run_hands_over_leaves_the_subscription_running() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        subscribe(catchup, delivered);
        catchup.pauseSubscription(SUBSCRIPTION_ID);
        // The replay reads inside the wrapped model's start(true), once that start has resumed what it holds, and keeps
        // its first event until the start clears the pause
        wrapped.afterStart = reader::release;

        catchup.start(true);

        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("isPaused(sub) after start(true)").isFalse();
        assertThat(catchup.isRunning(SUBSCRIPTION_ID)).as("isRunning(sub) after start(true)").isTrue();
        // The start wakes the replay, which goes on and hands over on boundedElastic
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID));
        assertThat(delivered).containsExactly("e1", "e2", "e3");
    }

    // A subscription made while the model is stopped is paused, so isRunning() must not answer true before a
    // subscription made then would run
    @Test
    void a_subscription_made_while_the_wrapped_model_starts_is_paused_only_when_isRunning_answered_false() throws InterruptedException {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        catchup.stop();
        CountDownLatch starting = new CountDownLatch(1);
        CountDownLatch finishStart = new CountDownLatch(1);
        wrapped.afterStart = () -> {
            starting.countDown();
            await(finishStart);
        };
        Thread starter = new Thread(() -> catchup.start(false));
        starter.start();
        await(starting);

        boolean runningWhileStarting = catchup.isRunning();
        subscribe(catchup, new CopyOnWriteArrayList<>());
        finishStart.countDown();
        starter.join(5_000);

        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("isPaused(sub), made when isRunning() answered " + runningWhileStarting).isEqualTo(!runningWhileStarting);
        assertThat(starter.isAlive()).isFalse();
        assertThat(runningWhileStarting).as("isRunning() while the wrapped model's start(false) runs").isFalse();
        assertThat(catchup.isRunning()).isTrue();
    }

    @Test
    void a_start_that_throws_once_the_wrapped_model_runs_leaves_isRunning_true_and_a_new_subscription_running() {
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        reader.release();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        catchup.stop();
        wrapped.afterRunningInStart = () -> {
            wrapped.afterRunningInStart = () -> {
            };
            throw new IllegalStateException(WrappedModel.START_FAILED);
        };

        assertThatThrownBy(() -> catchup.start(true)).hasMessage(WrappedModel.START_FAILED);

        assertThat(catchup.isRunning()).as("isRunning() after a start(true) that threw once the wrapped model ran").isTrue();
        subscribe(catchup, delivered);
        assertThat(catchup.isPaused(SUBSCRIPTION_ID)).isFalse();
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(wrapped.subscribeCalls).containsExactly(SUBSCRIPTION_ID));
        assertThat(wrapped.subscribedWhileStopped).isEmpty();
        assertThat(delivered).containsExactly("e1", "e2", "e3");
    }

    @Test
    void a_start_whose_wrapped_model_throws_once_it_runs_relaunches_a_replay_stop_cut_short_and_keeps_one_paused_before_the_start_parked_until_a_resume() {
        verifiesAStartThatThrowsOnceTheWrappedModelRuns(new IllegalStateException(WrappedModel.START_FAILED));
    }

    @Test
    void a_start_whose_wrapped_model_throws_a_checked_exception_once_it_runs_throws_that_exception_and_treats_the_replays_as_for_an_unchecked_one() {
        verifiesAStartThatThrowsOnceTheWrappedModelRuns(new IOException(WrappedModel.START_FAILED));
    }

    private static void verifiesAStartThatThrowsOnceTheWrappedModelRuns(Throwable failure) {
        // Given two replays that stop cut short, one of them paused before the stop
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> delivered = new CopyOnWriteArrayList<>();
        subscribe(catchup, "paused", delivered);
        subscribe(catchup, "running", delivered);
        catchup.pauseSubscription("paused");
        catchup.stop();
        reader.release();
        // And a wrapped start that throws once the wrapped model runs
        wrapped.afterRunningInStart = () -> {
            wrapped.afterRunningInStart = () -> {
            };
            ReactorStreamCatchupSubscriptionModelStopAndStartTest.<RuntimeException>throwSneakily(failure);
        };

        // When the model is started, resuming every subscription
        Throwable start = catchThrowable(() -> catchup.start(true));

        // Then the start throws what the wrapped start threw, the replay that was not paused runs again and hands over,
        // and the paused one stays parked with nothing handed to the wrapped model
        assertThat(start).as("what the start throws").isSameAs(failure);
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(wrapped.subscribeCalls).as("handovers after the start").contains("running"));
        assertThat(catchup.isRunning()).as("isRunning() after the start").isTrue();
        assertThat(catchup.isRunning("running")).as("isRunning(running) after the start").isTrue();
        assertThat(catchup.isPaused("paused")).as("isPaused(paused) after the start").isTrue();
        assertThat(wrapped.subscribeCalls).as("handovers after the start").containsExactly("running");
        assertThat(delivered).as("events the actions received after the start").containsExactly("running:e1", "running:e2", "running:e3");

        // And a resume runs the paused replay
        catchup.resumeSubscription("paused");
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(wrapped.subscribeCalls).as("handovers after the resume").containsExactlyInAnyOrder("running", "paused"));
        assertThat(catchup.isPaused("paused")).as("isPaused(paused) after the resume").isFalse();
        assertThat(delivered).as("events the actions received after the resume").containsExactly("running:e1", "running:e2", "running:e3", "paused:e1", "paused:e2", "paused:e3");
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void throwSneakily(Throwable failure) throws T {
        throw (T) failure;
    }

    /**
     * Whatever sequence of calls ran before the replay hands over, the subscription is paused exactly when a pause or
     * a stop came after the last {@code start(true)} or resume. It is running exactly when neither did and the model
     * is started. Its replay delivers only when it was not cancelled and no stop came after the last
     * {@code start(true)} or resume, and a replay run again reads from where the subscription started, so nothing is
     * skipped.
     */
    @Test
    void every_sequence_of_life_cycle_calls_pauses_and_runs_the_replay_as_the_contract_says() {
        List<List<Call>> sequences = new ArrayList<>();
        sequences.add(List.of());
        for (int length = 1; length <= 4; length++) {
            List<List<Call>> longer = new ArrayList<>();
            for (List<Call> shorter : sequences) {
                if (shorter.size() == length - 1 && !shorter.contains(Call.CANCEL)) {
                    for (Call call : Call.values()) {
                        List<Call> sequence = new ArrayList<>(shorter);
                        sequence.add(call);
                        longer.add(sequence);
                    }
                }
            }
            sequences.addAll(longer);
        }

        int checked = 0;
        for (boolean subscribedWhileStopped : new boolean[]{false, true}) {
            for (List<Call> sequence : sequences) {
                check(subscribedWhileStopped, sequence);
                checked++;
            }
        }
        assertThat(checked).isEqualTo(2 * (1 + 7 + 6 * 7 + 36 * 7 + 216 * 7));
    }

    private static void check(boolean subscribedWhileStopped, List<Call> sequence) {
        String description = (subscribedWhileStopped ? "stop, subscribe" : "subscribe") + ", " + sequence;
        WrappedModel wrapped = new WrappedModel();
        GatedReader reader = new GatedReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        Expected expected = new Expected();
        if (subscribedWhileStopped) {
            catchup.stop();
            expected.stop();
        }
        List<String> delivered = new CopyOnWriteArrayList<>();
        Subscription subscription = subscribe(catchup, delivered);

        for (Call call : sequence) {
            switch (call) {
                case PAUSE -> {
                    if (expected.parked || expected.pausePending) {
                        assertThatThrownBy(() -> catchup.pauseSubscription(SUBSCRIPTION_ID)).as(description).isExactlyInstanceOf(SubscriptionNotRunningException.class);
                    } else {
                        catchup.pauseSubscription(SUBSCRIPTION_ID);
                        expected.pausePending = true;
                    }
                }
                case RESUME -> {
                    if (expected.parked || expected.pausePending) {
                        catchup.resumeSubscription(SUBSCRIPTION_ID);
                        expected.resume();
                    } else {
                        assertThatThrownBy(() -> catchup.resumeSubscription(SUBSCRIPTION_ID)).as(description).isExactlyInstanceOf(SubscriptionAlreadyRunningException.class);
                    }
                }
                case RESUME_WHOSE_START_THROWS -> {
                    wrapped.failNextStart = true;
                    if (expected.stopped) {
                        assertThatThrownBy(() -> catchup.resumeSubscription(SUBSCRIPTION_ID)).as(description).hasMessage(WrappedModel.START_FAILED);
                    } else if (expected.parked || expected.pausePending) {
                        catchup.resumeSubscription(SUBSCRIPTION_ID);
                        expected.resume();
                    } else {
                        assertThatThrownBy(() -> catchup.resumeSubscription(SUBSCRIPTION_ID)).as(description).isExactlyInstanceOf(SubscriptionAlreadyRunningException.class);
                    }
                    wrapped.failNextStart = false;
                }
                case STOP -> {
                    catchup.stop();
                    expected.stop();
                }
                case START_RESUMING -> {
                    catchup.start(true);
                    expected.startResuming();
                }
                case START_WITHOUT_RESUMING -> {
                    catchup.start(false);
                    expected.stopped = false;
                }
                case CANCEL -> {
                    catchup.cancelSubscription(SUBSCRIPTION_ID);
                    expected.cancelled = true;
                }
            }
            assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("isPaused after " + description + ", at " + call).isEqualTo(expected.paused());
            assertThat(catchup.isRunning(SUBSCRIPTION_ID)).as("isRunning after " + description + ", at " + call).isEqualTo(expected.running());
        }

        reader.release();

        if (expected.cancelled || expected.parked) {
            assertThat(delivered).as("delivered after " + description).isEmpty();
            assertThat(wrapped.subscribeCalls).as("handovers after " + description).isEmpty();
            assertThat(outcomeOf(subscription)).as("started signal after " + description).isEqualTo(expected.cancelled ? "error" : "waiting");
        } else {
            if (expected.pausePending) {
                assertThat(delivered).as("delivered while paused after " + description).isEmpty();
                assertThat(wrapped.subscribeCalls).as("handovers while paused after " + description).isEmpty();
                assertThat(outcomeOf(subscription)).as("started signal while paused after " + description).isEqualTo("waiting");
                catchup.resumeSubscription(SUBSCRIPTION_ID);
                // The resume wakes the replay on boundedElastic
                subscription.waitUntilStarted().block(Duration.ofSeconds(10));
            }
            assertThat(delivered).as("delivered after " + description).containsExactly("e1", "e2", "e3");
            assertThat(wrapped.subscribeCalls).as("handovers after " + description).containsExactly(SUBSCRIPTION_ID);
            assertThat(wrapped.subscribedWhileStopped).as("handovers to a stopped wrapped model after " + description).isEmpty();
            assertThat(outcomeOf(subscription)).as("started signal after " + description).isEqualTo("complete");
            assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("isPaused once handed over after " + description).isFalse();
        }
    }

    private enum Call {
        PAUSE, RESUME, RESUME_WHOSE_START_THROWS, STOP, START_RESUMING, START_WITHOUT_RESUMING, CANCEL
    }

    // What the life-cycle contract says about one subscription whose replay has not handed over
    private static final class Expected {
        boolean stopped = false;
        // Waiting for start(true) or a resume to run its replay
        boolean parked = false;
        // Paused during the replay, which calls the action for no event until resumed
        boolean pausePending = false;
        boolean cancelled = false;

        void stop() {
            stopped = true;
            parked = true;
        }

        void startResuming() {
            stopped = false;
            parked = false;
            pausePending = false;
        }

        // Resuming while stopped starts the model first, without resuming anything else
        void resume() {
            stopped = false;
            parked = false;
            pausePending = false;
        }

        boolean paused() {
            return !cancelled && (parked || pausePending);
        }

        boolean running() {
            return !cancelled && !stopped && !parked && !pausePending;
        }
    }

    private static Subscription subscribe(ReactorStreamCatchupSubscriptionModel catchup, List<String> delivered) {
        return catchup.subscribe(SUBSCRIPTION_ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> delivered.add(cloudEvent.getId())));
    }

    private static void subscribe(ReactorStreamCatchupSubscriptionModel catchup, String subscriptionId, List<String> delivered) {
        catchup.subscribe(subscriptionId, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> delivered.add(subscriptionId + ":" + cloudEvent.getId())));
    }

    // The next subscribe runs beforeTheReplay and then whileTheReplayWaits on the subscribing thread as its replay reads
    // the checkpoint, then hands the checkpoint to the returned thread, which runs the rest of that replay up to the
    // handover. The subscribe returns once that thread has.
    private static AtomicReference<Thread> replayOnAnotherThread(WrappedModel wrapped, Runnable beforeTheReplay, Runnable whileTheReplayWaits) {
        AtomicReference<Thread> replaying = new AtomicReference<>();
        wrapped.nextCheckpoint = sink -> {
            beforeTheReplay.run();
            whileTheReplayWaits.run();
            Thread thread = new Thread(() -> sink.success(WrappedModel.TOKEN));
            thread.setDaemon(true);
            replaying.set(thread);
            thread.start();
            try {
                thread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        return replaying;
    }

    // Every step here runs on the calling thread, so the outcome is known once the call that causes it returns
    private static String outcomeOf(Subscription subscription) {
        AtomicReference<String> outcome = new AtomicReference<>("waiting");
        subscription.waitUntilStarted().subscribe(unused -> {
        }, error -> outcome.set("error"), () -> outcome.set("complete"));
        return outcome.get();
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("the latch was not counted down within 5 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void awaitBlocked(Thread thread) {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (thread.getState() != Thread.State.BLOCKED) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the thread never waited for the lock, its state is " + thread.getState());
            }
            Thread.onSpinWait();
        }
    }

    // Three events at positions 1 to 3. Every read waits until release(), and a read started after that returns at once.
    private static final class GatedReader implements UnscopedPositionOrderedReader {
        private final Sinks.Empty<Void> released = Sinks.empty();

        void release() {
            released.tryEmitEmpty();
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            long from = range.afterPosition().orElse(0L) + 1;
            long to = Math.min(range.upToPosition().orElse(3L), 3L);
            return released.asMono().thenMany(Flux.fromStream(LongStream.rangeClosed(from, to).boxed()
                    .map(position -> CloudEventBuilder.v1()
                            .withId("e" + position)
                            .withSource(URI.create("urn:test"))
                            .withType("type")
                            .build())));
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.just(3L);
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    // A named subscription model with a resolvable checkpoint. stop() pauses what it runs and start(true) resumes it, as
    // the life-cycle contract says.
    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        static final String START_FAILED = "the wrapped model failed to start";
        static final Checkpoint TOKEN = new StringBasedCheckpoint("token");
        final List<String> subscribeCalls = new CopyOnWriteArrayList<>();
        // Subscribed while this model was stopped
        final List<String> subscribedWhileStopped = new CopyOnWriteArrayList<>();
        // Successful starts only
        final List<Boolean> startCalls = new CopyOnWriteArrayList<>();
        final List<String> stopCalls = new CopyOnWriteArrayList<>();
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        volatile boolean running = true;
        // The next start(..) throws before it starts anything
        volatile boolean failNextStart = false;
        // Run by start(..) once this model runs, and once it has resumed what it holds
        volatile Runnable afterRunningInStart = () -> {
        };
        volatile Runnable afterStart = () -> {
        };
        // Completes the next checkpoint asked for, instead of answering at once
        volatile @Nullable Consumer<MonoSink<Checkpoint>> nextCheckpoint = null;
        volatile Runnable whileSubscribing = () -> {
        };

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            Consumer<MonoSink<Checkpoint>> completion = nextCheckpoint;
            nextCheckpoint = null;
            return completion == null ? Mono.just(TOKEN) : Mono.create(completion);
        }

        @Override
        // The position never moves, so it is the one at the call
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return Mono.just(TOKEN);
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            whileSubscribing.run();
            subscribeCalls.add(subscriptionId);
            if (!running) {
                subscribedWhileStopped.add(subscriptionId);
            }
            return handle(subscriptionId);
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            subscribeCalls.remove(subscriptionId);
            paused.remove(subscriptionId);
            return Mono.empty();
        }

        @Override
        public void stop() {
            stopCalls.add("stop");
            running = false;
            paused.addAll(subscribeCalls);
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            if (failNextStart) {
                failNextStart = false;
                throw new IllegalStateException(START_FAILED);
            }
            running = true;
            afterRunningInStart.run();
            if (resumeSubscriptionsAutomatically) {
                paused.clear();
            }
            startCalls.add(resumeSubscriptionsAutomatically);
            afterStart.run();
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return subscribeCalls.contains(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            if (!subscribeCalls.contains(subscriptionId)) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            paused.remove(subscriptionId);
            return handle(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            if (!subscribeCalls.contains(subscriptionId)) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            paused.add(subscriptionId);
        }

        private static Subscription handle(String subscriptionId) {
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public Mono<Void> waitUntilStarted() {
                    return Mono.empty();
                }
            };
        }
    }
}
