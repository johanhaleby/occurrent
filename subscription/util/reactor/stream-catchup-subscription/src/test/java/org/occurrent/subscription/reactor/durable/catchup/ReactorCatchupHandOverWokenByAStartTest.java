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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.RunBoundHistoryLossListener;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.reactor.durable.catchup.ReactorCatchupSubscriptionIdsThrowTest.awaitNoReplayInFlight;

/**
 * A start(true) holds the pause of a replay that finishes inside the wrapped start, so that replay hands over once the
 * start returned, on the thread of the start, and runs the action of its subscription there. Another subscription's
 * takeover, committed while the start was under way, waits for the end of that start. It is decided once the wrapped
 * start returned, even while the action the woken handover runs blocks.
 */
@DisplayName("ReactorCatchupHandOverWokenByAStart")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupHandOverWokenByAStartTest {
    private static final String HELD = "held";
    private static final String LOSING = "losing";
    private static final String LIVE_EVENT = "live-1";
    private static final Duration DEADLINE = Duration.ofSeconds(10);

    @Test
    void a_takeover_that_waited_for_a_start_is_decided_while_the_action_of_a_handover_that_start_woke_still_blocks_on_the_thread_of_the_start() throws InterruptedException {
        // Given a subscription that handed over and whose live start a run that is still open reports lost
        ScriptedReader reader = new ScriptedReader();
        RunReportingModel wrapped = new RunReportingModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<Object> losingCatchupsStarted = new CopyOnWriteArrayList<>();
        catchup.listenForCatchup(LOSING, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                losingCatchupsStarted.add(episode);
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        catchup.subscribe(LOSING, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty())
                .waitUntilStarted().block(DEADLINE);
        awaitNoReplayInFlight(catchup);
        int losingCatchupsBeforeTheLoss = losingCatchupsStarted.size();
        HistoryLossHandling.TakeOver takeOver = report(wrapped, LOSING, wrapped.positionOf(LOSING), new Run());

        // And a paused replay of another subscription, whose action blocks on the live event the wrapped model gives it
        // as its handover subscribes
        CountDownLatch heldActionBlocked = new CountDownLatch(1);
        CountDownLatch releaseHeldAction = new CountDownLatch(1);
        AtomicReference<@Nullable Thread> heldActionThread = new AtomicReference<>();
        Sinks.Empty<Void> reads = reader.blockReads();
        catchup.subscribe(HELD, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.fromRunnable(() -> {
            if (LIVE_EVENT.equals(cloudEvent.getId())) {
                heldActionThread.set(Thread.currentThread());
                heldActionBlocked.countDown();
                awaitInside(releaseHeldAction);
            }
        }));
        catchup.pauseSubscription(HELD);
        wrapped.deliversOnTheNextSubscribeOf(HELD, OccurrentCloudEventExtension.withPosition(
                CloudEventBuilder.v1().withId(LIVE_EVENT).withSource(URI.create("urn:test")).withType("live").build(), reader.head + 1));

        // And a wrapped model that, as it starts, pauses the reporting run and runs what it answered after the pause, so
        // the takeover waits for the start, and lets the held replay finish while the start holds its pause
        wrapped.beforeTheNextStart = () -> {
            wrapped.pauseSubscription(LOSING);
            takeOver.afterPause().run();
            reads.tryEmitEmpty();
        };

        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread start = new Thread(() -> {
            try {
                catchup.start(true);
            } catch (Throwable t) {
                startFailure.set(t);
            }
        }, "start");

        try {
            // When the model is started, resuming every subscription, and the handover the start woke blocks in the action
            start.start();
            if (!heldActionBlocked.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("the action of " + HELD + " never ran on the live event");
            }
            await().atMost(DEADLINE).until(() -> start.getState() == Thread.State.TIMED_WAITING);

            // Then the takeover that waited for the start launched while that action still blocks
            assertAll(
                    () -> assertThat(heldActionThread.get()).as("the thread the action of " + HELD + " runs the live event on").isSameAs(start),
                    () -> assertThat(losingCatchupsStarted).as("catch-ups of " + LOSING + " started once the wrapped start returned, while the action of " + HELD + " blocks")
                            .hasSize(losingCatchupsBeforeTheLoss + 1)
            );
        } finally {
            releaseHeldAction.countDown();
            start.join(DEADLINE.toMillis());
            catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once the action was released").isFalse(),
                () -> assertThat(startFailure.get()).as("failure of the start").isNull(),
                () -> assertThat(wrapped.liveFailure.get()).as("failure of the live event").isNull()
        );
    }

    private static HistoryLossHandling.TakeOver report(RunReportingModel wrapped, String subscriptionId, Checkpoint lostFrom, Run run) {
        wrapped.latestRuns.put(subscriptionId, run);
        HistoryLossHandling handling = requireNonNull(wrapped.runBound).handleHistoryLoss(subscriptionId, lostFrom, run);
        assertThat(handling).as("what the catch-up answers the report of " + subscriptionId).isInstanceOf(HistoryLossHandling.TakeOver.class);
        return (HistoryLossHandling.TakeOver) handling;
    }

    private static void awaitInside(CountDownLatch latch) {
        try {
            if (!latch.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("the action was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class Run implements NativeRun {
        @Override
        public boolean isOpen() {
            return true;
        }
    }

    // Keeps the listener the catch-up adds, so the test reports a loss for a run of its choosing, and gives the action
    // of one subscription an event on the thread of its next subscribe(..)
    private static final class RunReportingModel extends IntrospectableLosingLiveStartModel implements NativeRuns {
        volatile @Nullable RunBoundHistoryLossListener runBound;
        // The run each subscription was last opened in, which a start that resumes it replaces
        final Map<String, NativeRun> latestRuns = new ConcurrentHashMap<>();
        // Run once, on the thread of the next start(..), before it resumes what it holds paused
        volatile Runnable beforeTheNextStart = () -> {
        };
        final AtomicReference<@Nullable Throwable> liveFailure = new AtomicReference<>();
        private final AtomicReference<@Nullable String> deliversTo = new AtomicReference<>();
        private volatile @Nullable CloudEvent delivered;

        void deliversOnTheNextSubscribeOf(String subscriptionId, CloudEvent event) {
            delivered = event;
            deliversTo.set(subscriptionId);
        }

        @Override
        public @Nullable NativeRun latestRun(String subscriptionId) {
            return latestRuns.get(subscriptionId);
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
            super.addHistoryLossListener(listener);
            if (listener instanceof RunBoundHistoryLossListener runBoundListener) {
                runBound = runBoundListener;
            }
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            Subscription subscription = super.subscribe(subscriptionId, filter, startAt, action);
            if (deliversTo.compareAndSet(subscriptionId, null)) {
                action.apply(requireNonNull(delivered)).subscribe(null, liveFailure::set);
            }
            return subscription;
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            Runnable before = beforeTheNextStart;
            beforeTheNextStart = () -> {
            };
            before.run();
            List<String> pausedBeforeTheStart = latestRuns.keySet().stream().filter(this::isPaused).toList();
            super.start(resumeSubscriptionsAutomatically);
            pausedBeforeTheStart.stream().filter(this::isRunning).forEach(id -> latestRuns.put(id, new Run()));
        }
    }
}
