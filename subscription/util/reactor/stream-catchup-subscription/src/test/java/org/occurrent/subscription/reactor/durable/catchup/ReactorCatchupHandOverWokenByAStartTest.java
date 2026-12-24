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
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.RunBoundHistoryLossListener;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A start(true) holds the pause of a replay that finishes inside the wrapped start, so that replay waits to hand over.
 * The start, or a pause of that held pause, wakes it, and it hands over on boundedElastic, so the call that woke it
 * neither runs nor waits for its live subscribe or its action. Another subscription's takeover, committed while the
 * start was under way, is decided once the wrapped start returned and launched on boundedElastic once the start let
 * go of the pauses it held, so the takeover's replay runs off the thread of the start. Neither of them holds up the
 * other, and a woken handover that runs only after shutdown() hands over nothing.
 */
@DisplayName("ReactorCatchupHandOverWokenByAStart")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupHandOverWokenByAStartTest {
    private static final String HELD = "held";
    private static final String LOSING = "losing";
    private static final String PARKED = "parked";
    // A ConcurrentHashMap of these ids iterates LOSING before QUEUED, so a start that replays LOSING on its own thread
    // launches QUEUED only once that replay returns
    private static final String QUEUED = "queued-2";
    private static final String UNRELATED = "unrelated";
    // A start decides the proposals in the order of a map of ids, which holds these two in this order
    private static final String FIRST = "a";
    private static final String SECOND = "b";
    private static final String LIVE_EVENT = "live-1";
    private static final String START_FAILED = "the wrapped model failed to start";
    private static final String HOOK = ReactorCatchupHandOverWokenByAStartTest.class.getName();
    private static final Duration DEADLINE = Duration.ofSeconds(10);
    // Shorter than DEADLINE, since a retried launch runs on the thread that retries it
    private static final Duration RETRY_DEADLINE = Duration.ofSeconds(3);
    // Longer than DEADLINE, so a callback that blocks still blocks when an assertion that waited for DEADLINE fails
    private static final Duration BLOCKED_DEADLINE = DEADLINE.multipliedBy(3);

    @Test
    void a_takeover_that_waited_for_a_start_is_launched_while_the_action_of_a_handover_that_start_woke_blocks_on_bounded_elastic() throws InterruptedException {
        // Given a subscription whose live start a run that is still open reports lost, and a paused replay of another
        // subscription whose action blocks on the live event the wrapped model gives it as its handover subscribes
        BlockingAction heldAction = new BlockingAction(cloudEvent -> LIVE_EVENT.equals(cloudEvent.getId()));
        heldAction.armed = true;
        TwoSubscriptions given = new TwoSubscriptions(cloudEvent -> Mono.empty(), heldAction);

        Thread start = new Thread(() -> run(() -> given.catchup.start(true), given.startFailure), "start");
        try {
            // When the model is started, resuming every subscription, and the handover the start woke blocks in the action
            start.start();
            awaitLatch(heldAction.blocked, "the action of " + HELD + " never ran on the live event");

            // Then the takeover that waited for the start launched while that action still blocks off the thread of the start
            assertAll(
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(given.losingCatchupsStarted)
                            .as("catch-ups of " + LOSING + " started once the wrapped start returned, while the action of " + HELD + " blocks")
                            .hasSize(given.losingCatchupsBeforeTheLoss + 1)),
                    () -> assertThat(requireNonNull(heldAction.thread.get()).getName()).as("the thread the action of " + HELD + " runs the live event on")
                            .startsWith("boundedElastic"),
                    () -> assertThat(heldAction.returned).as("the action of " + HELD + " returned").isFalse()
            );
        } finally {
            heldAction.release.countDown();
            start.join(BLOCKED_DEADLINE.toMillis());
            given.catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once the action was released").isFalse(),
                () -> assertThat(given.startFailure.get()).as("failure of the start").isNull(),
                () -> assertThat(given.wrapped.liveFailure.get()).as("failure of the live event").isNull()
        );
    }

    @Test
    void a_handover_a_start_woke_attaches_to_live_delivery_while_a_takeover_the_start_launched_blocks_in_its_reader_off_the_thread_of_the_start() throws InterruptedException {
        // Given a subscription whose live start a run that is still open reports lost, and whose takeover replay blocks
        // in its read, and a paused replay of another subscription that gets a live event as its handover subscribes
        BlockingAction heldAction = new BlockingAction(cloudEvent -> false);
        TwoSubscriptions given = new TwoSubscriptions(cloudEvent -> Mono.empty(), heldAction);
        CountDownLatch takeoverReadBlocked = new CountDownLatch(1);
        CountDownLatch releaseTakeoverRead = new CountDownLatch(1);
        AtomicReference<@Nullable Thread> takeoverReadThread = new AtomicReference<>();
        given.blocksTheTakeoverRead(() -> {
            takeoverReadThread.set(Thread.currentThread());
            takeoverReadBlocked.countDown();
            awaitInside(releaseTakeoverRead, "the read of the takeover was never released");
        }, () -> {
        });

        Thread start = new Thread(() -> run(() -> given.catchup.start(true), given.startFailure), "start");
        try {
            // When the model is started, resuming every subscription, and the takeover it launched blocks in its read
            start.start();
            awaitLatch(takeoverReadBlocked, "the takeover of " + LOSING + " never read");

            // Then the handover the start woke gets the live event while that read still blocks, off the thread of the start
            assertAll(
                    () -> assertThat(takeoverReadThread.get()).as("the thread the takeover of " + LOSING + " reads on").isNotNull().isNotSameAs(start),
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(heldAction.received)
                            .as("events the action of " + HELD + " got while the takeover of " + LOSING + " blocks in its read").contains(LIVE_EVENT))
            );
        } finally {
            releaseTakeoverRead.countDown();
            start.join(BLOCKED_DEADLINE.toMillis());
            given.catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once the read was released").isFalse(),
                () -> assertThat(given.startFailure.get()).as("failure of the start").isNull(),
                () -> assertThat(given.wrapped.liveFailure.get()).as("failure of the live event").isNull()
        );
    }

    @Test
    void a_start_that_threw_lets_go_of_the_pause_it_held_while_a_takeover_it_launched_blocks_in_its_reader() throws InterruptedException {
        // Given a subscription whose live start a run that is still open reports lost, and whose takeover replay blocks
        // in its read, and a paused replay of another subscription that finishes while the start holds its pause
        TwoSubscriptions given = new TwoSubscriptions(cloudEvent -> Mono.empty(), new BlockingAction(cloudEvent -> false));
        CountDownLatch takeoverReadBlocked = new CountDownLatch(1);
        CountDownLatch releaseTakeoverRead = new CountDownLatch(1);
        AtomicBoolean pausedWhileTheStartHeldIt = new AtomicBoolean(true);
        // And a wrapped start that throws, so the start clears none of the pauses it held
        given.blocksTheTakeoverRead(() -> {
            takeoverReadBlocked.countDown();
            awaitInside(releaseTakeoverRead, "the read of the takeover was never released");
        }, () -> {
            pausedWhileTheStartHeldIt.set(given.catchup.isPaused(HELD));
            throw new IllegalStateException(START_FAILED);
        });

        Thread start = new Thread(() -> run(() -> given.catchup.start(true), given.startFailure), "start");
        try {
            // When the model is started, resuming every subscription, and the takeover it launched blocks in its read
            start.start();
            awaitLatch(takeoverReadBlocked, "the takeover of " + LOSING + " never read");

            // Then the pause the start held is let go while that read still blocks
            assertAll(
                    () -> assertThat(pausedWhileTheStartHeldIt.get()).as("isPaused(" + HELD + ") while the start held the pause").isFalse(),
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(given.catchup.isPaused(HELD))
                            .as("isPaused(" + HELD + ") while the takeover of " + LOSING + " blocks in its read").isTrue())
            );
        } finally {
            releaseTakeoverRead.countDown();
            start.join(BLOCKED_DEADLINE.toMillis());
            given.catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once the read was released").isFalse(),
                () -> assertThat(given.startFailure.get()).as("failure of the start").hasMessage(START_FAILED)
        );
    }

    @Test
    void a_pause_of_a_held_pause_returns_while_the_start_runs_and_the_handover_it_woke_subscribes_on_bounded_elastic_once_the_start_ended() throws InterruptedException {
        // Given a paused replay that finishes inside a wrapped start that waits, so the start holds its pause
        OneSubscription given = new OneSubscription();
        CountDownLatch startInside = new CountDownLatch(1);
        CountDownLatch releaseStart = new CountDownLatch(1);
        given.wrapped.beforeTheNextStart = () -> {
            given.reads.tryEmitEmpty();
            startInside.countDown();
            awaitInside(releaseStart, "the start was never released");
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread start = new Thread(() -> run(() -> given.catchup.start(true), startFailure), "start");

        // And a wrapped subscribe that blocks
        CountDownLatch subscribeBlocked = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        AtomicReference<@Nullable Thread> subscribeThread = new AtomicReference<>();
        AtomicBoolean subscribeReturned = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> pauseFailure = new AtomicReference<>();
        Thread pause = new Thread(() -> run(() -> given.catchup.pauseSubscription(HELD), pauseFailure), "pause");
        try {
            start.start();
            awaitLatch(startInside, "the start never reached the wrapped start");
            given.wrapped.beforeTheNextSubscribe = () -> {
                subscribeThread.set(Thread.currentThread());
                subscribeBlocked.countDown();
                awaitInside(releaseSubscribe, "the wrapped subscribe was never released");
                subscribeReturned.set(true);
            };

            // When the caller pauses the subscription again while the start holds its pause
            pause.start();
            pause.join(DEADLINE.toMillis());

            // Then the pause returns while the start still runs, and the handover it woke waits for the start to end
            boolean pauseRunningWhileTheStartRuns = pause.isAlive();
            boolean subscribedWhileTheStartRuns = subscribeBlocked.getCount() == 0;

            // And once the start ended the handover blocks in the wrapped subscribe on boundedElastic
            releaseStart.countDown();
            awaitLatch(subscribeBlocked, "the handover of " + HELD + " never subscribed");
            start.join(DEADLINE.toMillis());
            assertAll(
                    () -> assertThat(pauseRunningWhileTheStartRuns).as("pauseSubscription(" + HELD + ") still running while the start runs").isFalse(),
                    () -> assertThat(subscribedWhileTheStartRuns).as("whether the handover of " + HELD + " subscribed while the start runs").isFalse(),
                    () -> assertThat(start.isAlive()).as("start still running while the wrapped subscribe of the handover blocks").isFalse(),
                    () -> assertThat(requireNonNull(subscribeThread.get()).getName()).as("the thread the handover of " + HELD + " subscribes on")
                            .startsWith("boundedElastic"),
                    () -> assertThat(subscribeReturned.get()).as("the wrapped subscribe returned").isFalse()
            );
        } finally {
            releaseSubscribe.countDown();
            releaseStart.countDown();
            pause.join(BLOCKED_DEADLINE.toMillis());
            start.join(BLOCKED_DEADLINE.toMillis());
            given.catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("failure of the start").isNull(),
                () -> assertThat(pauseFailure.get()).as("failure of the pause").isNull()
        );
    }

    @Test
    void a_start_returns_while_the_handover_that_waited_for_it_to_end_blocks_in_the_wrapped_subscribe() throws InterruptedException {
        // Given a paused replay that finishes inside a wrapped start that waits, so the start holds its pause
        OneSubscription given = new OneSubscription();
        CountDownLatch startInside = new CountDownLatch(1);
        CountDownLatch releaseStart = new CountDownLatch(1);
        given.wrapped.beforeTheNextStart = () -> {
            given.reads.tryEmitEmpty();
            startInside.countDown();
            awaitInside(releaseStart, "the start was never released");
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread start = new Thread(() -> run(() -> given.catchup.start(true), startFailure), "start");

        // And a wrapped subscribe that blocks
        CountDownLatch subscribeBlocked = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        AtomicReference<@Nullable Thread> subscribeThread = new AtomicReference<>();
        AtomicBoolean subscribeReturned = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> pauseFailure = new AtomicReference<>();
        Thread pause = new Thread(() -> run(() -> given.catchup.pauseSubscription(HELD), pauseFailure), "pause");

        // And the handover the start wakes as it ends subscribes before the start goes on
        CountDownLatch handoverWaitsForTheStartToEnd = new CountDownLatch(1);
        AtomicBoolean runsTheNextTaskOfTheStart = new AtomicBoolean(true);
        AtomicReference<@Nullable Thread> wokenByTheEndOfTheStart = new AtomicReference<>();
        Schedulers.onScheduleHook(HOOK, task -> {
            if (Thread.currentThread() == pause) {
                return () -> {
                    task.run();
                    handoverWaitsForTheStartToEnd.countDown();
                };
            }
            if (Thread.currentThread() != start || handoverWaitsForTheStartToEnd.getCount() != 0 || !runsTheNextTaskOfTheStart.compareAndSet(true, false)) {
                return task;
            }
            Thread handover = new Thread(task, "boundedElastic-woken-by-the-end-of-the-start");
            wokenByTheEndOfTheStart.set(handover);
            handover.start();
            awaitInside(subscribeBlocked, "the handover of " + HELD + " never subscribed");
            return () -> {
            };
        });
        try {
            start.start();
            awaitLatch(startInside, "the start never reached the wrapped start");
            given.wrapped.beforeTheNextSubscribe = () -> {
                subscribeThread.set(Thread.currentThread());
                subscribeBlocked.countDown();
                awaitInside(releaseSubscribe, "the wrapped subscribe was never released");
                subscribeReturned.set(true);
            };

            // And a pause of the held pause woke the handover, which now waits for the start to end
            pause.start();
            awaitLatch(handoverWaitsForTheStartToEnd, "the pause never woke the handover of " + HELD);

            // When the start ends
            releaseStart.countDown();
            awaitLatch(subscribeBlocked, "the handover of " + HELD + " never subscribed");
            start.join(DEADLINE.toMillis());

            // Then the start returns while the wrapped subscribe of the handover still blocks
            assertAll(
                    () -> assertThat(start.isAlive()).as("start still running while the wrapped subscribe of the handover blocks").isFalse(),
                    () -> assertThat(subscribeThread.get()).as("the thread the handover of " + HELD + " subscribes on")
                            .isNotNull().isSameAs(wokenByTheEndOfTheStart.get()),
                    () -> assertThat(subscribeReturned.get()).as("the wrapped subscribe returned").isFalse()
            );
        } finally {
            releaseSubscribe.countDown();
            releaseStart.countDown();
            pause.join(BLOCKED_DEADLINE.toMillis());
            start.join(BLOCKED_DEADLINE.toMillis());
            Schedulers.resetOnScheduleHook(HOOK);
            Thread handover = wokenByTheEndOfTheStart.get();
            if (handover != null) {
                handover.join(BLOCKED_DEADLINE.toMillis());
            }
            given.catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("failure of the start").isNull(),
                () -> assertThat(pauseFailure.get()).as("failure of the pause").isNull()
        );
    }

    @Test
    void a_start_returns_while_the_handover_an_overlapping_start_let_through_blocks_in_the_wrapped_subscribe() throws InterruptedException {
        // Given a paused replay that finishes inside the wrapped start of a first start, so that start holds its pause
        OneSubscription given = new OneSubscription();
        CountDownLatch firstStartInside = new CountDownLatch(1);
        CountDownLatch releaseFirstStart = new CountDownLatch(1);
        CountDownLatch releaseSecondStart = new CountDownLatch(1);
        given.wrapped.beforeTheNextStart = () -> {
            given.wrapped.beforeTheNextStart = () -> awaitInside(releaseSecondStart, "the second start was never released");
            given.reads.tryEmitEmpty();
            firstStartInside.countDown();
            awaitInside(releaseFirstStart, "the first start was never released");
        };
        AtomicReference<@Nullable Throwable> firstFailure = new AtomicReference<>();
        AtomicReference<@Nullable Throwable> secondFailure = new AtomicReference<>();
        Thread first = new Thread(() -> run(() -> given.catchup.start(true), firstFailure), "first start");
        Thread second = new Thread(() -> run(() -> given.catchup.start(true), secondFailure), "second start");

        // And a wrapped subscribe that blocks
        CountDownLatch subscribeBlocked = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        AtomicBoolean subscribeReturned = new AtomicBoolean();
        try {
            first.start();
            awaitLatch(firstStartInside, "the first start never reached the wrapped start");
            given.wrapped.beforeTheNextSubscribe = () -> {
                subscribeBlocked.countDown();
                awaitInside(releaseSubscribe, "the wrapped subscribe was never released");
                subscribeReturned.set(true);
            };

            // And a second start that holds the same pause and waits for the first one to leave the wrapped start
            second.start();
            await().atMost(DEADLINE).until(() -> second.getState() == Thread.State.BLOCKED);

            // When the first start lets the handover through and the second start goes on while the handover subscribes
            releaseFirstStart.countDown();
            awaitLatch(subscribeBlocked, "the handover of " + HELD + " never subscribed");
            releaseSecondStart.countDown();
            second.join(DEADLINE.toMillis());
            first.join(DEADLINE.toMillis());

            // Then both starts return while the wrapped subscribe still blocks
            assertAll(
                    () -> assertThat(second.isAlive()).as("second start still running while the wrapped subscribe of the handover blocks").isFalse(),
                    () -> assertThat(first.isAlive()).as("first start still running while the wrapped subscribe of the handover blocks").isFalse(),
                    () -> assertThat(subscribeReturned.get()).as("the wrapped subscribe returned").isFalse()
            );
        } finally {
            releaseSubscribe.countDown();
            releaseFirstStart.countDown();
            releaseSecondStart.countDown();
            first.join(BLOCKED_DEADLINE.toMillis());
            second.join(BLOCKED_DEADLINE.toMillis());
            given.catchup.shutdown();
        }
        assertAll(
                () -> assertThat(first.isAlive()).as("first start still running once released").isFalse(),
                () -> assertThat(second.isAlive()).as("second start still running once released").isFalse(),
                () -> assertThat(firstFailure.get()).as("failure of the first start").isNull(),
                () -> assertThat(secondFailure.get()).as("failure of the second start").isNull()
        );
    }

    @Test
    void a_handover_a_start_woke_that_runs_on_bounded_elastic_only_after_shutdown_hands_over_nothing() throws InterruptedException {
        // Given a paused replay that finishes inside the wrapped start, so the start holds its pause and wakes its handover
        OneSubscription given = new OneSubscription();
        given.wrapped.beforeTheNextStart = () -> given.reads.tryEmitEmpty();
        given.wrapped.deliversOnTheNextSubscribeOf(HELD, liveEvent(given.reader));
        AtomicReference<@Nullable Throwable> handoverFailure = new AtomicReference<>();
        given.subscription.waitUntilStarted().subscribe(null, handoverFailure::set);

        // And boundedElastic runs the woken handover only once the test lets it
        AtomicBoolean delaysTheNextTask = new AtomicBoolean(true);
        CountDownLatch taskScheduled = new CountDownLatch(1);
        CountDownLatch releaseTask = new CountDownLatch(1);
        CountDownLatch taskRan = new CountDownLatch(1);
        Schedulers.onScheduleHook(HOOK, task -> {
            if (!delaysTheNextTask.compareAndSet(true, false)) {
                return task;
            }
            taskScheduled.countDown();
            return () -> {
                try {
                    awaitUninterruptibly(releaseTask);
                    task.run();
                } finally {
                    taskRan.countDown();
                }
            };
        });
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread start = new Thread(() -> run(() -> given.catchup.start(true), startFailure), "start");
        int subscribesBeforeTheStart = given.wrapped.subscribeCalls.get();
        try {
            start.start();
            awaitLatch(taskScheduled, "the start never woke the handover of " + HELD);
            start.join(DEADLINE.toMillis());

            // When the model is shut down before the woken handover runs
            given.catchup.shutdown();
            releaseTask.countDown();
            awaitLatch(taskRan, "boundedElastic never ran the woken handover of " + HELD);

            // Then that handover hands over nothing
            assertAll(
                    () -> assertThat(start.isAlive()).as("start still running").isFalse(),
                    () -> assertThat(startFailure.get()).as("failure of the start").isNull(),
                    () -> assertThat(given.wrapped.subscribeCalls.get()).as("wrapped subscribes once the woken handover ran after shutdown")
                            .isEqualTo(subscribesBeforeTheStart),
                    () -> assertThat(given.wrapped.resumedAt).as("wrapped resumes once the woken handover ran after shutdown").isEmpty(),
                    () -> assertThat(given.heldAction.received).as("events the action of " + HELD + " got").doesNotContain(LIVE_EVENT),
                    () -> assertThat(given.wrapped.liveFailure.get()).as("failure of the live event").isNull(),
                    () -> assertThat(handoverFailure.get()).as("failure waitUntilStarted() of " + HELD + " reports")
                            .isInstanceOf(SubscriptionModelShutdownException.class)
            );
        } finally {
            Schedulers.resetOnScheduleHook(HOOK);
            releaseTask.countDown();
            start.join(BLOCKED_DEADLINE.toMillis());
        }
    }

    @Test
    void a_start_returns_and_launches_a_parked_replay_while_the_handover_it_woke_blocks_in_the_wrapped_subscribe() throws InterruptedException {
        // Given a replay of PARKED that a stop() parked while its reads wait
        ScriptedReader reader = new ScriptedReader();
        RunReportingModel wrapped = new RunReportingModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        Sinks.Empty<Void> reads = reader.blockReads();
        BlockingAction parkedAction = new BlockingAction(cloudEvent -> false);
        catchup.subscribe(PARKED, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), parkedAction);
        catchup.stop();
        catchup.start(false);

        // And a paused replay of HELD that finishes inside the wrapped start, so the start holds its pause and wakes its handover
        reader.nextReadHasNoEvents();
        catchup.subscribe(HELD, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), new BlockingAction(cloudEvent -> false));
        catchup.pauseSubscription(HELD);
        wrapped.beforeTheNextStart = () -> reads.tryEmitEmpty();

        // And a wrapped subscribe that blocks
        CountDownLatch subscribeBlocked = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        AtomicBoolean subscribeReturned = new AtomicBoolean();
        wrapped.beforeTheNextSubscribe = () -> {
            subscribeBlocked.countDown();
            awaitInside(releaseSubscribe, "the wrapped subscribe was never released");
            subscribeReturned.set(true);
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread start = new Thread(() -> run(() -> catchup.start(true), startFailure), "start");

        // And the start goes on from its wake only once the handover it woke blocks in the wrapped subscribe
        AtomicReference<@Nullable Thread> handover = new AtomicReference<>();
        Schedulers.onScheduleHook(HOOK, task -> {
            if (Thread.currentThread() != start || handover.get() != null) {
                return task;
            }
            Thread handsOver = new Thread(task, "handover");
            handover.set(handsOver);
            handsOver.start();
            awaitInside(subscribeBlocked, "the handover of " + HELD + " never subscribed");
            return () -> {
            };
        });
        try {
            // When the model is started, resuming every subscription
            start.start();
            awaitLatch(subscribeBlocked, "the handover of " + HELD + " never subscribed");

            // Then the start returned and launched the replay of PARKED while the wrapped subscribe of the handover still blocks
            assertAll(
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(start.isAlive())
                            .as("start(true) still running while the wrapped subscribe of the handover of " + HELD + " blocks").isFalse()),
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(parkedAction.received)
                            .as("events the action of " + PARKED + " got while the wrapped subscribe of the handover of " + HELD + " blocks").contains("e1")),
                    () -> assertThat(subscribeReturned.get()).as("the wrapped subscribe returned").isFalse()
            );
        } finally {
            Schedulers.resetOnScheduleHook(HOOK);
            releaseSubscribe.countDown();
            start.join(BLOCKED_DEADLINE.toMillis());
            Thread handsOver = handover.get();
            if (handsOver != null) {
                handsOver.join(BLOCKED_DEADLINE.toMillis());
            }
            catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once the wrapped subscribe was released").isFalse(),
                () -> assertThat(startFailure.get()).as("failure of the start").isNull()
        );
    }

    @Test
    void a_start_wakes_the_handover_of_a_held_pause_while_a_replay_it_did_not_hold_blocks_its_own_handover_in_the_wrapped_subscribe() throws InterruptedException {
        // Given a running model with a paused replay of HELD whose reads wait
        ScriptedReader reader = new ScriptedReader();
        RunReportingModel wrapped = new RunReportingModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        Sinks.Empty<Void> heldReads = reader.blockReads();
        reader.nextReadHasNoEvents();
        catchup.subscribe(HELD, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), new BlockingAction(cloudEvent -> false));
        catchup.pauseSubscription(HELD);

        // And a replay of UNRELATED that is not paused, whose reads wait on their own
        Sinks.Empty<Void> unrelatedReads = reader.blockReads();
        catchup.subscribe(UNRELATED, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), new BlockingAction(cloudEvent -> false));

        // And a wrapped start inside which UNRELATED's replay finishes on another thread, whose handover blocks in the
        // wrapped subscribe holding the monitor of its state, and then HELD's replay finishes, so the start holds its pause
        CountDownLatch subscribeBlocked = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        AtomicBoolean subscribeReturned = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> unrelatedFailure = new AtomicReference<>();
        Thread unrelatedReader = new Thread(() -> run(unrelatedReads::tryEmitEmpty, unrelatedFailure), "unrelated-reads");
        wrapped.beforeTheNextStart = () -> {
            wrapped.beforeTheNextSubscribe = () -> {
                subscribeBlocked.countDown();
                awaitInside(releaseSubscribe, "the wrapped subscribe was never released");
                subscribeReturned.set(true);
            };
            unrelatedReader.start();
            awaitInside(subscribeBlocked, "the handover of " + UNRELATED + " never subscribed");
            heldReads.tryEmitEmpty();
        };
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread start = new Thread(() -> run(() -> catchup.start(true), startFailure), "start");
        try {
            // When the running model is started, resuming every subscription
            start.start();
            awaitLatch(subscribeBlocked, "the handover of " + UNRELATED + " never subscribed");

            // Then the start returned and the handover it woke subscribed while the handover of UNRELATED still blocks
            assertAll(
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(wrapped.heldIds())
                            .as("subscriptions the wrapped model holds while the handover of " + UNRELATED + " blocks in the wrapped subscribe")
                            .contains(HELD).doesNotContain(UNRELATED)),
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(start.isAlive())
                            .as("start(true) still running while the handover of " + UNRELATED + " blocks in the wrapped subscribe").isFalse()),
                    () -> assertThat(subscribeReturned.get()).as("the wrapped subscribe returned").isFalse()
            );
        } finally {
            releaseSubscribe.countDown();
            unrelatedReader.join(BLOCKED_DEADLINE.toMillis());
            start.join(BLOCKED_DEADLINE.toMillis());
            catchup.shutdown();
        }
        assertAll(
                () -> assertThat(start.isAlive()).as("start still running once released").isFalse(),
                () -> assertThat(unrelatedReader.isAlive()).as("reads of " + UNRELATED + " still running once released").isFalse(),
                () -> assertThat(startFailure.get()).as("failure of the start").isNull(),
                () -> assertThat(unrelatedFailure.get()).as("failure of the handover of " + UNRELATED).isNull()
        );
    }

    // A start(true) that throws clears no pause. It holds the pause asked for the proposed takeover of FIRST, the
    // takeover is committed before the start releases that hold, and its handover reads the pauses while the start
    // releases it. The proposal of SECOND, decided after that of FIRST, keeps the start from releasing until then.
    @Test
    void a_pause_of_a_proposed_takeover_holds_it_when_it_commits_before_a_throwing_start_releases_the_pause() throws Exception {
        ScriptedReader reader = new ScriptedReader();
        GatedReader gatedReader = new GatedReader(reader);
        RunReportingModel wrapped = new RunReportingModel();
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, gatedReader);
        BlockingAction firstAction = new BlockingAction(cloudEvent -> false);
        catchup.subscribe(FIRST, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), firstAction)
                .waitUntilStarted().block(DEADLINE);
        catchup.subscribe(SECOND, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), new BlockingAction(cloudEvent -> false))
                .waitUntilStarted().block(DEADLINE);
        await().atMost(DEADLINE).until(() -> !catchup.isCatchingUp(FIRST) && !catchup.isCatchingUp(SECOND));
        HistoryLossHandling.TakeOver takeOver = report(wrapped, FIRST, wrapped.positionOf(FIRST), new Run());
        report(wrapped, SECOND, wrapped.positionOf(SECOND), new Run());
        wrapped.pauseSubscription(FIRST);
        catchup.pauseSubscription(FIRST);
        Sinks.Empty<Void> reads = reader.blockReads();
        // With an event to replay the takeover would be held before it could hand over
        gatedReader.yieldsNothing = true;

        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        Thread start = new Thread(() -> run(() -> catchup.start(true), startFailure), "start");
        List<String> decided = new CopyOnWriteArrayList<>();
        CountDownLatch decidingSecond = new CountDownLatch(1);
        CountDownLatch decideSecond = new CountDownLatch(1);
        wrapped.beforeTheNextStart = () -> {
            wrapped.beforeLatestRun = id -> {
                if (Thread.currentThread() == start) {
                    decided.add(id);
                    if (id.equals(SECOND)) {
                        decidingSecond.countDown();
                        awaitInside(decideSecond, "the decision of " + SECOND + " was never released");
                    }
                }
            };
            throw new IllegalStateException(START_FAILED);
        };
        AtomicReference<@Nullable Throwable> readFailure = new AtomicReference<>();
        Thread readsOfFirst = new Thread(() -> run(reads::tryEmitEmpty, readFailure), "reads");
        Object taking;
        try {
            start.start();
            awaitLatch(decidingSecond, "the start never decided " + SECOND);
            assertThat(decided).as("order the start decided the proposals in").containsExactly(FIRST, SECOND);
            takeOver.afterPause().run();
            Object support = fieldOfType(catchup, NamedCatchupSupport.class);
            taking = requireNonNull(((Map<?, ?>) fieldNamed(support, "catchingUp")).get(FIRST), "takeover replay of " + FIRST);
            Object pendingPause = fieldNamed(taking, "pendingPause");
            synchronized (pendingPause) {
                readsOfFirst.start();
                await().atMost(DEADLINE).until(() -> isHandingOverBlockedOn(pendingPause));
                decideSecond.countDown();
                await().atMost(DEADLINE).until(() -> start.getState() == Thread.State.BLOCKED);
            }
            start.join(DEADLINE.toMillis());
            readsOfFirst.join(DEADLINE.toMillis());
            await().atMost(DEADLINE).until(() -> !catchup.isCatchingUp(FIRST));
            // A handover pauses the wrapped subscription under the monitor of its replay
            synchronized (taking) {
                assertThat(readFailure.get()).as("failure of the reads of " + FIRST).isNull();
            }
            wrapped.deliver(liveEvent(reader));
            boolean pausedAfterTheStart = catchup.isPaused(FIRST);
            boolean wrappedPausedAfterTheStart = wrapped.isPaused(FIRST);
            List<String> receivedWhilePaused = List.copyOf(firstAction.received);
            catchup.resumeSubscription(FIRST);
            wrapped.deliver(liveEvent(reader));

            assertAll(
                    () -> assertThat(start.isAlive()).as("start still running").isFalse(),
                    () -> assertThat(startFailure.get()).as("failure of the start").hasMessage(START_FAILED),
                    () -> assertThat(pausedAfterTheStart).as(FIRST + " still paused").isTrue(),
                    () -> assertThat(wrappedPausedAfterTheStart).as(FIRST + " still paused by the wrapped model").isTrue(),
                    () -> assertThat(receivedWhilePaused).as("events given to " + FIRST + " before the resume, all by its first replay").containsExactly("e1", "e2", "e3"),
                    () -> assertThat(firstAction.received).as("events given to " + FIRST + " after the resume").containsExactly("e1", "e2", "e3", LIVE_EVENT)
            );
        } finally {
            decideSecond.countDown();
            reads.tryEmitEmpty();
            start.join(BLOCKED_DEADLINE.toMillis());
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_replay_that_blocks_in_its_read_holds_up_neither_the_other_takeover_replay_of_the_start_nor_the_start() throws InterruptedException {
        // Given two subscriptions whose takeovers commit during one wrapped start, and a read that blocks the thread of
        // the first takeover replay to read
        TwoTakeOvers given = new TwoTakeOvers();
        CountDownLatch readBlocked = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        given.gatedReader.beforeTheNextRead = () -> {
            readBlocked.countDown();
            awaitInside(releaseRead, "the read of the takeover was never released");
        };

        Thread start = new Thread(() -> run(() -> given.catchup.start(true), given.startFailure), "start");
        try {
            // When the model is started, resuming every subscription, and a takeover replay blocks in its read
            start.start();
            awaitLatch(readBlocked, "no takeover replay of the start read");
            start.join(DEADLINE.toMillis());
            boolean startReturnedWhileTheReadBlocks = !start.isAlive();

            // Then the other takeover replay reads the history, and the start returns, while that read still blocks
            assertAll(
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(given.historiesRead)
                            .as("subscriptions whose takeover replay read the history while the other takeover replay blocks in its read").hasSize(1)),
                    () -> assertThat(startReturnedWhileTheReadBlocks).as("whether the start returned while a takeover replay blocks in its read").isTrue()
            );
        } finally {
            releaseRead.countDown();
            start.join(BLOCKED_DEADLINE.toMillis());
            given.catchup.shutdown();
        }
        assertThat(given.startFailure.get()).as("failure of the start").isNull();
    }

    @Test
    void a_takeover_whose_launch_bounded_elastic_refused_as_a_start_returned_is_launched_once_by_the_next_start() {
        // Given a subscription whose takeover commits during a start, and a boundedElastic that refuses its launch
        RefusedTakeOverLaunch given = new RefusedTakeOverLaunch();
        try {
            given.startsAndIsRefusedTheLaunchOfTheTakeOver();

            // When the model is started again
            Throwable thrownByTheNextStart = catchThrowable(() -> given.catchup.start(true));

            // Then the takeover replays the history once and the subscription goes live
            assertAll(
                    () -> assertThat(thrownByTheNextStart).as("thrown by the next start").isNull(),
                    () -> await().atMost(RETRY_DEADLINE).untilAsserted(() -> assertThat(given.received)
                            .as("events received, the history once by the subscribe and once by the takeover, with the event written in the gap")
                            .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4")),
                    () -> assertThat(given.catchup.isRunning(LOSING)).as("running").isTrue()
            );
            given.wrapped.deliver(liveEvent(given.reader));
            assertThat(given.received).as("the subscription delivers what is written after the takeover").endsWith("e4", LIVE_EVENT);
        } finally {
            given.catchup.shutdown();
        }
    }

    @Test
    void a_takeover_whose_launch_bounded_elastic_refused_as_a_start_returned_is_paused_and_launched_once_by_a_resume() {
        // Given a subscription whose takeover commits during a start, and a boundedElastic that refuses its launch
        RefusedTakeOverLaunch given = new RefusedTakeOverLaunch();
        try {
            given.startsAndIsRefusedTheLaunchOfTheTakeOver();
            boolean pausedOnceRefused = given.catchup.isPaused(LOSING);

            // When the subscription is resumed
            Throwable thrownByTheResume = catchThrowable(() -> given.catchup.resumeSubscription(LOSING));

            // Then the takeover replays the history once and the subscription goes live
            assertAll(
                    () -> assertThat(pausedOnceRefused).as("paused once the launch was refused").isTrue(),
                    () -> assertThat(thrownByTheResume).as("thrown by the resume").isNull(),
                    () -> await().atMost(RETRY_DEADLINE).untilAsserted(() -> assertThat(given.received)
                            .as("events received, the history once by the subscribe and once by the takeover, with the event written in the gap")
                            .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4")),
                    () -> assertThat(given.catchup.isRunning(LOSING)).as("running").isTrue()
            );
            given.wrapped.deliver(liveEvent(given.reader));
            assertThat(given.received).as("the subscription delivers what is written after the takeover").endsWith("e4", LIVE_EVENT);
        } finally {
            given.catchup.shutdown();
        }
    }

    @Test
    void a_takeover_whose_launch_bounded_elastic_refused_is_launched_off_the_thread_of_the_next_start_which_launches_a_parked_replay_while_that_takeover_blocks() throws InterruptedException {
        // Given a takeover whose launch boundedElastic refused, and a replay of QUEUED that a stop() parked while its
        // reads wait
        RefusedTakeOverLaunch given = new RefusedTakeOverLaunch();
        Thread start = null;
        BlockingAction queuedAction = new BlockingAction(cloudEvent -> false);
        AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        try {
            given.startsAndIsRefusedTheLaunchOfTheTakeOver();
            Sinks.Empty<Void> reads = given.reader.blockReads();
            given.catchup.subscribe(QUEUED, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), queuedAction);
            given.catchup.stop();
            reads.tryEmitEmpty();

            // And an action of LOSING that blocks the thread of the first event the takeover replays
            given.action.armed = true;
            start = new Thread(() -> run(() -> given.catchup.start(true), startFailure), "start");

            // When the model is started again, and the takeover replay blocks
            start.start();
            awaitLatch(given.action.blocked, "the takeover replay never called its action");
            start.join(DEADLINE.toMillis());
            boolean startReturnedWhileTheTakeOverBlocks = !start.isAlive();
            Thread startThread = start;

            // Then the start returned and the replay of QUEUED delivers while the takeover still blocks, on another thread
            assertAll(
                    () -> assertThat(startReturnedWhileTheTakeOverBlocks).as("whether the start returned while the takeover replay blocks in its action").isTrue(),
                    () -> await().atMost(DEADLINE).untilAsserted(() -> assertThat(queuedAction.received)
                            .as("events the action of " + QUEUED + " got while the takeover replay blocks").containsExactly("e1", "e2", "e3", "e4")),
                    () -> assertThat(given.action.thread.get()).as("thread the takeover replay ran on").isNotSameAs(startThread)
            );

            // And the takeover replays the history once and the subscription goes live
            given.action.release.countDown();
            await().atMost(DEADLINE).untilAsserted(() -> assertThat(given.received)
                    .as("events received, the history once by the subscribe and once by the takeover, with the event written in the gap")
                    .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4"));
            await().atMost(DEADLINE).until(() -> !given.catchup.isCatchingUp(LOSING));
            given.wrapped.deliver(liveEvent(given.reader));
            assertAll(
                    () -> assertThat(given.received).as("events received once the takeover went live")
                            .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4", LIVE_EVENT),
                    () -> assertThat(given.catchup.isRunning(LOSING)).as("running").isTrue()
            );
        } finally {
            given.action.release.countDown();
            if (start != null) {
                start.join(BLOCKED_DEADLINE.toMillis());
            }
            given.catchup.shutdown();
        }
        assertThat(startFailure.get()).as("failure of the start").isNull();
    }

    @Test
    void a_takeover_whose_launch_bounded_elastic_refused_again_as_the_next_start_relaunched_it_stays_paused_until_a_third_start_launches_it_once() {
        // Given a takeover whose launch boundedElastic refused
        RefusedTakeOverLaunch given = new RefusedTakeOverLaunch();
        try {
            given.startsAndIsRefusedTheLaunchOfTheTakeOver();

            // When the model is started again and boundedElastic refuses the relaunch, and then started a third time
            RefusedTakeOverLaunch.RefusedStart second = given.startsRefusingTheFirstLaunchOffThisThread();
            boolean pausedOnceRefusedAgain = given.catchup.isPaused(LOSING);
            List<String> receivedOnceRefusedAgain = List.copyOf(given.received);
            Throwable thrownByTheThirdStart = catchThrowable(() -> given.catchup.start(true));

            // Then the second start left the takeover paused, and the third one replays the history once
            assertAll(
                    () -> assertThat(second.launchesRefused()).as("launches boundedElastic refused in the second start").isEqualTo(1),
                    () -> assertThat(second.thrown()).as("thrown by the second start").isInstanceOf(RejectedExecutionException.class),
                    () -> assertThat(pausedOnceRefusedAgain).as("paused once the launch was refused again").isTrue(),
                    () -> assertThat(receivedOnceRefusedAgain).as("events received once the launch was refused again").containsExactly("e1", "e2", "e3"),
                    () -> assertThat(thrownByTheThirdStart).as("thrown by the third start").isNull(),
                    () -> await().atMost(RETRY_DEADLINE).untilAsserted(() -> assertThat(given.received)
                            .as("events received, the history once by the subscribe and once by the takeover, with the event written in the gap")
                            .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4")),
                    () -> assertThat(given.catchup.isRunning(LOSING)).as("running").isTrue()
            );
            await().atMost(DEADLINE).until(() -> !given.catchup.isCatchingUp(LOSING));
            given.wrapped.deliver(liveEvent(given.reader));
            assertThat(given.received).as("events received once the takeover went live")
                    .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4", LIVE_EVENT);
        } finally {
            given.catchup.shutdown();
        }
    }

    // Whether a handover waits for the monitor of pendingPause, which the calling thread holds
    private static boolean isHandingOverBlockedOn(Object pendingPause) {
        for (ThreadInfo thread : ManagementFactory.getThreadMXBean().dumpAllThreads(false, false)) {
            LockInfo lock = thread.getLockInfo();
            if (thread.getThreadState() == Thread.State.BLOCKED && lock != null && lock.getIdentityHashCode() == System.identityHashCode(pendingPause)) {
                return Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("handOver"));
            }
        }
        return false;
    }

    private static Object fieldNamed(Object owner, String name) throws ReflectiveOperationException {
        Field field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return requireNonNull(field.get(owner), name);
    }

    private static Object fieldOfType(Object owner, Class<?> type) throws ReflectiveOperationException {
        Field field = Arrays.stream(owner.getClass().getDeclaredFields()).filter(candidate -> candidate.getType() == type).findFirst()
                .orElseThrow(() -> new AssertionError("no field of type " + type.getSimpleName()));
        field.setAccessible(true);
        return requireNonNull(field.get(owner), field.getName());
    }

    private static CloudEvent liveEvent(ScriptedReader reader) {
        return OccurrentCloudEventExtension.withPosition(
                CloudEventBuilder.v1().withId(LIVE_EVENT).withSource(URI.create("urn:test")).withType("live").build(), reader.head + 1);
    }

    private static HistoryLossHandling.TakeOver report(RunReportingModel wrapped, String subscriptionId, Checkpoint lostFrom, Run run) {
        wrapped.latestRuns.put(subscriptionId, run);
        HistoryLossHandling handling = requireNonNull(wrapped.runBound).handleHistoryLoss(subscriptionId, lostFrom, run);
        assertThat(handling).as("what the catch-up answers the report of " + subscriptionId).isInstanceOf(HistoryLossHandling.TakeOver.class);
        return (HistoryLossHandling.TakeOver) handling;
    }

    private static void run(Runnable call, AtomicReference<@Nullable Throwable> failure) {
        try {
            call.run();
        } catch (Throwable t) {
            failure.set(t);
        }
    }

    private static void awaitLatch(CountDownLatch latch, String failure) throws InterruptedException {
        if (!latch.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new AssertionError(failure);
        }
    }

    private static void awaitInside(CountDownLatch latch, String failure) {
        try {
            if (!latch.await(BLOCKED_DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError(failure);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // A dispose of the scheduled task interrupts the thread that runs it, and the task still has to run to its end
    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        long deadline = System.nanoTime() + BLOCKED_DEADLINE.toNanos();
        try {
            while (true) {
                try {
                    if (!latch.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                        throw new AssertionError("the task was never released");
                    }
                    return;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // A paused replay of HELD whose reads wait for reads, and whose live subscribe can be given an event
    private static final class OneSubscription {
        final ScriptedReader reader = new ScriptedReader();
        final RunReportingModel wrapped = new RunReportingModel();
        final ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        final BlockingAction heldAction = new BlockingAction(cloudEvent -> false);
        final Sinks.Empty<Void> reads = reader.blockReads();
        final Subscription subscription;

        OneSubscription() {
            // A paused replay holds its next event, so only one with no event to deliver finishes while paused
            reader.nextReadHasNoEvents();
            subscription = catchup.subscribe(HELD, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), heldAction);
            catchup.pauseSubscription(HELD);
        }
    }

    // LOSING handed over and a run that is still open reports its live start lost. A paused replay of HELD waits for its
    // reads, and its live subscribe gets the live event. The next wrapped start pauses the reporting run and runs what
    // it answered after the pause, so the takeover waits for the start, and lets the replay of HELD finish while the
    // start holds its pause.
    private static final class TwoSubscriptions {
        final ScriptedReader reader = new ScriptedReader();
        final GatedReader gatedReader = new GatedReader(reader);
        final RunReportingModel wrapped = new RunReportingModel();
        final ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, gatedReader);
        final List<Object> losingCatchupsStarted = new CopyOnWriteArrayList<>();
        final int losingCatchupsBeforeTheLoss;
        final AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
        private final HistoryLossHandling.TakeOver takeOver;
        private final Sinks.Empty<Void> reads;

        TwoSubscriptions(Function<CloudEvent, Mono<Void>> losingAction, Function<CloudEvent, Mono<Void>> heldAction) {
            catchup.listenForCatchup(LOSING, new CatchupListener() {
                @Override
                public void catchupStarted(Object episode) {
                    losingCatchupsStarted.add(episode);
                }

                @Override
                public void historyRead(Object episode) {
                }
            });
            catchup.subscribe(LOSING, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), losingAction)
                    .waitUntilStarted().block(DEADLINE);
            await().atMost(DEADLINE).until(() -> !catchup.isCatchingUp(LOSING));
            losingCatchupsBeforeTheLoss = losingCatchupsStarted.size();
            takeOver = report(wrapped, LOSING, wrapped.positionOf(LOSING), new Run());

            reads = reader.blockReads();
            // A paused replay holds its next event, so only one with no event to deliver finishes while paused
            reader.nextReadHasNoEvents();
            catchup.subscribe(HELD, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), heldAction);
            catchup.pauseSubscription(HELD);
            wrapped.deliversOnTheNextSubscribeOf(HELD, liveEvent(reader));
            startsAndThen(() -> {
            });
        }

        // The first read after the replay of HELD finished, which is the read of the takeover the start launches, runs
        // blocking on the thread of that read first. afterTheReplayFinished runs at the end of the wrapped start.
        void blocksTheTakeoverRead(Runnable blocking, Runnable afterTheReplayFinished) {
            startsAndThen(() -> {
                gatedReader.beforeTheNextRead = blocking;
                afterTheReplayFinished.run();
            });
        }

        private void startsAndThen(Runnable then) {
            wrapped.beforeTheNextStart = () -> {
                wrapped.pauseSubscription(LOSING);
                takeOver.afterPause().run();
                reads.tryEmitEmpty();
                then.run();
            };
        }
    }

    // LOSING handed over, then reported lost by a run that is still open, with an event written after its live start.
    // The takeover commits during the next wrapped start.
    private static final class RefusedTakeOverLaunch {
        final ScriptedReader reader = new ScriptedReader();
        final RunReportingModel wrapped = new RunReportingModel();
        final ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        // Records every event, and blocks once armed
        final BlockingAction action = new BlockingAction(cloudEvent -> true);
        final List<String> received = action.received;

        RefusedTakeOverLaunch() {
            catchup.subscribe(LOSING, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), action)
                    .waitUntilStarted().block(DEADLINE);
            await().atMost(DEADLINE).until(() -> !catchup.isCatchingUp(LOSING));
            HistoryLossHandling.TakeOver takeOver = report(wrapped, LOSING, wrapped.positionOf(LOSING), new Run());
            reader.head = 4;
            wrapped.beforeTheNextStart = () -> {
                wrapped.pauseSubscription(LOSING);
                takeOver.afterPause().run();
            };
        }

        record RefusedStart(int launchesRefused, @Nullable Throwable thrown) {
        }

        // Refuses the first task this thread hands to boundedElastic from NamedCatchupSupport.launchOffThisThread,
        // which is the launch of the takeover, the only replay a start launches off its thread here
        void startsAndIsRefusedTheLaunchOfTheTakeOver() {
            RefusedStart start = startsRefusingTheFirstLaunchOffThisThread();
            assertThat(start.launchesRefused()).as("launches boundedElastic refused").isEqualTo(1);
            assertThat(start.thrown()).as("thrown by the start whose launch was refused").isInstanceOf(RejectedExecutionException.class);
            assertThat(received).as("events received before the retry").containsExactly("e1", "e2", "e3");
        }

        RefusedStart startsRefusingTheFirstLaunchOffThisThread() {
            Thread caller = Thread.currentThread();
            AtomicInteger refused = new AtomicInteger();
            Throwable thrownByTheStart;
            Schedulers.onScheduleHook(HOOK, task -> {
                if (Thread.currentThread() == caller && isLaunchOffThisThread() && refused.compareAndSet(0, 1)) {
                    throw new RejectedExecutionException("boundedElastic refuses the launch");
                }
                return task;
            });
            try {
                thrownByTheStart = catchThrowable(() -> catchup.start(true));
            } finally {
                Schedulers.resetOnScheduleHook(HOOK);
            }
            return new RefusedStart(refused.get(), thrownByTheStart);
        }

        private static boolean isLaunchOffThisThread() {
            return StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE).walk(frames -> frames
                    .anyMatch(frame -> frame.getDeclaringClass() == NamedCatchupSupport.class && frame.getMethodName().equals("launchOffThisThread")));
        }
    }

    // FIRST and SECOND handed over, and a run that is still open reports the live start of each lost. The next wrapped
    // start pauses each reporting run and runs what it answered after the pause, so both takeovers commit during that
    // start and are decided once it returned.
    private static final class TwoTakeOvers {
        final ScriptedReader reader = new ScriptedReader();
        final GatedReader gatedReader = new GatedReader(reader);
        final RunReportingModel wrapped = new RunReportingModel();
        final ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, gatedReader);
        // The subscriptions whose replay read its history once the losses were reported
        final Set<String> historiesRead = ConcurrentHashMap.newKeySet();
        final AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();

        TwoTakeOvers() {
            for (String subscriptionId : List.of(FIRST, SECOND)) {
                catchup.subscribe(subscriptionId, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty())
                        .waitUntilStarted().block(DEADLINE);
            }
            await().atMost(DEADLINE).until(() -> !catchup.isCatchingUp(FIRST) && !catchup.isCatchingUp(SECOND));
            HistoryLossHandling.TakeOver first = report(wrapped, FIRST, wrapped.positionOf(FIRST), new Run());
            HistoryLossHandling.TakeOver second = report(wrapped, SECOND, wrapped.positionOf(SECOND), new Run());
            for (String subscriptionId : List.of(FIRST, SECOND)) {
                catchup.listenForCatchup(subscriptionId, new CatchupListener() {
                    @Override
                    public void catchupStarted(Object episode) {
                    }

                    @Override
                    public void historyRead(Object episode) {
                        historiesRead.add(subscriptionId);
                    }
                });
            }
            wrapped.beforeTheNextStart = () -> {
                wrapped.pauseSubscription(FIRST);
                first.afterPause().run();
                wrapped.pauseSubscription(SECOND);
                second.afterPause().run();
            };
        }
    }

    // Runs beforeTheNextRead once, on the thread that subscribes to the next read, also when reads subscribe at once
    private static final class GatedReader implements UnscopedPositionOrderedReader {
        private final ScriptedReader reader;
        volatile Runnable beforeTheNextRead = () -> {
        };
        // A read still happens and waits as the reader's does, and then has no events
        volatile boolean yieldsNothing;

        GatedReader(ScriptedReader reader) {
            this.reader = reader;
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Flux.defer(() -> {
                Runnable before;
                synchronized (this) {
                    before = beforeTheNextRead;
                    beforeTheNextRead = () -> {
                    };
                }
                before.run();
                Flux<CloudEvent> events = reader.readInPositionOrder(filter, range);
                return yieldsNothing ? events.filter(event -> false) : events;
            });
        }

        @Override
        public Mono<Long> currentPosition() {
            return reader.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return reader.writesPosition();
        }
    }

    // Records the id of every event, and once armed blocks on the first event blocksOn accepts until released
    private static final class BlockingAction implements Function<CloudEvent, Mono<Void>> {
        private final Predicate<CloudEvent> blocksOn;
        volatile boolean armed;
        volatile boolean returned;
        final List<String> received = new CopyOnWriteArrayList<>();
        final CountDownLatch blocked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicReference<@Nullable Thread> thread = new AtomicReference<>();

        BlockingAction(Predicate<CloudEvent> blocksOn) {
            this.blocksOn = blocksOn;
        }

        @Override
        public Mono<Void> apply(CloudEvent cloudEvent) {
            return Mono.fromRunnable(() -> {
                received.add(cloudEvent.getId());
                if (armed && blocksOn.test(cloudEvent) && thread.compareAndSet(null, Thread.currentThread())) {
                    blocked.countDown();
                    awaitInside(release, "the action was never released");
                    returned = true;
                }
            });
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
        // Run on the thread of every latestRun(..) before it answers
        volatile Consumer<String> beforeLatestRun = id -> {
        };
        private final AtomicReference<@Nullable String> deliversTo = new AtomicReference<>();
        private volatile @Nullable CloudEvent delivered;

        void deliversOnTheNextSubscribeOf(String subscriptionId, CloudEvent event) {
            delivered = event;
            deliversTo.set(subscriptionId);
        }

        @Override
        public @Nullable NativeRun latestRun(String subscriptionId) {
            beforeLatestRun.accept(subscriptionId);
            return latestRuns.get(subscriptionId);
        }

        @Override
        public boolean pauseRun(String subscriptionId, NativeRun run) {
            if (latestRuns.get(subscriptionId) != run || !run.isOpen() || !isRunning(subscriptionId)) {
                return false;
            }
            pauseSubscription(subscriptionId);
            return true;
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
