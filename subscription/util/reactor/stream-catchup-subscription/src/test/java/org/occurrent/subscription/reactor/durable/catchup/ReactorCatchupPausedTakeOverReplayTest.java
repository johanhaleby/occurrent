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
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.api.reactor.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.RunBoundHistoryLossListener;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.reactor.durable.catchup.ReactorCatchupSubscriptionIdsThrowTest.awaitNoReplayInFlight;

/**
 * Once a pause of a takeover returned, or while a start(true) holds a pause of its proposal, the takeover's replay calls
 * the action for no event until the pause is cleared. After that every event arrives, and an event the action already
 * handled does not arrive again.
 */
@DisplayName("ReactorCatchupPausedTakeOverReplay")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupPausedTakeOverReplayTest {
    // A start decides the proposals in the order of a map of ids, which holds these two in this order
    private static final String ID = "a";
    private static final String LATER_ID = "b";
    private static final String START_FAILED = "the wrapped model failed to start";
    private static final Duration DEADLINE = Duration.ofSeconds(10);
    // Longer than DEADLINE, so a callback that blocks still blocks when an assertion that waited for DEADLINE fails
    private static final Duration BLOCKED_DEADLINE = DEADLINE.multipliedBy(3);
    // How long a released read or action is given to lead to another delivery
    private static final Duration SETTLE = Duration.ofMillis(500);

    private final GatedHistory history = new GatedHistory();
    private final RecordingAction action = new RecordingAction();

    @Test
    void a_pause_of_a_takeover_replay_whose_history_read_is_blocked_delivers_nothing_until_resume() throws Exception {
        IntrospectableLosingLiveStartModel wrapped = new IntrospectableLosingLiveStartModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, history);
        try {
            // Given a launched takeover replay whose history read is blocked
            subscribeAndHandOver(catchup);
            history.append("e1", "e2", "e3");
            history.hold("e1");
            wrapped.losesTheHistoryFrom(ID, wrapped.positionOf(ID));
            history.awaitRead("e1");

            // When the subscription is paused and the read is then released
            catchup.pauseSubscription(ID);
            Thread release = releaseOnAnotherThread("e1");
            history.settleAfter("e1");
            List<String> whilePaused = List.copyOf(action.received);
            Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(DEADLINE));
            release.join(DEADLINE.toMillis());
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(whilePaused).as("events delivered after the pause returned and before the resume").isEmpty(),
                    () -> assertThat(resume).as("what the resume throws").isNull(),
                    () -> assertThat(action.received).as("events delivered in all").containsExactly("e1", "e2", "e3")
            );
        } finally {
            history.releaseAll();
            catchup.shutdown();
        }
    }

    @Test
    void a_pause_while_the_action_handles_the_first_event_of_a_takeover_replay_delivers_no_further_event_until_resume() throws Exception {
        IntrospectableLosingLiveStartModel wrapped = new IntrospectableLosingLiveStartModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, history);
        try {
            // Given a takeover replay whose action is inside its first event
            subscribeAndHandOver(catchup);
            history.append("e1", "e2", "e3");
            history.hold("e1");
            action.blockOn("e1");
            wrapped.losesTheHistoryFrom(ID, wrapped.positionOf(ID));
            history.awaitRead("e1");
            Thread release = releaseOnAnotherThread("e1");
            awaitLatch(action.blocked, "the action never got e1");

            // When the subscription is paused and that action call then returns
            catchup.pauseSubscription(ID);
            action.release.countDown();
            awaitLatch(action.returned, "the action never returned from e1");
            Thread.sleep(SETTLE.toMillis());
            List<String> whilePaused = List.copyOf(action.received);
            Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(DEADLINE));
            release.join(DEADLINE.toMillis());
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(whilePaused).as("events delivered before the resume, the pause having returned inside e1").containsExactly("e1"),
                    () -> assertThat(resume).as("what the resume throws").isNull(),
                    () -> assertThat(action.received).as("events delivered in all").containsExactly("e1", "e2", "e3")
            );
        } finally {
            action.release.countDown();
            history.releaseAll();
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_replay_launched_while_a_start_that_then_throws_holds_its_pause_delivers_nothing_until_resume() throws Exception {
        RunReportingModel wrapped = new RunReportingModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, history);
        try {
            // Given a takeover paused while it was only proposed, and a second subscription with a proposal of its
            // own, which a start decides after the first
            catchup.subscribe(LATER_ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty())
                    .waitUntilStarted().block(DEADLINE);
            HistoryLossHandling.TakeOver takeOver = proposeATakeOverAndPauseIt(wrapped, catchup);
            report(wrapped, LATER_ID, wrapped.positionOf(LATER_ID));
            history.hold("e1");
            history.hold("e2");

            // When a start(true) holds that pause, its wrapped start throws, and the takeover launches before the start
            // returned
            AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
            Thread start = new Thread(() -> startFailure.set(catchThrowable(() -> catchup.start(true))), "start");
            start.setDaemon(true);
            CountDownLatch decidingLater = new CountDownLatch(1);
            CountDownLatch decideLater = new CountDownLatch(1);
            wrapped.beforeTheNextStart = () -> {
                wrapped.beforeLatestRun = id -> {
                    if (Thread.currentThread() == start && id.equals(LATER_ID)) {
                        decidingLater.countDown();
                        awaitInside(decideLater, "the decision of " + LATER_ID + " was never released");
                    }
                };
                throw new IllegalStateException(START_FAILED);
            };
            List<String> duringTheStart;
            Thread firstRelease;
            try {
                start.start();
                awaitLatch(decidingLater, "the start never decided " + LATER_ID);
                takeOver.afterPause().run();
                assertThat(catchup.isCatchingUp(ID)).as("whether the takeover replay launched during the start").isTrue();
                firstRelease = releaseOnAnotherThread("e1");
                history.settleAfter("e1");
                duringTheStart = List.copyOf(action.received);
            } finally {
                decideLater.countDown();
            }
            start.join(DEADLINE.toMillis());
            Thread secondRelease = releaseOnAnotherThread("e2");
            history.settleAfter("e2");
            List<String> afterTheStartThrew = List.copyOf(action.received);
            Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(DEADLINE));
            firstRelease.join(DEADLINE.toMillis());
            secondRelease.join(DEADLINE.toMillis());
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(startFailure.get()).as("what the start throws").hasMessage(START_FAILED),
                    () -> assertThat(duringTheStart).as("events delivered while the start was under way and held the pause").isEmpty(),
                    () -> assertThat(afterTheStartThrew).as("events delivered once the start had thrown and before the resume").isEmpty(),
                    () -> assertThat(resume).as("what the resume throws").isNull(),
                    () -> assertThat(action.received).as("events delivered in all").containsExactly("e1", "e2", "e3")
            );
        } finally {
            history.releaseAll();
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_replay_on_its_last_replay_again_whose_live_start_the_history_lost_while_paused_replays_again_and_goes_live_once_resumed() throws Exception {
        RunReportingModel wrapped = new RunReportingModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, history);
        try {
            // Given a takeover replay on its last replay again, held by a pause
            AtomicReference<@Nullable Checkpoint> lostWhileHeld = new AtomicReference<>();
            pauseOnTheLastReplayAgain(wrapped, catchup, checkpoint -> !checkpoint.equals(lostWhileHeld.get()));
            List<String> whilePaused = List.copyOf(action.received);

            // When the history loses its live start while the replay is held, and the subscription is resumed
            lostWhileHeld.set(wrapped.issued.getLast());
            Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(DEADLINE));
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(whilePaused).as("events delivered before the resume").containsExactly("e1", "e2", "e3", "e1", "e2", "e3"),
                    () -> assertThat(resume).as("what the resume throws").isNull(),
                    () -> assertThat(catchup.isRunning(ID)).as("whether the subscription went live").isTrue(),
                    () -> assertThat(wrapped.resumedAt).as("where the wrapped model resumed the subscription").last().isEqualTo(wrapped.issued.getLast()),
                    () -> assertThat(action.received).as("events delivered in all, the last 2 replays after the resume")
                            .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e1", "e2", "e3", "e1", "e2", "e3")
            );
        } finally {
            history.releaseAll();
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_replay_on_its_last_replay_again_whose_live_start_only_the_check_after_the_resume_finds_lost_replays_again_and_goes_live_once_resumed() throws Exception {
        RunReportingModel wrapped = new RunReportingModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, history);
        try {
            // Given a takeover replay on its last replay again, held by a pause, whose live start the history holds until
            // the resumed replay has delivered an event
            AtomicReference<@Nullable Checkpoint> lastLiveStart = new AtomicReference<>();
            pauseOnTheLastReplayAgain(wrapped, catchup, checkpoint -> {
                lastLiveStart.compareAndSet(null, checkpoint);
                // The first 2 replays delivered 6 events
                return !checkpoint.equals(lastLiveStart.get()) || action.received.size() <= 6;
            });
            List<String> whilePaused = List.copyOf(action.received);

            // When
            Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(DEADLINE));
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(whilePaused).as("events delivered before the resume").containsExactly("e1", "e2", "e3", "e1", "e2", "e3"),
                    () -> assertThat(resume).as("what the resume throws").isNull(),
                    () -> assertThat(catchup.isRunning(ID)).as("whether the subscription went live").isTrue(),
                    () -> assertThat(wrapped.resumedAt).as("where the wrapped model resumed the subscription").last().isEqualTo(wrapped.issued.getLast()),
                    () -> assertThat(action.received).as("events delivered in all, the last 2 replays after the resume")
                            .containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e1", "e2", "e3", "e1", "e2", "e3")
            );
        } finally {
            history.releaseAll();
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_replay_launched_after_the_wrapped_start_of_a_successful_start_returned_delivers_everything_without_a_resume() throws Exception {
        RunReportingModel wrapped = new RunReportingModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, history);
        try {
            // Given a takeover paused while it was only proposed, and a second subscription with a proposal of its
            // own, which a start decides after the first
            catchup.subscribe(LATER_ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty())
                    .waitUntilStarted().block(DEADLINE);
            HistoryLossHandling.TakeOver takeOver = proposeATakeOverAndPauseIt(wrapped, catchup);
            report(wrapped, LATER_ID, wrapped.positionOf(LATER_ID));
            history.hold("e1");

            // When a start(true) clears that pause once its wrapped start returned, and the takeover launches before
            // the start returned
            AtomicReference<@Nullable Throwable> startFailure = new AtomicReference<>();
            Thread start = new Thread(() -> startFailure.set(catchThrowable(() -> catchup.start(true))), "start");
            start.setDaemon(true);
            CountDownLatch decidingLater = new CountDownLatch(1);
            CountDownLatch decideLater = new CountDownLatch(1);
            wrapped.beforeTheNextStart = () -> wrapped.beforeLatestRun = id -> {
                if (Thread.currentThread() == start && id.equals(LATER_ID)) {
                    decidingLater.countDown();
                    awaitInside(decideLater, "the decision of " + LATER_ID + " was never released");
                }
            };
            Thread release;
            try {
                start.start();
                awaitLatch(decidingLater, "the start never decided " + LATER_ID);
                takeOver.afterPause().run();
                assertThat(catchup.isCatchingUp(ID)).as("whether the takeover replay launched during the start").isTrue();
                release = releaseOnAnotherThread("e1");
                history.settleAfter("e1");
            } finally {
                decideLater.countDown();
            }
            start.join(DEADLINE.toMillis());
            release.join(DEADLINE.toMillis());
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(startFailure.get()).as("what the start throws").isNull(),
                    () -> assertThat(action.received).as("events delivered with no resume").containsExactly("e1", "e2", "e3"),
                    () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isFalse(),
                    () -> assertThat(catchup.isRunning(ID)).as("whether the subscription is running").isTrue(),
                    () -> assertThat(wrapped.isPaused(ID)).as("whether the wrapped model holds it paused").isFalse()
            );
        } finally {
            history.releaseAll();
            catchup.shutdown();
        }
    }

    private void subscribeAndHandOver(ReactorStreamCatchupSubscriptionModel catchup) throws InterruptedException {
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), action)
                .waitUntilStarted().block(DEADLINE);
        awaitNoReplayInFlight(catchup);
    }

    // Takes over from the origin, which the loss of the live start as the subscription opened counts as a replay run
    // again. The history loses the live start after each of the first 2 replays, and the subscription is paused as the
    // second of those is found, so the replay run again for the last time holds its first event.
    // laterLiveStartHolds answers for every live start read after those 2.
    private void pauseOnTheLastReplayAgain(RunReportingModel wrapped, ReactorStreamCatchupSubscriptionModel catchup,
                                           Predicate<Checkpoint> laterLiveStartHolds) throws InterruptedException {
        subscribeAndHandOver(catchup);
        history.append("e1", "e2", "e3");
        HistoryLossHandling.TakeOver takeOver = report(wrapped, ID, wrapped.positionOf(ID));
        wrapped.pauseSubscription(ID);
        Set<Checkpoint> readBeforeTheTakeOver = Set.copyOf(wrapped.issued);
        Set<Checkpoint> lost = ConcurrentHashMap.newKeySet();
        CountDownLatch paused = new CountDownLatch(1);
        wrapped.resumableFrom = checkpoint -> {
            if (readBeforeTheTakeOver.contains(checkpoint)) {
                return true;
            }
            if (lost.contains(checkpoint)) {
                return false;
            }
            if (lost.size() < 2) {
                lost.add(checkpoint);
                if (lost.size() == 2) {
                    catchup.pauseSubscription(ID);
                    paused.countDown();
                }
                return false;
            }
            return laterLiveStartHolds.test(checkpoint);
        };
        takeOver.afterPause().run();
        awaitLatch(paused, "the subscription was never paused");
        // Nothing reports that an event is held, so the last replay is given time to reach its first one
        Thread.sleep(SETTLE.toMillis());
    }

    // Hands over, reports the loss of the live start without committing the takeover, has the wrapped model pause the
    // subscription for it, and pauses the subscription in the catch-up
    private HistoryLossHandling.TakeOver proposeATakeOverAndPauseIt(RunReportingModel wrapped, ReactorStreamCatchupSubscriptionModel catchup) throws InterruptedException {
        wrapped.refusesToPauseWhatItHoldsPaused = true;
        subscribeAndHandOver(catchup);
        history.append("e1", "e2", "e3");
        HistoryLossHandling.TakeOver takeOver = report(wrapped, ID, wrapped.positionOf(ID));
        wrapped.pauseSubscription(ID);
        catchup.pauseSubscription(ID);
        return takeOver;
    }

    private static HistoryLossHandling.TakeOver report(RunReportingModel wrapped, String subscriptionId, Checkpoint lostFrom) {
        Run run = new Run();
        wrapped.latestRuns.put(subscriptionId, run);
        HistoryLossHandling handling = requireNonNull(wrapped.runBound).handleHistoryLoss(subscriptionId, lostFrom, run);
        assertThat(handling).as("what the catch-up answers the report").isInstanceOf(HistoryLossHandling.TakeOver.class);
        return (HistoryLossHandling.TakeOver) handling;
    }

    // Releasing a held read can run the replay, and the action, on the releasing thread
    private Thread releaseOnAnotherThread(String eventId) {
        Thread thread = new Thread(() -> history.release(eventId), "release-" + eventId);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void awaitLatch(CountDownLatch latch, String failure) throws InterruptedException {
        assertThat(latch.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)).as(failure).isTrue();
    }

    private static void awaitInside(CountDownLatch latch, String failure) {
        try {
            if (!latch.await(BLOCKED_DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError(failure);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure, e);
        }
    }

    // A history whose read of a held event waits until the test releases it
    static final class GatedHistory implements UnscopedPositionOrderedReader {
        private final List<CloudEvent> events = new CopyOnWriteArrayList<>();
        private final Map<String, Gate> gates = new ConcurrentHashMap<>();

        void append(String... eventIds) {
            for (String eventId : eventIds) {
                events.add(OccurrentCloudEventExtension.withPosition(
                        CloudEventBuilder.v1().withId(eventId).withSource(URI.create("urn:test")).withType("type").build(), events.size() + 1));
            }
        }

        void hold(String eventId) {
            gates.put(eventId, new Gate());
        }

        void release(String eventId) {
            requireNonNull(gates.get(eventId), eventId + " is not held").open.tryEmitEmpty();
        }

        void releaseAll() {
            gates.values().forEach(gate -> gate.open.tryEmitEmpty());
        }

        void awaitRead(String eventId) throws InterruptedException {
            awaitLatch(requireNonNull(gates.get(eventId)).read, "the replay never read " + eventId);
        }

        boolean handedToTheReplay(String eventId) {
            return requireNonNull(gates.get(eventId), eventId + " is not held").taken.getCount() == 0;
        }

        // Waits for a released event to have been handed to the replay, and then for what that leads to. A replay that
        // holds a pause need not read at all, so an event that is never handed over is not a failure
        void settleAfter(String eventId) {
            try {
                requireNonNull(gates.get(eventId)).taken.await(2, TimeUnit.SECONDS);
                Thread.sleep(SETTLE.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while the replay settled after " + eventId, e);
            }
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Flux.defer(() -> Flux.fromIterable(events)
                    .filter(event -> {
                        long position = OccurrentCloudEventExtension.getPosition(event);
                        return (range.afterPosition().isEmpty() || position > range.afterPosition().getAsLong())
                                && (range.upToPosition().isEmpty() || position <= range.upToPosition().getAsLong());
                    })
                    .concatMap(this::once));
        }

        private Mono<CloudEvent> once(CloudEvent event) {
            Gate gate = gates.get(event.getId());
            if (gate == null) {
                return Mono.just(event);
            }
            return Mono.defer(() -> {
                gate.read.countDown();
                return gate.open.asMono().thenReturn(event).doOnNext(__ -> gate.taken.countDown());
            });
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.fromSupplier(() -> (long) events.size());
        }

        @Override
        public boolean writesPosition() {
            return true;
        }

        private static final class Gate {
            final Sinks.Empty<Void> open = Sinks.empty();
            final CountDownLatch read = new CountDownLatch(1);
            final CountDownLatch taken = new CountDownLatch(1);
        }
    }

    // Records the id of every event, and blocks on the event it is told to block on until released
    static final class RecordingAction implements Function<CloudEvent, Mono<Void>> {
        private volatile @Nullable String blocksOn;
        final List<String> received = new CopyOnWriteArrayList<>();
        final CountDownLatch blocked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch returned = new CountDownLatch(1);

        void blockOn(String eventId) {
            blocksOn = eventId;
        }

        @Override
        public Mono<Void> apply(CloudEvent cloudEvent) {
            return Mono.fromRunnable(() -> {
                received.add(cloudEvent.getId());
                if (cloudEvent.getId().equals(blocksOn) && blocked.getCount() > 0) {
                    blocked.countDown();
                    awaitInside(release, "the action was never released");
                    returned.countDown();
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

    // Keeps the listener the catch-up adds, so the test reports a loss for a run of its choosing
    private static final class RunReportingModel extends IntrospectableLosingLiveStartModel implements NativeRuns {
        volatile @Nullable RunBoundHistoryLossListener runBound;
        // The run each subscription was last opened in, which a start that resumes it replaces
        final Map<String, NativeRun> latestRuns = new ConcurrentHashMap<>();
        // Run once, on the thread of the next start(..), before it resumes what it holds paused
        volatile Runnable beforeTheNextStart = () -> {
        };

        // Run on the thread of every latestRun(..) before it answers
        volatile Consumer<String> beforeLatestRun = id -> {
        };

        // Answers canResumeFrom(..) on the thread that asks
        volatile Predicate<Checkpoint> resumableFrom = checkpoint -> true;

        @Override
        public Mono<Boolean> canResumeFrom(Checkpoint checkpoint) {
            return Mono.fromCallable(() -> resumableFrom.test(checkpoint));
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
