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

package org.occurrent.dsl.projection.blocking;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ReplayAware;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * What the wait of {@link CatchupProjectionFeed#catchUp()} for {@link CatchupProjectionFeed#liveFeedReady()} holds up
 * meanwhile, and what it logs while it goes on (ADR 189).
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupProjectionFeedLiveFeedReadyTest {

    record Counted(String eventId) {
    }

    private static final String FEED_ID = "counter";
    // How long a call is seen to keep waiting before the wait is taken to hold
    private static final Duration GRACE_PERIOD = Duration.ofMillis(300);

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final List<Thread> threads = new ArrayList<>();

    @AfterEach
    void endTheThreads() throws InterruptedException {
        for (Thread thread : threads) {
            thread.interrupt();
            thread.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_go_live_called_while_catch_up_waits_for_the_live_feed_waits_too_and_both_end_once_the_live_feed_is_ready_with_the_history_replayed() {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        MaterializedView<Counted> view = event -> folded.add(event.eventId());
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, null);
        Called catchUp = callOnAnotherThread("waiting-catch-up", feed::catchUp);
        awaitIn(catchUp, "awaitPass");

        try {
            // When
            Called goLive = callOnAnotherThread("go-live", feed::goLive);

            // Then
            await().during(GRACE_PERIOD).atMost(GRACE_PERIOD.plusSeconds(10)).untilAsserted(() -> {
                assertThat(goLive.thread().isAlive()).as("goLive() still waiting while the live feed is not ready").isTrue();
                assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting while the live feed is not ready").isTrue();
            });
            assertThat(folded).as("events folded while the live feed is not ready").isEmpty();

            // When
            feed.liveFeedReady();

            // Then
            await().atMost(10, SECONDS).untilAsserted(() -> {
                assertThat(goLive.thread().isAlive()).as("goLive() still waiting once the live feed is ready").isFalse();
                assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting once the live feed is ready").isFalse();
            });
            assertThat(goLive.failure()).as("what goLive() threw").isNull();
            assertThat(catchUp.failure()).as("what catchUp() threw").isNull();
            assertThat(folded).as("events folded once the live feed is ready").containsExactly("1");
        } finally {
            if (!feed.isLiveFeedReady()) {
                feed.liveFeedReady();
            }
        }
    }

    // The fold of "2" calls catchUp() while the fence is closed. The handover defers a call made from a fold only once
    // handover.catchUp(..) is entered, so a wait before it would hold the delivery thread inside the fold.
    @Test
    void accept_or_defer_returns_while_the_live_feed_is_not_ready_when_the_fold_asks_for_a_catch_up_and_the_history_is_replayed_once_it_is_ready() {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("2")) {
                feedRef.get().catchUp();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, null);
        feedRef.set(feed);
        feed.goLive();
        FutureTask<RoutingOutcome> accepting = new FutureTask<>(() -> feed.acceptOrDefer(new Counted("2")));
        Thread thread = new Thread(accepting, "accept-or-defer-caller");
        threads.add(thread);

        try {
            // When
            thread.start();

            // Then
            assertThat(accepting).as("acceptOrDefer while the live feed is not ready")
                    .succeedsWithin(Duration.ofSeconds(5)).isEqualTo(RoutingOutcome.DELIVERED);
            assertThat(folded).as("events folded while the live feed is not ready").containsExactly("2");
        } finally {
            if (!feed.isLiveFeedReady()) {
                feed.liveFeedReady();
            }
        }
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(folded).as("events folded once the live feed is ready").containsExactly("2", "1"));
    }

    @Test
    void a_catch_up_that_waits_for_the_live_feed_logs_a_warning_that_names_the_feed_and_live_feed_ready_after_the_warning_interval() {
        // Given
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger feedLog = (Logger) LoggerFactory.getLogger(CatchupProjectionFeed.class);
        feedLog.addAppender(appender);
        try {
            MaterializedView<Counted> ignoringView = event -> {
            };
            CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, ignoringView, Filter.all(), store, converter, Counted::eventId, null);

            // When
            callOnAnotherThread("waiting-catch-up", feed::catchUp);

            // Then
            await().atMost(LiveFeedFence.WARNING_INTERVAL.plusSeconds(20)).untilAsserted(() -> assertThat(warnings(appender)).as("warnings logged while the catch-up waits").isNotEmpty());
            assertThat(warnings(appender)).first().asString().contains("projection feed " + FEED_ID, "liveFeedReady()", LiveFeedFence.RETRY_CALLBACK_WARNING);
        } finally {
            feedLog.detachAppender(appender);
            appender.stop();
        }
    }

    // The second call counts the stops after the stop and then queues for the waiting replay's turn. It is not part of
    // that replay, so it must not keep the replay waiting once it has returned.
    @Test
    void a_stop_ends_the_wait_for_the_live_feed_when_a_catch_up_asked_for_after_the_stop_was_interrupted_while_queued_behind_it() throws InterruptedException {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        MaterializedView<Counted> view = event -> folded.add(event.eventId());
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, marker);
        Called waiting = callOnAnotherThread("waiting-catch-up", feed::catchUp);
        awaitIn(waiting, "awaitPass");

        try {
            // When
            feed.stopCatchUp();
            Called queued = callOnAnotherThread("queued-catch-up", feed::catchUp);
            // Queued for the turn, or waiting at the fence for its own replay once the stopped one gave the turn up
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(Arrays.stream(queued.thread().getStackTrace()).map(StackTraceElement::getMethodName))
                    .as("methods the queued-catch-up thread is in").containsAnyOf("awaitLiveDeliveriesUnderLock", "awaitPass"));
            queued.thread().interrupt();
            queued.thread().join(Duration.ofSeconds(10));
            waiting.thread().join(Duration.ofSeconds(10));

            // Then
            assertThat(waiting.thread().isAlive()).as("catchUp() still waiting for the live feed after the stop").isFalse();
            assertThat(waiting.failure()).as("what the stopped catchUp() threw").isNull();
            assertThat(folded).as("events folded by the stopped catch-up").isEmpty();
            assertThat(marker.exists(FEED_ID)).as("marker written by the stopped catch-up").isFalse();
        } finally {
            feed.stopCatchUp();
        }
    }

    // A return would read as a catch-up that ran, so a caller that records a returned catch-up as live never retries it
    @Test
    void a_catch_up_interrupted_while_it_waits_for_a_catch_up_already_running_throws_and_leaves_the_thread_interrupted() throws InterruptedException {
        // Given
        MaterializedView<Counted> ignoringView = event -> {
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, ignoringView, Filter.all(), store, converter, Counted::eventId, null);
        Called running = callOnAnotherThread("running-catch-up", feed::catchUp);
        awaitIn(running, "awaitPass");
        AtomicBoolean interruptedWhenThrown = new AtomicBoolean();
        Called queued = callOnAnotherThread("queued-catch-up", () -> {
            try {
                feed.catchUp();
            } catch (IllegalStateException e) {
                interruptedWhenThrown.set(Thread.currentThread().isInterrupted());
                throw e;
            }
        });
        awaitIn(queued, "awaitLiveDeliveriesUnderLock");

        try {
            // When
            queued.thread().interrupt();
            queued.thread().join(Duration.ofSeconds(10));

            // Then
            assertThat(queued.thread().isAlive()).as("catchUp() still waiting for the running catch-up after the interrupt").isFalse();
            assertThat(queued.failure()).as("what the interrupted catchUp() threw").isInstanceOf(IllegalStateException.class);
            assertThat(interruptedWhenThrown).as("thread interrupted when catchUp() threw").isTrue();
            assertThat(running.thread().isAlive()).as("running catch-up still waiting for the live feed").isTrue();
        } finally {
            feed.stopCatchUp();
        }
    }

    // The wait is for a live copy of the replayed "1" held in ReplayAware.alreadyDeliveredByReplay(..). That copy
    // applies no key, so the interrupted catch-up drains on its own thread, where the fold of "2" clears the flag. A
    // feed that read the flag after that would return as a catch-up that ran.
    @Test
    void a_catch_up_interrupted_while_it_waits_for_a_live_delivery_throws_and_leaves_the_thread_interrupted_when_the_fold_of_a_buffered_event_clears_the_interrupt() throws InterruptedException {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("history"), new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch liveCopyReported = new CountDownLatch(1);
        CountDownLatch liveCopyMayReturn = new CountDownLatch(1);
        AtomicReference<Thread> bufferedEventFoldedOn = new AtomicReference<>();
        AtomicBoolean bufferedEventFoldFoundInterrupt = new AtomicBoolean();
        MaterializedView<Counted> view = new HeldReplayCopyView(event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("2")) {
                bufferedEventFoldedOn.set(Thread.currentThread());
                bufferedEventFoldFoundInterrupt.set(Thread.interrupted());
            }
        }, () -> {
            liveCopyReported.countDown();
            awaitLatch(liveCopyMayReturn);
        });
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feed.catchUp();
        // So the next catchUp() replays rather than finding the feed caught up
        marker.delete(FEED_ID);
        callOnAnotherThread("live-delivery", () -> feed.acceptAndWait(new Counted("1")));
        assertThat(awaitLatch(liveCopyReported)).as("live copy of the replayed event reported to the view").isTrue();
        AtomicBoolean interruptedWhenThrown = new AtomicBoolean();
        Called catchUp = callOnAnotherThread("interrupted-catch-up", () -> {
            try {
                feed.catchUp();
            } catch (IllegalStateException e) {
                interruptedWhenThrown.set(Thread.currentThread().isInterrupted());
                throw e;
            }
        });

        try {
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.thread().getState()).as("state of the catch-up thread").isEqualTo(Thread.State.WAITING));
            Called buffering = callOnAnotherThread("buffered-delivery", () -> feed.acceptAndWait(new Counted("2")));
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(buffering.thread().getState()).as("state of the thread feeding the second event").isEqualTo(Thread.State.WAITING));

            // When
            catchUp.thread().interrupt();
            // Released once the call returned, so the end of the live copy cannot wake the wait before the interrupt does
            catchUp.thread().join(Duration.ofSeconds(10));
            liveCopyMayReturn.countDown();

            // Then
            assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting for the live delivery after the interrupt").isFalse();
            assertThat(catchUp.failure()).as("what the interrupted catchUp() threw").isInstanceOf(IllegalStateException.class);
            assertThat(bufferedEventFoldedOn.get()).as("thread the buffered event was folded on").isSameAs(catchUp.thread());
            assertThat(bufferedEventFoldFoundInterrupt).as("interrupt found by the fold of the buffered event").isTrue();
            assertThat(interruptedWhenThrown).as("thread interrupted when catchUp() threw").isTrue();
            assertThat(folded).as("events folded, the history only by the catch-up before the interrupted one").containsExactly("history", "1", "2");
            assertThat(marker.exists(FEED_ID)).as("marker written by the interrupted catch-up").isFalse();
        } finally {
            liveCopyMayReturn.countDown();
        }
    }

    // The wait is for a live copy of the replayed "1" held in ReplayAware.alreadyDeliveredByReplay(..), so the
    // interrupted call drains on its own thread. The fold of "2" clears the flag there and asks for a catch-up. Nothing
    // ran that replay, so the history stayed unfolded until another call came into the feed.
    @Test
    void a_catch_up_interrupted_while_it_waits_for_a_live_delivery_still_replays_the_catch_up_a_buffered_fold_asked_for_when_the_feed_is_ready() throws InterruptedException {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("history"), new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch liveCopyReported = new CountDownLatch(1);
        CountDownLatch liveCopyMayReturn = new CountDownLatch(1);
        AtomicReference<Thread> bufferedEventFoldedOn = new AtomicReference<>();
        AtomicReference<Throwable> nestedCatchUpFailure = new AtomicReference<>();
        AtomicBoolean nestedCatchUpAsked = new AtomicBoolean();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = new HeldReplayCopyView(event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("2") && nestedCatchUpAsked.compareAndSet(false, true)) {
                bufferedEventFoldedOn.set(Thread.currentThread());
                Thread.interrupted();
                try {
                    feedRef.get().catchUp();
                } catch (Throwable t) {
                    nestedCatchUpFailure.set(t);
                }
            }
        }, () -> {
            liveCopyReported.countDown();
            awaitLatch(liveCopyMayReturn);
        });
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, marker);
        feedRef.set(feed);
        feed.liveFeedReady();
        feed.catchUp();
        // So the next catchUp() replays rather than finding the feed caught up
        marker.delete(FEED_ID);
        callOnAnotherThread("live-delivery", () -> feed.acceptAndWait(new Counted("1")));
        assertThat(awaitLatch(liveCopyReported)).as("live copy of the replayed event reported to the view").isTrue();
        AtomicBoolean interruptedWhenThrown = new AtomicBoolean();
        Called catchUp = callOnAnotherThread("interrupted-catch-up", () -> {
            try {
                feed.catchUp();
            } catch (IllegalStateException e) {
                interruptedWhenThrown.set(Thread.currentThread().isInterrupted());
                throw e;
            }
        });

        try {
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.thread().getState()).as("state of the catch-up thread").isEqualTo(Thread.State.WAITING));
            Called buffering = callOnAnotherThread("buffered-delivery", () -> feed.acceptAndWait(new Counted("2")));
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(buffering.thread().getState()).as("state of the thread feeding the second event").isEqualTo(Thread.State.WAITING));

            // When
            catchUp.thread().interrupt();
            // Released once the call returned, so the end of the live copy cannot wake the wait before the interrupt does
            catchUp.thread().join(Duration.ofSeconds(10));
            liveCopyMayReturn.countDown();

            // Then
            assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting for the live delivery after the interrupt").isFalse();
            assertThat(catchUp.failure()).as("what the interrupted catchUp() threw").isInstanceOf(IllegalStateException.class);
            assertThat(interruptedWhenThrown).as("thread interrupted when catchUp() threw").isTrue();
            assertThat(bufferedEventFoldedOn.get()).as("thread the buffered event was folded on").isSameAs(catchUp.thread());
            assertThat(nestedCatchUpFailure.get()).as("what the catchUp() asked for by the fold threw").isNull();
            await().atMost(10, SECONDS).untilAsserted(() -> {
                assertThat(folded).as("history folds, the second by the catch-up the fold asked for").filteredOn("history"::equals).hasSize(2);
                assertThat(marker.exists(FEED_ID)).as("marker written by the catch-up the fold asked for").isTrue();
            });
        } finally {
            liveCopyMayReturn.countDown();
            if (!feed.isLiveFeedReady()) {
                feed.liveFeedReady();
            }
            feed.stopCatchUp();
        }
    }

    // Same ask with the fence still shut. The interrupted call leaves the go-live to the end of the fold of "1", whose
    // drain folds "2" on a thread of its own, and liveFeedReady() then lets the replay that fold asked for run.
    @Test
    void a_catch_up_interrupted_while_it_waits_for_a_live_delivery_throws_at_once_and_replays_the_catch_up_a_buffered_fold_asked_for_once_the_feed_is_ready() throws InterruptedException {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("history"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch firstFoldStarted = new CountDownLatch(1);
        CountDownLatch firstFoldMayEnd = new CountDownLatch(1);
        AtomicReference<Thread> bufferedEventFoldedOn = new AtomicReference<>();
        AtomicReference<Throwable> nestedCatchUpFailure = new AtomicReference<>();
        AtomicBoolean nestedCatchUpAsked = new AtomicBoolean();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("1")) {
                firstFoldStarted.countDown();
                awaitLatch(firstFoldMayEnd);
            } else if (event.eventId().equals("2") && nestedCatchUpAsked.compareAndSet(false, true)) {
                bufferedEventFoldedOn.set(Thread.currentThread());
                Thread.interrupted();
                try {
                    feedRef.get().catchUp();
                } catch (Throwable t) {
                    nestedCatchUpFailure.set(t);
                }
            }
        };
        List<Thread> markerReadersOnceAsked = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = markerRecordingItsReaders(nestedCatchUpAsked, markerReadersOnceAsked);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, marker);
        feedRef.set(feed);
        feed.goLive();
        callOnAnotherThread("live-delivery", () -> feed.acceptAndWait(new Counted("1")));
        assertThat(awaitLatch(firstFoldStarted)).as("first live event reached its fold").isTrue();
        AtomicBoolean interruptedWhenThrown = new AtomicBoolean();
        Called catchUp = callOnAnotherThread("interrupted-catch-up", () -> {
            try {
                feed.catchUp();
            } catch (IllegalStateException e) {
                interruptedWhenThrown.set(Thread.currentThread().isInterrupted());
                throw e;
            }
        });

        try {
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.thread().getState()).as("state of the catch-up thread").isEqualTo(Thread.State.WAITING));
            Called buffering = callOnAnotherThread("buffered-delivery", () -> feed.acceptAndWait(new Counted("2")));
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(buffering.thread().getState()).as("state of the thread feeding the second event").isEqualTo(Thread.State.WAITING));

            // When
            catchUp.thread().interrupt();
            catchUp.thread().join(Duration.ofSeconds(10));

            // Then
            assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting for the live delivery after the interrupt").isFalse();
            assertThat(catchUp.failure()).as("what the interrupted catchUp() threw").isInstanceOf(IllegalStateException.class);
            assertThat(interruptedWhenThrown).as("thread interrupted when catchUp() threw").isTrue();
            assertThat(bufferedEventFoldedOn.get()).as("thread the buffered event was folded on while the first fold runs").isNull();

            // When
            firstFoldMayEnd.countDown();

            // Then
            awaitFoldedOnOwedGoLive(bufferedEventFoldedOn);
            awaitAnyIn(markerReadersOnceAsked, "awaitPass");
            assertThat(nestedCatchUpFailure.get()).as("what the catchUp() asked for by the fold threw").isNull();
            assertThat(folded).as("events folded while the live feed is not ready").doesNotContain("history");
            assertThat(marker.exists(FEED_ID)).as("marker written while the live feed is not ready").isFalse();

            // When
            feed.liveFeedReady();

            // Then
            await().atMost(10, SECONDS).untilAsserted(() -> {
                assertThat(folded).as("events folded once the live feed is ready").contains("history");
                assertThat(marker.exists(FEED_ID)).as("marker written once the live feed is ready").isTrue();
            });
        } finally {
            firstFoldMayEnd.countDown();
            if (!feed.isLiveFeedReady()) {
                feed.liveFeedReady();
            }
            feed.stopCatchUp();
        }
    }

    // The interrupt reaches the fence wait of a catch-up on a live feed. It abandons its replay and drains the buffer on
    // its own thread, where the fold of "2" clears the flag and asks for a catch-up that nothing then ran.
    @Test
    void a_catch_up_interrupted_at_the_live_feed_wait_throws_at_once_and_replays_the_catch_up_a_buffered_fold_asked_for_once_the_feed_is_ready() throws InterruptedException {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("history"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> bufferedEventFoldedOn = new AtomicReference<>();
        AtomicReference<Throwable> nestedCatchUpFailure = new AtomicReference<>();
        AtomicBoolean nestedCatchUpAsked = new AtomicBoolean();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("2") && nestedCatchUpAsked.compareAndSet(false, true)) {
                bufferedEventFoldedOn.set(Thread.currentThread());
                Thread.interrupted();
                try {
                    feedRef.get().catchUp();
                } catch (Throwable t) {
                    nestedCatchUpFailure.set(t);
                }
            }
        };
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, marker);
        feedRef.set(feed);
        feed.goLive();
        AtomicBoolean interruptedWhenThrown = new AtomicBoolean();
        Called catchUp = callOnAnotherThread("interrupted-catch-up", () -> {
            try {
                feed.catchUp();
            } catch (IllegalStateException e) {
                interruptedWhenThrown.set(Thread.currentThread().isInterrupted());
                throw e;
            }
        });

        try {
            // The fence logs a warning every 10 seconds, so the wait may park with a timeout
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.thread().getState()).as("state of the catch-up thread")
                    .isIn(Thread.State.WAITING, Thread.State.TIMED_WAITING));
            Called buffering = callOnAnotherThread("buffered-delivery", () -> feed.acceptAndWait(new Counted("2")));
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(buffering.thread().getState()).as("state of the thread feeding the event behind the replay").isEqualTo(Thread.State.WAITING));

            // When
            catchUp.thread().interrupt();
            catchUp.thread().join(Duration.ofSeconds(10));

            // Then
            assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting for the live feed after the interrupt").isFalse();
            assertThat(catchUp.failure()).as("what the interrupted catchUp() threw").isInstanceOf(IllegalStateException.class);
            assertThat(interruptedWhenThrown).as("thread interrupted when catchUp() threw").isTrue();
            assertThat(bufferedEventFoldedOn.get()).as("thread the buffered event was folded on").isSameAs(catchUp.thread());
            assertThat(nestedCatchUpFailure.get()).as("what the catchUp() asked for by the fold threw").isNull();
            assertThat(folded).as("events folded while the live feed is not ready").doesNotContain("history");
            assertThat(marker.exists(FEED_ID)).as("marker written while the live feed is not ready").isFalse();

            // When
            feed.liveFeedReady();

            // Then
            await().atMost(10, SECONDS).untilAsserted(() -> {
                assertThat(folded).as("events folded once the live feed is ready").contains("history");
                assertThat(marker.exists(FEED_ID)).as("marker written once the live feed is ready").isTrue();
            });
        } finally {
            if (!feed.isLiveFeedReady()) {
                feed.liveFeedReady();
            }
            feed.stopCatchUp();
        }
    }

    // The fold of "2" asks for a catch-up before liveFeedReady() is called. That fold runs on the thread the go-live is
    // owed to once the fold of "1" ends, so the replay it asks for waits for liveFeedReady() on a thread of its own and
    // the interrupted call reports the interrupt at once
    @Test
    void a_catch_up_interrupted_while_it_waits_for_a_live_delivery_throws_at_once_and_the_catch_up_a_fold_on_the_owed_go_live_asks_for_waits_for_the_feed_to_be_ready() {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("history"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch firstFoldStarted = new CountDownLatch(1);
        CountDownLatch firstFoldMayEnd = new CountDownLatch(1);
        AtomicReference<Thread> bufferedEventFoldedOn = new AtomicReference<>();
        AtomicReference<Throwable> nestedCatchUpFailure = new AtomicReference<>();
        AtomicBoolean nestedCatchUpAsked = new AtomicBoolean();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("1")) {
                firstFoldStarted.countDown();
                awaitLatch(firstFoldMayEnd);
            } else if (event.eventId().equals("2") && nestedCatchUpAsked.compareAndSet(false, true)) {
                bufferedEventFoldedOn.set(Thread.currentThread());
                Thread.interrupted();
                try {
                    feedRef.get().catchUp();
                } catch (Throwable t) {
                    nestedCatchUpFailure.set(t);
                }
            }
        };
        List<Thread> markerReadersOnceAsked = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = markerRecordingItsReaders(nestedCatchUpAsked, markerReadersOnceAsked);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, marker);
        feedRef.set(feed);
        feed.goLive();
        callOnAnotherThread("live-delivery", () -> feed.acceptAndWait(new Counted("1")));
        assertThat(awaitLatch(firstFoldStarted)).as("first live event reached its fold").isTrue();
        AtomicBoolean interruptedWhenThrown = new AtomicBoolean();
        Called catchUp = callOnAnotherThread("interrupted-catch-up", () -> {
            try {
                feed.catchUp();
            } catch (IllegalStateException e) {
                interruptedWhenThrown.set(Thread.currentThread().isInterrupted());
                throw e;
            }
        });

        try {
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.thread().getState()).as("state of the catch-up thread").isEqualTo(Thread.State.WAITING));
            Called buffering = callOnAnotherThread("buffered-delivery", () -> feed.acceptAndWait(new Counted("2")));
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(buffering.thread().getState()).as("state of the thread feeding the second event").isEqualTo(Thread.State.WAITING));

            // When
            catchUp.thread().interrupt();
            join(catchUp.thread());

            // Then
            assertThat(catchUp.thread().isAlive()).as("catchUp() still waiting after the interrupt").isFalse();
            assertThat(catchUp.failure()).as("what the interrupted catchUp() threw").isInstanceOf(IllegalStateException.class);
            assertThat(interruptedWhenThrown).as("thread interrupted when catchUp() threw").isTrue();
            assertThat(bufferedEventFoldedOn.get()).as("thread the buffered event was folded on while the first fold runs").isNull();

            // When
            firstFoldMayEnd.countDown();

            // Then
            awaitFoldedOnOwedGoLive(bufferedEventFoldedOn);
            awaitAnyIn(markerReadersOnceAsked, "awaitPass");
            assertThat(nestedCatchUpFailure.get()).as("what the catchUp() asked for by the fold threw").isNull();
            assertThat(folded).as("events folded before the live feed is ready").doesNotContain("history");
            assertThat(marker.exists(FEED_ID)).as("marker written before the live feed is ready").isFalse();

            // When
            feed.liveFeedReady();
            feed.acceptAndWait(new Counted("3"));

            // Then
            await().atMost(10, SECONDS).untilAsserted(() -> {
                assertThat(folded).as("events folded once the live feed is ready").contains("history");
                assertThat(marker.exists(FEED_ID)).as("marker written once the live feed is ready").isTrue();
            });
        } finally {
            firstFoldMayEnd.countDown();
            if (!feed.isLiveFeedReady()) {
                feed.liveFeedReady();
            }
            feed.stopCatchUp();
        }
    }

    private static void join(Thread thread) {
        try {
            thread.join(Duration.ofSeconds(10));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean awaitLatch(CountDownLatch latch) {
        try {
            return latch.await(10, SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // The appender appends while holding its own monitor, so the copy is taken under it
    private static List<String> warnings(ListAppender<ILoggingEvent> appender) {
        synchronized (appender) {
            return appender.list.stream()
                    .filter(event -> event.getLevel() == Level.WARN)
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList();
        }
    }

    // The go-live a catch-up interrupted next to a live fold owes is run on a thread of its own once that fold ends
    private static void awaitFoldedOnOwedGoLive(AtomicReference<Thread> foldedOn) {
        await().atMost(10, SECONDS).untilAsserted(() -> {
            assertThat(foldedOn.get()).as("thread the buffered event was folded on").isNotNull();
            assertThat(foldedOn.get().getName()).as("name of the thread the buffered event was folded on").startsWith("occurrent-owed-go-live-");
        });
    }

    // The stack, because the thread is parked in the method that waits and nothing it can be asked for says so
    private static void awaitIn(Called called, String method) {
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(Arrays.stream(called.thread().getStackTrace()).map(StackTraceElement::getMethodName))
                .as("methods the " + called.thread().getName() + " thread is in").contains(method));
    }

    // A catch-up the fold asked for reads the marker before it waits for liveFeedReady(), on whichever thread the
    // handover runs it on
    private static CheckpointStorage markerRecordingItsReaders(AtomicBoolean asked, List<Thread> readersOnceAsked) {
        return new InMemoryCheckpointStorage() {
            @Override
            public boolean exists(String subscriptionId) {
                if (asked.get()) {
                    readersOnceAsked.add(Thread.currentThread());
                }
                return super.exists(subscriptionId);
            }
        };
    }

    // The stack, like awaitIn(..), for threads the test did not start
    private static void awaitAnyIn(List<Thread> threads, String method) {
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(threads.stream()
                .flatMap(thread -> Arrays.stream(thread.getStackTrace()))
                .map(StackTraceElement::getMethodName))
                .as("methods the threads that read the marker once the fold asked for a catch-up are in").contains(method));
    }

    private Called callOnAnotherThread(String name, Runnable call) {
        Called called = new Called(name, call);
        threads.add(called.thread());
        called.thread().start();
        return called;
    }

    private static final class Called {
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Thread thread;

        Called(String name, Runnable call) {
            this.thread = new Thread(() -> {
                try {
                    call.run();
                } catch (Throwable t) {
                    failure.set(t);
                }
            }, name);
        }

        Thread thread() {
            return thread;
        }

        Throwable failure() {
            return failure.get();
        }
    }

    // Runs reportedAlreadyDelivered where the feed reports a live copy of a replayed event, so a test can hold a live
    // delivery that applies no key
    private record HeldReplayCopyView(MaterializedView<Counted> folds, Runnable reportedAlreadyDelivered) implements MaterializedView<Counted>, ReplayAware {
        @Override
        public void update(Counted event) {
            folds.update(event);
        }

        @Override
        public void replayStarted() {
        }

        @Override
        public void replayCompleted() {
        }

        @Override
        public void replayAbandoned() {
        }

        @Override
        public void alreadyDeliveredByReplay(EventMetadata metadata) {
            reportedAlreadyDelivered.run();
        }
    }
}
