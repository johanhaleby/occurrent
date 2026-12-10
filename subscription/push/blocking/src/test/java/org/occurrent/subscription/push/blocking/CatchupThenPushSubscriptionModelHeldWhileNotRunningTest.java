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

package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.occurrent.condition.Condition.eq;

/**
 * An event fed through {@link PushSubscriptionModel#accept(CloudEvent)} to a caught-up subscription while the model is
 * stopped or the subscription paused is held by its handover, and the drain {@code start(true)} or
 * {@code resumeSubscription(id)} launches delivers it once, in feed order. Each race below is entered with latches,
 * on the store listener, the handler or the subscription filter, never with a sleep.
 */
class CatchupThenPushSubscriptionModelHeldWhileNotRunningTest {

    private static final String ID = "proj";

    @Test
    void an_event_whose_writer_stalled_before_notifying_until_after_a_stop_is_held_and_delivered_once_after_start() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CountDownLatch aCommitted = new CountDownLatch(1);
        CountDownLatch releaseA = new CountDownLatch(1);
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            if (events.getFirst().getId().equals("A")) {
                aCommitted.countDown();
                await(releaseA);
            }
            feed.accept((Iterable<CloudEvent>) events);
        });
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        Thread writerA = start(() -> store.write("stream", List.of(event("A"))));
        try {
            assertThat(aCommitted.await(5, TimeUnit.SECONDS)).as("writer A committed and is about to notify").isTrue();
            store.write("stream", List.of(event("B")));

            // When
            model.stop();
            releaseA.countDown();
            writerA.join(5_000);
            model.start(true);
            waitUntilLive(model);

            // Then
            assertThat(delivered).as("B delivered live before the stop, then A, held while stopped, delivered by the drain, each once")
                    .containsExactly("B", "A");
        } finally {
            releaseA.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_event_routed_as_running_while_a_stop_lands_is_delivered_once_and_not_again_after_start() throws Exception {
        // Given
        MatcherGate gate = new MatcherGate("R");
        PushSubscriptionModel feed = new PushSubscriptionModel(gate);
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept).withDataFieldReader(gate);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe(ID, gate.filter(), StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        Thread writer = start(() -> store.write("stream", List.of(event("R"))));
        try {
            assertThat(gate.entered.await(5, TimeUnit.SECONDS)).as("the live feed found the model running and is asking the filter").isTrue();

            // When
            model.stop();
            gate.release.countDown();
            writer.join(5_000);
            model.start(true);
            waitUntilLive(model);
            store.write("stream", List.of(event("after")));

            // Then
            assertThat(delivered).as("R once, whether delivered before or after the stop took effect, then the event written after the start")
                    .containsExactly("R", "after");
        } finally {
            gate.release.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_event_routed_as_stopped_while_a_start_lands_is_held_and_still_delivered_once() throws Exception {
        // Given
        MatcherGate gate = new MatcherGate("S");
        PushSubscriptionModel feed = new PushSubscriptionModel(gate);
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept).withDataFieldReader(gate);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe(ID, gate.filter(), StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        model.stop();
        Thread writer = start(() -> store.write("stream", List.of(event("S"))));
        try {
            assertThat(gate.entered.await(5, TimeUnit.SECONDS)).as("the live feed found the model stopped and is asking the filter").isTrue();

            // When
            model.start(true);
            gate.release.countDown();
            writer.join(5_000);
            waitUntilLive(model);

            // Then
            assertThat(delivered).as("S, held after the start found nothing held, delivered once by the drain the hold launched")
                    .containsExactly("S");
        } finally {
            gate.release.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_event_routed_as_paused_while_a_resume_lands_is_held_and_still_delivered_once() throws Exception {
        // Given
        MatcherGate gate = new MatcherGate("P");
        PushSubscriptionModel feed = new PushSubscriptionModel(gate);
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept).withDataFieldReader(gate);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe(ID, gate.filter(), StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        model.pauseSubscription(ID);
        Thread writer = start(() -> store.write("stream", List.of(event("P"))));
        try {
            assertThat(gate.entered.await(5, TimeUnit.SECONDS)).as("the live feed found the subscription paused and is asking the filter").isTrue();

            // When
            model.resumeSubscription(ID);
            gate.release.countDown();
            writer.join(5_000);
            waitUntilLive(model);

            // Then
            assertThat(delivered).as("P, held after the resume found nothing held, delivered once by the drain the hold launched")
                    .containsExactly("P");
        } finally {
            gate.release.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_event_held_after_a_resume_leaves_a_pause_made_before_its_feeder_reached_the_model_in_force() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        AtomicBoolean fired = new AtomicBoolean();
        CountDownLatch aboutToHold = new CountDownLatch(1);
        CountDownLatch releaseHold = new CountDownLatch(1);
        model.runBeforeHoldingWhileNotRunning(() -> {
            if (fired.compareAndSet(false, true)) {
                aboutToHold.countDown();
                await(releaseHold);
            }
        });
        model.pauseSubscription(ID);
        Thread feeder = start(() -> store.write("stream", List.of(event("e1"))));
        try {
            assertThat(aboutToHold.await(5, TimeUnit.SECONDS)).as("the live feed found the subscription paused and is about to hold e1").isTrue();
            model.resumeSubscription(ID);

            // When
            // The feeder holds e1 and then blocks on the model monitor this thread holds, so the pause below runs
            // after the hold and before the feeder looks for a drain to launch
            synchronized (model) {
                releaseHold.countDown();
                waitUntilBlockedOnAMonitorTheCallerHolds(feeder);
                assertThat(feeder.getState()).as("the feeder, blocked on the model monitor after holding e1").isEqualTo(Thread.State.BLOCKED);
                model.pauseSubscription(ID);
            }
            feeder.join(5_000);
            boolean pausedAfterTheFeeder = model.isPaused(ID);
            List<String> deliveredWhilePaused = List.copyOf(delivered);
            // The live feed refuses to resume a subscription that isn't paused, so an undone pause fails on the
            // assertions below instead of here
            boolean resumed = pausedAfterTheFeeder && model.resumeSubscription(ID).waitUntilStarted(Duration.ofSeconds(5));

            // Then
            assertSoftly(softly -> {
                softly.assertThat(pausedAfterTheFeeder).as("paused after the feeder that held e1 is done").isTrue();
                softly.assertThat(deliveredWhilePaused).as("delivered while paused").isEmpty();
                softly.assertThat(resumed).as("the handle the second resumeSubscription returned").isTrue();
                softly.assertThat(delivered).as("e1 once, delivered by the drain the second resume launched").containsExactly("e1");
            });
        } finally {
            releaseHold.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_event_fed_while_the_drain_from_start_runs_is_delivered_after_the_held_events() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inFirstHeld = new CountDownLatch(1);
        CountDownLatch releaseFirstHeld = new CountDownLatch(1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(feed::accept), feed, null);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), blockingOn("h1", delivered, inFirstHeld, releaseFirstHeld)).waitUntilStarted();
        model.stop();
        feed.accept(event("h1"));
        feed.accept(event("h2"));
        try {
            model.start(true);
            assertThat(inFirstHeld.await(5, TimeUnit.SECONDS)).as("the drain start(true) launched is delivering h1").isTrue();

            // When
            Thread feeder = start(() -> feed.accept(event("n1")));
            waitUntilParkedOrDone(feeder);
            releaseFirstHeld.countDown();
            feeder.join(5_000);
            waitUntilLive(model);

            // Then
            assertThat(delivered).as("the held events in feed order, then the one fed while the drain ran, each once")
                    .containsExactly("h1", "h2", "n1");
        } finally {
            releaseFirstHeld.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_event_fed_while_the_drain_from_resume_runs_is_delivered_after_the_held_events() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inFirstHeld = new CountDownLatch(1);
        CountDownLatch releaseFirstHeld = new CountDownLatch(1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(feed::accept), feed, null);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), blockingOn("h1", delivered, inFirstHeld, releaseFirstHeld)).waitUntilStarted();
        model.pauseSubscription(ID);
        feed.accept(event("h1"));
        feed.accept(event("h2"));
        try {
            Subscription resumed = model.resumeSubscription(ID);
            assertThat(inFirstHeld.await(5, TimeUnit.SECONDS)).as("the drain resumeSubscription launched is delivering h1").isTrue();

            // When
            Thread feeder = start(() -> feed.accept(event("n1")));
            waitUntilParkedOrDone(feeder);
            releaseFirstHeld.countDown();
            feeder.join(5_000);
            boolean started = resumed.waitUntilStarted(Duration.ofSeconds(5));

            // Then
            assertSoftly(softly -> {
                softly.assertThat(started).as("the handle resumeSubscription returned").isTrue();
                softly.assertThat(delivered).as("the held events in feed order, then the one fed while the drain ran, each once")
                        .containsExactly("h1", "h2", "n1");
            });
        } finally {
            releaseFirstHeld.countDown();
            model.shutdown();
        }
    }

    @Test
    void the_handle_resume_returns_reports_started_only_once_the_held_events_are_delivered() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inFirstHeld = new CountDownLatch(1);
        CountDownLatch releaseFirstHeld = new CountDownLatch(1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(feed::accept), feed, null);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), blockingOn("h1", delivered, inFirstHeld, releaseFirstHeld)).waitUntilStarted();
        model.pauseSubscription(ID);
        feed.accept(event("h1"));
        feed.accept(event("h2"));
        try {
            // When
            Subscription resumed = model.resumeSubscription(ID);
            boolean startedWhileDelivering = resumed.waitUntilStarted(Duration.ofMillis(300));
            releaseFirstHeld.countDown();
            boolean startedOnceDelivered = resumed.waitUntilStarted(Duration.ofSeconds(5));
            List<String> deliveredWhenStarted = List.copyOf(delivered);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(startedWhileDelivering).as("started while h1 is still in the handler").isFalse();
                softly.assertThat(startedOnceDelivered).as("started once the drain went live").isTrue();
                softly.assertThat(deliveredWhenStarted).as("what was delivered by the time the handle reported started").containsExactly("h1", "h2");
            });
        } finally {
            releaseFirstHeld.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_start_without_resuming_delivers_nothing_held_until_the_subscription_is_resumed() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(feed::accept), feed, null);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        model.stop();
        feed.accept(event("h1"));
        try {
            // When
            model.start(false);
            feed.accept(event("h2"));
            List<String> deliveredBeforeResume = List.copyOf(delivered);
            boolean resumed = model.resumeSubscription(ID).waitUntilStarted(Duration.ofSeconds(5));
            feed.accept(event("n1"));

            // Then
            assertSoftly(softly -> {
                softly.assertThat(deliveredBeforeResume).as("delivered after start(false), before the resume").isEmpty();
                softly.assertThat(resumed).as("the handle resumeSubscription returned").isTrue();
                softly.assertThat(delivered).as("the event held while stopped, the one held while still paused, then the one fed after the resume")
                        .containsExactly("h1", "h2", "n1");
            });
        } finally {
            model.shutdown();
        }
    }

    @Test
    void an_overflow_while_stopped_replays_the_history_and_skips_what_was_delivered_live_inside_the_dedup_window() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        write(store, "L1", "L2", "L3");
        model.stop();
        write(store, "S1", "S2", "S3", "S4");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertThat(delivered).as("the live events once, then every event written while stopped once, in order")
                    .containsExactly("L1", "L2", "L3", "S1", "S2", "S3", "S4");
        } finally {
            model.shutdown();
        }
    }

    @Test
    void an_overflow_while_stopped_delivers_live_events_outside_the_dedup_window_again_and_loses_none() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(2, 2));
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        write(store, "L1", "L2", "L3");
        model.stop();
        write(store, "S1", "S2", "S3", "S4");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(delivered).as("nothing lost, every event written while stopped once and in order")
                        .containsSubsequence("L1", "L2", "L3", "S1", "S2", "S3", "S4")
                        .filteredOn(id -> id.startsWith("S")).containsExactly("S1", "S2", "S3", "S4");
                softly.assertThat(delivered.subList(3, delivered.size())).as("redelivered by the replay: L1, outside the last two live deliveries, and not L2 or L3")
                        .contains("L1").doesNotContain("L2", "L3");
            });
        } finally {
            model.shutdown();
        }
    }

    @Test
    void an_overflow_of_events_held_while_a_drain_runs_replays_the_history_instead_of_going_live_without_them() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inFirstHeld = new CountDownLatch(1);
        CountDownLatch releaseFirstHeld = new CountDownLatch(1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), blockingOn("S1", delivered, inFirstHeld, releaseFirstHeld)).waitUntilStarted();
        write(store, "L1");
        model.stop();
        write(store, "S1");
        try {
            model.start(true);
            assertThat(inFirstHeld.await(5, TimeUnit.SECONDS)).as("the drain start(true) launched is delivering S1").isTrue();

            // When
            model.stop();
            write(store, "S2", "S3", "S4");
            model.start(true);
            releaseFirstHeld.countDown();
            waitUntilLive(model);

            // Then
            assertThat(delivered).as("the live event and S1 once, then the events the overflow gave up, brought back by the replay")
                    .containsExactly("L1", "S1", "S2", "S3", "S4");
        } finally {
            releaseFirstHeld.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_event_given_up_while_an_overflow_replay_is_stopped_and_started_again_is_replayed_before_going_live() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inFirstGivenUp = new CountDownLatch(1);
        CountDownLatch releaseFirstGivenUp = new CountDownLatch(1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), blockingOn("S1", delivered, inFirstGivenUp, releaseFirstGivenUp)).waitUntilStarted();
        write(store, "L1", "L2");
        model.stop();
        write(store, "S1", "S2", "S3");
        try {
            model.start(true);
            // The overflow replay read the store when it opened its history, before eX is written below, and blocks
            // in the handler on S1 until after the stop, the write and the start
            assertThat(inFirstGivenUp.await(5, TimeUnit.SECONDS)).as("the overflow replay start(true) launched is delivering S1").isTrue();

            // When
            model.stop();
            write(store, "eX");
            model.start(true);
            write(store, "eY");
            releaseFirstGivenUp.countDown();
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(delivered).as("eX, given up while the overflow replay was stopped, and eY, fed after the start, in write order after the events the overflow gave up")
                        .containsSubsequence("L1", "L2", "S1", "S2", "S3", "eX", "eY");
                softly.assertThat(delivered).as("eX, written while the overflow replay was stopped, delivered once").filteredOn("eX"::equals).hasSize(1);
                softly.assertThat(delivered).as("eY, written after the start while the replay ran, delivered once").filteredOn("eY"::equals).hasSize(1);
            });
        } finally {
            releaseFirstGivenUp.countDown();
            model.shutdown();
        }
    }

    @Test
    void events_buffered_before_a_given_up_event_leave_the_replacement_replay_the_whole_buffer_for_what_is_written_while_it_runs() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inFirstGivenUp = new CountDownLatch(1);
        CountDownLatch releaseFirstGivenUp = new CountDownLatch(1);
        CountDownLatch inReplacementReplay = new CountDownLatch(1);
        CountDownLatch releaseReplacementReplay = new CountDownLatch(1);
        Consumer<CloudEvent> firstReplayHeldOnS1 = blockingOn("S1", delivered, inFirstGivenUp, releaseFirstGivenUp);
        // eX is given up while the first replay runs, so only the replacement replay delivers it
        Consumer<CloudEvent> handler = ce -> {
            firstReplayHeldOnS1.accept(ce);
            if (ce.getId().equals("eX") && inReplacementReplay.getCount() > 0) {
                inReplacementReplay.countDown();
                await(releaseReplacementReplay);
            }
        };
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted();
        write(store, "L1", "L2");
        model.stop();
        write(store, "S1", "S2", "S3");
        try {
            model.start(true);
            assertThat(inFirstGivenUp.await(5, TimeUnit.SECONDS)).as("the overflow replay start(true) launched is delivering S1").isTrue();
            model.stop();
            write(store, "eX");
            model.start(true);
            // Buffered while the first replay runs, filling the buffer of two
            write(store, "eY", "eZ");
            releaseFirstGivenUp.countDown();
            assertThat(inReplacementReplay.await(5, TimeUnit.SECONDS)).as("the replay that replaced the first one is delivering eX").isTrue();

            // When
            Throwable writeWhileReplacementReplayRuns = catchThrowable(() -> write(store, "eW"));
            releaseReplacementReplay.countDown();
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(writeWhileReplacementReplayRuns).as("eW, written while the replacement replay ran, finds room in the buffer").isNull();
                softly.assertThat(model.isReadyForLiveDelivery(ID)).as("the subscription went live after the replacement replay").isTrue();
                softly.assertThat(delivered).as("eY and eZ, buffered before the replacement replay, and eW, fed while it ran, in write order after the earlier events")
                        .containsSubsequence("L1", "L2", "S1", "S2", "S3", "eX", "eY", "eZ", "eW");
                for (String id : List.of("eX", "eY", "eZ", "eW")) {
                    softly.assertThat(delivered).as("%s delivered once", id).filteredOn(id::equals).hasSize(1);
                }
            });
        } finally {
            releaseFirstGivenUp.countDown();
            releaseReplacementReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void the_replacement_replay_tells_the_listener_it_reached_the_first_given_up_event_once_and_then_that_the_history_is_read() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        List<String> catchupSignals = new CopyOnWriteArrayList<>();
        CountDownLatch inFirstGivenUp = new CountDownLatch(1);
        CountDownLatch releaseFirstGivenUp = new CountDownLatch(1);
        CountDownLatch inReplacementReplay = new CountDownLatch(1);
        CountDownLatch releaseReplacementReplay = new CountDownLatch(1);
        Consumer<CloudEvent> firstReplayHeldOnS1 = blockingOn("S1", delivered, inFirstGivenUp, releaseFirstGivenUp);
        Consumer<CloudEvent> handler = ce -> {
            firstReplayHeldOnS1.accept(ce);
            if (ce.getId().equals("eX") && inReplacementReplay.getCount() > 0) {
                inReplacementReplay.countDown();
                await(releaseReplacementReplay);
            }
        };
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        model.listenForCatchup(ID, signalLog(catchupSignals, delivered));
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted();
        write(store, "L1", "L2");
        model.stop();
        write(store, "S1", "S2", "S3");
        try {
            model.start(true);
            assertThat(inFirstGivenUp.await(5, TimeUnit.SECONDS)).as("the overflow replay start(true) launched is delivering S1").isTrue();
            model.stop();
            write(store, "eX");
            model.start(true);
            // Buffered while the first replay runs, filling the buffer of two, and given up when the replacement replay starts
            write(store, "eY", "eZ");
            releaseFirstGivenUp.countDown();
            assertThat(inReplacementReplay.await(5, TimeUnit.SECONDS)).as("the replay that replaced the first one is delivering eX").isTrue();

            // When
            releaseReplacementReplay.countDown();
            waitUntilLive(model);

            // Then
            String replacement = "catch-up " + (catchupSignals.stream().filter(signal -> signal.endsWith(" started")).count() - 1);
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(ID)).as("the subscription went live after the replacement replay").isTrue();
                softly.assertThat(catchupSignals.stream().filter(signal -> signal.contains("reached the first given-up event")).findFirst())
                        .as("the first replay to read the given-up events told the listener before it delivered S1, the first of them")
                        .hasValue("catch-up 1 reached the first given-up event after [L1, L2]");
                softly.assertThat(catchupSignals.stream().filter(signal -> signal.startsWith(replacement)).map(signal -> signal.replaceFirst(" after .*", "")).toList())
                        .as("what the replacement replay told the listener, in order, reaching the first given-up event once")
                        .containsExactly(replacement + " started", replacement + " reached the first given-up event",
                                replacement + " read its history", replacement + " asked to record");
                for (String id : List.of("eY", "eZ")) {
                    softly.assertThat(delivered).as("%s delivered once", id).filteredOn(id::equals).hasSize(1);
                }
            });
        } finally {
            releaseFirstGivenUp.countDown();
            releaseReplacementReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_write_to_a_paused_subscription_does_not_wait_for_a_cancel_deleting_its_checkpoint() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inDelete = new CountDownLatch(1);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage() {
            @Override
            public void delete(String subscriptionId) {
                inDelete.countDown();
                await(releaseDelete);
                super.delete(subscriptionId);
            }
        };
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        waitUntilLive(model);
        write(store, "live");
        model.pauseSubscription(ID);
        Thread canceller = start(() -> model.cancelSubscription(ID));
        Thread writer = null;
        try {
            assertThat(inDelete.await(5, TimeUnit.SECONDS)).as("cancelSubscription is deleting the checkpoint, holding the model monitor").isTrue();

            // When
            writer = start(() -> write(store, "held"));
            Thread theWriter = writer;
            waitUntil(() -> theWriter.getState() == Thread.State.TERMINATED || theWriter.getState() == Thread.State.BLOCKED);

            // Then
            assertThat(writer.getState()).as("a write to a paused registration returned while cancelSubscription was deleting the checkpoint")
                    .isEqualTo(Thread.State.TERMINATED);
        } finally {
            releaseDelete.countDown();
            canceller.join(5_000);
            if (writer != null) {
                writer.join(5_000);
            }
            model.shutdown();
        }
    }

    @Test
    void accept_or_defer_while_stopped_answers_unavailable_and_nothing_is_delivered_for_it_after_start() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(feed::accept), feed, null);
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();
        model.stop();
        try {
            // When
            RoutingOutcome outcome = feed.acceptOrDefer(event("d1"));
            model.start(true);
            waitUntilLive(model);
            feed.accept(event("n1"));

            // Then
            assertSoftly(softly -> {
                softly.assertThat(outcome).as("what acceptOrDefer answered while stopped").isEqualTo(RoutingOutcome.UNAVAILABLE);
                softly.assertThat(delivered).as("d1 is left to its caller, so only the event fed after the start arrives").containsExactly("n1");
            });
        } finally {
            model.shutdown();
        }
    }

    @Test
    void an_event_fed_while_stopped_mid_replay_is_left_to_the_replay_and_delivered_once_after_start() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        write(store, "1", "2", "3");
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch inFirst = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        Subscription subscription = model.subscribe(ID, null, StartAt.subscriptionModelDefault(), blockingOn("1", delivered, inFirst, releaseFirst));
        try {
            assertThat(inFirst.await(5, TimeUnit.SECONDS)).as("the replay is folding 1").isTrue();
            model.stop();
            write(store, "4");
            releaseFirst.countDown();
            assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).as("the stopped catch-up").isFalse();

            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(delivered).as("the history replayed again after the stop, with 4 at its end").endsWith("1", "2", "3", "4");
                softly.assertThat(delivered).as("4, written while stopped mid-replay, delivered once").filteredOn("4"::equals).hasSize(1);
            });
        } finally {
            releaseFirst.countDown();
            model.shutdown();
        }
    }

    // Blocks in the subscription filter when the live feed asks about gatedId the first time, which is after
    // RegisteringSubscribable.route read whether the model runs and before it holds or routes the event
    private static final class MatcherGate implements DataFieldReader {
        private final String gatedId;
        private final AtomicBoolean fired = new AtomicBoolean();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        MatcherGate(String gatedId) {
            this.gatedId = gatedId;
        }

        SubscriptionFilter filter() {
            return StreamSubscriptionFilter.filter(Filter.data("gate", eq("open")));
        }

        @Override
        public Optional<Object> read(CloudEvent cloudEvent, String path) {
            if (cloudEvent.getId().equals(gatedId) && fired.compareAndSet(false, true)) {
                entered.countDown();
                await(release);
            }
            return Optional.of("open");
        }
    }

    // Logs each signal with the number of the catch-up it names, in the order the catch-ups started
    private static CatchupListener signalLog(List<String> signals, List<String> delivered) {
        List<Object> episodes = new CopyOnWriteArrayList<>();
        return new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                episodes.add(episode);
                signals.add("catch-up " + episodes.indexOf(episode) + " started");
            }

            @Override
            public void historyRead(Object episode) {
                signals.add("catch-up " + episodes.indexOf(episode) + " read its history");
            }

            @Override
            public void givenUpEventReached(Object episode) {
                signals.add("catch-up " + episodes.indexOf(episode) + " reached the first given-up event after " + delivered);
            }

            @Override
            public void recordAppliedSinceGivenUp(Object episode) {
                signals.add("catch-up " + episodes.indexOf(episode) + " asked to record");
            }
        };
    }

    private static Consumer<CloudEvent> blockingOn(String id, List<String> delivered, CountDownLatch inHandler, CountDownLatch release) {
        return ce -> {
            delivered.add(ce.getId());
            if (ce.getId().equals(id) && inHandler.getCount() > 0) {
                inHandler.countDown();
                await(release);
            }
        };
    }

    // The drain is over once the handover is live, so it delivers nothing after this returns. Returns
    // at the deadline either way, so the assertion that follows reports what was delivered.
    private static void waitUntilLive(CatchupThenPushSubscriptionModel model) {
        waitUntil(() -> model.isReadyForLiveDelivery(ID));
    }

    // Parked is the feeder waiting in the handover behind the drain, done is the feeder having delivered past it
    private static void waitUntilParkedOrDone(Thread thread) {
        waitUntil(() -> switch (thread.getState()) {
            case WAITING, TIMED_WAITING, TERMINATED -> true;
            default -> false;
        });
    }

    // Blocked is the thread waiting to enter a monitor, and the owner check makes it the one the caller holds
    private static void waitUntilBlockedOnAMonitorTheCallerHolds(Thread thread) {
        long caller = Thread.currentThread().threadId();
        waitUntil(() -> {
            ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
            return info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == caller;
        });
    }

    private static void waitUntil(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    private static Thread start(Runnable runnable) {
        Thread thread = new Thread(runnable);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void write(InMemoryEventStore store, String... ids) {
        for (String id : ids) {
            store.write("stream", List.of(event(id)));
        }
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }
}
