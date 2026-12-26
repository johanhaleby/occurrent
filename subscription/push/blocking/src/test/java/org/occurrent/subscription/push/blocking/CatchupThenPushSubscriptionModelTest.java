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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.DcbSubscriptionFilter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelTest {

    // The overlap a sequential cancel and re-subscribe never creates. The first catch-up is still folding its last
    // event when the replacement registers, so its history-read signal arrives after the replacement has already
    // announced itself. It names the catch-up that sent it, and the replacement's recorder ignores it, which is
    // what lets the replacement read its own history as history.
    @Test
    void an_overlapping_cancel_and_resubscribe_lets_the_replacement_read_its_own_history_as_history() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        EpisodeLog log = new EpisodeLog();
        assertThat(model.listenForCatchup("sub", log)).isTrue();

        CountDownLatch oldReplayParkedOnLastEvent = new CountDownLatch(1);
        CountDownLatch releaseOldReplay = new CountDownLatch(1);
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            if (ce.getId().equals("3")) {
                oldReplayParkedOnLastEvent.countDown();
                awaitLatch(releaseOldReplay);
            }
        });
        assertThat(oldReplayParkedOnLastEvent.await(5, TimeUnit.SECONDS)).isTrue();

        // The old replay is left running, blocked, entirely unaware it has been cancelled.
        model.cancelSubscription("sub");

        CountDownLatch newReplayParkedOnFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseNewReplay = new CountDownLatch(1);
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            newReplayParkedOnFirstEvent.countDown();
            awaitLatch(releaseNewReplay);
        });
        assertThat(newReplayParkedOnFirstEvent.await(5, TimeUnit.SECONDS)).isTrue();

        // The old replay finishes now, while the replacement is parked on the first event of its own history.
        releaseOldReplay.countDown();
        Thread.sleep(200);

        // The property: nothing has told the replacement its history has been read. Two things hold it up. The old
        // replay's completion is stopped before it speaks, and a signal it did send would name its own catch-up,
        // which the recorder receiving it ignores (AppliedAppendRecordingTest covers that half, where a stale
        // signal is reachable).
        assertThat(log.signals()).doesNotContain("historyRead:1");
        assertThat(log.signals()).containsExactly("started:0", "started:1");

        releaseNewReplay.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!log.signals().contains("historyRead:1") && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(log.signals()).containsExactly("started:0", "started:1", "historyRead:1");
    }

    // Names each catch-up by the order it was announced in, so an assertion can say which one a signal belongs to
    // without depending on what the model uses to identify it.
    private static final class EpisodeLog implements CatchupListener {
        private final List<String> signals = new CopyOnWriteArrayList<>();
        private final List<Object> episodes = new ArrayList<>();

        @Override
        public void catchupStarted(Object episode) {
            signals.add("started:" + indexOf(episode));
        }

        @Override
        public void historyRead(Object episode) {
            signals.add("historyRead:" + indexOf(episode));
        }

        List<String> signals() {
            return signals;
        }

        private synchronized int indexOf(Object episode) {
            for (int i = 0; i < episodes.size(); i++) {
                if (episodes.get(i) == episode) {
                    return i;
                }
            }
            episodes.add(episode);
            return episodes.size() - 1;
        }
    }

    @Test
    void catches_up_from_the_store_then_delivers_the_live_feed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        // Forward every written event to the feed, exactly as an application forwarding to a broker would.
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        // History written before the projection existed. The feed dropped it (no subscribers yet), so it must be
        // recovered from the store.
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));

        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        assertThat(delivered).containsExactly("1", "2", "3");

        // The store is paired with the feed, so the live write is handled on the subscription's own reader thread
        store.write("s1", List.of(cloudEvent("4", "Updated")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(delivered).containsExactly("1", "2", "3", "4"));
    }

    @Test
    void subscribe_paused_on_a_running_model_replays_nothing_until_it_is_resumed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        Subscription held = model.subscribePaused("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId()));
        store.write("s1", List.of(cloudEvent("3", "Updated")));

        assertThat(held.waitUntilStarted(Duration.ofMillis(200))).as("the held subscription reports itself started").isFalse();
        assertThat(model.isRunning()).isTrue();
        assertThat(model.isPaused("proj")).isTrue();
        assertThat(delivered).as("delivered while held").isEmpty();

        model.resumeSubscription("proj").waitUntilStarted();
        store.write("s1", List.of(cloudEvent("4", "Updated")));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(delivered).containsExactly("1", "2", "3", "4"));
    }

    @Test
    void an_event_both_replayed_and_delivered_live_during_catch_up_is_delivered_once() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CloudEvent e1 = cloudEvent("1", "Created");
        CloudEvent e2 = cloudEvent("2", "Updated");
        CloudEvent e3 = cloudEvent("3", "Updated");
        // While the replay is streaming, e2 also arrives live on the feed (the overlap between replay and live).
        PositionOrderedReader reader = readerThatOnEachElementPushes(List.of(e1, e2, e3), e2, feed);

        List<String> delivered = new ArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        // e2 deduped by id: delivered once, via the replay.
        assertThat(delivered).containsExactly("1", "2", "3");
    }

    // A CloudEvent is identified by its id and source together, so two producers can each send an event with id 1.
    // The replay delivering producer A's event says nothing about producer B's, which has to be delivered, and the
    // callback must not hear about it either, since nothing applied the append it came from.
    @Test
    void a_live_event_sharing_only_its_id_with_a_replayed_event_is_delivered_and_not_reported_as_replayed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CloudEvent fromA = cloudEvent("1", "Created");
        CloudEvent fromB = CloudEventBuilder.v1(fromA).withSource(URI.create("urn:producer:b")).build();
        PositionOrderedReader reader = reader(() -> Stream.of(fromA).peek(__ -> feed.accept(fromB)), 1);

        List<String> delivered = new CopyOnWriteArrayList<>();
        List<String> reportedAsReplayed = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        model.listenForCatchup("proj", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
            }

            @Override
            public void alreadyDeliveredByReplay(CloudEvent event) {
                reportedAsReplayed.add(event.getSource().toString());
            }
        });
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getSource().toString())).waitUntilStarted();

        assertThat(delivered).containsExactly("urn:occurrent:test", "urn:producer:b");
        assertThat(reportedAsReplayed).isEmpty();
    }

    @Test
    void a_late_committing_event_not_in_the_replay_arrives_via_the_feed_and_is_not_lost() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CloudEvent e1 = cloudEvent("1", "Created");
        CloudEvent e2 = cloudEvent("2", "Updated");
        CloudEvent late = cloudEvent("late", "Updated");
        // "late" is not in the replay (it committed after the head read) but is forwarded to the feed while replaying.
        PositionOrderedReader reader = readerThatOnFirstElementPushes(List.of(e1, e2), late, feed);

        List<String> delivered = new ArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        assertThat(delivered).containsExactly("1", "2", "late");
    }

    @Test
    void a_restart_skips_the_replay_when_the_catchup_marker_exists() {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<PushSubscriptionModel> sink = new AtomicReference<>();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            PushSubscriptionModel current = sink.get();
            if (current != null) {
                current.accept(events);
            }
        });
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));

        // First run catches up and records the marker.
        PushSubscriptionModel feed1 = new PushSubscriptionModel();
        feed1.liveFeedReady();
        sink.set(feed1);
        List<String> firstRun = new ArrayList<>();
        new CatchupThenPushSubscriptionModel(externallyFed(store), feed1, marker)
                .subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> firstRun.add(ce.getId()))
                .waitUntilStarted();
        assertThat(firstRun).containsExactly("1", "2");

        // Restart: fresh feed and model, same store and marker. The replay is skipped.
        PushSubscriptionModel feed2 = new PushSubscriptionModel();
        feed2.liveFeedReady();
        sink.set(feed2);
        List<String> secondRun = new ArrayList<>();
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(externallyFed(store), feed2, marker);
        EpisodeLog log = new EpisodeLog();
        restarted.listenForCatchup("proj", log);
        restarted.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> secondRun.add(ce.getId()))
                .waitUntilStarted();
        assertThat(secondRun).isEmpty();

        // Both signals, even though no replay ran. This restart is the case that decides where the boundary goes:
        // it skips the replay entirely and never reaches replayCompleted(), so a boundary placed there would leave
        // the projection reading history for the rest of the model's life.
        assertThat(log.signals()).containsExactly("started:0", "historyRead:0");

        // Only live events flow after the restart, resumed by the broker (here, the forwarding store).
        store.write("s1", List.of(cloudEvent("3", "Updated")));
        assertThat(secondRun).containsExactly("3");
    }

    @Test
    void a_checkpoint_another_component_stored_under_the_id_makes_the_start_skip_the_replay() {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        marker.save("proj", new StringBasedCheckpoint("resume-token-xyz"));
        AtomicReference<PushSubscriptionModel> sink = new AtomicReference<>();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            PushSubscriptionModel current = sink.get();
            if (current != null) {
                current.accept(events);
            }
        });
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        sink.set(feed);
        List<String> delivered = new ArrayList<>();

        new CatchupThenPushSubscriptionModel(externallyFed(store), feed, marker)
                .subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId()))
                .waitUntilStarted();

        assertThat(delivered).as("a stored checkpoint of any kind says the catch-up is done, so nothing is replayed").isEmpty();
        store.write("s1", List.of(cloudEvent("3", "Updated")));
        assertThat(delivered).containsExactly("3");
    }

    @Test
    void subscribing_under_a_new_id_replays_the_whole_history_although_a_marker_is_stored_under_the_old_id() {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<PushSubscriptionModel> sink = new AtomicReference<>();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            PushSubscriptionModel current = sink.get();
            if (current != null) {
                current.accept(events);
            }
        });
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));
        PushSubscriptionModel feed1 = new PushSubscriptionModel();
        feed1.liveFeedReady();
        sink.set(feed1);
        new CatchupThenPushSubscriptionModel(store, feed1, marker)
                .subscribe("old-id", null, StartAt.subscriptionModelDefault(), ce -> {
                })
                .waitUntilStarted();
        assertThat(marker.exists("old-id")).as("marker stored under the old id").isTrue();

        PushSubscriptionModel feed2 = new PushSubscriptionModel();
        feed2.liveFeedReady();
        sink.set(feed2);
        List<String> delivered = new ArrayList<>();
        new CatchupThenPushSubscriptionModel(store, feed2, marker)
                .subscribe("new-id", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId()))
                .waitUntilStarted();

        assertThat(delivered).containsExactly("1", "2");
    }

    @Test
    void subscribing_again_after_a_cancel_replays_the_history_as_a_first_subscribe_does() throws InterruptedException {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), __ -> {}).waitUntilStarted();
        awaitHandover(model, marker, "proj");
        assertThat(marker.exists("proj")).as("catch-up marker once the first replay is done").isTrue();

        model.cancelSubscription("proj");
        List<String> afterTheCancel = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> afterTheCancel.add(ce.getId())).waitUntilStarted();
        awaitHandover(model, marker, "proj");

        assertThat(afterTheCancel).as("events delivered to the subscription made after the cancel").containsExactly("1", "2");
        assertThat(marker.exists("proj")).as("catch-up marker once the second replay is done").isTrue();
    }

    @Test
    void overflowing_the_live_buffer_during_replay_fails_loud() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CloudEvent e1 = cloudEvent("1", "Created");
        CloudEvent l1 = cloudEvent("l1", "Updated");
        CloudEvent l2 = cloudEvent("l2", "Updated");
        CloudEvent l3 = cloudEvent("l3", "Updated");
        // On the first replayed element, three live events arrive but the buffer cap is two.
        PositionOrderedReader reader = readerThatOnFirstElementPushesMany(List.of(e1), List.of(l1, l2, l3), feed);

        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null, new CatchupThenLiveOptions(10, 2));
        // The overflow is thrown by the handover on the replay thread, so it surfaces from waitUntilStarted rather
        // than from subscribe.
        var subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
        });
        Throwable thrown = catchThrowable(subscription::waitUntilStarted);

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("buffer overflowed");
    }

    /**
     * A full live buffer is also decided before any dispatch was attempted, the payload never reaches the handler,
     * so it must report {@link RoutingOutcome#REFUSED} for an observer configured on the write path, the same as a
     * permanently failed catch-up, since the overflow fails the catch-up and the handover refuses from then on, not
     * {@link RoutingOutcome#DELIVERED}.
     */
    @Test
    void overflowing_the_live_buffer_during_replay_reports_refused_rather_than_delivered_with_an_observer() {
        List<RoutingOutcome> observed = new ArrayList<>();
        PushSubscriptionModel feed = new PushSubscriptionModel(DataFieldReader.refusing(),
                (CloudEvent ce, RoutingOutcome outcome) -> observed.add(outcome));
        feed.liveFeedReady();
        CloudEvent e1 = cloudEvent("1", "Created");
        CloudEvent l1 = cloudEvent("l1", "Updated");
        CloudEvent l2 = cloudEvent("l2", "Updated");
        CloudEvent l3 = cloudEvent("l3", "Updated");
        // On the first replayed element, three live events arrive but the buffer cap is two.
        PositionOrderedReader reader = readerThatOnFirstElementPushesMany(List.of(e1), List.of(l1, l2, l3), feed);

        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null, new CatchupThenLiveOptions(10, 2));
        var subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
        });
        Throwable thrown = catchThrowable(subscription::waitUntilStarted);

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("buffer overflowed");
        // l1 and l2 buffer normally on the write path, reported DELIVERED same as always, l3 overflows the
        // two-slot buffer and must not be reported DELIVERED for a handler that never ran.
        assertThat(observed).containsExactly(RoutingOutcome.DELIVERED, RoutingOutcome.DELIVERED, RoutingOutcome.REFUSED);
    }

    @Test
    void a_dcb_subscription_filter_cannot_be_replayed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        PositionOrderedReader reader = readerThatOnFirstElementPushes(List.of(), null, feed);

        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        Throwable thrown = catchThrowable(() ->
                model.subscribe("proj", DcbSubscriptionFilter.filter(DcbCriteria.all()), StartAt.subscriptionModelDefault(), ce -> {
                }));

        assertThat(thrown).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Cannot catch-up-replay");
    }

    @Test
    void a_non_default_start_at_is_rejected() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        PositionOrderedReader reader = readerThatOnFirstElementPushes(List.of(), null, feed);

        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        Throwable thrown = catchThrowable(() ->
                model.subscribe("proj", null, StartAt.now(), ce -> {
                }));

        assertThat(thrown).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("replays a projection's history from the beginning, or on the reactor stack after its stored catch-up marker");
    }

    @Test
    void a_catch_up_failure_keeps_the_registration_refusing() {
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        PositionOrderedReader failingReader = failingReader();

        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failingReader, liveFeed, null);

        var subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
        });
        Throwable replayFailure = catchThrowable(subscription::waitUntilStarted);
        assertThat(replayFailure).isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        // The registration is kept, so the handover that recorded the failure refuses every later event instead of
        // returning normally. Returning normally is what would acknowledge the event to the broker and lose it, which
        // is the whole of ADR 104: nobody chose this failure, so nobody chose to discard what arrives after it.
        Throwable thrown = catchThrowable(() -> liveFeed.accept(cloudEvent("1", "Created")));

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
        // Registered and refusing reads as running, unlike the released registration this used to leave behind.
        assertThat(model.isRunning("sub")).isTrue();
        assertThat(model.isCatchingUp("sub")).isFalse();
    }

    // The handler interrupts its own thread, and the store then fails its next read on that thread, as the MongoDB
    // driver does. The handover records no failure for that, so the model clears the interrupt and replays again, and
    // the handle subscribe returned waits for that replay. The event written while the first replay ran reaches the
    // handler once, from the retry, which reads it from the store.
    @Test
    void a_catch_up_that_fails_on_an_interrupt_is_retried_and_its_handle_waits_for_the_retry() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("h1", "Created"), cloudEvent("h2", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(
                failsWhenInterrupted(store, new AtomicInteger(), new AtomicInteger()), feed, null);
        AtomicInteger folds = new AtomicInteger();
        List<String> handled = new CopyOnWriteArrayList<>();

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
            handled.add(cloudEvent.getId());
            if (folds.incrementAndGet() == 1) {
                store.write("s2", List.of(cloudEvent("written", "Created")));
                Thread.currentThread().interrupt();
            }
        });

        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isTrue();
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(handled).containsExactly("h1", "h1", "h2", "written");
        store.write("s3", List.of(cloudEvent("live", "Created")));
        assertThat(handled).endsWith("live");
    }

    // Every read fails on an interrupt, so no attempt reads further than the one before it. After three retries the
    // model gives up and the handle throws the failure, so a handler that interrupts its own thread on every replay
    // does not apply the history in a loop. The handover defers live events without failing, so the source redelivers
    // them.
    @Test
    void a_catch_up_that_keeps_failing_on_an_interrupt_is_given_up_after_three_retries_and_its_handle_throws() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("h1", "Created")));
        AtomicInteger reads = new AtomicInteger();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(
                failsWhenInterrupted(store, reads, new AtomicInteger(Integer.MAX_VALUE)), feed, null);

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
        });
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(5)));

        assertThat(thrown).hasMessage("read on an interrupted thread");
        assertThat(reads).hasValue(4);
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(feed.acceptOrDefer(cloudEvent("1", "Created"))).isEqualTo(RoutingOutcome.DEFERRED);
    }

    // Resuming a catch-up the model gave up on counts its retries from zero, so the one interrupt after the resume is
    // retried rather than ending it again.
    @Test
    void resuming_a_catch_up_given_up_after_failing_on_an_interrupt_counts_its_retries_from_zero() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("h1", "Created")));
        AtomicInteger reads = new AtomicInteger();
        AtomicInteger interruptedReadsLeft = new AtomicInteger(4);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(
                failsWhenInterrupted(store, reads, interruptedReadsLeft), feed, null);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> handled.add(cloudEvent.getId()));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((reads.get() < 4 || model.isCatchingUp("sub")) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        interruptedReadsLeft.set(1);

        assertThat(model.resumeSubscription("sub").waitUntilStarted(Duration.ofSeconds(5))).isTrue();
        assertThat(reads).hasValue(6);
        assertThat(handled).containsExactly("h1");
        assertThat(model.isReadyForLiveDelivery("sub")).isTrue();
    }

    // Each attempt interrupts its thread one event further into the history than the one before it, so every retry
    // counts from zero again and the fifth attempt replays the whole history.
    @Test
    void a_retry_after_an_interrupt_that_reads_further_than_every_attempt_before_it_counts_from_zero_again() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("h1", "Created"), cloudEvent("h2", "Created"), cloudEvent("h3", "Created"),
                cloudEvent("h4", "Created"), cloudEvent("h5", "Created")));
        AtomicInteger reads = new AtomicInteger();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(
                failsWhenInterrupted(store, reads, new AtomicInteger()), feed, null);
        List<String> handled = new CopyOnWriteArrayList<>();

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
            handled.add(cloudEvent.getId());
            if (reads.get() <= 4 && cloudEvent.getId().equals("h" + reads.get())) {
                Thread.currentThread().interrupt();
            }
        });
        AtomicBoolean started = new AtomicBoolean();
        Throwable thrown = catchThrowable(() -> started.set(subscription.waitUntilStarted(Duration.ofSeconds(10))));

        assertThat(thrown).isNull();
        assertThat(started).isTrue();
        assertThat(reads).hasValue(5);
        assertThat(handled).endsWith("h1", "h2", "h3", "h4", "h5");
    }

    // At the newest event the handler writes one more and interrupts its own thread, so every attempt fails one event
    // further on than the one before it. Those events were written after the first attempt started, so none of that
    // counts as getting further into the history, and the model gives up after three retries. The handler stops
    // after 50 events, so a model that kept retrying ends too.
    @Test
    void a_retry_after_an_interrupt_that_reads_further_only_into_events_written_since_the_catch_up_started_does_not_count_from_zero_again() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("h1", "Created")));
        AtomicInteger reads = new AtomicInteger();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(
                failsWhenInterrupted(store, reads, new AtomicInteger()), feed, null);
        AtomicInteger written = new AtomicInteger();

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("write on an interrupted thread");
            }
            String newest = written.get() == 0 ? "h1" : "x" + written.get();
            if (cloudEvent.getId().equals(newest) && written.get() < 50) {
                store.write("x", List.of(cloudEvent("x" + written.incrementAndGet(), "Created")));
                Thread.currentThread().interrupt();
            }
        });
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));

        assertThat(reads).hasValue(4);
        assertThat(thrown).hasMessage("write on an interrupted thread");
    }

    // The handler fails with an InterruptedException from another thread as the cause, while the replay thread is not
    // interrupted. That failure repeats on every replay, so it is not retried, and the handover refuses live events.
    @Test
    void a_catch_up_failure_with_an_interrupted_exception_as_its_cause_on_a_thread_that_is_not_interrupted_is_not_retried() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("h1", "Created"), cloudEvent("h2", "Created")));
        AtomicInteger reads = new AtomicInteger();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(
                failsWhenInterrupted(store, reads, new AtomicInteger()), feed, null);

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
            if (cloudEvent.getId().equals("h2")) {
                throw new IllegalStateException("remote call failed",
                        new ExecutionException(new InterruptedException("worker interrupted by pool shutdown")));
            }
        });
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(5)));

        assertThat(thrown).hasMessage("remote call failed");
        assertThat(reads).hasValue(1);
        assertThat(feed.acceptOrDefer(cloudEvent("1", "Created"))).isEqualTo(RoutingOutcome.REFUSED);
    }

    // Counts the reads. The first interruptedReads of them interrupt the thread and throw, as the MongoDB driver does
    // when its connection pool lock is interrupted, and every read on an interrupted thread throws.
    private static PositionOrderedReader failsWhenInterrupted(InMemoryEventStore store, AtomicInteger reads,
                                                              AtomicInteger interruptedReads) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                reads.incrementAndGet();
                if (interruptedReads.getAndDecrement() > 0) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("read on an interrupted thread");
                }
                return store.readInPositionOrder(filter, range).map(cloudEvent -> {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new IllegalStateException("read on an interrupted thread");
                    }
                    return cloudEvent;
                });
            }

            @Override
            public long currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return store.writesPosition();
            }
        };
    }

    /**
     * The broker-path counterpart to the test above, and the regression guard for a Copilot review finding: a
     * refusal decided before any dispatch was attempted must report {@link RoutingOutcome#REFUSED}, never
     * {@link RoutingOutcome#DELIVERED}, so a source stops instead of acknowledging a message nothing consumed. A
     * failed catch-up never clears, which is what makes the refusal permanent and the outcome REFUSED rather than
     * {@link RoutingOutcome#NOT_DELIVERABLE}. The broker path returns it rather than throwing, since it is the whole
     * answer a source needs.
     */
    @Test
    void a_catch_up_failure_reports_refused_rather_than_delivered_on_the_broker_path() {
        List<RoutingOutcome> observed = new ArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing(),
                (CloudEvent ce, RoutingOutcome outcome) -> observed.add(outcome));
        liveFeed.liveFeedReady();
        PositionOrderedReader failingReader = failingReader();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failingReader, liveFeed, null);

        var subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
        });
        Throwable replayFailure = catchThrowable(subscription::waitUntilStarted);
        assertThat(replayFailure).isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        RoutingOutcome outcome = liveFeed.acceptOrDefer(cloudEvent("1", "Created"));

        assertThat(outcome).isEqualTo(RoutingOutcome.REFUSED);
        assertThat(observed).containsExactly(RoutingOutcome.REFUSED);
    }

    /**
     * The write-path counterpart to the two tests above, and a second Copilot review finding on the same PR: the
     * write path (bufferIfNotLive true) wraps a catchUpFailure IllegalStateException as a permanent Refusal
     * exactly like the broker path does, so an observer configured on the write path also sees REFUSED rather than
     * DELIVERED for a refusal decided before any dispatch was attempted, and {@code route(CloudEvent)} unwraps the
     * Refusal back to the plain IllegalStateException before it reaches this call's own caller.
     */
    @Test
    void a_catch_up_failure_reports_refused_rather_than_delivered_on_the_write_path_with_an_observer() {
        List<RoutingOutcome> observed = new ArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing(),
                (CloudEvent ce, RoutingOutcome outcome) -> observed.add(outcome));
        liveFeed.liveFeedReady();
        PositionOrderedReader failingReader = failingReader();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failingReader, liveFeed, null);

        var subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
        });
        Throwable replayFailure = catchThrowable(subscription::waitUntilStarted);
        assertThat(replayFailure).isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        Throwable thrown = catchThrowable(() -> liveFeed.accept(cloudEvent("1", "Created")));

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
        assertThat(observed).containsExactly(RoutingOutcome.REFUSED);
    }

    /**
     * The regression this guards: a Copilot review of this PR found that catching every {@code IllegalStateException}
     * from the handover, rather than only the one it throws for its own pre-dispatch refusal, wrapped a handler's own
     * thrown {@code IllegalStateException} as a {@code Refusal} too, misreporting a handler that genuinely ran and
     * failed as {@link RoutingOutcome#NOT_DELIVERABLE} instead of {@link RoutingOutcome#DELIVERED}.
     */
    @Test
    void a_handlers_own_illegalstateexception_reports_delivered_rather_than_not_deliverable_on_the_write_path() throws Exception {
        List<RoutingOutcome> observed = new ArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing(),
                (CloudEvent ce, RoutingOutcome outcome) -> observed.add(outcome));
        liveFeed.liveFeedReady();
        RuntimeException handlerFailure = new IllegalStateException("handler boom");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader(Stream::empty, 0), liveFeed, null);

        var subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
            throw handlerFailure;
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isTrue();

        Throwable thrown = catchThrowable(() -> liveFeed.accept(cloudEvent("1", "Created")));

        assertThat(thrown).isSameAs(handlerFailure);
        assertThat(observed).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void a_handlers_own_illegalstateexception_reports_delivered_rather_than_not_deliverable_on_the_broker_path() throws Exception {
        List<RoutingOutcome> observed = new ArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing(),
                (CloudEvent ce, RoutingOutcome outcome) -> observed.add(outcome));
        liveFeed.liveFeedReady();
        RuntimeException handlerFailure = new IllegalStateException("handler boom");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader(Stream::empty, 0), liveFeed, null);

        var subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
            throw handlerFailure;
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isTrue();

        Throwable thrown = catchThrowable(() -> liveFeed.acceptOrDefer(cloudEvent("1", "Created")));

        assertThat(thrown).isSameAs(handlerFailure);
        assertThat(observed).containsExactly(RoutingOutcome.DELIVERED);
    }

    /**
     * A handler that reaches into a second catch-up-then-live model whose own catch-up has failed lets that
     * model's refusal out through this one. This handler genuinely ran, so its own outcome is DELIVERED, and the
     * refusal propagates as any other handler failure would. Reporting it as this registration's own refusal is
     * what #893 item 5 describes, and it would tell a broker source to stop for a failure that is not its own.
     */
    @Test
    void a_refusal_from_a_handover_the_handler_reached_into_reports_delivered_for_this_registration() throws Exception {
        List<RoutingOutcome> observed = new ArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing(),
                (CloudEvent ce, RoutingOutcome outcome) -> observed.add(outcome));
        liveFeed.liveFeedReady();

        // A second model, with its own live feed, whose catch-up fails and which therefore refuses everything.
        PushSubscriptionModel otherFeed = new PushSubscriptionModel();
        otherFeed.liveFeedReady();
        CatchupThenPushSubscriptionModel otherModel = new CatchupThenPushSubscriptionModel(failingReader(), otherFeed, null);
        var otherSubscription = otherModel.subscribe("other", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
        });
        assertThat(catchThrowable(otherSubscription::waitUntilStarted))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader(Stream::empty, 0), liveFeed, null);
        var subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(),
                cloudEvent -> otherFeed.accept(cloudEvent));
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isTrue();

        Throwable thrown = catchThrowable(() -> liveFeed.acceptOrDefer(cloudEvent("1", "Created")));

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
        assertThat(observed)
                .as("this registration's handler ran, so its own outcome is DELIVERED even though what it called "
                        + "into refused")
                .containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void the_same_subscription_id_can_be_used_again_once_a_failed_catch_up_is_cancelled() {
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();

        CatchupThenPushSubscriptionModel failingModel = new CatchupThenPushSubscriptionModel(failingReader(), liveFeed, null);
        var failed = failingModel.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
        });
        Throwable replayFailure = catchThrowable(failed::waitUntilStarted);
        assertThat(replayFailure).isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        // The recovery is explicit now: the id stays taken until someone releases it, which is what stops the failure
        // being papered over by the next subscribe. ADR 90 needs the registration slot to be a clearable reference
        // rather than a one-way latch, and this is what proves it still is.
        failingModel.cancelSubscription("sub");

        List<String> delivered = new ArrayList<>();
        PositionOrderedReader workingReader = reader(Stream::empty, 0);
        CatchupThenPushSubscriptionModel workingModel = new CatchupThenPushSubscriptionModel(workingReader, liveFeed, null);
        Throwable secondSubscribeFailure = catchThrowable(() ->
                workingModel.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted());

        assertThat(secondSubscribeFailure).isNull();

        liveFeed.accept(cloudEvent("1", "Created"));
        assertThat(delivered).containsExactly("1");
    }

    @Test
    void a_subscription_on_its_own_feed_is_unaffected_by_another_ones_failed_catch_up() {
        // One feed per subscription, which is what ADR 90 asks for anyway. Sharing one feed between the two only ever
        // worked here because the failure released the slot, and it no longer does.
        PushSubscriptionModel failedFeed = new PushSubscriptionModel();
        failedFeed.liveFeedReady();
        PushSubscriptionModel healthyFeed = new PushSubscriptionModel();
        healthyFeed.liveFeedReady();

        CatchupThenPushSubscriptionModel failingModel = new CatchupThenPushSubscriptionModel(failingReader(), failedFeed, null);
        var failed = failingModel.subscribe("failed", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
        });
        Throwable replayFailure = catchThrowable(failed::waitUntilStarted);
        assertThat(replayFailure).isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        List<String> delivered = new ArrayList<>();
        PositionOrderedReader workingReader = reader(Stream::empty, 0);
        CatchupThenPushSubscriptionModel healthyModel = new CatchupThenPushSubscriptionModel(workingReader, healthyFeed, null);
        healthyModel.subscribe("healthy", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        Throwable thrown = catchThrowable(() -> healthyFeed.accept(cloudEvent("1", "Created")));

        assertThat(thrown).isNull();
        assertThat(delivered).containsExactly("1");
        // The failed one still refuses on its own feed, so isolation runs both ways.
        assertThat(catchThrowable(() -> failedFeed.accept(cloudEvent("2", "Created")))).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_reader_that_does_not_write_positions_fails_fast_at_construction() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        PositionOrderedReader reader = positionlessReader();

        Throwable thrown = catchThrowable(() -> new CatchupThenPushSubscriptionModel(reader, feed, null));

        assertThat(thrown).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("writesPosition");
    }

    @Test
    void a_subscription_reports_running_once_it_has_handed_over_to_the_live_feed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
        }).waitUntilStarted();

        // Load-bearing beyond introspection: a @Saga's timer poller is gated on isRunning(id), so a model that answers
        // false here stops that saga firing timers at all, silently and for good.
        assertThat(model.isRunning("proj")).isTrue();
        assertThat(model.isRunning()).isTrue();
        assertThat(model.isPaused("proj")).isFalse();
        assertThat(model.isCatchingUp("proj")).isFalse();
    }

    /**
     * The companion to the above, and the reason {@code isCatchingUp} exists at all: a saga gates its timers on being
     * live, {@code isRunning(id)} is true for the whole replay, so without a separate signal a timeout could fire
     * against state that is only half folded up.
     */
    @Test
    void a_subscription_reports_catching_up_while_its_replay_is_still_in_flight() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        CountDownLatch replayReached = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);

        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            replayReached.countDown();
            try {
                releaseReplay.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(replayReached.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(model.isCatchingUp("proj")).isTrue();
        // Running throughout, which is exactly why it cannot answer the handover question on its own.
        assertThat(model.isRunning("proj")).isTrue();

        releaseReplay.countDown();
        subscription.waitUntilStarted();

        assertThat(model.isCatchingUp("proj")).isFalse();
    }

    @Test
    void an_id_the_model_has_never_seen_is_not_catching_up() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);

        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        assertThat(model.isCatchingUp("never-subscribed")).isFalse();
    }

    @Test
    void stopping_the_model_stops_delivering_the_live_feed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new ArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(externallyFed(store), feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        model.stop();
        feed.accept(cloudEvent("1", "Created"));

        assertThat(delivered).isEmpty();
    }

    @Test
    void a_paused_subscription_withholds_live_events_and_resuming_brings_it_back() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new ArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(externallyFed(store), feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        model.pauseSubscription("proj");
        assertThat(model.isPaused("proj")).isTrue();
        feed.accept(cloudEvent("1", "Created"));
        assertThat(delivered).isEmpty();

        model.resumeSubscription("proj");
        feed.accept(cloudEvent("2", "Updated"));

        // Dropped, not deferred: "1" arrived while paused and is gone, which is the documented contract (ADR 85).
        assertThat(delivered).containsExactly("2");
    }

    @Test
    void cancelling_a_subscription_releases_it_from_the_live_feed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        List<String> delivered = new ArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        model.cancelSubscription("proj");
        feed.accept(cloudEvent("1", "Created"));

        assertThat(delivered).isEmpty();
        assertThat(model.isRunning("proj")).isFalse();
    }

    @Test
    void wait_until_started_returns_only_once_the_whole_replay_has_been_folded() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));

        CountDownLatch reachedLast = new CountDownLatch(1);
        CountDownLatch releaseLast = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        // Gate the LAST fold rather than the first. The reactor twin's handover records that gating the first does not
        // reproduce the analogous bug, because a prefetch can let the pipeline advance while an early item is still
        // folding.
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            delivered.add(ce.getId());
            if (ce.getId().equals("3")) {
                reachedLast.countDown();
                awaitLatch(releaseLast);
            }
        });

        assertThat(reachedLast.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(subscription.waitUntilStarted(Duration.ofMillis(100))).isFalse();

        releaseLast.countDown();

        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isTrue();
        assertThat(delivered).containsExactly("1", "2", "3");
    }

    @Test
    void events_pushed_during_a_background_replay_are_delivered_after_the_drain() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(__ -> {
        });
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));

        CountDownLatch replayStarted = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            delivered.add(ce.getId());
            if (ce.getId().equals("1")) {
                replayStarted.countDown();
                awaitLatch(releaseReplay);
            }
        });

        assertThat(replayStarted.await(5, TimeUnit.SECONDS)).isTrue();
        // Live while the replay is parked. The handover buffers it rather than folding it out of order.
        feed.accept(cloudEvent("live", "Updated"));
        releaseReplay.countDown();
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isTrue();

        assertThat(delivered).containsExactly("1", "2", "live");
    }

    @Test
    void stopping_the_model_halts_a_replay_in_flight_and_leaves_the_marker_unwritten() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<PushSubscriptionModel> sink = new AtomicReference<>();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            PushSubscriptionModel current = sink.get();
            if (current != null) {
                current.accept(events);
            }
        });
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));

        PushSubscriptionModel feed1 = new PushSubscriptionModel();
        feed1.liveFeedReady();
        sink.set(feed1);
        CountDownLatch firstFolded = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        List<String> firstRun = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel stopped = new CatchupThenPushSubscriptionModel(store, feed1, marker);
        // Park inside the first fold so stop() genuinely lands mid-replay. Without the park the three events replay
        // faster than the test can stop anything, and the assertions below would pass against a completed catch-up.
        Subscription subscription = stopped.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            firstRun.add(ce.getId());
            firstFolded.countDown();
            awaitLatch(releaseFold);
        });

        assertThat(firstFolded.await(5, TimeUnit.SECONDS)).isTrue();
        stopped.stop();
        releaseFold.countDown();

        // Not started, but not a failure either, so this reports false rather than throwing.
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();
        assertThat(stopped.isRunning("proj")).isFalse();
        assertThat(firstRun).isNotEmpty();

        // The whole point: a partial replay must not look like a finished one. If the marker were written here, the
        // next start would skip the replay and the events never folded would be lost with nothing to show for it.
        assertThat(marker.exists("proj")).isFalse();

        PushSubscriptionModel feed2 = new PushSubscriptionModel();
        feed2.liveFeedReady();
        sink.set(feed2);
        List<String> secondRun = new CopyOnWriteArrayList<>();
        new CatchupThenPushSubscriptionModel(store, feed2, marker)
                .subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> secondRun.add(ce.getId()))
                .waitUntilStarted();

        assertThat(secondRun).containsExactly("1", "2", "3");
        assertThat(marker.exists("proj")).isTrue();
    }

    @Test
    void starting_the_model_again_replays_a_catch_up_that_was_stopped() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));

        CountDownLatch firstFolded = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        List<String> folded = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        // Park inside the first fold so stop() lands mid-replay rather than after it.
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            folded.add(ce.getId());
            firstFolded.countDown();
            awaitLatch(releaseFold);
        });

        assertThat(firstFolded.await(5, TimeUnit.SECONDS)).isTrue();
        model.stop();
        releaseFold.countDown();
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();

        // This is what used to be impossible. The registration was cancelled on the stopped path, so start() brought
        // back only the live feed and the subscription never came back: isRunning() said true while isRunning(id)
        // said false, and the projection was silently dead. A stop is not a failure (ADR 104), so it replays again,
        // which is the answer CatchupProjectionFeed.stopCatchUp() already recorded.
        model.start(true);

        awaitHandover(model, marker, "proj");

        assertThat(marker.exists("proj")).isTrue();
        assertThat(model.isRunning("proj")).isTrue();
        assertThat(model.isCatchingUp("proj")).isFalse();
        // The whole history again, because nothing was marked and this model keeps no replay cursor. The first,
        // partly folded run is still in there, which is the at-least-once contract the fold has to tolerate anyway.
        assertThat(folded).endsWith("1", "2", "3");

        // And a live write is handled afterwards, so the handover really did hand over rather than just stop replaying.
        store.write("s1", List.of(cloudEvent("4", "Updated")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(folded).endsWith("2", "3", "4"));
    }

    @Test
    void a_replay_whose_start_listener_fails_on_start_is_replayed_by_a_later_start() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        CountDownLatch folding = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        List<String> folded = new CopyOnWriteArrayList<>();
        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            folded.add(ce.getId());
            if (folded.size() == 1) {
                folding.countDown();
                awaitLatch(releaseFold);
            }
        });

        assertThat(folding.await(5, TimeUnit.SECONDS)).isTrue();
        model.stop();
        releaseFold.countDown();
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();

        AtomicBoolean listenerFails = new AtomicBoolean(true);
        IllegalStateException listenerFailure = new IllegalStateException("listener boom");
        model.listenForCatchup("sub", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (listenerFails.get()) {
                    throw listenerFailure;
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });

        assertThat(catchThrowable(() -> model.start(true))).isSameAs(listenerFailure);
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(marker.exists("sub")).isFalse();

        listenerFails.set(false);
        model.start(true);

        awaitHandover(model, marker, "sub");
        assertThat(marker.exists("sub")).isTrue();
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(model.isRunning("sub")).isTrue();
        assertThat(folded).endsWith("1", "2", "3");
    }

    @Test
    void a_subscribe_whose_start_listener_fails_leaves_no_subscription_behind() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        AtomicBoolean listenerFails = new AtomicBoolean(true);
        IllegalStateException listenerFailure = new IllegalStateException("listener boom");
        model.listenForCatchup("sub", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (listenerFails.get()) {
                    throw listenerFailure;
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        List<String> folded = new CopyOnWriteArrayList<>();

        assertThat(catchThrowable(() -> model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> folded.add(ce.getId())))).isSameAs(listenerFailure);
        listenerFails.set(false);
        model.stop();
        model.start(true);

        // A replay runs on another thread, so the handler has to stay untouched for a while
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(folded).isEmpty());
        assertThat(model.isCatchingUp("sub")).isFalse();

        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> folded.add(ce.getId()));
        awaitHandover(model, marker, "sub");
        store.write("s1", List.of(cloudEvent("4", "Updated")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(folded).containsExactly("1", "2", "3", "4"));
    }

    @Test
    void a_replacement_subscribed_by_a_failing_start_listener_survives_the_failed_subscribe() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        AtomicBoolean firstStart = new AtomicBoolean(true);
        IllegalStateException listenerFailure = new IllegalStateException("listener boom");
        List<String> replaced = new CopyOnWriteArrayList<>();
        List<String> replacement = new CopyOnWriteArrayList<>();
        model.listenForCatchup("sub", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (firstStart.getAndSet(false)) {
                    model.cancelSubscription("sub");
                    model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> replacement.add(ce.getId()));
                    throw listenerFailure;
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });

        assertThat(catchThrowable(() -> model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> replaced.add(ce.getId())))).isSameAs(listenerFailure);

        awaitHandover(model, marker, "sub");
        store.write("s1", List.of(cloudEvent("4", "Updated")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(replacement).containsExactly("1", "2", "3", "4"));
        assertThat(model.isRunning("sub")).isTrue();
        assertThat(replaced).isEmpty();
    }

    /**
     * A Copilot review finding: {@code launchReplay}'s completion used to remove its {@code interruptibleReplays}
     * entry by key alone, the same mistake {@code forget(..)} already guards against for {@code replayingSubscriptions}
     * by comparing the {@link java.util.concurrent.Future} identity instead. An old attempt under {@code "sub"},
     * still blocked when {@code cancelSubscription("sub")} runs, can finish (fail, here) after a fresh
     * {@code subscribe("sub", ...)} has already put a new launcher in the map for a replay this test then stops. If
     * the old attempt's completion evicted that launcher by key, {@code start(true)} would find nothing to relaunch
     * and the subscription would stay silently dead. It has to survive instead.
     */
    @Test
    void an_old_replays_late_completion_after_a_cancel_and_resubscribe_does_not_evict_the_new_replays_launcher() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        CountDownLatch oldReplayParked = new CountDownLatch(1);
        CountDownLatch releaseOldReplay = new CountDownLatch(1);
        RuntimeException oldReplayFailure = new RuntimeException("old replay boom");
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            oldReplayParked.countDown();
            awaitLatch(releaseOldReplay);
            throw oldReplayFailure;
        });
        assertThat(oldReplayParked.await(5, TimeUnit.SECONDS)).isTrue();

        // Cancelling does not stop the old replay's thread, only the registration and the map entries it owned at
        // this moment. The old replay is left running, blocked, entirely unaware it has been cancelled.
        model.cancelSubscription("sub");

        CountDownLatch newReplayParked = new CountDownLatch(1);
        CountDownLatch releaseNewReplay = new CountDownLatch(1);
        List<String> newReplayFolded = new CopyOnWriteArrayList<>();
        Subscription newSubscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            newReplayFolded.add(ce.getId());
            newReplayParked.countDown();
            awaitLatch(releaseNewReplay);
        });
        assertThat(newReplayParked.await(5, TimeUnit.SECONDS)).isTrue();

        // Stopped legitimately, mid-replay, exactly like starting_the_model_again_replays_a_catch_up_that_was_stopped
        // above, so interruptibleReplays keeps this launcher on purpose, for start(true) to relaunch later.
        model.stop();
        releaseNewReplay.countDown();
        assertThat(newSubscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();

        // The old replay finishes (fails) only now, well after the new one was legitimately stopped and kept.
        // Given a moment to run its cleanup before relaunching, so start(true) below races against the completed
        // cleanup rather than the still-running failure handler.
        releaseOldReplay.countDown();
        Thread.sleep(200);

        model.start(true);

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((!model.isRunning("sub") || model.isCatchingUp("sub")) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }

        assertThat(model.isRunning("sub")).as("the stopped launcher survived the old replay's late, stale-by-key completion")
                .isTrue();
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(newReplayFolded).endsWith("1", "2", "3");
    }

    /**
     * Adversarial verification companion to the failure-path test above: the same self-referencing compare-and-remove
     * (interruptibleReplays.remove(subscriptionId, ownLaunch.get())) also has to hold on the SUCCESS completion path,
     * not only the failure one. An old attempt under "sub", parked folding its last event when
     * cancelSubscription("sub") runs, finishes successfully (reaches live, no exception) only after a fresh
     * subscribe("sub", ...) has already put a new launcher in the map for a replay this test then stops. If the old
     * attempt's successful completion evicted that launcher by key rather than by identity, start(true) would find
     * nothing to relaunch and the subscription would stay silently dead, the same hazard the failure path has.
     */
    @Test
    void an_old_replays_late_successful_completion_after_a_cancel_and_resubscribe_does_not_evict_the_new_replays_launcher() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        CountDownLatch oldReplayParkedOnLastEvent = new CountDownLatch(1);
        CountDownLatch releaseOldReplay = new CountDownLatch(1);
        List<String> oldReplayFolded = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            oldReplayFolded.add(ce.getId());
            if (ce.getId().equals("3")) {
                // The last event in the store: keepReplaying() has already passed for it, and the loop's own
                // hasNext() is what ends the replay next, not another keepReplaying() check, so parking here and
                // then returning normally (no throw) drives the replay into catchUp's genuine success path
                // (BlockingHandover's deliverBufferAndGoLive, then markCaughtUp, then return true) regardless of what happens to this
                // subscription id while parked.
                oldReplayParkedOnLastEvent.countDown();
                awaitLatch(releaseOldReplay);
            }
        });
        assertThat(oldReplayParkedOnLastEvent.await(5, TimeUnit.SECONDS)).isTrue();

        // Cancelling does not stop the old replay's thread, only the registration and the map entries it owned at
        // this moment. The old replay is left running, blocked, entirely unaware it has been cancelled.
        model.cancelSubscription("sub");

        CountDownLatch newReplayParked = new CountDownLatch(1);
        CountDownLatch releaseNewReplay = new CountDownLatch(1);
        List<String> newReplayFolded = new CopyOnWriteArrayList<>();
        Subscription newSubscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            newReplayFolded.add(ce.getId());
            newReplayParked.countDown();
            awaitLatch(releaseNewReplay);
        });
        assertThat(newReplayParked.await(5, TimeUnit.SECONDS)).isTrue();

        // Stopped legitimately, mid-replay, exactly like starting_the_model_again_replays_a_catch_up_that_was_stopped
        // above, so interruptibleReplays keeps this launcher on purpose, for start(true) to relaunch later.
        model.stop();
        releaseNewReplay.countDown();
        assertThat(newSubscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();

        // The old replay reaches live (succeeds) only now, well after the new one was legitimately stopped and kept.
        // Given a moment to run its own completion cleanup before relaunching, so start(true) below races against
        // the completed cleanup rather than the still-running success handler.
        releaseOldReplay.countDown();
        Thread.sleep(200);
        assertThat(oldReplayFolded).containsExactly("1", "2", "3");

        model.start(true);

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((!model.isRunning("sub") || model.isCatchingUp("sub")) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }

        assertThat(model.isRunning("sub")).as("the stopped launcher survived the old replay's late, stale-by-key "
                + "successful completion").isTrue();
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(newReplayFolded).endsWith("1", "2", "3");
    }

    /**
     * A Copilot review of this PR caught what the compare-and-remove fix above still missed: it guards the map
     * removal, but {@code BlockingHandover.catchUp}'s per-payload ownership check only ever runs before a fold,
     * never after the last one. An old replay parked on its last event when {@code cancelSubscription} plus a
     * fresh {@code subscribe} moves the id on unblocks straight into {@code hasNext() == false}, skipping that
     * check entirely, and would have reached {@code markCaughtUp()} (and the new replay's own pending pause) for
     * a history the id's actual owner never folded. Fixed by asking the same ownership question once more, right
     * after the loop, before either side effect runs.
     */
    @Test
    void an_old_replays_late_completion_does_not_write_the_new_subscriptions_marker_or_consume_its_pending_pause() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        CountDownLatch oldReplayParkedOnLastEvent = new CountDownLatch(1);
        CountDownLatch releaseOldReplay = new CountDownLatch(1);
        List<String> oldReplayFolded = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            oldReplayFolded.add(ce.getId());
            if (ce.getId().equals("3")) {
                oldReplayParkedOnLastEvent.countDown();
                awaitLatch(releaseOldReplay);
            }
        });
        assertThat(oldReplayParkedOnLastEvent.await(5, TimeUnit.SECONDS)).isTrue();

        // Cancelling does not stop the old replay's thread, only the registration and the map entries it owned at
        // this moment. The old replay is left running, blocked, entirely unaware it has been cancelled.
        model.cancelSubscription("sub");

        CountDownLatch newReplayParkedOnFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseNewReplay = new CountDownLatch(1);
        List<String> newReplayFolded = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            newReplayFolded.add(ce.getId());
            newReplayParkedOnFirstEvent.countDown();
            awaitLatch(releaseNewReplay);
        });
        assertThat(newReplayParkedOnFirstEvent.await(5, TimeUnit.SECONDS)).isTrue();

        // Registered as replaying (still parked on its own first event), so this records a pause request for the
        // handover to apply once ITS OWN replay finishes, not the stale one's.
        model.pauseSubscription("sub");
        assertThat(model.isPaused("sub")).isTrue();

        // The old replay reaches its own, late, stale completion only now, well after the id moved on.
        releaseOldReplay.countDown();
        Thread.sleep(200);
        assertThat(oldReplayFolded).containsExactly("1", "2", "3");

        // Neither of the new subscription's own state was touched by the stale replay's completion. The marker
        // it would write says the whole history is durably applied, which is false for the projection actually
        // registered under this id right now, and the live feed itself must not have been paused yet either, or
        // the pending request the assertion above already confirmed would have been consumed for nothing.
        assertThat(marker.exists("sub")).as("the old replay's late completion must not mark the new subscription "
                        + "caught up for a history the projection registered under this id never folded")
                .isFalse();
        assertThat(feed.isPaused("sub")).as("the pending pause survives the old replay's late completion, still "
                + "waiting for the new replay's own completion to apply it").isFalse();
        assertThat(model.isPaused("sub")).as("still pending, not lost").isTrue();

        // The new replay finishes for real now, and its own completion is what applies the pause that was always
        // meant for it, and writes the marker that actually reflects what this registration folded.
        releaseNewReplay.countDown();
        long pauseDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!feed.isPaused("sub") && System.nanoTime() < pauseDeadline) {
            Thread.sleep(10);
        }
        assertThat(feed.isPaused("sub")).as("the new replay's own completion applies the pause that was always "
                + "meant for it").isTrue();
        assertThat(marker.exists("sub")).as("only the new replay's own completion marks this subscription "
                + "caught up").isTrue();
    }

    /**
     * The last {@code keepReplaying()} check sits at the end of the drain, right before the handover goes live, so a
     * replay can only lose its ownership after it from there on. {@code markCaughtUp()} has run by then, and the
     * window left for a stale completion is the one before {@code completeIfStillOwned}, which the model exposes a
     * hook for. Parking the old replay there reproduces it.
     */
    @Test
    void an_old_replays_ownership_lapsing_before_its_completion_does_not_consume_the_new_subscriptions_pending_pause() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        CountDownLatch oldReplayInCompletionWindow = new CountDownLatch(1);
        CountDownLatch releaseOldReplay = new CountDownLatch(1);
        AtomicBoolean parkTheOldReplay = new AtomicBoolean(true);
        model.runBeforeCompletingCatchup(() -> {
            if (parkTheOldReplay.getAndSet(false)) {
                oldReplayInCompletionWindow.countDown();
                awaitLatch(releaseOldReplay);
            }
        });
        List<String> oldReplayFolded = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> oldReplayFolded.add(ce.getId()));
        assertThat(oldReplayInCompletionWindow.await(5, TimeUnit.SECONDS)).as("the old replay is in the completion window").isTrue();

        // Ownership moves here, with the old replay parked after its last check and before the guarded completion.
        model.cancelSubscription("sub");
        CountDownLatch newReplayParkedOnFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseNewReplay = new CountDownLatch(1);
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            newReplayParkedOnFirstEvent.countDown();
            awaitLatch(releaseNewReplay);
        });
        assertThat(newReplayParkedOnFirstEvent.await(5, TimeUnit.SECONDS)).isTrue();
        model.pauseSubscription("sub");
        assertThat(model.isPaused("sub")).isTrue();

        // The old replay's completion runs only now, well after the id moved on.
        releaseOldReplay.countDown();
        Thread.sleep(200);

        assertThat(oldReplayFolded).containsExactly("1");
        assertThat(marker.exists("sub")).as("the cancel deleted the marker and the old replay's late completion must "
                + "not write the new subscription one").isFalse();
        assertThat(feed.isPaused("sub")).as("the pending pause survives the old replay's late completion, still "
                + "waiting for the new replay's own completion to apply it").isFalse();
        assertThat(model.isPaused("sub")).as("still pending, not lost").isTrue();

        releaseNewReplay.countDown();
        long pauseDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!feed.isPaused("sub") && System.nanoTime() < pauseDeadline) {
            Thread.sleep(10);
        }
        assertThat(feed.isPaused("sub")).as("the new replay's own completion applies the pause that was always "
                + "meant for it").isTrue();
        assertThat(marker.exists("sub")).as("only the new replay's own completion marks this subscription "
                + "caught up").isTrue();
    }

    /**
     * Adversarial verification of {@code completeIfStillOwned}: its ownership check runs under the model's own
     * monitor, the same one {@code cancelSubscription} and {@code launchReplay}'s registering put use, purely to
     * make the check-then-write atomic with those two. Nothing in the guarded completion calls back into
     * {@link org.occurrent.subscription.api.blocking.internal.BlockingHandover}'s own lock, and nothing that holds
     * that lock calls back into the model's monitor, so the two never wait on each other. This races a replay's own
     * completion against a concurrent {@code cancelSubscription} plus resubscribe for the same id and asserts both
     * finish within a bounded timeout instead of hanging.
     */
    @Test
    void a_completing_replay_and_a_concurrent_cancel_plus_resubscribe_never_deadlock_on_the_models_monitor() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        CountDownLatch parkedOnOnlyEvent = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            parkedOnOnlyEvent.countDown();
            awaitLatch(releaseFold);
        });
        assertThat(parkedOnOnlyEvent.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch bothReady = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);

        // Unblocks the parked fold, so the pre-existing replay thread runs the post-loop keepReplaying() check,
        // drains, and reaches both completeIfStillOwned call sites (markCaughtUp, then the forget-plus-pending-pause
        // completion), each acquiring the model's monitor.
        Thread releaseTrigger = new Thread(() -> {
            bothReady.countDown();
            awaitLatch(go);
            releaseFold.countDown();
        }, "release-trigger");

        // Acquires the SAME monitor, first for cancelSubscription's removal, then again for the new launcher's
        // registering put inside launchReplay, racing directly against the replay thread above.
        Thread cancelAndResubscribe = new Thread(() -> {
            bothReady.countDown();
            awaitLatch(go);
            model.cancelSubscription("sub");
            model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            });
        }, "cancel-and-resubscribe");

        releaseTrigger.start();
        cancelAndResubscribe.start();
        assertThat(bothReady.await(5, TimeUnit.SECONDS)).isTrue();
        go.countDown();

        releaseTrigger.join(5_000);
        cancelAndResubscribe.join(5_000);

        assertThat(releaseTrigger.isAlive()).as("no deadlock between completeIfStillOwned and a concurrent "
                + "cancelSubscription/subscribe racing for the model's monitor").isFalse();
        assertThat(cancelAndResubscribe.isAlive()).as("no deadlock between completeIfStillOwned and a concurrent "
                + "cancelSubscription/subscribe racing for the model's monitor").isFalse();

        // Sane and live either way, regardless of which side won the race.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (model.isCatchingUp("sub") && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(model.isCatchingUp("sub")).as("the winning replay, old or new, eventually finishes catching up")
                .isFalse();
        assertThat(model.isRunning("sub")).isTrue();
    }

    /**
     * Adversarial verification of the failure path: an old replay that throws after a same-id cancel-and-resubscribe
     * only ever reaches the unguarded, by-identity {@code forget(..)} call, never {@code completeIfStillOwned}, since
     * the failure branch neither writes the catch-up marker nor consumes a pending pause. This confirms that leaves
     * every id-keyed write belonging to the NEW subscription untouched: its {@code replayingSubscriptions} entry,
     * its pending pause, and the live feed's own pause state.
     */
    @Test
    void an_old_replays_stale_failure_leaves_the_new_subscriptions_registration_and_pending_pause_untouched() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated"), cloudEvent("3", "Updated")));
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);

        CountDownLatch oldReplayParked = new CountDownLatch(1);
        CountDownLatch releaseOldReplay = new CountDownLatch(1);
        RuntimeException oldReplayFailure = new RuntimeException("old replay boom");
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            oldReplayParked.countDown();
            awaitLatch(releaseOldReplay);
            throw oldReplayFailure;
        });
        assertThat(oldReplayParked.await(5, TimeUnit.SECONDS)).isTrue();

        // Cancelling does not stop the old replay's thread, only the registration and the map entries it owned at
        // this moment.
        model.cancelSubscription("sub");

        CountDownLatch newReplayParkedOnFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseNewReplay = new CountDownLatch(1);
        List<String> newReplayFolded = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            newReplayFolded.add(ce.getId());
            newReplayParkedOnFirstEvent.countDown();
            awaitLatch(releaseNewReplay);
        });
        assertThat(newReplayParkedOnFirstEvent.await(5, TimeUnit.SECONDS)).isTrue();
        model.pauseSubscription("sub");
        assertThat(model.isPaused("sub")).isTrue();
        assertThat(model.isCatchingUp("sub")).isTrue();

        // The old replay's failure runs only now, well after ownership moved to the new registration.
        releaseOldReplay.countDown();
        Thread.sleep(200);

        assertThat(model.isCatchingUp("sub")).as("the new replay's own registration in replayingSubscriptions must "
                + "survive the old replay's stale failure").isTrue();
        assertThat(model.isPaused("sub")).as("the new subscription's pending pause must survive the old replay's "
                + "stale failure untouched").isTrue();
        assertThat(feed.isPaused("sub")).as("not consumed by the old replay's failure, which never reaches the "
                + "pending-pause consumption at all").isFalse();
        assertThat(marker.exists("sub")).as("the failure path never calls markCaughtUp").isFalse();

        // And the new replay still completes normally afterwards, unaffected by the stale failure.
        releaseNewReplay.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!feed.isPaused("sub") && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(feed.isPaused("sub")).as("the new replay's own completion applies the pause that was always "
                + "meant for it").isTrue();
        assertThat(marker.exists("sub")).isTrue();
        assertThat(newReplayFolded).containsExactly("1", "2", "3");
    }

    /**
     * Adversarial verification that relaunching a legitimately interrupted replay still works normally after a
     * stale, same-id replay's late completion was refused on both {@code completeIfStillOwned} call sites
     * (the marker write, and the forget-plus-pending-pause after catchUp(..) returns). A cancel blocked inside its
     * marker delete holds the id's marker lock while the entry that says the old replay owns the id is still there,
     * so the old replay passes its last check and waits for the lock. Ownership moves when the delete returns, which
     * is after that check and before the marker write. The old replay is then parked before its completion, and the
     * new subscription's replay is stopped and relaunched while it is, so the relaunch and the stale replay's
     * refused completion are interleaved rather than sequential.
     */
    @Test
    void relaunching_an_interrupted_replay_still_completes_normally_after_an_old_replays_stale_completion_was_refused_on_both_paths() throws Exception {
        BlockingDeleteCheckpointStorage marker = new BlockingDeleteCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(externallyFed(store), feed, marker);

        CountDownLatch oldReplayParkedOnHistoricalEvent = new CountDownLatch(1);
        CountDownLatch releaseHistoricalEvent = new CountDownLatch(1);
        CountDownLatch oldReplayInCompletionWindow = new CountDownLatch(1);
        CountDownLatch releaseOldReplay = new CountDownLatch(1);
        AtomicBoolean parkTheOldReplay = new AtomicBoolean(true);
        model.runBeforeCompletingCatchup(() -> {
            if (parkTheOldReplay.getAndSet(false)) {
                oldReplayInCompletionWindow.countDown();
                awaitLatch(releaseOldReplay);
            }
        });
        List<String> oldReplayFolded = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            oldReplayFolded.add(ce.getId());
            if (ce.getId().equals("1")) {
                oldReplayParkedOnHistoricalEvent.countDown();
                awaitLatch(releaseHistoricalEvent);
            }
        });
        assertThat(oldReplayParkedOnHistoricalEvent.await(5, TimeUnit.SECONDS)).isTrue();

        // Arrives as a live event the still-replaying handover only buffers.
        store.write("s1", List.of(cloudEvent("2-live", "Updated")));

        marker.blockNextDelete();
        Thread cancelling = new Thread(() -> model.cancelSubscription("sub"), "cancel-blocked-in-delete");
        cancelling.setDaemon(true);
        cancelling.start();
        try {
            assertThat(marker.deleting.await(5, TimeUnit.SECONDS)).as("the cancel is inside its marker delete").isTrue();

            // The entry is still there, so the old replay's last check passes and it waits for the marker lock.
            releaseHistoricalEvent.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!markerWriteIsWaiting(model, "sub") && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(markerWriteIsWaiting(model, "sub")).as("the old replay passed its last check and waits to write its marker").isTrue();

            marker.releaseDelete.countDown();
            assertThat(oldReplayInCompletionWindow.await(5, TimeUnit.SECONDS)).as("the old replay is in the completion window").isTrue();
            cancelling.join(5_000);
            assertThat(marker.exists("sub")).as("the old replay's marker write was refused once the cancel moved the id").isFalse();
        } finally {
            marker.releaseDelete.countDown();
            releaseHistoricalEvent.countDown();
        }

        CountDownLatch newReplayParkedOnFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseNewReplay = new CountDownLatch(1);
        List<String> newReplayFolded = new CopyOnWriteArrayList<>();
        Subscription newSubscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            newReplayFolded.add(ce.getId());
            newReplayParkedOnFirstEvent.countDown();
            awaitLatch(releaseNewReplay);
        });
        assertThat(newReplayParkedOnFirstEvent.await(5, TimeUnit.SECONDS)).isTrue();

        // Interrupts the new replay legitimately, mid-fold: its own launcher survives in interruptibleReplays for
        // start(true) to relaunch, and its replayingSubscriptions entry is dropped by its own (unguarded) forget().
        model.stop();
        releaseNewReplay.countDown();
        assertThat(newSubscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();
        assertThat(model.isCatchingUp("sub")).isFalse();

        // The old replay's guarded completion runs only now, well after ownership moved to the (now-stopped and
        // forgotten) new registration. Refused there as its marker write was.
        releaseOldReplay.countDown();
        Thread.sleep(200);
        assertThat(oldReplayFolded).containsExactly("1", "2-live");
        assertThat(marker.exists("sub")).as("the old replay's stale success must not mark a subscription its "
                + "history was never actually caught up for").isFalse();

        // The interrupted new replay relaunches and completes normally, unaffected by the stale replay's refused
        // completion.
        model.start(true);

        awaitHandover(model, marker, "sub");

        assertThat(marker.exists("sub")).as("the relaunched replay's own completion writes the marker").isTrue();
        assertThat(model.isRunning("sub")).isTrue();
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(newReplayFolded).endsWith("1", "2-live");

        // And the live feed genuinely works afterwards, so the relaunch really did hand over.
        feed.accept(cloudEvent("3-post", "Updated"));
        assertThat(newReplayFolded).endsWith("2-live", "3-post");
    }

    // Whether a thread waits for the marker lock of the id, which is where a marker write stands while a cancel holds it.
    @SuppressWarnings("unchecked")
    private static boolean markerWriteIsWaiting(CatchupThenPushSubscriptionModel model, String subscriptionId) {
        try {
            java.lang.reflect.Field field = CatchupThenPushSubscriptionModel.class.getDeclaredField("markerLocks");
            field.setAccessible(true);
            java.util.concurrent.locks.ReentrantLock lock = ((java.util.Map<String, java.util.concurrent.locks.ReentrantLock>) field.get(model)).get(subscriptionId);
            return lock != null && lock.hasQueuedThreads();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    // Holds the delete it is told to, inside the cancel that called it, until released.
    private static final class BlockingDeleteCheckpointStorage extends InMemoryCheckpointStorage {
        private final CountDownLatch deleting = new CountDownLatch(1);
        private final CountDownLatch releaseDelete = new CountDownLatch(1);
        private final AtomicBoolean blockNextDelete = new AtomicBoolean();

        private void blockNextDelete() {
            blockNextDelete.set(true);
        }

        @Override
        public void delete(String subscriptionId) {
            if (blockNextDelete.getAndSet(false)) {
                deleting.countDown();
                awaitLatch(releaseDelete);
            }
            super.delete(subscriptionId);
        }
    }

    @Test
    void starting_the_model_without_resuming_subscriptions_leaves_a_stopped_replay_for_resume_to_pick_up() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));

        CountDownLatch firstFolded = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        List<String> folded = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            folded.add(ce.getId());
            firstFolded.countDown();
            awaitLatch(releaseFold);
        });

        assertThat(firstFolded.await(5, TimeUnit.SECONDS)).isTrue();
        model.stop();
        releaseFold.countDown();
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();

        // "Do not resume subscriptions automatically" has to mean the replay stays down too, or the flag would be
        // ignored for exactly the subscriptions whose catch-up is the thing that was stopped.
        model.start(false);
        Thread.sleep(200);

        assertThat(model.isCatchingUp("proj")).isFalse();
        assertThat(marker.exists("proj")).isFalse();

        // The caller picks it up one at a time instead, and resuming means replaying again: there is no cursor.
        assertThat(model.resumeSubscription("proj").waitUntilStarted(Duration.ofSeconds(5))).isTrue();

        assertThat(marker.exists("proj")).isTrue();
        assertThat(folded).endsWith("1", "2");
        store.write("s1", List.of(cloudEvent("3", "Updated")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(folded).endsWith("1", "2", "3"));
    }

    @Test
    void a_failed_catch_up_is_not_replayed_by_starting_the_model_again() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failingReader(), feed, null);

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
        });
        assertThat(catchThrowable(subscription::waitUntilStarted)).isInstanceOf(IllegalStateException.class);

        // Stopped and failed are not the same state. Restarting a replay that failed would turn a loud refusal into a
        // restart loop, so only a stop is reversible. A failure needs cancelSubscription and a fresh subscribe.
        model.stop();
        model.start(true);

        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(catchThrowable(() -> feed.accept(cloudEvent("1", "Created"))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
    }

    @Test
    void an_error_from_the_fold_surfaces_unchanged_and_leaves_the_registration_refusing() {
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        PositionOrderedReader reader = reader(() -> {
            throw new NoClassDefFoundError("lazily loaded class boom");
        }, 0);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, liveFeed, null);

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
        });
        Throwable thrown = catchThrowable(subscription::waitUntilStarted);

        assertThat(thrown).isInstanceOf(NoClassDefFoundError.class).hasMessageContaining("lazily loaded class boom");
        // An Error, not a RuntimeException, and it has to refuse just the same. The handover used to record only
        // RuntimeException, which was survivable while this model released the registration on failure. It no longer
        // does, so an unrecorded Error would leave a handover quietly buffering live events and acknowledging them
        // into a replay that is never coming back.
        assertThat(catchThrowable(() -> liveFeed.accept(cloudEvent("1", "Created"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Catch-up failed")
                .hasRootCauseInstanceOf(NoClassDefFoundError.class);
    }

    @Test
    void a_caller_that_never_waits_still_gets_a_refusing_registration_on_failure() throws Exception {
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failingReader(), liveFeed, null);

        // Deliberately no waitUntilStarted, which is what startupMode = BACKGROUND does.
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
        });

        // The failure is recorded on the replay thread, so it lands without anyone joining it. The registration stays,
        // which is the point: under BACKGROUND nobody is waiting to be told, so the queue backing up is the signal.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (model.isCatchingUp("sub") && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(model.isCatchingUp("sub")).isFalse();
        assertThat(liveFeed.subscriptionIds()).contains("sub");
        assertThat(catchThrowable(() -> liveFeed.accept(cloudEvent("1", "Created"))))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
    }

    // --- isReadyForLiveDelivery(String), the accessor a CloudEvent-level broker source can optionally pace its own
    // consumption on (RabbitMqCloudEventSource and KafkaCloudEventSource's readinessSource), skipping a fetch it
    // can predict would only come back DEFERRED. acceptOrDefer(...) already refuses rather than buffers, so
    // acknowledgement safety never depends on this. It only cuts down on refuse-and-redeliver round trips. ---

    @Test
    void an_id_the_model_has_never_seen_is_not_ready_for_live_delivery() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        assertThat(model.isReadyForLiveDelivery("never-subscribed")).isFalse();
    }

    @Test
    void is_ready_for_live_delivery_is_false_while_the_replay_is_still_running_and_true_once_it_drains() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        CountDownLatch replayReached = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);

        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            replayReached.countDown();
            awaitLatch(releaseReplay);
        });
        assertThat(replayReached.await(10, TimeUnit.SECONDS)).isTrue();

        // Not yet. The replay is still applying its history, and a source pacing itself on this answer skips a
        // fetch here rather than pulling a message off the broker only to have acceptOrDefer(...) refuse it.
        assertThat(model.isReadyForLiveDelivery("proj")).isFalse();

        releaseReplay.countDown();
        subscription.waitUntilStarted();

        assertThat(model.isReadyForLiveDelivery("proj")).isTrue();
    }

    /**
     * The buffering case specifically, distinct from the mid-replay case above. A live event that arrives while the
     * replay is still in flight is only queued in the handover, not yet applied to the projection, so readiness must
     * stay false for it too until the drain actually runs, the same "buffered, not durable" state
     * {@code BlockingHandover} documents.
     */
    @Test
    void is_ready_for_live_delivery_is_false_while_a_live_event_is_only_buffered_ahead_of_the_drain() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(__ -> {
        });
        store.write("s1", List.of(cloudEvent("1", "Created")));

        CountDownLatch replayStarted = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            delivered.add(ce.getId());
            replayStarted.countDown();
            awaitLatch(releaseReplay);
        });
        assertThat(replayStarted.await(5, TimeUnit.SECONDS)).isTrue();

        feed.accept(cloudEvent("live", "Updated"));
        // Buffered, not yet applied. Still not ready, even though the live feed already accepted the event.
        assertThat(model.isReadyForLiveDelivery("proj")).isFalse();
        assertThat(delivered).doesNotContain("live");

        releaseReplay.countDown();
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isTrue();

        assertThat(model.isReadyForLiveDelivery("proj")).isTrue();
        assertThat(delivered).containsExactly("1", "live");
    }

    @Test
    void is_ready_for_live_delivery_stays_false_across_a_stop_mid_replay_and_becomes_true_once_a_relaunch_drains() throws Exception {
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));

        CountDownLatch firstFolded = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        List<String> folded = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            folded.add(ce.getId());
            firstFolded.countDown();
            awaitLatch(releaseFold);
        });

        assertThat(firstFolded.await(5, TimeUnit.SECONDS)).isTrue();
        model.stop();
        releaseFold.countDown();
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(5))).isFalse();

        // Stopped, same handover kept. Still not ready, not merely "unknown".
        assertThat(model.isReadyForLiveDelivery("proj")).isFalse();

        model.start(true);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!marker.exists("proj") && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }

        assertThat(model.isReadyForLiveDelivery("proj")).isTrue();
    }

    @Test
    void is_ready_for_live_delivery_is_permanently_false_after_a_catch_up_failure() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failingReader(), feed, null);

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
        });
        assertThat(catchThrowable(subscription::waitUntilStarted)).isInstanceOf(IllegalStateException.class);

        assertThat(model.isReadyForLiveDelivery("sub")).isFalse();

        // Restarting a failed catch-up does not clear the failure (only cancelSubscription + a fresh subscribe does),
        // so this must keep answering false rather than flip true just because start(true) ran.
        model.stop();
        model.start(true);

        assertThat(model.isReadyForLiveDelivery("sub")).isFalse();
    }

    @Test
    void is_ready_for_live_delivery_is_false_once_a_subscription_is_cancelled() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
        }).waitUntilStarted();
        assertThat(model.isReadyForLiveDelivery("proj")).isTrue();

        model.cancelSubscription("proj");

        // The handover is gone along with the registration, the same "nothing here is tracking this id" answer as
        // an id never subscribed at all.
        assertThat(model.isReadyForLiveDelivery("proj")).isFalse();
    }

    // accept(..) buffers an event arriving during the replay. A broker can deliver it again, so
    // acceptOrDefer(..) refuses it instead and the handler never sees this delivery.
    @Test
    void accept_or_defer_during_the_replay_returns_deferred_and_the_handler_never_sees_the_event() {
        List<RoutingOutcome> outcomes = new CopyOnWriteArrayList<>();
        PushSubscriptionModel feed = new PushSubscriptionModel(DataFieldReader.refusing(),
                (CloudEvent cloudEvent, RoutingOutcome outcome) -> outcomes.add(outcome));
        feed.liveFeedReady();
        CountDownLatch replayReached = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> folded = new CopyOnWriteArrayList<>();
        PositionOrderedReader reader = reader(() -> Stream.of(cloudEvent("1", "Created")), 1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            folded.add(ce.getId());
            replayReached.countDown();
            awaitLatch(releaseReplay);
        });
        awaitLatch(replayReached);

        RoutingOutcome outcome = feed.acceptOrDefer(cloudEvent("2", "Updated"));
        releaseReplay.countDown();
        subscription.waitUntilStarted();

        assertThat(outcome).isEqualTo(RoutingOutcome.DEFERRED);
        assertThat(folded).containsExactly("1");
        assertThat(outcomes).containsExactly(RoutingOutcome.DEFERRED);
    }

    // stop() stops the live feed too, so the event reaches no subscription at all
    @Test
    void accept_or_defer_after_a_stop_before_the_replay_finished_returns_unavailable() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CountDownLatch replayReached = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> folded = new CopyOnWriteArrayList<>();
        PositionOrderedReader reader = reader(() -> Stream.of(cloudEvent("1", "Created")), 1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            folded.add(ce.getId());
            replayReached.countDown();
            awaitLatch(releaseReplay);
        });
        awaitLatch(replayReached);
        model.stop();

        RoutingOutcome outcome = feed.acceptOrDefer(cloudEvent("2", "Updated"));
        releaseReplay.countDown();

        assertThat(outcome).isEqualTo(RoutingOutcome.UNAVAILABLE);
        assertThat(folded).containsExactly("1");
    }

    @Test
    void accept_or_defer_returns_delivered_once_the_live_event_has_been_handled() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        List<String> delivered = new CopyOnWriteArrayList<>();
        PositionOrderedReader reader = reader(() -> Stream.of(cloudEvent("1", "Created")), 1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        RoutingOutcome outcome = feed.acceptOrDefer(cloudEvent("2", "Updated"));

        assertThat(outcome).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(delivered).containsExactly("1", "2");
    }

    @Test
    void accept_or_defer_returns_delivered_for_a_live_copy_of_an_event_the_replay_already_applied() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        List<String> delivered = new CopyOnWriteArrayList<>();
        PositionOrderedReader reader = reader(() -> Stream.of(cloudEvent("1", "Created")), 1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> delivered.add(ce.getId())).waitUntilStarted();

        RoutingOutcome outcome = feed.acceptOrDefer(cloudEvent("1", "Created"));

        assertThat(outcome).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(delivered).containsExactly("1");
    }

    // The first delivery decides whether the event is applied, so a second copy arriving meanwhile is not acknowledged
    @Test
    void accept_or_defer_returns_deferred_while_an_earlier_delivery_of_the_same_event_is_still_running() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CountDownLatch firstDeliveryRunning = new CountDownLatch(1);
        CountDownLatch releaseFirstDelivery = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader(Stream::empty, 0), feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> {
            // Only the first call blocks, so a second dispatch fails the DEFERRED assertion instead of hanging
            boolean firstCall = delivered.isEmpty();
            delivered.add(ce.getId());
            if (firstCall) {
                firstDeliveryRunning.countDown();
                awaitLatch(releaseFirstDelivery);
            }
        }).waitUntilStarted();

        CompletableFuture<RoutingOutcome> first = CompletableFuture.supplyAsync(() -> feed.acceptOrDefer(cloudEvent("2", "Updated")));
        awaitLatch(firstDeliveryRunning);
        RoutingOutcome second = feed.acceptOrDefer(cloudEvent("2", "Updated"));
        releaseFirstDelivery.countDown();

        assertThat(second).isEqualTo(RoutingOutcome.DEFERRED);
        assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(delivered).containsExactly("2");
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting for the latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // The marker is written before the replay entry is removed, so the marker alone does not mean the handover is done.
    private static void awaitHandover(CatchupThenPushSubscriptionModel model, InMemoryCheckpointStorage marker, String subscriptionId) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!(marker.exists(subscriptionId) && !model.isCatchingUp(subscriptionId) && model.isRunning(subscriptionId))
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
    }

    // --- helpers ---

    private static PositionOrderedReader readerThatOnEachElementPushes(List<CloudEvent> history, CloudEvent pushWhenSeen, PushSubscriptionModel feed) {
        return reader(() -> history.stream().peek(ce -> {
            if (ce == pushWhenSeen) {
                feed.accept(pushWhenSeen);
            }
        }), history.size());
    }

    private static PositionOrderedReader readerThatOnFirstElementPushes(List<CloudEvent> history, CloudEvent pushOnFirst, PushSubscriptionModel feed) {
        return reader(() -> {
            boolean[] pushed = {false};
            return history.stream().peek(ce -> {
                if (!pushed[0]) {
                    pushed[0] = true;
                    if (pushOnFirst != null) {
                        feed.accept(pushOnFirst);
                    }
                }
            });
        }, history.size());
    }

    private static PositionOrderedReader readerThatOnFirstElementPushesMany(List<CloudEvent> history, List<CloudEvent> pushOnFirst, PushSubscriptionModel feed) {
        return reader(() -> {
            boolean[] pushed = {false};
            return history.stream().peek(ce -> {
                if (!pushed[0]) {
                    pushed[0] = true;
                    pushOnFirst.forEach(feed::accept);
                }
            });
        }, history.size());
    }

    private static PositionOrderedReader reader(Supplier<Stream<CloudEvent>> stream, long head) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return stream.get();
            }

            @Override
            public long currentPosition() {
                return head;
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    // Reads the store but is not the store, so the model is not paired with it and its subscriptions take the events
    // the push feed routes to them
    static PositionOrderedReader externallyFed(InMemoryEventStore store) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return store.readInPositionOrder(filter, range);
            }

            @Override
            public long currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return store.writesPosition();
            }
        };
    }

    private static PositionOrderedReader positionlessReader() {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Stream.empty();
            }

            @Override
            public long currentPosition() {
                return 0;
            }

            @Override
            public boolean writesPosition() {
                return false;
            }
        };
    }

    // A handler written in Kotlin can throw a checked exception without declaring it, and this model has to treat it
    // as the failure it is: the replay entry goes, so isCatchingUp(id) stops answering true for a replay that ended,
    // and the registration stays and refuses every later event rather than acknowledging it.
    @Test
    void a_catch_up_failing_on_a_checked_exception_from_the_handler_forgets_the_replay_and_keeps_the_registration_refusing() {
        assertThatACatchUpFailingOnAHandlerFailureForgetsTheReplay(new IOException("the view this subscription writes to is down"));
    }

    @Test
    void a_catch_up_failing_on_a_runtime_exception_from_the_handler_forgets_the_replay_and_keeps_the_registration_refusing() {
        assertThatACatchUpFailingOnAHandlerFailureForgetsTheReplay(new IllegalStateException("the view this subscription writes to is down"));
    }

    private static void assertThatACatchUpFailingOnAHandlerFailureForgetsTheReplay(Exception handlerFailure) {
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        CloudEvent replayed = cloudEvent("1", "Created");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader(() -> Stream.of(replayed), 1), liveFeed, null);

        Subscription subscription = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), cloudEvent -> sneakyThrow(handlerFailure));
        Throwable thrownByWait = catchThrowable(subscription::waitUntilStarted);

        assertThat(model.isCatchingUp("sub")).as("a replay that ended").isFalse();
        Throwable thrownByAccept = catchThrowable(() -> liveFeed.accept(cloudEvent("2", "Created")));
        assertThat(thrownByAccept).as("a live event after the failed catch-up")
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
        // Rethrown as itself for a RuntimeException, wrapped for a checked one, since waitUntilStarted cannot throw
        // a checked exception it does not declare.
        assertThat(thrownByWait == handlerFailure ? thrownByWait : thrownByWait.getCause()).isSameAs(handlerFailure);
        assertThat(model.isRunning("sub")).isTrue();
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }

    private static PositionOrderedReader failingReader() {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                throw new IllegalStateException("replay boom");
            }

            @Override
            public long currentPosition() {
                return 0;
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    private static CloudEvent cloudEvent(String id, String type) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType(type)
                .build();
    }

}
