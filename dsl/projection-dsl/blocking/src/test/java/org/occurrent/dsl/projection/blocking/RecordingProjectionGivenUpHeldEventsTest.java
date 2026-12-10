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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.Timeout;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.awaitility.Awaitility.await;

/**
 * A recording projection learns of an append the replay applied only from the live copy of its event, which the drain
 * reports to it (ADR 137). An event fed while the subscription is stopped, or buffered while a replay runs, is given up
 * when too many are held, and the replay from the beginning that follows is its only delivery. That replay is the
 * history, where a recording projection records nothing before the first given-up event, so the model tells the
 * projection when the replay reaches it and the projection records each append it applies from there as it applies it.
 * Without it {@code waitUntilApplied} times out for those appends with no failure.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class RecordingProjectionGivenUpHeldEventsTest {

    private static final String SUBSCRIPTION_ID = "recording-projection";

    @Test
    void appends_of_events_held_while_stopped_that_overflowed_the_buffer_are_recorded_once_the_subscription_runs_again() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        subscribeRecording(model, appliedAppends, ignored -> {});
        write(store, "L1");
        model.stop();
        // S3 finds the buffer of two full and gives up S1 and S2, which were held for the stopped subscription
        write(store, "S1", "S2", "S3");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replay from the beginning").isTrue();
                for (String id : List.of("S1", "S2")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id)))
                            .as("the append of %s, held while stopped and given up by the overflow, recorded with no later traffic", id).isTrue();
                }
            });
        } finally {
            model.shutdown();
        }
    }

    @Test
    void the_append_that_overflowed_the_buffer_and_the_one_written_after_it_while_still_stopped_are_recorded_too() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        subscribeRecording(model, appliedAppends, ignored -> {});
        write(store, "L1");
        model.stop();
        // Each in its own append. S3 finds the buffer full and is dropped with it, and S4 is fed to a handover that has stopped
        write(store, "S1");
        write(store, "S2");
        write(store, "S3");
        write(store, "S4");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replay from the beginning").isTrue();
                for (String id : List.of("S1", "S2", "S3", "S4")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s recorded", id).isTrue();
                }
            });
        } finally {
            model.shutdown();
        }
    }

    @Test
    void appends_buffered_before_a_given_up_event_are_recorded_once_the_replacement_replay_goes_live() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        Gate firstGivenUp = new Gate("S1");
        Gate replacementReplay = new Gate("eX");
        subscribeRecording(model, appliedAppends, id -> {
            firstGivenUp.passThrough(id);
            replacementReplay.passThrough(id);
        });
        write(store, "L1", "L2");
        model.stop();
        write(store, "S1", "S2", "S3");
        try {
            model.start(true);
            assertThat(firstGivenUp.in.await(5, TimeUnit.SECONDS)).as("the overflow replay start(true) launched is delivering S1").isTrue();
            model.stop();
            write(store, "eX");
            model.start(true);
            // Buffered while the first replay runs, filling the buffer of two, and given up when the replacement replay starts
            write(store, "eY", "eZ");
            firstGivenUp.release.countDown();
            assertThat(replacementReplay.in.await(5, TimeUnit.SECONDS)).as("the replay that replaced the first one is delivering eX").isTrue();

            // When
            replacementReplay.release.countDown();
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replacement replay").isTrue();
                for (String id : List.of("S1", "S2", "S3", "eX", "eY", "eZ")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id)))
                            .as("the append of %s, written after the first event given up, recorded with no later traffic", id).isTrue();
                }
            });
        } finally {
            firstGivenUp.release.countDown();
            replacementReplay.release.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_append_given_up_after_a_history_is_recorded_and_the_history_before_it_is_not() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        for (int i = 0; i <= 2; i++) {
            write(store, "H" + i);
        }
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        subscribeRecording(model, appliedAppends, ignored -> {});
        model.stop();
        write(store, "S1", "S2", "S3");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replay from the beginning").isTrue();
                for (String id : List.of("S1", "S2", "S3")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s recorded", id).isTrue();
                }
                softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, "H0"))).as("the first append of the history, read before the first given-up event").isFalse();
                softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, "H2"))).as("the last append of the history, read before the first given-up event").isFalse();
            });
        } finally {
            model.shutdown();
        }
    }

    // More than the cache of appends a replay applied holds (10,000), which a record that lived in that cache alone would
    // have lost the oldest of
    @Test
    void more_than_ten_thousand_appends_given_up_while_stopped_are_all_recorded() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        int givenUp = 10_001;
        // The default in-memory store keeps 10,000 appends and would forget the oldest of these itself
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory(2 * givenUp);
        subscribeRecording(model, appliedAppends, ignored -> {});
        write(store, "L1");
        model.stop();
        for (int i = 0; i < givenUp; i++) {
            write(store, "S" + i);
        }
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replay from the beginning").isTrue();
                for (String id : List.of("S0", "S1", "S5000", "S" + (givenUp - 1))) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s, one of %d given up", id, givenUp).isTrue();
                }
            });
        } finally {
            model.shutdown();
        }
    }

    // An exception from the drain of a buffered event fails the catch-up for good, so a failing write of a kept append
    // must not throw from that delivery.
    @Test
    void a_buffered_event_is_delivered_and_the_subscription_goes_live_though_the_write_of_a_given_up_append_fails_and_a_poll_records_it_once_the_store_is_back() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        FailableAppliedAppendStore appliedAppends = new FailableAppliedAppendStore();
        Gate firstGivenUp = new Gate("S1");
        List<String> delivered = new CopyOnWriteArrayList<>();
        RecordingMaterializedView<String> recording = subscribeRecording(model, appliedAppends, id -> {
            delivered.add(id);
            firstGivenUp.passThrough(id);
        });
        write(store, "L1");
        model.stop();
        write(store, "S1", "S2", "S3");
        AppendId s1 = appendIdOf(store, "S1");
        appliedAppends.failWritesOf(s1);
        try {
            model.start(true);
            assertThat(firstGivenUp.in.await(5, TimeUnit.SECONDS)).as("the replay start(true) launched is delivering S1").isTrue();
            // Buffered while the replay runs, and delivered by the drain once the history is read
            write(store, "W1");

            // When
            firstGivenUp.release.countDown();
            boolean live = reachedLive(model);
            int attemptsForS1WhileTheStoreIsDown = appliedAppends.attemptsOf(s1);
            boolean s1RecordedWhileTheStoreIsDown = appliedAppends.hasApplied(SUBSCRIPTION_ID, s1);
            boolean s2RecordedWhileTheStoreIsDown = appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, "S2"));
            appliedAppends.recover();
            boolean owedAfterThePoll = recording.pollForClear();

            // Then
            assertSoftly(softly -> {
                softly.assertThat(live).as("the subscription went live though the write of the first given-up append failed").isTrue();
                softly.assertThat(delivered).as("W1, buffered while the replay ran, delivered once").filteredOn("W1"::equals).hasSize(1);
                softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, "W1"))).as("the append of W1, which the drain delivered").isTrue();
                softly.assertThat(attemptsForS1WhileTheStoreIsDown).as("writes of the append that failed, which no delivery retried").isEqualTo(1);
                softly.assertThat(s1RecordedWhileTheStoreIsDown).as("the append whose write failed, while the store is down").isFalse();
                softly.assertThat(s2RecordedWhileTheStoreIsDown).as("the append applied after it, kept rather than written while the store is down").isFalse();
                softly.assertThat(owedAfterThePoll).as("whether the poll after the store came back says some are still not written").isFalse();
                for (String id : List.of("S1", "S2", "S3", "W1")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s, once the poll has run", id).isTrue();
                }
            });
        } finally {
            firstGivenUp.release.countDown();
            model.shutdown();
        }
    }

    // The append of an event that arrives live while the replay runs is recorded by the drain that delivers it, which is
    // the one delivery of it. A store that fails that write must neither fail the catch-up nor stop the subscription going
    // live, and the poll records the append once the store is back.
    @Test
    void the_write_of_a_drained_live_events_append_that_fails_does_not_fail_the_catch_up_and_a_poll_records_it_once_the_store_is_back() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        FailableAppliedAppendStore appliedAppends = new FailableAppliedAppendStore();
        Gate midReplay = new Gate("S1");
        List<String> delivered = new CopyOnWriteArrayList<>();
        RecordingMaterializedView<String> recording = subscribeRecording(model, appliedAppends, id -> {
            delivered.add(id);
            midReplay.passThrough(id);
        });
        write(store, "L1");
        model.stop();
        write(store, "S1", "S2", "S3");
        try {
            model.start(true);
            assertThat(midReplay.in.await(5, TimeUnit.SECONDS)).as("the replay start(true) launched is delivering S1").isTrue();
            // Buffered while the replay runs, and delivered by the handover drain, where its write fails
            write(store, "W1");
            AppendId w1 = appendIdOf(store, "W1");
            appliedAppends.failWritesOf(w1);

            // When
            midReplay.release.countDown();
            boolean live = reachedLive(model);
            boolean w1RecordedWhileTheStoreIsDown = appliedAppends.hasApplied(SUBSCRIPTION_ID, w1);
            appliedAppends.recover();
            recording.pollForClear();

            // Then
            assertSoftly(softly -> {
                softly.assertThat(live).as("the subscription went live though the drain's write of W1's append failed").isTrue();
                softly.assertThat(delivered).as("W1 delivered once").filteredOn("W1"::equals).hasSize(1);
                softly.assertThat(w1RecordedWhileTheStoreIsDown).as("W1's append while the store is down").isFalse();
                softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, w1)).as("W1's append once the store is back and a poll ran").isTrue();
            });
        } finally {
            midReplay.release.countDown();
            model.shutdown();
        }
    }

    // The handler interrupts its own thread after the replay crossed the first given-up event and the store then fails the
    // next read, as a driver does. The model retries the history from its first event, which holds an event before the
    // boundary, and that event had a delivery of its own, so the retry must not record its append.
    @Test
    void a_history_retried_after_an_interrupt_past_the_first_given_up_event_records_nothing_before_it() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        // History written before the projection existed, which the subscription's first catch-up reads without recording
        write(store, "H1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(failsWhenInterrupted(store), feed, null, new CatchupThenLiveOptions(100, 2));
        FailableAppliedAppendStore appliedAppends = new FailableAppliedAppendStore();
        AtomicInteger s2Applied = new AtomicInteger();
        subscribeRecording(model, appliedAppends, id -> {
            if (id.equals("S2") && s2Applied.incrementAndGet() == 1) {
                Thread.currentThread().interrupt();
            }
        });
        model.stop();
        // S3 finds the buffer of two full and gives up S1 and S2. The replay from the beginning applies H1 before them
        write(store, "S1", "S2", "S3");
        AppendId h1 = appendIdOf(store, "H1");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(s2Applied.get()).as("S2 applied by the replay and again by the retry").isEqualTo(2);
                softly.assertThat(appliedAppends.attemptsOf(h1)).as("writes attempted for H1's append, which precedes the first given-up event and which the retried read applied again").isZero();
                softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, h1)).as("H1's append recorded").isFalse();
                for (String id : List.of("S1", "S2", "S3")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s, from the first given-up event on", id).isTrue();
                }
            });
        } finally {
            model.shutdown();
        }
    }

    // Fails the next read on a thread that was interrupted, which is what a driver does
    private static PositionOrderedReader failsWhenInterrupted(InMemoryEventStore store) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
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

    @Test
    void repeated_stops_that_cut_a_replay_short_after_a_give_up_leave_room_in_the_buffer_and_the_final_replay_records_every_append_from_the_first_given_up_event() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        AtomicReference<Gate> gate = new AtomicReference<>();
        subscribeRecording(model, appliedAppends, id -> {
            Gate current = gate.get();
            if (current != null) {
                current.passThrough(id);
            }
        });
        write(store, "L1");
        model.stop();
        List<String> everyGivenUp = new ArrayList<>();
        Gate finalReplay = new Gate("F1");
        try {
            for (int cycle = 1; cycle <= 3; cycle++) {
                String first = "C" + cycle + "a";
                Gate interrupted = new Gate(first);
                gate.set(interrupted);
                // The third append finds the buffer of two full, so the three are given up
                for (String id : List.of(first, "C" + cycle + "b", "C" + cycle + "c")) {
                    write(store, id);
                    everyGivenUp.add(id);
                }
                model.start(true);
                assertThat(interrupted.in.await(5, TimeUnit.SECONDS)).as("the replay of cycle %d is delivering %s", cycle, first).isTrue();
                model.stop();
                interrupted.release.countDown();
            }
            gate.set(finalReplay);
            write(store, "F1", "F2");
            everyGivenUp.add("F1");
            everyGivenUp.add("F2");
            model.start(true);
            assertThat(finalReplay.in.await(5, TimeUnit.SECONDS)).as("the final replay is delivering F1").isTrue();

            // When
            Throwable writesWhileTheFinalReplayRuns = catchThrowable(() -> write(store, "W1", "W2"));
            finalReplay.release.countDown();
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(writesWhileTheFinalReplayRuns).as("the two appends written while the final replay ran, as many as the buffer holds, though each cycle gave up more than that").isNull();
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the final replay").isTrue();
                for (String id : everyGivenUp) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s recorded", id).isTrue();
                }
                for (String id : List.of("W1", "W2")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s, written while the final replay ran", id).isTrue();
                }
            });
        } finally {
            gate.set(null);
            finalReplay.release.countDown();
            model.shutdown();
        }
    }

    @Test
    void an_append_whose_event_the_projection_skipped_is_not_recorded_though_the_replay_delivered_it_after_the_first_given_up_event() {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 2));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        Map<String, Integer> state = new ConcurrentHashMap<>();
        Projection<Integer, String, String> projection = Projection.<Integer, String, String>builder(0)
                .id(event -> event.startsWith("skip") ? null : "key")
                .on(String.class, (count, event) -> count + 1)
                .build();
        MaterializedView<String> view = Projections.materializedView(projection, ViewStateRepository.create(state::get, state::put));
        RecordingMaterializedView<String> recording = Projections.recordingAppliedAppends(view, SUBSCRIPTION_ID, appliedAppends);
        model.listenForCatchup(SUBSCRIPTION_ID, recording);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> recording.update(EventMetadata.from(event), event.getId())).waitUntilStarted();
        write(store, "L1");
        model.stop();
        // S1 and skip1 fill the buffer, S2 overflows it, and skip2 and S3 are fed to a handover that has stopped
        write(store, "S1", "skip1", "S2", "skip2", "S3");
        try {
            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replay from the beginning").isTrue();
                softly.assertThat(state.get("key")).as("the events the projection applied").isEqualTo(4);
                for (String id : List.of("S1", "S2", "S3")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s, applied after the first given-up event", id).isTrue();
                }
                for (String id : List.of("skip1", "skip2")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id))).as("the append of %s, which the projection skipped", id).isFalse();
                }
            });
        } finally {
            model.shutdown();
        }
    }

    // The store calls its listener after it has released its lock, so two concurrent writers can feed the model in the
    // other order than the store placed them. The replay reads in store order, so it must tell the projection to record
    // from the earlier position, not from the event that was fed first.
    @Test
    void appends_of_two_concurrent_writers_fed_in_the_other_order_than_the_store_placed_them_are_both_recorded_when_both_are_given_up() throws Exception {
        // Given
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        CountDownLatch writerAStored = new CountDownLatch(1);
        CountDownLatch writerBFed = new CountDownLatch(1);
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            String id = events.getFirst().getId();
            if (id.equals("A")) {
                writerAStored.countDown();
                awaitLatch(writerBFed);
            }
            feed.accept(events);
            if (id.equals("B")) {
                writerBFed.countDown();
            }
        });
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null, new CatchupThenLiveOptions(100, 1));
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        subscribeRecording(model, appliedAppends, ignored -> {});
        write(store, "L1");
        model.stop();
        ExecutorService writerA = Executors.newSingleThreadExecutor();
        try {
            // A is stored first but its feed waits for B's. B is held for the stopped subscription, and A finds the buffer of one full, so both are given up with B fed first
            Future<?> writtenByA = writerA.submit(() -> write(store, "A"));
            assertThat(writerAStored.await(5, TimeUnit.SECONDS)).as("writer A has stored its event and is waiting to feed it").isTrue();
            write(store, "B");
            writtenByA.get(5, TimeUnit.SECONDS);

            // When
            model.start(true);
            waitUntilLive(model);

            // Then
            assertSoftly(softly -> {
                softly.assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("the subscription went live after the replay from the beginning").isTrue();
                for (String id : List.of("A", "B")) {
                    softly.assertThat(appliedAppends.hasApplied(SUBSCRIPTION_ID, appendIdOf(store, id)))
                            .as("the append of %s, given up and replayed in store order", id).isTrue();
                }
            });
        } finally {
            writerBFed.countDown();
            writerA.shutdownNow();
            model.shutdown();
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("timed out waiting for a latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // The point in a replay a test holds it at, and lets go of
    private static final class Gate {
        private final String eventId;
        private final CountDownLatch in = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private Gate(String eventId) {
            this.eventId = eventId;
        }

        private void passThrough(String id) {
            if (id.equals(eventId) && in.getCount() > 0) {
                in.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    // Wraps the in-memory store and fails the writes of the appends it is told to until it recovers, counting each attempt
    private static final class FailableAppliedAppendStore implements AppliedAppendStore {
        private final AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        private final Set<AppendId> failing = ConcurrentHashMap.newKeySet();
        private final Map<AppendId, AtomicInteger> attempts = new ConcurrentHashMap<>();

        private void failWritesOf(AppendId... appendIds) {
            failing.addAll(List.of(appendIds));
        }

        private void recover() {
            failing.clear();
        }

        private int attemptsOf(AppendId appendId) {
            AtomicInteger counted = attempts.get(appendId);
            return counted == null ? 0 : counted.get();
        }

        @Override
        public void recordApplied(String projectionId, AppendId appendId) {
            attempts.computeIfAbsent(appendId, ignored -> new AtomicInteger()).incrementAndGet();
            if (failing.contains(appendId)) {
                throw new IllegalStateException("the store is down");
            }
            delegate.recordApplied(projectionId, appendId);
        }

        @Override
        public boolean hasApplied(String projectionId, AppendId appendId) {
            return delegate.hasApplied(projectionId, appendId);
        }

        @Override
        public void clear(String projectionId) {
            delegate.clear(projectionId);
        }
    }

    // Records the append of every event the subscription delivers, after the given hook has seen its id
    private static RecordingMaterializedView<String> subscribeRecording(CatchupThenPushSubscriptionModel model, AppliedAppendStore appliedAppends, Consumer<String> beforeUpdate) {
        MaterializedView<String> view = new MaterializedView<>() {
            @Override
            public void update(String event) {
                beforeUpdate.accept(event);
            }
        };
        RecordingMaterializedView<String> recording = Projections.recordingAppliedAppends(view, SUBSCRIPTION_ID, appliedAppends);
        model.listenForCatchup(SUBSCRIPTION_ID, recording);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> recording.update(EventMetadata.from(event), event.getId())).waitUntilStarted();
        return recording;
    }

    private static AppendId appendIdOf(InMemoryEventStore store, String id) {
        CloudEvent stored = store.read("stream").events().filter(event -> event.getId().equals(id)).findFirst().orElseThrow();
        return AppendId.from(EventMetadata.from(stored)).orElseThrow();
    }

    // The replay is over once the subscription is live, so everything it records is written by then
    private static void waitUntilLive(CatchupThenPushSubscriptionModel model) {
        await().atMost(Duration.ofSeconds(30)).until(() -> model.isReadyForLiveDelivery(SUBSCRIPTION_ID));
    }

    // Answers instead of throwing when the subscription never goes live, so the assertion that follows names it
    private static boolean reachedLive(CatchupThenPushSubscriptionModel model) {
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> model.isReadyForLiveDelivery(SUBSCRIPTION_ID));
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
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
