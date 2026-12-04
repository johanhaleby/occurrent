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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A catch-up replays only once the feeder of the live feed has called {@code liveFeedReady()} (ADR 189).
 * <p>
 * The store is wrapped in a reader that counts its reads, since a replay that has not started is told apart from one
 * that has only by whether it has read the store.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelLiveFeedReadyTest {

    private static final String SUBSCRIPTION_ID = "projection";
    // How long the replay must be seen not to have read before the wait is taken to hold
    private static final Duration HOLDS_FOR = Duration.ofMillis(300);

    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel();
    private final InMemoryEventStore store = new InMemoryEventStore(liveFeed::accept);
    private final ReadCountingReader reader = new ReadCountingReader(store);
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, liveFeed, marker);
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @AfterEach
    void shutDown() {
        model.shutdown();
    }

    @Test
    void a_catch_up_replays_nothing_until_the_live_feed_is_ready_and_then_delivers_the_event_written_while_it_waited() {
        // Given
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // When
        store.write("stream", List.of(event("E")));

        // Then
        assertNothingReplayedFor(HOLDS_FOR);
        assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("ready for live delivery before the live feed is ready").isFalse();

        // When
        liveFeed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received once the live feed was ready").containsExactly("E"));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("ready for live delivery once it has replayed").isTrue());
    }

    @Test
    void a_stop_during_the_wait_ends_it_with_no_replay_and_no_marker() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // When
        model.stop();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the stop").isFalse());
        liveFeed.liveFeedReady();

        // Then
        assertNothingReplayedFor(HOLDS_FOR);
    }

    @Test
    void a_start_after_a_stop_during_the_wait_waits_again_for_the_live_feed() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        model.stop();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the stop").isFalse());

        // When
        model.start(true);

        // Then
        assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the start").isTrue();
        assertNothingReplayedFor(HOLDS_FOR);

        // When
        liveFeed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received once the live feed was ready").containsExactly("E"));
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the replay has finished").isTrue();
    }

    @Test
    void a_resume_after_a_stop_during_the_wait_waits_again_for_the_live_feed() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        model.stop();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the stop").isFalse());
        model.start(false);

        // When
        model.resumeSubscription(SUBSCRIPTION_ID);

        // Then
        assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the resume").isTrue();
        assertNothingReplayedFor(HOLDS_FOR);

        // When
        liveFeed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received once the live feed was ready").containsExactly("E"));
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the replay has finished").isTrue();
    }

    @Test
    void a_cancel_during_the_wait_ends_it_with_no_replay_and_no_marker() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // When
        model.cancelSubscription(SUBSCRIPTION_ID);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the cancel").isFalse());
        liveFeed.liveFeedReady();

        // Then
        assertNothingReplayedFor(HOLDS_FOR);
        assertThat(model.isRunning(SUBSCRIPTION_ID)).as("subscription running after the cancel").isFalse();
    }

    @Test
    void a_subscribe_after_a_cancel_during_the_wait_waits_for_the_live_feed_too() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        model.cancelSubscription(SUBSCRIPTION_ID);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the cancel").isFalse());

        // When
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // Then
        assertNothingReplayedFor(HOLDS_FOR);

        // When
        liveFeed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received once the live feed was ready").containsExactly("E"));
    }

    @Test
    void a_shutdown_during_the_wait_ends_it_at_once_with_no_replay_and_no_marker() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // When
        // Under the five seconds a shutdown gives a replay that does not notice it
        assertTimeoutPreemptively(Duration.ofSeconds(4), model::shutdown);
        liveFeed.liveFeedReady();

        // Then
        assertNothingReplayedFor(HOLDS_FOR);
    }

    @Test
    void a_stop_and_a_start_false_while_the_replay_waits_leave_it_ended_when_the_live_feed_becomes_ready_until_a_resume() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        assertNothingReplayedFor(HOLDS_FOR);

        // When
        model.stop();
        model.start(false);
        liveFeed.liveFeedReady();

        // Then
        assertNothingHandledNorMarkedFor(Duration.ofSeconds(2));

        // When
        model.resumeSubscription(SUBSCRIPTION_ID);

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received after the resume").containsExactly("E"));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the replay has finished").isTrue());
        assertEventsStayFor(Duration.ofSeconds(1), "E");
    }

    @Test
    void a_stop_and_a_start_true_while_the_replay_waits_replay_the_history_once_when_the_live_feed_becomes_ready() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        assertNothingReplayedFor(HOLDS_FOR);

        // When
        model.stop();
        model.start(true);
        liveFeed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received once the live feed was ready").containsExactly("E"));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the replay has finished").isTrue());
        assertEventsStayFor(Duration.ofSeconds(1), "E");
    }

    @Test
    void a_resume_while_the_replay_still_waits_after_a_stop_and_a_start_false_replays_the_history_once() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        assertNothingReplayedFor(HOLDS_FOR);
        model.stop();
        model.start(false);

        // When
        model.resumeSubscription(SUBSCRIPTION_ID);
        liveFeed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received once the live feed was ready").containsExactly("E"));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the replay has finished").isTrue());
        assertEventsStayFor(Duration.ofSeconds(1), "E");
    }

    @Test
    void a_resume_after_a_stop_and_a_start_false_while_a_handler_runs_replays_the_history_with_the_event_the_stopped_live_feed_dropped() {
        // Given
        liveFeed.liveFeedReady();
        store.write("stream", List.of(event("A")));
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CountDownLatch handlerReleased = new CountDownLatch(1);
        AtomicBoolean firstEvent = new AtomicBoolean(true);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> {
            handled.add(e.getId());
            if (firstEvent.compareAndSet(true, false)) {
                handlerEntered.countDown();
                awaitUninterruptibly(handlerReleased);
            }
        });
        assertThat(awaitLatch(handlerEntered)).as("handler reached by the replay").isTrue();

        // When
        model.stop();
        store.write("stream", List.of(event("E")));
        model.start(false);
        Subscription resumed = model.resumeSubscription(SUBSCRIPTION_ID);
        handlerReleased.countDown();

        // Then
        resumed.waitUntilStarted(Duration.ofSeconds(10));
        await().atMost(10, SECONDS).until(() -> model.isReadyForLiveDelivery(SUBSCRIPTION_ID));
        // The stopped replay delivered A before it was stopped and calls no handler after that, so the fresh read gives A again, then E
        assertThat(handled).as("events the handler received").containsExactly("A", "A", "E");
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the new replay has finished").isTrue();
    }

    @Test
    void a_resume_after_a_stop_and_a_start_false_while_the_stopped_replay_is_leaving_replays_the_history_once_the_live_feed_is_ready() {
        // Given
        store.write("stream", List.of(event("E")));
        CountDownLatch replayLeaving = new CountDownLatch(1);
        CountDownLatch leaveReleased = new CountDownLatch(1);
        AtomicBoolean firstLeave = new AtomicBoolean(true);
        model.runBeforeLeavingStoppedReplay(() -> {
            if (firstLeave.compareAndSet(true, false)) {
                replayLeaving.countDown();
                awaitUninterruptibly(leaveReleased);
            }
        });
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        model.stop();
        assertThat(awaitLatch(replayLeaving)).as("stopped replay on its way out").isTrue();

        // When
        model.start(false);
        Subscription resumed = model.resumeSubscription(SUBSCRIPTION_ID);
        leaveReleased.countDown();
        liveFeed.liveFeedReady();

        // Then
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("replay the resume launched went live").isTrue();
        assertThat(model.isReadyForLiveDelivery(SUBSCRIPTION_ID)).as("ready for live delivery once the new replay has finished").isTrue();
        assertThat(handled).as("events the handler received").containsExactly("E");
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the new replay has finished").isTrue();
    }

    @Test
    void a_resume_while_a_stopped_replay_that_went_live_still_holds_the_id_replays_the_event_the_stopped_live_feed_dropped() {
        // Given
        PushSubscriptionModel unmarkedFeed = new PushSubscriptionModel();
        InMemoryEventStore unmarkedStore = new InMemoryEventStore(unmarkedFeed::accept);
        // No marker, so nothing can tell the new replay that the history is already applied
        CatchupThenPushSubscriptionModel unmarked = new CatchupThenPushSubscriptionModel(unmarkedStore, unmarkedFeed, null);
        try {
            unmarkedFeed.liveFeedReady();
            unmarkedStore.write("stream", List.of(event("A")));
            AtomicBoolean firstCompletion = new AtomicBoolean(true);
            // On the replay thread once its handover went live, so the stop arrives after its last check
            unmarked.runBeforeCompletingCatchup(() -> {
                if (firstCompletion.compareAndSet(true, false)) {
                    unmarked.stop();
                    unmarkedStore.write("stream", List.of(event("E")));
                    unmarked.start(false);
                    unmarked.resumeSubscription(SUBSCRIPTION_ID);
                }
            });

            // When
            unmarked.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

            // Then
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received").containsExactly("A", "A", "E"));
        } finally {
            unmarked.shutdown();
        }
    }

    @Test
    void a_resume_after_a_stopped_replay_that_went_live_has_ended_replays_the_event_the_stopped_live_feed_dropped() {
        // Given
        PushSubscriptionModel unmarkedFeed = new PushSubscriptionModel();
        InMemoryEventStore unmarkedStore = new InMemoryEventStore(unmarkedFeed::accept);
        // No marker, so nothing can tell the new replay that the history is already applied
        CatchupThenPushSubscriptionModel unmarked = new CatchupThenPushSubscriptionModel(unmarkedStore, unmarkedFeed, null);
        try {
            unmarkedFeed.liveFeedReady();
            unmarkedStore.write("stream", List.of(event("A")));
            AtomicBoolean firstCompletion = new AtomicBoolean(true);
            // On the replay thread once its handover went live, so the stop arrives after its last check
            unmarked.runBeforeCompletingCatchup(() -> {
                if (firstCompletion.compareAndSet(true, false)) {
                    unmarked.stop();
                    unmarkedStore.write("stream", List.of(event("E")));
                    unmarked.start(false);
                }
            });
            Subscription stoppedReplay = unmarked.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
            stoppedReplay.waitUntilStarted(Duration.ofSeconds(10));
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(unmarked.isCatchingUp(SUBSCRIPTION_ID)).as("stopped replay catching up").isFalse());

            // When
            unmarked.resumeSubscription(SUBSCRIPTION_ID);

            // Then
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received").containsExactly("A", "A", "E"));
        } finally {
            unmarked.shutdown();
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

    private static void awaitUninterruptibly(CountDownLatch latch) {
        if (!awaitLatch(latch)) {
            throw new IllegalStateException("latch not released in time");
        }
    }

    private void assertNothingHandledNorMarkedFor(Duration duration) {
        await().during(duration).atMost(duration.plusSeconds(10)).untilAsserted(() -> {
            assertThat(handled).as("events the handler received").isEmpty();
            assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker").isFalse();
        });
    }

    private void assertEventsStayFor(Duration duration, String... expected) {
        await().during(duration).atMost(duration.plusSeconds(10)).untilAsserted(() ->
                assertThat(handled).as("events the handler received").containsExactly(expected));
    }

    private void assertNothingReplayedFor(Duration duration) {
        await().during(duration).atMost(duration.plusSeconds(10)).untilAsserted(() -> {
            assertThat(reader.reads()).as("reads of the event store").isZero();
            assertThat(handled).as("events the handler received").isEmpty();
            assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker").isFalse();
        });
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    private static final class ReadCountingReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        private final AtomicInteger reads = new AtomicInteger();

        ReadCountingReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        int reads() {
            return reads.get();
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            reads.incrementAndGet();
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }
}
