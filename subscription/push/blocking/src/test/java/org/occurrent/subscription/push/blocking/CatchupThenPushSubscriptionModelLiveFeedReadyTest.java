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
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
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
    void two_live_feed_ready_calls_after_a_stop_ended_the_wait_both_return_since_no_catch_up_read_the_store() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        model.stop();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the stop").isFalse());

        // When
        Throwable first = catchThrowable(liveFeed::liveFeedReady);
        Throwable second = catchThrowable(liveFeed::liveFeedReady);

        // Then
        assertThat(first).as("first liveFeedReady() after the stopped wait").isNull();
        assertThat(second).as("second liveFeedReady() after the stopped wait").isNull();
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
    void a_start_and_a_resume_that_come_after_a_stop_but_before_the_replay_leaves_still_replay_the_history() throws InterruptedException {
        // Given
        liveFeed.liveFeedReady();
        store.write("stream", List.of(event("E1"), event("E2")));
        AtomicReference<Thread> replayThread = new AtomicReference<>();
        AtomicBoolean first = new AtomicBoolean(true);
        CountDownLatch inFold = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> {
            if (first.compareAndSet(true, false)) {
                replayThread.set(Thread.currentThread());
                inFold.countDown();
                awaitUninterruptibly(release);
            }
            handled.add(e.getId());
        });
        assertThat(inFold.await(10, SECONDS)).as("replay reached the fold").isTrue();

        // When
        // The monitor is held, so the replay thread cannot get past the block in leaveStoppedReplay. Once its stack shows
        // that method it has decided to leave, and the start and the resume then land in between. The fence wait leaves
        // through the same method, so this serves that exit too.
        synchronized (model) {
            model.stop();
            release.countDown();
            await().atMost(10, SECONDS).until(() -> Stream.of(replayThread.get().getStackTrace()).anyMatch(f -> f.getMethodName().equals("leaveStoppedReplay")));
            model.start(false);
            model.resumeSubscription(SUBSCRIPTION_ID);
        }

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received").contains("E2"));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker once the replay has finished").isTrue());
    }

    @Test
    void an_attempt_a_cancel_ended_does_not_launch_the_replay_a_subscribe_paused_holds_back() {
        // Given
        store.write("stream", List.of(event("E")));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // When
        // Inside the monitor, so the old attempt no longer owns the id whenever it checks
        synchronized (model) {
            model.cancelSubscription(SUBSCRIPTION_ID);
            model.subscribePaused(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        }
        liveFeed.liveFeedReady();

        // Then
        await().during(1, SECONDS).atMost(5, SECONDS).untilAsserted(() -> {
            assertThat(handled).as("events the handler received").isEmpty();
            assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up").isFalse();
            assertThat(model.isPaused(SUBSCRIPTION_ID)).as("paused").isTrue();
        });

        // When
        model.resumeSubscription(SUBSCRIPTION_ID);

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(handled).as("events the handler received after the resume").containsExactly("E"));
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

    private void assertNothingReplayedFor(Duration duration) {
        await().during(duration).atMost(duration.plusSeconds(10)).untilAsserted(() -> {
            assertThat(reader.reads()).as("reads of the event store").isZero();
            assertThat(handled).as("events the handler received").isEmpty();
            assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker").isFalse();
        });
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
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
