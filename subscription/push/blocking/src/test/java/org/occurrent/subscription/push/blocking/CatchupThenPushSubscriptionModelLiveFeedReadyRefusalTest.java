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
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A {@code liveFeedReady()} call made after a catch-up was let through to read the event store throws, because an
 * event stored after that read and routed only to the feeder making the call would reach neither of them.
 * <p>
 * The reader is wrapped in one that counts down a latch on its first read, so a test knows the catch-up passed the
 * fence without waiting for the replay to finish.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelLiveFeedReadyRefusalTest {

    private static final String SUBSCRIPTION_ID = "projection";

    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel();
    private final InMemoryEventStore store = new InMemoryEventStore(liveFeed::accept);
    private final FirstReadLatchReader reader = new FirstReadLatchReader(store);
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, liveFeed, marker);
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @AfterEach
    void shutDown() {
        reader.release();
        model.shutdown();
    }

    @Test
    void a_second_live_feed_ready_throws_once_the_catch_up_has_read_the_store() throws InterruptedException {
        // Given
        store.write("stream", List.of(event("E")));
        liveFeed.liveFeedReady();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        assertThat(reader.firstRead.await(10, SECONDS)).as("catch-up read the store").isTrue();

        // When
        Throwable thrown = catchThrowable(liveFeed::liveFeedReady);

        // Then
        assertThat(thrown).as("what the second liveFeedReady() threw").isExactlyInstanceOf(IllegalStateException.class);
        assertThat(liveFeed.isLiveFeedReady()).as("live feed ready after the refused call").isTrue();
    }

    @Test
    void two_live_feed_ready_calls_before_the_catch_up_start_return_and_the_replay_delivers() {
        // Given
        store.write("stream", List.of(event("E")));

        // When
        liveFeed.liveFeedReady();
        liveFeed.liveFeedReady();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // Then
        assertThat(handled).as("events the handler received").containsExactly("E");
    }

    @Test
    void a_marker_found_after_the_fence_was_passed_still_makes_a_second_live_feed_ready_throw() {
        // Given
        // The model passes the fence before it looks for its marker, unlike the projection feed, which finds the marker
        // first and so never comes to the fence
        marker.save(SUBSCRIPTION_ID, GlobalCheckpoint.of(5));
        liveFeed.liveFeedReady();

        // When
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // Then
        assertThat(reader.reads.get()).as("reads of the event store").isZero();
        assertThatThrownBy(liveFeed::liveFeedReady).as("second liveFeedReady()").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_stop_while_the_reader_blocks_folds_nothing_writes_no_marker_and_a_live_feed_ready_still_throws() throws InterruptedException {
        // Given
        store.write("stream", List.of(event("E")));
        reader.blockFirstRead();
        liveFeed.liveFeedReady();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
        assertThat(reader.firstRead.await(10, SECONDS)).as("catch-up reached the reader").isTrue();

        // When
        model.stop();
        reader.release();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(model.isCatchingUp(SUBSCRIPTION_ID)).as("catching up after the stop").isFalse());

        // Then
        assertThat(handled).as("events the handler received").isEmpty();
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker").isFalse();
        assertThatThrownBy(liveFeed::liveFeedReady).as("liveFeedReady() after the stopped read").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void after_a_pass_a_cancel_leaves_live_feed_ready_refused_and_a_new_subscribe_replays_from_the_beginning() {
        // Given
        store.write("stream", List.of(event("E")));
        liveFeed.liveFeedReady();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker after the first replay").isTrue();

        // When
        model.cancelSubscription(SUBSCRIPTION_ID);
        List<String> handledAgain = new CopyOnWriteArrayList<>();
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), e -> handledAgain.add(e.getId())).waitUntilStarted();

        // Then
        assertThat(marker.exists(SUBSCRIPTION_ID)).as("marker after the second replay").isTrue();
        assertThat(handledAgain).as("events the second subscription received").containsExactly("E");
        assertThatThrownBy(liveFeed::liveFeedReady).as("liveFeedReady() after the cancel").isExactlyInstanceOf(IllegalStateException.class);
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    // Counts down on its first read, and holds that read until released when asked to
    private static final class FirstReadLatchReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        final CountDownLatch firstRead = new CountDownLatch(1);
        final AtomicInteger reads = new AtomicInteger();
        private final CountDownLatch released = new CountDownLatch(1);
        private volatile boolean blocking;

        FirstReadLatchReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        void blockFirstRead() {
            blocking = true;
        }

        void release() {
            released.countDown();
        }

        private void recordRead() {
            reads.incrementAndGet();
            boolean first = firstRead.getCount() > 0;
            firstRead.countDown();
            if (first && blocking) {
                try {
                    released.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            recordRead();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            recordRead();
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }
}
