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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A {@code liveFeedReady()} call made after a catch-up was let through to read the event store throws, on a
 * {@link DomainEventFeed} and on a {@link CatchupProjectionFeed} created directly. A feed that a {@link DomainEventFeed}
 * registers waits on the {@link DomainEventFeed}'s own fence, so one call opens it whichever of the call and the
 * registration comes first.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class LiveFeedReadyAfterACatchUpReadTest {

    record Counted(String eventId) {
    }

    private static final String PROJECTION_ID = "counter";

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final FirstReadLatchReader reader = new FirstReadLatchReader(store);
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(reader, converter, Counted::eventId, marker);

    @AfterEach
    void shutDown() {
        reader.release();
        feed.stopCatchUp();
    }

    @Test
    void a_live_feed_ready_made_before_register_lets_catch_up_all_read_the_store() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));

        // When
        feed.liveFeedReady();
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        feed.catchUpAll();

        // Then
        assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isEqualTo(1);
    }

    @Test
    void a_live_feed_ready_made_after_register_lets_catch_up_all_read_the_store() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));

        // When
        feed.liveFeedReady();
        feed.catchUpAll();

        // Then
        assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isEqualTo(1);
    }

    @Test
    void a_live_feed_ready_made_at_the_same_time_as_register_never_throws_and_lets_catch_up_all_read_the_store() throws Exception {
        for (int round = 0; round < 200; round++) {
            // Given
            InMemoryEventStore racingStore = new InMemoryEventStore();
            racingStore.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
            DomainEventFeed<Counted> racing = new DomainEventFeed<>(racingStore, converter, Counted::eventId, new InMemoryCheckpointStorage());
            ConcurrentHashMap<String, Integer> racingRepo = new ConcurrentHashMap<>();
            CyclicBarrier barrier = new CyclicBarrier(2);
            ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
            Thread ready = new Thread(() -> runAfter(barrier, racing::liveFeedReady, failures), "ready-" + round);
            Thread registering = new Thread(() -> runAfter(barrier,
                    () -> racing.register(PROJECTION_ID, projection(), ViewStateRepository.create(racingRepo::get, racingRepo::put)), failures), "register-" + round);

            // When
            ready.start();
            registering.start();
            ready.join(Duration.ofSeconds(10));
            registering.join(Duration.ofSeconds(10));
            Throwable catchUpFailure = catchThrowable(racing::catchUpAll);

            // Then
            assertThat(failures).as("failures of the racing calls in round " + round).isEmpty();
            assertThat(catchUpFailure).as("what catchUpAll() threw in round " + round).isNull();
            assertThat(racingRepo.get(PROJECTION_ID)).as("events the projection received in round " + round).isEqualTo(1);
        }
    }

    @Test
    void a_live_feed_ready_made_after_catch_up_all_returned_throws() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        feed.liveFeedReady();
        feed.catchUpAll();

        // When
        Throwable thrown = catchThrowable(feed::liveFeedReady);

        // Then
        assertThat(thrown).as("second liveFeedReady()").isExactlyInstanceOf(IllegalStateException.class);
        assertThat(feed.isLiveFeedReady()).as("feed ready after the refused call").isTrue();
    }

    @Test
    void a_marker_found_before_the_fence_makes_the_feed_return_a_second_live_feed_ready_since_the_catch_up_never_came_to_it() {
        // Given
        // The feed looks for its marker before it comes to the fence, unlike CatchupThenPushSubscriptionModel, which
        // passes the fence first and so refuses the second call
        marker.save(PROJECTION_ID, GlobalCheckpoint.of(5));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        feed.liveFeedReady();

        // When
        feed.catchUpAll();
        Throwable second = catchThrowable(feed::liveFeedReady);

        // Then
        assertThat(reader.reads.get()).as("reads of the event store").isZero();
        assertThat(second).as("second liveFeedReady()").isNull();
    }

    @Test
    void a_stop_while_the_reader_blocks_folds_nothing_writes_no_marker_and_a_live_feed_ready_still_throws() throws InterruptedException {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        feed.liveFeedReady();
        reader.blockFirstRead();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread catchUp = new Thread(() -> {
            try {
                feed.catchUpAll();
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "catch-up");
        catchUp.start();
        assertThat(reader.firstRead.await(10, SECONDS)).as("catch-up reached the reader").isTrue();

        // When
        feed.stopCatchUp();
        reader.release();
        catchUp.join(Duration.ofSeconds(10));

        // Then
        assertThat(catchUp.isAlive()).as("catch-up thread still running").isFalse();
        assertThat(failure.get()).as("what catchUpAll() threw").isNull();
        assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isNull();
        assertThat(marker.exists(PROJECTION_ID)).as("marker").isFalse();
        assertThatThrownBy(feed::liveFeedReady).as("liveFeedReady() after the stopped read").isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_catch_up_projection_feed_created_directly_refuses_a_second_live_feed_ready_after_its_catch_up() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        MaterializedView<Counted> view = event -> folded.add(event.eventId());
        CatchupProjectionFeed<Counted> direct = CatchupProjectionFeed.create("direct", view, Filter.all(), store, converter, Counted::eventId, null);
        direct.liveFeedReady();
        direct.catchUp();

        // When
        Throwable thrown = catchThrowable(direct::liveFeedReady);

        // Then
        assertThat(folded).as("events folded by the catch-up").containsExactly("E");
        assertThat(thrown).as("second liveFeedReady()").isExactlyInstanceOf(IllegalStateException.class);
        assertThat(direct.isLiveFeedReady()).as("feed ready after the refused call").isTrue();
    }

    private static void runAfter(CyclicBarrier barrier, Runnable call, ConcurrentLinkedQueue<Throwable> failures) {
        try {
            barrier.await(10, SECONDS);
            call.run();
        } catch (Throwable t) {
            failures.add(t);
        }
    }

    private static Projection<Integer, Counted, String> projection() {
        return Projection.<Integer, Counted, String>builder(0)
                .id(event -> PROJECTION_ID)
                .on(Counted.class, (state, event) -> state + 1)
                .build();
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
