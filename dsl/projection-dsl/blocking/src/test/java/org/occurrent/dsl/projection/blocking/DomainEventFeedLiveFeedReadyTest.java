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
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ReplayAware;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A feed's catch-up replays only once {@link DomainEventFeed#liveFeedReady()} has been called (ADR 189).
 * <p>
 * The store is wrapped in a reader that counts its reads, since a catch-up that has not started is told apart from one
 * that has only by whether it has read the store.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedLiveFeedReadyTest {

    record Counted(String eventId) {
    }

    private static final String PROJECTION_ID = "counter";
    // How long the catch-up must be seen not to have read before the wait is taken to hold
    private static final Duration HOLDS_FOR = Duration.ofMillis(300);

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final ReadCountingReader reader = new ReadCountingReader(store);
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(reader, converter, Counted::eventId, marker);
    private final List<Thread> callers = new ArrayList<>();

    @AfterEach
    void stopWaiting() throws InterruptedException {
        feed.stopCatchUp();
        for (Thread caller : callers) {
            caller.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_catch_up_all_waits_for_the_live_feed_and_then_replays_the_history() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));

        // When
        Caller catchUp = callOnAnotherThread(feed::catchUpAll);

        // Then
        assertNothingReplayedFor(HOLDS_FOR);
        assertThat(catchUp.hasReturned()).as("catchUpAll() returned before the live feed was ready").isFalse();

        // When
        feed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.hasReturned()).as("catchUpAll() returned once the live feed was ready").isTrue());
        assertThat(catchUp.failure()).as("what catchUpAll() threw").isNull();
        assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isEqualTo(1);
    }

    @Test
    void a_catch_up_by_id_waits_for_the_live_feed_and_then_replays_the_history() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));

        // When
        Caller catchUp = callOnAnotherThread(() -> feed.catchUp(PROJECTION_ID));

        // Then
        assertNothingReplayedFor(HOLDS_FOR);
        assertThat(catchUp.hasReturned()).as("catchUp(id) returned before the live feed was ready").isFalse();

        // When
        feed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.hasReturned()).as("catchUp(id) returned once the live feed was ready").isTrue());
        assertThat(catchUp.failure()).as("what catchUp(id) threw").isNull();
        assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isEqualTo(1);
    }

    @Test
    void two_live_feed_ready_calls_after_a_stop_ended_the_wait_both_return_since_no_catch_up_read_the_store() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        Caller catchUp = callOnAnotherThread(feed::catchUpAll);
        awaitWaitingForTheLiveFeed(catchUp);
        feed.stopCatchUp();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.hasReturned()).as("catchUpAll() returned after the stop").isTrue());

        // When
        Throwable first = catchThrowable(feed::liveFeedReady);
        Throwable second = catchThrowable(feed::liveFeedReady);

        // Then
        assertThat(first).as("first liveFeedReady() after the stopped wait").isNull();
        assertThat(second).as("second liveFeedReady() after the stopped wait").isNull();
        assertNothingReplayedFor(HOLDS_FOR);
    }

    @Test
    void stopping_the_catch_up_during_the_wait_ends_it_with_no_replay_and_no_marker() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        Caller catchUp = callOnAnotherThread(feed::catchUpAll);
        awaitWaitingForTheLiveFeed(catchUp);

        // When
        feed.stopCatchUp();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.hasReturned()).as("catchUpAll() returned after the stop").isTrue());
        assertThat(catchUp.failure()).as("what catchUpAll() threw").isNull();
        feed.liveFeedReady();
        assertNothingReplayedFor(HOLDS_FOR);
    }

    @Test
    void a_catch_up_asked_for_after_a_stop_during_the_wait_waits_again_for_the_live_feed() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        Caller first = callOnAnotherThread(feed::catchUpAll);
        awaitWaitingForTheLiveFeed(first);
        feed.stopCatchUp();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(first.hasReturned()).as("the first catchUpAll() returned after the stop").isTrue());

        // When
        Caller second = callOnAnotherThread(feed::catchUpAll);

        // Then
        awaitWaitingForTheLiveFeed(second);
        assertNothingReplayedFor(HOLDS_FOR);
        assertThat(second.hasReturned()).as("the second catchUpAll() returned before the live feed was ready").isFalse();

        // When
        feed.liveFeedReady();

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(second.hasReturned()).as("the second catchUpAll() returned once the live feed was ready").isTrue());
        assertThat(second.failure()).as("what the second catchUpAll() threw").isNull();
        assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isEqualTo(1);
        assertThat(marker.exists(PROJECTION_ID)).as("marker once the replay has finished").isTrue();
    }

    @RepeatedTest(30)
    void a_stop_followed_by_live_feed_ready_while_the_catch_up_waits_replays_nothing() throws InterruptedException {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E"))));
        ReplayCountingView view = new ReplayCountingView();
        feed.register(PROJECTION_ID, view, Filter.type(converter.getCloudEventType(Counted.class)));
        Caller catchUp = callOnAnotherThread(feed::catchUpAll);
        awaitWaitingForTheLiveFeed(catchUp);

        // When
        feed.stopCatchUp();
        feed.liveFeedReady();
        catchUp.thread().join(Duration.ofSeconds(10));

        // Then
        assertThat(catchUp.hasReturned()).as("catchUpAll() returned after the stop").isTrue();
        assertThat(catchUp.failure()).as("what catchUpAll() threw").isNull();
        assertThat(view.replaysStarted()).as("replays started on the view").isZero();
        assertThat(reader.reads()).as("reads of the event store").isZero();
        assertThat(marker.exists(PROJECTION_ID)).as("marker").isFalse();
    }

    @Test
    void an_interrupt_flag_set_before_catch_up_all_makes_it_throw_and_replay_nothing() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E1"), new Counted("E2"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        AtomicBoolean interruptedAfter = new AtomicBoolean();

        // When
        Caller catchUp = callOnAnotherThread(() -> {
            Thread.currentThread().interrupt();
            try {
                feed.catchUpAll();
            } finally {
                interruptedAfter.set(Thread.currentThread().isInterrupted());
            }
        });

        // Then
        assertThrewBecauseInterrupted(catchUp, interruptedAfter);
        assertNothingReplayedFor(HOLDS_FOR);
        assertALaterCatchUpFoldsTheHistory();
    }

    @Test
    void an_interrupt_while_catch_up_all_waits_makes_it_throw_and_replay_nothing() {
        // Given
        store.write("stream", converter.toCloudEvents(List.of(new Counted("E1"), new Counted("E2"))));
        feed.register(PROJECTION_ID, projection(), ViewStateRepository.create(repo::get, repo::put));
        AtomicBoolean interruptedAfter = new AtomicBoolean();
        Caller catchUp = callOnAnotherThread(() -> {
            try {
                feed.catchUpAll();
            } finally {
                interruptedAfter.set(Thread.currentThread().isInterrupted());
            }
        });
        awaitWaitingForTheLiveFeed(catchUp);

        // When
        catchUp.thread().interrupt();

        // Then
        assertThrewBecauseInterrupted(catchUp, interruptedAfter);
        assertNothingReplayedFor(HOLDS_FOR);
        assertALaterCatchUpFoldsTheHistory();
    }

    private void assertThrewBecauseInterrupted(Caller catchUp, AtomicBoolean interruptedAfter) {
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(catchUp.hasReturned()).as("catchUpAll() ended after the interrupt").isTrue());
        assertThat(catchUp.failure()).as("what catchUpAll() threw").isInstanceOf(IllegalStateException.class).hasCauseInstanceOf(InterruptedException.class);
        assertThat(interruptedAfter).as("interrupt flag still set on the catch-up thread").isTrue();
    }

    private void assertALaterCatchUpFoldsTheHistory() {
        Caller later = callOnAnotherThread(feed::catchUpAll);
        awaitWaitingForTheLiveFeed(later);
        feed.liveFeedReady();
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(later.hasReturned()).as("the later catchUpAll() returned once the live feed was ready").isTrue());
        assertThat(later.failure()).as("what the later catchUpAll() threw").isNull();
        assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isEqualTo(2);
        assertThat(marker.exists(PROJECTION_ID)).as("marker once the replay has finished").isTrue();
    }

    private static final class ReplayCountingView implements MaterializedView<Counted>, ReplayAware {
        private final AtomicInteger replaysStarted = new AtomicInteger();

        int replaysStarted() {
            return replaysStarted.get();
        }

        @Override
        public void update(Counted event) {
        }

        @Override
        public void replayStarted() {
            replaysStarted.incrementAndGet();
        }

        @Override
        public void replayCompleted() {
        }

        @Override
        public void replayAbandoned() {
        }
    }

    private void assertNothingReplayedFor(Duration duration) {
        await().during(duration).atMost(duration.plusSeconds(10)).untilAsserted(() -> {
            assertThat(reader.reads()).as("reads of the event store").isZero();
            assertThat(repo.get(PROJECTION_ID)).as("events the projection received").isNull();
            assertThat(marker.exists(PROJECTION_ID)).as("marker").isFalse();
        });
    }

    // The stack, because a stop asked for before the call has begun to wait is not one that call can see
    private static void awaitWaitingForTheLiveFeed(Caller caller) {
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(Arrays.stream(caller.thread().getStackTrace()).map(StackTraceElement::getMethodName))
                .as("methods the catch-up thread is in").contains("awaitPass"));
    }

    private Caller callOnAnotherThread(Runnable call) {
        Caller caller = new Caller(call);
        callers.add(caller.thread());
        caller.thread().start();
        return caller;
    }

    private static final class Caller {
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Thread thread;

        Caller(Runnable call) {
            this.thread = new Thread(() -> {
                try {
                    call.run();
                } catch (Throwable t) {
                    failure.set(t);
                }
            }, "catch-up-caller");
        }

        Thread thread() {
            return thread;
        }

        boolean hasReturned() {
            return !thread.isAlive();
        }

        Throwable failure() {
            return failure.get();
        }
    }

    private static Projection<Integer, Counted, String> projection() {
        return Projection.<Integer, Counted, String>builder(0)
                .id(event -> PROJECTION_ID)
                .on(Counted.class, (state, event) -> state + 1)
                .build();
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
