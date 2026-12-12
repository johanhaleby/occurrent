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
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A live copy of an event the replay applied waits for the drain after that replay to answer it. When the registration
 * is withdrawn while the drain is held telling the view about another such copy, the waiting copy is answered as applied
 * at once, and the view is told it was already delivered by the replay on the waiting caller's thread before that call
 * returns.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedWithdrawnWithAReplayedCopyWaitingTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(store, converter, Counted::eventId);
    private final List<String> applied = new CopyOnWriteArrayList<>();
    private final List<Thread> toldAlreadyDeliveredOn = new CopyOnWriteArrayList<>();
    private final AtomicBoolean replayCompleted = new AtomicBoolean();
    private final AtomicBoolean parkTheFirstTelling = new AtomicBoolean(true);
    private final CountDownLatch foldOfHistoryEntered = new CountDownLatch(1);
    private final CountDownLatch releaseFoldOfHistory = new CountDownLatch(1);
    private final CountDownLatch firstTellingEntered = new CountDownLatch(1);
    private final CountDownLatch releaseFirstTelling = new CountDownLatch(1);
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "feeds");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        releaseFoldOfHistory.countDown();
        releaseFirstTelling.countDown();
        executor.shutdownNow();
    }

    @Test
    void a_withdrawal_answers_a_waiting_live_copy_of_a_replayed_event_as_applied_and_tells_the_view_on_the_callers_thread() throws Exception {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("K1"), new Counted("K2"), new Counted("H"))));
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", new ParkingView(), Filter.all()));
        feed.liveFeedReady();
        AtomicReference<Thread> catchUpThread = new AtomicReference<>();
        executor.submit(() -> {
            catchUpThread.set(Thread.currentThread());
            feed.catchUp("counter");
        });
        assertThat(foldOfHistoryEntered.await(5, SECONDS)).as("the replay folded K1 and K2 and started the fold of H").isTrue();
        submitAndAwaitWaiting(() -> feed.acceptAndWait(new Counted("K1")), "the live copy of K1 to wait for the catch-up", new AtomicReference<>());
        AtomicReference<Thread> copyOfK2 = new AtomicReference<>();
        Future<?> k2 = submitAndAwaitWaiting(() -> feed.acceptAndWait(new Counted("K2")), "the live copy of K2 to wait for the catch-up", copyOfK2);
        releaseFoldOfHistory.countDown();
        assertThat(firstTellingEntered.await(5, SECONDS)).as("the drain after the replay started telling the view about K1").isTrue();
        assertThat(replayCompleted).as("replayCompleted() returned before the drain").isTrue();

        // When
        CatchUpWanted.withdraw(key);

        // Then
        assertThat(k2).as("the feeding of the live copy of K2, with the drain still telling the view about K1").succeedsWithin(Duration.ofSeconds(5));
        assertThat(toldAlreadyDeliveredOn).as("threads the view was told on that a copy was already delivered by the replay").containsExactly(catchUpThread.get(), copyOfK2.get());
        assertThat(applied).as("events the view applied").containsExactly("K1", "K2", "H");
    }

    private class ParkingView implements MaterializedView<Counted>, ReplayAware {
        @Override
        public void update(Counted event) {
            applied.add(event.eventId());
            if (event.eventId().equals("H")) {
                foldOfHistoryEntered.countDown();
                awaitReleased(releaseFoldOfHistory);
            }
        }

        @Override
        public void replayStarted() {
        }

        @Override
        public void replayCompleted() {
            replayCompleted.set(true);
        }

        @Override
        public void replayAbandoned() {
        }

        @Override
        public void alreadyDeliveredByReplay(EventMetadata metadata) {
            toldAlreadyDeliveredOn.add(Thread.currentThread());
            if (parkTheFirstTelling.compareAndSet(true, false)) {
                firstTellingEntered.countDown();
                awaitReleased(releaseFirstTelling);
            }
        }
    }

    // The call waits for the catch-up, so a waiting thread means it has reached the feed and is held there
    private Future<?> submitAndAwaitWaiting(Runnable call, String what, AtomicReference<Thread> calling) {
        Future<?> future = executor.submit(() -> {
            calling.set(Thread.currentThread());
            call.run();
        });
        await(what).atMost(5, SECONDS).until(() -> {
            Thread thread = calling.get();
            return thread != null && (thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING);
        });
        return future;
    }

    private static void awaitReleased(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("the view was not released within 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
