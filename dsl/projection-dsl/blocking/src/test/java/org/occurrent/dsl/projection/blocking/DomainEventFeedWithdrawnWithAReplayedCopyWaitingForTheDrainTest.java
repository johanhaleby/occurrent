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
 * A live copy of an event the replay applied, offered once the drain after that replay has taken its round, waits for
 * that drain. When the registration is withdrawn while a drained fold is still open, the copy is answered as applied at
 * once, and the view is told it was already delivered by the replay on the waiting caller's thread before that call
 * returns.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedWithdrawnWithAReplayedCopyWaitingForTheDrainTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(store, converter, Counted::eventId);
    private final List<String> applied = new CopyOnWriteArrayList<>();
    private final List<Thread> toldAlreadyDeliveredOn = new CopyOnWriteArrayList<>();
    private final AtomicBoolean replayCompleted = new AtomicBoolean();
    private final CountDownLatch foldOfHistoryEntered = new CountDownLatch(1);
    private final CountDownLatch releaseFoldOfHistory = new CountDownLatch(1);
    private final CountDownLatch foldOfYEntered = new CountDownLatch(1);
    private final CountDownLatch releaseFoldOfY = new CountDownLatch(1);
    private final AtomicBoolean foldOfYEnded = new AtomicBoolean();
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "feeds");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        releaseFoldOfHistory.countDown();
        releaseFoldOfY.countDown();
        executor.shutdownNow();
    }

    @Test
    void a_withdrawal_answers_a_live_copy_of_a_replayed_event_waiting_for_the_drain_as_applied_and_tells_the_view_on_the_callers_thread() throws Exception {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("K"), new Counted("H"))));
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", new ParkingView(), Filter.all()));
        feed.liveFeedReady();
        executor.submit(() -> feed.catchUp("counter"));
        assertThat(foldOfHistoryEntered.await(5, SECONDS)).as("the replay folded K and started the fold of H").isTrue();
        submitAndAwaitWaiting(() -> feed.acceptAndWait(new Counted("Y")), "Y to wait for the catch-up", new AtomicReference<>());
        releaseFoldOfHistory.countDown();
        assertThat(foldOfYEntered.await(5, SECONDS)).as("the drain after the replay took Y and started its fold").isTrue();
        assertThat(replayCompleted).as("replayCompleted() returned before the drain").isTrue();
        AtomicReference<Thread> copyOfK = new AtomicReference<>();
        Future<?> k = submitAndAwaitWaiting(() -> feed.acceptAndWait(new Counted("K")), "the live copy of K to wait for the drain", copyOfK);

        // When
        CatchUpWanted.withdraw(key);

        // Then
        assertThat(k).as("the feeding of the live copy of K, with the fold of Y still open").succeedsWithin(Duration.ofSeconds(5));
        assertThat(foldOfYEnded).as("the fold of Y ended").isFalse();
        assertThat(toldAlreadyDeliveredOn).as("threads the view was told on that K was already delivered by the replay").containsExactly(copyOfK.get());
        assertThat(applied).as("events the view applied").containsExactly("K", "H", "Y");
    }

    private class ParkingView implements MaterializedView<Counted>, ReplayAware {
        @Override
        public void update(Counted event) {
            applied.add(event.eventId());
            if (event.eventId().equals("H")) {
                foldOfHistoryEntered.countDown();
                awaitReleased(releaseFoldOfHistory);
            } else if (event.eventId().equals("Y")) {
                foldOfYEntered.countDown();
                awaitReleased(releaseFoldOfY);
                foldOfYEnded.set(true);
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
                throw new IllegalStateException("the fold was not released within 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
