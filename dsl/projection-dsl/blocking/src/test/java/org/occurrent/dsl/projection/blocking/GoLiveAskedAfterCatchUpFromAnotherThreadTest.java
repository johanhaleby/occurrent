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
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A fold of one feed asks another feed to catch up and has not returned when a fold of the first feed on another thread
 * asks the other feed to go live, issue #1605. The go-live waits for the catch-up asked before it, so the other feed's
 * view gets its history before any live event.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class GoLiveAskedAfterCatchUpFromAnotherThreadTest {

    record Priced(String eventId, String price) {
    }

    private final CloudEventConverter<Priced> converter = new JacksonCloudEventConverter.Builder<Priced>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Priced::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "feeds");
        thread.setDaemon(true);
        return thread;
    });
    private final CountDownLatch releaseFold = new CountDownLatch(1);

    @AfterEach
    void stopTheThreads() {
        releaseFold.countDown();
        executor.shutdownNow();
    }

    @Test
    void a_go_live_asked_after_a_catch_up_whose_fold_on_another_thread_has_not_returned_lets_the_view_take_the_history_before_live_events() throws Exception {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Priced("h1", "old"))));
        LatestPrice view = new LatestPrice();
        CatchupProjectionFeed<Priced> b = CatchupProjectionFeed.create("B", view, Filter.all(), store, converter, Priced::eventId, marker);
        b.liveFeedReady();
        CountDownLatch catchUpAsked = new CountDownLatch(1);
        CatchupProjectionFeed<Priced> a = CatchupProjectionFeed.create("A", event -> {
            if (event.eventId().equals("ask-catch-up")) {
                b.catchUp();
                catchUpAsked.countDown();
                awaitReleased(releaseFold);
            } else if (event.eventId().equals("ask-go-live")) {
                b.goLive();
            }
        }, Filter.all(), store, converter, Priced::eventId, null);
        a.liveFeedReady();
        a.goLive();
        Future<?> askingCatchUp = executor.submit(() -> a.acceptAndWait(new Priced("ask-catch-up", null)));
        assertThat(catchUpAsked.await(5, SECONDS)).as("A's fold asked B to catch up").isTrue();
        assertThat(executor.submit(() -> a.acceptAndWait(new Priced("ask-go-live", null)))).as("A's fold that asked B to go live")
                .succeedsWithin(Duration.ofSeconds(5));
        // A go-live that does not wait for the catch-up takes B live on a thread of its own within this second
        waitUpTo(Duration.ofSeconds(1), b::isReadyForLiveDelivery);
        AtomicReference<Thread> feedingThread = new AtomicReference<>();
        Future<?> feedingLive = executor.submit(() -> {
            feedingThread.set(Thread.currentThread());
            b.acceptAndWait(new Priced("l1", "new"));
        });
        waitUpTo(Duration.ofSeconds(5), () -> feedingLive.isDone() || waitsOnAMonitor(feedingThread.get()));

        // When
        releaseFold.countDown();

        // Then
        assertThat(askingCatchUp).as("A's fold that asked B to catch up").succeedsWithin(Duration.ofSeconds(5));
        assertThat(feedingLive).as("the live event fed to B").succeedsWithin(Duration.ofSeconds(5));
        await("B to go live").atMost(5, SECONDS).until(b::isReadyForLiveDelivery);
        assertThat(view.price).as("B's view, its history applied before the live event").hasValue("new");
        assertThat(view.applied).as("events B's view applied").containsExactly("h1", "l1");
    }

    private static boolean waitsOnAMonitor(Thread thread) {
        return thread != null && (thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING);
    }

    private static void waitUpTo(Duration bound, BooleanSupplier condition) {
        long deadline = System.nanoTime() + bound.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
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

    // Keeps the price of the last event it applied and skips an event whose id it has seen, so the order it gets the
    // events in decides the price it ends with
    private static final class LatestPrice implements MaterializedView<Priced> {
        final AtomicReference<String> price = new AtomicReference<>();
        final List<String> applied = new CopyOnWriteArrayList<>();
        private final Set<String> seen = new HashSet<>();

        @Override
        public synchronized void update(Priced event) {
            if (seen.add(event.eventId())) {
                price.set(event.price());
                applied.add(event.eventId());
            }
        }
    }
}
