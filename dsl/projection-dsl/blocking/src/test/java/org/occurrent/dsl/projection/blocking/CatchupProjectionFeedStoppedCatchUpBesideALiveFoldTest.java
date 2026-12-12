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

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@link CatchupProjectionFeed#stopCatchUp()} that ends a catch-up waiting for a live fold leaves what the feed held
 * meanwhile to the thread of that fold, which delivers it and takes the feed live again once the fold ends.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupProjectionFeedStoppedCatchUpBesideALiveFoldTest {

    record Counted(String eventId, String name) {
    }

    private static final String FEED_ID = "counter";
    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final List<Thread> threads = new ArrayList<>();
    private final List<String> folded = new CopyOnWriteArrayList<>();
    private final Map<String, String> foldedOn = new ConcurrentHashMap<>();
    private final CountDownLatch applyingA = new CountDownLatch(1);
    private final CountDownLatch releaseA = new CountDownLatch(1);

    @AfterEach
    void endTheThreads() throws InterruptedException {
        releaseA.countDown();
        for (Thread thread : threads) {
            thread.interrupt();
            thread.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_stopped_catch_up_returns_without_folding_an_event_held_beside_a_live_fold_of_another_event_and_that_fold_takes_the_feed_live_with_it() {
        // Given
        CatchupProjectionFeed<Counted> feed = liveFeed();
        FutureTask<Void> a = start("live-a", () -> feed.acceptAndWait(new Counted("a", "A")));
        awaitLatch(applyingA);
        FutureTask<Void> catchUp = start("catch-up", feed::catchUp);
        awaitWaiting(threads.get(threads.size() - 1), "the catch-up to wait for A");
        FutureTask<Void> b = start("live-b", () -> feed.acceptAndWait(new Counted("b", "B")));
        awaitWaiting(threads.get(threads.size() - 1), "B to wait in the buffer");

        // When
        feed.stopCatchUp();

        // Then
        assertThat(catchUp).as("the stopped catch-up, with A still being applied").succeedsWithin(FIVE_SECONDS);
        assertThat(folded).as("events folded once the stopped catch-up returned, with A still being applied").containsExactly("history");
        releaseA.countDown();
        assertThat(a).as("A").succeedsWithin(FIVE_SECONDS);
        assertThat(b).as("B").succeedsWithin(FIVE_SECONDS);
        assertThat(folded).as("events folded once A was applied").containsExactly("history", "A", "B");
        assertThat(foldedOn.get("B")).as("thread that folded B").isEqualTo("live-a");
        assertThat(feed.isReadyForLiveDelivery()).as("feed live once A was applied").isTrue();
        feed.acceptAndWait(new Counted("c", "C"));
        assertThat(folded).as("events folded").containsExactly("history", "A", "B", "C");
    }

    @Test
    void a_stopped_catch_up_beside_a_live_fold_of_the_event_it_holds_a_repeat_of_leaves_the_feed_live_once_that_fold_ends() {
        // Given
        CatchupProjectionFeed<Counted> feed = liveFeed();
        FutureTask<Void> a = start("live-a", () -> feed.acceptAndWait(new Counted("a", "A")));
        awaitLatch(applyingA);
        FutureTask<Void> catchUp = start("catch-up", feed::catchUp);
        awaitWaiting(threads.get(threads.size() - 1), "the catch-up to wait for A");
        start("live-a-repeat", () -> feed.acceptAndWait(new Counted("a", "A repeat")));
        awaitWaiting(threads.get(threads.size() - 1), "the repeat of A to wait in the buffer");

        // When
        feed.stopCatchUp();

        // Then
        assertThat(catchUp).as("the stopped catch-up, with A still being applied").succeedsWithin(FIVE_SECONDS);
        releaseA.countDown();
        assertThat(a).as("A").succeedsWithin(FIVE_SECONDS);
        assertThat(feed.isReadyForLiveDelivery()).as("feed live once A was applied").isTrue();
        assertThat(start("live-c", () -> feed.acceptAndWait(new Counted("c", "C")))).as("a later event").succeedsWithin(FIVE_SECONDS);
        assertThat(folded).as("events folded").containsExactly("history", "A", "C");
    }

    private CatchupProjectionFeed<Counted> liveFeed() {
        store.write("history", converter.toCloudEvents(List.of(new Counted("history", "history"))));
        MaterializedView<Counted> view = event -> {
            if (event.name().equals("A")) {
                applyingA.countDown();
                awaitLatch(releaseA);
            }
            foldedOn.put(event.name(), Thread.currentThread().getName());
            folded.add(event.name());
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();
        assertThat(feed.isReadyForLiveDelivery()).as("feed live after the first catch-up").isTrue();
        return feed;
    }

    private static void awaitWaiting(Thread thread, String what) {
        await(what).atMost(10, SECONDS).until(() -> thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, SECONDS)) {
                throw new AssertionError("latch not released within 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for a latch", e);
        }
    }

    private FutureTask<Void> start(String name, Runnable call) {
        FutureTask<Void> future = new FutureTask<>(call, null);
        Thread thread = new Thread(future, name);
        thread.setDaemon(true);
        threads.add(thread);
        thread.start();
        return future;
    }
}
