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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A go-live that waits behind a running catch-up drains what the feed holds itself once that catch-up has ended, and
 * a {@link CatchupProjectionFeed#stopCatchUp()} stops both.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupProjectionFeedGoLiveBehindAReplayTest {

    record Counted(String eventId) {
    }

    private static final String FEED_ID = "counter";

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final List<Thread> threads = new ArrayList<>();

    @AfterEach
    void endTheThreads() throws InterruptedException {
        for (Thread thread : threads) {
            thread.interrupt();
            thread.join(Duration.ofSeconds(10));
        }
    }

    // Red on 5c953f8f3d: the go-live waiting behind the catch-up sets it to go live when it stops, so the stopped
    // catch-up delivers the held event and the feed goes live
    @Test
    void a_stop_while_a_go_live_waits_behind_a_catch_up_keeps_both_from_delivering_the_held_event_and_going_live() throws InterruptedException {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("history-1"), new Counted("history-2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch foldingHistory1 = new CountDownLatch(1);
        CountDownLatch releaseHistory1 = new CountDownLatch(1);
        MaterializedView<Counted> view = event -> {
            if (event.eventId().equals("history-1")) {
                foldingHistory1.countDown();
                awaitLatch(releaseHistory1);
            }
            folded.add(event.eventId());
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        Thread catchUp = startThread("catch-up", feed::catchUp);
        awaitLatch(foldingHistory1);
        AtomicReference<Boolean> wentLive = new AtomicReference<>();
        Thread goLive = startThread("go-live", () -> wentLive.set(feed.goLive(() -> true, null)));
        await("the go-live to wait for the catch-up").atMost(10, SECONDS).until(() -> (goLive.getState() == Thread.State.WAITING || goLive.getState() == Thread.State.TIMED_WAITING));

        // When
        feed.stopCatchUp();
        Thread held = startThread("held-event", () -> feed.acceptAndWait(new Counted("held")));
        await("the event to be held").atMost(10, SECONDS).until(() -> (held.getState() == Thread.State.WAITING || held.getState() == Thread.State.TIMED_WAITING) || !held.isAlive());
        releaseHistory1.countDown();

        // Then
        catchUp.join(Duration.ofSeconds(10));
        goLive.join(Duration.ofSeconds(10));
        held.join(Duration.ofSeconds(10));
        assertAll(
                () -> assertThat(folded).as("events folded").containsExactly("history-1"),
                () -> assertThat(wentLive.get()).as("what the go-live returned").isFalse(),
                () -> assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery").isFalse());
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

    // A stopped catch-up and a stopped held event throw, which is not what these tests look at
    private Thread startThread(String name, Runnable call) {
        Thread thread = new Thread(() -> {
            try {
                call.run();
            } catch (RuntimeException ignored) {
            }
        }, name);
        threads.add(thread);
        thread.start();
        return thread;
    }
}
