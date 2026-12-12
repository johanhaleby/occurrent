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
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@link CatchupProjectionFeed#stopCatchUp()} ends a catch-up that waits for a live event still being applied.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupProjectionFeedStopWhileALiveEventIsAppliedTest {

    record Counted(String eventId) {
    }

    private static final String FEED_ID = "counter";
    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);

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

    // Red on 7080be4563: the stop does not end the catch-up's wait, so it returns only once the live event is applied.
    // The stopped catch-up leaves going live to the thread applying the live event, which folds the other event behind it.
    @Test
    void a_stop_ends_a_catch_up_that_waits_for_a_live_event_still_being_applied() {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("history-1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch applyingLive = new CountDownLatch(1);
        CountDownLatch releaseLive = new CountDownLatch(1);
        AtomicReference<String> otherFoldedOn = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            if (event.eventId().equals("live")) {
                applyingLive.countDown();
                awaitLatch(releaseLive);
            }
            if (event.eventId().equals("other")) {
                otherFoldedOn.set(Thread.currentThread().getName());
            }
            folded.add(event.eventId());
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();
        assertThat(feed.isReadyForLiveDelivery()).as("feed live after the first catch-up").isTrue();
        FutureTask<Void> live = start("live-event", () -> feed.acceptAndWait(new Counted("live")));
        awaitLatch(applyingLive);
        FutureTask<Void> catchUp = start("catch-up", feed::catchUp);
        Thread catchingUp = threads.get(threads.size() - 1);
        await("the catch-up to wait for the live event").atMost(10, SECONDS).until(() -> (catchingUp.getState() == Thread.State.WAITING || catchingUp.getState() == Thread.State.TIMED_WAITING));

        // When
        feed.stopCatchUp();

        // Then
        assertThat(catchUp).as("the stopped catch-up, with the live event still being applied").succeedsWithin(FIVE_SECONDS);
        assertThat(releaseLive.getCount()).as("live event still being applied").isEqualTo(1);
        assertThat(folded).as("events folded while the live event is applied").containsExactly("history-1");
        assertThat(feed.isReadyForLiveDelivery()).as("feed live while the live event is applied").isFalse();
        FutureTask<Void> other = start("other-event", () -> feed.acceptAndWait(new Counted("other")));
        Thread feedingOther = threads.get(threads.size() - 1);
        await("the other event to wait behind the live event").atMost(10, SECONDS).until(() -> (feedingOther.getState() == Thread.State.WAITING || feedingOther.getState() == Thread.State.TIMED_WAITING));
        assertThat(folded).as("events folded while the live event is applied").containsExactly("history-1");
        releaseLive.countDown();
        assertThat(live).as("the live event").succeedsWithin(FIVE_SECONDS);
        assertThat(other).as("the other event").succeedsWithin(FIVE_SECONDS);
        assertThat(otherFoldedOn).as("thread the other event was folded on").hasValue("live-event");
        await("the feed to be live again").atMost(10, SECONDS).until(feed::isReadyForLiveDelivery);
        feed.acceptAndWait(new Counted("after"));
        assertThat(folded).as("events folded").containsExactly("history-1", "live", "other", "after");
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
