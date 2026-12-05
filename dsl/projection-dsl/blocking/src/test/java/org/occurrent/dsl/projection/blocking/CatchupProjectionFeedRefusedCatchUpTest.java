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
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@link CatchupProjectionFeed#catchUp()} asked for on a feed whose catch-up already failed still waits for
 * {@link CatchupProjectionFeed#liveFeedReady()} and then replays, the way the handover runs one. Only a
 * failure recorded during its own wait ends it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupProjectionFeedRefusedCatchUpTest {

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

    @Test
    void a_catch_up_asked_for_on_a_feed_whose_catch_up_already_failed_waits_for_live_feed_ready_and_then_replays_the_history() throws InterruptedException {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("history-1"), new Counted("history-2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        AtomicBoolean failedOnce = new AtomicBoolean();
        MaterializedView<Counted> viewThatFailsOnItsFirstEvent = event -> {
            if (failedOnce.compareAndSet(false, true)) {
                throw new IllegalStateException("fold failed");
            }
            folded.add(event.eventId());
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(FEED_ID, viewThatFailsOnItsFirstEvent, Filter.all(), store, converter, Counted::eventId, null);
        // A goLive() that fails while delivering what was buffered records the failure without liveFeedReady() having been called
        Thread buffering = startThread("buffering-accept", () -> feed.acceptAndWait(new Counted("buffered")));
        awaitIn(buffering, "acceptAndWait");
        Thread goLive = startThread("failing-go-live", feed::goLive);
        goLive.join(Duration.ofSeconds(10));
        assertThat(goLive.isAlive()).as("goLive() still running").isFalse();
        assertThat(feed.refusesPermanently()).as("feed refuses for good").isTrue();
        assertThat(feed.isLiveFeedReady()).as("live feed ready before the second catch-up").isFalse();
        AtomicReference<Throwable> catchUpFailure = new AtomicReference<>();

        // When
        Thread catchUp = startThread("catch-up-on-a-refusing-feed", () -> {
            try {
                feed.catchUp();
            } catch (Throwable t) {
                catchUpFailure.set(t);
            }
        });
        await("the catch-up to wait for liveFeedReady() or end").atMost(10, SECONDS).until(() -> !catchUp.isAlive() || isIn(catchUp, "awaitPass"));
        assertThat(catchUp.isAlive()).as("catchUp() still waiting for liveFeedReady(), it ended instead and threw " + catchUpFailure.get()).isTrue();
        assertThat(folded).as("events folded while the catch-up waits").isEmpty();
        feed.liveFeedReady();

        // Then
        catchUp.join(Duration.ofSeconds(10));
        assertThat(catchUp.isAlive()).as("catchUp() still running after liveFeedReady()").isFalse();
        assertThat(catchUpFailure.get()).as("what catchUp() threw").isNull();
        assertThat(folded).as("events the replay folded").containsExactly("history-1", "history-2");
    }

    // The stack, because the thread is parked in the method that waits and nothing it can be asked for says so
    private static void awaitIn(Thread thread, String method) {
        await().atMost(10, SECONDS).until(() -> isIn(thread, method));
    }

    private static boolean isIn(Thread thread, String method) {
        return Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    // A failure of the call is the point of some of them, so it is not left to the thread's uncaught handler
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
