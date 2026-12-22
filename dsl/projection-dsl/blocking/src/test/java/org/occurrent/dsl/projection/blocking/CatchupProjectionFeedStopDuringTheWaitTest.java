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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class CatchupProjectionFeedStopDuringTheWaitTest {

    private static final Duration WAIT = Duration.ofSeconds(5);

    @Test
    void stop_catch_up_while_the_view_still_applies_an_event_makes_catch_up_return_and_the_feed_deliver_before_the_view_is_done() throws InterruptedException {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = new CountedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("history"))));
        List<String> applied = new CopyOnWriteArrayList<>();
        CountDownLatch applyingHeld = new CountDownLatch(1);
        CountDownLatch releaseHeld = new CountDownLatch(1);
        MaterializedView<Counted> view = event -> {
            if (event.eventId().equals("held")) {
                applyingHeld.countDown();
                awaitLatch(releaseHeld);
            }
            applied.add(event.eventId());
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.goLive();
        FutureTask<Void> held = new FutureTask<>(() -> feed.acceptAndWait(new Counted("held")), null);
        FutureTask<Void> catchUp = new FutureTask<>(feed::catchUp, null);
        FutureTask<Void> during = new FutureTask<>(() -> feed.acceptAndWait(new Counted("during")), null);
        FutureTask<Void> after = new FutureTask<>(() -> feed.acceptAndWait(new Counted("after")), null);
        List<Thread> threads = List.of(new Thread(held, "held-delivery"), new Thread(catchUp, "catch-up"),
                new Thread(during, "delivery-during-the-wait"), new Thread(after, "delivery-after-the-stop"));

        try {
            threads.get(0).start();
            awaitLatch(applyingHeld);
            startAndAwaitWaiting(threads.get(1));
            startAndAwaitWaiting(threads.get(2));

            feed.stopCatchUp();

            assertThat(catchUp).as("the stopped catchUp()").succeedsWithin(WAIT);
            assertThat(during).as("the event fed during the wait").succeedsWithin(WAIT);
            threads.get(3).start();
            assertThat(after).as("an event fed after the stop").succeedsWithin(WAIT);
            assertThat(applied).containsExactly("during", "after");

            releaseHeld.countDown();
            assertThat(held).succeedsWithin(WAIT);
            assertThat(applied).containsExactly("during", "after", "held");
        } finally {
            releaseHeld.countDown();
            for (Thread thread : threads) {
                thread.interrupt();
                // join(Duration) throws for a thread that was never started
                thread.join(WAIT.toMillis());
            }
        }
    }

    // The latches are awaited with a time limit, so WAITING is the wait inside the feed
    private static void startAndAwaitWaiting(Thread thread) {
        thread.start();
        await().atMost(WAIT).pollInterval(Duration.ofMillis(5))
                .untilAsserted(() -> assertThat(thread.getState()).as(thread.getName()).isEqualTo(Thread.State.WAITING));
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("The latch was not released within 30 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    record Counted(String eventId) {
    }

    private static final class CountedConverter implements CloudEventConverter<Counted> {
        @Override
        public CloudEvent toCloudEvent(Counted event) {
            return CloudEventBuilder.v1()
                    .withId(event.eventId())
                    .withSource(URI.create("urn:occurrent:test"))
                    .withType("Counted")
                    .build();
        }

        @Override
        public Counted toDomainEvent(CloudEvent cloudEvent) {
            return new Counted(cloudEvent.getId());
        }

        @Override
        public String getCloudEventType(Class<? extends Counted> type) {
            return "Counted";
        }
    }
}
