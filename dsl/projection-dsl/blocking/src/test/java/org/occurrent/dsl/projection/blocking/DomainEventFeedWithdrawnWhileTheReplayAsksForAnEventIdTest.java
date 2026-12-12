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
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;

import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A replay asks the event id function for the key of each event before it folds it. A withdrawal made while that call
 * runs admits neither that event nor any later one.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedWithdrawnWhileTheReplayAsksForAnEventIdTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final List<String> applied = new CopyOnWriteArrayList<>();
    private final AtomicBoolean parkOnTwo = new AtomicBoolean(true);
    private final CountDownLatch idOfTwoAsked = new CountDownLatch(1);
    private final CountDownLatch releaseIdOfTwo = new CountDownLatch(1);
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(store, converter, this::parkingOnTheIdOfTwo);
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "catch-up");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        releaseIdOfTwo.countDown();
        executor.shutdownNow();
    }

    @Test
    void a_withdrawal_while_the_replay_asks_for_the_id_of_an_event_folds_neither_that_event_nor_a_later_one() throws Exception {
        // Given
        store.write("history", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"), new Counted("3"))));
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", event -> applied.add(event.eventId()), Filter.all()));
        feed.liveFeedReady();
        Future<?> catchingUp = executor.submit(() -> feed.catchUp("counter"));
        assertThat(idOfTwoAsked.await(5, SECONDS)).as("the replay asked for the id of 2").isTrue();

        // When
        CatchUpWanted.withdraw(key);
        releaseIdOfTwo.countDown();

        // Then
        await("the catch-up to end").atMost(5, SECONDS).until(catchingUp::isDone);
        assertThat(applied).as("events the view applied").containsExactly("1");
    }

    private String parkingOnTheIdOfTwo(Counted event) {
        if (event.eventId().equals("2") && parkOnTwo.compareAndSet(true, false)) {
            idOfTwoAsked.countDown();
            awaitReleased(releaseIdOfTwo);
        }
        return event.eventId();
    }

    private static void awaitReleased(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("the id function was not released within 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
