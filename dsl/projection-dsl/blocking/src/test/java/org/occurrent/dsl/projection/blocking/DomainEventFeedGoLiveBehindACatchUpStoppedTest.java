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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A {@code goLive(id)} on a registration the application made itself, that waits behind another catch-up, and a
 * {@code stopCatchUp()} made while that catch-up's fold is still blocked.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedGoLiveBehindACatchUpStoppedTest {

    record Counted(String eventId) {
    }

    private static final String ID = "counter";

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final InMemoryEventStore store = new InMemoryEventStore();

    @Test
    void a_stop_ends_a_go_live_on_an_application_made_registration_that_waits_behind_a_catch_up_whose_fold_is_blocked() throws Exception {
        // Given
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        CountDownLatch foldEntered = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        Projection<Integer, Counted, String> blocking = Projection.<Integer, Counted, String>builder(0)
                .id(event -> "k")
                .on(Counted.class, (state, event) -> {
                    foldEntered.countDown();
                    awaitUnchecked(releaseFold);
                    return state + 1;
                })
                .build();
        DomainEventFeed<Counted> feed = new DomainEventFeed<>(store, converter, Counted::eventId);
        feed.register(ID, blocking, ViewStateRepository.create(repo::get, repo::put));
        feed.liveFeedReady();
        FutureTask<Void> catchingUp = new FutureTask<>(() -> feed.catchUp(ID), null);
        FutureTask<Void> goingLive = new FutureTask<>(() -> feed.goLive(ID), null);
        Thread catchUpThread = daemon(catchingUp, "catch-up");
        Thread goLiveThread = daemon(goingLive, "go-live");
        try {
            catchUpThread.start();
            assertThat(foldEntered.await(10, SECONDS)).as("the fold entered by the catch-up").isTrue();
            goLiveThread.start();
            await("goLive(id) to wait behind the catch-up").atMost(10, SECONDS)
                    .until(() -> goLiveThread.getState() == Thread.State.WAITING || goLiveThread.getState() == Thread.State.TIMED_WAITING);

            // When
            feed.stopCatchUp();

            // Then
            assertThat(goingLive).as("goLive(id), ended by the stop while the fold is still blocked").succeedsWithin(Duration.ofSeconds(5));
            assertAll(
                    () -> assertThat(catchingUp).as("the blocked catch-up").isNotDone(),
                    () -> assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery").isFalse());
        } finally {
            releaseFold.countDown();
            catchUpThread.join(10_000);
            goLiveThread.interrupt();
            goLiveThread.join(10_000);
        }
    }

    private static Thread daemon(Runnable task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }

    private static void awaitUnchecked(CountDownLatch latch) {
        try {
            if (!latch.await(30, SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
