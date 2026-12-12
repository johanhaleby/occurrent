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
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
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
 * When the Spring Boot starter closes its context, it withdraws the registration it made and stops the feed, and a
 * go-live of that registration delivers nothing more. A stop ends a go-live of a registration the application made
 * itself too, before its next buffered event, and a later go-live takes the projection live.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedGoLiveStoppedByCloseTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(new InMemoryEventStore(), converter, Counted::eventId);
    private final List<String> applied = new CopyOnWriteArrayList<>();
    private final CountDownLatch firstFoldEntered = new CountDownLatch(1);
    private final CountDownLatch releaseFirstFold = new CountDownLatch(1);
    private final AtomicBoolean firstFoldTaken = new AtomicBoolean();
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "feeds");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        releaseFirstFold.countDown();
        executor.shutdownNow();
    }

    @Test
    void a_close_during_the_drain_of_a_go_live_ends_it_before_the_next_buffered_event_and_the_projection_does_not_go_live() throws Exception {
        // Given
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", parkingOnTheFirstEvent(), Filter.all()));
        feed.liveFeedReady();
        feedAndAwaitBuffered("first");
        Future<?> second = feedAndAwaitBuffered("second");
        Future<?> goingLive = executor.submit(() -> feed.goLive("counter"));
        assertThat(firstFoldEntered.await(5, SECONDS)).as("the drain delivered the first buffered event").isTrue();

        // When
        CatchUpWanted.withdraw(key);
        feed.stopCatchUp();
        releaseFirstFold.countDown();

        // Then
        assertThat(goingLive).as("the go-live").succeedsWithin(Duration.ofSeconds(5));
        assertThat(applied).as("events the view applied").containsExactly("first");
        assertThat(feed.isReadyForLiveDelivery()).as("the projection took live events").isFalse();
        assertThat(second).as("the feeding of the event the drain did not deliver").failsWithin(Duration.ofSeconds(5))
                .withThrowableOfType(ExecutionException.class).havingCause().isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_close_between_the_closing_check_and_the_go_live_keeps_the_go_live_from_delivering_or_taking_the_projection_live() throws Exception {
        // Given
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", event -> applied.add(event.eventId()), Filter.all()));
        feed.liveFeedReady();
        Future<?> buffered = feedAndAwaitBuffered("buffered");

        // When
        CatchUpWanted.withdraw(key);
        feed.stopCatchUp();
        Future<?> goingLive = executor.submit(() -> feed.goLive("counter"));

        // Then
        assertThat(goingLive).as("the go-live").succeedsWithin(Duration.ofSeconds(5));
        assertThat(applied).as("events the view applied").isEmpty();
        assertThat(feed.isReadyForLiveDelivery()).as("the projection took live events").isFalse();
        assertThat(buffered).as("the feeding of the buffered event").failsWithin(Duration.ofSeconds(5))
                .withThrowableOfType(ExecutionException.class).havingCause().isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_stop_during_the_drain_of_a_go_live_of_a_registration_the_application_made_ends_it_before_the_next_buffered_event() throws Exception {
        // Given
        feed.register("counter", parkingOnTheFirstEvent(), Filter.all());
        feed.liveFeedReady();
        Future<?> first = feedAndAwaitBuffered("first");
        Future<?> second = feedAndAwaitBuffered("second");
        Future<?> goingLive = executor.submit(() -> feed.goLive("counter"));
        assertThat(firstFoldEntered.await(5, SECONDS)).as("the drain delivered the first buffered event").isTrue();

        // When
        feed.stopCatchUp();
        releaseFirstFold.countDown();

        // Then
        assertThat(goingLive).as("the go-live").succeedsWithin(Duration.ofSeconds(5));
        assertThat(first).as("the feeding of the first event").succeedsWithin(Duration.ofSeconds(5));
        assertThat(second).as("the feeding of the second event").failsWithin(Duration.ofSeconds(5))
                .withThrowableOfType(ExecutionException.class).havingCause().isInstanceOf(IllegalStateException.class);
        assertThat(applied).as("events the view applied").containsExactly("first");
        assertThat(feed.isReadyForLiveDelivery()).as("the projection took live events").isFalse();
    }

    @Test
    void a_go_live_after_a_stop_ended_the_previous_one_takes_the_projection_live() throws Exception {
        // Given
        feed.register("counter", parkingOnTheFirstEvent(), Filter.all());
        feed.liveFeedReady();
        feedAndAwaitBuffered("first");
        feedAndAwaitBuffered("second");
        Future<?> goingLive = executor.submit(() -> feed.goLive("counter"));
        assertThat(firstFoldEntered.await(5, SECONDS)).as("the drain delivered the first buffered event").isTrue();
        feed.stopCatchUp();
        releaseFirstFold.countDown();
        assertThat(goingLive).as("the stopped go-live").succeedsWithin(Duration.ofSeconds(5));

        // When
        feed.goLive("counter");

        // Then
        assertThat(feed.isReadyForLiveDelivery()).as("the projection took live events").isTrue();
    }

    private MaterializedView<Counted> parkingOnTheFirstEvent() {
        return event -> {
            applied.add(event.eventId());
            if (firstFoldTaken.compareAndSet(false, true)) {
                firstFoldEntered.countDown();
                awaitReleased(releaseFirstFold);
            }
        };
    }

    // The feeding waits in the buffer until a drain applies the event, so a waiting thread means the event is buffered
    private Future<?> feedAndAwaitBuffered(String eventId) {
        AtomicReference<Thread> feeding = new AtomicReference<>();
        Future<?> future = executor.submit(() -> {
            feeding.set(Thread.currentThread());
            feed.acceptAndWait(new Counted(eventId));
        });
        await("the event " + eventId + " to wait in the buffer").atMost(5, SECONDS).until(() -> {
            Thread thread = feeding.get();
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
