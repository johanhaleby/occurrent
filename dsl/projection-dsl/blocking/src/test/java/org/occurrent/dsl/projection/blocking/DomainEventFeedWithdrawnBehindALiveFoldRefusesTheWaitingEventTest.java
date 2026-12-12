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
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * An event that waits behind a live fold still open is answered when the registration is withdrawn, not once that fold
 * ends, so a fold that never returns holds no caller of a withdrawn registration.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedWithdrawnBehindALiveFoldRefusesTheWaitingEventTest {

    record Counted(String eventId) {
    }

    private final CloudEventConverter<Counted> converter = new JacksonCloudEventConverter.Builder<Counted>(new ObjectMapper(), URI.create("urn:occurrent:test"))
            .idMapper(Counted::eventId).build();
    private final DomainEventFeed<Counted> feed = new DomainEventFeed<>(new InMemoryEventStore(), converter, Counted::eventId);
    private final List<String> applied = new CopyOnWriteArrayList<>();
    private final CountDownLatch foldAEntered = new CountDownLatch(1);
    private final CountDownLatch releaseFoldA = new CountDownLatch(1);
    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "feeds");
        thread.setDaemon(true);
        return thread;
    });

    @AfterEach
    void stopTheThreads() {
        releaseFoldA.countDown();
        executor.shutdownNow();
    }

    @Test
    void a_withdrawal_with_a_live_fold_open_refuses_the_event_waiting_behind_it_before_that_fold_ends() throws Exception {
        // Given
        Object key = new Object();
        CatchUpWanted.registerAs(key, () -> feed.register("counter", parkingOnA(), Filter.all()));
        feed.liveFeedReady();
        feed.catchUp("counter");
        assertThat(feed.isReadyForLiveDelivery()).as("the projection took live events").isTrue();
        Future<?> a = executor.submit(() -> feed.acceptAndWait(new Counted("A")));
        assertThat(foldAEntered.await(5, SECONDS)).as("the live fold of A started").isTrue();
        submitAndAwaitWaiting(() -> feed.catchUp("counter"), "the catch-up to wait for A");
        Future<?> b = submitAndAwaitWaiting(() -> feed.acceptAndWait(new Counted("B")), "B to wait behind A");

        // When
        CatchUpWanted.withdraw(key);
        Throwable endOfB = catchThrowable(() -> b.get(5, SECONDS));

        // Then
        assertThat(endOfB).as("how the feeding of B ended within 5 seconds, with the fold of A still open")
                .isInstanceOf(ExecutionException.class).cause().isInstanceOf(IllegalStateException.class);
        releaseFoldA.countDown();
        assertThat(a).as("the feeding of A").succeedsWithin(Duration.ofSeconds(5));
        assertThat(applied).as("events the view applied").containsExactly("A");
    }

    private MaterializedView<Counted> parkingOnA() {
        return event -> {
            applied.add(event.eventId());
            if (event.eventId().equals("A")) {
                foldAEntered.countDown();
                awaitReleased(releaseFoldA);
            }
        };
    }

    // The call waits for the fold of A, so a waiting thread means it has reached the feed and is held there
    private Future<?> submitAndAwaitWaiting(Runnable call, String what) {
        AtomicReference<Thread> calling = new AtomicReference<>();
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
