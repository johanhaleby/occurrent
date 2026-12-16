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

package org.occurrent.subscription.blocking.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel.LIFECYCLE_WAIT;

/**
 * A lifecycle call that waits for the handover lock of a subscription while a {@link CatchupListener} holds it, as the
 * listener of a replay that runs again from its origin does, gives up only once the listener has held it up for the
 * whole of {@code LIFECYCLE_WAIT} and not before. It waits that whole time, and then throws
 * {@link IllegalStateException}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupCallerCodeHoldsUpACallForTheWholeWaitTest {

    private static final String X = "x";
    private static final Duration BOUND = LIFECYCLE_WAIT.multipliedBy(3);

    private final CountDownLatch listenerHoldsTheHandoverLock = new CountDownLatch(1);
    private final CountDownLatch listenerMayReturn = new CountDownLatch(1);
    private final AtomicInteger catchupStarts = new AtomicInteger();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_over_a_live_model_that_loses_the_live_start_of_a_replay() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        HistoryLosingLiveModel live = new HistoryLosingLiveModel().withoutHistoryBack(new StringBasedCheckpoint("live-start-1"));
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void shut_down() throws Exception {
        listenerMayReturn.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_stop_from_another_thread_waits_for_a_catchup_listener_that_holds_the_handover_lock_for_the_whole_wait_and_throws_once_it_has_passed() throws Exception {
        // Given a history for x, and a listener for x that holds the handover lock of x until the test lets it return, once the replay of x runs again from its origin
        for (int i = 0; i < 3; i++) {
            eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        }
        model.listenForCatchup(X, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (catchupStarts.incrementAndGet() == 2) {
                    listenerHoldsTheHandoverLock.countDown();
                    awaitLatch(listenerMayReturn);
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
        });
        assertThat(listenerHoldsTheHandoverLock.await(20, TimeUnit.SECONDS)).as("whether the listener of x holds the handover lock of x").isTrue();

        // When a stop is made from another thread
        AtomicLong endedAt = new AtomicLong();
        long madeAt = System.nanoTime();
        CompletableFuture<Void> stop = CompletableFuture.runAsync(() -> {
            try {
                model.stop();
            } finally {
                endedAt.set(System.nanoTime());
            }
        }, daemonExecutor("stop-of-the-model"));

        // Then it waits for the whole wait, and throws once it has passed
        assertThat(stop).as("the stop held up by the listener").failsWithin(BOUND)
                .withThrowableOfType(ExecutionException.class)
                .havingCause().isInstanceOf(IllegalStateException.class)
                .withMessageStartingWith("Cannot change subscription " + X + ", because code the caller supplied, such as a CatchupListener, ran under its handover lock");
        assertThat(Duration.ofNanos(endedAt.get() - madeAt)).as("how long after it was made the stop ended, which is before the listener held it up for the whole wait if under " + LIFECYCLE_WAIT.toMillis() + " ms")
                .isGreaterThanOrEqualTo(LIFECYCLE_WAIT);
        assertThat(model.stopped).as("whether the model counts as stopped after the stop that gave up").isTrue();
        listenerMayReturn.countDown();
        await().atMost(BOUND).untilAsserted(() -> assertThat(model.hasParkedReplay(X)).as("whether the replay of x parked itself once the listener returned").isTrue());
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(60, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }
}
