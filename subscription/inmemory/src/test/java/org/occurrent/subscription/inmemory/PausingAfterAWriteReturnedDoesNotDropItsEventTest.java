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

package org.occurrent.subscription.inmemory;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.function.Consumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("PausingAfterAWriteReturnedDoesNotDropItsEvent")
@DisplayNameGeneration(ReplaceUnderscores.class)
class PausingAfterAWriteReturnedDoesNotDropItsEventTest {

    private static final Duration WAIT = Duration.ofSeconds(2);
    private static final long GATE_GUARD_SECONDS = 10;

    private InMemorySubscriptionModel subscriptionModel;
    private InMemoryEventStore eventStore;
    private List<String> received;
    private Gate gate;

    @BeforeEach
    void create() throws ReflectiveOperationException {
        subscriptionModel = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(subscriptionModel);
        received = new CopyOnWriteArrayList<>();
        subscriptionModel.subscribe("s", event -> received.add(event.getId())).waitUntilStarted();
        InMemorySubscription gateSubscription = (InMemorySubscription) subscriptionModel.subscribe("gate", __ -> {
        });
        gateSubscription.waitUntilStarted();
        gate = new Gate(gateSubscription);
    }

    @AfterEach
    void shutdown() {
        gate.open();
        subscriptionModel.shutdown();
    }

    @Nested
    @DisplayName("when the subscription is paused once a write that came in while an earlier commit was being admitted has returned")
    class When_paused_after_a_contended_write_returned {

        @Test
        void the_subscription_gets_the_event_of_a_stream_write() throws Exception {
            // When
            List<String> got = pauseOnceTheSecondWriteReturns(store -> store.write("b", WriteCondition.anyStreamVersion(), List.of(event("e2"))));

            // Then
            assertThat(got).containsExactly("e1", "e2");
        }

        @Test
        void the_subscription_gets_the_event_of_a_dcb_append() throws Exception {
            // When
            List<String> got = pauseOnceTheSecondWriteReturns(store -> store.append(List.of(event("e2"))));

            // Then
            assertThat(got).containsExactly("e1", "e2");
        }
    }

    private List<String> pauseOnceTheSecondWriteReturns(Consumer<InMemoryEventStore> secondWrite) throws Exception {
        gate.close();
        FutureTask<Void> first = new FutureTask<>(() -> eventStore.write("a", List.of(event("e1"))), null);
        Thread firstWriter = new Thread(first, "first-writer");
        firstWriter.start();
        assertThat(awaitReturnedOrBlocked(first, firstWriter)).as("the first commit's admission waits at the gate").isFalse();

        FutureTask<Void> second = new FutureTask<>(() -> secondWrite.accept(eventStore), null);
        Thread secondWriter = new Thread(second, "second-writer");
        secondWriter.start();
        boolean returnedWhileFirstParked = awaitReturnedOrBlocked(second, secondWriter);

        if (returnedWhileFirstParked) {
            // The write has returned, so pausing now must not take its event from the subscription
            second.get(WAIT.toSeconds(), SECONDS);
            subscriptionModel.pauseSubscription("s");
            gate.open();
        } else {
            // A store that makes the second write wait for its admission gets the gate opened first
            gate.open();
            second.get(WAIT.toSeconds(), SECONDS);
            subscriptionModel.pauseSubscription("s");
        }
        first.get(WAIT.toSeconds(), SECONDS);

        subscriptionModel.resumeSubscription("s");
        subscriptionModel.waitUntilAllEventsProcessed(WAIT);
        return List.copyOf(received);
    }

    // True once the write has returned, false once its thread blocks or waits instead
    private static boolean awaitReturnedOrBlocked(FutureTask<?> write, Thread writer) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (write.isDone()) {
                return true;
            }
            Thread.State state = writer.getState();
            if (state == Thread.State.BLOCKED || state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) {
                return false;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("The " + writer.getName() + " neither returned nor waited within " + WAIT);
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Test")
                .withTime(OffsetDateTime.of(2026, 1, 1, 0, 0, 0, 0, UTC))
                .withData("{}".getBytes(UTF_8))
                .build();
    }

    // Holds the lock of the gate subscription, so admitting a commit to it waits, standing in for the thread admitting a
    // commit being descheduled before the next commit is admitted. The model is a plain one, since the store calls a
    // subclass that overrides accept only after the write returns.
    private static final class Gate {
        private final Object gateLock;
        private final CountDownLatch closed = new CountDownLatch(1);
        private final CountDownLatch opened = new CountDownLatch(1);

        private Gate(InMemorySubscription gateSubscription) throws ReflectiveOperationException {
            Field lock = InMemorySubscription.class.getDeclaredField("lock");
            lock.setAccessible(true);
            this.gateLock = lock.get(gateSubscription);
        }

        private void close() throws InterruptedException {
            new Thread(() -> {
                synchronized (gateLock) {
                    closed.countDown();
                    try {
                        // Longer than any wait in the test, so the gate cannot open before the pause it waits for
                        if (!opened.await(GATE_GUARD_SECONDS, SECONDS)) {
                            throw new IllegalStateException("The gate was not opened within " + GATE_GUARD_SECONDS + " seconds");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }, "gate-holder").start();
            assertThat(closed.await(WAIT.toSeconds(), SECONDS)).as("the gate is closed").isTrue();
        }

        private void open() {
            opened.countDown();
        }
    }
}
