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
import org.occurrent.cloudevents.OccurrentExtensionGetter;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("OverriddenAcceptRunsOutsideTheCommitLock")
@DisplayNameGeneration(ReplaceUnderscores.class)
class OverriddenAcceptRunsOutsideTheCommitLockTest {

    private static final Duration WAIT = Duration.ofSeconds(2);
    private static final long WAIT_GUARD_SECONDS = 10;

    @Nested
    @DisplayName("when an accept override waits for another thread's write to the same store")
    class When_the_override_waits_for_another_write {

        private WaitingSubscriptionModel subscriptionModel;
        private InMemoryEventStore eventStore;

        @BeforeEach
        void create() {
            subscriptionModel = new WaitingSubscriptionModel();
            eventStore = new InMemoryEventStore(subscriptionModel);
            subscriptionModel.subscribe("s", __ -> {
            }).waitUntilStarted();
        }

        @AfterEach
        void shutdown() {
            subscriptionModel.otherWriteReturned.countDown();
            subscriptionModel.shutdown();
        }

        @Test
        void the_other_write_returns() throws Exception {
            // Given
            new Thread(() -> eventStore.write("a", List.of(event("e1"))), "first-writer").start();
            assertThat(subscriptionModel.waiting.await(WAIT.toSeconds(), SECONDS)).as("the override waits for the other write").isTrue();

            // When
            FutureTask<Void> otherWrite = new FutureTask<>(() -> {
                eventStore.write("b", List.of(event("e2")));
                subscriptionModel.otherWriteReturned.countDown();
            }, null);
            new Thread(otherWrite, "other-writer").start();

            // Then
            assertThat(otherWrite).succeedsWithin(WAIT);
        }
    }

    @Nested
    @DisplayName("when an accept override writes to the same store before it calls super.accept")
    class When_the_override_writes_before_delegating {

        private WritingSubscriptionModel subscriptionModel;
        private InMemoryEventStore eventStore;
        private List<Long> receivedStreamVersions;

        @BeforeEach
        void create() {
            subscriptionModel = new WritingSubscriptionModel();
            eventStore = new InMemoryEventStore(subscriptionModel);
            subscriptionModel.store = eventStore;
            receivedStreamVersions = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe("s", event -> receivedStreamVersions.add(OccurrentExtensionGetter.getStreamVersion(event))).waitUntilStarted();
        }

        @AfterEach
        void shutdown() {
            subscriptionModel.shutdown();
        }

        @Test
        void the_subscription_gets_the_events_in_stream_version_order() {
            // When
            eventStore.write("a", List.of(event("e1")));
            subscriptionModel.waitUntilAllEventsProcessed(WAIT);

            // Then
            assertThat(receivedStreamVersions).containsExactly(1L, 2L);
        }
    }

    private static boolean contains(List<CloudEvent> cloudEvents, String eventId) {
        return cloudEvents.stream().anyMatch(event -> event.getId().equals(eventId));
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

    // Waits, once it has delegated e1, until another thread's write to the same store has returned
    private static final class WaitingSubscriptionModel extends InMemorySubscriptionModel {
        private final CountDownLatch waiting = new CountDownLatch(1);
        private final CountDownLatch otherWriteReturned = new CountDownLatch(1);

        @Override
        public void accept(List<CloudEvent> cloudEvents) {
            super.accept(cloudEvents);
            if (contains(cloudEvents, "e1")) {
                waiting.countDown();
                try {
                    // Longer than the test waits for the other write, so a stalled write is seen before this gives up
                    if (!otherWriteReturned.await(WAIT_GUARD_SECONDS, SECONDS)) {
                        throw new IllegalStateException("The other write did not return within " + WAIT_GUARD_SECONDS + " seconds");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    // Writes e2 to e1's stream before it delegates e1
    private static final class WritingSubscriptionModel extends InMemorySubscriptionModel {
        private volatile InMemoryEventStore store;

        @Override
        public void accept(List<CloudEvent> cloudEvents) {
            if (contains(cloudEvents, "e1")) {
                store.write("a", List.of(event("e2")));
            }
            super.accept(cloudEvents);
        }
    }
}
