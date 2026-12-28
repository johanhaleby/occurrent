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
import org.occurrent.subscription.api.blocking.Subscription;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.stream.IntStream;
import java.util.stream.Stream;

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

    @Nested
    @DisplayName("when a write returns while the accept override is still running for an earlier write")
    class When_a_write_returns_before_the_override_gets_it {

        private BlockingSubscriptionModel subscriptionModel;
        private InMemoryEventStore eventStore;
        private List<String> receivedEventIds;
        private CountDownLatch e1Received;
        private CountDownLatch e2Received;
        private CountDownLatch e3Received;
        private Subscription subscription;

        @BeforeEach
        void create() {
            subscriptionModel = new BlockingSubscriptionModel();
            eventStore = new InMemoryEventStore(subscriptionModel);
            receivedEventIds = new CopyOnWriteArrayList<>();
            e1Received = new CountDownLatch(1);
            e2Received = new CountDownLatch(1);
            e3Received = new CountDownLatch(1);
            subscription = subscriptionModel.subscribe("s", event -> {
                receivedEventIds.add(event.getId());
                switch (event.getId()) {
                    case "e1" -> e1Received.countDown();
                    case "e2" -> e2Received.countDown();
                    case "e3" -> e3Received.countDown();
                }
            });
            subscription.waitUntilStarted();
        }

        @AfterEach
        void shutdown() {
            subscriptionModel.release.countDown();
            subscriptionModel.shutdown();
        }

        @Test
        void a_subscription_paused_and_resumed_before_the_override_gets_the_write_still_gets_its_event() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            subscriptionModel.pauseSubscription("s");

            // When
            subscriptionModel.release.countDown();
            assertThat(subscriptionModel.e2Delegated.await(WAIT.toSeconds(), SECONDS)).as("the override delegates e2").isTrue();
            subscriptionModel.resumeSubscription("s");

            // Then
            assertThat(e2Received.await(WAIT.toSeconds(), SECONDS)).as("the subscription gets e2").isTrue();
        }

        @Test
        void a_subscription_cancelled_before_the_override_gets_the_write_does_not_get_its_event() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            subscriptionModel.cancelSubscription("s");

            // When
            subscriptionModel.release.countDown();
            assertThat(subscriptionModel.e2Delegated.await(WAIT.toSeconds(), SECONDS)).as("the override delegates e2").isTrue();

            // Then
            assertThat(receivedEventIds).doesNotContain("e2");
        }

        @Test
        void a_subscription_stopped_and_restarted_before_the_override_gets_the_write_still_gets_its_event() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            subscriptionModel.stop();
            subscriptionModel.start(true);

            // When
            subscriptionModel.release.countDown();

            // Then
            assertThat(e2Received.await(WAIT.toSeconds(), SECONDS)).as("the subscription gets e2").isTrue();
        }

        @Test
        void a_subscription_stopped_and_started_without_resuming_gets_the_held_event_only_once_it_is_resumed() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            awaitE1Received();
            subscriptionModel.stop();
            subscriptionModel.start(false);

            // When
            releaseAndAwaitThatTheOverrideDelegatesE2();

            // Then
            assertThat(receivedEventIds).containsExactly("e1");

            subscriptionModel.resumeSubscription("s");
            writeE3AndAwaitIt();
            assertThat(receivedEventIds).containsExactly("e1", "e2", "e3");
        }

        @Test
        void a_subscription_paused_when_the_override_gets_the_write_gets_the_held_event_only_once_it_is_resumed() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            awaitE1Received();
            subscriptionModel.pauseSubscription("s");

            // When
            releaseAndAwaitThatTheOverrideDelegatesE2();

            // Then
            assertThat(receivedEventIds).containsExactly("e1");

            subscriptionModel.resumeSubscription("s");
            writeE3AndAwaitIt();
            assertThat(receivedEventIds).containsExactly("e1", "e2", "e3");
        }

        @Test
        void a_subscription_of_a_stopped_model_gets_the_held_event_when_the_model_is_started_with_its_subscriptions() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            awaitE1Received();
            subscriptionModel.stop();
            releaseAndAwaitThatTheOverrideDelegatesE2();
            assertThat(receivedEventIds).containsExactly("e1");

            // When
            subscriptionModel.start(true);

            // Then
            assertThat(e2Received.await(WAIT.toSeconds(), SECONDS)).as("the subscription gets e2").isTrue();
            writeE3AndAwaitIt();
            assertThat(receivedEventIds).containsExactly("e1", "e2", "e3");
        }

        @Test
        void a_held_event_is_dropped_with_its_cancelled_subscription_and_not_given_to_a_new_one_of_the_same_id() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            awaitE1Received();
            subscriptionModel.pauseSubscription("s");
            releaseAndAwaitThatTheOverrideDelegatesE2();

            // When
            subscriptionModel.cancelSubscription("s");
            List<String> newSubscriptionEventIds = new CopyOnWriteArrayList<>();
            CountDownLatch newSubscriptionGotE3 = new CountDownLatch(1);
            subscriptionModel.subscribe("s", event -> {
                newSubscriptionEventIds.add(event.getId());
                if (event.getId().equals("e3")) {
                    newSubscriptionGotE3.countDown();
                }
            }).waitUntilStarted();
            eventStore.write("c", List.of(event("e3")));

            // Then
            assertThat(newSubscriptionGotE3.await(WAIT.toSeconds(), SECONDS)).as("the new subscription gets e3").isTrue();
            subscriptionModel.waitUntilAllEventsProcessed(WAIT);
            assertThat(newSubscriptionEventIds).containsExactly("e3");
            assertThat(receivedEventIds).containsExactly("e1");
        }

        @Test
        void a_write_commits_while_a_resume_is_still_handing_over_the_held_events() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            awaitE1Received();
            List<CloudEvent> moreHeldEvents = Stream.concat(
                    IntStream.range(0, 99).mapToObj(i -> event("held-" + i)),
                    Stream.of(event("last-held"))).toList();
            eventStore.write("c", moreHeldEvents);
            subscriptionModel.pauseSubscription("s");
            subscriptionModel.release.countDown();
            assertThat(subscriptionModel.lastHeldDelegated.await(WAIT.toSeconds(), SECONDS)).as("the override delegates every held event").isTrue();

            Field lockField = InMemorySubscription.class.getDeclaredField("lock");
            lockField.setAccessible(true);
            Object subscriptionLock = lockField.get(subscription);
            CountDownLatch lockHeld = new CountDownLatch(1);
            CountDownLatch releaseLock = new CountDownLatch(1);
            Thread lockHolder = new Thread(() -> {
                synchronized (subscriptionLock) {
                    lockHeld.countDown();
                    await(releaseLock);
                }
            }, "lock-holder");
            FutureTask<Object> resume = new FutureTask<>(() -> subscriptionModel.resumeSubscription("s"));
            Thread resumer = new Thread(resume, "resumer");
            FutureTask<Object> write = new FutureTask<>(() -> eventStore.write("d", List.of(event("e3"))));
            Thread writer = new Thread(write, "writer-during-resume");

            try {
                lockHolder.start();
                assertThat(lockHeld.await(WAIT.toSeconds(), SECONDS)).as("the subscription's lock is held").isTrue();
                resumer.start();
                long deadline = System.nanoTime() + WAIT.toNanos();
                while (resumer.getState() != Thread.State.BLOCKED && !resume.isDone() && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                assertThat(resumer.getState() == Thread.State.BLOCKED || resume.isDone()).as("the resume reaches its hand-over").isTrue();

                // When
                writer.start();

                // Then
                // write() can block on the held lock after committing, so wait for the override, called after the commit
                assertThat(subscriptionModel.e3Entered.await(WAIT.toSeconds(), SECONDS)).as("the write commits during the hand-over").isTrue();
            } finally {
                releaseLock.countDown();
                lockHolder.join(WAIT.toMillis());
                resumer.join(WAIT.toMillis());
                writer.join(WAIT.toMillis());
            }
            resume.get(WAIT.toSeconds(), SECONDS);
            write.get(WAIT.toSeconds(), SECONDS);
        }

        @Test
        void held_events_reach_a_resumed_subscription_in_commit_order_before_an_event_written_after_the_resume() throws Exception {
            // Given
            writeE2WhileTheOverrideBlocksOnE1();
            awaitE1Received();
            eventStore.write("c", List.of(event("e2b")));
            eventStore.write("d", List.of(event("last-held")));
            subscriptionModel.pauseSubscription("s");
            subscriptionModel.release.countDown();
            assertThat(subscriptionModel.lastHeldDelegated.await(WAIT.toSeconds(), SECONDS)).as("the override delegates every held event").isTrue();
            assertThat(receivedEventIds).containsExactly("e1");

            // When
            subscriptionModel.resumeSubscription("s");
            writeE3AndAwaitIt();

            // Then
            assertThat(receivedEventIds).containsExactly("e1", "e2", "e2b", "last-held", "e3");
        }

        // e1 is delegated before the override blocks, so it reaches a subscription that is still running
        private void awaitE1Received() throws InterruptedException {
            assertThat(e1Received.await(WAIT.toSeconds(), SECONDS)).as("the subscription gets e1").isTrue();
        }

        private void releaseAndAwaitThatTheOverrideDelegatesE2() throws InterruptedException {
            subscriptionModel.release.countDown();
            assertThat(subscriptionModel.e2Delegated.await(WAIT.toSeconds(), SECONDS)).as("the override delegates e2").isTrue();
            subscriptionModel.waitUntilAllEventsProcessed(WAIT);
        }

        private void writeE3AndAwaitIt() throws InterruptedException {
            eventStore.write("c", List.of(event("e3")));
            assertThat(e3Received.await(WAIT.toSeconds(), SECONDS)).as("the subscription gets e3").isTrue();
        }

        private void writeE2WhileTheOverrideBlocksOnE1() throws InterruptedException {
            new Thread(() -> eventStore.write("a", List.of(event("e1"))), "first-writer").start();
            assertThat(subscriptionModel.blocking.await(WAIT.toSeconds(), SECONDS)).as("the override blocks on e1").isTrue();
            // Returns before the override gets e2, since the first writer's thread calls the override for it
            eventStore.write("b", List.of(event("e2")));
        }
    }

    @Nested
    @DisplayName("when an accept override calls super.accept from another thread")
    class When_the_override_delegates_from_another_thread {

        private OtherThreadSubscriptionModel subscriptionModel;
        private InMemoryEventStore eventStore;
        private List<String> receivedEventIds;

        @BeforeEach
        void create() {
            subscriptionModel = new OtherThreadSubscriptionModel();
            eventStore = new InMemoryEventStore(subscriptionModel);
            receivedEventIds = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe("s", event -> receivedEventIds.add(event.getId())).waitUntilStarted();
        }

        @AfterEach
        void shutdown() {
            subscriptionModel.shutdown();
        }

        @Test
        void a_subscription_paused_before_that_call_does_not_get_the_events() {
            // When
            eventStore.write("a", List.of(event("e1")));
            subscriptionModel.waitUntilAllEventsProcessed(WAIT);

            // Then
            assertThat(receivedEventIds).isEmpty();
        }
    }

    @Nested
    @DisplayName("when an accept override writes to another store that calls the same model through model::accept")
    class When_the_override_writes_to_another_store {

        private CrossStoreSubscriptionModel subscriptionModel;
        private InMemoryEventStore eventStore;
        private List<String> receivedEventIds;

        @BeforeEach
        void create() {
            subscriptionModel = new CrossStoreSubscriptionModel();
            eventStore = new InMemoryEventStore(subscriptionModel);
            subscriptionModel.otherStore = new InMemoryEventStore(subscriptionModel::accept);
            receivedEventIds = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe("s", event -> receivedEventIds.add(event.getId())).waitUntilStarted();
        }

        @AfterEach
        void shutdown() {
            subscriptionModel.shutdown();
        }

        @Test
        void a_subscription_resumed_before_that_write_gets_its_event() {
            // Given
            subscriptionModel.pauseSubscription("s");
            subscriptionModel.beforeTheOtherWrite = () -> subscriptionModel.resumeSubscription("s");

            // When
            eventStore.write("a", List.of(event("e1")));
            subscriptionModel.waitUntilAllEventsProcessed(WAIT);

            // Then
            assertThat(receivedEventIds).contains("e2");
        }

        @Test
        void a_subscription_paused_before_that_write_does_not_get_its_event() {
            // Given
            subscriptionModel.beforeTheOtherWrite = () -> subscriptionModel.pauseSubscription("s");

            // When
            eventStore.write("a", List.of(event("e1")));
            subscriptionModel.waitUntilAllEventsProcessed(WAIT);

            // Then
            assertThat(receivedEventIds).doesNotContain("e2");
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

    // Blocks, once it has delegated e1, until the test releases it.
    // Counts down once it has delegated e2 or last-held, and on entry for e3.
    private static final class BlockingSubscriptionModel extends InMemorySubscriptionModel {
        private final CountDownLatch blocking = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch e2Delegated = new CountDownLatch(1);
        private final CountDownLatch lastHeldDelegated = new CountDownLatch(1);
        private final CountDownLatch e3Entered = new CountDownLatch(1);

        @Override
        public void accept(List<CloudEvent> cloudEvents) {
            if (contains(cloudEvents, "e3")) {
                e3Entered.countDown();
            }
            super.accept(cloudEvents);
            if (contains(cloudEvents, "e1")) {
                blocking.countDown();
                await(release);
            } else if (contains(cloudEvents, "e2")) {
                e2Delegated.countDown();
            } else if (contains(cloudEvents, "last-held")) {
                lastHeldDelegated.countDown();
            }
        }
    }

    // Pauses subscription s, then delegates e1 from another thread and waits for that call to return
    private static final class OtherThreadSubscriptionModel extends InMemorySubscriptionModel {

        @Override
        public void accept(List<CloudEvent> cloudEvents) {
            if (!contains(cloudEvents, "e1")) {
                super.accept(cloudEvents);
                return;
            }
            pauseSubscription("s");
            CountDownLatch delegated = new CountDownLatch(1);
            new Thread(() -> {
                super.accept(cloudEvents);
                delegated.countDown();
            }, "delegating").start();
            await(delegated);
        }
    }

    // On e1, runs beforeTheOtherWrite, writes e2 to the other store and then delegates e1
    private static final class CrossStoreSubscriptionModel extends InMemorySubscriptionModel {
        private volatile InMemoryEventStore otherStore;
        private volatile Runnable beforeTheOtherWrite = () -> {
        };

        @Override
        public void accept(List<CloudEvent> cloudEvents) {
            if (contains(cloudEvents, "e1")) {
                beforeTheOtherWrite.run();
                otherStore.write("b", List.of(event("e2")));
            }
            super.accept(cloudEvents);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(WAIT_GUARD_SECONDS, SECONDS)) {
                throw new IllegalStateException("Not counted down within " + WAIT_GUARD_SECONDS + " seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
