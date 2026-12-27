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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * An event held by the in-memory subscription at the bottom of a stream catch-up over a durable model, after the
 * catch-up has handed over. A class of its own, since the other tests over a durable model wrap a model that delivers
 * by hand or blocks, and these need a real in-memory subscription whose retries give up.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupHeldEventOverADurableModelTest {

    private static final String ID = "subscription";

    private final CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
    private final AtomicBoolean failing = new AtomicBoolean();
    private final RuntimeException handlerFailure = new RuntimeException("the handler failed");

    private InMemorySubscriptionModel inMemory;
    private RepositionableInMemoryModel live;
    private InMemoryEventStore eventStore;
    private PoisonableStorage storage;
    private StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void create_a_catch_up_over_a_durable_model_over_an_in_memory_model_whose_retries_give_up() {
        inMemory = new InMemorySubscriptionModel(RetryStrategy.retry().maxAttempts(2).backoff(Backoff.fixed(10)));
        live = new RepositionableInMemoryModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory);
        storage = new PoisonableStorage();
        catchup = new StreamCatchupSubscriptionModel(new DurableSubscriptionModel(live, storage), eventStore,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
    }

    @AfterEach
    void shutdown() {
        catchup.shutdown();
        inMemory.shutdown();
    }

    @Test
    void an_event_held_after_the_handover_is_recovered_through_the_catch_up_handle_without_reading_a_checkpoint() {
        // Given
        Subscription handle = subscribeAndHandOver();
        holdTheNextEvent("held");
        write("suffix");

        // When
        assertThat(InMemorySubscription.holdOf(handle)).as("the hold reached through the catch-up handle").isPresent();
        InMemorySubscription.Hold hold = InMemorySubscription.holdOf(handle).orElseThrow();
        assertThat(hold.cause()).isSameAs(handlerFailure);
        assertThat(hold.event().getId()).isEqualTo("held");
        storage.poisonReads();
        failing.set(false);

        // Then
        assertThat(hold.recover()).isEqualTo(InMemorySubscription.Recovery.ACCEPTED);
        await().untilAsserted(() -> assertThat(delivered).contains("suffix"));
        write("sentinel");
        await().untilAsserted(() -> assertThat(delivered).contains("sentinel"));
        assertThat(delivered).containsExactly("held", "suffix", "sentinel");
        assertThat(storage.callsWhilePoisoned).as("checkpoint reads made after the recovery").hasValue(0);
    }

    @Test
    void a_resume_that_would_replay_a_held_event_from_the_stored_position_is_refused_until_the_hold_is_recovered() {
        // Given
        Subscription handle = subscribeAndHandOver();
        holdTheNextEvent("held");
        write("suffix");
        catchup.pauseSubscription(ID);
        storeAPositionACatchUpStoredBeforeTheHeldEvent();
        failing.set(false);

        // When
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID));

        // Then
        assertThat(thrown).as("what the resume that would replay threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("from the position a catch-up stored for it");
        assertThat(InMemorySubscription.holdOf(handle).orElseThrow().recover()).isEqualTo(InMemorySubscription.Recovery.ACCEPTED);
        await().untilAsserted(() -> assertThat(delivered).contains("suffix"));
        catchup.resumeSubscription(ID);
        write("sentinel");
        await().untilAsserted(() -> assertThat(delivered).contains("sentinel"));
        assertThat(delivered).containsExactly("held", "suffix", "sentinel");
    }

    @Test
    void a_resume_replays_no_event_that_the_hold_delivered_after_the_resume_read_the_stored_position() {
        // Given
        Subscription handle = subscribeAndHandOver();
        holdTheNextEvent("held");
        write("suffix");
        catchup.pauseSubscription(ID);
        // A replay needs the live start to run, and replays through position 4, which is the suffix event
        storage.save(ID, new StringBasedCheckpoint(CatchupCheckpoints.format(2, 1, 4, new StringBasedCheckpoint("token-1"))));
        failing.set(false);
        AtomicReference<InMemorySubscription.@Nullable Recovery> recovery = new AtomicReference<>();
        storage.afterNextRead(() -> {
            recovery.set(InMemorySubscription.holdOf(handle).orElseThrow().recover());
            await().untilAsserted(() -> {
                assertThat(delivered).containsExactly("held", "suffix");
                assertThat(live.subscription().hasUnsettledWork()).as("whether the in-memory subscription keeps unsettled work").isFalse();
            });
        });

        // When
        // Waits for the handle, so the later event is written once the resume has started
        Throwable thrown = catchThrowable(() -> assertThat(catchup.resumeSubscription(ID).waitUntilStarted(Duration.ofSeconds(10)))
                .as("whether the resumed subscription started").isTrue());

        // Then
        assertThat(thrown).as("what the resume threw").isNull();
        assertThat(recovery).as("the recovery made after the resume read the stored position").hasValue(InMemorySubscription.Recovery.ACCEPTED);
        write("sentinel");
        await().untilAsserted(() -> assertThat(delivered).contains("sentinel"));
        assertThat(delivered).as("what reached the handler").containsExactly("held", "suffix", "sentinel");
    }

    @Test
    void a_start_that_would_replay_a_held_event_from_the_stored_position_throws_and_leaves_the_subscription_paused() {
        // Given
        // Subscribed first, since the helpers below read the hold of the latest subscription of the live model
        CopyOnWriteArrayList<String> deliveredToTheOther = new CopyOnWriteArrayList<>();
        Subscription other = catchup.subscribe("other", null, StartAt.now(), event -> deliveredToTheOther.add(event.getId()));
        assertThat(other.waitUntilStarted(Duration.ofSeconds(10))).as("whether the other subscription started").isTrue();
        Subscription handle = subscribeAndHandOver();
        holdTheNextEvent("held");
        write("suffix");
        catchup.stop();
        assertThat(catchup.isRunning("other")).as("whether the other subscription runs while the model is stopped").isFalse();
        storeAPositionACatchUpStoredBeforeTheHeldEvent();
        failing.set(false);

        // When
        Throwable thrown = catchThrowable(() -> catchup.start(true));

        // Then
        assertThat(thrown).as("what the start that would replay threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("from the position a catch-up stored for it");
        assertThat(catchup.isPaused(ID)).as("whether the refused subscription is still paused").isTrue();
        assertThat(catchup.isRunning("other")).as("whether the other subscription runs after the start that threw").isTrue();
        write("after-start");
        await().untilAsserted(() -> assertThat(deliveredToTheOther).contains("after-start"));
        assertThat(catchThrowable(() -> catchup.resumeSubscription(ID))).as("what the subscription's own resume threw")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("from the position a catch-up stored for it");
        assertThat(InMemorySubscription.holdOf(handle).orElseThrow().recover()).isEqualTo(InMemorySubscription.Recovery.ACCEPTED);
        await().untilAsserted(() -> assertThat(delivered).contains("suffix"));
        catchup.resumeSubscription(ID);
        write("sentinel");
        await().untilAsserted(() -> assertThat(delivered).contains("sentinel"));
        assertThat(delivered).containsExactly("held", "suffix", "sentinel");
        await().untilAsserted(() -> assertThat(deliveredToTheOther).contains("sentinel"));
        assertThat(deliveredToTheOther).containsOnlyOnce("after-start");
    }

    @Test
    void a_resume_at_a_position_of_a_subscription_holding_an_event_is_refused_before_any_checkpoint_access() {
        // Given
        subscribeAndHandOver();
        holdTheNextEvent("held");
        assertThat(catchup.capability(RepositionableSubscriptions.class)).as("whether the catch-up is repositionable").isPresent();
        catchup.pauseSubscription(ID);
        assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isTrue();
        storage.poisonEverything();

        // When
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()));

        // Then
        assertThat(thrown).as("what the resume at a position threw").isInstanceOf(IllegalStateException.class);
        assertThat(storage.callsWhilePoisoned).as("checkpoint storage calls made by the refused resume").hasValue(0);
    }

    @Test
    void a_resume_at_a_position_is_refused_while_a_worker_is_still_matching_an_event_for_the_subscription() throws InterruptedException {
        // Given
        Subscription handle = subscribeAndHandOver(StreamSubscriptionFilter.filter(Filter.type("type")));
        CountDownLatch matching = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> publisher = new AtomicReference<>();
        CloudEvent stalling = stallingInTheMatcher(event("stalled"), publisher, matching, release);
        publisher.set(new Thread(() -> inMemory.accept(List.of(stalling)), "publisher"));
        AtomicReference<@Nullable Throwable> thrown = new AtomicReference<>();
        Thread resumer = new Thread(() -> thrown.set(catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()))), "resumer");
        try {
            publisher.get().start();
            assertThat(matching.await(10, TimeUnit.SECONDS)).as("whether the worker reached the matcher").isTrue();
            catchup.pauseSubscription(ID);
            assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isTrue();
            assertThat(delivered).as("events delivered since the handover while the worker is matching").isEmpty();
            assertThat(InMemorySubscription.holdOf(handle)).as("the hold while the worker is matching").isEmpty();
            storage.poisonEverything();

            // When
            resumer.start();
            resumer.join(Duration.ofSeconds(10).toMillis());

            // Then
            assertThat(resumer.isAlive()).as("whether the resume at a position is still blocked").isFalse();
            assertThat(thrown.get()).as("what the resume at a position threw").isInstanceOf(IllegalStateException.class);
            assertThat(storage.callsWhilePoisoned).as("checkpoint storage calls made by the refused resume").hasValue(0);
        } finally {
            release.countDown();
            publisher.get().join(Duration.ofSeconds(10).toMillis());
            resumer.join(Duration.ofSeconds(10).toMillis());
        }
        assertThat(publisher.get().isAlive()).as("whether the publisher is still running").isFalse();
    }

    @Test
    void a_resume_at_a_position_is_refused_when_a_worker_starts_matching_before_the_resume_claims_the_paused_subscription() throws InterruptedException {
        // Given
        subscribeAndHandOver(StreamSubscriptionFilter.filter(Filter.type("type")));
        CountDownLatch reachedTheClaim = new CountDownLatch(1);
        CountDownLatch letTheResumeClaim = new CountDownLatch(1);
        CountDownLatch matching = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> publisher = new AtomicReference<>();
        CloudEvent stalling = stallingInTheMatcher(event("stalled"), publisher, matching, release);
        publisher.set(new Thread(() -> inMemory.accept(List.of(stalling)), "publisher"));
        AtomicReference<@Nullable Throwable> thrown = new AtomicReference<>();
        Thread resumer = new Thread(() -> thrown.set(catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()))), "resumer");
        catchup.runBetweenTheRepositionableCheckAndTheClaimOfAResume(() -> {
            if (Thread.currentThread() == resumer && reachedTheClaim.getCount() > 0) {
                reachedTheClaim.countDown();
                try {
                    letTheResumeClaim.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        try {
            resumer.start();
            assertThat(reachedTheClaim.await(10, TimeUnit.SECONDS)).as("whether the resume reached its claim").isTrue();
            publisher.get().start();
            assertThat(matching.await(10, TimeUnit.SECONDS)).as("whether the worker reached the matcher").isTrue();
            catchup.pauseSubscription(ID);
            assertThat(catchup.isPaused(ID)).as("whether the subscription is paused").isTrue();
            storage.poisonEverything();

            // When
            letTheResumeClaim.countDown();
            resumer.join(Duration.ofSeconds(10).toMillis());

            // Then
            assertThat(resumer.isAlive()).as("whether the resume at a position is still blocked").isFalse();
            assertThat(thrown.get()).as("what the resume at a position threw").isInstanceOf(IllegalStateException.class);
            assertThat(storage.callsWhilePoisoned).as("checkpoint storage calls made by the refused resume").hasValue(0);
        } finally {
            letTheResumeClaim.countDown();
            release.countDown();
            publisher.get().join(Duration.ofSeconds(10).toMillis());
            resumer.join(Duration.ofSeconds(10).toMillis());
        }
        assertThat(publisher.get().isAlive()).as("whether the publisher is still running").isFalse();
        assertThat(catchup.isPaused(ID)).as("whether the subscription is still paused after the publisher finished").isTrue();
        // The live delegate may still deliver the event it was offered before the pause returned, and nothing replayed
        // runs ahead of it
        assertThat(delivered).as("events delivered since the refused resume").isSubsetOf("stalled");
    }

    // Stalls the first attribute read on a thread other than the publisher, which is the filter's matcher on the subscription's own thread
    private static CloudEvent stallingInTheMatcher(CloudEvent event, AtomicReference<Thread> publisher, CountDownLatch matching, CountDownLatch release) {
        return (CloudEvent) Proxy.newProxyInstance(CloudEvent.class.getClassLoader(), new Class<?>[]{CloudEvent.class}, (proxy, method, args) -> {
            if (method.getName().equals("getAttribute") && Thread.currentThread() != publisher.get() && matching.getCount() > 0) {
                matching.countDown();
                release.await(30, TimeUnit.SECONDS);
            }
            return method.invoke(event, args);
        });
    }

    private Subscription subscribeAndHandOver() {
        return subscribeAndHandOver(null);
    }

    private Subscription subscribeAndHandOver(@Nullable SubscriptionFilter filter) {
        write("history");
        Subscription handle = catchup.subscribe(ID, filter, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
            if (failing.get()) {
                throw handlerFailure;
            }
            delivered.add(event.getId());
        });
        assertThat(handle.waitUntilStarted(Duration.ofSeconds(10))).as("whether the subscription started").isTrue();
        write("live");
        await().untilAsserted(() -> assertThat(delivered).containsExactly("history", "live"));
        delivered.clear();
        return handle;
    }

    // Waits on the in-memory subscription's own handle, so the hold is known to exist before anything asks the
    // catch-up's handle for it
    private void holdTheNextEvent(String eventId) {
        failing.set(true);
        write(eventId);
        await().untilAsserted(() -> assertThat(live.subscription().hold()).as("the hold of the in-memory subscription").isPresent());
    }

    // Global position 2 is the "live" event of the handover, so a replay from it reads everything written after it
    private void storeAPositionACatchUpStoredBeforeTheHeldEvent() {
        storage.save(ID, GlobalCheckpoint.of(2));
    }

    private void write(String eventId) {
        eventStore.write(eventId, List.of(event(eventId)));
    }

    private static CloudEvent event(String eventId) {
        return CloudEventBuilder.v1().withId(eventId).withSource(URI.create("urn:test")).withType("type").build();
    }

    private static final class PoisonedStorageException extends RuntimeException {
        PoisonedStorageException(String operation) {
            super("Poisoned checkpoint storage: " + operation);
        }
    }

    // Writes keep working after poisonReads, since the durable model stores the position of each event it delivers
    private static final class PoisonableStorage extends InMemoryCheckpointStorage {
        final AtomicInteger callsWhilePoisoned = new AtomicInteger();
        private volatile boolean readsPoisoned;
        private volatile boolean writesPoisoned;
        private final AtomicReference<@Nullable Runnable> afterNextRead = new AtomicReference<>();

        // Runs once, between the next read of the stored value and its return
        void afterNextRead(Runnable action) {
            afterNextRead.set(action);
        }

        void poisonReads() {
            readsPoisoned = true;
        }

        void poisonEverything() {
            readsPoisoned = true;
            writesPoisoned = true;
        }

        private void refuseIf(boolean poisoned, String operation) {
            if (poisoned) {
                callsWhilePoisoned.incrementAndGet();
                throw new PoisonedStorageException(operation);
            }
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            refuseIf(readsPoisoned, "read");
            Checkpoint read = super.read(subscriptionId);
            Runnable action = afterNextRead.getAndSet(null);
            if (action != null) {
                action.run();
            }
            return read;
        }

        @Override
        public boolean exists(String subscriptionId) {
            refuseIf(readsPoisoned, "exists");
            return super.exists(subscriptionId);
        }

        @Override
        public OptionalLong writeVersion(String subscriptionId) {
            refuseIf(readsPoisoned, "writeVersion");
            return super.writeVersion(subscriptionId);
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            refuseIf(writesPoisoned, "save");
            return super.save(subscriptionId, checkpoint, condition);
        }

        @Override
        public void delete(String subscriptionId) {
            refuseIf(writesPoisoned, "delete");
            super.delete(subscriptionId);
        }
    }

    // The in-memory model made usable under a durable model: every delivered event gets a checkpoint, any position
    // start becomes now, and it answers RepositionableSubscriptions so a resume at a position reaches it
    private static final class RepositionableInMemoryModel implements CheckpointAwareSubscriptionModel, RepositionableSubscriptions {
        private final InMemorySubscriptionModel delegate;
        private final AtomicInteger checkpoints = new AtomicInteger();
        private volatile @Nullable Subscription subscription;

        private RepositionableInMemoryModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        InMemorySubscription subscription() {
            return (InMemorySubscription) java.util.Objects.requireNonNull(subscription, "nothing subscribed yet");
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            Subscription made = delegate.subscribe(subscriptionId, filter, StartAt.now(),
                    event -> action.accept(new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint("token-" + checkpoints.incrementAndGet()))));
            subscription = made;
            return made;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }
    }
}
