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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.StartWithoutResumingSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModelConfig;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.fail;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.util.predicate.EveryN.everyEvent;

/**
 * A catch-up over a durable model resumes the durable model through {@code prepareResume} and {@code resumeAsPrepared}.
 * Like a plain resume of the durable model, the pair stores nothing for a subscription that runs, stores this node's
 * write version with the checkpoint it resumes at, and refuses the late save of a handler the pause stopped waiting for.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupPreparedResumeOverADurableModelTest {

    private static final String ID = "subscription";
    private static final Checkpoint EVENT_BEFORE_THE_PAUSE = new StringBasedCheckpoint("event-before-the-pause");
    private static final Checkpoint EVENT_OF_THE_RUNNING_HANDLER = new StringBasedCheckpoint("event-of-the-running-handler");
    private static final Checkpoint EVENT_AFTER_START = new StringBasedCheckpoint("event-after-start");
    private static final Checkpoint STORED_BY_ANOTHER_NODE = new StringBasedCheckpoint("stored-by-another-node");
    private static final long THIS_NODES_VERSION = 2;

    private final CountingStorage storage = new CountingStorage();
    private final PausableRepositionableModel wrapped = new PausableRepositionableModel();
    private final CountDownLatch handlerStarted = new CountDownLatch(1);
    private final CountDownLatch handlerMayReturn = new CountDownLatch(1);
    private final ExecutorService threads = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "prepared-resume-test");
        thread.setDaemon(true);
        return thread;
    });
    private final AtomicBoolean holdTheHandler = new AtomicBoolean();
    private @Nullable StreamCatchupSubscriptionModel catchup;

    @AfterEach
    void release_the_handler_and_shut_down() {
        handlerMayReturn.countDown();
        threads.shutdownNow();
        if (catchup != null) {
            catchup.shutdown();
        }
    }

    @Test
    void start_resumes_subscriptions_registered_below_the_catch_up_and_the_durable_model() {
        StreamCatchupSubscriptionModel model = catchupSubscribingAndDeliveringBeforeAPause(new DurableSubscriptionModelConfig(everyEvent()));
        List<Checkpoint> delivered = new CopyOnWriteArrayList<>();
        wrapped.subscribe("direct", null, StartAt.now(), event -> delivered.add(((CheckpointAwareCloudEvent) event).getCheckpoint()));

        model.stop();
        assertThat(wrapped.isPaused("direct")).isTrue();
        model.start(false);
        assertThat(wrapped.isPaused("direct")).isTrue();

        model.start(true);

        assertThat(wrapped.isRunning("direct")).as("whether the direct subscription restarted").isTrue();
        assertThat(wrapped.isRunning(ID)).as("whether the catch-up subscription restarted").isTrue();
        wrapped.deliver("direct", EVENT_AFTER_START);
        assertThat(delivered).containsExactly(EVENT_AFTER_START);
    }

    @Test
    void stop_and_start_keep_the_position_of_the_last_delivered_event_between_checkpoint_writes() {
        AtomicInteger handled = new AtomicInteger();
        StreamCatchupSubscriptionModel model = catchupSubscribingAndDeliveringBeforeAPause(new DurableSubscriptionModelConfig(event -> handled.incrementAndGet() == 1));
        wrapped.deliver(ID, EVENT_BEFORE_THE_PAUSE);
        wrapped.deliver(ID, EVENT_OF_THE_RUNNING_HANDLER);
        assertThat(handled).hasValue(2);
        assertThat(storage.read(ID)).as("checkpoint stored after two events").isEqualTo(EVENT_BEFORE_THE_PAUSE);

        model.stop();
        model.start(true);

        assertThat(wrapped.isRunning(ID)).isTrue();
        assertThat(wrapped.positions.get(ID)).as("position the live subscription restarted from").isEqualTo(EVENT_OF_THE_RUNNING_HANDLER);
    }

    @Nested
    @DisplayNameGeneration(ReplaceUnderscores.class)
    class A_resume_of_a_running_subscription {

        @Test
        void is_refused_and_the_preparation_stores_no_write_version() throws Exception {
            // Given a running subscription with a checkpoint stored for it and a write version this node would store with it
            StreamCatchupSubscriptionModel model = catchupSubscribingAndDeliveringBeforeAPause(new DurableSubscriptionModelConfig(everyEvent()));
            wrapped.deliver(ID, EVENT_BEFORE_THE_PAUSE);
            assertThat(wrapped.isRunning(ID)).as("whether the subscription runs").isTrue();
            int storesBefore = storage.storeWriteVersionCalls.get();

            // When it is resumed through the catch-up
            Future<?> resume = threads.submit(() -> model.resumeSubscription(ID));
            Throwable thrown = outcomeOf(resume);

            // Then it is refused, and nothing was stored for the id by the preparation
            assertAll(
                    () -> assertThat(thrown).as("thrown by the resume").isInstanceOf(SubscriptionAlreadyRunningException.class),
                    () -> assertThat(storage.storeWriteVersionCalls.get() - storesBefore).as("calls of storeWriteVersion by the resume").isZero(),
                    () -> assertThat(storage.writeVersion(ID)).as("write version stored").isEqualTo(OptionalLong.of(THIS_NODES_VERSION)),
                    () -> assertThat(wrapped.plainResumes).as("plain resumes of the wrapped model").hasValue(0),
                    () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model was asked to resume at").isEmpty()
            );
        }
    }

    @Nested
    @DisplayNameGeneration(ReplaceUnderscores.class)
    class A_resume_of_a_paused_subscription {

        @Test
        void stores_this_nodes_write_version_with_a_checkpoint_another_node_stored_with_an_older_version() {
            // Given
            StreamCatchupSubscriptionModel model = catchupSubscribingAndDeliveringBeforeAPause(new DurableSubscriptionModelConfig(everyEvent()));
            model.pauseSubscription(ID);
            anotherNodeStoresWhilePaused(OptionalLong.of(1));

            // When
            model.resumeSubscription(ID);

            // Then
            assertAll(
                    () -> assertThat(storage.writeVersion(ID)).as("stored version").isEqualTo(OptionalLong.of(THIS_NODES_VERSION)),
                    () -> assertThat(storage.read(ID)).as("stored checkpoint").isEqualTo(STORED_BY_ANOTHER_NODE),
                    () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model was asked to resume at").containsExactly(STORED_BY_ANOTHER_NODE),
                    () -> assertThat(wrapped.isPaused(ID)).as("whether the subscription is paused").isFalse()
            );
        }

        @Test
        void stores_this_nodes_write_version_with_a_checkpoint_another_node_stored_with_no_version() {
            // Given
            StreamCatchupSubscriptionModel model = catchupSubscribingAndDeliveringBeforeAPause(new DurableSubscriptionModelConfig(everyEvent()));
            model.pauseSubscription(ID);
            anotherNodeStoresWhilePaused(OptionalLong.empty());
            assertThat(storage.writeVersion(ID)).as("version stored by the other node").isEmpty();

            // When
            model.resumeSubscription(ID);

            // Then
            assertAll(
                    () -> assertThat(storage.writeVersion(ID)).as("stored version").isEqualTo(OptionalLong.of(THIS_NODES_VERSION)),
                    () -> assertThat(storage.read(ID)).as("stored checkpoint").isEqualTo(STORED_BY_ANOTHER_NODE),
                    () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model was asked to resume at").containsExactly(STORED_BY_ANOTHER_NODE)
            );
        }

        @Test
        void does_not_let_the_handler_the_pause_stopped_waiting_for_store_its_checkpoint_over_the_one_resumed_at() throws Exception {
            // Given a handler still running when the subscription is paused, since the wrapped model stops waiting for it
            StreamCatchupSubscriptionModel model = catchupSubscribingAndDeliveringBeforeAPause(new DurableSubscriptionModelConfig(everyEvent()).neverSaveQuietPosition());
            wrapped.deliver(ID, EVENT_BEFORE_THE_PAUSE);
            holdTheHandler.set(true);
            CompletableFuture<Void> handler = CompletableFuture.runAsync(() -> wrapped.deliver(ID, EVENT_OF_THE_RUNNING_HANDLER), threads);
            assertThat(handlerStarted.await(10, TimeUnit.SECONDS)).as("whether the handler started").isTrue();
            model.pauseSubscription(ID);
            anotherNodeStoresWhilePaused(OptionalLong.empty());
            model.resumeSubscription(ID);

            // When the handler returns after the resume
            handlerMayReturn.countDown();
            handler.get(10, TimeUnit.SECONDS);

            // Then the checkpoint of its event is not stored over the checkpoint the resume went to
            assertAll(
                    () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model was asked to resume at").containsExactly(STORED_BY_ANOTHER_NODE),
                    () -> assertThat(storage.read(ID)).as("checkpoint stored after the handler returned").isEqualTo(STORED_BY_ANOTHER_NODE)
            );
        }
    }

    private StreamCatchupSubscriptionModel catchupSubscribingAndDeliveringBeforeAPause(DurableSubscriptionModelConfig config) {
        DurableSubscriptionModel durable = new DurableSubscriptionModel(wrapped, storage, config, id -> OptionalLong.of(THIS_NODES_VERSION));
        catchup = new StreamCatchupSubscriptionModel(durable, new InMemoryEventStore(), new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        StreamCatchupSubscriptionModel model = catchup;
        Subscription subscription = model.subscribe(ID, null, StartAt.now(), event -> {
            if (holdTheHandler.get()) {
                handlerStarted.countDown();
                awaitQuietly(handlerMayReturn);
            }
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).as("whether the subscription started").isTrue();
        return model;
    }

    // Stored behind the model's back, as another node does while the subscription is paused, with the version it holds or none
    private void anotherNodeStoresWhilePaused(OptionalLong version) {
        storage.delete(ID);
        if (version.isPresent()) {
            storage.save(ID, STORED_BY_ANOTHER_NODE, CheckpointWriteCondition.notOlderThan(version.getAsLong()));
        } else {
            storage.save(ID, STORED_BY_ANOTHER_NODE);
        }
    }

    // What the call threw, or null when it returned. A call still running after the bound fails the test
    private static @Nullable Throwable outcomeOf(Future<?> call) throws InterruptedException {
        try {
            call.get(15, TimeUnit.SECONDS);
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        } catch (TimeoutException e) {
            call.cancel(true);
            return fail("The call did not return within 15 seconds");
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class CountingStorage extends InMemoryCheckpointStorage {
        final AtomicInteger storeWriteVersionCalls = new AtomicInteger();

        @Override
        public Optional<Checkpoint> storeWriteVersion(String subscriptionId, long writeVersion) {
            storeWriteVersionCalls.incrementAndGet();
            return super.storeWriteVersion(subscriptionId, writeVersion);
        }
    }

    // A wrapped model that can be paused and resumed at a position, restarts at any checkpoint, delivers when the test says,
    // and returns from a pause at once, as a model does that stops waiting for a handler that is still running
    private static final class PausableRepositionableModel implements CheckpointAwareSubscriptionModel, IntrospectableSubscriptions, RepositionableSubscriptions, StartWithoutResumingSubscriptions {
        private final Map<String, Consumer<CloudEvent>> actions = new ConcurrentHashMap<>();
        private final Map<String, Checkpoint> positions = new ConcurrentHashMap<>();
        private final Set<String> paused = ConcurrentHashMap.newKeySet();
        final List<Checkpoint> resumedAt = new CopyOnWriteArrayList<>();
        final AtomicInteger plainResumes = new AtomicInteger();
        private volatile boolean running = true;

        void deliver(String subscriptionId, Checkpoint position) {
            CloudEvent cloudEvent = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("type").build();
            actions.get(subscriptionId).accept(new CheckpointAwareCloudEvent(cloudEvent, position));
            positions.put(subscriptionId, position);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            actions.put(subscriptionId, action);
            return subscription(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            running = true;
            paused.remove(subscriptionId);
            plainResumes.incrementAndGet();
            return subscription(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            running = true;
            paused.remove(subscriptionId);
            Checkpoint position = ((StartAt.StartAtCheckpoint) startAt).checkpoint;
            positions.put(subscriptionId, position);
            resumedAt.add(position);
            return subscription(subscriptionId);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            paused.add(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            actions.remove(subscriptionId);
            positions.remove(subscriptionId);
            paused.remove(subscriptionId);
        }

        @Override
        public Set<String> subscriptionIds() {
            return Set.copyOf(actions.keySet());
        }

        // A paused subscription is not running, as a MongoDB model reports it
        @Override
        public boolean isRunning(String subscriptionId) {
            return running && actions.containsKey(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return null;
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            running = true;
            if (resumeSubscriptionsAutomatically) {
                paused.clear();
            }
        }

        @Override
        public void stop() {
            running = false;
            paused.addAll(actions.keySet());
        }

        @Override
        public void shutdown() {
        }

        private static Subscription subscription(String subscriptionId) {
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }
    }
}
