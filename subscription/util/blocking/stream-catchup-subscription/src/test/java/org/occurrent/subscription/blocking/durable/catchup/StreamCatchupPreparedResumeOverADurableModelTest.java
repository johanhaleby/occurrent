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
import org.occurrent.subscription.api.blocking.PreparedResumeSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModelConfig;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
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
    private static final Checkpoint STORED_BY_ANOTHER_NODE = new StringBasedCheckpoint("stored-by-another-node");
    private static final long THIS_NODES_VERSION = 2;
    private static final long BOUND_SECONDS = 25;
    private static final String X = "x";
    private static final String D = "d";
    // Replays from position 1 of the three events, then goes on live at token-1
    private static final Checkpoint X_REPLAYS_FROM_POSITION_ONE = new StringBasedCheckpoint(CatchupCheckpoints.format(1, 1, 3, new StringBasedCheckpoint("token-1")));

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
        storage.readMayAnswer.countDown();
        threads.shutdownNow();
        if (catchup != null) {
            catchup.shutdown();
        }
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

    @Nested
    @DisplayNameGeneration(ReplaceUnderscores.class)
    class A_resume_a_start_owes_a_subscription_made_directly_on_the_durable_model {

        @Test
        void a_replacement_of_d_subscribed_paused_after_the_turn_stays_paused() throws Exception {
            // Given x, made through the catch-up, whose resume replays from its stored position, and d, made directly on
            // a durable model that cancels d and subscribes it again paused when the start's resume owed after its turn
            // is about to resume d as prepared
            AtomicInteger replacements = new AtomicInteger();
            DurableSubscriptionModel durable = new DurableSubscriptionModel(wrapped, storage, new DurableSubscriptionModelConfig(everyEvent()), id -> OptionalLong.of(THIS_NODES_VERSION)) {
                @Override
                public Optional<Subscription> resumeAsPrepared(String subscriptionId, PreparedResumeSubscriptions.PreparedResume prepared) {
                    if (D.equals(subscriptionId) && onAStartResumeThread() && replacements.get() == 0) {
                        cancelSubscription(D);
                        subscribePaused(D, null, StartAt.now(), event -> {
                        });
                        replacements.incrementAndGet();
                    }
                    return super.resumeAsPrepared(subscriptionId, prepared);
                }
            };
            catchup = new StreamCatchupSubscriptionModel(durable, eventStoreWithThreeEvents(), new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
            StreamCatchupSubscriptionModel model = catchup;
            model.subscribe(X, null, StartAt.now(), event -> {
            });
            durable.subscribe(D, null, StartAt.now(), event -> {
            });
            model.stop();
            storage.save(X, X_REPLAYS_FROM_POSITION_ONE);
            // And a start whose read of d is held past its turn, so it owes d the resume
            storage.holdTheNextReadOf.set(D);
            Future<?> start = threads.submit(() -> model.start(true));
            assertThat(storage.readHeld.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the start read the storage for d").isTrue();
            await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(theResumeOwedFor(model, D)).as("whether the start owes d the resume it left until after its turn").isTrue());

            // When the read of d answers, and the start runs the resume it owes d, which returns the start
            storage.readMayAnswer.countDown();
            Throwable thrown = outcomeOf(start);

            // Then the replacement of d stays as its subscribe left it
            assertAll(
                    () -> assertThat(thrown).as("thrown by the start").isNull(),
                    () -> assertThat(replacements).as("replacements of d made before the owed resume of d").hasValue(1),
                    () -> assertThat(durable.isPaused(D)).as("whether the replacement of d, subscribed paused after the turn, is paused").isTrue()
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

    private static InMemoryEventStore eventStoreWithThreeEvents() {
        InMemoryEventStore eventStore = new InMemoryEventStore();
        for (int i = 0; i < 3; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("type").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
        }
        return eventStore;
    }

    private static boolean theResumeOwedFor(StreamCatchupSubscriptionModel model, String subscriptionId) throws Exception {
        Field owedResumes = AbstractCatchupSubscriptionModel.class.getDeclaredField("owedResumes");
        owedResumes.setAccessible(true);
        synchronized (owedResumes.get(model)) {
            return ((Map<?, ?>) owedResumes.get(model)).containsKey(subscriptionId);
        }
    }

    // Whether the calling thread runs a resume a start owes after its turn
    private static boolean onAStartResumeThread() {
        return Thread.currentThread().getName().startsWith("occurrent-catchup-start-resume");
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
        final AtomicReference<@Nullable String> holdTheNextReadOf = new AtomicReference<>();
        final CountDownLatch readHeld = new CountDownLatch(1);
        final CountDownLatch readMayAnswer = new CountDownLatch(1);

        // Held past the time a start waits for a read before it ends its turn
        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (holdTheNextReadOf.compareAndSet(subscriptionId, null)) {
                readHeld.countDown();
                try {
                    readMayAnswer.await(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(subscriptionId);
        }

        @Override
        public Optional<Checkpoint> storeWriteVersion(String subscriptionId, long writeVersion) {
            storeWriteVersionCalls.incrementAndGet();
            return super.storeWriteVersion(subscriptionId, writeVersion);
        }
    }

    // A wrapped model that can be paused and resumed at a position, restarts at any checkpoint, delivers when the test says,
    // and returns from a pause at once, as a model does that stops waiting for a handler that is still running
    private static final class PausableRepositionableModel implements CheckpointAwareSubscriptionModel, RepositionableSubscriptions, IntrospectableSubscriptions {
        private final Map<String, Consumer<CloudEvent>> actions = new ConcurrentHashMap<>();
        private final Set<String> paused = ConcurrentHashMap.newKeySet();
        final List<Checkpoint> resumedAt = new CopyOnWriteArrayList<>();
        final AtomicInteger plainResumes = new AtomicInteger();

        void deliver(String subscriptionId, Checkpoint position) {
            CloudEvent cloudEvent = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("type").build();
            actions.get(subscriptionId).accept(new CheckpointAwareCloudEvent(cloudEvent, position));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            actions.put(subscriptionId, action);
            return subscription(subscriptionId);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            paused.add(subscriptionId);
            return subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            paused.remove(subscriptionId);
            plainResumes.incrementAndGet();
            return subscription(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            paused.remove(subscriptionId);
            resumedAt.add(((StartAt.StartAtCheckpoint) startAt).checkpoint);
            return subscription(subscriptionId);
        }

        @Override
        public Set<String> subscriptionIds() {
            return Set.copyOf(actions.keySet());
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
            paused.remove(subscriptionId);
        }

        // A paused subscription is not running, as a MongoDB model reports it
        @Override
        public boolean isRunning(String subscriptionId) {
            return actions.containsKey(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public boolean isRunning() {
            return true;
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
            if (resumeSubscriptionsAutomatically) {
                paused.clear();
            }
        }

        @Override
        public void stop() {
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
