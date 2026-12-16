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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel.LIFECYCLE_WAIT;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * The live delegate is a {@link CatchupThenPushSubscriptionModel}, which runs a replay of its own for a subscription it
 * gets, reports the subscription running throughout that replay, and records a pause asked for meanwhile, reporting it
 * paused and applying the pause at its handover unless a resume drops it first. A {@code start(true)} whose read of the
 * position stored for such a subscription misses its deadline finds it paused, and resumes it once the late read has
 * answered that nothing is stored, so the catch-up runs no replay of its own and nothing of the catch-up hands it over.
 * The live delegate is then asked to resume the subscription while its own replay still runs, which drops the pause, so
 * the subscription runs once that replay has handed over and gets each event written afterwards once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class CatchupStartWhileTheLiveDelegateReplaysAPausedSubscriptionTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 20;

    private final PushSubscriptionModel feed = new PushSubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(feed::accept);
    private final CatchupThenPushSubscriptionModel catchupThenPush = new CatchupThenPushSubscriptionModel(eventStore, feed, null);
    private final CheckpointAwareCatchupThenPush live = new CheckpointAwareCatchupThenPush(catchupThenPush);
    private final HeldReadCheckpointStorage storage = new HeldReadCheckpointStorage();
    private final List<String> deliveredToX = new CopyOnWriteArrayList<>();
    private final CountDownLatch startFoundXPaused = new CountDownLatch(1);
    private SubscriptionModel model;

    @AfterEach
    void release_and_shut_down() throws Exception {
        storage.releaseTheRead.countDown();
        CompletableFuture.runAsync(() -> {
            if (model != null) {
                model.shutdown();
            }
            catchupThenPush.shutdown();
            feed.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_whose_read_misses_its_deadline_drops_a_pause_the_live_delegate_holds_for_its_own_replay(String kind) throws Exception {
        // Given x subscribed with nothing stored for it, so the live delegate gets it and replays for it, and paused while that replay waits for the live feed
        createTheModel(kind);
        model.subscribe(X, StartAt.subscriptionModelDefault(), event -> deliveredToX.add(event.getId()));
        assertThat(catchupThenPush.isCatchingUp(X)).as("whether the live delegate replays for x").isTrue();
        model.pauseSubscription(X);
        assertThat(model.isPaused(X)).as("whether x is paused while the live delegate replays for it").isTrue();

        // When a start(true) is made whose read of what is stored for x answers only once the start has found x paused
        storage.holdTheNextReadOf(X);
        CompletableFuture<Thread> startingThread = new CompletableFuture<>();
        live.afterAnsweringPaused = id -> {
            if (X.equals(id) && Thread.currentThread() == startingThread.getNow(null)) {
                startFoundXPaused.countDown();
                storage.releaseTheRead.countDown();
            }
        };
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> {
            startingThread.complete(Thread.currentThread());
            model.start(true);
        }, daemonExecutor("start-of-the-model"));
        assertThat(start).as("the start(true)").succeedsWithin(LIFECYCLE_WAIT.toSeconds() + BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(storage.readHeld.getCount()).as("whether the start's read of what is stored for x was held").isZero();
        assertThat(startFoundXPaused.getCount()).as("whether the start found x paused").isZero();
        assertThat(catchupThenPush.isCatchingUp(X)).as("whether the live delegate still replays for x once the start has returned").isTrue();

        // Then x runs once the live delegate's replay has handed over, and gets what is written next once
        feed.liveFeedReady();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(catchupThenPush.isCatchingUp(X)).as("whether the live delegate still replays for x").isFalse());
        assertThat(model.isPaused(X)).as("whether x is paused after the start(true) and the live delegate's handover").isFalse();
        List<String> written = writeEvents(1);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToX).as("the events x got").containsSubsequence(written));
        assertThat(deliveredToX.stream().filter(written::contains)).as("the deliveries to x of the event written after the handover").hasSize(1);
    }

    private void createTheModel(String kind) {
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        model = kind.equals("stream") ? new StreamCatchupSubscriptionModel(live, eventStore, config) : new CatchupSubscriptionModel(live, eventStore, config);
    }

    private List<String> writeEvents(int count) {
        List<String> ids = new CopyOnWriteArrayList<>();
        for (int i = 0; i < count; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            ids.add(event.getId());
        }
        return ids;
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // Holds the first read of the id it is told to hold until released
    private static final class HeldReadCheckpointStorage extends InMemoryCheckpointStorage {
        private final AtomicBoolean holding = new AtomicBoolean();
        private volatile @Nullable String held;
        final CountDownLatch readHeld = new CountDownLatch(1);
        final CountDownLatch releaseTheRead = new CountDownLatch(1);

        void holdTheNextReadOf(String subscriptionId) {
            held = subscriptionId;
            holding.set(true);
        }

        @Override
        public Checkpoint read(String subscriptionId) {
            if (subscriptionId.equals(held) && holding.compareAndSet(true, false)) {
                readHeld.countDown();
                try {
                    releaseTheRead.await(LIFECYCLE_WAIT.toSeconds() + BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(subscriptionId);
        }
    }

    // CatchupThenPushSubscriptionModel as a live delegate the catch-up takes, with no global position
    // It runs a hook after each isPaused(id) that answers true
    private static final class CheckpointAwareCatchupThenPush implements CheckpointAwareSubscriptionModel, SubscriptionModelWrapper {
        private final CatchupThenPushSubscriptionModel delegate;
        volatile Consumer<String> afterAnsweringPaused = id -> {
        };

        CheckpointAwareCatchupThenPush(CatchupThenPushSubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return null;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribePaused(subscriptionId, filter, startAt, action);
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
            boolean paused = delegate.isPaused(subscriptionId);
            if (paused) {
                afterAnsweringPaused.accept(subscriptionId);
            }
            return paused;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }
}
