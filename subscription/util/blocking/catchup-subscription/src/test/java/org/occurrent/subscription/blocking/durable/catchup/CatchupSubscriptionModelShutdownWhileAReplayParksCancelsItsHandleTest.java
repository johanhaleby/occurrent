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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.GateOnlyStartSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A replay a {@code stop()} missed while its {@link CatchupListener} ran parks in the child it runs on once the listener
 * returns. A {@code shutdown()} that runs wholly between that replay's check of shutting down and its park clears no
 * entry yet, so the park must see the shutdown itself and end the replay's handle, or {@code waitUntilStarted()} on it
 * blocks forever.
 */
@DisplayName("CatchupSubscriptionModelShutdownWhileAReplayParksCancelsItsHandle")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelShutdownWhileAReplayParksCancelsItsHandleTest {

    private static final String X = "x";

    private final CountDownLatch inTheListener = new CountDownLatch(1);
    private final CountDownLatch releaseTheListener = new CountDownLatch(1);
    private final AtomicInteger shutdownsBeforeThePark = new AtomicInteger();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_listener_for_x_holds_the_replay_of_x_as_it_starts() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(new DelegatingSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));

        model.listenForCatchup(X, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                inTheListener.countDown();
                awaitLatch(releaseTheListener);
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheListener.countDown();
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model"));
        try {
            shutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs is left on its daemon thread, the assertions of the test have already reported it
        }
    }

    @Test
    void a_shutdown_between_the_check_and_the_park_ends_the_handle_and_leaves_nothing_parked() throws Exception {
        // Given a history for x, a replay of x held in its listener, and a stop that returned without finding the replay
        writeEvents(2);
        AbstractCatchupSubscriptionModel streamChild = streamChildOf(model);
        CompletableFuture<Subscription> subscribe = subscribeXWithTheListenerHolding();
        assertThat(onAnotherThread("stop-of-the-model", model::stop)).as("the stop made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        streamChild.runBeforeThePark(() -> {
            if (shutdownsBeforeThePark.incrementAndGet() == 1) {
                model.shutdown();
            }
        });

        // When the listener returns, and a shutdown runs as the replay of x goes to park
        releaseTheListener.countDown();
        assertThat(subscribe).as("the subscribe of x once its listener returned").succeedsWithin(10, TimeUnit.SECONDS);
        Subscription subscription = subscribe.get();
        assertThat(shutdownsBeforeThePark).as("the shutdowns run as the replay of x went to park").hasValue(1);

        // Then the handle of x completes without starting and no replay of x stays parked. A shutdown ends every
        // subscription of the model for good, so no start or resume can follow to run the replay, and a handle left
        // pending would block waitUntilStarted() forever
        CompletableFuture<Void> waitedUntilStarted = onAnotherThread("wait-until-started-of-x", subscription::waitUntilStarted);
        assertAll(
                () -> assertThat(waitedUntilStarted).as("waitUntilStarted() on the handle of x after the shutdown").succeedsWithin(10, TimeUnit.SECONDS),
                () -> assertThat(streamChild.hasParkedReplay(X)).as("whether a replay of x is parked after the shutdown").isFalse()
        );
    }

    private CompletableFuture<Subscription> subscribeXWithTheListenerHolding() throws InterruptedException {
        CompletableFuture<Subscription> subscribe = supplyOnAnotherThread("subscribe-of-x", () -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
        }));
        assertThat(inTheListener.await(10, TimeUnit.SECONDS)).as("whether the listener of x was told that the replay starts and holds it").isTrue();
        return subscribe;
    }

    // The child that replays x, which a subscribe with no filter and no position routes to
    private static AbstractCatchupSubscriptionModel streamChildOf(CatchupSubscriptionModel model) throws Exception {
        Field child = CatchupSubscriptionModel.class.getDeclaredField("streamCatchupSubscriptionModel");
        child.setAccessible(true);
        return (AbstractCatchupSubscriptionModel) child.get(model);
    }

    private void writeEvents(int count) {
        for (int i = 0; i < count; i++) {
            eventStore.write(UUID.randomUUID().toString(), List.of(CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build()));
        }
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static <T> CompletableFuture<T> supplyOnAnotherThread(String name, Supplier<T> call) {
        return CompletableFuture.supplyAsync(call, daemonExecutor(name));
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

    // Wraps the in-memory model, which a catch-up model needs to ask for a global checkpoint
    private static final class DelegatingSubscriptionModel implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        private final InMemorySubscriptionModel delegate;

        private DelegatingSubscriptionModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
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
        public void startGateOnly() {
            GateOnlyStartSubscriptions.findIn(delegate).orElseThrow().startGateOnly();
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
