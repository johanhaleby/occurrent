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
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.GateOnlyStartSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A replay of x tells its {@link CatchupListener} that it starts before it counts as current, so a {@code stop()} made
 * while the listener runs lists no replay of x to park. The replay owes that stop's park all the same, so a {@code start(false)}
 * made before the replay parks must not run it, and only a {@code start(true)} or a resume of x does.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelStopWhileTheListenerRunsKeepsTheReplayParkedTest {

    private static final String X = "x";
    private static final Duration LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER = Duration.ofSeconds(2);

    private final CountDownLatch inTheListener = new CountDownLatch(1);
    private final CountDownLatch releaseTheListener = new CountDownLatch(1);
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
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
    void start_false_does_not_run_a_replay_when_a_stop_came_while_its_listener_ran() throws Exception {
        // Given a history for x, and a replay of x held in its listener
        List<CloudEvent> history = writeEvents(2);
        CompletableFuture<Void> subscribe = subscribeXWithTheListenerHolding();

        // When a stop on another thread returns while the listener is held, start(false) follows, and the listener returns
        assertThat(onAnotherThread("stop-of-the-model", model::stop)).as("the stop made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(onAnotherThread("start-false-of-the-model", () -> model.start(false))).as("the start(false) made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        releaseTheListener.countDown();
        assertThat(subscribe).as("the subscribe of x once its listener returned").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay of x parks and delivers nothing
        eventually(10, () -> assertThat(model.isPaused(X)).as("whether the replay of x parked after the listener returned").isTrue());
        assertThatXDeliversNothingFor(LONG_ENOUGH_FOR_A_REPLAY_TO_DELIVER);

        // And a resume of x delivers the whole history
        model.resumeSubscription(X);
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its own resume").containsExactlyElementsOf(idsOf(history)));
    }

    @Test
    void start_true_runs_a_replay_when_a_stop_came_while_its_listener_ran() throws Exception {
        // Given a history for x, and a replay of x held in its listener
        List<CloudEvent> history = writeEvents(2);
        CompletableFuture<Void> subscribe = subscribeXWithTheListenerHolding();

        // When a stop on another thread returns while the listener is held, start(true) follows, and the listener returns
        assertThat(onAnotherThread("stop-of-the-model", model::stop)).as("the stop made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(onAnotherThread("start-true-of-the-model", () -> model.start(true))).as("the start(true) made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        releaseTheListener.countDown();
        assertThat(subscribe).as("the subscribe of x once its listener returned").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay of x runs and delivers the whole history
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after start(true)").containsExactlyElementsOf(idsOf(history)));
        assertThat(model.isPaused(X)).as("whether the replay of x is parked after start(true)").isFalse();
    }

    private CompletableFuture<Void> subscribeXWithTheListenerHolding() throws InterruptedException {
        CompletableFuture<Void> subscribe = onAnotherThread("subscribe-of-x", () -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToX.add(event.getId())));
        assertThat(inTheListener.await(10, TimeUnit.SECONDS)).as("whether the listener of x was told that the replay starts and holds it").isTrue();
        return subscribe;
    }

    private void assertThatXDeliversNothingFor(Duration duration) {
        try {
            await().during(duration).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(idsDeliveredToX).as("the events x delivered though start(false) allows no replay of it to run").isEmpty();
                assertThat(model.isPaused(X)).as("whether the replay of x is parked").isTrue();
            });
        } catch (ConditionTimeoutException e) {
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private List<CloudEvent> writeEvents(int count) {
        List<CloudEvent> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            events.add(event);
        }
        return events;
    }

    private static List<String> idsOf(List<CloudEvent> events) {
        return events.stream().map(CloudEvent::getId).toList();
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static void eventually(long seconds, Runnable assertion) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).untilAsserted(assertion::run);
        } catch (ConditionTimeoutException e) {
            // Awaitility wraps the last failed assertion, which is the one to report
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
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
