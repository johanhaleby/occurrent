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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code stop()} made while the {@link CatchupListener} of x runs lists no replay of x, and the replay owes that
 * stop's park. When the listener returns while the model is still stopped, the replay is parked before its thread
 * starts, so it reads nothing from the store, and a resume of x runs it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelReplayAStopMissedParksBeforeItReadsTheStoreTest {

    private static final String X = "x";
    private static final Duration LONG_ENOUGH_FOR_A_REPLAY_TO_READ = Duration.ofSeconds(2);

    private final CountDownLatch inTheListener = new CountDownLatch(1);
    private final CountDownLatch releaseTheListener = new CountDownLatch(1);
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CountingReads storeReads;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_that_counts_its_store_reads_and_whose_listener_for_x_holds_the_replay_of_x_as_it_starts() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        storeReads = new CountingReads(eventStore);
        model = new CatchupSubscriptionModel(new DelegatingSubscriptionModel(inMemory), storeReads, new CatchupSubscriptionModelConfig(100));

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
    void a_replay_a_stop_missed_reads_nothing_from_the_store_when_its_listener_returns_on_the_stopped_model() throws Exception {
        // Given a history for x, and a replay of x held in its listener
        List<CloudEvent> history = writeEvents(2);
        CompletableFuture<Void> subscribe = subscribeXWithTheListenerHolding();

        // When a stop returns while the listener is held, and the listener returns while the model is still stopped
        assertThat(onAnotherThread("stop-of-the-model", model::stop)).as("the stop made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);
        int readsBeforeTheListenerReturned = storeReads.made();
        releaseTheListener.countDown();
        assertThat(subscribe).as("the subscribe of x once its listener returned").succeedsWithin(10, TimeUnit.SECONDS);

        // Then the replay of x is parked and reads nothing from the store
        try {
            await().during(LONG_ENOUGH_FOR_A_REPLAY_TO_READ).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(storeReads.made()).as("the store reads made after the listener of x returned on the stopped model").isEqualTo(readsBeforeTheListenerReturned);
                assertThat(model.isPaused(X)).as("whether x reads as paused with its replay parked").isTrue();
                assertThat(idsDeliveredToX).as("the events x delivered while the model was stopped").isEmpty();
            });
        } catch (ConditionTimeoutException e) {
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }

        // And a resume of x reads the history and delivers it
        model.resumeSubscription(X);
        eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its own resume").containsExactlyElementsOf(idsOf(history)));
    }

    private CompletableFuture<Void> subscribeXWithTheListenerHolding() throws InterruptedException {
        CompletableFuture<Void> subscribe = onAnotherThread("subscribe-of-x", () -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToX.add(event.getId())));
        assertThat(inTheListener.await(10, TimeUnit.SECONDS)).as("whether the listener of x was told that the replay starts and holds it").isTrue();
        return subscribe;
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

    // Counts every read the model makes of the in-memory store, the opening of a replay's read scope included
    private static final class CountingReads implements EventStoreQueries, CatchupReads {
        private final InMemoryEventStore delegate;
        private final AtomicInteger reads = new AtomicInteger();

        private CountingReads(InMemoryEventStore delegate) {
            this.delegate = delegate;
        }

        int made() {
            return reads.get();
        }

        @Override
        public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
            reads.incrementAndGet();
            return delegate.openCatchupReadScope(notBefore);
        }

        @Override
        public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
            reads.incrementAndGet();
            return delegate.query(filter, skip, limit, sortBy);
        }

        @Override
        public long count(Filter filter) {
            reads.incrementAndGet();
            return delegate.count(filter);
        }

        @Override
        public boolean exists(Filter filter) {
            reads.incrementAndGet();
            return delegate.exists(filter);
        }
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
