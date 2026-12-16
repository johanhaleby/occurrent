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

package org.occurrent.subscription.blocking.competingconsumers;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A competing consumer resumes subscriptions of its own on start, as it takes leases back, so it has no start that
 * resumes nothing. A catch-up model over it therefore refuses every start before it changes anything, while a replay
 * that started before still hands its subscription over.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupOverACompetingConsumerRefusesToStartTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 20;

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final CompetingConsumerSubscriptionModel competingConsumer = new CompetingConsumerSubscriptionModel(inMemory, new GrantingStrategy());
    private final OpenCountingCheckpointAwareModel live = new OpenCountingCheckpointAwareModel(competingConsumer);
    private final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
    private final CatchupSubscriptionModel catchup = new CatchupSubscriptionModel(live, history);
    private final List<String> deliveredToX = new CopyOnWriteArrayList<>();

    @AfterEach
    void shut_down() {
        history.release.countDown();
        catchup.shutdown();
        competingConsumer.shutdown();
        inMemory.shutdown();
    }

    @ParameterizedTest(name = "start({0})")
    @ValueSource(booleans = {true, false})
    void a_start_of_a_stopped_catch_up_throws_and_changes_nothing(boolean resumeSubscriptionsAutomatically) {
        // Given x handed over to the competing consumer, and the catch-up model stopped
        handOverX();
        catchup.stop();
        int opensBefore = live.opensOf(X);

        // When the catch-up model is started
        Throwable thrown = catchThrowable(() -> catchup.start(resumeSubscriptionsAutomatically));

        // Then it throws, opens nothing, and the models stay stopped
        assertThat(thrown).as("what the start threw").isInstanceOf(UnsupportedOperationException.class);
        assertThat(catchup.isRunning()).as("whether the catch-up model runs after the refused start").isFalse();
        assertThat(competingConsumer.isRunning()).as("whether the competing consumer runs after the refused start").isFalse();
        assertThat(competingConsumer.isRunning(X)).as("whether x runs in the competing consumer after the refused start").isFalse();
        assertThat(live.opensOf(X)).as("the opens of x since the stop").isEqualTo(opensBefore);
    }

    @Test
    void a_replay_held_while_a_start_is_refused_hands_its_subscription_over_once_released() throws Exception {
        // Given a replay of x held in its read of the history
        history.holds = true;
        catchup.subscribe(X, StartAtTime.beginningOfTime(), event -> deliveredToX.add(event.getId()));
        assertThat(history.entered.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of x reads the history").isTrue();

        // When a start(true) is refused while the replay is held, and the replay is then released
        assertThat(catchThrowable(() -> catchup.start(true))).as("what the start threw").isInstanceOf(UnsupportedOperationException.class);
        history.release.countDown();

        // Then x is handed over to the competing consumer once, with its history delivered
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(competingConsumer.isRunning(X)).as("whether x runs in the competing consumer").isTrue();
            assertThat(deliveredToX).as("the events x got").containsExactly("1", "2");
        });
        assertThat(live.opensOf(X)).as("the opens of x in the competing consumer").isEqualTo(1);
    }

    private void handOverX() {
        catchup.subscribe(X, StartAtTime.beginningOfTime(), event -> deliveredToX.add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(competingConsumer.isRunning(X)).as("whether x runs in the competing consumer").isTrue());
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    // Gives the competing consumer the checkpoint awareness a catch-up model needs beneath it, and asks it for every
    // capability, so the catch-up model sees what the competing consumer has. It starts every subscription at now
    // as the in-memory model beneath only starts there, so the handover of a replay isn't refused for its position
    private static final class OpenCountingCheckpointAwareModel implements CheckpointAwareSubscriptionModel {
        private final CompetingConsumerSubscriptionModel delegate;
        private final ConcurrentHashMap<String, AtomicInteger> opens = new ConcurrentHashMap<>();

        OpenCountingCheckpointAwareModel(CompetingConsumerSubscriptionModel delegate) {
            this.delegate = delegate;
        }

        int opensOf(String subscriptionId) {
            AtomicInteger count = opens.get(subscriptionId);
            return count == null ? 0 : count.get();
        }

        private void opened(String subscriptionId) {
            opens.computeIfAbsent(subscriptionId, __ -> new AtomicInteger()).incrementAndGet();
        }

        @Override
        public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
            return delegate.capability(type);
        }

        @Override
        public Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("global");
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            opened(subscriptionId);
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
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
        public Subscription resumeSubscription(String subscriptionId) {
            opened(subscriptionId);
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }

    private static final class GatedHistory implements EventStoreQueries, CatchupReads {
        private final List<CloudEvent> events;
        volatile boolean holds = false;
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        GatedHistory(CloudEvent... events) {
            this.events = List.of(events);
        }

        @Override
        public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
            return new CatchupReadScope() {
                @Override
                public @Nullable String liveStart() {
                    return null;
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Stream.empty();
                }

                @Override
                public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
                    return GatedHistory.this.query(filter, skip, limit, sortBy);
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
            if (holds) {
                entered.countDown();
                try {
                    release.await(BOUND_SECONDS * 2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return events.stream().skip(skip).limit(limit);
        }

        @Override
        public long count(Filter filter) {
            return events.size();
        }

        @Override
        public boolean exists(Filter filter) {
            return !events.isEmpty();
        }
    }

    private static final class GrantingStrategy implements CompetingConsumerStrategy {
        private final Set<String> holders = ConcurrentHashMap.newKeySet();

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            holders.add(subscriptionId);
            return true;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            holders.remove(subscriptionId);
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            holders.remove(subscriptionId);
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            return holders.contains(subscriptionId);
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public void shutdown() {
        }
    }
}
