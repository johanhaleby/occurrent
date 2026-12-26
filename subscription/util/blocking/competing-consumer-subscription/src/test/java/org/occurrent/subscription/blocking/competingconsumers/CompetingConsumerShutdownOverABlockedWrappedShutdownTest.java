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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.internal.DrainingSubscriptions;
import org.occurrent.subscription.api.blocking.internal.StoppableLeaseAcquisition;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A wrapped model whose own {@code shutdown()} blocks, under a lease strategy that goes on renewing its leases after it
 * has stopped acquiring new ones. {@code shutdown()} shuts that strategy down at its deadline, so the leases are not
 * renewed after that, and gives none of them up while the wrapped model blocks. Once the wrapped model returns, it gives
 * up the lease of each consumer whose deliveries have ended, and the rest expire after the lease time.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(30)
class CompetingConsumerShutdownOverABlockedWrappedShutdownTest {

    private static final Duration EVENTUALLY = Duration.ofSeconds(5);
    private static final Duration LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN = Duration.ofSeconds(5);
    private static final Duration SLACK = Duration.ofSeconds(3);
    // Long enough that the strategy is shut down, if it ever is by the deadline, while the wrapped model still blocks
    private static final Duration WRAPPED_MODEL_BLOCKS_AT_MOST = Duration.ofSeconds(20);

    private final CountDownLatch inWrappedShutdown = new CountDownLatch(1);
    private final CountDownLatch releaseWrappedShutdown = new CountDownLatch(1);
    private final BlocksInShutdown wrapped = new BlocksInShutdown(inWrappedShutdown, releaseWrappedShutdown);
    private final RenewsUntilShutDown strategy = new RenewsUntilShutDown();
    private final CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(new DrainingDelivery(wrapped), strategy);

    @AfterEach
    void releaseEveryWait() {
        releaseWrappedShutdown.countDown();
        strategy.shutdown();
    }

    @Test
    void shutdown_stops_renewing_the_leases_at_its_deadline_and_gives_none_up_while_the_wrapped_shutdown_blocks() throws Exception {
        model.subscribe("node", "s1", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted();
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(strategy.renewals).as("[renewals of the lease of s1]").hasPositiveValue());

        long shutdownBegan = System.nanoTime();
        CompletableFuture<Void> shutdown = new CompletableFuture<>();
        Thread.ofPlatform().start(() -> {
            try {
                model.shutdown();
                shutdown.complete(null);
            } catch (Throwable e) {
                shutdown.completeExceptionally(e);
            }
        });
        assertThat(inWrappedShutdown.await(EVENTUALLY.toSeconds(), SECONDS)).as("the wrapped model is being shut down").isTrue();
        int renewalsWhenTheWrappedShutdownBegan = strategy.renewals.get();
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(strategy.renewals).as("[renewals before the deadline]").hasValueGreaterThan(renewalsWhenTheWrappedShutdownBegan));

        Duration untilTheLatestShutDown = LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN.plus(SLACK).minusNanos(System.nanoTime() - shutdownBegan);
        assertThat(strategy.shutDown.await(untilTheLatestShutDown.toNanos(), NANOSECONDS)).as("the lease strategy is shut down by the deadline").isTrue();
        assertThat(Duration.ofNanos(strategy.shutDownAt - shutdownBegan)).as("time from shutdown() to the lease strategy shutting down").isGreaterThanOrEqualTo(LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN);
        assertThat(shutdown).as("shutdown() while the wrapped model blocks").isNotDone();
        assertThat(strategy.ticker.awaitTermination(EVENTUALLY.toSeconds(), SECONDS)).as("the renewing ends").isTrue();
        int renewalsOnceShutDown = strategy.renewals.get();
        assertThat(strategy.givenUp).as("[leases given up while the wrapped model blocks]").isEmpty();

        releaseWrappedShutdown.countDown();
        shutdown.get(EVENTUALLY.toSeconds(), SECONDS);

        assertThat(strategy.givenUp).as("[leases given up once shutdown() has returned]").containsExactly("s1/node");
        assertThat(strategy.renewals).as("[renewals once shutdown() has returned]").hasValue(renewalsOnceShutDown);
        assertThat(strategy.shutdowns).as("[times the lease strategy was shut down]").hasValue(1);
    }

    @Test
    void shutdown_gives_up_the_lease_of_a_drained_consumer_and_not_of_a_delivering_one_when_the_wrapped_shutdown_returns_after_the_deadline() throws Exception {
        CompletableFuture<Void> deliveryOfDrained = wrapped.delivering("drained");
        wrapped.delivering("delivering");
        model.subscribe("node", "drained", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted();
        model.subscribe("node", "delivering", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted();

        CompletableFuture<Void> shutdown = new CompletableFuture<>();
        Thread.ofPlatform().start(() -> {
            try {
                model.shutdown();
                shutdown.complete(null);
            } catch (Throwable e) {
                shutdown.completeExceptionally(e);
            }
        });
        assertThat(inWrappedShutdown.await(EVENTUALLY.toSeconds(), SECONDS)).as("the wrapped model is being shut down").isTrue();
        deliveryOfDrained.complete(null);
        assertThat(strategy.shutDown.await(LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN.plus(SLACK).toNanos(), NANOSECONDS)).as("the lease strategy is shut down by the deadline").isTrue();
        assertThat(shutdown).as("shutdown() while the wrapped model blocks").isNotDone();
        assertThat(strategy.givenUp).as("[leases given up while the wrapped model blocks]").isEmpty();

        releaseWrappedShutdown.countDown();
        shutdown.get(EVENTUALLY.toSeconds(), SECONDS);

        assertThat(strategy.givenUp).as("[leases given up once shutdown() has returned]").containsExactly("drained/node");
        assertThat(strategy.shutdowns).as("[times the lease strategy was shut down]").hasValue(1);
    }

    // Blocks in its own shutdown() until released, as a change stream cursor whose close waits for the server does
    private static final class BlocksInShutdown extends InMemorySubscriptionModel implements DrainingSubscriptions {
        private final CountDownLatch inShutdown;
        private final CountDownLatch release;
        private final Map<String, CompletableFuture<Void>> deliveries = new ConcurrentHashMap<>();

        private BlocksInShutdown(CountDownLatch inShutdown, CountDownLatch release) {
            super(RetryStrategy.none());
            this.inShutdown = inShutdown;
            this.release = release;
        }

        // A delivery under way for the subscription, which has ended once the returned future completes
        private CompletableFuture<Void> delivering(String subscriptionId) {
            return deliveries.computeIfAbsent(subscriptionId, id -> new CompletableFuture<>());
        }

        @Override
        public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
            return Optional.ofNullable(deliveries.get(subscriptionId));
        }

        @Override
        public void shutdown() {
            inShutdown.countDown();
            try {
                release.await(WRAPPED_MODEL_BLOCKS_AT_MOST.toSeconds(), SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            super.shutdown();
        }
    }

    private static final class DrainingDelivery extends CompetingOverInMemoryDelivery implements DrainingSubscriptions {
        private final BlocksInShutdown blocking;

        private DrainingDelivery(BlocksInShutdown blocking) {
            super(blocking);
            this.blocking = blocking;
        }

        @Override
        public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
            return blocking.drained(subscriptionId);
        }
    }

    // Grants every lease and renews each one it holds on a thread of its own until it is shut down, also after it has
    // stopped acquiring
    private static final class RenewsUntilShutDown implements CompetingConsumerStrategy, StoppableLeaseAcquisition {
        private final Set<String> held = ConcurrentHashMap.newKeySet();
        private final AtomicInteger renewals = new AtomicInteger();
        private final AtomicInteger shutdowns = new AtomicInteger();
        private final List<String> givenUp = new CopyOnWriteArrayList<>();
        private final CountDownLatch shutDown = new CountDownLatch(1);
        private final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor();
        private volatile long shutDownAt;

        private RenewsUntilShutDown() {
            ticker.scheduleWithFixedDelay(() -> held.forEach(lease -> renewals.incrementAndGet()), 0, 50, MILLISECONDS);
        }

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            held.add(subscriptionId + "/" + subscriberId);
            return true;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            giveUp(subscriptionId, subscriberId);
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            giveUp(subscriptionId, subscriberId);
        }

        private void giveUp(String subscriptionId, String subscriberId) {
            held.remove(subscriptionId + "/" + subscriberId);
            givenUp.add(subscriptionId + "/" + subscriberId);
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            return held.contains(subscriptionId + "/" + subscriberId);
        }

        @Override
        public void stopAcquiringLeases() {
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public synchronized void shutdown() {
            if (shutdowns.getAndIncrement() == 0) {
                shutDownAt = System.nanoTime();
                ticker.shutdown();
                shutDown.countDown();
            }
        }
    }
}
