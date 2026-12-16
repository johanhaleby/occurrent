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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.StartWithoutResumingSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.occurrent.subscription.blocking.durable.catchup.HookedSubscriptionModel.awaitLatch;

@Timeout(60)
class CatchupLifecycleOpeningTest {
    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore events = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch release = new CountDownLatch(1);
    private SubscriptionModel model;

    @AfterEach
    void shutdown() {
        release.countDown();
        model.shutdown();
    }

    @Test
    void a_dynamic_start_can_resume_another_model_on_the_same_thread() {
        model = new CatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), events, config);
        InMemorySubscriptionModel otherLive = new InMemorySubscriptionModel();
        StreamCatchupSubscriptionModel other = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(otherLive),
                new InMemoryEventStore(otherLive).withoutStreamPosition(), new CatchupSubscriptionModelConfig(100));
        try {
            other.subscribe("y", null, StartAt.now(), event -> {});
            other.pauseSubscription("y");
            AtomicBoolean resumeY = new AtomicBoolean();
            model.subscribe("x", null, StartAt.dynamic(() -> {
                if (resumeY.getAndSet(false)) {
                    other.resumeSubscription("y");
                }
                return StartAt.now();
            }), event -> {});
            model.pauseSubscription("x");
            resumeY.set(true);

            assertThatCode(() -> model.resumeSubscription("x")).doesNotThrowAnyException();
            assertThat(other.isRunning("y")).isTrue();
            assertThat(model.isRunning("x")).isTrue();
        } finally {
            other.shutdown();
        }
    }

    @Test
    void stop_gives_up_without_stopping_either_subscription_when_the_live_resume_waits_in_a_dynamic_start() throws Exception {
        HookedSubscriptionModel live = new HookedSubscriptionModel(inMemory);
        model = new CatchupSubscriptionModel(live, events, config);
        StartAt dynamic = StartAt.dynamic(() -> {
            entered.countDown();
            awaitLatch(release);
            return StartAt.now();
        });
        model.subscribe("x", null, StartAt.now(), event -> {});
        model.subscribe("y", null, StartAt.now(), event -> {});
        model.pauseSubscription("x");
        model.pauseSubscription("y");
        live.beforeResume = () -> {
            if (live.resumed.getLast().equals("x")) {
                dynamic.get(new StartAt.SubscriptionModelContext(live.getClass()));
            }
        };
        var resume = CompletableFuture.runAsync(() -> model.resumeSubscription("x"), Thread::startVirtualThread);
        assertThat(entered.await(5, SECONDS)).isTrue();

        var stop = CompletableFuture.runAsync(model::stop, Thread::startVirtualThread);
        assertTimeoutBehindDelegate(stop);
        assertThat(live.stops).hasValue(0);
        assertThat(CompletableFuture.runAsync(() -> model.resumeSubscription("y"), Thread::startVirtualThread))
                .succeedsWithin(Duration.ofSeconds(3));
        assertThat(model.isRunning("y")).isTrue();

        release.countDown();
        resume.get(5, SECONDS);
        assertThat(model.isRunning("x")).isTrue();
        model.stop();
        assertThat(model.isRunning()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"stream", "dispatcher"})
    void shutdown_gives_up_behind_a_start_capability_lookup_that_does_not_return(String kind) throws Exception {
        HookedSubscriptionModel live = new HookedSubscriptionModel(inMemory) {
            @Override
            public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
                if (type == StartWithoutResumingSubscriptions.class) {
                    entered.countDown();
                    awaitLatch(release);
                }
                return super.capability(type);
            }
        };
        model = kind.equals("stream") ? new StreamCatchupSubscriptionModel(live, events, config) : new CatchupSubscriptionModel(live, events, config);
        model.stop();
        var start = CompletableFuture.runAsync(() -> model.start(false), Thread::startVirtualThread);
        assertThat(entered.await(5, SECONDS)).isTrue();

        assertTimeoutBehindDelegate(CompletableFuture.runAsync(model::shutdown, Thread::startVirtualThread));
        release.countDown();
        start.get(5, SECONDS);
    }

    private static void assertTimeoutBehindDelegate(CompletableFuture<Void> call) {
        assertThat(call).failsWithin(Duration.ofSeconds(15)).withThrowableOfType(ExecutionException.class)
                .havingCause().isInstanceOf(IllegalStateException.class).withMessageContaining("a call into the live delegate")
                .withMessageContaining("10000 ms");
    }
}
