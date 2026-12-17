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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.HookedSubscriptionModel.awaitLatch;

/**
 * A wrapped model whose {@code start(..)} returns only once a {@code shutdown()} that came after that start began
 * ends it. A start that is held just before it waits for the model lock, while a {@code shutdown()} begins and returns,
 * doesn't start the wrapped model once it gets the lock.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupSubscriptionModelShutdownSkipsAStartQueuedBehindAStartTest {

    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel wrapped;
    private CatchupSubscriptionModel model;
    private final CountDownLatch firstStartEntered = new CountDownLatch(1);
    private final AtomicReference<@Nullable CountDownLatch> endsTheLatestStart = new AtomicReference<>();
    private final AtomicInteger startsEntered = new AtomicInteger();
    private final AtomicBoolean holdTheNextCallBeforeTheLock = new AtomicBoolean();
    private final CountDownLatch callIsHeldBeforeTheLock = new CountDownLatch(1);
    private final CountDownLatch heldCallMayTakeTheLock = new CountDownLatch(1);
    private final List<CallOnAThread> calls = new ArrayList<>();

    @BeforeEach
    void create_a_model_over_a_wrapped_model_whose_start_returns_only_once_a_later_shutdown_ends_it() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedSubscriptionModel(inMemory);
        wrapped.beforeStart = () -> {
            // Only the first start is stuck, so a start that wrongly gets here fails the count of starts instead of hanging
            if (startsEntered.incrementAndGet() > 1) {
                return;
            }
            CountDownLatch shutdownCameAfterThisStartBegan = new CountDownLatch(1);
            endsTheLatestStart.set(shutdownCameAfterThisStartBegan);
            firstStartEntered.countDown();
            awaitLatch(shutdownCameAfterThisStartBegan);
        };
        wrapped.beforeShutdown = () -> {
            CountDownLatch endsIt = endsTheLatestStart.get();
            if (endsIt != null) {
                endsIt.countDown();
            }
        };
        model = new CatchupSubscriptionModel(wrapped, new InMemoryEventStore(inMemory).withoutStreamPosition(), new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_everything_and_shut_down() {
        try {
            CountDownLatch endsIt = endsTheLatestStart.get();
            if (endsIt != null) {
                endsIt.countDown();
            }
            heldCallMayTakeTheLock.countDown();
            calls.forEach(CallOnAThread::awaitEnded);
        } finally {
            model.shutdown();
            inMemory.shutdown();
        }
    }

    @Test
    @Timeout(40)
    void a_start_that_takes_the_lock_only_after_a_shutdown_began_and_returned_does_not_enter_the_wrapped_start() throws InterruptedException {
        // Given the first start stuck in the wrapped start, and a second start held just before it waits for the model lock
        model.stop();
        model.runBetweenTheHandedCallsAndTheLock(() -> {
            if (holdTheNextCallBeforeTheLock.compareAndSet(true, false)) {
                callIsHeldBeforeTheLock.countDown();
                awaitLatch(heldCallMayTakeTheLock);
            }
        });
        calls.add(new CallOnAThread("first-start", () -> model.start(false)));
        assertThat(firstStartEntered.await(5, TimeUnit.SECONDS)).as("the first start is inside the wrapped model's start").isTrue();
        holdTheNextCallBeforeTheLock.set(true);
        calls.add(new CallOnAThread("queued-start", () -> model.start(false)));
        assertThat(callIsHeldBeforeTheLock.await(5, TimeUnit.SECONDS)).as("the second start is held before the model lock").isTrue();

        // When a shutdown begins, ends the first start and returns before the second start takes the lock
        CallOnAThread shutdown = new CallOnAThread("shutdown", model::shutdown);
        calls.add(shutdown);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(shutdown.hasReturned()).as("whether the shutdown returned within 5 seconds while the second start was held before the model lock").isTrue());
        heldCallMayTakeTheLock.countDown();

        // Then
        calls.forEach(CallOnAThread::awaitEnded);
        assertThat(wrapped.starts.get()).as("the number of calls to the wrapped model's start").isEqualTo(1);
    }

    // One call on a thread of its own, which fails awaitEnded() when it threw
    private static final class CallOnAThread {
        private final String name;
        private final Thread thread;
        private final AtomicBoolean returned = new AtomicBoolean();
        private final AtomicReference<@Nullable Throwable> thrown = new AtomicReference<>();

        private CallOnAThread(String name, Runnable body) {
            this.name = name;
            thread = new Thread(() -> {
                try {
                    body.run();
                } catch (Throwable e) {
                    thrown.set(e);
                } finally {
                    returned.set(true);
                }
            }, name);
            thread.setDaemon(true);
            thread.start();
        }

        boolean hasReturned() {
            return returned.get();
        }

        void awaitEnded() {
            try {
                thread.join(15_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            assertThat(thread.isAlive()).as("whether the call '%s' is still running 15 seconds after the test released what held it", name).isFalse();
            assertThat(thrown.get()).as("what the call '%s' threw", name).isNull();
        }
    }
}
