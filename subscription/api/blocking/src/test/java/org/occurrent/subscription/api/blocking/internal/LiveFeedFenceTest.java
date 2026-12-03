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

package org.occurrent.subscription.api.blocking.internal;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(30)
class LiveFeedFenceTest {

    private final LiveFeedFence fence = new LiveFeedFence();

    @Test
    void an_open_fence_with_a_keep_waiting_that_stays_true_returns_true() throws InterruptedException {
        // Given
        fence.open();

        // When
        boolean result = fence.awaitOpen(() -> true, Duration.ofSeconds(10), () -> {
        });

        // Then
        assertThat(result).isTrue();
    }

    @Test
    void a_stop_made_as_the_fence_opens_makes_await_open_return_false() throws InterruptedException {
        // Given
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger calls = new AtomicInteger();

        // When
        boolean result = fence.awaitOpen(() -> {
            if (calls.getAndIncrement() == 0) {
                fence.open();
                stopped.set(true);
                return true;
            }
            return !stopped.get();
        }, Duration.ofSeconds(10), () -> {
        });

        // Then
        assertThat(result).as("awaitOpen() result when keepWaiting turned false while the fence opened").isFalse();
        assertThat(fence.isOpen()).isTrue();
    }

    @Test
    void a_stop_made_while_a_thread_is_parked_makes_await_open_return_false_once_the_fence_opens() throws InterruptedException {
        // Given
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger asked = new AtomicInteger();
        CountDownLatch parkedOnce = new CountDownLatch(1);
        AtomicReference<Boolean> result = new AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try {
                result.set(fence.awaitOpen(() -> {
                    // The second question comes after a first timed wait on the closed fence, so the thread has been parked
                    if (asked.incrementAndGet() == 2) {
                        parkedOnce.countDown();
                    }
                    return !stopped.get();
                }, Duration.ofSeconds(10), () -> {
                }));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "fence-waiter");
        waiter.start();
        try {
            assertThat(parkedOnce.await(10, SECONDS)).as("waiter parked on the closed fence").isTrue();

            // When
            stopped.set(true);
            fence.open();
            waiter.join(Duration.ofSeconds(10));

            // Then
            assertThat(waiter.isAlive()).as("waiter still running").isFalse();
            assertThat(result.get()).as("awaitOpen() result").isFalse();
        } finally {
            waiter.interrupt();
            waiter.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_closed_fence_makes_await_open_call_on_still_waiting_once_every_warn_interval_until_it_opens() throws InterruptedException {
        // Given
        AtomicInteger warnings = new AtomicInteger();

        // When
        boolean result = fence.awaitOpen(() -> true, Duration.ofMillis(100), () -> {
            if (warnings.incrementAndGet() == 3) {
                fence.open();
            }
        });

        // Then
        assertThat(result).as("awaitOpen() result once the fence opened").isTrue();
        assertThat(warnings.get()).as("times on still waiting was called before the fence opened").isEqualTo(3);
    }

    @Test
    void a_fence_that_is_open_makes_await_open_return_without_calling_on_still_waiting() throws InterruptedException {
        // Given
        AtomicInteger warnings = new AtomicInteger();
        fence.open();

        // When
        boolean result = fence.awaitOpen(() -> true, Duration.ZERO, warnings::incrementAndGet);

        // Then
        assertThat(result).as("awaitOpen() result").isTrue();
        assertThat(warnings.get()).as("times on still waiting was called").isZero();
    }
}
