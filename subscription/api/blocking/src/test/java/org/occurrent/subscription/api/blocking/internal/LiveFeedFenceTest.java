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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class LiveFeedFenceTest {

    private final LiveFeedFence fence = new LiveFeedFence();

    @Test
    void an_open_fence_with_a_keep_waiting_that_stays_true_returns_true() throws InterruptedException {
        // Given
        fence.open();

        // When
        boolean result = fence.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
        });

        // Then
        assertThat(result).isTrue();
    }

    @Test
    void a_stop_made_as_the_fence_opens_makes_await_pass_return_false() throws InterruptedException {
        // Given
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger calls = new AtomicInteger();

        // When
        boolean result = fence.awaitPass(() -> {
            if (calls.getAndIncrement() == 0) {
                fence.open();
                stopped.set(true);
                return true;
            }
            return !stopped.get();
        }, Duration.ofSeconds(10), () -> {
        });

        // Then
        assertThat(result).as("awaitPass() result when keepWaiting turned false while the fence opened").isFalse();
        assertThat(fence.isOpen()).isTrue();
    }

    @Test
    void a_stop_made_while_a_thread_is_parked_makes_await_pass_return_false_once_the_fence_opens() throws InterruptedException {
        // Given
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger asked = new AtomicInteger();
        CountDownLatch parkedOnce = new CountDownLatch(1);
        AtomicReference<Boolean> result = new AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try {
                result.set(fence.awaitPass(() -> {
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
            assertThat(result.get()).as("awaitPass() result").isFalse();
        } finally {
            waiter.interrupt();
            waiter.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_closed_fence_makes_await_pass_call_on_still_waiting_once_every_warn_interval_until_it_opens() throws InterruptedException {
        // Given
        AtomicInteger warnings = new AtomicInteger();

        // When
        boolean result = fence.awaitPass(() -> true, Duration.ofMillis(100), () -> {
            if (warnings.incrementAndGet() == 3) {
                fence.open();
            }
        });

        // Then
        assertThat(result).as("awaitPass() result once the fence opened").isTrue();
        assertThat(warnings.get()).as("times on still waiting was called before the fence opened").isEqualTo(3);
    }

    @Test
    void a_fence_that_is_open_makes_await_pass_return_without_calling_on_still_waiting() throws InterruptedException {
        // Given
        AtomicInteger warnings = new AtomicInteger();
        fence.open();

        // When
        boolean result = fence.awaitPass(() -> true, Duration.ZERO, warnings::incrementAndGet);

        // Then
        assertThat(result).as("awaitPass() result").isTrue();
        assertThat(warnings.get()).as("times on still waiting was called").isZero();
    }

    @Test
    void an_open_called_before_the_pass_returns_and_the_pass_still_succeeds() throws InterruptedException {
        // Given
        fence.open();

        // When
        Throwable thrown = catchThrowable(fence::open);
        boolean result = fence.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
        });

        // Then
        assertThat(thrown).as("second open() before a pass").isNull();
        assertThat(result).as("awaitPass() result after a second open()").isTrue();
    }

    @Test
    void an_open_called_after_the_pass_throws_and_leaves_the_fence_open() throws InterruptedException {
        // Given
        fence.open();
        boolean passed = fence.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
        });

        // When
        Throwable thrown = catchThrowable(fence::open);

        // Then
        assertThat(passed).as("awaitPass() result").isTrue();
        assertThat(thrown).as("exception from open() after the pass").isInstanceOf(IllegalStateException.class);
        assertThat(fence.isOpen()).as("fence open after the refused open()").isTrue();
    }

    @Test
    void open_calls_racing_a_pass_either_return_or_throw_and_none_started_after_the_pass_or_a_throw_returns_normally() throws Exception {
        for (int round = 0; round < 200; round++) {
            // Given
            LiveFeedFence racing = new LiveFeedFence();
            racing.open();
            int openers = 4;
            CyclicBarrier barrier = new CyclicBarrier(openers + 1);
            AtomicBoolean passReturned = new AtomicBoolean();
            AtomicBoolean firstThrowSeen = new AtomicBoolean();
            ConcurrentLinkedQueue<String> violations = new ConcurrentLinkedQueue<>();
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < openers; i++) {
                Thread opener = new Thread(() -> {
                    try {
                        barrier.await(10, SECONDS);
                        boolean passReturnedBefore;
                        do {
                            passReturnedBefore = passReturned.get();
                            boolean throwSeenBefore = firstThrowSeen.get();
                            try {
                                racing.open();
                                if (passReturnedBefore) {
                                    violations.add("open() returned normally after awaitPass() had returned");
                                }
                                if (throwSeenBefore) {
                                    violations.add("open() returned normally after another open() had thrown");
                                }
                            } catch (IllegalStateException e) {
                                firstThrowSeen.set(true);
                            }
                        } while (!passReturnedBefore);
                    } catch (Exception e) {
                        violations.add("opener failed: " + e);
                    }
                }, "fence-opener-" + i);
                threads.add(opener);
                opener.start();
            }

            // When
            barrier.await(10, SECONDS);
            boolean passed = racing.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
            });
            passReturned.set(true);
            for (Thread thread : threads) {
                thread.join(Duration.ofSeconds(10));
            }

            // Then
            assertThat(passed).as("awaitPass() result in round " + round).isTrue();
            assertThat(threads).as("opener threads in round " + round).noneMatch(Thread::isAlive);
            assertThat(violations).as("violations in round " + round).isEmpty();
            assertThat(firstThrowSeen.get()).as("an open() threw in round " + round).isTrue();
        }
    }

    @Test
    void a_waiter_on_a_closed_fence_passes_once_it_opens_and_a_later_open_throws() throws InterruptedException {
        // Given
        AtomicInteger asked = new AtomicInteger();
        CountDownLatch parkedOnce = new CountDownLatch(1);
        AtomicReference<Boolean> result = new AtomicReference<>();
        Thread waiter = new Thread(() -> {
            try {
                result.set(fence.awaitPass(() -> {
                    // The second question comes after a first timed wait on the closed fence, so the thread has been parked
                    if (asked.incrementAndGet() == 2) {
                        parkedOnce.countDown();
                    }
                    return true;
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
            fence.open();
            waiter.join(Duration.ofSeconds(10));

            // Then
            assertThat(waiter.isAlive()).as("waiter still running").isFalse();
            assertThat(result.get()).as("awaitPass() result").isTrue();
            assertThatThrownBy(fence::open).as("open() after the waiter passed").isInstanceOf(IllegalStateException.class);
        } finally {
            waiter.interrupt();
            waiter.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_stop_made_between_the_question_at_the_closed_fence_and_the_open_lets_nobody_through_and_every_open_returns() throws InterruptedException {
        // Given
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger calls = new AtomicInteger();

        // When
        boolean result = fence.awaitPass(() -> {
            if (calls.getAndIncrement() == 0) {
                // Answers yes to the question at the closed fence, and the stop and the open come after the answer
                stopped.set(true);
                fence.open();
                return true;
            }
            return !stopped.get();
        }, Duration.ofSeconds(10), () -> {
        });
        Throwable firstOpen = catchThrowable(fence::open);
        Throwable secondOpen = catchThrowable(fence::open);
        boolean later = fence.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
        });

        // Then
        assertThat(result).as("awaitPass() result when a stop came between the question and the open").isFalse();
        assertThat(firstOpen).as("first open() after the stopped wait").isNull();
        assertThat(secondOpen).as("second open() after the stopped wait").isNull();
        assertThat(later).as("awaitPass() result of a later waiter").isTrue();
    }

    @Test
    void a_keep_waiting_that_turns_false_after_it_answered_yes_after_the_open_still_lets_the_waiter_through() throws InterruptedException {
        // Given
        AtomicBoolean condition = new AtomicBoolean(true);
        fence.open();

        // When
        boolean result = fence.awaitPass(() -> {
            boolean answer = condition.get();
            condition.set(false);
            return answer;
        }, Duration.ofSeconds(10), () -> {
        });

        // Then
        assertThat(result).as("awaitPass() result when the condition turned false after the answer").isTrue();
        assertThatThrownBy(fence::open).as("open() after the pass").isInstanceOf(IllegalStateException.class);
    }

    @Test
    void open_called_twice_before_a_pass_does_nothing_and_is_open_stays_true_through_refused_calls_after_it() throws InterruptedException {
        // Given
        fence.open();
        fence.open();
        boolean openBeforePass = fence.isOpen();
        fence.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
        });

        // When
        List<Throwable> thrown = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            thrown.add(catchThrowable(fence::open));
        }

        // Then
        assertThat(openBeforePass).as("open after two open() calls before a pass").isTrue();
        assertThat(thrown).as("exceptions from five open() calls after the pass").hasSize(5).allSatisfy(t -> assertThat(t).isInstanceOf(IllegalStateException.class));
        assertThat(fence.isOpen()).as("open after five refused open() calls").isTrue();
    }

    @Test
    void the_refusal_is_an_illegal_state_exception_that_says_what_happened_and_how_to_recover() throws InterruptedException {
        // Given
        fence.open();
        fence.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
        });

        // When
        Throwable thrown = catchThrowable(fence::open);

        // Then
        assertThat(thrown).as("refusal").isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getMessage()).as("refusal message")
                .contains("let through to read the event store")
                .contains("Build every source, and make every liveFeedReady() call, before the first catch-up starts")
                .contains("create a new model or feed, or restart the application")
                .contains("build every source on it before its catch-up starts")
                .contains("get back the events stored since the catch-up read the history")
                .contains(LiveFeedFence.MIGRATION_GUIDE);
    }

    @Test
    void an_interrupted_waiter_on_a_closed_fence_throws_and_lets_nobody_through() throws InterruptedException {
        // Given
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        CountDownLatch parkedOnce = new CountDownLatch(1);
        AtomicInteger asked = new AtomicInteger();
        Thread waiter = new Thread(() -> {
            try {
                fence.awaitPass(() -> {
                    if (asked.incrementAndGet() == 2) {
                        parkedOnce.countDown();
                    }
                    return true;
                }, Duration.ofSeconds(10), () -> {
                });
            } catch (Throwable t) {
                thrown.set(t);
            }
        }, "fence-waiter");
        waiter.start();
        try {
            assertThat(parkedOnce.await(10, SECONDS)).as("waiter parked on the closed fence").isTrue();

            // When
            waiter.interrupt();
            waiter.join(Duration.ofSeconds(10));
            Throwable laterOpen = catchThrowable(fence::open);

            // Then
            assertThat(waiter.isAlive()).as("waiter still running").isFalse();
            assertThat(thrown.get()).as("exception from the interrupted waiter").isInstanceOf(InterruptedException.class);
            assertThat(laterOpen).as("open() after the interrupted wait").isNull();
        } finally {
            waiter.interrupt();
            waiter.join(Duration.ofSeconds(10));
        }
    }

    @Test
    void a_thread_that_arrives_interrupted_at_an_open_fence_passes() throws InterruptedException {
        // Given
        fence.open();
        Thread.currentThread().interrupt();

        // When
        boolean result;
        try {
            result = fence.awaitPass(() -> true, Duration.ofSeconds(10), () -> {
            });
        } finally {
            Thread.interrupted();
        }

        // Then
        assertThat(result).as("awaitPass() result of an interrupted thread at an open fence").isTrue();
    }

    @Test
    void a_zero_warn_interval_and_a_keep_waiting_that_opens_the_fence_on_its_first_question_pass_without_a_warning() throws InterruptedException {
        // Given
        AtomicInteger warnings = new AtomicInteger();

        // When
        boolean result = fence.awaitPass(() -> {
            fence.open();
            return true;
        }, Duration.ZERO, warnings::incrementAndGet);

        // Then
        assertThat(result).as("awaitPass() result").isTrue();
        assertThat(warnings.get()).as("times on still waiting was called").isZero();
    }
}
