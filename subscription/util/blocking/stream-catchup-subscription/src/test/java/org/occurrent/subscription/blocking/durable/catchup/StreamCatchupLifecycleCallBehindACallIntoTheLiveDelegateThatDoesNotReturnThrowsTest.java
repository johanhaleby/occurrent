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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A call into the live delegate that the model makes under its lock can be one the live delegate never answers. A call
 * on another thread that waits for the lock behind it gives up with {@code IllegalStateException} after the lifecycle
 * wait, as it does behind other code the caller supplied. Each test holds one such call up for the whole test, and
 * nothing the live delegate does, a {@code shutdown()} included, releases it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class StreamCatchupLifecycleCallBehindACallIntoTheLiveDelegateThatDoesNotReturnThrowsTest {

    private static final long WITHIN_SECONDS = 20;

    enum Behind {
        A_SHUTDOWN,
        A_RESUME_OF_ANOTHER_SUBSCRIPTION
    }

    private final CountDownLatch release = new CountDownLatch(1);
    private final CountDownLatch heldUp = new CountDownLatch(1);
    private final AtomicBoolean heldUpACall = new AtomicBoolean();
    private final List<CompletableFuture<?>> calls = new ArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel liveDelegate;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_can_hold_a_call_up() {
        inMemory = new InMemorySubscriptionModel();
        liveDelegate = new HookedSubscriptionModel(inMemory);
        model = new StreamCatchupSubscriptionModel(liveDelegate, new InMemoryEventStore(inMemory).withoutStreamPosition(), new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_what_is_held_and_shut_down() {
        release.countDown();
        calls.forEach(call -> endedWithin(call, 15));
        CompletableFuture<Void> finalShutdown = onAnotherThread("final-shutdown-of-the-model", () -> {
            model.shutdown();
            inMemory.shutdown();
        });
        // A shutdown that hangs or throws is left alone, the assertions of the test have already reported it
        endedWithin(finalShutdown, 30);
    }

    @ParameterizedTest
    @EnumSource(Behind.class)
    void a_call_behind_the_is_running_probe_of_a_failed_resume_start_that_does_not_return_throws_IllegalStateException(Behind behind) {
        // Given x and y paused on a stopped model
        stoppedModelWithXAndY();
        // And a live delegate whose next start throws, and whose isRunning() then never returns
        AtomicBoolean failTheNextStart = new AtomicBoolean(true);
        AtomicBoolean afterTheFailedStart = new AtomicBoolean();
        liveDelegate.beforeStart = () -> {
            if (failTheNextStart.getAndSet(false)) {
                afterTheFailedStart.set(true);
                throw new IllegalStateException("injected start failure");
            }
        };
        liveDelegate.beforeIsRunning = () -> {
            if (afterTheFailedStart.get()) {
                holdUpTheFirstCall();
            }
        };

        // When a resume of x starts the live delegate, which throws, and asks it whether it runs, which it never answers
        supplyOnAnotherThread("resume-of-x", () -> model.resumeSubscription("x"));
        assertThat(awaitQuietly(heldUp, 10)).as("whether the live delegate held up an isRunning() call of the resume of x").isTrue();
        // And another call waits for the lock
        CompletableFuture<?> behindIt = waitingCall(behind);

        // Then it gives up
        assertGivesUp(behindIt, "the call behind the isRunning() probe");
    }

    @Test
    void a_shutdown_behind_a_start_of_the_live_delegate_that_does_not_return_and_is_not_ended_by_its_shutdown_throws_IllegalStateException() {
        // Given x and y paused on a stopped model
        stoppedModelWithXAndY();
        // And a live delegate whose start never returns
        liveDelegate.beforeStart = this::holdUpTheFirstCall;

        // When a resume of x starts the live delegate, and a shutdown comes, which shuts the live delegate down at once
        supplyOnAnotherThread("resume-of-x", () -> model.resumeSubscription("x"));
        assertThat(awaitQuietly(heldUp, 10)).as("whether the live delegate held up the start of the resume of x").isTrue();
        CompletableFuture<?> shutdown = waitingCall(Behind.A_SHUTDOWN);

        // Then the shutdown gives up
        assertGivesUp(shutdown, "the shutdown behind the start of the live delegate");
        assertThat(liveDelegate.shutdowns).as("the shutdowns of the live delegate").hasValue(1);
    }

    @ParameterizedTest
    @EnumSource(Behind.class)
    void a_call_behind_a_stop_of_the_live_delegate_that_does_not_return_throws_IllegalStateException(Behind behind) {
        // Given x and y running
        runningModelWithXAndY();
        // And a live delegate whose stop never returns
        liveDelegate.beforeStop = this::holdUpTheFirstCall;

        // When a stop of the model calls it
        onAnotherThread("stop-of-the-model", model::stop);
        assertThat(awaitQuietly(heldUp, 10)).as("whether the live delegate held up the stop of the model").isTrue();
        // And another call waits for the lock
        CompletableFuture<?> behindIt = waitingCall(behind);

        // Then it gives up
        assertGivesUp(behindIt, "the call behind the stop of the live delegate");
    }

    @ParameterizedTest
    @EnumSource(Behind.class)
    void a_call_behind_the_is_paused_question_a_start_asks_the_live_delegate_that_is_not_answered_throws_IllegalStateException(Behind behind) {
        // Given x and y paused on a stopped model
        stoppedModelWithXAndY();
        // And a live delegate that never answers whether x is paused
        liveDelegate.beforeIsPaused = id -> {
            if (id.equals("x")) {
                holdUpTheFirstCall();
            }
        };

        // When a start lists the subscriptions the live delegate holds paused
        onAnotherThread("start-of-the-model", () -> model.start(true));
        assertThat(awaitQuietly(heldUp, 10)).as("whether the live delegate held up the isPaused(x) call of the start").isTrue();
        // And another call waits for the lock
        CompletableFuture<?> behindIt = waitingCall(behind);

        // Then it gives up
        assertGivesUp(behindIt, "the call behind the isPaused(x) call of the start");
    }

    @Test
    void a_resume_of_another_subscription_behind_the_is_paused_question_a_resume_asks_the_live_delegate_that_is_not_answered_throws_IllegalStateException() {
        // Given x and y paused on a stopped model
        stoppedModelWithXAndY();
        // And a live delegate that never answers whether x is paused
        liveDelegate.beforeIsPaused = id -> {
            if (id.equals("x")) {
                holdUpTheFirstCall();
            }
        };

        // When a resume of x asks whether x is paused, to decide whether it starts the model
        supplyOnAnotherThread("resume-of-x", () -> model.resumeSubscription("x"));
        assertThat(awaitQuietly(heldUp, 10)).as("whether the live delegate held up the isPaused(x) call of the resume of x").isTrue();
        // And a resume of y waits for its turn
        CompletableFuture<?> resumeOfY = waitingCall(Behind.A_RESUME_OF_ANOTHER_SUBSCRIPTION);

        // Then the resume of y gives up
        assertGivesUp(resumeOfY, "the resume of y behind the isPaused(x) call of the resume of x");
    }

    @ParameterizedTest
    @EnumSource(Behind.class)
    void a_call_behind_a_shutdown_of_the_live_delegate_that_does_not_return_throws_IllegalStateException(Behind behind) {
        // Given x and y running
        runningModelWithXAndY();
        // And a live delegate whose shutdown never returns
        liveDelegate.beforeShutdown = this::holdUpTheFirstCall;

        // When a shutdown of the model calls it under the lock
        onAnotherThread("first-shutdown-of-the-model", model::shutdown);
        assertThat(awaitQuietly(heldUp, 10)).as("whether the live delegate held up the shutdown of the model").isTrue();
        // And another call waits for the lock
        CompletableFuture<?> behindIt = waitingCall(behind);

        // Then it gives up
        assertGivesUp(behindIt, "the call behind the shutdown of the live delegate");
    }

    private void stoppedModelWithXAndY() {
        runningModelWithXAndY();
        model.stop();
    }

    private void runningModelWithXAndY() {
        assertThat(model.subscribe("x", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(Duration.ofSeconds(10))).as("whether x started").isTrue();
        assertThat(model.subscribe("y", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(Duration.ofSeconds(10))).as("whether y started").isTrue();
    }

    // Holds the first call that gets here until the test is over, and lets every later one through
    private void holdUpTheFirstCall() {
        if (heldUpACall.compareAndSet(false, true)) {
            heldUp.countDown();
            awaitQuietly(release, 60);
        }
    }

    // On a thread that waits for something by the time this returns, so the call is behind the one held up
    private CompletableFuture<?> waitingCall(Behind behind) {
        CompletableFuture<Thread> thread = new CompletableFuture<>();
        CompletableFuture<?> call = switch (behind) {
            case A_SHUTDOWN -> onAnotherThread("shutdown-of-the-model", () -> {
                thread.complete(Thread.currentThread());
                model.shutdown();
            });
            case A_RESUME_OF_ANOTHER_SUBSCRIPTION -> supplyOnAnotherThread("resume-of-y", () -> {
                thread.complete(Thread.currentThread());
                return model.resumeSubscription("y");
            });
        };
        await().atMost(Duration.ofSeconds(10)).until(() -> call.isDone() || (thread.isDone() && isWaiting(thread.getNow(null))));
        return call;
    }

    private static void assertGivesUp(CompletableFuture<?> call, String description) {
        assertThat(endedWithin(call, WITHIN_SECONDS)).as("whether %s ended within %s seconds", description, WITHIN_SECONDS).isTrue();
        assertThat(call).as(description).failsWithin(Duration.ofSeconds(1))
                .withThrowableOfType(ExecutionException.class)
                .havingCause().isInstanceOf(IllegalStateException.class).withMessageContaining("a call into the live delegate");
    }

    private static boolean isWaiting(Thread thread) {
        Thread.State state = thread.getState();
        return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING || state == Thread.State.BLOCKED;
    }

    // Whether the call returned or threw within the bound
    private static boolean endedWithin(CompletableFuture<?> call, long seconds) {
        try {
            call.get(seconds, TimeUnit.SECONDS);
            return true;
        } catch (ExecutionException e) {
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    // Bounded, so a call held up by the test lets the test go on and the assertions report what it did
    private static boolean awaitQuietly(CountDownLatch latch, long seconds) {
        try {
            return latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        CompletableFuture<Void> future = CompletableFuture.runAsync(call, daemonExecutor(name));
        calls.add(future);
        return future;
    }

    private <T> CompletableFuture<T> supplyOnAnotherThread(String name, Supplier<T> call) {
        CompletableFuture<T> future = CompletableFuture.supplyAsync(call, daemonExecutor(name));
        calls.add(future);
        return future;
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
