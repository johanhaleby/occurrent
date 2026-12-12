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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code resumeSubscription(id)} of a stopped model starts the live delegate, and when that start throws it asks the
 * live delegate's {@code isRunning()} whether the model stays started. A live delegate can hold that question up until
 * it is shut down. A {@code shutdown()} that comes meanwhile shuts the live delegate down without waiting for the model
 * lock, so it returns, and a call of another subscription waiting for the lock ends too.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class StreamCatchupShutdownWhileAFailedResumeStartAsksWhetherTheLiveModelRunsTest {

    private static final long WITHIN_SECONDS = 5;

    enum HeldUp {
        THE_CALL_AFTER_THE_FAILED_START,
        EVERY_CALL
    }

    private final CountDownLatch holdTheIsRunningCall = new CountDownLatch(1);
    private final CountDownLatch isRunningHeldUp = new CountDownLatch(1);
    private final AtomicInteger startsWhenHeldUp = new AtomicInteger(-1);
    private final List<CompletableFuture<?>> calls = new ArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel liveDelegate;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_can_hold_an_is_running_call() {
        inMemory = new InMemorySubscriptionModel();
        liveDelegate = new HookedSubscriptionModel(inMemory);
        model = new StreamCatchupSubscriptionModel(liveDelegate, new InMemoryEventStore(inMemory).withoutStreamPosition(), new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_what_is_held_and_shut_down() {
        holdTheIsRunningCall.countDown();
        calls.forEach(call -> endedWithin(call, 15));
        CompletableFuture<Void> finalShutdown = onAnotherThread("final-shutdown-of-the-model", () -> {
            model.shutdown();
            inMemory.shutdown();
        });
        // A shutdown that hangs or throws is left alone, the assertions of the test have already reported it
        endedWithin(finalShutdown, 30);
    }

    @ParameterizedTest
    @EnumSource(HeldUp.class)
    void a_shutdown_that_comes_while_the_live_delegate_holds_up_the_is_running_call_of_a_failed_resume_start_returns_and_ends_the_calls_behind_it(HeldUp heldUp) {
        // Given x and y paused on a stopped model
        assertThat(model.subscribe("x", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(Duration.ofSeconds(10))).as("whether x started").isTrue();
        assertThat(model.subscribe("y", StartAtTime.beginningOfTime(), e -> {}).waitUntilStarted(Duration.ofSeconds(10))).as("whether y started").isTrue();
        model.stop();
        // And a live delegate whose next start throws, and whose isRunning() is held up until it is shut down
        AtomicBoolean failTheNextStart = new AtomicBoolean(true);
        AtomicBoolean holdUpIsRunning = new AtomicBoolean(heldUp == HeldUp.EVERY_CALL);
        liveDelegate.beforeStart = () -> {
            if (failTheNextStart.getAndSet(false)) {
                holdUpIsRunning.set(true);
                throw new IllegalStateException("injected start failure");
            }
        };
        int startsBefore = liveDelegate.starts.get();
        liveDelegate.beforeIsRunning = () -> {
            if (holdUpIsRunning.get()) {
                startsWhenHeldUp.compareAndSet(-1, liveDelegate.starts.get() - startsBefore);
                isRunningHeldUp.countDown();
                awaitQuietly(holdTheIsRunningCall, 30);
            }
        };
        liveDelegate.beforeShutdown = holdTheIsRunningCall::countDown;

        // When a resume of x starts the live delegate, which throws, and asks it whether it runs
        CompletableFuture<?> resumeOfX = supplyOnAnotherThread("resume-of-x", () -> model.resumeSubscription("x"));
        assertThat(awaitQuietly(isRunningHeldUp, 10)).as("whether the live delegate held up an isRunning() call of the resume of x").isTrue();
        // And a resume of y waits behind it, and a shutdown comes
        CompletableFuture<Thread> resumingY = new CompletableFuture<>();
        CompletableFuture<?> resumeOfY = supplyOnAnotherThread("resume-of-y", () -> {
            resumingY.complete(Thread.currentThread());
            return model.resumeSubscription("y");
        });
        awaitWaitingOrEnded(resumingY, resumeOfY);
        CompletableFuture<Void> shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);

        // Then the shutdown returns, and the resumes of y and x end
        assertThat(endedWithin(shutdown, WITHIN_SECONDS)).as("whether the shutdown returned within %s seconds while the isRunning() call was held up", WITHIN_SECONDS).isTrue();
        assertThat(endedWithin(resumeOfY, WITHIN_SECONDS)).as("whether the resume of y ended within %s seconds of the shutdown", WITHIN_SECONDS).isTrue();
        assertThat(endedWithin(resumeOfX, WITHIN_SECONDS)).as("whether the resume of x ended within %s seconds of the shutdown", WITHIN_SECONDS).isTrue();
        // And the resume of x threw what the start threw, and the call held up was the one made after that start
        assertThat(resumeOfX).as("the resume of x").failsWithin(Duration.ofSeconds(1))
                .withThrowableOfType(ExecutionException.class)
                .havingCause().isInstanceOf(IllegalStateException.class).withMessage("injected start failure");
        assertThat(startsWhenHeldUp).as("the starts of the live delegate when it held up the isRunning() call").hasValue(1);
    }

    // Until the thread waits for something, so the resume of y is behind the resume of x before the shutdown comes
    private static void awaitWaitingOrEnded(CompletableFuture<Thread> thread, CompletableFuture<?> call) {
        await().atMost(Duration.ofSeconds(10)).until(() -> call.isDone() || (thread.isDone() && isWaiting(thread.getNow(null))));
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
