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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A {@code start(true)} whose turn runs after a {@code stop()} marked a resume of x that the live delegate opened, and
 * before the resume has paused x again for that stop, owes x a resume that runs once the opening is over. The live
 * delegate doesn't hold x paused then, so only that debt makes x run and get a live event.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupLifecycleStartAfterAStopMarkedAnOpeningResumeTest {

    private static final String X = "x";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"));
    private final CatchupSubscriptionModel model = new CatchupSubscriptionModel(live, history);
    private final CountDownLatch liveResumeOfXHeld = new CountDownLatch(1);
    private final CountDownLatch liveResumeOfXReleased = new CountDownLatch(1);
    private final CountDownLatch livePauseOfXHeld = new CountDownLatch(1);
    private final CountDownLatch livePauseOfXReleased = new CountDownLatch(1);
    private final AtomicInteger eventsOfX = new AtomicInteger();

    @BeforeEach
    void hold_x_paused_by_a_live_delegate_whose_resume_of_x_waits_for_a_latch() {
        model.subscribe(X, null, StartAt.now(), event -> eventsOfX.incrementAndGet());
        model.pauseSubscription(X);
        assertThat(model.isPaused(X)).as("whether x is held paused before the test starts").isTrue();
        live.beforeResumeOf = id -> {
            if (X.equals(id)) {
                liveResumeOfXHeld.countDown();
                awaitLatch(liveResumeOfXReleased);
            }
        };
        live.beforePause = id -> {
            if (X.equals(id)) {
                livePauseOfXHeld.countDown();
                awaitLatch(livePauseOfXReleased);
            }
        };
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        liveResumeOfXReleased.countDown();
        livePauseOfXReleased.countDown();
        CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(10, TimeUnit.SECONDS);
    }

    @Test
    void a_start_true_made_after_a_stop_marked_the_resume_of_x_that_the_live_delegate_holds_runs_x_once_the_resume_is_released() throws Exception {
        // Given a resume of x that the live delegate holds, a stop that returned and marked it, and a live delegate that then runs x
        // but whose pause of x, which the mark makes the resume ask for, is held, so x reads as running when start(true) runs its turn
        CompletableFuture<?> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(liveResumeOfXHeld.await(10, TimeUnit.SECONDS)).as("whether the live delegate was asked to resume x").isTrue();
        CompletableFuture.runAsync(model::stop, daemonExecutor("stop-of-the-model")).get(WAIT.toSeconds(), TimeUnit.SECONDS);
        assertThat(model.isRunning()).as("whether the model runs after the stop").isFalse();
        liveResumeOfXReleased.countDown();
        assertThat(livePauseOfXHeld.await(10, TimeUnit.SECONDS)).as("whether the live delegate was asked to pause x again for the stop").isTrue();

        // When start(true) runs its turn while the pause is held, and the live delegate then lets the pause go on
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        try {
            start.get(2, TimeUnit.SECONDS);
        } catch (TimeoutException ignored) {
            // The resume start(true) owes for x waits for the claim the held resume has, and runs once it is released
        }
        livePauseOfXReleased.countDown();
        start.get(30, TimeUnit.SECONDS);
        resume.get(30, TimeUnit.SECONDS);

        // Then x runs, and gets an event the live delegate publishes
        try {
            await().atMost(WAIT).until(() -> model.isRunning(X) && !model.isPaused(X));
        } catch (ConditionTimeoutException ignored) {
            // The assertions below say which of the two did not hold
        }
        assertThat(model.isRunning()).as("whether the model runs after the start(true)").isTrue();
        assertThat(model.isRunning(X)).as("whether x runs after the start(true) and the released resume").isTrue();
        assertThat(model.isPaused(X)).as("whether x is paused after the start(true) and the released resume").isFalse();
        live.publish(cloudEvent("live-1"));
        try {
            await().atMost(WAIT).until(() -> eventsOfX.get() > 0);
        } catch (ConditionTimeoutException ignored) {
            // The assertion below says that x got no event
        }
        assertThat(eventsOfX.get()).as("the events x got after the start(true) and the released resume").isEqualTo(1);
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
