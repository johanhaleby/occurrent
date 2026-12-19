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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A resume of a subscription whose replay a pause held while the replay was still in its action takes effect as the
 * serial order subscribe, pause, resume says. The resume returns while the held replay is still in its action, runs the
 * replay again once that action has returned, and its handle waits for the handover of that replay, so the subscription
 * ends running and not paused, and the event the held replay was in is delivered again.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupLifecycleResumeWaitingForTheHandoverTest {

    private static final String A = "a";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"));
    private final CatchupSubscriptionModel model = new CatchupSubscriptionModel(live, history);
    private final CountDownLatch leaveTheAction = new CountDownLatch(1);
    private final CountDownLatch leaveTheHandover = new CountDownLatch(1);

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        leaveTheAction.countDown();
        leaveTheHandover.countDown();
        CompletableFuture.runAsync(model::shutdown).get(10, TimeUnit.SECONDS);
    }

    @Test
    void a_resume_that_returns_while_a_replay_a_pause_held_is_still_in_its_action_runs_the_replay_again_and_resumes_the_subscription() throws Exception {
        // Given a replay of a in its action, and a pause of a that holds it there and returns after its wait for the action
        CountDownLatch inTheAction = new CountDownLatch(1);
        CountDownLatch inTheHandover = new CountDownLatch(1);
        AtomicInteger actionCalls = new AtomicInteger();
        AtomicInteger inTheActionNow = new AtomicInteger();
        AtomicInteger mostInTheActionAtOnce = new AtomicInteger();
        live.beforeSubscribe = id -> {
            if (A.equals(id)) {
                inTheHandover.countDown();
                awaitLatch(leaveTheHandover);
            }
        };
        model.subscribe(A, StartAtTime.beginningOfTime(), event -> {
            mostInTheActionAtOnce.accumulateAndGet(inTheActionNow.incrementAndGet(), Math::max);
            try {
                if (actionCalls.incrementAndGet() == 1) {
                    inTheAction.countDown();
                    awaitLatch(leaveTheAction);
                }
            } finally {
                inTheActionNow.decrementAndGet();
            }
        });
        assertThat(inTheAction.await(10, TimeUnit.SECONDS)).as("whether the replay of a reached its action").isTrue();
        model.pauseSubscription(A);
        assertThat(model.isPaused(A)).as("window: whether a reads as paused once the pause returned").isTrue();

        // When a resume of a from another thread returns while the held replay is still in its action
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> model.resumeSubscription(A));
        AtomicReference<@Nullable Subscription> handleOfTheResume = new AtomicReference<>();
        assertThat(catchThrowable(() -> handleOfTheResume.set(resume.get(10, TimeUnit.SECONDS)))).as("what resumeSubscription(a) threw while the held replay was in its action").isNull();
        assertThat(actionCalls).as("window: calls of the action of a when the resume returned, only the one the pause held").hasValue(1);

        // And the held replay leaves its action, and the replay the resume ran again reaches the subscribe of the live model under the handover lock of a
        leaveTheAction.countDown();
        assertThat(inTheHandover.await(10, TimeUnit.SECONDS)).as("whether the replay of a reached the subscribe of the live model").isTrue();
        assertThat(handleOfTheResume.get().waitUntilStarted(Duration.ZERO)).as("window: whether the handle of resumeSubscription(a) answers started while the handover is blocked").isFalse();
        leaveTheHandover.countDown();

        // Then the outcome is that of subscribe, pause and resume in that order, so the handle of the resume starts, and a runs and is not paused
        assertThat(handleOfTheResume.get().waitUntilStarted(WAIT)).as("whether the handle of resumeSubscription(a) answers started").isTrue();
        assertThat(model.isPaused(A)).as("whether a is paused after the subscribe, the pause and the resume ran in that order").isFalse();
        assertThat(model.isRunning(A)).as("whether a runs after the subscribe, the pause and the resume ran in that order").isTrue();
        assertThat(actionCalls).as("calls of the action of a, the one the pause held and the one of the replay the resume ran again").hasValue(2);
        assertThat(mostInTheActionAtOnce).as("calls of the action of a at once, so the replay the resume ran again waited for the held one").hasValue(1);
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
