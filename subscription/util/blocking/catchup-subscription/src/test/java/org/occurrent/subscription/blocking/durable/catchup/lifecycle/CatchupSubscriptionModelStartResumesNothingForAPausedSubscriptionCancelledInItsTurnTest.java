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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A {@code start(true)} of the dispatcher lists a paused x whose cancel is under way, and that cancel returns inside the
 * start's turn, so x has neither a record nor a parked replay as the turn ends. The start owes x nothing, so it returns
 * without throwing, and the live model gets no resume of x.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelStartResumesNothingForAPausedSubscriptionCancelledInItsTurnTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 10;

    private final ControllableLiveModel live = new ControllableLiveModel();
    private final CatchupSubscriptionModel model = new CatchupSubscriptionModel(live, new GatedHistory(cloudEvent("1")));

    @AfterEach
    void shut_down() throws Exception {
        CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_start_true_resumes_nothing_for_a_paused_subscription_a_cancel_removed_inside_its_turn() throws Exception {
        // Given x is paused, and a cancel of x held in the live model, released by the live start of a start(true) that waits there for the cancel to return
        model.subscribe(X, null, StartAt.now(), event -> {
        });
        model.pauseSubscription(X);
        assertThat(model.isPaused(X)).as("whether x is paused before the start").isTrue();
        CountDownLatch cancelInTheLiveModel = new CountDownLatch(1);
        CountDownLatch releaseTheCancel = new CountDownLatch(1);
        CountDownLatch cancelReturned = new CountDownLatch(1);
        AtomicBoolean cancelReturnedInTheStartTurn = new AtomicBoolean();
        List<String> resumesInTheLiveModel = new CopyOnWriteArrayList<>();
        live.beforeCancel = id -> {
            if (X.equals(id)) {
                cancelInTheLiveModel.countDown();
                awaitLatch(releaseTheCancel);
            }
        };
        live.afterTheStartWithoutResuming = () -> {
            releaseTheCancel.countDown();
            cancelReturnedInTheStartTurn.set(awaitLatch(cancelReturned));
        };
        live.beforeResumeOf = resumesInTheLiveModel::add;
        CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> {
            model.cancelSubscription(X);
            cancelReturned.countDown();
        }, daemonExecutor("cancel-of-x"));
        assertThat(cancelInTheLiveModel.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the cancel of x reached the live model").isTrue();

        // When the model is started with its subscriptions resumed
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-true"));

        // Then the cancel returned inside the start's turn, the start returns without throwing, and the live model got no resume of x
        assertThat(cancel).as("the cancel of x").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(cancelReturnedInTheStartTurn.get()).as("whether the cancel of x returned inside the start's turn").isTrue();
        assertThat(start).as("the start(true) whose turn the cancel of the paused x returned in").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resumesInTheLiveModel).as("the resumes the live model got").doesNotContain(X);
        assertThat(model.isRunning(X)).as("whether x runs").isFalse();
        assertThat(model.isPaused(X)).as("whether x is paused").isFalse();
    }

    private static boolean awaitLatch(CountDownLatch latch) {
        try {
            return latch.await(BOUND_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
