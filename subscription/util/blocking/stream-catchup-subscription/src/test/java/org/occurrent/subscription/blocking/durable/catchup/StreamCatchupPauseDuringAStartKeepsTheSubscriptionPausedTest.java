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

import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionNotRunningException;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A {@code pauseSubscription(x)} made in the turn of a {@code start(true)}, after the start relaunched the parked replay
 * of x, keeps x paused once the start returns. The start owes x no resume, the replay of x stays parked, a second pause
 * of x is refused with {@link SubscriptionNotRunningException}, and each event after the stored position of x reaches x
 * once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupPauseDuringAStartKeepsTheSubscriptionPausedTest {

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();
    private volatile CountDownLatch replayInTheAction = new CountDownLatch(1);
    private volatile CountDownLatch actionMayReturn = new CountDownLatch(1);
    private final CountDownLatch firstPauseReturned = new CountDownLatch(1);
    private final CountDownLatch finishListingPausedSubscriptions = new CountDownLatch(1);

    @AfterEach
    void release_the_replay_and_the_read_and_shut_down() throws Exception {
        actionMayReturn.countDown();
        finishListingPausedSubscriptions.countDown();
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_pause_of_x_made_while_a_start_runs_leaves_x_paused_with_no_resume_owed_and_no_repeated_event_after_a_second_pause_of_x_is_refused() throws Exception {
        // Given x is paused, and a resume of it replays from its stored position, stopped while it delivers its first event, so its replay is parked half way
        fixture.model.subscribe(X, null, StartAt.dynamic(() -> fixture.xResumesFromTheBeginning.get() ? StartAtTime.beginningOfTime() : null), this::holdTheReplayInTheAction);
        fixture.model.pauseSubscription(X);
        fixture.givenXWhoseResumeReplaysFromItsStoredPosition();
        CompletableFuture.runAsync(() -> fixture.model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(replayInTheAction.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay the resume of x started is in the action of x").isTrue();
        // The stop gives up on the action it waits for after a second
        CompletableFuture.runAsync(fixture.model::stopReplay, daemonExecutor("stop-of-the-replay")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        actionMayReturn.countDown();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.model.hasParkedReplay(X)).as("whether the replay of x parked itself on the stop").isTrue());

        // And a start(true) relaunches that replay in its turn, and a pause of x made in that turn reaches the replay
        replayInTheAction = new CountDownLatch(1);
        actionMayReturn = new CountDownLatch(1);
        AtomicBoolean pausedInTheTurn = new AtomicBoolean();
        AtomicReference<Throwable> pauseInTheTurnThrew = new AtomicReference<>();
        fixture.wrapped.beforeIsPaused = id -> {
            if (listsTheSubscriptionsTheLiveDelegateHoldsPaused() && pausedInTheTurn.compareAndSet(false, true)) {
                try {
                    assertThat(replayInTheAction.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay the turn relaunched is in the action of x").isTrue();
                    CompletableFuture.runAsync(() -> fixture.model.pauseSubscription(X), daemonExecutor("pause-of-x-in-the-turn")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    pauseInTheTurnThrew.set(e);
                } finally {
                    firstPauseReturned.countDown();
                }
                HookedSubscriptionModel.awaitLatch(finishListingPausedSubscriptions);
            }
        };
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(firstPauseReturned.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("the first pause returns during the start's turn").isTrue();
        assertThat(pauseInTheTurnThrew.get()).as("what the pause made in the turn of the start threw").isNull();
        actionMayReturn.countDown();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.model.hasParkedReplay(X)).as("whether the replay the turn relaunched parked itself on the pause made in the turn").isTrue());

        // The start is still in its turn when x is paused again
        Throwable secondPauseThrew = catchThrowable(() -> fixture.model.pauseSubscription(X));

        assertThat(secondPauseThrew).as("what the second pause of x threw").isInstanceOf(SubscriptionNotRunningException.class);
        assertThat(start).as("the start while it is held in its turn").isNotDone();

        finishListingPausedSubscriptions.countDown();
        start.get(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.theResumeOwedFor(X)).as("whether the start owes x a resume after it returned").isFalse();
        assertThat(fixture.model.hasParkedReplay(X)).as("whether the replay of x is still parked").isTrue();
        assertThat(fixture.model.isPaused(X)).as("whether x is paused").isTrue();
        assertThat(fixture.model.isRunning(X)).as("whether x runs").isFalse();
        // Each of the two events after the stored position reached x once
        List<String> written = fixture.idsWritten;
        assertThat(fixture.idsDeliveredToX).as("what x was delivered by the replays").containsExactly(written.get(1), written.get(2));
    }

    // The turn of a start lists them after it relaunched the parked replays and before it publishes the resumes it owes
    private static boolean listsTheSubscriptionsTheLiveDelegateHoldsPaused() {
        return StackWalker.getInstance().walk(frames -> {
            List<String> methods = frames.map(StackWalker.StackFrame::getMethodName).toList();
            return methods.contains("subscriptionsTheLiveDelegateHoldsPaused") && !methods.contains("readBeforeTheTurn");
        });
    }

    private void holdTheReplayInTheAction(CloudEvent event) {
        fixture.idsDeliveredToX.add(event.getId());
        replayInTheAction.countDown();
        try {
            actionMayReturn.await(BOUND_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
