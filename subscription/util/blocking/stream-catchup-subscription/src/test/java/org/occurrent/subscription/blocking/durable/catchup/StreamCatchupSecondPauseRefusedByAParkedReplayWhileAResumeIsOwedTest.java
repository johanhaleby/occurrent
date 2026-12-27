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
 * A second {@code pauseSubscription(x)} refused because an earlier pause already holds x, whose replay is parked, leaves
 * the resume a {@code start(true)} owes x owed. The refusal changed nothing, so it is not the live delegate's refusal of
 * a pause of a paused subscription, which counts as a pause made after the resume and takes it off.
 * <p>
 * The replay of x is parked by the first pause, which reaches the replay a start's turn relaunched before that start
 * publishes the resume it owes, so the first pause finds no resume to take off.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupSecondPauseRefusedByAParkedReplayWhileAResumeIsOwedTest {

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
    void a_second_pause_of_x_refused_since_its_replay_is_parked_by_the_first_pause_leaves_the_resume_a_start_owes_x_owed_and_the_resume_runs_so_x_ends_running_without_a_lost_or_repeated_event() throws Exception {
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

        // And a start(true) relaunches that replay in its turn, and x is paused by a pause that reaches the replay in that turn, before the start owes x its resume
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

        // Hold the claim before the turn ends so the owed relaunch waits while x is paused again.
        try (AbstractCatchupSubscriptionModel.Claim ignored = fixture.model.claim(X)) {
            finishListingPausedSubscriptions.countDown();
            await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.theResumeOwedFor(X)).as("whether the start owes x the resume it left until after its turn").isTrue());
            assertThat(start).as("the start while the claim of x is held").isNotDone();

            Throwable secondPauseThrew = catchThrowable(() -> fixture.model.pauseSubscription(X));

            assertThat(fixture.theResumeOwedFor(X)).as("whether the start still owes x the resume after the refused pause").isTrue();
            assertThat(secondPauseThrew).as("what the second pause of x threw").isInstanceOf(SubscriptionNotRunningException.class);
            assertThat(start).as("the start while the claim of x is held").isNotDone();
        }

        // Once the claim is free, the start resumes x in the order pause, refused pause, start(true).
        start.get(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.theResumeOwedFor(X)).as("whether the start still owes x the resume after it returned").isFalse();
        assertThat(fixture.model.hasParkedReplay(X)).as("whether x still has a parked replay").isFalse();
        assertThat(fixture.model.isPaused(X)).as("whether x is paused").isFalse();
        assertThat(fixture.model.isRunning(X)).as("whether x runs").isTrue();
        // The two events after the stored position are delivered once each, so the resume replays nothing a replay delivered already
        List<String> written = fixture.idsWritten;
        assertThat(fixture.idsDeliveredToX).as("what x was delivered by the replays").containsExactly(written.get(1), written.get(2));
        // The live delegate holds x paused until the replay hands over, so the event is written once it runs and only it can deliver the event
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(fixture.inMemory.isRunning(X)).as("whether the live delegate runs x once the replay handed over").isTrue();
            assertThat(fixture.model.isCatchingUp(X)).as("whether x is still catching up once the replay handed over").isFalse();
        });
        String writtenAfterTheResume = fixture.write();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.idsDeliveredToX).as("what x was delivered live").containsExactly(written.get(1), written.get(2), writtenAfterTheResume));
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
