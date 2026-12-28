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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A {@code start(true)} that finds the claim of x taken owes x the resume that relaunches its parked replay after its
 * turn. A {@code pauseSubscription(x)} refused because that replay is parked doesn't take that resume off. Once the claim
 * is free, the start relaunches the replay and returns, x runs, and each event after the stored position of x reaches x
 * once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupPauseRefusedByAParkedReplayLeavesTheOwedResumeOwedTest {

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();
    private final CountDownLatch replayInTheAction = new CountDownLatch(1);
    private final CountDownLatch actionMayReturn = new CountDownLatch(1);

    @AfterEach
    void release_the_replay_and_shut_down() throws Exception {
        actionMayReturn.countDown();
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_pause_of_x_refused_since_its_replay_is_parked_leaves_the_resume_a_start_owes_x_owed_and_the_resume_runs_so_x_ends_running_without_a_lost_or_repeated_event() throws Exception {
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

        CompletableFuture<Void> start;
        // And a start(true) that finds the claim of x taken, so it owes x the resume that relaunches the parked replay
        try (AbstractCatchupSubscriptionModel.Claim ignored = fixture.model.claim(X)) {
            start = CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("start-of-the-model"));
            await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.theResumeOwedFor(X)).as("whether the start owes x the resume it left until after its turn").isTrue());
            assertThat(start).as("the start while the claim of x is held").isNotDone();

            // When x is paused while its replay is parked
            Throwable pauseThrew = catchThrowable(() -> fixture.model.pauseSubscription(X));

            // Then the pause is refused and the resume stays owed
            assertThat(pauseThrew).as("what the pause of x threw").isInstanceOf(SubscriptionNotRunningException.class);
            assertThat(fixture.theResumeOwedFor(X)).as("whether the start still owes x the resume after the refused pause").isTrue();
            assertThat(fixture.model.hasParkedReplay(X)).as("whether the replay of x is still parked").isTrue();
            assertThat(start).as("the start while the claim of x is held").isNotDone();
        }

        // Once the claim is free, the start relaunches the replay and returns
        start.get(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.theResumeOwedFor(X)).as("whether the start still owes x the resume after it returned").isFalse();
        assertThat(fixture.model.hasParkedReplay(X)).as("whether x still has a parked replay").isFalse();
        assertThat(fixture.model.isPaused(X)).as("whether x is paused").isFalse();
        assertThat(fixture.model.isRunning(X)).as("whether x runs").isTrue();
        // The relaunched replay delivers on its own thread, and each of the two events after the stored position reaches x once
        List<String> written = fixture.idsWritten;
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.idsDeliveredToX).as("what x was delivered by the replays").containsExactly(written.get(1), written.get(2)));
        // The live delegate holds x paused until the replay hands over, so the event is written once it runs and only it can deliver the event
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(fixture.inMemory.isRunning(X)).as("whether the live delegate runs x once the replay handed over").isTrue();
            assertThat(fixture.model.isCatchingUp(X)).as("whether x is still catching up once the replay handed over").isFalse();
        });
        String writtenAfterTheHandover = fixture.write();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.idsDeliveredToX).as("what x was delivered live").containsExactly(written.get(1), written.get(2), writtenAfterTheHandover));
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
