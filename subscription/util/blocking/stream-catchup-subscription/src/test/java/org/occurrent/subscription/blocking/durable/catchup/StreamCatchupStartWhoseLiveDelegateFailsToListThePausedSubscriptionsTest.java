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
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A {@code start(true)} whose live delegate throws while the start lists the subscriptions it holds paused, before the
 * turn and in it. The start reads nothing before the turn, starts the live delegate and relaunches the parked replays in
 * its turn, and then throws the failure of the listing in the turn.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupStartWhoseLiveDelegateFailsToListThePausedSubscriptionsTest {

    // a is the fixture's x, whose resume replays from the position stored for it
    private static final String A = X;
    private static final String B = "b";
    private static final String UNAVAILABLE = "The live delegate is unavailable";
    // Replays from position 1, after the beginning
    private static final Checkpoint STORED_FOR_B = new StringBasedCheckpoint(CatchupCheckpoints.format(1, 1, 3, new StringBasedCheckpoint("token-1")));

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();
    private final CopyOnWriteArrayList<String> idsDeliveredToB = new CopyOnWriteArrayList<>();
    private final AtomicBoolean bResumesFromItsStoredPosition = new AtomicBoolean();
    private final AtomicBoolean listingFails = new AtomicBoolean();
    private final AtomicInteger listingFailures = new AtomicInteger();
    private final AtomicBoolean holdsTheFirstEventOfA = new AtomicBoolean(true);
    private final CountDownLatch replayOfAInTheAction = new CountDownLatch(1);
    private final CountDownLatch actionOfAMayReturn = new CountDownLatch(1);

    @AfterEach
    void release_the_action_of_a_and_shut_down() throws Exception {
        actionOfAMayReturn.countDown();
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_start_whose_live_delegate_fails_to_list_the_paused_subscriptions_starts_the_live_delegate_and_relaunches_the_parked_replay_before_it_throws_the_failure() throws Exception {
        // Given a has a parked replay, b is paused in the live delegate, and the model is stopped
        givenAParkedReplayOfAAndAPausedBInAStoppedModel();
        int liveStartsBefore = fixture.wrapped.starts.get();

        // When the live delegate throws on every listing of the subscriptions it holds paused during a start(true)
        listingFails.set(true);
        Throwable startThrew = startResumingAutomatically();
        listingFails.set(false);

        // Then the start throws the failure of the listing
        assertThat(startThrew).as("what the start threw").isInstanceOf(IllegalStateException.class).hasMessage(UNAVAILABLE);
        // And it started the live delegate in its turn
        assertThat(fixture.wrapped.starts.get()).as("the starts of the live delegate").isEqualTo(liveStartsBefore + 1);
        assertThat(fixture.inMemory.isRunning()).as("whether the live delegate runs").isTrue();
        assertThat(listingFailures.get()).as("the times the live delegate threw, for a and b in the listing before the turn and the one in it").isEqualTo(4);
        // And it relaunched the parked replay of a, which hands over to the live delegate, so a is delivered an event written after the start
        assertThat(fixture.model.hasParkedReplay(A)).as("whether a still has a parked replay").isFalse();
        await().atMost(BOUND_SECONDS, SECONDS).untilAsserted(() -> {
            assertThat(fixture.inMemory.isRunning(A)).as("whether the live delegate runs a once the replay handed over").isTrue();
            assertThat(fixture.model.isCatchingUp(A)).as("whether a is still catching up once the replay handed over").isFalse();
        });
        String writtenAfterTheStart = fixture.write();
        await().atMost(BOUND_SECONDS, SECONDS).untilAsserted(() -> assertThat(fixture.idsDeliveredToX).as("what a was delivered").contains(writtenAfterTheStart));
        // And b is still paused, since the turn could not list it
        assertThat(fixture.model.isPaused(B)).as("whether b is paused").isTrue();
        assertThat(idsDeliveredToB).as("what b was delivered").isEmpty();
    }

    @Test
    void a_start_after_the_start_whose_live_delegate_failed_to_list_the_paused_subscriptions_resumes_b_from_its_stored_position() throws Exception {
        // Given a has a parked replay, b is paused in the live delegate, and a start(true) of the stopped model threw since
        // its live delegate threw on every listing of the subscriptions it holds paused
        givenAParkedReplayOfAAndAPausedBInAStoppedModel();
        listingFails.set(true);
        assertThat(startResumingAutomatically()).as("what the start whose listing failed threw").isInstanceOf(IllegalStateException.class).hasMessage(UNAVAILABLE);
        listingFails.set(false);

        // When the model is started again, resuming what it holds paused
        Throwable secondStartThrew = startResumingAutomatically();

        // Then b resumes from its stored position, so it is delivered the two events after that position, and an event written after the start
        assertThat(secondStartThrew).as("what the second start threw").isNull();
        List<String> written = fixture.idsWritten;
        await().atMost(BOUND_SECONDS, SECONDS).untilAsserted(() -> assertThat(idsDeliveredToB).as("what the replay of b delivered").containsExactly(written.get(1), written.get(2)));
        assertThat(fixture.model.isPaused(B)).as("whether b is paused").isFalse();
        // The live delegate holds b paused until the replay hands over, so the event is written once it runs and only it can deliver the event
        await().atMost(BOUND_SECONDS, SECONDS).untilAsserted(() -> {
            assertThat(fixture.inMemory.isRunning(B)).as("whether the live delegate runs b once the replay handed over").isTrue();
            assertThat(fixture.model.isCatchingUp(B)).as("whether b is still catching up once the replay handed over").isFalse();
        });
        String writtenAfterTheStart = fixture.write();
        await().atMost(BOUND_SECONDS, SECONDS).untilAsserted(() -> assertThat(idsDeliveredToB).as("what b was delivered").containsExactly(written.get(1), written.get(2), writtenAfterTheStart));
    }

    // a has a replay parked after its first event, b is paused in the live delegate with a position stored for it, and
    // the model is stopped. The live delegate throws on isPaused(..) inside a listing while listingFails is set
    private void givenAParkedReplayOfAAndAPausedBInAStoppedModel() throws Exception {
        fixture.model.subscribe(A, null, StartAt.dynamic(() -> fixture.xResumesFromTheBeginning.get() ? StartAtTime.beginningOfTime() : null), this::holdTheFirstEventOfA);
        fixture.model.pauseSubscription(A);
        fixture.givenXWhoseResumeReplaysFromItsStoredPosition();
        CompletableFuture.runAsync(() -> fixture.model.resumeSubscription(A), daemonExecutor("resume-of-a"));
        assertThat(replayOfAInTheAction.await(BOUND_SECONDS, SECONDS)).as("whether the replay the resume of a started is in the action of a").isTrue();
        // The stop gives up on the action it waits for after a second
        CompletableFuture.runAsync(fixture.model::stopReplay, daemonExecutor("stop-of-the-replay")).get(BOUND_SECONDS, SECONDS);
        actionOfAMayReturn.countDown();
        await().atMost(BOUND_SECONDS, SECONDS).untilAsserted(() -> assertThat(fixture.model.hasParkedReplay(A)).as("whether the replay of a parked itself on the stop").isTrue());

        fixture.model.subscribe(B, null, StartAt.dynamic(() -> bResumesFromItsStoredPosition.get() ? StartAtTime.beginningOfTime() : null), event -> idsDeliveredToB.add(event.getId()));
        fixture.model.pauseSubscription(B);
        fixture.storage.save(B, STORED_FOR_B);
        bResumesFromItsStoredPosition.set(true);

        fixture.model.stop();
        assertThat(fixture.model.hasParkedReplay(A)).as("whether a still has a parked replay after the stop").isTrue();
        fixture.wrapped.beforeIsPaused = id -> {
            if (listingFails.get() && listsTheSubscriptionsTheLiveDelegateHoldsPaused()) {
                listingFailures.incrementAndGet();
                throw new IllegalStateException(UNAVAILABLE);
            }
        };
    }

    private Throwable startResumingAutomatically() {
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("start-of-the-model"));
        Throwable threw = catchThrowable(() -> start.get(BOUND_SECONDS, SECONDS));
        return threw instanceof ExecutionException ? threw.getCause() : threw;
    }

    // Both the start's listing before the turn and the one in its turn
    private static boolean listsTheSubscriptionsTheLiveDelegateHoldsPaused() {
        return StackWalker.getInstance().walk(frames -> frames.map(StackWalker.StackFrame::getMethodName).anyMatch("subscriptionsTheLiveDelegateHoldsPaused"::equals));
    }

    private void holdTheFirstEventOfA(CloudEvent event) {
        fixture.idsDeliveredToX.add(event.getId());
        if (holdsTheFirstEventOfA.compareAndSet(true, false)) {
            replayOfAInTheAction.countDown();
            try {
                actionOfAMayReturn.await(BOUND_SECONDS, SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
