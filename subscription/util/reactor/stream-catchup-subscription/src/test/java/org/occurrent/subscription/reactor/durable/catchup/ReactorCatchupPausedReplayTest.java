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

package org.occurrent.subscription.reactor.durable.catchup;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.reactor.durable.catchup.ReactorCatchupPausedTakeOverReplayTest.GatedHistory;
import org.occurrent.subscription.reactor.durable.catchup.ReactorCatchupPausedTakeOverReplayTest.RecordingAction;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.reactor.durable.catchup.ReactorCatchupSubscriptionIdsThrowTest.awaitNoReplayInFlight;

/**
 * Once a pause returned, the replay that {@code subscribe} or a resume started calls the action for no event until the
 * pause is cleared. After that every event arrives once and in order.
 */
@DisplayName("ReactorCatchupPausedReplay")
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupPausedReplayTest {
    private static final String ID = "a";
    private static final Duration DEADLINE = Duration.ofSeconds(10);

    private final GatedHistory history = new GatedHistory();
    private final RecordingAction action = new RecordingAction();

    @Test
    void a_pause_of_a_replay_that_subscribe_started_delivers_nothing_until_resume() throws Exception {
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(new IntrospectableLosingLiveStartModel(), history);
        try {
            // Given a replay started by subscribe whose history read is blocked
            history.append("e1", "e2", "e3");
            history.hold("e1");
            subscribeFromTheBeginning(catchup);
            history.awaitRead("e1");

            // When the subscription is paused, and the read is then released and the replay has run as far as it can
            catchup.pauseSubscription(ID);
            releaseAndLetTheReplayRun("e1");
            boolean reachedTheHeldEvent = history.handedToTheReplay("e1");
            List<String> whilePaused = List.copyOf(action.received);
            Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(DEADLINE));
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(reachedTheHeldEvent).as("whether the replay was handed e1 while paused").isTrue(),
                    () -> assertThat(whilePaused).as("events delivered after the pause returned and before the resume").isEmpty(),
                    () -> assertThat(resume).as("what the resume throws").isNull(),
                    () -> assertThat(action.received).as("events delivered in all").containsExactly("e1", "e2", "e3")
            );
        } finally {
            history.releaseAll();
            catchup.shutdown();
        }
    }

    @Test
    void a_pause_of_a_replay_that_a_resume_started_delivers_nothing_until_the_next_resume() throws Exception {
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(new IntrospectableLosingLiveStartModel(), history);
        try {
            // Given a replay that a stop parked and a resume runs again, whose history read is blocked
            history.append("e1", "e2", "e3");
            history.hold("e1");
            subscribeFromTheBeginning(catchup);
            history.awaitRead("e1");
            catchup.stop();
            // A new gate, so the read awaited and released below is the one of the replay the resume starts
            history.hold("e1");
            catchup.resumeSubscription(ID);
            history.awaitRead("e1");

            // When the subscription is paused, and the read is then released and the replay has run as far as it can
            catchup.pauseSubscription(ID);
            releaseAndLetTheReplayRun("e1");
            boolean reachedTheHeldEvent = history.handedToTheReplay("e1");
            List<String> whilePaused = List.copyOf(action.received);
            Throwable resume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(DEADLINE));
            awaitNoReplayInFlight(catchup);

            // Then
            assertAll(
                    () -> assertThat(reachedTheHeldEvent).as("whether the resumed replay was handed e1 while paused").isTrue(),
                    () -> assertThat(whilePaused).as("events delivered after the pause returned and before the resume").isEmpty(),
                    () -> assertThat(resume).as("what the resume throws").isNull(),
                    () -> assertThat(action.received).as("events delivered in all").containsExactly("e1", "e2", "e3")
            );
        } finally {
            history.releaseAll();
            catchup.shutdown();
        }
    }

    private void subscribeFromTheBeginning(ReactorStreamCatchupSubscriptionModel catchup) {
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
    }

    // The replay runs on the releasing thread until it has to wait, so once that thread ended the replay has either
    // held the event back or called the action for everything it was going to
    private void releaseAndLetTheReplayRun(String eventId) throws InterruptedException {
        Thread release = new Thread(() -> history.release(eventId), "release-" + eventId);
        release.setDaemon(true);
        release.start();
        release.join(DEADLINE.toMillis());
        assertThat(release.isAlive()).as("whether the replay still runs on the thread that released " + eventId).isFalse();
    }
}
