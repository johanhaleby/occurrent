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
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.X;

/**
 * A {@code start(true)} owes the resume of x to the subscription its turn listed. Once x is cancelled and made again
 * paused, the resume is no longer owed, so the replacement stays paused and is never opened in the live delegate, while
 * the resume of y the same start owes goes on.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupStartOwedResumeOfAReplacedSubscriptionTest {

    private static final String Y = "y";
    private static final Duration LONG_ENOUGH_FOR_A_RESUME_TO_ACT = Duration.ofSeconds(2);

    private final OwedResumeDispatcherFixture fixture = new OwedResumeDispatcherFixture();
    private final List<String> deliveredToY = new CopyOnWriteArrayList<>();

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_resume_owed_to_x_opens_nothing_once_x_is_cancelled_and_made_again_paused_while_y_is_resumed() throws Exception {
        // Given y handed over to the live delegate, x paused, and a start that owes both the resume, held in its read of x
        fixture.model.subscribe(Y, StartAtTime.beginningOfTime(), event -> deliveredToY.add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.live.isRunning(Y)).as("whether y runs in the live delegate").isTrue());
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> start = fixture.aStartThatOwesTheResumeOfX();

        // When x is cancelled and made again paused while the read is held, and the read then answers
        fixture.model.cancelSubscription(X);
        fixture.model.subscribePaused(X, null, StartAt.now(), event -> fixture.delivered.add("replacement-" + event.getId()));
        int opensOfTheReplacement = fixture.live.opensOf(X);
        fixture.storage.release.countDown();

        // Then the start returns, y runs and gets a live event, and the replacement of x is never opened and stays paused
        assertThat(start).as("the start once the read of x answered").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.live.isRunning(Y)).as("whether y runs after the start").isTrue());
        fixture.publish("live-1");
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToY).as("the events y got").contains("live-1"));
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(fixture.live.opensOf(X)).as("the opens of x in the live delegate since its replacement was made").isEqualTo(opensOfTheReplacement);
            assertThat(fixture.model.isPaused(X)).as("whether the replacement of x stays paused").isTrue();
            assertThat(fixture.delivered).as("the events the replacement of x got").isEmpty();
        });
    }
}
