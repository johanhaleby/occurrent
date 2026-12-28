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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.StartAt;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A {@code pauseSubscription(x)} that returned after a {@code start(true)} found x with no new pause, and before the
 * start took the claim of x to resume it, keeps x paused once the start returns. The live delegate offers no prepared
 * resume, so the start resumes x as read.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupPauseBeforeAStartsResumeTakesTheClaimKeepsTheSubscriptionPausedTest {

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();

    @AfterEach
    void shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_pause_of_x_that_returned_before_the_start_claimed_its_resume_leaves_x_paused_and_x_gets_no_later_event() throws Exception {
        // Given x is paused through the model, and the live delegate holds it paused
        fixture.givenAPausedX(StartAt.now());
        assertThat(fixture.inMemory.isPaused(X)).as("whether the live delegate holds x paused").isTrue();

        // And between the start's pause check of x and its claim of x, x is resumed on the live delegate and paused again through the model
        AtomicBoolean enteredTheGap = new AtomicBoolean();
        AtomicReference<Throwable> pauseInTheGapThrew = new AtomicReference<>();
        fixture.model.runBeforeAStartClaimsAResume(() -> {
            if (enteredTheGap.compareAndSet(false, true)) {
                try {
                    CompletableFuture.runAsync(() -> {
                        fixture.inMemory.resumeSubscription(X);
                        fixture.model.pauseSubscription(X);
                    }, daemonExecutor("pause-of-x-in-the-gap")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    pauseInTheGapThrew.set(e);
                }
            }
        });

        // When a start(true) resumes what the live delegate holds paused
        CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);

        // Then
        assertThat(enteredTheGap).as("whether the start reached its claim of the resume of x").isTrue();
        assertThat(pauseInTheGapThrew.get()).as("what the pause of x made before the start's claim threw").isNull();
        assertThat(fixture.model.isPaused(X)).as("whether x is paused once the start returned").isTrue();
        assertThat(fixture.inMemory.isPaused(X)).as("whether the live delegate holds x paused once the start returned").isTrue();
        String writtenAfterTheStart = fixture.write();
        // Gives a delivery to x 500 ms to arrive
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);
        assertThat(fixture.idsDeliveredToX).as("what x was delivered after the start returned").doesNotContain(writtenAfterTheStart);
    }
}
