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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * Two {@code start(true)} calls owe a paused x a resume each. The first one's resume is held in its read of x, and the
 * second one's fails before it opens anything, as the live delegate refuses it. A pause of x made then sees the resume
 * the first start still owes, so it doesn't throw that x is paused already, and it withdraws that resume, so x stays
 * paused once the held read answers.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupPauseWhileTwoStartsOweTheResumeTest {

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_pause_made_after_one_of_two_owed_resumes_failed_sees_the_other_and_x_stays_paused() throws Exception {
        // Given x is paused, a start owes it the resume held in its read of x, and a second start owes it a resume the live delegate refuses
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> heldStart = fixture.aStartThatOwesTheResumeOfX();
        IllegalStateException refused = new IllegalStateException("the live delegate refused the resume of x on purpose");
        AtomicBoolean refusedOnce = new AtomicBoolean();
        fixture.wrapped.beforeResume = () -> {
            if (refusedOnce.compareAndSet(false, true)) {
                throw refused;
            }
        };
        CompletableFuture<Void> failedStart = CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("second-start-of-the-model"));
        assertThat(failedStart).as("the second start, whose owed resume of x the live delegate refused").failsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.wrapped.resumed).as("the resumes the live delegate got, the refused one of the second start").containsExactly(X);

        // When x is paused
        Throwable pauseThrew = catchThrowable(() -> fixture.model.pauseSubscription(X));

        // Then the pause doesn't throw, and once the held read answers the first start resumes nothing and x stays paused
        assertThat(pauseThrew).as("what the pause of x made while the first start still owes it the resume threw").isNull();
        fixture.storage.release.countDown();
        assertThat(heldStart).as("the first start once its owed resume of x has run").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.wrapped.resumed).as("the resumes the live delegate got once the first start returned").containsExactly(X);
        assertThat(fixture.model.isPaused(X)).as("whether x stays paused once both starts have returned").isTrue();
    }
}
