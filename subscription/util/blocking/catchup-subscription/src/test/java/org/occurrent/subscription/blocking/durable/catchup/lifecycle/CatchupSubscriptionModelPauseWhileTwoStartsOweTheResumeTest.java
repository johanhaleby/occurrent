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

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;

/**
 * Two {@code start(true)} calls of the dispatcher owe a paused x a resume each. The first one's resume is held in its
 * read of x, and the second one's fails before it opens anything, as the live model refuses it. A pause of x made then
 * sees the resume the first start still owes, so it doesn't throw that x is paused already, and it withdraws that
 * resume, so x stays paused and unopened once the held read answers.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelPauseWhileTwoStartsOweTheResumeTest {

    private final OwedResumeDispatcherFixture fixture = new OwedResumeDispatcherFixture();

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_pause_made_after_one_of_two_owed_resumes_failed_sees_the_other_and_x_stays_paused() throws Exception {
        // Given x is paused, a start owes it the resume held in its read of x, and a second start owes it a resume the live model refuses
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> heldStart = fixture.aStartThatOwesTheResumeOfX();
        int opensBefore = fixture.live.opensOf(X);
        IllegalStateException refused = new IllegalStateException("the live model refused the resume of x on purpose");
        AtomicBoolean refusedOnce = new AtomicBoolean();
        List<String> resumesAsked = new CopyOnWriteArrayList<>();
        fixture.live.beforeResumeOf = id -> {
            resumesAsked.add(id);
            if (X.equals(id) && refusedOnce.compareAndSet(false, true)) {
                throw refused;
            }
        };
        CompletableFuture<Void> failedStart = CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("second-start-of-the-model"));
        assertThat(failedStart).as("the second start, whose owed resume of x the live model refused").failsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resumesAsked).as("the resumes the live model was asked for, the refused one of the second start").containsExactly(X);

        // When x is paused
        Throwable pauseThrew = catchThrowable(() -> fixture.model.pauseSubscription(X));

        // Then the pause doesn't throw, and once the held read answers the first start resumes nothing and x stays paused
        assertThat(pauseThrew).as("what the pause of x made while the first start still owes it the resume threw").isNull();
        fixture.storage.release.countDown();
        assertThat(heldStart).as("the first start once its owed resume of x has run").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resumesAsked).as("the resumes the live model was asked for once the first start returned").containsExactly(X);
        assertThat(fixture.live.opensOf(X)).as("the opens of x in the live model since the first start").isEqualTo(opensBefore);
        assertThat(fixture.model.isPaused(X)).as("whether x stays paused once both starts have returned").isTrue();
    }
}
