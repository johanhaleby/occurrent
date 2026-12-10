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

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;

/**
 * A {@code start(true)} of the dispatcher owes x the resume its turn listed, and runs it once its read of x answers. A
 * {@code stop()} or a {@code shutdown()} that comes after the turn and before that resume runs comes after the start in
 * every serial order, so the resume must change nothing once the read answers: x is not opened in the live delegate and
 * stays paused.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupStartOwedResumeSupersededTest {

    private static final Duration LONG_ENOUGH_FOR_A_RESUME_TO_ACT = Duration.ofSeconds(2);

    private final OwedResumeDispatcherFixture fixture = new OwedResumeDispatcherFixture();

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_stop_made_after_the_turn_and_before_the_owed_resume_of_x_runs_leaves_x_paused_and_unopened() throws Exception {
        // Given x paused, and a start that owes it the resume, held in its read of x
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> start = fixture.aStartThatOwesTheResumeOfX();
        int opensBefore = fixture.live.opensOf(X);
        List<String> deliveredBefore = List.copyOf(fixture.delivered);

        // When the model is stopped, and the read then answers
        assertThat(CompletableFuture.runAsync(fixture.model::stop, daemonExecutor("stop-of-the-model"))).as("the stop made after the turn").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        fixture.storage.release.countDown();

        // Then the start returns, and x is never opened and stays paused
        assertThat(start).as("the start once the read of x answered").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertXStaysPausedAndUnopened(opensBefore, deliveredBefore);
    }

    @Test
    void a_shutdown_made_after_the_turn_and_before_the_owed_resume_of_x_runs_leaves_x_unopened() throws Exception {
        // Given x paused, and a start that owes it the resume, held in its read of x
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> start = fixture.aStartThatOwesTheResumeOfX();
        int opensBefore = fixture.live.opensOf(X);

        // When the model is shut down, and the read then answers
        assertThat(CompletableFuture.runAsync(fixture.model::shutdown, daemonExecutor("shutdown-of-the-model"))).as("the shutdown made after the turn").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.live.shutdowns.get()).as("the shutdowns of the live delegate").isPositive();
        fixture.storage.release.countDown();

        // Then the start returns, and x is never opened in the live delegate
        assertThat(start).as("the start once the read of x answered").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(fixture.live.opensOf(X)).as("the opens of x in the live delegate since the shutdown").isEqualTo(opensBefore);
            assertThat(fixture.live.isRunning(X)).as("whether x runs in the live delegate after the shutdown").isFalse();
        });
    }

    private void assertXStaysPausedAndUnopened(int opensBefore, List<String> deliveredBefore) {
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(fixture.live.opensOf(X)).as("the opens of x in the live delegate since the stop").isEqualTo(opensBefore);
            assertThat(fixture.model.isPaused(X)).as("whether x stays paused after the stop").isTrue();
            assertThat(fixture.delivered).as("the events x got since the stop").isEqualTo(deliveredBefore);
        });
    }
}
