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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A {@code resumeSubscription(x)} from another thread while a {@code start(true)} still owes x the resume it left until
 * after its turn isn't refused. It may wait for the read the start holds, x is resumed once in the live delegate, by
 * whichever of the two comes first, and the other changes nothing. After a {@code stop()} the same resume resumes x.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupResumeWhileAResumeIsOwedTest {

    private static final Duration LONG_ENOUGH_FOR_A_RESUME_TO_ACT = Duration.ofSeconds(2);

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_resume_of_x_from_another_thread_while_the_start_still_waits_for_the_read_is_not_refused_and_x_is_resumed_once() throws Exception {
        // Given x is paused, and a start owes it the resume
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> start = fixture.aStartThatOwesTheResumeOfX();

        // When x is resumed from another thread while the read is held, and the read then answers
        CallOnAThread resume = new CallOnAThread(() -> fixture.model.resumeSubscription(X));
        resume.awaitReturnedOrWaiting();
        assertThat(fixture.theResumeOwedFor(X)).as("whether the start still owes x the resume once the resume of x has returned or waits").isTrue();
        fixture.storage.release.countDown();

        // Then neither the resume nor the start throws, and x runs, resumed once in the live delegate, and gets an event once
        resume.awaitEnded();
        assertThat(start).as("the start once its owed resume of x has run").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.model.isRunning(X)).as("whether x runs once both resumes have returned").isTrue();
        String eventId = fixture.write();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.idsDeliveredToX).as("the events delivered to x").containsExactly(eventId));
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.idsDeliveredToX).as("the events delivered to x, which is resumed once").containsExactly(eventId));
        assertThat(fixture.wrapped.resumed).as("the resumes the live delegate got for x").containsExactly(X);
    }

    @Test
    void a_resume_of_x_made_after_a_stop_that_came_after_the_turn_does_not_throw_and_resumes_x() throws Exception {
        // Given x is paused, and a start owes it the resume
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        fixture.aStartThatOwesTheResumeOfX();

        // When the model is stopped after the turn, and x is resumed from another thread
        CompletableFuture.runAsync(fixture.model::stop, daemonExecutor("stop-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        CompletableFuture<Void> resume = CompletableFuture.runAsync(() -> assertThatCode(() -> fixture.model.resumeSubscription(X)).doesNotThrowAnyException(), daemonExecutor("resume-of-x"));

        // Then the resume doesn't throw and x runs and gets an event
        assertThat(resume).as("the resume of x made after the stop").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.model.isRunning(X)).as("whether x runs after its resume made after the stop").isTrue();
        String eventId = fixture.write();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.idsDeliveredToX).as("the events delivered to x").contains(eventId));
    }
}
