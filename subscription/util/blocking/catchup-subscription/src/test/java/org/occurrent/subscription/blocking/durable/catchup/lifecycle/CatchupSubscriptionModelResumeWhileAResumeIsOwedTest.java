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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.StartAt;

import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;

/**
 * A {@code resumeSubscription(x)} on the dispatcher from another thread while a {@code start(true)} still owes x the
 * resume it left until after its turn isn't refused. It may wait for the read the start holds, x is resumed once in the
 * live model, by whichever of the two comes first, and the other changes nothing. After a {@code stop()} the same resume
 * resumes x.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelResumeWhileAResumeIsOwedTest {

    private static final Duration LONG_ENOUGH_FOR_A_RESUME_TO_ACT = Duration.ofSeconds(2);

    private final OwedResumeDispatcherFixture fixture = new OwedResumeDispatcherFixture();

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_resume_of_x_from_another_thread_while_the_start_still_waits_for_the_read_is_not_refused_and_x_is_resumed_once() throws Exception {
        // Given x is paused, a start owes it the resume, and the live model records each resume of x
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        CompletableFuture<Void> start = fixture.aStartThatOwesTheResumeOfX();
        List<String> resumesInTheLiveModel = new CopyOnWriteArrayList<>();
        fixture.live.beforeResumeOf = resumesInTheLiveModel::add;

        // When x is resumed from another thread while the read is held, and the read then answers
        AtomicReference<@Nullable Throwable> thrown = new AtomicReference<>();
        Thread resumeThread = new Thread(() -> {
            try {
                fixture.model.resumeSubscription(X);
            } catch (Throwable e) {
                thrown.set(e);
            }
        }, "resume-of-x");
        resumeThread.setDaemon(true);
        resumeThread.start();
        EnumSet<Thread.State> waiting = EnumSet.of(Thread.State.WAITING, Thread.State.TIMED_WAITING, Thread.State.BLOCKED, Thread.State.TERMINATED);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> waiting.contains(resumeThread.getState()));
        assertThat(fixture.theResumeOwedFor(X)).as("whether the start still owes x the resume once the resume of x has returned or waits").isTrue();
        fixture.storage.release.countDown();

        // Then neither the resume nor the start throws, and x runs, resumed once in the live model, and gets an event once
        resumeThread.join(TimeUnit.SECONDS.toMillis(BOUND_SECONDS));
        assertThat(resumeThread.isAlive()).as("whether the resume of x is still running once the read answered").isFalse();
        assertThat(thrown.get()).as("what the resume of x made while the start owed it the resume threw").isNull();
        assertThat(start).as("the start once its owed resume of x has run").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.model.isRunning(X)).as("whether x runs once both resumes have returned").isTrue();
        fixture.publish("live-1");
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.delivered).as("the events delivered to x").containsExactly("live-1"));
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.delivered).as("the events delivered to x, which is resumed once").containsExactly("live-1"));
        assertThat(resumesInTheLiveModel).as("the resumes the live model got for x").containsExactly(X);
    }

    @Test
    void a_resume_of_x_made_after_a_stop_that_came_after_the_turn_does_not_throw_and_resumes_x() throws Exception {
        // Given x is paused, and a start owes it the resume
        fixture.givenAPausedX(StartAt.dynamic(() -> null));
        fixture.aStartThatOwesTheResumeOfX();

        // When the model is stopped after the turn, and x is resumed from another thread
        CompletableFuture.runAsync(fixture.model::stop, daemonExecutor("stop-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        CompletableFuture<Void> resume = CompletableFuture.runAsync(() -> fixture.model.resumeSubscription(X), daemonExecutor("resume-of-x"));

        // Then the resume doesn't throw and x runs and gets an event
        assertThat(resume).as("the resume of x made after the stop").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(fixture.model.isRunning(X)).as("whether x runs after its resume made after the stop").isTrue();
        fixture.publish("live-1");
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(fixture.delivered).as("the events delivered to x").contains("live-1"));
    }
}
