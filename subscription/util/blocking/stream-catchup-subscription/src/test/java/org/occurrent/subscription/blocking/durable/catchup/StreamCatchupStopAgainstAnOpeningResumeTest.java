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
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.HookedSubscriptionModel.awaitLatch;

/**
 * Once a {@code stop()} has returned, a resume of x that was opening x under its claim alone neither resumes x in the
 * live delegate nor starts the live delegate, so no handler of x runs after the stop.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupStopAgainstAnOpeningResumeTest {

    private static final String X = "x";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration QUIET = Duration.ofMillis(500);

    private final CountDownLatch resumeOfXHeld = new CountDownLatch(1);
    private final CountDownLatch resumeOfXReleased = new CountDownLatch(1);
    private final AtomicBoolean armed = new AtomicBoolean();
    private final AtomicBoolean asked = new AtomicBoolean();
    private final AtomicInteger eventsOfX = new AtomicInteger();
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel live;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model() {
        inMemory = new InMemorySubscriptionModel();
        live = new HookedSubscriptionModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        resumeOfXReleased.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(10, TimeUnit.SECONDS);
    }

    @Test
    void a_stop_that_returns_while_a_resume_of_x_is_held_before_the_live_delegate_resumes_x_leaves_x_paused_and_the_live_delegate_stopped_and_a_later_start_runs_x() throws Exception {
        // Given x held paused, whose StartAt.dynamic function the next resume of x asks under the claim of x before it resumes the live delegate
        model.subscribe(X, null, StartAt.dynamic(() -> {
            if (armed.get() && asked.compareAndSet(false, true)) {
                resumeOfXHeld.countDown();
                awaitLatch(resumeOfXReleased);
            }
            return StartAt.now();
        }), event -> eventsOfX.incrementAndGet());
        model.pauseSubscription(X);
        armed.set(true);
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(resumeOfXHeld.await(10, TimeUnit.SECONDS)).as("whether the resume of x asked the function of x").isTrue();

        // When a stop returns while the resume is held, and the resume is then released
        CompletableFuture.runAsync(model::stop, daemonExecutor("stop-of-the-model")).get(WAIT.toSeconds(), TimeUnit.SECONDS);
        resumeOfXReleased.countDown();
        Subscription resumed = resume.get(30, TimeUnit.SECONDS);
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));

        // Then no handler of x runs, x stays paused, and neither the model nor the live delegate runs
        assertNoEventOfXDuringTheQuietPeriod();
        assertThat(model.isRunning()).as("whether the model runs after the stop and the released resume").isFalse();
        assertThat(inMemory.isRunning()).as("whether the live delegate runs after the stop and the released resume").isFalse();
        assertThat(model.isPaused(X)).as("whether x is paused after the stop and the released resume").isTrue();
        assertThat(live.resumed).as("the resumes of the live delegate after a stop overtook the resume of x").doesNotContain(X);
        assertThat(resumed.waitUntilStarted(Duration.ZERO)).as("whether the handle the overtaken resume returned reads as started").isFalse();

        // And a later start(true) runs x, which gets an event written after it
        assertAStartRunsXAndXGetsALaterEvent();
    }

    @Test
    void a_stop_made_while_the_live_delegate_resumes_x_waits_for_that_resume_and_leaves_x_paused_and_the_live_delegate_stopped() throws Exception {
        // Given x held paused, and a live delegate whose resume of x waits for a latch
        model.subscribe(X, null, StartAt.now(), event -> eventsOfX.incrementAndGet());
        model.pauseSubscription(X);
        live.beforeResume = () -> {
            if (X.equals(live.resumed.get(live.resumed.size() - 1)) && asked.compareAndSet(false, true)) {
                resumeOfXHeld.countDown();
                awaitLatch(resumeOfXReleased);
            }
        };
        CompletableFuture<?> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(resumeOfXHeld.await(10, TimeUnit.SECONDS)).as("whether the live delegate was asked to resume x").isTrue();

        // When a stop is made from another thread while the live delegate's resume of x is held
        CompletableFuture<Void> stop = CompletableFuture.runAsync(model::stop, daemonExecutor("stop-of-the-model"));
        boolean returnedWhileHeld = true;
        try {
            stop.get(2, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            returnedWhileHeld = false;
        }

        // Then the stop doesn't return until the live delegate's resume of x has returned
        assertThat(returnedWhileHeld).as("whether stop() returned while the live delegate's resume of x was held").isFalse();
        resumeOfXReleased.countDown();
        stop.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        resume.get(30, TimeUnit.SECONDS);

        // And no event written after the stop returned reaches x, and neither the model nor the live delegate runs
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        assertNoEventOfXDuringTheQuietPeriod();
        assertThat(model.isRunning()).as("whether the model runs after the stop").isFalse();
        assertThat(inMemory.isRunning()).as("whether the live delegate runs after the stop").isFalse();
        assertThat(model.isPaused(X)).as("whether x is paused after the stop").isTrue();
    }

    private void assertNoEventOfXDuringTheQuietPeriod() {
        try {
            await().during(QUIET).atMost(QUIET.multipliedBy(4)).until(() -> eventsOfX.get() == 0);
        } catch (ConditionTimeoutException ignored) {
            // The assertion below says how many events x got
        }
        assertThat(eventsOfX.get()).as("the events x got after the stop").isZero();
    }

    private void assertAStartRunsXAndXGetsALaterEvent() throws Exception {
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(30, TimeUnit.SECONDS);
        try {
            await().atMost(WAIT).until(() -> model.isRunning(X));
        } catch (ConditionTimeoutException ignored) {
            // The assertion below says that x does not run
        }
        assertThat(model.isRunning(X)).as("whether x runs after the later start(true)").isTrue();
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        try {
            await().atMost(WAIT).until(() -> eventsOfX.get() > 0);
        } catch (ConditionTimeoutException ignored) {
            // The assertion below says that x got no event
        }
        assertThat(eventsOfX.get()).as("the events x got after the later start(true)").isEqualTo(1);
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }
}
