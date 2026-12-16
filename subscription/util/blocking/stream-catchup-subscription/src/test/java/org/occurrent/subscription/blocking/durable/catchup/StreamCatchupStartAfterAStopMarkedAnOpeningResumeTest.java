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

/**
 * A {@code start(true)} made after a {@code stop()} marked a resume of x that is still opening x under its claim alone,
 * held in the {@code StartAt.dynamic} function the resume asks before it would resume the live delegate, owes x a
 * resume that runs once the opening is over. The marked resume leaves x paused in the live delegate, so only that debt
 * makes x run and get a live event, and the live delegate is asked to resume x once, by that debt.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupStartAfterAStopMarkedAnOpeningResumeTest {

    private static final String X = "x";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final CountDownLatch functionOfXHeld = new CountDownLatch(1);
    private final CountDownLatch functionOfXReleased = new CountDownLatch(1);
    private final AtomicBoolean armed = new AtomicBoolean();
    private final AtomicBoolean asked = new AtomicBoolean();
    private final AtomicInteger eventsOfX = new AtomicInteger();
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel live;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_with_x_paused_whose_start_at_function_waits_for_a_latch_on_the_next_resume() {
        inMemory = new InMemorySubscriptionModel();
        live = new HookedSubscriptionModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
        model.subscribe(X, null, StartAt.dynamic(() -> {
            if (armed.get() && asked.compareAndSet(false, true)) {
                functionOfXHeld.countDown();
                awaitLatch(functionOfXReleased);
            }
            return StartAt.now();
        }), event -> eventsOfX.incrementAndGet());
        model.pauseSubscription(X);
        assertThat(model.isPaused(X)).as("whether x is held paused before the test starts").isTrue();
        armed.set(true);
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        functionOfXReleased.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(10, TimeUnit.SECONDS);
    }

    @Test
    void a_start_true_made_after_a_stop_marked_the_resume_of_x_that_is_still_opening_runs_x_once_the_resume_is_released() throws Exception {
        // Given a resume of x held in the StartAt.dynamic function it asks under the claim of x, and a stop that returned and marked it
        CompletableFuture<?> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(functionOfXHeld.await(10, TimeUnit.SECONDS)).as("whether the resume of x asked the function of x").isTrue();
        CompletableFuture.runAsync(model::stop, daemonExecutor("stop-of-the-model")).get(WAIT.toSeconds(), TimeUnit.SECONDS);
        assertThat(model.isRunning()).as("whether the model runs after the stop").isFalse();

        // When start(true) runs its turn while the resume is held, and the function then returns
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        try {
            start.get(2, TimeUnit.SECONDS);
        } catch (TimeoutException ignored) {
            // The resume start(true) owes for x waits for the claim the held resume has, and runs once it is released
        }
        functionOfXReleased.countDown();
        start.get(30, TimeUnit.SECONDS);
        resume.get(30, TimeUnit.SECONDS);

        // Then x runs, and gets an event the model is sent, and only the resume start(true) owed resumed x in the live delegate
        try {
            await().atMost(WAIT).until(() -> model.isRunning(X) && !model.isPaused(X));
        } catch (ConditionTimeoutException ignored) {
            // The assertions below say which of the two did not hold
        }
        assertThat(model.isRunning()).as("whether the model runs after the start(true)").isTrue();
        assertThat(model.isRunning(X)).as("whether x runs after the start(true) and the released resume").isTrue();
        assertThat(model.isPaused(X)).as("whether x is paused after the start(true) and the released resume").isFalse();
        assertThat(live.resumed).as("the resumes of the live delegate, where the marked resume of x makes none").containsExactly(X);
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        try {
            await().atMost(WAIT).until(() -> eventsOfX.get() > 0);
        } catch (ConditionTimeoutException ignored) {
            // The assertion below says that x got no event
        }
        assertThat(eventsOfX.get()).as("the events x got after the start(true) and the released resume").isEqualTo(1);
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

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
