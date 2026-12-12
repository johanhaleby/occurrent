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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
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
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code resumeSubscription(y)} made by the code a {@code resumeSubscription(x)} runs under the claim of x, the
 * {@code StartAt.dynamic} function of x or the {@code catchupStarted} of a listener of x, followed by a {@code stop()}
 * from another thread while the live delegate's resume of y is under way, waits for that resume of y and leaves the
 * model and y as the resume followed by the stop would, with the model stopped and y paused.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupResumeFromTheCodeOfAResumeWithStopTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final CountDownLatch liveResumeOfYHeld = new CountDownLatch(1);
    private final CountDownLatch liveResumeOfYReleased = new CountDownLatch(1);
    private final CountDownLatch resumeOfYReturned = new CountDownLatch(1);
    private final AtomicBoolean codeOfXMadeTheResume = new AtomicBoolean();
    private final AtomicReference<@Nullable Throwable> thrownByTheCode = new AtomicReference<>();
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel live;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_with_y_paused_and_a_live_delegate_whose_resume_of_y_waits_for_a_latch() {
        inMemory = new InMemorySubscriptionModel();
        live = new HookedSubscriptionModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        model.subscribe(Y, null, StartAt.now(), event -> {
        });
        model.pauseSubscription(Y);
        assertThat(model.isPaused(Y)).as("whether y is held paused before the test starts").isTrue();
        live.beforeResume = () -> {
            if (Y.equals(live.resumed.get(live.resumed.size() - 1))) {
                liveResumeOfYHeld.countDown();
                awaitLatch(liveResumeOfYReleased);
            }
        };
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        liveResumeOfYReleased.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(10, TimeUnit.SECONDS);
    }

    @Test
    void a_stop_from_another_thread_made_while_the_live_delegate_resumes_y_for_the_start_at_function_of_a_resumed_x_waits_for_it_and_leaves_the_model_stopped_and_y_paused_and_a_later_start_runs_y() throws Exception {
        // Given x held paused, whose StartAt.dynamic function resumes y when the resume of x asks it
        AtomicBoolean armed = new AtomicBoolean();
        AtomicBoolean asked = new AtomicBoolean();
        model.subscribePaused(X, null, StartAt.dynamic(() -> {
            if (armed.get() && asked.compareAndSet(false, true)) {
                codeOfXMadeTheResume.set(true);
                resumeYFromTheCodeOfX();
            }
            return StartAtTime.beginningOfTime();
        }), event -> {
        });
        armed.set(true);

        // When x is resumed from another thread, and a stop from another thread is made while the live delegate's resume of y is held
        CompletableFuture<?> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        awaitTheHeldResumeOfYOrTheEndOfTheResumeOfX(resume);
        assertThat(codeOfXMadeTheResume.get()).as("whether the function of x was asked on the resume of x and resumed y").isTrue();
        assertThat(liveResumeOfYHeld.getCount()).as("whether the live delegate was asked to resume y").isZero();
        assertTheStopWaitsForTheHeldResumeOfYAndReturnsOnceItIsReleased(resume);

        // Then y and a later historical subscription read as the resume followed by the stop
        assertThat(readAndALaterHistoricalSubscription(Y))
                .as("whether y runs, y is paused and a later historical subscription replays: resume then stop is [false, true, false]")
                .isEqualTo(List.of(false, true, false));
        assertThat(thrownByTheCode.get()).as("what resumeSubscription(y) threw in the function of x").isNull();
        assertAStartRunsYAgain();
    }

    @Test
    void a_stop_from_another_thread_made_while_the_live_delegate_resumes_y_for_the_catchup_listener_of_a_resumed_x_waits_for_it_and_leaves_the_model_stopped_and_y_paused_and_a_later_start_runs_y() throws Exception {
        // Given x held paused with a parked replay, and a listener of x that resumes y when the resume of x relaunches the replay
        AtomicBoolean told = new AtomicBoolean();
        model.listenForCatchup(X, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (told.compareAndSet(false, true)) {
                    codeOfXMadeTheResume.set(true);
                    resumeYFromTheCodeOfX();
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        model.subscribePaused(X, null, StartAtTime.beginningOfTime(), event -> {
        });

        // When x is resumed from another thread, and a stop from another thread is made while the live delegate's resume of y is held
        CompletableFuture<?> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        awaitTheHeldResumeOfYOrTheEndOfTheResumeOfX(resume);
        assertThat(codeOfXMadeTheResume.get()).as("whether the listener of x was told on the resume of x and resumed y").isTrue();
        assertThat(liveResumeOfYHeld.getCount()).as("whether the live delegate was asked to resume y").isZero();
        assertTheStopWaitsForTheHeldResumeOfYAndReturnsOnceItIsReleased(resume);

        // Then y and a later historical subscription read as the resume followed by the stop
        assertThat(readAndALaterHistoricalSubscription(Y))
                .as("whether y runs, y is paused and a later historical subscription replays: resume then stop is [false, true, false]")
                .isEqualTo(List.of(false, true, false));
        assertThat(thrownByTheCode.get()).as("what resumeSubscription(y) threw in the listener of x").isNull();
        assertAStartRunsYAgain();
    }

    private void resumeYFromTheCodeOfX() {
        try {
            model.resumeSubscription(Y);
        } catch (Throwable e) {
            thrownByTheCode.set(e);
        } finally {
            resumeOfYReturned.countDown();
        }
    }

    private void awaitTheHeldResumeOfYOrTheEndOfTheResumeOfX(CompletableFuture<?> resume) {
        await().atMost(WAIT).until(() -> liveResumeOfYHeld.getCount() == 0 || resume.isDone());
    }

    private void assertTheStopWaitsForTheHeldResumeOfYAndReturnsOnceItIsReleased(CompletableFuture<?> resume) throws Exception {
        CompletableFuture<Void> stop = CompletableFuture.runAsync(model::stop, daemonExecutor("stop-of-the-model"));
        boolean returnedWhileHeld = true;
        try {
            stop.get(2, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            returnedWhileHeld = false;
        }
        assertThat(returnedWhileHeld).as("whether stop() returned while the live delegate's resume of y was held").isFalse();
        liveResumeOfYReleased.countDown();
        stop.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        resume.get(30, TimeUnit.SECONDS);
        assertThat(resumeOfYReturned.await(10, TimeUnit.SECONDS)).as("whether resumeSubscription(y) returned in the code of x once the live delegate was released").isTrue();
    }

    // A start that resumes what the stop paused runs y again
    private void assertAStartRunsYAgain() throws Exception {
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(30, TimeUnit.SECONDS);
        try {
            await().atMost(WAIT).until(() -> model.isRunning(Y));
        } catch (ConditionTimeoutException ignored) {
            // The assertion below says that y does not run
        }
        assertThat(model.isRunning()).as("whether the model runs after the later start(true)").isTrue();
        assertThat(model.isRunning(Y)).as("whether y runs after the later start(true)").isTrue();
        assertThat(model.isPaused(Y)).as("whether y is paused after the later start(true)").isFalse();
    }

    // Reads whether the subscription runs and is paused, and then subscribes z from the beginning of time and reads whether
    // its replay delivered the history. A stopped model parks the replay of z, so z delivering nothing and reading paused
    // tells a stopped model from a started one, whatever the live delegate runs
    private List<Boolean> readAndALaterHistoricalSubscription(String subscriptionId) {
        boolean runs = model.isRunning(subscriptionId);
        boolean paused = model.isPaused(subscriptionId);
        AtomicBoolean zReceivedTheHistory = new AtomicBoolean();
        model.subscribe("z", null, StartAtTime.beginningOfTime(), event -> zReceivedTheHistory.set(true));
        try {
            await().atMost(WAIT).until(() -> zReceivedTheHistory.get() || model.isPaused("z"));
        } catch (ConditionTimeoutException ignored) {
            // The assertion on the state says that z neither delivered nor read as paused
        }
        return List.of(runs, paused, zReceivedTheHistory.get());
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
