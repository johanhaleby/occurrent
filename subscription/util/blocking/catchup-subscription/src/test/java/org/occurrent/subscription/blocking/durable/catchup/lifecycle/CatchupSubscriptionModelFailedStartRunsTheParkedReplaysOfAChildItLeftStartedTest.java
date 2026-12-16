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

import io.cloudevents.CloudEvent;
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.ControllableLiveModel.FailNextStart;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.ControllableLiveModel.InjectedStartFailure;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A start(true) whose live start throws stops again each child it found stopped, unless a resume of the live model
 * returned for that child since the start began. When the replay of a subscription on one child is in the live model's
 * resume, which a stop gave up waiting for, and that resume returns once the start has asked whether the live model runs,
 * that child stays started while its sibling stops again. The start then runs again the replays the stop parked on the
 * child that stayed started, and none on the child that stopped again.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelFailedStartRunsTheParkedReplaysOfAChildItLeftStartedTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final String Z = "z";
    private static final String START_THREAD = "start-of-the-model";
    private static final long BOUND_SECONDS = 30;

    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
    private final CatchupSubscriptionModel model = new CatchupSubscriptionModel(new DurableSubscriptionModel(live, storage), history,
            new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));

    private final CountDownLatch inTheResumeOfX = new CountDownLatch(1);
    private final CountDownLatch releaseTheResumeOfX = new CountDownLatch(1);
    private final CountDownLatch releaseTheActions = new CountDownLatch(1);
    private final List<String> deliveredToY = new CopyOnWriteArrayList<>();
    private final List<String> deliveredToZ = new CopyOnWriteArrayList<>();

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        live.afterIsRunningReads = () -> {
        };
        releaseTheResumeOfX.countDown();
        releaseTheActions.countDown();
        CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
    }

    @Test
    void a_start_true_whose_live_start_fails_runs_the_parked_replay_of_the_child_a_resume_kept_started_and_nothing_on_the_child_it_stopped_again() throws Exception {
        // Given x handed over on the stream child and paused, and replays of y on the stream child and of z on the
        // agnostic child, each held in its action at its first event
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
        });
        eventually(() -> assertThat(model.isRunning(X) && storage.exists(X)).as("whether x has handed over and its position is stored").isTrue());
        model.pauseSubscription(X);
        Thread replayOfY = aReplayHeldInItsAction(Y, null, deliveredToY);
        Thread replayOfZ = aReplayHeldInItsAction(Z, AgnosticSubscriptionFilter.filter(Filter.all()), deliveredToZ);

        // And a resume of x whose replay is held in the live model's resume, in its handover
        live.beforeResume = () -> {
            if (calledFromAHandover() && inTheResumeOfX.getCount() > 0) {
                inTheResumeOfX.countDown();
                awaitLatch(releaseTheResumeOfX);
            }
        };
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(inTheResumeOfX.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of x reached the live model's resume").isTrue();
        Subscription resumedX = resume.get(BOUND_SECONDS, TimeUnit.SECONDS);

        // And a stop that parks the replays of y and z and gives up waiting for the handover of x
        CompletableFuture<@Nullable Throwable> stop = CompletableFuture.supplyAsync(() -> catchThrowable(model::stop), daemonExecutor("stop-of-the-model"));
        assertThat(stop.get(BOUND_SECONDS, TimeUnit.SECONDS)).as("what the stop threw once it gave up on the handover of x").isInstanceOf(IllegalStateException.class);
        releaseTheActions.countDown();
        replayOfY.join(TimeUnit.SECONDS.toMillis(BOUND_SECONDS));
        replayOfZ.join(TimeUnit.SECONDS.toMillis(BOUND_SECONDS));
        assertThat(replayOfY.isAlive() || replayOfZ.isAlive()).as("whether a replay of y or z is still running after the stop").isFalse();
        assertThat(hasParkedReplay(streamChild(), Y)).as("whether the stream child holds the replay of y parked").isTrue();
        assertThat(hasParkedReplay(agnosticChild(), Z)).as("whether the agnostic child holds the replay of z parked").isTrue();
        assertThat(deliveredToY).as("what y delivered before the start").containsExactly("1");
        assertThat(deliveredToZ).as("what z delivered before the start").containsExactly("1");

        // When start(true) is made and the live start fails before it took effect, and the resume of x returns once the
        // start has read that the live model doesn't run, and before it decides which child to stop again
        InjectedStartFailure failure = new InjectedStartFailure("the live start failed before it took effect");
        live.failNextStart.set(new FailNextStart(StartFailure.BEFORE_EFFECT, failure));
        int startsBefore = live.starts.get();
        AtomicBoolean resumeOfXLetGo = new AtomicBoolean();
        AtomicReference<@Nullable Boolean> resumeOfXReturned = new AtomicReference<>();
        live.afterIsRunningReads = () -> {
            if (Thread.currentThread().getName().equals(START_THREAD) && live.starts.get() > startsBefore && resumeOfXLetGo.compareAndSet(false, true)) {
                releaseTheResumeOfX.countDown();
                resumeOfXReturned.set(resumedX.waitUntilStarted(Duration.ofSeconds(BOUND_SECONDS)));
            }
        };
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor(START_THREAD));
        Throwable thrown = catchThrowable(() -> start.get(BOUND_SECONDS, TimeUnit.SECONDS));

        // Then the resume of x returned in between, and start(true) throws the live start's failure
        assertThat(resumeOfXReturned.get()).as("whether the resume of x returned between the start's read of whether the live model runs and its undo").isTrue();
        assertThat(thrown).as("what the start threw").isInstanceOf(ExecutionException.class);
        assertThat(thrown.getCause()).as("what start(true) threw").isSameAs(failure);

        // And the stream child, which the resume of x kept started, runs the parked replay of y again
        eventually(() -> assertThat(deliveredToY).as("what y delivered after the start").contains("2"));
        eventually(() -> assertThat(model.isRunning(Y)).as("whether y runs after the start").isTrue());

        // And the agnostic child stopped again, and runs nothing of z again
        assertThat(isStopped(agnosticChild())).as("whether the agnostic child is stopped after the start").isTrue();
        assertThat(isStopped(streamChild())).as("whether the stream child is stopped after the start").isFalse();
        assertThat(hasParkedReplay(agnosticChild(), Z)).as("whether the agnostic child still holds the replay of z parked").isTrue();
        assertThat(model.isRunning(Z)).as("whether z runs after the start").isFalse();
        assertThat(deliveredToZ).as("what z delivered after the start").containsExactly("1");
    }

    // Subscribes the id with an action that records each event and holds the first one until the actions are released,
    // and answers the thread that runs the replay, once it is in the action
    private Thread aReplayHeldInItsAction(String subscriptionId, @Nullable AgnosticSubscriptionFilter filter, List<String> delivered) throws Exception {
        CountDownLatch inTheAction = new CountDownLatch(1);
        AtomicReference<@Nullable Thread> replay = new AtomicReference<>();
        Consumer<CloudEvent> action = event -> {
            delivered.add(event.getId());
            if (replay.compareAndSet(null, Thread.currentThread())) {
                inTheAction.countDown();
                awaitLatch(releaseTheActions);
            }
        };
        model.subscribe(subscriptionId, filter, StartAtTime.beginningOfTime(), action);
        assertThat(inTheAction.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of " + subscriptionId + " is in its action").isTrue();
        return replay.get();
    }

    // Only x is resumed in the live model before the start, so the first resume a handover makes is the one of x
    private static boolean calledFromAHandover() {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("handOver")));
    }

    private Object streamChild() throws Exception {
        return child("streamCatchupSubscriptionModel");
    }

    private Object agnosticChild() throws Exception {
        return child("agnosticCatchupSubscriptionModel");
    }

    private Object child(String fieldName) throws Exception {
        Field field = CatchupSubscriptionModel.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(model);
    }

    private static boolean hasParkedReplay(Object child, String subscriptionId) throws Exception {
        Method hasParkedReplay = abstractCatchupModelOf(child).getDeclaredMethod("hasParkedReplay", String.class);
        hasParkedReplay.setAccessible(true);
        return (boolean) hasParkedReplay.invoke(child, subscriptionId);
    }

    private static boolean isStopped(Object child) throws Exception {
        Field stopped = abstractCatchupModelOf(child).getDeclaredField("stopped");
        stopped.setAccessible(true);
        return (boolean) stopped.get(child);
    }

    private static Class<?> abstractCatchupModelOf(Object child) {
        Class<?> type = child.getClass();
        while (type != null && !type.getSimpleName().equals("AbstractCatchupSubscriptionModel")) {
            type = type.getSuperclass();
        }
        assertThat(type).as("the abstract catch-up model a child of the dispatcher extends").isNotNull();
        return type;
    }

    private static void eventually(Runnable assertion) {
        try {
            await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(assertion::run);
        } catch (ConditionTimeoutException e) {
            // Awaitility wraps the last failed assertion, which is the one to report
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(80, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
