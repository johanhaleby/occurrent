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
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code resumeSubscription(id)} of a running model whose subscription is paused holds the model lock while it asks
 * the live delegate whether the subscription is paused, to choose whether it replays from the checkpoint stored for it.
 * A live delegate can hold that question up until it is shut down. A {@code shutdown()} that begins meanwhile waits for
 * the model lock, so it must shut the live delegate down without it, and a live delegate that then answers that the
 * subscription is paused must not make the resume start a catch-up replay in the model.
 */
@DisplayName("StreamCatchupShutdownWhileAResumeAsksWhichReplayToRunResumesNothing")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class StreamCatchupShutdownWhileAResumeAsksWhichReplayToRunResumesNothingTest {

    private static final String X = "x";
    private static final Checkpoint LIVE_START = new StringBasedCheckpoint("token-1");
    // Replays from position 1, after the beginning
    private static final Checkpoint STORED = new StringBasedCheckpoint(CatchupCheckpoints.format(1, 1, 3, LIVE_START));

    private final List<CloudEvent> received = new CopyOnWriteArrayList<>();
    private final AtomicInteger replaysTold = new AtomicInteger();
    private final CountDownLatch holdTheIsPausedCall = new CountDownLatch(1);
    private final AtomicInteger hookRuns = new AtomicInteger();
    private InMemorySubscriptionModel inMemory;
    private InMemoryCheckpointStorage storage;
    private PausedAfterTheHookModel liveDelegate;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_can_hold_an_is_paused_call() {
        inMemory = new InMemorySubscriptionModel();
        liveDelegate = new PausedAfterTheHookModel(inMemory);
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemory);
        storage = new InMemoryCheckpointStorage();
        model = new StreamCatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        for (int i = 0; i < 3; i++) {
            eventStore.write(UUID.randomUUID().toString(), List.of(anEvent()));
        }
    }

    @AfterEach
    void release_what_is_held_and_shut_down() {
        holdTheIsPausedCall.countDown();
        CompletableFuture<Void> finalShutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("final-shutdown-of-the-model"));
        try {
            finalShutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs or throws is left alone, the assertions of the test have already reported it
        }
    }

    @Test
    void a_shutdown_shuts_the_live_delegate_down_and_returns_and_the_resume_of_a_running_model_starts_no_replay_when_the_live_delegate_then_answers_that_x_is_paused() throws Exception {
        // Given a started model with a paused x that a replay from a stored checkpoint would resume
        AtomicBoolean xResumesFromTheBeginning = new AtomicBoolean();
        Subscription subscribed = model.subscribe(X, null, StartAt.dynamic(() -> xResumesFromTheBeginning.get() ? StartAtTime.beginningOfTime() : null), received::add);
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("whether x started").isTrue();
        model.pauseSubscription(X);
        xResumesFromTheBeginning.set(true);
        storage.save(X, STORED);
        // And a live delegate that holds up the isPaused(x) call the resume makes to choose its replay, until the live
        // delegate is shut down, and then answers that x is paused
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        AtomicBoolean armed = new AtomicBoolean(true);
        liveDelegate.beforeIsPaused = id -> {
            if (id.equals(X) && Thread.currentThread() == resumingThread.getNow(null) && madeBy("mayReplayToResume") && armed.getAndSet(false)) {
                hookRuns.incrementAndGet();
                entered.complete(null);
                awaitQuietly(holdTheIsPausedCall, 30);
            }
        };
        CompletableFuture<Boolean> isPausedStillHeldAtTheDelegateShutdown = new CompletableFuture<>();
        liveDelegate.beforeShutdown = () -> {
            // Registered here, as the live delegate is shut down, after the shutdown has forgotten the listeners, so a replay the resume registers after it tells this one
            model.listenForCatchup(X, new CatchupListener() {
                @Override
                public void catchupStarted(Object episode) {
                    replaysTold.incrementAndGet();
                }

                @Override
                public void historyRead(Object episode) {
                }
            });
            isPausedStillHeldAtTheDelegateShutdown.complete(holdTheIsPausedCall.getCount() > 0);
            holdTheIsPausedCall.countDown();
        };

        // When a resume of x asks the live delegate whether x is paused, and a shutdown begins while that call is held up
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        assertThat(entered).as("whether the resume of x asked the live delegate if x is paused to choose its replay").succeedsWithin(10, TimeUnit.SECONDS);
        CompletableFuture<Void> shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);

        // Then the shutdown shuts the live delegate down while the isPaused(x) call is still held up, and returns
        assertThat(isPausedStillHeldAtTheDelegateShutdown).as("whether the isPaused(x) call of the resume was still held up when the shutdown shut the live delegate down")
                .succeedsWithin(15, TimeUnit.SECONDS, InstanceOfAssertFactories.BOOLEAN)
                .isTrue();
        assertThat(shutdown).as("the shutdown of the model begun while the resume of x waited for isPaused(x)").succeedsWithin(15, TimeUnit.SECONDS);
        // And the resume returns a handle that never starts, and no catch-up replay started
        assertThat(resume).as("the resume of x").succeedsWithin(15, TimeUnit.SECONDS);
        Subscription handle = resume.get();
        assertAll(
                () -> assertThat(handle.waitUntilStarted(Duration.ofSeconds(1))).as("whether the handle the resume returned started").isFalse(),
                () -> assertThat(replaysTold).as("the catch-up replays the listener of x, registered once the shutdown had begun, was told started").hasValue(0),
                () -> assertThat(received).as("what a replay delivered to the action of x").isEmpty(),
                () -> assertThat(hookRuns).as("the times the isPaused(x) call of the replay selection was held up").hasValue(1),
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty()
        );
    }

    private static boolean madeBy(String method) {
        return Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    // Bounded, so a call held up by the test lets the test go on and the assertions report what it did
    private static void awaitQuietly(CountDownLatch latch, long seconds) {
        try {
            latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static CloudEvent anEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static <T> CompletableFuture<T> supplyOnAnotherThread(String name, Supplier<T> call) {
        return CompletableFuture.supplyAsync(call, daemonExecutor(name));
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // A live delegate a catch-up can reposition, which answers isPaused(id) from the pauses it was asked for once the
    // hook has run, so the answer doesn't depend on whether its in-memory delegate is shut down by then
    private static final class PausedAfterTheHookModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        private final Set<String> paused = ConcurrentHashMap.newKeySet();

        PausedAfterTheHookModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            super.pauseSubscription(subscriptionId);
            paused.add(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            paused.remove(subscriptionId);
            return super.resumeSubscription(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            beforeIsPaused.accept(subscriptionId);
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }
    }
}
