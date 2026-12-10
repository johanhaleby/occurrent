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
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.GateOnlyStartSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A {@code stop()} made while the {@link CatchupListener} of x runs misses the replay of x, which parks in its child once
 * the listener returns. A resume of x asked meanwhile waits for the claim the subscribe holds, and reads the children as
 * stopped with x not yet paused before it does. Once it has the claim, x is paused on a stopped child, so the resume
 * must start the children as it would have had the park come first, or the replay it runs again parks once more and
 * never starts.
 */
@DisplayName("CatchupSubscriptionModelResumeWhileTheListenerRunsStartsTheStoppedModel")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelResumeWhileTheListenerRunsStartsTheStoppedModelTest {

    private static final String X = "x";

    private final CountDownLatch inTheListener = new CountDownLatch(1);
    private final CountDownLatch releaseTheListener = new CountDownLatch(1);
    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_whose_listener_for_x_holds_the_replay_of_x_as_it_starts() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(new DelegatingSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));

        model.listenForCatchup(X, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                inTheListener.countDown();
                awaitLatch(releaseTheListener);
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() {
        releaseTheListener.countDown();
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model"));
        try {
            shutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs is left on its daemon thread, the assertions of the test have already reported it
        }
    }

    @Test
    void a_resume_that_waited_for_the_claim_of_the_subscribe_starts_the_model_and_runs_the_replay() throws Exception {
        // Given a history for x, a replay of x held in its listener, and a stop that returned without finding the replay
        List<CloudEvent> history = writeEvents(2);
        CompletableFuture<Subscription> subscribe = subscribeXWithTheListenerHolding();
        assertThat(onAnotherThread("stop-of-the-model", model::stop)).as("the stop made while the listener of x ran").succeedsWithin(10, TimeUnit.SECONDS);

        // When a resume of x waits for the claim the subscribe holds, and the listener returns
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        eventually(5, () -> assertThat(waitsForTheClaim(resumingThread.getNow(null))).as("whether the resume of x waits for the claim the subscribe holds").isTrue());
        releaseTheListener.countDown();
        assertThat(subscribe).as("the subscribe of x once its listener returned").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(resume).as("the resume of x once the subscribe gave the claim back").succeedsWithin(15, TimeUnit.SECONDS);
        Subscription resumed = resume.get();

        // Then the handle the resume returned starts and the replay delivers the whole history. The resume found x
        // paused on a stopped child once it held the claim, which is what makes a resume start the children, so the
        // replay it ran again runs rather than parking on the stop the listener hid it from
        assertAll(
                () -> assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("whether the handle the resume of x returned started").isTrue(),
                () -> eventually(10, () -> assertThat(idsDeliveredToX).as("the events x delivered after its resume").containsExactlyElementsOf(idsOf(history)))
        );
    }

    private CompletableFuture<Subscription> subscribeXWithTheListenerHolding() throws InterruptedException {
        CompletableFuture<Subscription> subscribe = supplyOnAnotherThread("subscribe-of-x", () -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToX.add(event.getId())));
        assertThat(inTheListener.await(10, TimeUnit.SECONDS)).as("whether the listener of x was told that the replay starts and holds it").isTrue();
        return subscribe;
    }

    // Parked in the claim's timed lock, which gives up after ten seconds, so the listener is released well within that
    private static boolean waitsForTheClaim(Thread thread) {
        return thread != null
                && (thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.WAITING)
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("claim"));
    }

    private List<CloudEvent> writeEvents(int count) {
        List<CloudEvent> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            events.add(event);
        }
        return events;
    }

    private static List<String> idsOf(List<CloudEvent> events) {
        return events.stream().map(CloudEvent::getId).toList();
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static <T> CompletableFuture<T> supplyOnAnotherThread(String name, Supplier<T> call) {
        return CompletableFuture.supplyAsync(call, daemonExecutor(name));
    }

    private static void eventually(long seconds, Runnable assertion) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).untilAsserted(assertion::run);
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
            if (!latch.await(60, TimeUnit.SECONDS)) {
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

    // Wraps the in-memory model, which a catch-up model needs to ask for a global checkpoint
    private static final class DelegatingSubscriptionModel implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        private final InMemorySubscriptionModel delegate;

        private DelegatingSubscriptionModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public void startGateOnly() {
            GateOnlyStartSubscriptions.findIn(delegate).orElseThrow().startGateOnly();
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }
}
