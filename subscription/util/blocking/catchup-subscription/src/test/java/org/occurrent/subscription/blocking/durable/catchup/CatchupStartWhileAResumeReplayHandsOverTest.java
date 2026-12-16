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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A subscription the catch-up model handed over is paused in the live delegate, and the position stored for it is one
 * a catch-up replays from. Its resume then replays from there and hands it over to the live delegate, which resumes it
 * there once the replay has opened it. A {@code start(true)} made while that replay holds the handover lock lists the
 * subscription as held paused, since the replay hasn't handed it over yet. By the time the start's own resume of it
 * runs, the replay has, and the live delegate runs the subscription. That resume then leaves it as it is and doesn't
 * ask the live delegate to resume a subscription that already runs, which the live delegate would refuse with a
 * {@code SubscriptionAlreadyRunningException}. So the live delegate is asked to resume the subscription once, by the
 * handover, and the subscription gets each event written afterwards once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupStartWhileAResumeReplayHandsOverTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 20;

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final RepositionableHookedSubscriptionModel live = new RepositionableHookedSubscriptionModel(inMemory);
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final List<String> deliveredToX = new CopyOnWriteArrayList<>();
    private final AtomicBoolean holdTheHandover = new AtomicBoolean();
    private final CountDownLatch inTheHandover = new CountDownLatch(1);
    private final CountDownLatch releaseTheHandover = new CountDownLatch(1);
    private final CountDownLatch startListedXAsPaused = new CountDownLatch(1);
    private SubscriptionModel model;

    @AfterEach
    void release_and_shut_down() throws Exception {
        releaseTheHandover.countDown();
        CompletableFuture.runAsync(() -> {
            if (model != null) {
                model.shutdown();
            }
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_made_while_a_resume_replay_holds_the_handover_asks_the_live_delegate_to_resume_the_subscription_only_through_the_handover(String kind) throws Exception {
        // Given x handed over and paused, with a catch-up position stored for it, and a resume of x whose replay is held in its handover
        createTheModel(kind);
        writeEvents(2);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> deliveredToX.add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate").isTrue());
        model.pauseSubscription(X);
        storage.save(X, TimeBasedCheckpoint.beginningOfTime(), CheckpointWriteCondition.any());
        holdTheHandover.set(true);
        CompletableFuture<Void> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(inTheHandover.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of the resume of x reached its handover").isTrue();

        // When a start(true) is made while the handover is held, and the handover is released once the start has listed x as paused in the live delegate
        live.afterAnsweringPaused = id -> {
            if (X.equals(id) && madeBy("subscriptionsTheLiveDelegateHoldsPaused")) {
                startListedXAsPaused.countDown();
            }
        };
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(startListedXAsPaused.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the start(true) listed x as paused in the live delegate while the handover was held").isTrue();
        releaseTheHandover.countDown();

        // Then the start and the resume return without throwing, x runs in the live delegate, which was asked to resume it once, by the handover, and x gets what is written next once
        assertThat(start).as("the start(true) made while the handover was held").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resume).as("the resume of x").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate after the handover").isTrue());
        assertThat(live.resumed.stream().filter(X::equals)).as("the resumes of x the live delegate was asked for, which are the handover's alone when the start asks for none").hasSize(1);
        List<String> written = writeEvents(1);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToX).as("the events x got").containsSubsequence(written));
        assertThat(deliveredToX.stream().filter(written::contains)).as("the deliveries to x of the event written after the handover").hasSize(1);
    }

    private void createTheModel(String kind) {
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        Runnable hook = () -> {
            if (holdTheHandover.compareAndSet(true, false)) {
                inTheHandover.countDown();
                try {
                    releaseTheHandover.await(BOUND_SECONDS * 2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        if (kind.equals("stream")) {
            StreamCatchupSubscriptionModel stream = new StreamCatchupSubscriptionModel(live, eventStore, config);
            stream.runBetweenTheHandoverLockAndTheHandover(hook);
            model = stream;
        } else {
            CatchupSubscriptionModel dispatcher = new CatchupSubscriptionModel(live, eventStore, config);
            dispatcher.runBetweenTheHandoverLockAndTheHandover(hook);
            model = dispatcher;
        }
    }

    private static boolean madeBy(String method) {
        return Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    private List<String> writeEvents(int count) {
        List<String> ids = new CopyOnWriteArrayList<>();
        for (int i = 0; i < count; i++) {
            CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            ids.add(event.getId());
        }
        return ids;
    }

    // A replay that hands over resumes the subscription in the live delegate through its repositioned resume, so the live delegate has to offer one.
    // It runs a hook after each isPaused(id) that answers true
    private static final class RepositionableHookedSubscriptionModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        volatile Consumer<String> afterAnsweringPaused = id -> {
        };

        RepositionableHookedSubscriptionModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            boolean paused = super.isPaused(subscriptionId);
            if (paused) {
                afterAnsweringPaused.accept(subscriptionId);
            }
            return paused;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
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
