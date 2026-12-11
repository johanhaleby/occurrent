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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A subscription the catch-up model handed over is paused in the live delegate, and the position stored for it is one
 * a catch-up replays from. Its resume then replays from there and hands it over to the live delegate. A
 * {@code start(true)} made while that replay holds the handover lock starts the live delegate with start(false), so it
 * never resumes the subscription in the live delegate beneath the replay. The replay opens it there once, and it gets
 * what is written afterwards.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupStartWhileAResumeReplayHandsOverTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 20;

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final HookedSubscriptionModel live = new RepositionableHookedSubscriptionModel(inMemory);
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final List<String> deliveredToX = new CopyOnWriteArrayList<>();
    private final AtomicInteger subscribesOfX = new AtomicInteger();
    private final AtomicBoolean holdTheHandover = new AtomicBoolean();
    private final CountDownLatch inTheHandover = new CountDownLatch(1);
    private final CountDownLatch releaseTheHandover = new CountDownLatch(1);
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
    void a_start_true_while_a_resume_replay_holds_the_handover_leaves_the_opening_of_the_subscription_to_the_replay(String kind) throws Exception {
        // Given x handed over and paused, with a catch-up position stored for it, and a resume of x whose replay is held in its handover
        createTheModel(kind);
        live.beforeSubscribe = id -> {
            if (X.equals(id)) {
                subscribesOfX.incrementAndGet();
            }
        };
        writeEvents(2);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> deliveredToX.add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate").isTrue());
        model.pauseSubscription(X);
        storage.save(X, TimeBasedCheckpoint.beginningOfTime(), CheckpointWriteCondition.any());
        int opensBefore = opensOfX();
        holdTheHandover.set(true);
        CompletableFuture<Void> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(inTheHandover.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of the resume of x reached its handover").isTrue();

        // When a start(true) is made while the handover is held, and the handover is then released
        CompletableFuture<Thread> startingThread = new CompletableFuture<>();
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> {
            startingThread.complete(Thread.currentThread());
            model.start(true);
        }, daemonExecutor("start-of-the-model"));
        await("the start(true) returned or waits on the held handover").atMost(BOUND_SECONDS, TimeUnit.SECONDS)
                .until(() -> start.isDone() || waits(startingThread.getNow(null)));
        releaseTheHandover.countDown();

        // Then the start and the resume return without throwing, x is opened in the live delegate once, through no start that resumes, and gets what is written next
        assertThat(start).as("the start(true) made while the handover was held").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resume).as("the resume of x").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate after the handover").isTrue());
        assertThat(live.resumingStarts.get()).as("the starts of the live delegate that resume").isZero();
        assertThat(opensOfX() - opensBefore).as("the opens of x in the live delegate since the resume").isEqualTo(1);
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

    private static boolean waits(Thread thread) {
        return thread != null && (thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.BLOCKED);
    }

    private int opensOfX() {
        return subscribesOfX.get() + (int) live.resumed.stream().filter(X::equals).count();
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

    // A resume of a replay that hands over opens the subscription through the live delegate's repositioned resume, so the live delegate has to offer one
    private static final class RepositionableHookedSubscriptionModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        RepositionableHookedSubscriptionModel(InMemorySubscriptionModel delegate) {
            super(delegate);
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
