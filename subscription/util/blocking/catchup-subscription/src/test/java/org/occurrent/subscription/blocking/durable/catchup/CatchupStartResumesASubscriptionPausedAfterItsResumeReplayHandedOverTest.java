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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A subscription the catch-up model handed over is paused in the live delegate, and the position stored for it is one
 * a catch-up replays from. Its resume then replays from there, and the handover resumes it in the live delegate and
 * stores the live start, so no replay is due for it afterwards. A {@code start(true)} begins to ask the live delegate
 * which subscriptions it holds paused before that handover, and asks about the subscription only once the handover has
 * resumed it and a pause made through the catch-up has paused it again. The start then finds it paused and resumes it,
 * since the resume it finds paused came after the handover, so the subscription runs once the start returns and gets
 * each event written afterwards once.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupStartResumesASubscriptionPausedAfterItsResumeReplayHandedOverTest {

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
    private final AtomicBoolean holdTheListing = new AtomicBoolean();
    private final CountDownLatch listingAsksAboutX = new CountDownLatch(1);
    private final CountDownLatch releaseTheListing = new CountDownLatch(1);
    private SubscriptionModel model;

    @AfterEach
    void release_and_shut_down() throws Exception {
        releaseTheHandover.countDown();
        releaseTheListing.countDown();
        CompletableFuture.runAsync(() -> {
            if (model != null) {
                model.shutdown();
            }
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_resumes_a_subscription_paused_after_its_resume_replay_handed_over_and_before_the_start_asked_whether_it_is_paused(String kind) throws Exception {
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

        // When a start(true) is held as its listing is about to ask the live delegate whether x is paused
        holdTheListing.set(true);
        live.beforeIsPaused = id -> {
            if (X.equals(id) && madeBy("subscriptionsTheLiveDelegateHoldsPaused") && holdTheListing.compareAndSet(true, false)) {
                listingAsksAboutX.countDown();
                HookedSubscriptionModel.awaitLatch(releaseTheListing);
            }
        };
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(listingAsksAboutX.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the listing of the start(true) is about to ask whether x is paused").isTrue();

        // And the handover resumes x in the live delegate meanwhile
        releaseTheHandover.countDown();
        assertThat(resume).as("the resume of x").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.resumed).as("the resumes of x the live delegate was asked for").contains(X));

        // And x is paused through the catch-up before the listing asks
        CompletableFuture<Void> pause = CompletableFuture.runAsync(() -> model.pauseSubscription(X), daemonExecutor("pause-of-x"));
        assertThat(pause).as("the pause of x made while the start(true) was held").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(inMemory.isPaused(X)).as("whether the live delegate holds x paused before the listing asks").isTrue();
        assertThat(start).as("the start(true) held in its listing").isNotDone();
        releaseTheListing.countDown();

        // Then the start resumes x, which gets what is written next once
        assertThat(start).as("the start(true)").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(model.isPaused(X)).as("whether x is paused once the start(true) has returned").isFalse();
        List<String> written = writeEvents(1);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToX).as("the events x got").containsSubsequence(written));
        assertThat(deliveredToX.stream().filter(written::contains)).as("the deliveries to x of the event written after the start(true)").hasSize(1);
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

    // A replay that hands over resumes the subscription in the live delegate through its repositioned resume, so the live delegate has to offer one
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
