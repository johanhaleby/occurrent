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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.OffsetDateTime;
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
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A subscription the catch-up model handed over is paused in the live delegate, and the position stored for it is one
 * a catch-up replays from. Its resume then replays from there and hands it over to the live delegate. A
 * {@code start(true)} made while that replay holds the handover lock also resumes the subscription, once the replay has
 * handed it over. A live delegate that refuses a resume of a subscription that runs opens it once in all, and it gets
 * what is written afterwards once. A {@code start(true)} made while the replay still replays, before its handover, leaves
 * the opening to that handover.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupStartWhileAResumeReplayHandsOverTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 20;

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final List<String> deliveredToX = new CopyOnWriteArrayList<>();
    private final AtomicBoolean holdTheHandover = new AtomicBoolean();
    private final CountDownLatch inTheHandover = new CountDownLatch(1);
    private final CountDownLatch releaseTheHandover = new CountDownLatch(1);
    private final AtomicInteger startAttemptsOnTheClaimOfX = new AtomicInteger();
    private final CountDownLatch startAtTheClaimOfX = new CountDownLatch(1);
    private final AtomicBoolean handoverHeldAtTheFirstClaimAttempt = new AtomicBoolean();
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final Logger modelLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
    private OpenCountingSubscriptionModel live;
    private SubscriptionModel model;

    @BeforeEach
    void record_what_the_model_logs() {
        logged.list = new CopyOnWriteArrayList<>();
        logged.start();
        modelLog.addAppender(logged);
    }

    @AfterEach
    void release_and_shut_down() throws Exception {
        releaseTheHandover.countDown();
        try {
            CompletableFuture.runAsync(() -> {
                if (model != null) {
                    model.shutdown();
                }
                inMemory.shutdown();
            }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
        } finally {
            modelLog.detachAppender(logged);
            logged.stop();
        }
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_while_a_resume_replay_holds_the_handover_leaves_x_opened_once_by_a_live_delegate_that_refuses_a_running_subscription(String kind) throws Exception {
        live = new OpenCountingSubscriptionModel(inMemory);

        startTrueWhileTheResumeReplayOfXHoldsTheHandover(kind);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_while_a_resume_replay_still_replays_leaves_the_opening_of_x_to_the_handover_of_that_replay(String kind) throws Exception {
        // Given x handed over and paused, with a catch-up position stored for it, and a resume of x whose replay is held in x's action, before its handover
        live = new OpenCountingSubscriptionModel(inMemory);
        createTheModel(kind);
        writeEvents(2);
        AtomicBoolean holdTheReplay = new AtomicBoolean();
        CountDownLatch inTheReplay = new CountDownLatch(1);
        CountDownLatch releaseTheReplay = new CountDownLatch(1);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
            deliveredToX.add(event.getId());
            if (holdTheReplay.compareAndSet(true, false)) {
                inTheReplay.countDown();
                HookedSubscriptionModel.awaitLatch(releaseTheReplay);
            }
        });
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate").isTrue());
        model.pauseSubscription(X);
        storage.save(X, TimeBasedCheckpoint.beginningOfTime(), CheckpointWriteCondition.any());
        int opensBefore = live.opensOfX.get();
        holdTheReplay.set(true);
        CompletableFuture<Void> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        try {
            assertThat(inTheReplay.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of the resume of x reached x's action").isTrue();

            // When a start(true) is made while the replay is held, and the replay is then released
            Set<Thread> startingTheLiveDelegate = ConcurrentHashMap.newKeySet();
            CountDownLatch startAskedWhetherXIsPaused = new CountDownLatch(1);
            AtomicBoolean replayHeldWhenTheStartAsked = new AtomicBoolean();
            live.beforeStart = () -> startingTheLiveDelegate.add(Thread.currentThread());
            live.beforeIsPaused = id -> {
                if (X.equals(id) && startingTheLiveDelegate.contains(Thread.currentThread()) && startAskedWhetherXIsPaused.getCount() > 0) {
                    replayHeldWhenTheStartAsked.set(releaseTheReplay.getCount() > 0);
                    startAskedWhetherXIsPaused.countDown();
                }
            };
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
            assertThat(startAskedWhetherXIsPaused.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the start(true) asked the live delegate whether x is paused").isTrue();
            assertThat(replayHeldWhenTheStartAsked).as("whether the replay was held when the start(true) asked whether x is paused").isTrue();
            await("the start(true) returned or waits for x's claim after its turn").atMost(BOUND_SECONDS, TimeUnit.SECONDS)
                    .until(() -> start.isDone() || startAttemptsOnTheClaimOfX.get() > 1);
            int opensWhileTheReplayWasHeld = live.opensOfX.get() - opensBefore;
            List<String> resumesAskedWhileTheReplayWasHeld = List.copyOf(live.resumed);
            releaseTheReplay.countDown();

            // Then x wasn't opened beneath its replay, the start and the resume return without throwing, x runs, the live delegate opened it once, nothing was logged at ERROR, and x gets what is written next once
            assertThat(opensWhileTheReplayWasHeld).as("the opens of x the live delegate accepted while the replay of x was held, of the resumes it was asked for %s", resumesAskedWhileTheReplayWasHeld).isZero();
            assertThat(start).as("the start(true) made while the replay was held").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
            assertThat(resume).as("the resume of x").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
            await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate after the handover").isTrue());
            assertThat(model.isRunning(X)).as("whether x runs in the catch-up model after the handover").isTrue();
            assertThat(live.opensOfX.get() - opensBefore).as("the opens of x the live delegate accepted since the resume, of the resumes it was asked for %s", live.resumed).isEqualTo(1);
            List<String> written = writeEvents(1);
            await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToX).as("the events x got").containsSubsequence(written));
            assertThat(deliveredToX.stream().filter(written::contains)).as("the deliveries to x of the event written after the handover").hasSize(1);
            assertThat(logged.list.stream().filter(event -> event.getLevel() == Level.ERROR).map(ILoggingEvent::getFormattedMessage))
                    .as("what the model logged at ERROR").isEmpty();
        } finally {
            releaseTheReplay.countDown();
        }
    }

    private void startTrueWhileTheResumeReplayOfXHoldsTheHandover(String kind) throws Exception {
        // Given x handed over and paused, with a catch-up position stored for it, and a resume of x whose replay is held in its handover
        createTheModel(kind);
        writeEvents(2);
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> deliveredToX.add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate").isTrue());
        model.pauseSubscription(X);
        storage.save(X, TimeBasedCheckpoint.beginningOfTime(), CheckpointWriteCondition.any());
        int opensBefore = live.opensOfX.get();
        holdTheHandover.set(true);
        CompletableFuture<Void> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(X), daemonExecutor("resume-of-x"));
        assertThat(inTheHandover.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the replay of the resume of x reached its handover").isTrue();

        // When a start(true) is made while the handover is held, and the handover is then released
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(startAtTheClaimOfX.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the start(true) reached an attempt on x's claim").isTrue();
        assertThat(handoverHeldAtTheFirstClaimAttempt).as("whether the handover was held at the first attempt of the start(true) on x's claim").isTrue();
        releaseTheHandover.countDown();

        // Then the start and the resume return without throwing, x runs, the live delegate opened it once, nothing was logged at ERROR, and x gets what is written next once
        assertThat(start).as("the start(true) made while the handover was held").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resume).as("the resume of x").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(X)).as("whether x runs in the live delegate after the handover").isTrue());
        assertThat(model.isRunning(X)).as("whether x runs in the catch-up model after the handover").isTrue();
        assertThat(live.resumingStarts.get()).as("the starts of the live delegate that resume").isZero();
        assertThat(live.opensOfX.get() - opensBefore).as("the opens of x the live delegate accepted since the resume, of the resumes it was asked for %s", live.resumed).isEqualTo(1);
        List<String> written = writeEvents(1);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredToX).as("the events x got").containsSubsequence(written));
        assertThat(deliveredToX.stream().filter(written::contains)).as("the deliveries to x of the event written after the handover").hasSize(1);
        assertThat(logged.list.stream().filter(event -> event.getLevel() == Level.ERROR).map(ILoggingEvent::getFormattedMessage))
                .as("what the model logged at ERROR").isEmpty();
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
        Consumer<String> atTheClaim = id -> {
            if (X.equals(id)) {
                startAttemptsOnTheClaimOfX.incrementAndGet();
                if (startAtTheClaimOfX.getCount() > 0) {
                    handoverHeldAtTheFirstClaimAttempt.set(inTheHandover.getCount() == 0 && releaseTheHandover.getCount() > 0);
                }
                startAtTheClaimOfX.countDown();
            }
        };
        if (kind.equals("stream")) {
            StreamCatchupSubscriptionModel stream = new StreamCatchupSubscriptionModel(live, eventStore, config);
            stream.runBetweenTheHandoverLockAndTheHandover(hook);
            stream.runBeforeAStartResumeTakesTheClaim(atTheClaim);
            model = stream;
        } else {
            CatchupSubscriptionModel dispatcher = new CatchupSubscriptionModel(live, eventStore, config);
            dispatcher.runBetweenTheHandoverLockAndTheHandover(hook);
            dispatcher.runBeforeAStartResumeTakesTheClaim(atTheClaim);
            model = dispatcher;
        }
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

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // Counts the opens of x it accepts, a subscribe or a resume that returned. A resume of a replay that hands over opens
    // the subscription through the repositioned resume, so this offers one
    static final class OpenCountingSubscriptionModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        final AtomicInteger opensOfX = new AtomicInteger();
        final AtomicInteger resumingStarts = new AtomicInteger();

        OpenCountingSubscriptionModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            if (resumeSubscriptionsAutomatically) {
                resumingStarts.incrementAndGet();
            }
            super.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            Subscription subscription = super.subscribe(subscriptionId, filter, startAt, action);
            countAnOpenOf(subscriptionId);
            return subscription;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            Subscription subscription = super.resumeSubscription(subscriptionId);
            countAnOpenOf(subscriptionId);
            return subscription;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }

        private void countAnOpenOf(String subscriptionId) {
            if (X.equals(subscriptionId)) {
                opensOfX.incrementAndGet();
            }
        }
    }
}
