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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A resume at the present position that runs while a replay a subscribe started is on its way to the handover, which
 * nothing holds, and the live start that replay hands over. And a resume at the present position of such a replay that
 * a pause held, which goes live from the position the resume stores.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupResumeRacesTheHandoverTest {

    private static final String ID = "subscription";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch replayHeldBeforeTheHandover = new CountDownLatch(1);
    private final CountDownLatch releaseTheReplay = new CountDownLatch(1);
    private final CountDownLatch openPending = new CountDownLatch(1);
    private final CountDownLatch releaseTheOpen = new CountDownLatch(1);
    private InMemorySubscriptionModel inMemorySubscriptionModel;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private InMemoryEventStore eventStore;
    private RecordingTheSaveOfThePresentPosition storage;
    private LiveStartLosingSubscriptionModel liveModel;
    private StreamCatchupSubscriptionModel catchup;
    private List<NameDefined> replayed;

    @BeforeEach
    void create_instances() {
        inMemorySubscriptionModel = new InMemorySubscriptionModel();
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        LocalDateTime time = LocalDateTime.now();
        replayed = List.of(nameDefined(time, "event1"), nameDefined(time, "event2"), nameDefined(time, "event3"));
        replayed.forEach(this::write);
        storage = new RecordingTheSaveOfThePresentPosition();
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, true, () -> {
        }).neverLosingAnOpen();
    }

    @AfterEach
    void shutdown() {
        releaseTheReplay.countDown();
        releaseTheOpen.countDown();
        if (catchup != null) {
            catchup.shutdown();
        }
        inMemorySubscriptionModel.shutdown();
    }

    @Test
    void goes_live_from_the_live_start_of_the_replay_and_refuses_a_resume_from_now_that_comes_while_the_replay_is_held_before_the_handover() {
        // Given
        catchup = new StreamCatchupSubscriptionModel(new HoldingTheLiveStartCheck(liveModel), eventStore, config());
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(reached(replayHeldBeforeTheHandover)).as("the replay reached the check of its live start after the bulk read and the reconcile").isTrue();
        Checkpoint liveStartOfTheReplay = liveModel.readLiveStarts.get(0);
        Checkpoint storedByTheReplay = storage.read(ID);
        assertThat(storedByTheReplay).as("position the replay stored").isNotNull().matches(GlobalCheckpoint::isGlobalCheckpoint, "a catch-up position");
        NameDefined committedAfterTheLiveStart = nameDefined(LocalDateTime.now(), "committed-after-the-live-start-of-the-replay");
        write(committedAfterTheLiveStart);

        // When
        CompletableFuture<Throwable> resumed = CompletableFuture.supplyAsync(() -> {
            storage.theResumeThread = Thread.currentThread();
            return catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()));
        });
        boolean resumeEndedWhileTheReplayWasHeld = reached(resumed);
        Checkpoint storedAfterTheRefusedResume = storage.read(ID);
        releaseTheReplay.countDown();
        Throwable thrown = resumed.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();
        await().atMost(WAIT).untilAsserted(() -> assertThat(liveModel.openedAt).as("live starts the live model opened").isNotEmpty());

        // Then
        assertAll("the test entered the window, with the replay held between its reconcile and the handover lock and the resume returned or thrown",
                () -> assertThat(resumeEndedWhileTheReplayWasHeld).as("window: the resume returned or threw while the replay was held").isTrue(),
                () -> assertThat(storage.presentPositionSaved).as("window: the resume saved no present position while the replay was held").isNotDone(),
                () -> assertThat(storedAfterTheRefusedResume).as("window: the position the replay stored is still stored after the refused resume").isEqualTo(storedByTheReplay),
                () -> assertThat(received).as("window: the event committed after the live start was not delivered by the replay, so only a live start at or before it delivers it")
                        .extracting(DomainEvent::eventId).doesNotContain(committedAfterTheLiveStart.eventId())
        );
        assertThat(received).as("events delivered, each of the replayed events once").extracting(DomainEvent::eventId)
                .containsExactlyInAnyOrderElementsOf(replayed.stream().map(DomainEvent::eventId).toList());
        // The catch-up refuses a resume of a subscription its subscribe replay runs for, before it stores anything,
        // and the replay goes live from its own live start
        assertThat(thrown).as("the catch-up refuses a resume of a subscription its subscribe replay runs for")
                .isExactlyInstanceOf(SubscriptionAlreadyRunningException.class);
        assertAll("the resume threw " + thrown + ", the stored position at the end is " + storage.read(ID),
                () -> assertThat(liveModel.openedAt).as("live starts the live model opened")
                        .containsExactly(liveStartOfTheReplay),
                () -> assertThat(storage.read(ID)).as("stored position at the end is the live start the handover of the replay stored").isEqualTo(liveStartOfTheReplay)
        );
    }

    @Test
    void goes_live_from_the_live_start_of_the_replay_and_refuses_a_resume_from_now_that_comes_after_the_handover_while_the_live_model_still_opens() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).neverLosingAnOpen().beforeTheFirstOpen(() -> {
            openPending.countDown();
            awaitLatch(releaseTheOpen);
        });
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, config());
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(reached(openPending)).as("the replay handed over and the open of the live model is pending").isTrue();
        Checkpoint liveStartOfTheReplay = liveModel.readLiveStarts.get(0);
        write(nameDefined(LocalDateTime.now(), "committed-after-the-live-start-of-the-replay"));

        // When
        CompletableFuture<Throwable> resumed = CompletableFuture.supplyAsync(() -> {
            storage.theResumeThread = Thread.currentThread();
            return catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()));
        });
        boolean resumeEnded = reached(resumed);
        boolean openedBeforeTheOpenWasReleased = !liveModel.openedAt.isEmpty();
        releaseTheOpen.countDown();
        boolean opened = false;
        try {
            await().atMost(WAIT).until(() -> !liveModel.openedAt.isEmpty());
            opened = true;
        } catch (org.awaitility.core.ConditionTimeoutException ignored) {
        }
        Throwable thrown = resumed.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();

        // Then
        boolean openedInTime = opened;
        assertAll("the test entered the window, with the open of the live model pending while the resume ran",
                () -> assertThat(resumeEnded).as("window: the resume returned or threw while the open was pending").isTrue(),
                () -> assertThat(openedBeforeTheOpenWasReleased).as("window: the live model had not opened before the open was released").isFalse(),
                () -> assertThat(openedInTime).as("window: the live model opened once the open was released").isTrue(),
                () -> assertThat(storage.read(ID)).as("window: a position is stored").isNotNull()
        );
        assertAll("the resume threw " + thrown + ", the live model opened at " + liveModel.openedAt + ", the live start of the replay is " + liveStartOfTheReplay,
                () -> assertThat(thrown).as("the resume is refused while the live model still opens the subscription")
                        .isExactlyInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(liveModel.openedAt).as("live starts the live model opened").containsExactly(liveStartOfTheReplay),
                () -> assertThat(storage.presentPositionSaved).as("the refused resume saved no present position").isNotDone(),
                () -> assertThat(storage.read(ID)).as("stored position at the end is the live start the handover of the replay stored").isEqualTo(liveStartOfTheReplay)
        );
    }

    @Test
    void goes_live_from_the_present_position_the_resume_stores_for_a_resume_from_now_of_a_subscribe_replay_a_pause_held_before_the_handover() {
        // Given a subscribe replay in the check of its live start, held there by a pause
        catchup = new StreamCatchupSubscriptionModel(new HoldingTheLiveStartCheck(liveModel), eventStore, config());
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(reached(replayHeldBeforeTheHandover)).as("the replay reached the check of its live start after the bulk read and the reconcile").isTrue();
        Checkpoint liveStartOfTheReplay = liveModel.readLiveStarts.get(0);
        catchup.pauseSubscription(ID);
        boolean pausedBeforeTheResume = catchup.isPaused(ID);
        NameDefined committedBeforeTheResume = nameDefined(LocalDateTime.now(), "committed-after-the-pause-before-the-resume");
        write(committedBeforeTheResume);

        // When the resume from now races the thread of the held replay as it leaves the check
        CompletableFuture<Throwable> resumed = CompletableFuture.supplyAsync(() -> {
            storage.theResumeThread = Thread.currentThread();
            return catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()));
        });
        releaseTheReplay.countDown();
        Throwable thrown = resumed.orTimeout(2 * WAIT.toSeconds(), TimeUnit.SECONDS).join();
        NameDefined committedAfterTheResume = nameDefined(LocalDateTime.now(), "committed-after-the-resume");
        write(committedAfterTheResume);

        // Then
        assertThat(pausedBeforeTheResume).as("window: the subscription reads as paused once the pause returned").isTrue();
        assertThat(thrown).as("what resumeSubscription(id, StartAt.now()) of the replay the pause held threw").isNull();
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events delivered once the resume from now returned").extracting(DomainEvent::eventId)
                .containsExactlyInAnyOrderElementsOf(List.of(replayed.get(0).eventId(), replayed.get(1).eventId(), replayed.get(2).eventId(), committedAfterTheResume.eventId())));
        assertAll("the stored position at the end is " + storage.read(ID) + ", the live model opened at " + liveModel.openedAt,
                () -> assertThat(catchup.isPaused(ID)).as("whether the subscription is paused after the resume").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("whether the subscription runs after the resume").isTrue(),
                () -> assertThat(storage.presentPositionSaved).as("the resume from now saved the present position").isDone(),
                () -> assertThat(liveModel.openedAt).as("live starts the live model opened, once, at the position stored at the end").containsExactly(storage.read(ID)),
                () -> assertThat(liveModel.openedAt).as("live starts the live model opened, none of them the live start of the replay the pause held").doesNotContain(liveStartOfTheReplay)
        );
    }

    @Test
    void a_resume_from_now_of_a_subscribe_replay_a_pause_held_in_its_action_goes_live_and_delivers_an_event_written_after_it() {
        // Given a subscribe replay in its action for the first event, with no hook in the live model
        CountDownLatch inTheAction = new CountDownLatch(1);
        CountDownLatch leaveTheAction = new CountDownLatch(1);
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, config());
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            if (inTheAction.getCount() == 1) {
                inTheAction.countDown();
                awaitLatch(leaveTheAction);
            }
            received.add(cloudEventConverter.toDomainEvent(cloudEvent));
        });
        assertThat(reached(inTheAction)).as("the replay reached its action").isTrue();

        // And a pause that holds the replay, which returns once the action has
        CompletableFuture<Void> paused = CompletableFuture.runAsync(() -> catchup.pauseSubscription(ID));
        await().atMost(WAIT).until(() -> catchup.isPaused(ID));
        leaveTheAction.countDown();
        paused.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();

        // When
        storage.theResumeThread = Thread.currentThread();
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()));
        NameDefined committedAfterTheResume = nameDefined(LocalDateTime.now(), "committed-after-the-resume");
        write(committedAfterTheResume);

        // Then
        assertThat(thrown).as("what resumeSubscription(id, StartAt.now()) of the replay the pause held threw").isNull();
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events delivered after the resume from now").extracting(DomainEvent::eventId)
                .contains(committedAfterTheResume.eventId()));
        assertThat(catchup.isRunning(ID)).as("whether the subscription runs after the resume").isTrue();
    }

    @Test
    void does_not_refuse_a_resume_from_now_with_the_already_running_exception_when_the_subscribe_replay_failed_before_the_live_model_got_the_subscription() {
        // Given
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, config());
        storage.failsTheNextSave.set(true);
        Subscription subscription = catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        Throwable replayEnded = catchThrowable(() -> subscription.waitUntilStarted(WAIT));
        assertThat(replayEnded).as("window: the subscribe replay ended with the failure of the save, so the subscription did not go live").isNotNull();
        assertThat(liveModel.openedAt).as("window: the live model never opened the subscription").isEmpty();

        Checkpoint storedBeforeTheResume = storage.read(ID);
        assertThat(storedBeforeTheResume).as("window: the failed save left no position stored, so the resume has none to put back").isNull();

        // When
        storage.theResumeThread = Thread.currentThread();
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()));

        // Then
        assertThat(thrown).as("the resume is not refused by the catch-up but by the live model, which does not hold the subscription")
                .isExactlyInstanceOf(IllegalStateException.class).hasMessage("Subscription " + ID + " is not paused");
        assertThat(storage.presentPositionSaved).as("the refused resume stored no present position").isNotDone();
        assertThat(storage.read(ID)).as("the refused resume stored nothing").isNull();
    }

    @Test
    void does_not_refuse_a_resume_from_now_with_the_already_running_exception_when_the_live_model_refused_the_subscription_at_the_handover() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, true, () -> {
        }).neverLosingAnOpen().beforeTheFirstOpen(() -> {
            throw new IllegalStateException("the live model refuses the subscription at the handover");
        });
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, config());
        Subscription subscription = catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        Throwable replayEnded = catchThrowable(() -> subscription.waitUntilStarted(WAIT));
        assertThat(replayEnded).as("window: the subscribe replay ended with the failure of the handover, so the subscription did not go live").isNotNull();
        assertThat(liveModel.openedAt).as("window: the live model never opened the subscription").isEmpty();

        Checkpoint storedBeforeTheResume = storage.read(ID);
        assertThat(storedBeforeTheResume).as("window: the failed handover left a catch-up position stored, which the resume replaces and then has to put back")
                .isNotNull().matches(AbstractCatchupSubscriptionModel::isCatchupCheckpoint, "a catch-up position");

        // When
        storage.theResumeThread = Thread.currentThread();
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.now()));

        // Then
        assertThat(thrown).as("the resume is not refused by the catch-up but by the live model, which does not hold the subscription")
                .isExactlyInstanceOf(IllegalStateException.class).hasMessage("Subscription " + ID + " is not paused");
        assertThat(storage.presentPositionSaved).as("the resume replaced the stored position with the present position before the live model refused it").isDone();
        assertThat(storage.read(ID)).as("stored position after the failed resume is the one stored before it").isEqualTo(storedBeforeTheResume);
    }

    private CatchupSubscriptionModelConfig config() {
        return new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
    }

    private Consumer<CloudEvent> action() {
        return cloudEvent -> received.add(cloudEventConverter.toDomainEvent(cloudEvent));
    }

    private static NameDefined nameDefined(LocalDateTime time, String name) {
        return new NameDefined(UUID.randomUUID().toString(), time, "name", name);
    }

    private void write(DomainEvent event) {
        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(List.of(event));
        eventStore.write(event.eventId(), cloudEvents);
    }

    // Stores as usual, and notes when the resume thread has saved a position that is not a catch-up's, as the resume of
    // the present position does
    private static final class RecordingTheSaveOfThePresentPosition extends InMemoryCheckpointStorage {
        final CompletableFuture<Void> presentPositionSaved = new CompletableFuture<>();
        final AtomicBoolean failsTheNextSave = new AtomicBoolean();
        volatile @Nullable Thread theResumeThread;

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (failsTheNextSave.compareAndSet(true, false)) {
                throw new IllegalStateException("the checkpoint storage failed");
            }
            Checkpoint saved = super.save(subscriptionId, checkpoint, condition);
            if (Thread.currentThread() == theResumeThread && !AbstractCatchupSubscriptionModel.isCatchupCheckpoint(checkpoint)) {
                presentPositionSaved.complete(null);
            }
            return saved;
        }
    }

    private static boolean reached(CompletableFuture<?> future) {
        try {
            future.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (java.util.concurrent.TimeoutException e) {
            return false;
        } catch (java.util.concurrent.ExecutionException e) {
            return true;
        }
    }

    private static boolean reached(CountDownLatch latch) {
        try {
            return latch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Not released within " + WAIT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    // The live model, which holds the replay the first time it is asked whether it still reaches the live start of the
    // replay, which is after the replay read everything and before it takes the handover lock
    private final class HoldingTheLiveStartCheck implements CheckpointAwareSubscriptionModel, HistoryLossReportingSubscriptions, RepositionableSubscriptions {
        private final LiveStartLosingSubscriptionModel delegate;
        private final AtomicBoolean held = new AtomicBoolean();

        private HoldingTheLiveStartCheck(LiveStartLosingSubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            if (held.compareAndSet(false, true)) {
                replayHeldBeforeTheHandover.countDown();
                awaitLatch(releaseTheReplay);
            }
            return delegate.canResumeFrom(checkpoint);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return delegate.globalCheckpoint();
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return delegate.resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
            delegate.addHistoryLossListener(listener);
        }

        @Override
        public void removeHistoryLossListener(HistoryLossListener listener) {
            delegate.removeHistoryLossListener(listener);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return delegate.restartsAt(checkpoint);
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
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }
    }
}
