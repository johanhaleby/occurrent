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
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.CatchupCheckpoints.Position;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A replay handed a subscription over to the live delegate at a live start. The live delegate can resolve the start it
 * got at any time, also after a cancel, a resume at a given position or a takeover of that live start began, and can
 * report the loss of that live start late. Neither may store anything once one of those calls began, and the call
 * returns only once a store that began before it has returned. A resume at a given position that throws changes none
 * of that.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupStoreForAHandedOverLiveStartAfterACancelOrAResumeAtAPositionTest {

    private static final String ID = "subscription";
    private static final long REPLAY_ORIGIN = 0;
    private static final Checkpoint KEPT_LIVE_START = new StringBasedCheckpoint("kept-live-start");
    private static final Checkpoint TOKEN = new StringBasedCheckpoint("token-1");
    private static final Duration RETURNS_WITHIN = Duration.ofSeconds(5);

    private InMemorySubscriptionModel eventFeed;
    private InMemoryEventStore eventStore;
    private ReplayCountingReads reads;
    private HoldingCheckpointStorage storage;
    private HoldingWriteVersionSource writeVersionSource;
    private HistoryLosingLiveModel liveModel;
    private StreamCatchupSubscriptionModel catchup;
    private final List<String> writtenIds = new CopyOnWriteArrayList<>();

    @BeforeEach
    void create_a_catch_up_over_a_live_model_that_opens_and_loses_history_on_the_calling_thread() {
        eventFeed = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(eventFeed);
        reads = new ReplayCountingReads(eventStore);
        storage = new HoldingCheckpointStorage();
        writeVersionSource = new HoldingWriteVersionSource();
        for (int i = 1; i <= 3; i++) {
            writtenIds.add(write());
        }
        liveModel = new HistoryLosingLiveModel();
        catchup = new StreamCatchupSubscriptionModel(liveModel, reads,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage, writeVersionSource).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
    }

    @AfterEach
    void shut_down() {
        storage.letTheHeldCallGo.countDown();
        writeVersionSource.letTheHeldCallGo.countDown();
        reads.letTheHeldReplaysGo.countDown();
        catchup.shutdown();
        eventFeed.shutdown();
    }

    @Test
    void a_loss_reported_after_a_resume_at_a_position_waited_for_a_store_of_the_live_start_stores_nothing_over_what_the_resume_left() {
        // Given a subscription handed over at the live start kept in the checkpoint it was started from, paused, and a resolve of the start whose store of that live start is held
        Checkpoint liveStart = handedOver(ID, fromAKeptCheckpoint());
        StartAt handedOverStart = liveModel.startOf(ID);
        catchup.pauseSubscription(ID);
        Object record = recordOfTheLiveStartHandedOver(ID);
        storage.holdTheNextSave((subscriptionId, checkpoint) -> subscriptionId.equals(ID) && checkpoint.asString().equals(liveStart.asString()), false);
        CallOnAThread resolve = new CallOnAThread(() -> resolved(handedOverStart));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the resolve's store of the live start is held").isTrue();
        CallOnAThread resume = new CallOnAThread(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(TOKEN)));
        await().atMost(15, TimeUnit.SECONDS).until(() -> resume.hasReturned() || aThreadWaitsForTheStoreLockOf(record));
        storage.letTheHeldCallGo.countDown();
        resolve.awaitEnded();
        resume.awaitEnded();
        Checkpoint storedOnceResumed = storage.read(ID);
        int savesBefore = storage.saves.size();

        // When the live model reports the loss of that live start late
        Throwable reportThrew = catchThrowable(() -> liveModel.losesTheHistoryOf(ID, liveStart));

        // Then nothing is stored over what the resume left
        List<Checkpoint> savedSince = List.copyOf(storage.saves.subList(savesBefore, storage.saves.size()));
        assertAll(
                () -> assertThat(liveModel.resumeCalls).as("the resumes of the live model").containsExactly(ID),
                () -> assertThat(reportThrew).as("thrown by the report of the loss").isNull(),
                () -> assertThat(savedSince).as("the checkpoints stored once the resume returned").noneMatch(checkpoint -> whereTheTakeoverReplaysFrom(ID, liveStart).test(ID, checkpoint)),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the loss was reported").isEqualTo(storedOnceResumed)
        );
    }

    @Test
    void a_loss_reported_after_a_resume_at_a_position_waited_for_a_resolve_that_found_its_epoch_current_returns_and_takes_nothing_over() {
        // Given a subscription handed over at a kept live start, paused, and a resolve of the start held after it found its epoch current, as it makes the record of where a takeover replays from
        Checkpoint liveStart = handedOver(ID, fromAKeptCheckpointAbovePositionZero());
        StartAt handedOverStart = liveModel.startOf(ID);
        catchup.pauseSubscription(ID);
        Object record = recordOfTheLiveStartHandedOver(ID);
        storage.holdTheStringOfTheNextSaveReadIn((subscriptionId, checkpoint) -> subscriptionId.equals(ID) && checkpoint.asString().equals(liveStart.asString()), "replayAgainFrom");
        CallOnAThread resolve = new CallOnAThread(() -> resolved(handedOverStart));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the resolve is held as it makes the record").isTrue();
        CallOnAThread resume = new CallOnAThread(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(TOKEN)));
        await().atMost(15, TimeUnit.SECONDS).until(() -> resume.hasReturned() || aThreadWaitsForTheStoreLockOf(record));
        storage.letTheHeldCallGo.countDown();
        resolve.awaitEnded();
        resume.awaitEnded();
        Object recordOnceResumed = recordOfTheLiveStartHandedOver(ID);
        Checkpoint storedOnceResumed = storage.read(ID);
        int replaysBefore = reads.scopesOpened.get();

        // When the live model reports the loss of that live start late
        Throwable reportThrew = catchThrowable(() -> liveModel.losesTheHistoryOf(ID, liveStart));

        // Then the report returns, no record is left for the subscription, and no replay takes the loss over
        assertAll(
                () -> assertThat(reportThrew).as("thrown by the report of the loss").isNull(),
                () -> assertThat(recordOnceResumed).as("the record of the live start handed over once the resume returned").isNull(),
                () -> assertThat(reads.scopesOpened.get()).as("the replays opened once the loss was reported").isEqualTo(replaysBefore),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the loss was reported").isEqualTo(storedOnceResumed)
        );
    }

    @Test
    void a_resolve_of_the_start_after_a_cancel_returned_stores_nothing() {
        // Given a subscription handed over, the start the live model got, and a cancel that returned
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        StartAt handedOverStart = liveModel.startOf(ID);
        catchup.cancelSubscription(ID);
        assertThat(storage.read(ID)).as("the checkpoint stored once the cancel returned").isNull();

        // When the live model resolves that start again
        StartAt resolved = resolved(handedOverStart);

        // Then it goes live from the live start, and nothing is stored and no record is kept for the subscription
        assertAll(
                () -> assertThat(resolved).as("the start resolved").isInstanceOfSatisfying(StartAtCheckpoint.class, at ->
                        assertThat(at.checkpoint.asString()).as("the checkpoint the start resolved to").isEqualTo(liveStart.asString())),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the start was resolved").isNull(),
                () -> assertThat(recordOfTheLiveStartHandedOver(ID)).as("the record of the live start handed over").isNull()
        );
    }

    @Test
    void a_cancel_while_the_first_resolve_of_the_start_reads_the_stored_position_returns_and_the_resolve_then_stores_nothing() {
        // Given a subscription handed over to a live model that resolves the start only once the handover returned, and that first resolve's read of the stored position held
        liveModel.resolvesTheNextSubscribedStartLater();
        catchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        await().atMost(15, TimeUnit.SECONDS).until(() -> liveModel.isRunning(ID) && !catchup.isCatchingUp(ID));
        assertThat(recordOfTheLiveStartHandedOver(ID)).as("the record of the live start handed over before the start is resolved").isNull();
        StartAt handedOverStart = liveModel.startOf(ID);
        storage.holdTheNextReadOf(ID);
        CallOnAThread resolve = new CallOnAThread(() -> resolved(handedOverStart));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the resolve's read of the stored position is held").isTrue();

        // When the subscription is cancelled while that read is held
        CallOnAThread cancel = new CallOnAThread(() -> catchup.cancelSubscription(ID));
        boolean cancelReturned = waitUpTo(RETURNS_WITHIN, cancel::hasReturned);
        storage.letTheHeldCallGo.countDown();
        resolve.awaitEnded();
        cancel.awaitEnded();

        // Then the cancel returned while the read was held, and nothing is stored for the subscription once the resolve returned
        assertAll(
                () -> assertThat(cancelReturned).as("whether the cancel returned while the resolve's read was held").isTrue(),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the cancel and the resolve returned").isNull(),
                () -> assertThat(recordOfTheLiveStartHandedOver(ID)).as("the record of the live start handed over").isNull()
        );
    }

    @Test
    void a_cancel_while_a_late_loss_asks_the_write_version_source_returns_and_the_loss_then_stores_nothing() {
        // Given a subscription handed over and paused, and a late loss of its live start whose call of the write version source is held
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        catchup.pauseSubscription(ID);
        writeVersionSource.holdTheNextCallFor(ID);
        CallOnAThread report = new CallOnAThread(() -> liveModel.losesTheHistoryOfTheRunPaused(ID, liveStart));
        assertThat(awaitUpTo15Seconds(writeVersionSource.aCallIsHeld)).as("whether the loss's call of the write version source is held").isTrue();

        // When the subscription is cancelled while that call is held
        CallOnAThread cancel = new CallOnAThread(() -> catchup.cancelSubscription(ID));
        boolean cancelReturned = waitUpTo(RETURNS_WITHIN, cancel::hasReturned);
        writeVersionSource.letTheHeldCallGo.countDown();
        report.awaitEnded();
        cancel.awaitEnded();

        // Then the cancel returned while the call was held, and nothing is stored for the subscription once the loss was answered
        assertAll(
                () -> assertThat(cancelReturned).as("whether the cancel returned while the loss's call of the write version source was held").isTrue(),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the cancel and the report of the loss returned").isNull()
        );
    }

    @Test
    void a_resolve_of_the_start_the_replay_that_handed_over_made_stores_nothing_once_a_takeover_s_replay_started() {
        // Given a subscription handed over and paused, the start the live model got, and a late loss of its live start whose takeover's replay is held before it reads
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        StartAt handedOverStart = liveModel.startOf(ID);
        catchup.pauseSubscription(ID);
        reads.holdEveryReplayFromNowOn();
        int replaysBefore = reads.scopesOpened.get();
        liveModel.losesTheHistoryOfTheRunPaused(ID, liveStart);
        await().atMost(15, TimeUnit.SECONDS).until(() -> reads.scopesOpened.get() > replaysBefore);
        Checkpoint storedOnceTakenOver = storage.read(ID);
        int savesBefore = storage.saves.size();

        // When the live model resolves the start it got from the replay that handed over
        StartAt resolved = resolved(handedOverStart);

        // Then it goes live from the live start, and stores nothing and keeps no record of it
        List<Checkpoint> savedSince = List.copyOf(storage.saves.subList(savesBefore, storage.saves.size()));
        assertAll(
                () -> assertThat(storedOnceTakenOver).as("the checkpoint stored once the takeover's replay started").satisfies(stored ->
                        assertThat(whereTheTakeoverReplaysFrom(ID, liveStart).test(ID, stored)).as("whether %s is where the takeover replays from", stored).isTrue()),
                () -> assertThat(resolved).as("the start resolved").isInstanceOfSatisfying(StartAtCheckpoint.class, at ->
                        assertThat(at.checkpoint.asString()).as("the checkpoint the start resolved to").isEqualTo(liveStart.asString())),
                () -> assertThat(savedSince).as("the checkpoints stored by the resolve").isEmpty(),
                () -> assertThat(recordOfTheLiveStartHandedOver(ID)).as("the record of the live start handed over").isNull()
        );
    }

    @Test
    void a_loss_reported_after_a_resume_at_a_position_threw_is_taken_over_and_stores_where_the_takeover_replays_from() {
        // Given a subscription handed over and paused, and a resume at a position that the live model threw from
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        catchup.pauseSubscription(ID);
        liveModel.failingTheNextRepositioningResumeWith(new IllegalStateException("live model refuses the resume"));
        Throwable resumeThrew = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(TOKEN)));
        reads.holdEveryReplayFromNowOn();

        // When the live model reports the loss of the live start late
        Throwable reportThrew = catchThrowable(() -> liveModel.losesTheHistoryOfTheRunPaused(ID, liveStart));

        // Then the catch-up takes the loss over, and storage holds where the takeover replays from
        Checkpoint stored = storage.read(ID);
        assertAll(
                () -> assertThat(resumeThrew).as("thrown by the resume at a position").isInstanceOf(IllegalStateException.class),
                () -> assertThat(reportThrew).as("thrown by the report of the loss").isNull(),
                () -> assertThat(stored).as("the checkpoint stored once the loss was reported").isNotNull().satisfies(checkpoint ->
                        assertThat(whereTheTakeoverReplaysFrom(ID, liveStart).test(ID, checkpoint)).as("whether %s is where the takeover replays from", checkpoint).isTrue()),
                () -> assertThat(liveModel.isPaused(ID)).as("whether the live model holds the subscription paused for the takeover").isTrue(),
                () -> assertThat(liveModel.restartedFromNow).as("the subscriptions the live model restarted from now").isEmpty()
        );
    }

    private Checkpoint handedOver(String subscriptionId, StartAt startAt) {
        catchup.subscribe(subscriptionId, startAt, event -> {
        });
        await().atMost(15, TimeUnit.SECONDS).until(() -> liveModel.isRunning(subscriptionId) && !catchup.isCatchingUp(subscriptionId) && recordOfTheLiveStartHandedOver(subscriptionId) != null);
        Checkpoint liveStart = storage.read(subscriptionId);
        assertThat(liveStart).as("the checkpoint stored once %s was handed over", subscriptionId).isNotNull()
                .satisfies(stored -> assertThat(CatchupCheckpoints.isMarked(stored)).as("whether %s is a catch-up checkpoint and not the live start", stored.asString()).isFalse());
        return liveStart;
    }

    // As the live model resolves a start it was handed
    private static StartAt resolved(StartAt handedOverStart) {
        return handedOverStart.get(new SubscriptionModelContext(HistoryLosingLiveModel.class));
    }

    // A catch-up position at the replay origin that goes live from liveStart, as a takeover of liveStart stores
    private static BiPredicate<String, Checkpoint> whereTheTakeoverReplaysFrom(String subscriptionId, Checkpoint liveStart) {
        return (id, checkpoint) -> id.equals(subscriptionId) && CatchupCheckpoints.isPosition(checkpoint) && CatchupCheckpoints.parse(checkpoint) instanceof Position position
                                   && position.position() <= REPLAY_ORIGIN && position.liveFrom().asString().equals(liveStart.asString());
    }

    // The record the catch-up keeps of the live start it last handed the subscription over at, null when it keeps none
    private @Nullable Object recordOfTheLiveStartHandedOver(String subscriptionId) {
        try {
            Field handedOver = AbstractCatchupSubscriptionModel.class.getDeclaredField("handedOver");
            handedOver.setAccessible(true);
            return ((Map<?, ?>) handedOver.get(catchup)).get(subscriptionId);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean aThreadWaitsForTheStoreLockOf(Object record) {
        try {
            Method storeLock = record.getClass().getDeclaredMethod("storeLock");
            storeLock.setAccessible(true);
            return ((ReentrantLock) storeLock.invoke(record)).hasQueuedThreads();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    // A catch-up checkpoint at the replay origin that goes live from KEPT_LIVE_START, as one the application stored with its state
    private StartAt fromAKeptCheckpoint() {
        return StartAt.checkpoint(new StringBasedCheckpoint(CatchupCheckpoints.format(REPLAY_ORIGIN, REPLAY_ORIGIN, writtenIds.size(), KEPT_LIVE_START)));
    }

    // As fromAKeptCheckpoint, from position 1, so the record of where a takeover replays from reads the live start as a string
    private StartAt fromAKeptCheckpointAbovePositionZero() {
        return StartAt.checkpoint(new StringBasedCheckpoint(CatchupCheckpoints.format(1, 1, writtenIds.size(), KEPT_LIVE_START)));
    }

    private static StartAt fromTheBeginning() {
        return StartAt.checkpoint(GlobalCheckpoint.of(REPLAY_ORIGIN));
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return id;
    }

    // False once timeout passes without condition holding, for what must happen while something is held
    private static boolean waitUpTo(Duration timeout, BooleanSupplier condition) {
        try {
            await().atMost(timeout).until(condition::getAsBoolean);
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    private static boolean awaitUpTo15Seconds(CountDownLatch latch) {
        try {
            return latch.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
