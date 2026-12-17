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
import org.occurrent.subscription.CheckpointWriteCondition;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A replay handed a subscription over to the live delegate at a live start, and the catch-up keeps a record of it.
 * Where a takeover of that live start replays from, and the live start itself when the live delegate resolves the start
 * again, are stored under the record's store lock. A store held up in the checkpoint storage or in the write version
 * source holds up only what has to come after it, the cancel's delete of the checkpoint, and no call that holds a lock
 * other subscriptions need, a resolve of the start, or a shutdown.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupStoreForAHandedOverLiveStartHoldsUpNoOtherCallTest {

    private static final String ID = "subscription";
    private static final String OTHER_ID = "other subscription";
    private static final long REPLAY_ORIGIN = 0;
    private static final Checkpoint KEPT_LIVE_START = new StringBasedCheckpoint("kept-live-start");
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
    void a_resume_that_waits_for_the_store_of_where_a_takeover_replays_from_holds_up_neither_the_resume_of_another_subscription_nor_a_shutdown() {
        // Given two subscriptions handed over and paused, and a late loss of the first one's live start whose store of where the takeover replays from is held in the storage
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        handedOver(OTHER_ID, fromTheBeginning());
        catchup.pauseSubscription(ID);
        catchup.pauseSubscription(OTHER_ID);
        Object record = recordOfTheLiveStartHandedOver(ID);
        storage.holdTheNextSave(whereTheTakeoverReplaysFrom(ID, liveStart), false);
        CallOnAThread report = new CallOnAThread(() -> liveModel.losesTheHistoryOfTheRunPaused(ID, liveStart));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the store of where the takeover replays from is held").isTrue();
        CallOnAThread resume = new CallOnAThread(() -> catchup.resumeSubscription(ID));
        await().atMost(15, TimeUnit.SECONDS).until(() -> resume.hasReturned() || aThreadWaitsForTheStoreLockOf(record));

        // When the other subscription is resumed, and the model is shut down, while the resume of the first one waits for that store
        CallOnAThread otherResume = new CallOnAThread(() -> catchup.resumeSubscription(OTHER_ID));
        boolean otherResumeReturned = waitUpTo(RETURNS_WITHIN, otherResume::hasReturned);
        CallOnAThread shutdown = new CallOnAThread(catchup::shutdown);
        boolean shutdownReturned = waitUpTo(RETURNS_WITHIN, shutdown::hasReturned);
        storage.letTheHeldCallGo.countDown();

        // Then both returned while the store was still held
        assertAll(
                () -> assertThat(otherResumeReturned).as("whether the pause and the resume of the other subscription returned while the store was held").isTrue(),
                () -> assertThat(shutdownReturned).as("whether the shutdown returned while the store was held").isTrue()
        );
        otherResume.awaitEnded();
        shutdown.awaitEnded();
        awaitReturned(report);
        awaitReturned(resume);
    }

    @Test
    void a_start_resolved_again_while_the_store_of_where_a_takeover_replays_from_is_held_returns_the_live_start_at_once_and_stores_nothing() {
        // Given a subscription handed over and paused, and a late loss of its live start whose store of where the takeover replays from is held once it wrote
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        StartAt handedOverStart = liveModel.startOf(ID);
        catchup.pauseSubscription(ID);
        storage.holdTheNextSave(whereTheTakeoverReplaysFrom(ID, liveStart), true);
        CallOnAThread report = new CallOnAThread(() -> liveModel.losesTheHistoryOfTheRunPaused(ID, liveStart));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the store of where the takeover replays from is held").isTrue();
        int savesBefore = storage.saves.size();

        // When the live model resolves the start it was handed meanwhile
        AtomicReference<@Nullable StartAt> resolved = new AtomicReference<>();
        CallOnAThread resolve = new CallOnAThread(() -> resolved.set(handedOverStart.get(new SubscriptionModelContext(HistoryLosingLiveModel.class))));
        boolean resolveReturned = waitUpTo(RETURNS_WITHIN, resolve::hasReturned);
        List<Checkpoint> savedWhileHeld = List.copyOf(storage.saves.subList(savesBefore, storage.saves.size()));
        storage.letTheHeldCallGo.countDown();

        // Then it returned the live start handed over while the store was held, and stored nothing
        assertAll(
                () -> assertThat(resolveReturned).as("whether the start resolved while the store was held").isTrue(),
                () -> assertThat(resolved.get()).as("the start resolved").isInstanceOfSatisfying(StartAtCheckpoint.class, at ->
                        assertThat(at.checkpoint.asString()).as("the checkpoint the start resolved to").isEqualTo(liveStart.asString())),
                () -> assertThat(savedWhileHeld).as("the checkpoints stored while the store was held").isEmpty()
        );
        resolve.awaitEnded();
        report.awaitEnded();
    }

    @Test
    void a_cancel_while_a_resolve_of_the_start_reads_the_stored_position_returns_and_the_resolve_then_stores_nothing() {
        // Given a subscription handed over at the live start kept in the checkpoint it was started from, and a resolve of the start whose read of the stored position is held
        Checkpoint liveStart = handedOver(ID, fromAKeptCheckpoint());
        StartAt handedOverStart = liveModel.startOf(ID);
        storage.holdTheNextReadOf(ID);
        CallOnAThread resolve = new CallOnAThread(() -> handedOverStart.get(new SubscriptionModelContext(HistoryLosingLiveModel.class)));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the resolve's read of the stored position is held").isTrue();

        // When the subscription is cancelled while that read is held
        CallOnAThread cancel = new CallOnAThread(() -> catchup.cancelSubscription(ID));
        boolean cancelReturned = waitUpTo(RETURNS_WITHIN, cancel::hasReturned);
        storage.letTheHeldCallGo.countDown();
        resolve.awaitEnded();
        cancel.awaitEnded();

        // Then the cancel returned while the read was held, and nothing is stored for the subscription once the resolve returned
        assertAll(
                () -> assertThat(liveStart).as("the live start handed over").isEqualTo(KEPT_LIVE_START),
                () -> assertThat(cancelReturned).as("whether the cancel returned while the resolve's read was held").isTrue(),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the cancel and the resolve returned").isNull()
        );
    }

    @Test
    void a_cancel_while_a_resolve_of_the_start_stores_the_live_start_deletes_the_checkpoint_only_once_that_store_returned() {
        // Given a subscription handed over at the live start kept in the checkpoint it was started from, and a resolve of the start whose store of that live start is held
        Checkpoint liveStart = handedOver(ID, fromAKeptCheckpoint());
        StartAt handedOverStart = liveModel.startOf(ID);
        Object record = recordOfTheLiveStartHandedOver(ID);
        storage.holdTheNextSave((subscriptionId, checkpoint) -> subscriptionId.equals(ID) && checkpoint.asString().equals(liveStart.asString()), false);
        CallOnAThread resolve = new CallOnAThread(() -> handedOverStart.get(new SubscriptionModelContext(HistoryLosingLiveModel.class)));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the resolve's store of the live start is held").isTrue();

        // When the subscription is cancelled while that store is held
        CallOnAThread cancel = new CallOnAThread(() -> catchup.cancelSubscription(ID));
        await().atMost(15, TimeUnit.SECONDS).until(() -> storage.deletes.get() > 0 || cancel.hasReturned() || aThreadWaitsForTheStoreLockOf(record));
        int deletesWhileHeld = storage.deletes.get();
        storage.letTheHeldCallGo.countDown();
        resolve.awaitEnded();
        cancel.awaitEnded();

        // Then the cancel deleted nothing while the store was held, and nothing is stored once both returned
        assertAll(
                () -> assertThat(deletesWhileHeld).as("the deletes made while the resolve's store of the live start was held").isZero(),
                () -> assertThat(storage.deletes).as("the deletes made once the store returned").hasValue(1),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the cancel and the resolve returned").isNull()
        );
    }

    @Test
    void a_takeover_due_while_a_replay_a_resume_started_runs_starts_no_second_replay() {
        // Given a subscription handed over and paused, a storage that holds where a takeover of that live start replays from, as once the store before the answer wrote it, and a resume whose replay from there is held before it reads
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        catchup.pauseSubscription(ID);
        storage.save(ID, new StringBasedCheckpoint(CatchupCheckpoints.format(REPLAY_ORIGIN, REPLAY_ORIGIN, writtenIds.size(), liveStart)), CheckpointWriteCondition.any());
        reads.holdEveryReplayFromNowOn();
        int replaysBefore = reads.scopesOpened.get();
        CallOnAThread resume = new CallOnAThread(() -> catchup.resumeSubscription(ID));
        await().atMost(15, TimeUnit.SECONDS).until(() -> reads.scopesOpened.get() > replaysBefore || resume.hasReturned() && !catchup.isCatchingUp(ID));
        assertThat(reads.scopesOpened.get() - replaysBefore).as("replays the resume started").isEqualTo(1);

        // When the live model reports late the loss of that live start, and the takeover that answer asks for is due
        CallOnAThread report = new CallOnAThread(() -> liveModel.losesTheHistoryOfTheRunPaused(ID, liveStart));
        report.awaitEnded();
        await().atMost(15, TimeUnit.SECONDS).until(() -> recordOfTheLiveStartHandedOver(ID) == null);
        boolean aSecondReplayStarted = waitUpTo(Duration.ofSeconds(2), () -> reads.scopesOpened.get() - replaysBefore > 1);
        reads.letTheHeldReplaysGo.countDown();
        resume.awaitEnded();

        // Then only the replay the resume started runs
        assertAll(
                () -> assertThat(liveModel.lossesReported).as("the losses the live model reported").containsExactly(liveStart),
                () -> assertThat(aSecondReplayStarted).as("whether a second replay started, opened on %s", reads.openedOn).isFalse()
        );
    }

    @Test
    void a_pause_and_a_resume_of_another_subscription_return_while_a_start_s_store_of_where_a_takeover_replays_from_is_held() {
        // Given two subscriptions handed over, and a stopped model whose live model has since lost the history from the first one's live start
        Checkpoint liveStart = handedOver(ID, fromTheBeginning());
        handedOver(OTHER_ID, fromTheBeginning());
        catchup.stop();
        liveModel.withoutHistoryBack(liveStart);
        storage.holdTheNextSave(whereTheTakeoverReplaysFrom(ID, liveStart), false);
        CallOnAThread start = new CallOnAThread(() -> catchup.start(true));
        assertThat(awaitUpTo15Seconds(storage.aCallIsHeld)).as("whether the start's store of where the takeover replays from is held").isTrue();

        // When the other subscription, which the start resumed, is paused and resumed while the start's store of where the takeover replays from is held
        CallOnAThread otherResume = new CallOnAThread(() -> {
            catchup.pauseSubscription(OTHER_ID);
            catchup.resumeSubscription(OTHER_ID);
        });
        boolean otherResumeReturned = waitUpTo(RETURNS_WITHIN, otherResume::hasReturned);
        storage.letTheHeldCallGo.countDown();

        // Then the pause and the resume of the other subscription returned while the store was held
        assertAll(
                () -> assertThat(liveModel.lossesReported).as("the losses the live model reported").containsExactly(liveStart),
                () -> assertThat(otherResumeReturned).as("whether the pause and the resume of the other subscription returned while the store was held").isTrue()
        );
        otherResume.awaitEnded();
        awaitReturned(start);
    }

    @Test
    void a_cancel_of_another_subscription_returns_while_the_write_version_source_a_resolve_of_the_start_asks_is_held() {
        // Given two subscriptions handed over at the live start kept in the checkpoint each was started from, and a resolve of the first one's start whose call of the write version source is held
        handedOver(ID, fromAKeptCheckpoint());
        handedOver(OTHER_ID, fromAKeptCheckpoint());
        StartAt handedOverStart = liveModel.startOf(ID);
        writeVersionSource.holdTheNextCallFor(ID);
        CallOnAThread resolve = new CallOnAThread(() -> handedOverStart.get(new SubscriptionModelContext(HistoryLosingLiveModel.class)));
        assertThat(awaitUpTo15Seconds(writeVersionSource.aCallIsHeld)).as("whether the resolve's call of the write version source is held").isTrue();

        // When the other subscription is cancelled while that call is held
        CallOnAThread cancel = new CallOnAThread(() -> catchup.cancelSubscription(OTHER_ID));
        boolean cancelReturned = waitUpTo(RETURNS_WITHIN, cancel::hasReturned);
        writeVersionSource.letTheHeldCallGo.countDown();
        resolve.awaitEnded();
        cancel.awaitEnded();

        // Then the cancel returned while the call was held
        assertAll(
                () -> assertThat(cancelReturned).as("whether the cancel of the other subscription returned while the resolve's call of the write version source was held").isTrue(),
                () -> assertThat(storage.read(OTHER_ID)).as("the checkpoint stored for the other subscription once the cancel returned").isNull()
        );
    }

    @Test
    void a_cancel_while_the_write_version_source_a_resolve_of_the_start_asks_is_held_returns_and_the_resolve_then_stores_nothing() {
        // Given a subscription handed over at the live start kept in the checkpoint it was started from, and a resolve of the start whose call of the write version source is held
        handedOver(ID, fromAKeptCheckpoint());
        StartAt handedOverStart = liveModel.startOf(ID);
        writeVersionSource.holdTheNextCallFor(ID);
        CallOnAThread resolve = new CallOnAThread(() -> handedOverStart.get(new SubscriptionModelContext(HistoryLosingLiveModel.class)));
        assertThat(awaitUpTo15Seconds(writeVersionSource.aCallIsHeld)).as("whether the resolve's call of the write version source is held").isTrue();

        // When the subscription is cancelled while that call is held
        CallOnAThread cancel = new CallOnAThread(() -> catchup.cancelSubscription(ID));
        boolean cancelReturned = waitUpTo(RETURNS_WITHIN, cancel::hasReturned);
        writeVersionSource.letTheHeldCallGo.countDown();
        resolve.awaitEnded();
        cancel.awaitEnded();

        // Then the cancel returned while the call was held, and nothing is stored for the subscription once the resolve returned
        assertAll(
                () -> assertThat(cancelReturned).as("whether the cancel returned while the resolve's call of the write version source was held").isTrue(),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the cancel and the resolve returned").isNull()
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

    private static StartAt fromTheBeginning() {
        return StartAt.checkpoint(GlobalCheckpoint.of(REPLAY_ORIGIN));
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return id;
    }

    // Once the test let go of what held it, whatever the call threw, since it may have run past a shutdown
    private static void awaitReturned(CallOnAThread call) {
        await().atMost(15, TimeUnit.SECONDS).until(call::hasReturned);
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
