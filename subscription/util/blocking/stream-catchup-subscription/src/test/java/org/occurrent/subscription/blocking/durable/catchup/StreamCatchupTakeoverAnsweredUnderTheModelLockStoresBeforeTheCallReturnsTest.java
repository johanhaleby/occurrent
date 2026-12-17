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
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.CatchupCheckpoints.Position;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * The live delegate's start resumes a subscription at the live start a replay handed it over at, finds that history
 * gone and asks the catch-up what to do on the thread that runs the start, which holds the catch-up's model lock.
 * Nothing is stored under that lock, so the catch-up stores where the takeover replays from once the start released
 * it, before the start returns, and the takeover's replay starts only after that store. A shutdown in between still
 * has it stored.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupTakeoverAnsweredUnderTheModelLockStoresBeforeTheCallReturnsTest {

    private static final String ID = "subscription";
    private static final long REPLAY_ORIGIN = 0;
    private static final Duration RETURNS_WITHIN = Duration.ofSeconds(5);

    private InMemorySubscriptionModel eventFeed;
    private InMemoryEventStore eventStore;
    private ReplayCountingReads reads;
    private HoldingCheckpointStorage storage;
    private HoldingWriteVersionSource writeVersionSource;
    private HistoryLosingLiveModel liveModel;
    private StreamCatchupSubscriptionModel catchup;
    private final List<String> writtenIds = new CopyOnWriteArrayList<>();
    private final List<String> received = new CopyOnWriteArrayList<>();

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
        writeVersionSource.letTheHeldCallGo.countDown();
        reads.letTheHeldReplaysGo.countDown();
        catchup.shutdown();
        eventFeed.shutdown();
    }

    @Test
    void a_loss_a_start_finds_and_the_catch_up_answers_with_a_takeover_under_the_model_lock_has_storage_hold_where_the_takeover_replays_from_once_the_start_returned() {
        // Given a stopped model whose live model has lost the history from the live start a replay handed over at, and a takeover's replay held before it reads
        Checkpoint liveStart = handedOverAndStoppedWithTheHistoryLost();
        reads.holdEveryReplayFromNowOn();

        // When the model is started, and the live model's start resumes the subscription at that live start under the model lock
        catchup.start(true);

        // Then the live model was answered with a takeover, and storage held where the takeover replays from once the start returned
        Checkpoint stored = storage.read(ID);
        assertAll(
                () -> assertThat(liveModel.lossesReported).as("the losses the live model reported").containsExactly(liveStart),
                () -> assertThat(liveModel.isPaused(ID)).as("whether the live model holds the subscription paused for the takeover").isTrue(),
                () -> assertThat(stored).as("the checkpoint stored once the start returned").isNotNull().satisfies(checkpoint ->
                        assertThat(isWhereTheTakeoverReplaysFrom(checkpoint, liveStart)).as("whether %s is where the takeover of %s replays from", checkpoint.asString(), liveStart.asString()).isTrue())
        );
    }

    @Test
    void a_shutdown_once_the_start_released_the_model_lock_returns_before_the_store_of_where_the_takeover_replays_from_and_that_store_still_stores() {
        // Given a stopped model whose live model has lost the history from the live start a replay handed over at, and a start whose store of where the takeover replays from is held in the write version source
        Checkpoint liveStart = handedOverAndStoppedWithTheHistoryLost();
        reads.holdEveryReplayFromNowOn();
        writeVersionSource.holdTheNextCallFor(ID);
        CallOnAThread start = new CallOnAThread(() -> catchup.start(true));
        assertThat(awaitUpTo15Seconds(writeVersionSource.aCallIsHeld)).as("whether the start's call of the write version source is held").isTrue();

        // When the model is shut down while that call is held
        AtomicReference<@Nullable Throwable> shutdownThrew = new AtomicReference<>();
        CallOnAThread shutdown = new CallOnAThread(() -> {
            try {
                catchup.shutdown();
            } catch (Throwable e) {
                shutdownThrew.set(e);
            }
        });
        boolean shutdownReturned = waitUpTo(RETURNS_WITHIN, shutdown::hasReturned);
        writeVersionSource.letTheHeldCallGo.countDown();
        awaitReturned(start);
        awaitReturned(shutdown);

        // Then the shutdown returned while the call was held without throwing, and storage holds where the takeover replays from once the start returned
        Checkpoint stored = storage.read(ID);
        assertAll(
                () -> assertThat(shutdownReturned).as("whether the shutdown returned while the start's call of the write version source was held").isTrue(),
                () -> assertThat(shutdownThrew.get()).as("thrown by the shutdown").isNull(),
                () -> assertThat(stored).as("the checkpoint stored once the start returned").isNotNull().satisfies(checkpoint ->
                        assertThat(isWhereTheTakeoverReplaysFrom(checkpoint, liveStart)).as("whether %s is where the takeover of %s replays from", checkpoint.asString(), liveStart.asString()).isTrue())
        );
    }

    @Test
    void the_takeover_s_replay_stores_and_delivers_nothing_until_the_store_of_where_it_replays_from_returned() {
        // Given a stopped model whose live model has lost the history from the live start a replay handed over at, and a start whose store of where the takeover replays from is held in the write version source
        Checkpoint liveStart = handedOverAndStoppedWithTheHistoryLost();
        writeVersionSource.holdTheNextCallFor(ID);
        int receivedBefore = received.size();
        CallOnAThread start = new CallOnAThread(() -> catchup.start(true));
        assertThat(awaitUpTo15Seconds(writeVersionSource.aCallIsHeld)).as("whether the start's call of the write version source is held").isTrue();
        int savesBefore = storage.saves.size();

        // When the takeover's replay is due while that call is held, and the call is then let go
        boolean storedOrDeliveredWhileHeld = waitUpTo(Duration.ofSeconds(2), () -> storage.saves.size() > savesBefore || received.size() > receivedBefore);
        writeVersionSource.letTheHeldCallGo.countDown();
        start.awaitEnded();
        await().atMost(15, TimeUnit.SECONDS).until(() -> liveModel.isRunning(ID) && !catchup.isCatchingUp(ID) && isALiveStartOtherThan(storage.read(ID), liveStart));

        // Then the replay stored and delivered nothing while the call was held, and once it ran it delivered each event once and storage holds the live start it handed over at
        Checkpoint stored = storage.read(ID);
        assertAll(
                () -> assertThat(storedOrDeliveredWhileHeld).as("whether the takeover's replay stored or delivered anything while the call was held").isFalse(),
                () -> assertThat(received.subList(receivedBefore, received.size())).as("the events delivered once the start was made").containsExactlyElementsOf(writtenIds),
                () -> assertThat(stored).as("the checkpoint stored once the takeover's replay handed over").isNotNull().satisfies(checkpoint ->
                        assertThat(CatchupCheckpoints.isMarked(checkpoint)).as("whether %s is a catch-up checkpoint and not the live start the replay handed over at", checkpoint.asString()).isFalse())
        );
    }

    @Test
    void a_store_of_where_the_takeover_replays_from_that_fails_each_time_it_is_tried_leaves_the_subscription_paused_and_replays_nothing() {
        // Given a stopped model whose live model has lost the history from the live start a replay handed over at, and a storage that refuses every save of where the takeover replays from
        Checkpoint liveStart = handedOverAndStoppedWithTheHistoryLost();
        storage.failEverySave((subscriptionId, checkpoint) -> subscriptionId.equals(ID) && isWhereTheTakeoverReplaysFrom(checkpoint, liveStart));
        int receivedBefore = received.size();
        int replaysBefore = reads.scopesOpened.get();

        // When the model is started, the live model's start resumes the subscription at that live start under the model lock, and the takeover tries the store again after a wait
        Throwable startThrew = catchThrowable(() -> catchup.start(true));
        boolean triedAgainAfterAWait = waitUpTo(Duration.ofSeconds(10), () -> storage.failedSaves.get() >= 3);

        // Then the start returned, no replay ran or delivered anything, and the live model holds the subscription paused
        assertAll(
                () -> assertThat(startThrew).as("thrown by the start").isNull(),
                () -> assertThat(liveModel.lossesReported).as("the losses the live model reported").containsExactly(liveStart),
                () -> assertThat(triedAgainAfterAWait).as("whether the store was tried once the start left it, once before the replay and once after a wait").isTrue(),
                () -> assertThat(reads.scopesOpened.get()).as("the replays opened once the model was started").isEqualTo(replaysBefore),
                () -> assertThat(received.subList(receivedBefore, received.size())).as("the events delivered once the model was started").isEmpty(),
                () -> assertThat(liveModel.isPaused(ID)).as("whether the live model holds the subscription paused").isTrue()
        );
    }

    // Subscribed from the beginning and handed over, then stopped with the live model's history from that live start gone
    private Checkpoint handedOverAndStoppedWithTheHistoryLost() {
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(REPLAY_ORIGIN)), event -> received.add(event.getId()));
        await().atMost(15, TimeUnit.SECONDS).until(() -> liveModel.isRunning(ID) && received.size() == writtenIds.size() && isALiveStartOtherThan(storage.read(ID), null));
        Checkpoint liveStart = storage.read(ID);
        catchup.stop();
        liveModel.withoutHistoryBack(liveStart);
        return liveStart;
    }

    // A catch-up position at the replay origin that goes live from liveStart, as a takeover of liveStart stores
    private static boolean isWhereTheTakeoverReplaysFrom(Checkpoint checkpoint, Checkpoint liveStart) {
        return CatchupCheckpoints.isPosition(checkpoint) && CatchupCheckpoints.parse(checkpoint) instanceof Position position
               && position.position() <= REPLAY_ORIGIN && position.liveFrom().asString().equals(liveStart.asString());
    }

    private static boolean isALiveStartOtherThan(@Nullable Checkpoint checkpoint, @Nullable Checkpoint other) {
        return checkpoint != null && !CatchupCheckpoints.isMarked(checkpoint) && (other == null || !checkpoint.asString().equals(other.asString()));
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
