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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

@DisplayName("StreamCatchupLostHistoryAfterTwoStorageOutagesAroundAResumeAtAPosition")
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupLostHistoryAfterTwoStorageOutagesAroundAResumeAtAPositionTest {

    private static final String ID = "subscription";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration STORAGE_STAYS_DOWN = Duration.ofMillis(500);
    private static final int EVENTS = 6;
    private static final int HELD_AT = 4;
    private static final int RESUMED_AT = 2;
    private static final Checkpoint LIVE_START = new StringBasedCheckpoint("in-memory-global-position");

    private final List<String> idsWritten = new CopyOnWriteArrayList<>();
    private final CountDownLatch inTheAction = new CountDownLatch(1);
    private final CountDownLatch releaseTheAction = new CountDownLatch(1);
    private final AtomicReference<Thread> replayThread = new AtomicReference<>();
    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory);
    // Unavailable from the first read after the resume has resumed the live model, which is paused until then
    private final OutageCheckpointStorage storage = new OutageCheckpointStorage(() -> inMemory.isRunning(ID));
    private final HistoryLossReportingLiveModel live = new HistoryLossReportingLiveModel(inMemory, storage);
    private @Nullable StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void write_events() {
        for (int i = 0; i < EVENTS; i++) {
            writeAnEvent();
        }
    }

    @AfterEach
    void shutdown() {
        releaseTheAction.countDown();
        storage.recover();
        if (catchup != null) {
            catchup.shutdown();
        }
        inMemory.shutdown();
    }

    @Test
    void goes_live_without_a_resume_when_the_live_start_of_a_parked_replay_is_lost_and_storage_could_not_be_read_after_the_resume_or_at_the_handover() throws Exception {
        // Given
        List<Integer> delivered = new CopyOnWriteArrayList<>();
        aReplayThatAResumeAtAPositionLeftParked(event -> delivered.add(positionOf(event)));
        assertThat(storage.threadsOfFailedReads).as("threads of the reads that failed after the resume").isNotEmpty();
        assertThat(storage.stored(ID)).as("stored position after the resume").isNull();
        Thread handoverThread = runTheParkedReplayToItsHandover();
        assertThat(live.aReadFailedWhileAskingForTheStart).as("a read failed while the parked replay handed over").isTrue();
        delivered.clear();

        // When
        Throwable thrown = catchThrowable(() -> live.losesTheHistoryOfAndCannotRestartThere(ID, LIVE_START));
        int writtenDuringTheOutage = writeAnEvent();
        // Keeps storage down for a while past the report, so what follows the report meets the outage too
        Thread.sleep(STORAGE_STAYS_DOWN.toMillis());
        storage.recover();
        waitUpToTheDeadlineFor(() -> inMemory.isRunning(ID) && delivered.contains(writtenDuringTheOutage));
        int writtenAfterGoingLive = writeAnEvent();
        waitUpToTheDeadlineFor(() -> delivered.contains(writtenAfterGoingLive));

        // Then
        assertAll(
                () -> assertThat(thrown).as("thrown by the history loss").isNull(),
                () -> assertThat(inMemory.isPaused(ID)).as("left paused").isFalse(),
                () -> assertThat(inMemory.isRunning(ID)).as("running").isTrue(),
                () -> assertThat(delivered).as("positions delivered after the history loss")
                        .containsSubsequence(3, 4, 5, 6, writtenDuringTheOutage, writtenAfterGoingLive),
                () -> assertThat(storage.writes).as("writes while the stored position could not be read")
                        .filteredOn(Write::whileReadsFailed).isEmpty(),
                () -> assertThat(storage.writes).as("writes by the parked replay")
                        .extracting(Write::thread).doesNotContain(replayThread.get(), handoverThread),
                () -> assertThat(storage.writes).as("writes of the live start of the parked replay")
                        .extracting(Write::checkpoint).doesNotContain(LIVE_START)
        );
    }

    @Test
    void stores_nothing_and_stays_paused_when_the_live_start_of_a_parked_replay_is_lost_and_storage_shows_the_position_the_resume_stored() throws Exception {
        // Given
        List<Integer> delivered = new CopyOnWriteArrayList<>();
        String givenPosition = GlobalCheckpoint.of(RESUMED_AT).asString();
        live.storesTheGivenPosition = true;
        aReplayThatAResumeAtAPositionLeftParked(event -> delivered.add(positionOf(event)));
        assertThat(storage.threadsOfFailedReads).as("threads of the reads that failed after the resume").isNotEmpty();
        assertThat(storage.stored(ID)).as("stored position after the resume").extracting(Checkpoint::asString).isEqualTo(givenPosition);
        runTheParkedReplayToItsHandover();
        assertThat(live.aReadFailedWhileAskingForTheStart).as("a read failed while the parked replay handed over").isTrue();
        delivered.clear();
        int writesBeforeTheHistoryLoss = storage.writes.size();

        // When
        Throwable thrownByTheLoss = catchThrowable(() -> live.losesTheHistoryOfAndCannotRestartThere(ID, LIVE_START));
        writeAnEvent();
        // Keeps storage down for a while past the report, so what follows the report meets the outage too
        Thread.sleep(STORAGE_STAYS_DOWN.toMillis());
        storage.recover();
        await("the takeover reads storage after it recovered").atMost(WAIT).until(() -> !storage.threadsOfReadsAfterRecovery.isEmpty());
        Thread takeOverThread = storage.threadsOfReadsAfterRecovery.get(0);
        assertThat(takeOverThread.join(WAIT)).as("the thread of the takeover ended").isTrue();
        Throwable thrownByTheResume = catchThrowable(() -> catchup.resumeSubscription(ID));

        // Then
        assertAll(
                () -> assertThat(thrownByTheLoss).as("thrown by the history loss").isNull(),
                () -> assertThat(thrownByTheResume).as("thrown by a resume").isInstanceOf(CatchupCannotResumeException.class),
                () -> assertThat(storage.stored(ID)).as("stored position after storage recovered").extracting(Checkpoint::asString).isEqualTo(givenPosition),
                () -> assertThat(storage.writes).as("writes after the history loss").hasSize(writesBeforeTheHistoryLoss),
                () -> assertThat(delivered).as("positions delivered after the history loss").isEmpty(),
                () -> assertThat(inMemory.isPaused(ID)).as("left paused").isTrue()
        );
    }

    @Test
    void stores_nothing_on_shutdown_when_the_live_start_of_a_parked_replay_is_lost_and_storage_shows_the_position_the_resume_stored() throws Exception {
        // Given
        List<Integer> delivered = new CopyOnWriteArrayList<>();
        String givenPosition = GlobalCheckpoint.of(RESUMED_AT).asString();
        live.storesTheGivenPosition = true;
        // No takeover thread starts, so the record of the parked replay is still there at the shutdown
        live.neverRunsTheTakeover = true;
        aReplayThatAResumeAtAPositionLeftParked(event -> delivered.add(positionOf(event)));
        assertThat(storage.threadsOfFailedReads).as("threads of the reads that failed after the resume").isNotEmpty();
        assertThat(storage.stored(ID)).as("stored position after the resume").extracting(Checkpoint::asString).isEqualTo(givenPosition);
        runTheParkedReplayToItsHandover();
        assertThat(live.aReadFailedWhileAskingForTheStart).as("a read failed while the parked replay handed over").isTrue();
        delivered.clear();
        int writesBeforeTheHistoryLoss = storage.writes.size();
        Throwable thrownByTheLoss = catchThrowable(() -> live.losesTheHistoryOfAndCannotRestartThere(ID, LIVE_START));
        storage.recover();
        assertThat(storage.threadsOfReadsAfterRecovery).as("reads after storage recovered, before the shutdown").isEmpty();

        // When
        Throwable thrownByTheShutdown = catchThrowable(() -> catchup.shutdown());

        // Then
        assertAll(
                () -> assertThat(thrownByTheLoss).as("thrown by the history loss").isNull(),
                () -> assertThat(thrownByTheShutdown).as("thrown by the shutdown").isNull(),
                () -> assertThat(storage.threadsOfReadsAfterRecovery).as("reads by the shutdown").isNotEmpty(),
                () -> assertThat(storage.stored(ID)).as("stored position after the shutdown").extracting(Checkpoint::asString).isEqualTo(givenPosition),
                () -> assertThat(storage.writes).as("writes after the history loss").hasSize(writesBeforeTheHistoryLoss),
                () -> assertThat(delivered).as("positions delivered after the history loss").isEmpty()
        );
    }

    // Held in the action at position HELD_AT while the subscription is stopped, started paused and resumed
    private void aReplayThatAResumeAtAPositionLeftParked(Consumer<CloudEvent> action) throws Exception {
        live.subscribe(ID, null, StartAt.now(), event -> {
        });
        live.pauseSubscription(ID);
        catchup = new StreamCatchupSubscriptionModel(live, eventStore,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseWhen(event -> false)));
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
            action.accept(event);
            holdUpTheReplayAt(event);
        });
        assertThat(inTheAction.await(WAIT.toSeconds(), TimeUnit.SECONDS)).as("the replay is in the action for position " + HELD_AT).isTrue();
        catchup.stop();
        catchup.start(false);
        AtomicReference<Thread> resumingThread = new AtomicReference<>();
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> {
            resumingThread.set(Thread.currentThread());
            return catchup.resumeSubscription(ID, StartAt.checkpoint(GlobalCheckpoint.of(RESUMED_AT)));
        }, OwedResumeStreamFixture.daemonExecutor("resume-at-a-position"));
        await("the resume returns or waits for the replay").atMost(WAIT).until(() -> resume.isDone() || isIn(resumingThread.get(), "awaitTheActions"));
        releaseTheAction.countDown();
        assertThat(replayThread.get().join(WAIT)).as("the replay's thread ended").isTrue();
        assertThat(resume).as("the resume").succeedsWithin(WAIT);
        inMemory.cancelSubscription(ID);
    }

    private Thread runTheParkedReplayToItsHandover() throws Exception {
        live.subscribingThread.set(null);
        catchup.start(true);
        await("the replay runs again to its handover").atMost(WAIT).until(() -> live.subscribingThread.get() != null);
        Thread handoverThread = live.subscribingThread.get();
        assertThat(handoverThread.join(WAIT)).as("the thread of the replay that ran again ended").isTrue();
        return handoverThread;
    }

    private void holdUpTheReplayAt(CloudEvent event) {
        if (positionOf(event) == HELD_AT && replayThread.compareAndSet(null, Thread.currentThread())) {
            inTheAction.countDown();
            HookedSubscriptionModel.awaitLatch(releaseTheAction);
        }
    }

    // The id is recorded before the write, since a running live model delivers on a thread of its own
    private int writeAnEvent() {
        CloudEvent event = OwedResumeStreamFixture.cloudEvent();
        idsWritten.add(event.getId());
        int position = idsWritten.size();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return position;
    }

    private int positionOf(CloudEvent event) {
        return idsWritten.indexOf(event.getId()) + 1;
    }

    // Returns at the deadline instead of throwing, so a failure is reported by the assertions that follow
    private static void waitUpToTheDeadlineFor(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
    }

    private static boolean isIn(@Nullable Thread thread, String method) {
        return thread != null && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    private record Write(Checkpoint checkpoint, Thread thread, boolean whileReadsFailed) {
    }

    // Reads fail from the first one made while goesDownWhen holds until recover() is called. Writes go through and are recorded
    private static final class OutageCheckpointStorage extends InMemoryCheckpointStorage {
        private final BooleanSupplier goesDownWhen;
        private final AtomicBoolean down = new AtomicBoolean();
        private final AtomicBoolean recovered = new AtomicBoolean();
        private final List<Thread> threadsOfFailedReads = new CopyOnWriteArrayList<>();
        private final List<Write> writes = new CopyOnWriteArrayList<>();
        private final List<Thread> threadsOfReadsAfterRecovery = new CopyOnWriteArrayList<>();

        private OutageCheckpointStorage(BooleanSupplier goesDownWhen) {
            this.goesDownWhen = goesDownWhen;
        }

        private void recover() {
            recovered.set(true);
        }

        private @Nullable Checkpoint stored(String subscriptionId) {
            return super.read(subscriptionId);
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            failWhileDown();
            recordAReadAfterRecovery();
            return super.read(subscriptionId);
        }

        @Override
        public boolean exists(String subscriptionId) {
            failWhileDown();
            recordAReadAfterRecovery();
            return super.exists(subscriptionId);
        }

        private void recordAReadAfterRecovery() {
            if (recovered.get()) {
                threadsOfReadsAfterRecovery.add(Thread.currentThread());
            }
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            record(checkpoint);
            return super.save(subscriptionId, checkpoint, condition);
        }

        @Override
        public Optional<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate, long writeVersion) {
            record(candidate);
            return super.resolveFirstCheckpointRace(subscriptionId, candidate, writeVersion);
        }

        private void record(Checkpoint checkpoint) {
            writes.add(new Write(checkpoint, Thread.currentThread(), down.get() && !recovered.get()));
        }

        private void failWhileDown() {
            if (!recovered.get() && (down.get() || goesDownWhen.getAsBoolean())) {
                down.set(true);
                threadsOfFailedReads.add(Thread.currentThread());
                throw new IllegalStateException("the checkpoint storage is unavailable");
            }
        }
    }

    // Restarts at any position and reports a lost history to its listeners, as a MongoDB model with
    // restart-on-history-lost on does. Asks for the start before it looks at the id, so a handover it refuses has already
    // asked for the live start
    private static final class HistoryLossReportingLiveModel extends HookedSubscriptionModel implements RepositionableSubscriptions, HistoryLossReportingSubscriptions {
        private final List<HistoryLossListener> listeners = new CopyOnWriteArrayList<>();
        private final AtomicReference<@Nullable Checkpoint> goneFrom = new AtomicReference<>();
        private final AtomicReference<Thread> subscribingThread = new AtomicReference<>();
        private final AtomicBoolean aReadFailedWhileAskingForTheStart = new AtomicBoolean();
        private final OutageCheckpointStorage storage;
        private volatile boolean storesTheGivenPosition;
        private volatile boolean neverRunsTheTakeover;

        private HistoryLossReportingLiveModel(InMemorySubscriptionModel delegate, OutageCheckpointStorage storage) {
            super(delegate);
            this.storage = storage;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            subscribingThread.set(Thread.currentThread());
            int failedBefore = Collections.frequency(storage.threadsOfFailedReads, Thread.currentThread());
            startAt.get(new SubscriptionModelContext(InMemorySubscriptionModel.class));
            aReadFailedWhileAskingForTheStart.set(Collections.frequency(storage.threadsOfFailedReads, Thread.currentThread()) > failedBefore);
            return super.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            // As a durable model does, which stores the position it is resumed at
            if (storesTheGivenPosition && startAt.get(new SubscriptionModelContext(InMemorySubscriptionModel.class)) instanceof StartAt.StartAtCheckpoint given) {
                storage.save(subscriptionId, given.checkpoint);
            }
            return resumeSubscription(subscriptionId);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return !checkpoint.equals(goneFrom.get());
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return goneFrom.get() == null ? super.globalCheckpoint() : new StringBasedCheckpoint("position-after-the-loss");
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
            listeners.add(listener);
        }

        @Override
        public void removeHistoryLossListener(HistoryLossListener listener) {
            listeners.remove(listener);
        }

        // The first listener that takes the loss over gets the subscription paused, then runs what follows the pause.
        // A live delegate may never run that
        private void losesTheHistoryOfAndCannotRestartThere(String subscriptionId, Checkpoint lostFrom) {
            goneFrom.set(lostFrom);
            for (HistoryLossListener listener : listeners) {
                if (listener.handleHistoryLoss(subscriptionId, lostFrom) instanceof HistoryLossHandling.TakeOver takeOver) {
                    pauseSubscription(subscriptionId);
                    if (!neverRunsTheTakeover) {
                        takeOver.afterPause().run();
                    }
                    return;
                }
            }
        }
    }
}
