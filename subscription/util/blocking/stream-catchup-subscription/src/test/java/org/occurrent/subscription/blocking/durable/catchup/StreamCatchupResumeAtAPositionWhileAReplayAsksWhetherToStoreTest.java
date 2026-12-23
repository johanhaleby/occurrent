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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A resume at a given position that comes while the thread of a parked replay is in the caller's predicate, which
 * decides whether the replay stores the position of the event it just delivered. The replay has stored position 3 and
 * is asked about position 4.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupResumeAtAPositionWhileAReplayAsksWhetherToStoreTest {

    private static final String ID = "subscription";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final int EVENTS = 6;
    private static final int ASKED_ABOUT = 4;
    private static final Checkpoint LIVE_START = new StringBasedCheckpoint("in-memory-global-position");

    private final List<String> idsWritten = new CopyOnWriteArrayList<>();
    private final CountDownLatch inThePredicate = new CountDownLatch(1);
    private final CountDownLatch releaseThePredicate = new CountDownLatch(1);
    private final AtomicReference<Thread> replayThread = new AtomicReference<>();
    private final AtomicBoolean holdUpTheReplayTheResumeStarts = new AtomicBoolean();
    private final CountDownLatch theResumedReplayInThePredicate = new CountDownLatch(1);
    private final CountDownLatch releaseTheResumedReplay = new CountDownLatch(1);
    private final AtomicReference<Integer> firstAskOfTheResumedReplay = new AtomicReference<>();
    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemorySubscriptionModel inMemoryOfTheRestart = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory);
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private @Nullable RestartableLiveModel inMemoryLive;
    private @Nullable StreamCatchupSubscriptionModel catchup;
    private @Nullable StreamCatchupSubscriptionModel restarted;

    private enum LiveModel {IN_MEMORY, DURABLE}

    private enum Replay {
        POSITION(StartAt.checkpoint(GlobalCheckpoint.of(0)), "position:" + (ASKED_ABOUT - 1) + ";"),
        // A position store replays a start at the beginning of time by position, so only a given time replays by time
        TIME(StartAtTime.offsetDateTime(OffsetDateTime.parse("2000-01-01T00:00:00Z")), "position:time;");

        private final StartAt origin;
        private final String storedBeforeTheResume;

        Replay(StartAt origin, String storedBeforeTheResume) {
            this.origin = origin;
            this.storedBeforeTheResume = storedBeforeTheResume;
        }
    }

    @BeforeEach
    void write_events() {
        for (int i = 0; i < EVENTS; i++) {
            CloudEvent event = OwedResumeStreamFixture.cloudEvent();
            eventStore.write(UUID.randomUUID().toString(), List.of(event));
            idsWritten.add(event.getId());
        }
    }

    @AfterEach
    void shutdown() {
        releaseThePredicate.countDown();
        releaseTheResumedReplay.countDown();
        if (catchup != null) {
            catchup.shutdown();
        }
        if (restarted != null) {
            restarted.shutdown();
        }
        inMemory.shutdown();
        inMemoryOfTheRestart.shutdown();
    }

    @ParameterizedTest
    @CsvSource({"IN_MEMORY, 2", "IN_MEMORY, 5", "DURABLE, 2", "DURABLE, 5"})
    void keeps_the_given_position_stored_when_a_stop_parked_a_subscribe_replay_and_the_live_model_holds_an_earlier_run_of_the_subscription_paused(LiveModel liveModel, int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(liveModel);
        catchup.stop();
        catchup.start(false);

        // When
        CompletableFuture<Subscription> resume = resumeAtUntilItReturnsOrWaitsForTheReplay(given);
        assertThat(theReplayIsInThePredicate()).as("the replay was in the predicate while the resume ran").isTrue();
        releaseThePredicateAndAwaitTheEndOfTheReplay();

        // Then
        assertThat(resume).as("the resume").succeedsWithin(WAIT);
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @CsvSource({"IN_MEMORY, 2", "IN_MEMORY, 5", "DURABLE, 2", "DURABLE, 5"})
    void keeps_the_given_position_stored_when_the_model_is_still_stopped_and_the_live_model_holds_an_earlier_run_of_the_subscription_paused(LiveModel liveModel, int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(liveModel);
        catchup.stop();

        // When
        CompletableFuture<Subscription> resume = resumeAtUntilItReturnsOrWaitsForTheReplay(given);
        assertThat(theReplayIsInThePredicate()).as("the replay was in the predicate while the resume ran").isTrue();
        releaseThePredicateAndAwaitTheEndOfTheReplay();

        // Then
        assertThat(resume).as("the resume").succeedsWithin(WAIT);
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void waits_for_a_subscribe_replay_a_pause_held_and_keeps_the_given_position_stored(int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicate();
        catchup.pauseSubscription(ID);
        holdUpTheReplayTheResumeStarts.set(true);

        // When
        CompletableFuture<Subscription> resume = resumeAtUntilItReturnsOrWaitsForTheReplay(given);
        assertTheResumeWaitsForTheReplayInThePredicate(resume);
        releaseThePredicateAndAwaitTheEndOfTheReplay();

        // Then
        assertThat(resume).as("the resume").succeedsWithin(WAIT);
        assertThat(theResumedReplayInThePredicate.await(WAIT.toSeconds(), TimeUnit.SECONDS)).as("the replay the resume started asks whether to store a position").isTrue();
        assertThat(firstAskOfTheResumedReplay.get()).as("the first position the replay the resume started asks about").isEqualTo(given + 1);
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void waits_for_a_resume_replay_a_pause_held_and_keeps_the_given_position_stored(int given) throws Exception {
        // Given
        aResumeReplayInThePredicate();
        catchup.pauseSubscription(ID);

        // When
        CompletableFuture<Subscription> resume = resumeAtUntilItReturnsOrWaitsForTheReplay(given);
        assertTheResumeWaitsForTheReplayInThePredicate(resume);
        releaseThePredicateAndAwaitTheEndOfTheReplay();

        // Then
        assertThat(resume).as("the resume").succeedsWithin(WAIT);
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void waits_for_a_resume_replay_a_stop_parked_and_keeps_the_given_position_stored(int given) throws Exception {
        // Given
        aResumeReplayInThePredicate();
        catchup.stop();
        catchup.start(false);

        // When
        CompletableFuture<Subscription> resume = resumeAtUntilItReturnsOrWaitsForTheReplay(given);
        assertTheResumeWaitsForTheReplayInThePredicate(resume);
        releaseThePredicateAndAwaitTheEndOfTheReplay();

        // Then
        assertThat(resume).as("the resume").succeedsWithin(WAIT);
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @Test
    void throws_an_UnknownSubscriptionException_and_leaves_the_stored_position_when_a_stop_parked_a_subscribe_replay_the_live_model_does_not_know() throws Exception {
        // Given
        aSubscribeReplayInThePredicate();
        catchup.stop();
        catchup.start(false);
        Checkpoint storedBefore = storage.read(ID);

        // When
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(position(2))));

        // Then
        assertThat(theReplayIsInThePredicate()).as("the replay was in the predicate while the resume ran").isTrue();
        assertAll(
                () -> assertThat(thrown).as("thrown by the resume").isInstanceOf(UnknownSubscriptionException.class),
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(storedBefore)
        );
    }

    @ParameterizedTest
    @CsvSource({"IN_MEMORY, 2", "IN_MEMORY, 5", "DURABLE, 2", "DURABLE, 5"})
    void keeps_the_given_position_stored_when_the_parked_replay_runs_again_and_the_live_model_refuses_its_handover(LiveModel liveModel, int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(liveModel);
        catchup.stop();
        catchup.start(false);
        assertThat(resumeAtUntilItReturnsOrWaitsForTheReplay(given)).as("the resume").succeedsWithin(WAIT);
        releaseThePredicateAndAwaitTheEndOfTheReplay();

        // When
        startUntilTheParkedReplayHasRunAgain();

        // Then
        assertThat(inMemoryLive.handoverFailure.get()).as("thrown at the handover").isInstanceOf(DuplicateSubscriptionIdException.class);
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void keeps_the_given_position_stored_when_the_parked_replay_runs_again_and_hands_over(int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(LiveModel.IN_MEMORY);
        catchup.stop();
        catchup.start(false);
        assertThat(resumeAtUntilItReturnsOrWaitsForTheReplay(given)).as("the resume").succeedsWithin(WAIT);
        releaseThePredicateAndAwaitTheEndOfTheReplay();
        inMemory.cancelSubscription(ID);

        // When
        startUntilTheParkedReplayHasRunAgain();

        // Then
        assertThat(inMemory.isRunning(ID)).as("the replay handed over").isTrue();
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void puts_the_stored_position_back_and_lets_the_parked_replay_store_again_when_the_live_model_fails_the_resume(int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(LiveModel.IN_MEMORY);
        catchup.stop();
        catchup.start(false);
        Checkpoint storedBefore = storage.read(ID);
        IllegalStateException failure = new IllegalStateException("the live model fails the resume");

        // When
        Throwable thrown = resumeAtWhileTheLiveModelThrows(given, failure);
        Checkpoint storedAfterTheResume = storage.read(ID);
        releaseThePredicateAndAwaitTheEndOfTheReplay();
        inMemory.cancelSubscription(ID);
        startUntilTheParkedReplayHasRunAgain();

        // Then
        assertAll(
                () -> assertThat(thrown).as("thrown by the resume").isSameAs(failure),
                () -> assertThat(storedAfterTheResume).as("stored position after the resume").isEqualTo(storedBefore),
                () -> assertThat(inMemoryLive.storedAtTheHandover.get().asString()).as("stored position when the replay ran again to its end").startsWith("position:" + EVENTS + ";"),
                () -> assertThat(storage.read(ID)).as("stored position after the handover").isEqualTo(LIVE_START)
        );
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void keeps_the_position_of_an_earlier_resume_stored_when_a_later_resume_fails_and_the_parked_replay_runs_again(int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(LiveModel.IN_MEMORY);
        catchup.stop();
        catchup.start(false);
        assertThat(resumeAtUntilItReturnsOrWaitsForTheReplay(given)).as("the first resume").succeedsWithin(WAIT);
        releaseThePredicateAndAwaitTheEndOfTheReplay();
        inMemory.pauseSubscription(ID);
        IllegalStateException failure = new IllegalStateException("the live model fails the resume");

        // When
        Throwable thrown = resumeAtWhileTheLiveModelThrows(1, failure);
        // A start(true) replays from the stored position when the live model holds the subscription paused
        inMemory.cancelSubscription(ID);
        startUntilTheParkedReplayHasRunAgain();

        // Then
        assertThat(thrown).as("thrown by the second resume").isSameAs(failure);
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void stores_no_position_the_replay_would_store_over_when_a_stop_parks_the_replay_while_the_resume_asks_for_its_start(int given) throws Exception {
        // Given
        aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(LiveModel.IN_MEMORY);
        AtomicReference<Thread> stoppingThread = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> stop = new AtomicReference<>();
        AtomicReference<Checkpoint> storedByTheReplay = new AtomicReference<>();
        // The stop waits for the resume to return, and the replay sees that the model is stopped before that
        StartAt givenOnceTheReplayHasParkedItself = StartAt.dynamic(() -> {
            if (stop.get() == null) {
                stop.set(stopOnAnotherThread(stoppingThread));
                await("the stop marked the model stopped and waits for the resume").atMost(WAIT).until(() -> isIn(stoppingThread.get(), "parkTheCurrentAttempts"));
                releaseThePredicate.countDown();
                await("the replay's thread ended").atMost(WAIT).until(() -> !replayThread.get().isAlive());
                storedByTheReplay.set(storage.read(ID));
            }
            return StartAt.checkpoint(position(given));
        });

        // When
        assertThat(resumeAtUntilItReturnsOrWaitsForTheReplay(givenOnceTheReplayHasParkedItself)).as("the resume").succeedsWithin(WAIT);
        Checkpoint storedAfterTheResume = storage.read(ID);
        assertThat(stop.get()).as("the stop").succeedsWithin(WAIT);
        startUntilTheParkedReplayHasRunAgain();

        // Then
        assertAll(
                () -> assertThat(storedAfterTheResume).as("stored position after the resume").isEqualTo(storedByTheReplay.get()),
                () -> assertThat(storage.read(ID)).as("stored position after the replay ran again").isEqualTo(LIVE_START)
        );
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void resumes_from_inside_the_action_of_a_replay_a_stop_parked_and_keeps_the_given_position_stored(int given) throws Exception {
        // Given
        CompletableFuture<Subscription> resume = new CompletableFuture<>();
        AtomicReference<Thread> stoppingThread = new AtomicReference<>();
        AtomicReference<Thread> actionThread = new AtomicReference<>();
        releaseThePredicate.countDown();
        aLiveModelThatHoldsAnEarlierRunPaused(LiveModel.IN_MEMORY);

        // When
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
            if (positionOf(event) == ASKED_ABOUT && actionThread.compareAndSet(null, Thread.currentThread())) {
                stopOnAnotherThread(stoppingThread);
                try {
                    await("the stop parked the replay and waits for its action").atMost(WAIT).until(() -> isIn(stoppingThread.get(), "awaitTheAdmittedActions"));
                    resume.complete(catchup.resumeSubscription(ID, StartAt.checkpoint(position(given))));
                } catch (Throwable e) {
                    resume.completeExceptionally(e);
                }
            }
        });

        // Then
        assertThat(resume).as("the resume from inside the action").succeedsWithin(WAIT);
        assertThat(actionThread.get().join(WAIT)).as("the replay's thread ended").isTrue();
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    @ParameterizedTest
    @CsvSource({"POSITION, 2", "POSITION, 5", "TIME, 2", "TIME, 5"})
    void keeps_the_given_position_stored_when_the_parked_replay_runs_again_and_hands_over_to_a_durable_live_model_its_start_tells_to_store_nothing(Replay replay, int given) throws Exception {
        // Given
        aReplayTheResumeLeftParkedOverADurableLiveModelItsStartTellsToStoreNothing(replay, given, new RestartableLiveModel(inMemory, storage));

        // When
        startUntilTheParkedReplayHasRunAgain();

        // Then
        assertThat(inMemory.isRunning(ID)).as("the replay handed over").isTrue();
        assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(given);
    }

    // From the beginning, since only a replay that started there replays again when the live start it handed over is lost
    @Test
    void replays_nothing_again_when_the_live_model_loses_the_live_start_the_parked_replay_handed_over_to_a_durable_live_model_its_start_tells_to_store_nothing() throws Exception {
        // Given
        HistoryLossReportingLiveModel live = new HistoryLossReportingLiveModel(inMemory, storage);
        aReplayTheResumeLeftParkedOverADurableLiveModelItsStartTellsToStoreNothing(Replay.POSITION, 2, live);
        startUntilTheParkedReplayHasRunAgain();

        // When
        live.losesTheHistoryOf(ID, LIVE_START);

        // Then
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID));
        Checkpoint stored = storage.read(ID);
        assertAll(
                () -> assertThat(thrown).as("thrown by a resume, since no takeover replay runs").isInstanceOf(CatchupCannotResumeException.class),
                () -> assertThat(stored == null ? null : stored.asString()).as("stored position").isEqualTo(position(2).asString())
        );
    }

    @Test
    void replays_from_the_beginning_again_when_the_live_model_loses_the_live_start_the_parked_replay_handed_over_to_and_no_position_is_stored() throws Exception {
        // Given
        List<Integer> delivered = new CopyOnWriteArrayList<>();
        HistoryLossReportingLiveModel live = new HistoryLossReportingLiveModel(inMemory, storage);
        aReplayThatStoresNoPositionAndThatAResumeAtAPositionLeftParked(live, new CatchupSubscriptionModelConfig(100), event -> delivered.add(positionOf(event)));
        startUntilTheParkedReplayHasRunAgain();
        delivered.clear();

        // When
        live.losesTheHistoryOfAndCannotRestartThere(ID, LIVE_START);

        // Then
        await("the subscription is taken over and replays again").atMost(WAIT).untilAsserted(() -> assertAll(
                () -> assertThat(delivered).as("positions of the events delivered after the history loss").containsExactlyElementsOf(IntStream.rangeClosed(1, EVENTS).boxed().toList()),
                () -> assertThat(inMemory.isPaused(ID)).as("left paused").isFalse(),
                () -> assertThat(inMemory.isRunning(ID)).as("running").isTrue()
        ));
    }

    @Test
    void replays_from_the_beginning_again_when_the_live_model_loses_the_live_start_the_parked_replay_handed_over_to_and_the_resume_found_no_stored_position() throws Exception {
        // Given
        List<Integer> delivered = new CopyOnWriteArrayList<>();
        HistoryLossReportingLiveModel live = new HistoryLossReportingLiveModel(inMemory, storage);
        CatchupSubscriptionModelConfig storesNoReplayedPosition = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseWhen(event -> false));
        aReplayThatStoresNoPositionAndThatAResumeAtAPositionLeftParked(live, storesNoReplayedPosition, event -> delivered.add(positionOf(event)));
        assertThat(storage.read(ID)).as("stored position after the resume").isNull();
        startUntilTheParkedReplayHasRunAgain();
        delivered.clear();

        // When
        Throwable thrown = catchThrowable(() -> live.losesTheHistoryOfAndCannotRestartThere(ID, LIVE_START));

        // Then
        await("the subscription is taken over and replays again").atMost(WAIT).untilAsserted(() -> assertAll(
                () -> assertThat(thrown).as("thrown by the history loss").isNull(),
                () -> assertThat(delivered).as("positions of the events delivered after the history loss").containsExactlyElementsOf(IntStream.rangeClosed(1, EVENTS).boxed().toList()),
                () -> assertThat(inMemory.isPaused(ID)).as("left paused").isFalse(),
                () -> assertThat(inMemory.isRunning(ID)).as("running").isTrue()
        ));
    }

    @Test
    void replays_from_the_beginning_again_when_the_live_model_loses_the_live_start_the_parked_replay_handed_over_to_and_the_resume_could_not_read_the_stored_position() throws Exception {
        // Given
        List<Integer> delivered = new CopyOnWriteArrayList<>();
        // The live model holds the subscription paused until the resume has resumed it, so the read that fails is the first one after that
        FailsOneReadCheckpointStorage failsOneRead = new FailsOneReadCheckpointStorage(() -> inMemory.isRunning(ID));
        HistoryLossReportingLiveModel live = new HistoryLossReportingLiveModel(inMemory, failsOneRead);
        CatchupSubscriptionModelConfig storesNoReplayedPosition = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(failsOneRead).andPersistCheckpointDuringCatchupPhaseWhen(event -> false));
        aReplayThatStoresNoPositionAndThatAResumeAtAPositionLeftParked(live, storesNoReplayedPosition, event -> delivered.add(positionOf(event)));
        assertThat(failsOneRead.failed).as("the read after the resume failed").isTrue();
        assertThat(failsOneRead.read(ID)).as("stored position after the resume").isNull();
        startUntilTheParkedReplayHasRunAgain();
        delivered.clear();

        // When
        Throwable thrown = catchThrowable(() -> live.losesTheHistoryOfAndCannotRestartThere(ID, LIVE_START));

        // Then
        assertThat(thrown).as("thrown by the history loss").isNull();
        await("the subscription is taken over and replays again").atMost(WAIT).untilAsserted(() -> assertAll(
                () -> assertThat(delivered).as("positions of the events delivered after the history loss").containsExactlyElementsOf(IntStream.rangeClosed(1, EVENTS).boxed().toList()),
                () -> assertThat(inMemory.isPaused(ID)).as("left paused").isFalse(),
                () -> assertThat(inMemory.isRunning(ID)).as("running").isTrue()
        ));
    }

    // Held in the action, so it is held whether or not there is checkpoint storage
    private void aReplayThatStoresNoPositionAndThatAResumeAtAPositionLeftParked(RestartableLiveModel restartable, CatchupSubscriptionModelConfig config, Consumer<CloudEvent> action) throws Exception {
        inMemoryLive = restartable;
        inMemoryLive.subscribe(ID, null, StartAt.now(), event -> {
        });
        inMemoryLive.pauseSubscription(ID);
        catchup = new StreamCatchupSubscriptionModel(inMemoryLive, eventStore, config);
        catchup.subscribe(ID, Replay.POSITION.origin, event -> {
            action.accept(event);
            holdUpTheReplayAt(event);
        });
        assertThat(inThePredicate.await(WAIT.toSeconds(), TimeUnit.SECONDS)).as("the replay is in the action for position " + ASKED_ABOUT).isTrue();
        catchup.stop();
        catchup.start(false);
        CompletableFuture<Subscription> resume = resumeAtUntilItReturnsOrWaitsForTheReplay(2);
        releaseThePredicateAndAwaitTheEndOfTheReplay();
        assertThat(resume).as("the resume").succeedsWithin(WAIT);
        inMemory.cancelSubscription(ID);
    }

    private void aSubscribeReplayInThePredicate() throws Exception {
        catchup = catchupOver(new RestartableLiveModel(inMemory, storage));
        subscribeUntilTheReplayIsInThePredicate();
    }

    private void aSubscribeReplayInThePredicateOverALiveModelThatHoldsAnEarlierRunPaused(LiveModel liveModel) throws Exception {
        aLiveModelThatHoldsAnEarlierRunPaused(liveModel);
        subscribeUntilTheReplayIsInThePredicate();
    }

    // A stop parked the replay after it stored a catch-up position and a resume at the given position left it parked. Its
    // start is null for the durable live model, as a subscription asks that replays from its start on every restart
    private void aReplayTheResumeLeftParkedOverADurableLiveModelItsStartTellsToStoreNothing(Replay replay, int given, RestartableLiveModel restartable) throws Exception {
        aLiveModelThatHoldsAnEarlierRunPaused(LiveModel.DURABLE, restartable);
        catchup.subscribe(ID, StartAt.dynamic(context -> DurableSubscriptionModel.class.isAssignableFrom(context.subscriptionModelType()) ? null : replay.origin), event -> {
        });
        awaitTheReplayInThePredicate(replay.storedBeforeTheResume);
        catchup.stop();
        catchup.start(false);
        assertThat(resumeAtUntilItReturnsOrWaitsForTheReplay(given)).as("the resume").succeedsWithin(WAIT);
        releaseThePredicateAndAwaitTheEndOfTheReplay();
        inMemory.cancelSubscription(ID);
    }

    private void aLiveModelThatHoldsAnEarlierRunPaused(LiveModel liveModel) {
        aLiveModelThatHoldsAnEarlierRunPaused(liveModel, new RestartableLiveModel(inMemory, storage));
    }

    private void aLiveModelThatHoldsAnEarlierRunPaused(LiveModel liveModel, RestartableLiveModel restartable) {
        inMemoryLive = restartable;
        CheckpointAwareSubscriptionModel live = liveModel == LiveModel.DURABLE ? new DurableSubscriptionModel(inMemoryLive, storage) : inMemoryLive;
        live.subscribe(ID, null, StartAt.now(), event -> {
        });
        live.pauseSubscription(ID);
        catchup = catchupOver(live);
    }

    private CompletableFuture<Void> stopOnAnotherThread(AtomicReference<Thread> stoppingThread) {
        return CompletableFuture.runAsync(() -> {
            stoppingThread.set(Thread.currentThread());
            catchup.stop();
        }, OwedResumeStreamFixture.daemonExecutor("stop"));
    }

    private void startUntilTheParkedReplayHasRunAgain() throws Exception {
        inMemoryLive.subscribingThread.set(null);
        catchup.start(true);
        await("the replay runs again to its handover").atMost(WAIT).until(() -> inMemoryLive.subscribingThread.get() != null);
        assertThat(inMemoryLive.subscribingThread.get().join(WAIT)).as("the thread of the replay that ran again ended").isTrue();
    }

    private Throwable resumeAtWhileTheLiveModelThrows(int given, RuntimeException failure) {
        inMemoryLive.beforeResume = () -> {
            throw failure;
        };
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(position(given))));
        inMemoryLive.beforeResume = () -> {
        };
        return thrown;
    }

    // A live and paused subscription whose stored position is a catch-up's, as another node stores, so its resume replays
    private void aResumeReplayInThePredicate() throws Exception {
        catchup = catchupOver(new RestartableLiveModel(inMemory, storage));
        catchup.subscribe(ID, StartAt.now(), event -> {
        }).waitUntilStarted(WAIT);
        catchup.pauseSubscription(ID);
        storage.save(ID, position(1));
        catchup.resumeSubscription(ID);
        awaitTheReplayInThePredicate();
    }

    private void subscribeUntilTheReplayIsInThePredicate() throws Exception {
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
        });
        awaitTheReplayInThePredicate();
    }

    private void awaitTheReplayInThePredicate() throws Exception {
        awaitTheReplayInThePredicate(Replay.POSITION.storedBeforeTheResume);
    }

    private void awaitTheReplayInThePredicate(String storedBeforeTheResume) throws Exception {
        assertThat(inThePredicate.await(WAIT.toSeconds(), TimeUnit.SECONDS)).as("the replay asks whether to store position " + ASKED_ABOUT).isTrue();
        assertThat(storage.read(ID).asString()).as("stored position before the resume").startsWith(storedBeforeTheResume);
    }

    private StreamCatchupSubscriptionModel catchupOver(CheckpointAwareSubscriptionModel live) {
        return new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseWhen(this::storesThePositionOf)));
    }

    private boolean storesThePositionOf(CloudEvent event) {
        holdUpTheReplayAt(event);
        holdUpTheReplayTheResumeStartedAt(event);
        return true;
    }

    // The replay a resume starts in place of one a pause held stores each position it delivers, so it is held at its
    // first ask until the test ends, as a crash there would leave it
    private void holdUpTheReplayTheResumeStartedAt(CloudEvent event) {
        if (holdUpTheReplayTheResumeStarts.get() && Thread.currentThread() != replayThread.get() && firstAskOfTheResumedReplay.compareAndSet(null, positionOf(event))) {
            theResumedReplayInThePredicate.countDown();
            HookedSubscriptionModel.awaitLatch(releaseTheResumedReplay);
        }
    }

    private void holdUpTheReplayAt(CloudEvent event) {
        if (positionOf(event) == ASKED_ABOUT && replayThread.compareAndSet(null, Thread.currentThread())) {
            inThePredicate.countDown();
            HookedSubscriptionModel.awaitLatch(releaseThePredicate);
        }
    }

    private boolean theReplayIsInThePredicate() {
        return isIn(replayThread.get(), "storesThePositionOf");
    }

    private CompletableFuture<Subscription> resumeAtUntilItReturnsOrWaitsForTheReplay(int given) {
        return resumeAtUntilItReturnsOrWaitsForTheReplay(StartAt.checkpoint(position(given)));
    }

    private CompletableFuture<Subscription> resumeAtUntilItReturnsOrWaitsForTheReplay(StartAt startAt) {
        AtomicReference<Thread> resumingThread = new AtomicReference<>();
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> {
            resumingThread.set(Thread.currentThread());
            return catchup.resumeSubscription(ID, startAt);
        }, OwedResumeStreamFixture.daemonExecutor("resume-at-a-position"));
        await("the resume returns or waits for the replay").atMost(WAIT).until(() -> resume.isDone() || isIn(resumingThread.get(), "awaitTheActions"));
        return resume;
    }

    private void assertTheResumeWaitsForTheReplayInThePredicate(CompletableFuture<Subscription> resume) {
        assertThat(theReplayIsInThePredicate()).as("the replay is in the predicate").isTrue();
        assertThat(resume).as("the resume while the replay is in the predicate").isNotDone();
    }

    private void releaseThePredicateAndAwaitTheEndOfTheReplay() throws Exception {
        releaseThePredicate.countDown();
        assertThat(replayThread.get().join(WAIT)).as("the replay's thread ended").isTrue();
    }

    private void assertTheGivenPositionIsStoredAndARestartDeliversEveryEventAfterIt(int given) {
        Checkpoint storedPosition = storage.read(ID);
        String stored = storedPosition == null ? null : storedPosition.asString();
        List<Integer> deliveredByTheRestart = positionsDeliveredByARestart();
        assertAll(
                () -> assertThat(stored).as("stored position").isEqualTo(position(given).asString()),
                () -> assertThat(deliveredByTheRestart).as("positions of the events the restart delivered").containsExactlyElementsOf(IntStream.rangeClosed(given + 1, EVENTS).boxed().toList())
        );
    }

    // A new model over the same storage and event store, as a restart makes
    private List<Integer> positionsDeliveredByARestart() {
        catchup.shutdown();
        List<Integer> delivered = new CopyOnWriteArrayList<>();
        RestartableLiveModel liveOfTheRestart = new RestartableLiveModel(inMemoryOfTheRestart, storage);
        restarted = new StreamCatchupSubscriptionModel(liveOfTheRestart, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        restarted.subscribe(ID, StartAt.subscriptionModelDefault(), event -> delivered.add(positionOf(event)));
        await("the restart hands over to the live model").atMost(WAIT).until(() -> liveOfTheRestart.isRunning(ID));
        return delivered;
    }

    private int positionOf(CloudEvent event) {
        return idsWritten.indexOf(event.getId()) + 1;
    }

    private static boolean isIn(@Nullable Thread thread, String method) {
        return thread != null && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    private static Checkpoint position(long position) {
        return new StringBasedCheckpoint(CatchupCheckpoints.format(position, 0, EVENTS, LIVE_START));
    }

    // Throws on the first read made once the condition holds, and reads as usual before and after that
    private static final class FailsOneReadCheckpointStorage extends InMemoryCheckpointStorage {
        private final BooleanSupplier once;
        private final AtomicBoolean failed = new AtomicBoolean();

        private FailsOneReadCheckpointStorage(BooleanSupplier once) {
            this.once = once;
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (once.getAsBoolean() && failed.compareAndSet(false, true)) {
                throw new IllegalStateException("the checkpoint storage is unavailable");
            }
            return super.read(subscriptionId);
        }
    }

    // Restarts at any position, as a MongoDB model does at a resume token it can read. Asks for the start before it looks
    // at the id, so a handover it refuses has already asked for the live start
    private static class RestartableLiveModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        private final InMemoryCheckpointStorage storage;
        private final AtomicReference<Thread> subscribingThread = new AtomicReference<>();
        private final AtomicReference<Checkpoint> storedAtTheHandover = new AtomicReference<>();
        private final AtomicReference<Throwable> handoverFailure = new AtomicReference<>();

        private RestartableLiveModel(InMemorySubscriptionModel delegate, InMemoryCheckpointStorage storage) {
            super(delegate);
            this.storage = storage;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            storedAtTheHandover.set(storage.read(subscriptionId));
            subscribingThread.set(Thread.currentThread());
            startAt.get(new SubscriptionModelContext(InMemorySubscriptionModel.class));
            try {
                return super.subscribe(subscriptionId, filter, startAt, action);
            } catch (RuntimeException e) {
                handoverFailure.set(e);
                throw e;
            }
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return true;
        }
    }

    // Reports a lost history to its listeners, as a MongoDB model with restart-on-history-lost on does, so a catch-up can
    // take the subscription over
    private static final class HistoryLossReportingLiveModel extends RestartableLiveModel implements HistoryLossReportingSubscriptions {
        private final List<HistoryLossListener> listeners = new CopyOnWriteArrayList<>();
        private final AtomicReference<@Nullable Checkpoint> goneFrom = new AtomicReference<>();

        private HistoryLossReportingLiveModel(InMemorySubscriptionModel delegate, InMemoryCheckpointStorage storage) {
            super(delegate, storage);
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return !checkpoint.equals(goneFrom.get());
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return goneFrom.get() == null ? super.globalCheckpoint() : new StringBasedCheckpoint("position-after-the-loss");
        }

        // As a MongoDB model whose resume token left the oplog, so a catch-up can only replay up to the present again
        private void losesTheHistoryOfAndCannotRestartThere(String subscriptionId, Checkpoint lostFrom) {
            goneFrom.set(lostFrom);
            losesTheHistoryOf(subscriptionId, lostFrom);
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
            listeners.add(listener);
        }

        @Override
        public void removeHistoryLossListener(HistoryLossListener listener) {
            listeners.remove(listener);
        }

        // The first listener that takes the loss over gets the subscription paused, then runs what follows the pause
        private void losesTheHistoryOf(String subscriptionId, Checkpoint lostFrom) {
            for (HistoryLossListener listener : listeners) {
                if (listener.handleHistoryLoss(subscriptionId, lostFrom) instanceof HistoryLossHandling.TakeOver takeOver) {
                    pauseSubscription(subscriptionId);
                    takeOver.afterPause().run();
                    return;
                }
            }
            throw new IllegalStateException("No listener took over the loss of " + lostFrom.asString());
        }
    }
}
