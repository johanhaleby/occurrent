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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.CatchupCheckpoints.Position;
import org.occurrent.subscription.internal.CatchupCheckpoints.Time;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * The live delegate lost the history from the live start a catch-up handed the subscription over at, and asks the
 * catch-up what to do. Storage must hold where the takeover replays from before the catch-up answers that it takes the
 * subscription over, since whatever ends the takeover after the answer, a shutdown behind a pause or a crash, leaves
 * that checkpoint for the next start, and the lost live start is one no later catch-up can resume from.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupTakeoverStoresBeforeItIsAnsweredTest {

    private static final String ID = "subscription";
    private static final long REPLAY_ORIGIN = 0;

    private InMemorySubscriptionModel eventFeed;
    private InMemoryEventStore eventStore;
    private ReplayHoldingReads reads;
    private TakeoverStoreFailingStorage storage;
    private InMemorySubscriptionModel firstDelegate;
    private InMemorySubscriptionModel secondDelegate;
    private LiveStartLosingSubscriptionModel firstLiveModel;
    private StreamCatchupSubscriptionModel firstCatchup;
    private StreamCatchupSubscriptionModel secondCatchup;
    private final List<String> writtenIds = new CopyOnWriteArrayList<>();
    private final AtomicReference<@Nullable Checkpoint> storedWhenAnswered = new AtomicReference<>();
    private final CountDownLatch answered = new CountDownLatch(1);
    private final CountDownLatch letTheTakeoverRun = new CountDownLatch(1);
    private final CountDownLatch aPauseHoldsTheSubscription = new CountDownLatch(1);
    private final CountDownLatch letThePauseGo = new CountDownLatch(1);
    private final Logger catchupLogger = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
    private final LoggedEvents logged = new LoggedEvents();
    private Thread pauseThread;
    private volatile Thread reportedAgain;

    @BeforeEach
    void create_a_catch_up_whose_live_model_loses_its_live_start_after_a_write_in_the_gap() {
        logged.start();
        catchupLogger.addAppender(logged);
        eventFeed = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(eventFeed);
        reads = new ReplayHoldingReads(eventStore);
        storage = new TakeoverStoreFailingStorage();
        for (int i = 1; i <= 3; i++) {
            writtenIds.add(write());
        }
        firstDelegate = new InMemorySubscriptionModel();
        // The listener runs on a thread of the live model's own that holds no lock of the catch-up. What storage holds
        // is read once the catch-up answered, and the live model holds the subscription paused for the takeover and
        // runs it only once the test lets it
        firstLiveModel = new LiveStartLosingSubscriptionModel(firstDelegate, true, false, () -> writtenIds.add(write()))
                .beforeTheFirstTakeOverIsHeldPaused(() -> {
                    storedWhenAnswered.set(storage.read(ID));
                    answered.countDown();
                    awaitUpTo30Seconds(letTheTakeoverRun);
                })
                .beforeTheFirstPause(() -> {
                    aPauseHoldsTheSubscription.countDown();
                    awaitUpTo30Seconds(letThePauseGo);
                });
        firstCatchup = catchupOver(firstLiveModel);
    }

    @AfterEach
    void shut_down() {
        letThePauseGo.countDown();
        letTheTakeoverRun.countDown();
        storage.letTheHeldStoreGo.countDown();
        reads.letTheHeldReplaysGo.countDown();
        firstCatchup.shutdown();
        if (secondCatchup != null) {
            secondCatchup.shutdown();
        }
        firstDelegate.shutdown();
        if (secondDelegate != null) {
            secondDelegate.shutdown();
        }
        eventFeed.shutdown();
        catchupLogger.detachAppender(logged);
    }

    @Test
    void a_shutdown_that_begins_while_a_pause_holds_the_subscription_after_the_answer_leaves_a_checkpoint_a_later_catch_up_replays_from() throws Exception {
        // Given a takeover the catch-up answered, and a pause that holds the subscription before the takeover runs
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(answered.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();
        Thread pause = onItsOwnThread("pause", () -> firstCatchup.pauseSubscription(ID));
        assertThat(aPauseHoldsTheSubscription.await(15, TimeUnit.SECONDS)).as("whether a pause holds the subscription").isTrue();
        letTheTakeoverRun.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> firstLiveModel.takeOversAsked.get() == 1);

        // When the model shuts down while the pause holds the subscription, and the pause then goes on
        Thread shutdown = onItsOwnThread("shutdown", firstCatchup::shutdown);
        await().atMost(15, TimeUnit.SECONDS).until(() -> shutdown.getState() != Thread.State.NEW && shutdown.getState() != Thread.State.RUNNABLE);
        letThePauseGo.countDown();
        pause.join(Duration.ofSeconds(15));
        shutdown.join(Duration.ofSeconds(15));

        // Then a catch-up made later over the same storage resumes and replays from the origin, none skipped
        assertThat(pause.isAlive() || shutdown.isAlive()).as("whether the pause or the shutdown is still waiting").isFalse();
        List<String> received = new CopyOnWriteArrayList<>();
        Throwable thrown = subscribeAfterARestart(received);
        assertThat(thrown).as("thrown by the subscribe of the catch-up made later").isNull();
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(received).as("the events from the replay origin, none skipped").containsExactlyElementsOf(writtenIds.subList((int) REPLAY_ORIGIN, writtenIds.size())));
    }

    @Test
    void a_crash_after_the_answer_and_before_the_takeover_runs_leaves_a_checkpoint_a_catch_up_made_after_it_replays_from() throws Exception {
        // Given a takeover the catch-up answered, held before it runs
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(answered.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();

        // When a catch-up is made over the same storage without the first one shutting down, as after a crash
        List<String> received = new CopyOnWriteArrayList<>();
        Throwable thrown = subscribeAfterARestart(received);

        // Then it resumes and replays from the origin, none skipped
        assertThat(thrown).as("thrown by the subscribe of the catch-up made after the crash").isNull();
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(received).as("the events from the replay origin, none skipped").containsExactlyElementsOf(writtenIds.subList((int) REPLAY_ORIGIN, writtenIds.size())));
    }

    @Test
    void a_store_that_throws_before_the_answer_is_tried_again_and_the_takeover_then_delivers_what_was_written_in_the_gap() throws Exception {
        // Given a storage whose first store of where the takeover replays from throws, and a takeover that runs once answered
        storage.failTheNextTakeoverStore.set(true);
        letTheTakeoverRun.countDown();
        List<String> received = new CopyOnWriteArrayList<>();

        // When the live model loses the live start the subscription was handed over at
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> received.add(event.getId()));
        assertThat(answered.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();

        // Then the failed store was not answered with a takeover, and storage held where it replays from once answered
        Checkpoint lostLiveStart = firstLiveModel.lostLiveStarts.getFirst();
        Checkpoint stored = storedWhenAnswered.get();
        assertAll(
                () -> assertThat(firstLiveModel.listenerFailures).as("what failed the attempt the live model then made again").containsExactly(storage.failure),
                () -> assertThat(stored).as("the checkpoint stored when the catch-up answered").isNotNull().satisfies(checkpoint ->
                        assertThat(CatchupCheckpoints.isPosition(checkpoint)).as("whether %s is a catch-up checkpoint and not the lost live start %s", checkpoint.asString(), lostLiveStart.asString()).isTrue()),
                () -> assertThat(((Position) CatchupCheckpoints.parse(stored)).position()).as("the position the stored checkpoint replays from").isLessThanOrEqualTo(REPLAY_ORIGIN),
                () -> assertThat(((Position) CatchupCheckpoints.parse(stored)).liveFrom()).as("the live start the stored checkpoint goes live from").isEqualTo(lostLiveStart)
        );
        // And the takeover delivers what was written in the gap, none skipped
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(received).as("the events received, the one written in the gap included").containsAll(writtenIds));
    }

    @ParameterizedTest(name = "refusingAPauseOfAHeldSubscription={0}")
    @ValueSource(booleans = {false, true})
    void a_pause_whose_wrapped_pause_lands_once_the_live_model_holds_the_subscription_paused_for_the_takeover_keeps_it_paused_through_the_takeover_and_a_resume_then_delivers_what_was_written_in_the_gap(boolean refusesAPauseOfAHeldSubscription) throws Exception {
        // Given a pause that holds the subscription before the live model opens it at the live start handed over, and a live model that asks no listener again once one throws
        CountDownLatch heldPausedForTheTakeover = new CountDownLatch(1);
        firstLiveModel.betweenTheFirstTakeOverPauseAndWhatFollows(heldPausedForTheTakeover::countDown);
        if (refusesAPauseOfAHeldSubscription) {
            firstLiveModel.refusingAPauseOfAHeldSubscription();
        }
        letTheTakeoverRun.countDown();
        List<String> received = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable Throwable> pauseFailure = new AtomicReference<>();
        CountDownLatch letTheOpenGo = aPauseHoldsTheSubscriptionBeforeTheOpen(received, pauseFailure);
        Thread pause = pauseThread;

        // When the live model loses that live start, is answered with a takeover and holds the subscription paused for it, and only then does the wrapped pause go on
        letTheOpenGo.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> heldPausedForTheTakeover.getCount() == 0 || !firstLiveModel.listenerFailures.isEmpty());
        assertTheTakeoverWasAnsweredWithWhereItReplaysFromStored();
        letThePauseGo.countDown();
        pause.join(Duration.ofSeconds(15));
        boolean decided = waitUpTo(Duration.ofSeconds(15), () -> logged.events.stream().anyMatch(StreamCatchupTakeoverStoresBeforeItIsAnsweredTest::decidesTheTakeover));

        // Then the pause returns, and the takeover finds it and keeps the subscription paused
        assertAll(
                () -> assertThat(pause.isAlive()).as("whether the pause is still waiting").isFalse(),
                () -> assertThat(pauseFailure.get()).as("thrown by the pause").isNull(),
                () -> assertThat(decided).as("whether the takeover decided what to do").isTrue(),
                () -> assertThat(logged.events).as("what the takeover decided").filteredOn(StreamCatchupTakeoverStoresBeforeItIsAnsweredTest::decidesTheTakeover)
                        .singleElement().extracting(ILoggingEvent::getFormattedMessage).asString().contains("it was paused meanwhile, so it replays again from"),
                () -> assertThat(firstLiveModel.resumeCalls).as("resumes of the live model").hasValue(0),
                () -> assertThat(firstCatchup.isPaused(ID)).as("whether the subscription reads paused once the pause returned").isTrue()
        );
        // And a resume then delivers what was written in the gap
        resumeAndAwaitEveryWrittenEventIn(received);
    }

    @Test
    void a_pause_whose_wrapped_pause_lands_after_the_answer_and_before_the_live_model_holds_the_subscription_paused_for_the_takeover_keeps_it_paused_and_a_resume_then_delivers_what_was_written_in_the_gap() throws Exception {
        // Given a pause that holds the subscription before the live model opens it at the live start handed over, and a live model that asks no listener again once one throws
        List<String> received = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable Throwable> pauseFailure = new AtomicReference<>();
        CountDownLatch letTheOpenGo = aPauseHoldsTheSubscriptionBeforeTheOpen(received, pauseFailure);
        Thread pause = pauseThread;

        // When the live model loses that live start and is answered with a takeover, and the wrapped pause then goes on before the live model holds the subscription paused for it
        letTheOpenGo.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> answered.getCount() == 0 || !firstLiveModel.listenerFailures.isEmpty());
        assertTheTakeoverWasAnsweredWithWhereItReplaysFromStored();
        letThePauseGo.countDown();
        pause.join(Duration.ofSeconds(15));
        letTheTakeoverRun.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> firstLiveModel.takeOversAsked.get() == 1);

        // Then the pause returns, the live model dropped the takeover, and the subscription stays paused
        assertAll(
                () -> assertThat(pause.isAlive()).as("whether the pause is still waiting").isFalse(),
                () -> assertThat(pauseFailure.get()).as("thrown by the pause").isNull(),
                () -> assertThat(firstLiveModel.resumeCalls).as("resumes of the live model").hasValue(0),
                () -> assertThat(firstCatchup.isPaused(ID)).as("whether the subscription reads paused once the pause returned").isTrue()
        );
        // And a resume then delivers what was written in the gap
        resumeAndAwaitEveryWrittenEventIn(received);
    }

    @Test
    void a_pause_whose_wrapped_pause_lands_before_the_live_model_loses_the_live_start_keeps_the_subscription_paused_and_a_resume_then_loses_it_and_delivers_what_was_written_in_the_gap() throws Exception {
        // Given a pause that the live model takes before its open at the live start handed over goes on
        letThePauseGo.countDown();
        letTheTakeoverRun.countDown();
        List<String> received = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable Throwable> pauseFailure = new AtomicReference<>();
        CountDownLatch letTheOpenGo = aPauseHoldsTheSubscriptionBeforeTheOpen(received, pauseFailure);
        Thread pause = pauseThread;
        pause.join(Duration.ofSeconds(15));

        // When the open goes on, and the pause took its place
        CountDownLatch openEnded = new CountDownLatch(1);
        firstLiveModel.afterTheNextOpenEnds(openEnded::countDown);
        letTheOpenGo.countDown();
        assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open ended").isTrue();

        // Then the pause returns, no loss is reported, and the subscription stays paused
        assertAll(
                () -> assertThat(pause.isAlive()).as("whether the pause is still waiting").isFalse(),
                () -> assertThat(pauseFailure.get()).as("thrown by the pause").isNull(),
                () -> assertThat(firstLiveModel.lostLiveStarts).as("the live starts the live model lost").isEmpty(),
                () -> assertThat(firstLiveModel.takeOversAsked).as("takeovers the live model was answered with").hasValue(0),
                () -> assertThat(firstCatchup.isPaused(ID)).as("whether the subscription reads paused once the pause returned").isTrue()
        );
        // And a resume then opens at that live start, loses it, and the takeover delivers what was written in the gap
        resumeAndAwaitEveryWrittenEventIn(received);
    }

    @Test
    void a_loss_reported_again_whose_store_waits_while_the_takeover_takes_the_record_over_and_a_cancel_deletes_the_checkpoint_stores_nothing_once_it_goes_on() throws Exception {
        // Given a takeover answered and held paused, and the same loss reported again, whose store of where the takeover replays from waits before it writes
        letTheTakeoverRun.countDown();
        AtomicReference<@Nullable Throwable> reportFailure = new AtomicReference<>();
        AtomicReference<@Nullable Object> record = theLossIsReportedAgainBeforeTheTakeoverRuns(() -> {
        }, reportFailure);
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(storage.aStoreIsHeld.await(15, TimeUnit.SECONDS)).as("whether the store of the loss reported again waits").isTrue();

        // When the takeover takes the record over, and a cancel deletes the checkpoint, before that store goes on
        Object handedOver = record.get();
        await().atMost(15, TimeUnit.SECONDS).until(() -> recordOfTheLiveStartHandedOver() != handedOver || aThreadWaitsForTheStoreLockOf(handedOver));
        AtomicReference<@Nullable Throwable> cancelFailure = new AtomicReference<>();
        Thread cancel = onItsOwnThread("cancel", () -> catching(cancelFailure, () -> firstCatchup.cancelSubscription(ID)));
        await().atMost(15, TimeUnit.SECONDS).until(() -> storage.read(ID) == null || aThreadWaitsForTheStoreLockOf(handedOver));
        storage.letTheHeldStoreGo.countDown();
        cancel.join(Duration.ofSeconds(15));
        Thread report = reportedAgain;
        report.join(Duration.ofSeconds(15));

        // Then nothing is stored for the cancelled subscription
        assertAll(
                () -> assertThat(cancel.isAlive() || report.isAlive()).as("whether the cancel or the loss reported again is still waiting").isFalse(),
                () -> assertThat(cancelFailure.get()).as("thrown by the cancel").isNull(),
                () -> assertThat(reportFailure.get()).as("thrown by the loss reported again").isNull(),
                () -> assertThat(storage.read(ID)).as("the checkpoint stored once the cancel returned").isNull()
        );
    }

    @Test
    void a_loss_reported_again_whose_store_waits_while_the_takeover_takes_the_record_over_and_a_resume_at_a_position_stores_it_leaves_that_position_stored_once_it_goes_on() throws Exception {
        // Given a takeover answered and held paused, whose replay waits before it reads, and the same loss reported again, whose store of where the takeover replays from waits before it writes
        letThePauseGo.countDown();
        letTheTakeoverRun.countDown();
        AtomicReference<@Nullable Throwable> reportFailure = new AtomicReference<>();
        AtomicReference<@Nullable Object> record = theLossIsReportedAgainBeforeTheTakeoverRuns(reads::holdEveryReplayFromNowOn, reportFailure);
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(storage.aStoreIsHeld.await(15, TimeUnit.SECONDS)).as("whether the store of the loss reported again waits").isTrue();

        // When the takeover takes the record over, and a pause made before its replay reads and a resume at a given position then store that position, before that store goes on
        Object handedOver = record.get();
        await().atMost(15, TimeUnit.SECONDS).until(() -> recordOfTheLiveStartHandedOver() != handedOver || aThreadWaitsForTheStoreLockOf(handedOver));
        Checkpoint resumedAt = new StringBasedCheckpoint("resumed-at");
        AtomicReference<@Nullable Throwable> resumeFailure = new AtomicReference<>();
        Thread resume = onItsOwnThread("pause and resume", () -> catching(resumeFailure, () -> {
            firstCatchup.pauseSubscription(ID);
            reads.letTheHeldReplaysGo.countDown();
            firstCatchup.resumeSubscription(ID, StartAt.checkpoint(resumedAt));
        }));
        await().atMost(15, TimeUnit.SECONDS).until(() -> !resume.isAlive() || aThreadWaitsForTheStoreLockOf(handedOver));
        storage.letTheHeldStoreGo.countDown();
        resume.join(Duration.ofSeconds(15));
        Thread report = reportedAgain;
        report.join(Duration.ofSeconds(15));

        // Then the position the resume was given is stored
        Checkpoint stored = storage.read(ID);
        assertAll(
                () -> assertThat(resume.isAlive() || report.isAlive()).as("whether the resume or the loss reported again is still waiting").isFalse(),
                () -> assertThat(resumeFailure.get()).as("thrown by the pause or the resume").isNull(),
                () -> assertThat(reportFailure.get()).as("thrown by the loss reported again").isNull(),
                () -> assertThat(stored).as("the checkpoint stored once the resume returned").isNotNull().extracting(Checkpoint::asString).isEqualTo(resumedAt.asString())
        );
    }

    @Test
    void a_resume_while_the_loss_of_the_live_start_handed_over_stores_where_the_takeover_replays_from_and_a_resume_once_it_was_answered_start_one_replay_between_them() throws Exception {
        // Given the live model losing the live start handed over, whose store of where the takeover replays from waits once it has written, and a pause meanwhile
        letThePauseGo.countDown();
        letTheTakeoverRun.countDown();
        storage.holdTheNextStoreOfTheReplayOrigin(true);
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(storage.aStoreIsHeld.await(15, TimeUnit.SECONDS)).as("whether the store of where the takeover replays from waits").isTrue();
        Object handedOver = recordOfTheLiveStartHandedOver();
        assertThat(handedOver).as("the record of the live start handed over").isNotNull();
        AtomicReference<@Nullable Throwable> pauseFailure = new AtomicReference<>();
        Thread pause = onItsOwnThread("pause", () -> catching(pauseFailure, () -> firstCatchup.pauseSubscription(ID)));
        pause.join(Duration.ofSeconds(15));
        assertAll(
                () -> assertThat(pause.isAlive()).as("whether the pause is still waiting").isFalse(),
                () -> assertThat(pauseFailure.get()).as("thrown by the pause").isNull()
        );
        reads.holdEveryReplayFromNowOn();
        int scopesBefore = reads.scopesOpened.get();

        // When a resume comes while that store waits, and another once the live model has its answer
        AtomicReference<@Nullable Throwable> firstResumeFailure = new AtomicReference<>();
        Thread firstResume = onItsOwnThread("first resume", () -> catching(firstResumeFailure, () -> firstCatchup.resumeSubscription(ID)));
        await().atMost(15, TimeUnit.SECONDS).until(() -> !firstResume.isAlive() || aThreadWaitsForTheStoreLockOf(handedOver));
        storage.letTheHeldStoreGo.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> firstLiveModel.takeOversAsked.get() == 1);
        firstResume.join(Duration.ofSeconds(15));
        Throwable secondResumeFailure = catchThrowable(() -> firstCatchup.resumeSubscription(ID));
        reads.letTheHeldReplaysGo.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> !firstLiveModel.openedAt.isEmpty() && !firstCatchup.isCatchingUp(ID));

        // Then one replay ran between them
        assertAll(
                () -> assertThat(firstResume.isAlive()).as("whether the first resume is still waiting").isFalse(),
                () -> assertThat(firstResumeFailure.get()).as("thrown by the first resume").isNull(),
                () -> assertThat(secondResumeFailure).as("thrown by the second resume").isNull(),
                () -> assertThat(reads.scopesOpened.get() - scopesBefore).as("replays started by the resumes and the takeover, opened on %s", reads.openedOn).isEqualTo(1)
        );
    }

    // Once the live model holds the subscription paused for the first takeover and before that takeover runs, runs
    // alsoBefore and has the live model report the loss of the same live start again on a thread of its own, whose
    // store of where the takeover replays from waits for letTheHeldStoreGo before it writes. Returns the record the
    // catch-up kept of that live start then
    private AtomicReference<@Nullable Object> theLossIsReportedAgainBeforeTheTakeoverRuns(Runnable alsoBefore, AtomicReference<@Nullable Throwable> reportFailure) {
        AtomicReference<@Nullable Object> record = new AtomicReference<>();
        firstLiveModel.betweenTheFirstTakeOverPauseAndWhatFollows(() -> {
            record.set(recordOfTheLiveStartHandedOver());
            alsoBefore.run();
            storage.holdTheNextStoreOfTheReplayOrigin(false);
            reportedAgain = onItsOwnThread("the loss reported again", () -> catching(reportFailure, () -> firstLiveModel.losesTheHistoryOfWhatItHoldsPaused(ID)));
            try {
                storage.aStoreIsHeld.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        return record;
    }

    private static void catching(AtomicReference<@Nullable Throwable> failure, Runnable call) {
        try {
            call.run();
        } catch (Throwable t) {
            failure.set(t);
        }
    }

    // The record the catch-up keeps of the live start it last handed the subscription over at, null when it keeps none
    private @Nullable Object recordOfTheLiveStartHandedOver() {
        try {
            Field handedOver = AbstractCatchupSubscriptionModel.class.getDeclaredField("handedOver");
            handedOver.setAccessible(true);
            return ((Map<?, ?>) handedOver.get(firstCatchup)).get(ID);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    // Whether a thread waits for the store lock of record, which the held store of the loss reported again keeps
    private static boolean aThreadWaitsForTheStoreLockOf(Object record) {
        try {
            Method storeLock = record.getClass().getDeclaredMethod("storeLock");
            storeLock.setAccessible(true);
            return ((ReentrantLock) storeLock.invoke(record)).hasQueuedThreads();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    // Subscribes, and has a pause on a thread of its own hold the subscription inside the live model's pause, before the
    // open at the live start handed over goes on. The pause goes on once letThePauseGo is counted down, and the open
    // once the returned latch is
    private CountDownLatch aPauseHoldsTheSubscriptionBeforeTheOpen(List<String> received, AtomicReference<@Nullable Throwable> pauseFailure) throws InterruptedException {
        CountDownLatch openBegan = new CountDownLatch(1);
        CountDownLatch letTheOpenGo = new CountDownLatch(1);
        firstLiveModel.notAskingAgainWhenAListenerThrows().beforeTheFirstOpen(() -> {
            openBegan.countDown();
            awaitUpTo30Seconds(letTheOpenGo);
        });
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> received.add(event.getId()));
        assertThat(openBegan.await(15, TimeUnit.SECONDS)).as("whether the live model began to open the subscription at the live start handed over").isTrue();
        await().atMost(15, TimeUnit.SECONDS).until(() -> !firstCatchup.isCatchingUp(ID));
        pauseThread = onItsOwnThread("pause", () -> {
            try {
                firstCatchup.pauseSubscription(ID);
            } catch (Throwable t) {
                pauseFailure.set(t);
            }
        });
        assertThat(aPauseHoldsTheSubscription.await(15, TimeUnit.SECONDS)).as("whether a pause holds the subscription").isTrue();
        return letTheOpenGo;
    }

    // The catch-up answered with a takeover without throwing, and storage held where it replays from once answered
    private void assertTheTakeoverWasAnsweredWithWhereItReplaysFromStored() {
        Checkpoint lostLiveStart = firstLiveModel.lostLiveStarts.getFirst();
        assertAll(
                () -> assertThat(firstLiveModel.listenerFailures).as("what the catch-up threw when asked while the pause held the subscription").isEmpty(),
                () -> assertThat(answered.getCount()).as("whether the catch-up answered with a takeover").isZero(),
                () -> assertThat(storedWhenAnswered.get()).as("the checkpoint stored when the catch-up answered").isNotNull().satisfies(stored -> {
                    assertThat(CatchupCheckpoints.isPosition(stored)).as("whether %s is a catch-up checkpoint and not the lost live start %s", stored.asString(), lostLiveStart.asString()).isTrue();
                    Position replaysFrom = (Position) CatchupCheckpoints.parse(stored);
                    assertAll(
                            () -> assertThat(replaysFrom.position()).as("the position the stored checkpoint replays from").isLessThanOrEqualTo(REPLAY_ORIGIN),
                            () -> assertThat(replaysFrom.liveFrom()).as("the live start the stored checkpoint goes live from").isEqualTo(lostLiveStart)
                    );
                })
        );
    }

    private void resumeAndAwaitEveryWrittenEventIn(List<String> received) {
        Throwable thrown = catchThrowable(() -> firstCatchup.resumeSubscription(ID));
        assertThat(thrown).as("thrown by the resume").isNull();
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(received).as("the events received, the one written in the gap included").containsAll(writtenIds));
    }

    private static boolean decidesTheTakeover(ILoggingEvent logged) {
        return logged.getFormattedMessage().contains("lost the history from the live start that catch-up subscription");
    }

    @Test
    void a_crash_after_the_answer_of_a_replay_from_a_time_after_the_beginning_leaves_where_it_replays_from_stored_and_a_catch_up_made_after_it_refuses_to_resume() throws Exception {
        // Given a takeover the catch-up answered for a replay from a time after the beginning of time, held before it runs
        TimeBasedCheckpoint laterOrigin = TimeBasedCheckpoint.from(OffsetDateTime.of(2000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC));
        firstCatchup.subscribe(ID, StartAt.checkpoint(laterOrigin), event -> {
        });
        assertThat(answered.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();
        Checkpoint lostLiveStart = firstLiveModel.lostLiveStarts.getFirst();

        // When a catch-up is made over the same storage without the first one shutting down, as after a crash
        List<String> received = new CopyOnWriteArrayList<>();
        Throwable thrown = subscribeAfterARestart(received);

        // Then it refuses to resume, since a replay from that time with a live start read now could skip events, and storage still holds where the takeover replays from
        Checkpoint stored = storage.read(ID);
        assertAll(
                () -> assertThat(thrown).as("thrown by the subscribe of the catch-up made after the crash").isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("Cannot replay catch-up subscription " + ID + " again from time " + laterOrigin.asString()),
                () -> assertThat(stored).as("the checkpoint stored").isNotNull().satisfies(checkpoint ->
                        assertThat(CatchupCheckpoints.parse(checkpoint)).as("the stored checkpoint %s", checkpoint.asString()).isInstanceOfSatisfying(Time.class, time -> {
                            assertThat(time.time()).as("the time the stored checkpoint replays from").isEqualTo(laterOrigin.asString());
                            assertThat(time.replayOrigin()).as("the origin of the stored checkpoint").isEqualTo(laterOrigin.asString());
                            assertThat(time.liveFrom()).as("the live start the stored checkpoint goes live from").isEqualTo(lostLiveStart);
                        })),
                () -> assertThat(received).as("the events the catch-up made after the crash received").isEmpty()
        );
    }

    private Throwable subscribeAfterARestart(List<String> received) {
        secondDelegate = new InMemorySubscriptionModel();
        LiveStartLosingSubscriptionModel secondLiveModel = new LiveStartLosingSubscriptionModel(secondDelegate, true, false, () -> {
        }).afterARestartOf(firstLiveModel);
        secondCatchup = catchupOver(secondLiveModel);
        return catchThrowable(() -> secondCatchup.subscribe(ID, StartAt.subscriptionModelDefault(), event -> received.add(event.getId())));
    }

    private static StartAt fromTheBeginning() {
        return StartAt.checkpoint(GlobalCheckpoint.of(REPLAY_ORIGIN));
    }

    private StreamCatchupSubscriptionModel catchupOver(LiveStartLosingSubscriptionModel liveModel) {
        return new StreamCatchupSubscriptionModel(liveModel, reads,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return id;
    }

    private static Thread onItsOwnThread(String name, Runnable call) {
        Thread thread = new Thread(call, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    // False once timeout passes without condition holding, for what must not happen
    private static boolean waitUpTo(Duration timeout, BooleanSupplier condition) {
        try {
            await().atMost(timeout).until(condition::getAsBoolean);
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    private static void awaitUpTo30Seconds(CountDownLatch latch) {
        await().atMost(30, TimeUnit.SECONDS).until(() -> latch.getCount() == 0);
    }

    private static final class LoggedEvents extends AppenderBase<ILoggingEvent> {
        private final List<ILoggingEvent> events = new CopyOnWriteArrayList<>();

        @Override
        protected void append(ILoggingEvent event) {
            events.add(event);
        }
    }

    // Once armed, the next store of where a takeover replays from throws, a catch-up position that goes live from a
    // live start the live model lost. Once told to hold, the next store of a catch-up position at the replay origin
    // waits for letTheHeldStoreGo, before it writes or after
    private final class TakeoverStoreFailingStorage extends InMemoryCheckpointStorage {
        final AtomicBoolean failTheNextTakeoverStore = new AtomicBoolean();
        final RuntimeException failure = new IllegalStateException("the store of where the takeover replays from failed on purpose");
        private final AtomicReference<@Nullable Boolean> holdTheNextOriginStoreAfterItWrites = new AtomicReference<>();
        final CountDownLatch aStoreIsHeld = new CountDownLatch(1);
        final CountDownLatch letTheHeldStoreGo = new CountDownLatch(1);

        void holdTheNextStoreOfTheReplayOrigin(boolean afterItWrites) {
            holdTheNextOriginStoreAfterItWrites.set(afterItWrites);
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (CatchupCheckpoints.isPosition(checkpoint) && CatchupCheckpoints.parse(checkpoint) instanceof Position position
                && firstLiveModel.lostLiveStarts.contains(position.liveFrom()) && failTheNextTakeoverStore.compareAndSet(true, false)) {
                throw failure;
            }
            Boolean afterItWrites = CatchupCheckpoints.isPosition(checkpoint) && CatchupCheckpoints.parse(checkpoint) instanceof Position position
                                    && position.position() <= REPLAY_ORIGIN ? holdTheNextOriginStoreAfterItWrites.getAndSet(null) : null;
            if (afterItWrites == null) {
                return super.save(subscriptionId, checkpoint, condition);
            } else if (!afterItWrites) {
                held();
                return super.save(subscriptionId, checkpoint, condition);
            }
            Checkpoint saved = super.save(subscriptionId, checkpoint, condition);
            held();
            return saved;
        }

        private void held() {
            aStoreIsHeld.countDown();
            awaitUpTo30Seconds(letTheHeldStoreGo);
        }
    }

    // Counts the read scopes the replays open, and once told to, holds each one opened from then on until
    // letTheHeldReplaysGo, so a replay neither reads nor hands over meanwhile
    private static final class ReplayHoldingReads implements EventStoreQueries, CatchupReads, PositionOrderedReader {
        private final InMemoryEventStore delegate;
        private final AtomicBoolean holds = new AtomicBoolean();
        final AtomicInteger scopesOpened = new AtomicInteger();
        final List<String> openedOn = new CopyOnWriteArrayList<>();
        final CountDownLatch letTheHeldReplaysGo = new CountDownLatch(1);

        private ReplayHoldingReads(InMemoryEventStore delegate) {
            this.delegate = delegate;
        }

        void holdEveryReplayFromNowOn() {
            holds.set(true);
        }

        @Override
        public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
            scopesOpened.incrementAndGet();
            openedOn.add(Thread.currentThread().getName());
            if (holds.get()) {
                awaitUpTo30Seconds(letTheHeldReplaysGo);
            }
            return delegate.openCatchupReadScope(notBefore);
        }

        @Override
        public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
            return delegate.query(filter, skip, limit, sortBy);
        }

        @Override
        public long count(Filter filter) {
            return delegate.count(filter);
        }

        @Override
        public boolean exists(Filter filter) {
            return delegate.exists(filter);
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }
}
