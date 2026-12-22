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
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * What a catch-up reports and does for a subscription while it takes the subscription over after the live model lost
 * the history from its live start.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupTakeoverLifecycleTest {

    private static final String ID = "subscription";

    private InMemorySubscriptionModel inMemorySubscriptionModel;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private LocalDateTime time;
    private InMemoryEventStore eventStore;
    private List<DomainEvent> history;
    private NameDefined writtenInTheGap;
    private InMemoryCheckpointStorage storage;
    private final CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<String> signals = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<CatchupCannotResumeException> heldPausedReports = new CopyOnWriteArrayList<>();
    private final ConcurrentLinkedQueue<Throwable> failedOnTheirOwnThreads = new ConcurrentLinkedQueue<>();
    private final AtomicInteger deliveries = new AtomicInteger();
    private final CountDownLatch inTheTakeoverReplay = new CountDownLatch(1);
    private final CountDownLatch letTheTakeoverReplayGo = new CountDownLatch(1);
    private volatile boolean blocksInTheTakeoverReplay;
    private volatile boolean failsEveryDelivery;
    // Once set, the next delivery waits as one in the takeover replay does
    private final AtomicBoolean blocksTheNextDelivery = new AtomicBoolean();
    private final Logger catchupLogger = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
    private final LoggedEvents logged = new LoggedEvents();
    private LiveStartLosingSubscriptionModel liveModel;
    private StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void create_instances() {
        inMemorySubscriptionModel = new InMemorySubscriptionModel();
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        time = LocalDateTime.now();
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        history = List.of(nameDefined("event1"), nameDefined("event2"), nameDefined("event3"));
        history.forEach(event -> write(event));
        writtenInTheGap = nameDefined("writtenInTheGap");
        storage = new InMemoryCheckpointStorage();
        logged.start();
        catchupLogger.addAppender(logged);
    }

    @AfterEach
    void shutdown() {
        catchupLogger.detachAppender(logged);
        letTheTakeoverReplayGo.countDown();
        if (catchup != null) {
            catchup.shutdown();
        }
        inMemorySubscriptionModel.shutdown();
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_takeover_counts_towards_the_replays_a_catch_up_makes_before_it_gives_up(boolean storing) {
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).losingEveryOpen();
        create(storing);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());

        boolean gaveUp = waitUpTo(Duration.ofSeconds(10), () -> logged.events.stream().anyMatch(StreamCatchupTakeoverLifecycleTest::givesUpAfterFourReplays));

        assertThat(gaveUp).as("the replay gave up because the live start was lost during or right after each of its 4 replays").isTrue();
        assertAll(
                () -> assertThat(liveModel.lostLiveStarts).as("the live starts the live model lost").hasSizeGreaterThanOrEqualTo(4),
                () -> assertThat(received.subList(0, 4 * history.size())).as("the history, once for each of the 4 replays")
                        .containsExactlyElementsOf(Stream.of(1, 2, 3, 4).flatMap(replay -> history.stream()).toList()),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").isEmpty(),
                () -> assertThat(liveModel.restartedFromThePresent).as("restarts from the present").isEmpty()
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_takeover_replay_whose_live_start_is_lost_at_each_open_is_held_once_the_catch_up_made_4_replays_in_total(boolean storing) {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).losingEveryOpen();
        create(storing);

        // When
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        boolean held = waitUpTo(Duration.ofSeconds(10), () -> heldReplays() == 1);
        boolean replayedAfterTheHold = waitUpTo(Duration.ofMillis(500), () -> received.size() > 4 * history.size());

        // Then
        assertThat(held).as("the takeover replay was held").isTrue();
        assertAll(
                () -> assertThat(replayedAfterTheHold).as("replayed after the hold").isFalse(),
                () -> assertThat(received).as("the history, once for each of the 4 replays")
                        .containsExactlyElementsOf(Stream.of(1, 2, 3, 4).flatMap(replay -> history.stream()).toList()),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").isEmpty(),
                () -> assertThat(liveModel.restartedFromThePresent).as("restarts from the present").isEmpty()
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_resume_of_a_held_takeover_replay_whose_live_start_is_lost_again_fails_once_more_and_holds_it_again(boolean storing) {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).losingEveryOpen();
        create(storing);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(waitUpTo(Duration.ofSeconds(10), () -> heldReplays() == 1)).as("the takeover replay was held").isTrue();

        // When
        catchup.resumeSubscription(ID);
        boolean heldAgain = waitUpTo(Duration.ofSeconds(10), () -> heldReplays() == 2);

        // Then
        assertThat(heldAgain).as("the resumed replay was held again").isTrue();
        assertAll(
                () -> assertThat(received.size()).as("events delivered, the resumed replay among them").isGreaterThan(4 * history.size()),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").isEmpty(),
                () -> assertThat(liveModel.restartedFromThePresent).as("restarts from the present").isEmpty()
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void the_handle_a_subscribe_returned_starts_once_a_resume_runs_a_held_takeover_replay_again_and_it_hands_over(boolean storing) {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).losingEveryOpen();
        create(storing);
        Subscription subscribed = catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(waitUpTo(Duration.ofSeconds(10), () -> heldReplays() == 1)).as("the takeover replay was held").isTrue();

        // When
        liveModel.keepingEveryOpen();
        catchup.resumeSubscription(ID);
        AtomicBoolean started = new AtomicBoolean();
        Throwable thrown = catchThrowable(() -> started.set(subscribed.waitUntilStarted(Duration.ofSeconds(10))));

        // Then
        assertThat(thrown).as("thrown by waiting for the subscription the subscribe returned to start").isNull();
        assertAll(
                () -> assertThat(started).as("started").isTrue(),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1),
                () -> assertThat(liveModel.restartedFromThePresent).as("restarts from the present").isEmpty()
        );
    }

    @Test
    @Timeout(60)
    void a_start_that_resumes_while_a_resume_runs_a_held_takeover_replay_again_leaves_the_subscription_paused_in_the_live_model_until_the_replay_hands_over() throws InterruptedException {
        // Given a held takeover replay that a resume runs again, and a live model that resumes the subscription where it
        // lost the history on a start that resumes
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).losingEveryOpen().startResumingWhereItWasHeldOnceThisReturns(() -> {
        });
        create(false);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(waitUpTo(Duration.ofSeconds(10), () -> heldReplays() == 1)).as("the takeover replay was held").isTrue();
        liveModel.keepingEveryOpen();
        blocksTheNextDelivery.set(true);
        catchup.resumeSubscription(ID);
        assertThat(inTheTakeoverReplay.await(10, TimeUnit.SECONDS)).as("the takeover replay runs again").isTrue();

        // When
        catchup.start(true);

        // Then
        assertAll(
                () -> assertThat(liveModel.isPaused(ID)).as("held paused by the live model").isTrue(),
                () -> assertThat(liveModel.isRunning(ID)).as("running in the live model").isFalse()
        );
        letTheTakeoverReplayGo.countDown();
        boolean handedOver = waitUpTo(Duration.ofSeconds(10), () -> !liveModel.openedAt.isEmpty() && !catchup.isCatchingUp(ID) && catchup.isRunning(ID));
        assertAll(
                () -> assertThat(handedOver).as("the replay run again resumed the subscription at the live start it read").isTrue(),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1),
                () -> assertThat(liveModel.restartedFromThePresent).as("restarts from the present").isEmpty()
        );
    }

    @Test
    @Timeout(60)
    void a_resume_after_a_takeover_replay_is_held_and_before_its_thread_fails_the_held_handle_gets_a_handle_that_starts_once_the_replay_run_again_hands_over() {
        // Given a live model that loses its live start at each open, and a resume made where the replay's thread logs the
        // hold, which comes after the hold and before that thread fails the handle of the held replay
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).losingEveryOpen();
        create(false);
        AtomicBoolean asked = new AtomicBoolean();
        AtomicReference<Subscription> resumed = new AtomicReference<>();
        AtomicReference<Throwable> resumeFailure = new AtomicReference<>();
        AppenderBase<ILoggingEvent> resumesWhereTheHoldIsLogged = new AppenderBase<>() {
            @Override
            protected void append(ILoggingEvent event) {
                if (isTheHoldOfAReplayFromTheBeginning(event) && asked.compareAndSet(false, true)) {
                    liveModel.keepingEveryOpen();
                    resumeFailure.set(catchThrowable(() -> resumed.set(catchup.resumeSubscription(ID))));
                }
            }
        };
        resumesWhereTheHoldIsLogged.start();
        catchupLogger.addAppender(resumesWhereTheHoldIsLogged);
        try {
            // When
            catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
            assertThat(waitUpTo(Duration.ofSeconds(10), () -> resumed.get() != null || resumeFailure.get() != null)).as("resumed where the hold is logged").isTrue();
            AtomicBoolean started = new AtomicBoolean();
            Throwable thrown = catchThrowable(() -> started.set(resumed.get().waitUntilStarted(Duration.ofSeconds(10))));

            // Then
            assertThat(resumeFailure.get()).as("thrown by the resume").isNull();
            assertThat(thrown).as("thrown by waiting for the subscription the resume returned to start").isNull();
            assertAll(
                    () -> assertThat(started).as("started").isTrue(),
                    () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1),
                    () -> assertThat(heldReplays()).as("replays held").isEqualTo(1)
            );
        } finally {
            catchupLogger.detachAppender(resumesWhereTheHoldIsLogged);
        }
    }

    @Test
    @Timeout(60)
    void a_lost_live_start_of_a_replay_from_the_beginning_is_taken_over_and_delivers_what_was_written_in_between_without_pausing_the_subscription() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        create(true);

        // When
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        boolean delivered = waitUpTo(Duration.ofSeconds(10), () -> received.contains(writtenInTheGap) && !catchup.isCatchingUp(ID));

        // Then
        assertThat(delivered).as("the event written in between, delivered by the takeover").isTrue();
        assertAll(
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                () -> assertThat(logged.events).as("errors logged").noneMatch(event -> event.getLevel() == ch.qos.logback.classic.Level.ERROR)
        );
    }

    @Test
    @Timeout(60)
    void a_lost_live_start_of_a_replay_from_an_origin_past_zero_pauses_the_subscription_without_a_takeover() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        CopyOnWriteArrayList<String> saved = new CopyOnWriteArrayList<>();
        storage = savesRecordedIn(saved);
        create(true);
        NameDefined writtenAfterTheLoss = nameDefined("writtenAfterTheLoss");

        // When
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(1, new StringBasedCheckpoint("live start the replay read"), 1, 3)), action());
        boolean reportedTheLoss = waitUpTo(Duration.ofSeconds(10), () -> !liveModel.lostLiveStarts.isEmpty() && logged.events.stream().anyMatch(event -> event.getLevel().isGreaterOrEqual(ch.qos.logback.classic.Level.WARN)));
        write(writtenAfterTheLoss);

        // Then
        assertThat(reportedTheLoss).as("the loss was reported").isTrue();
        String lost = liveModel.lostLiveStarts.getFirst().asString();
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(received).as("delivered after the loss").doesNotContain(writtenAfterTheLoss));
        assertAll(
                () -> assertThat(saved).as("stored for a replay").noneMatch(checkpoint -> checkpoint.startsWith("position:1;v:2;origin:1;replayTo:1")),
                () -> assertThat(logged.events).as("logged").noneMatch(event -> event.getFormattedMessage().contains("replays again from")),
                () -> assertThat(logged.events).as("logged").anyMatch(event -> event.getLevel() == ch.qos.logback.classic.Level.ERROR
                        && event.getFormattedMessage().contains("no longer has the history to resume catch-up subscription " + ID + " from " + lost + ",")
                        && event.getFormattedMessage().contains("so the subscription is paused and delivers nothing more")),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isTrue(),
                () -> assertThat(catchup.isRunning(ID)).as("running").isFalse(),
                () -> assertThat(catchThrowable(() -> catchup.resumeSubscription(ID))).as("thrown by a resume").isInstanceOf(CatchupCannotResumeException.class)
        );
    }

    @Test
    @Timeout(60)
    void a_lost_empty_live_start_of_a_replay_from_an_origin_past_zero_pauses_the_subscription_without_a_takeover() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        CopyOnWriteArrayList<String> saved = new CopyOnWriteArrayList<>();
        storage = savesRecordedIn(saved);
        create(true);
        NameDefined writtenAfterTheLoss = nameDefined("writtenAfterTheLoss");

        // When
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(1, new StringBasedCheckpoint(""), 1, 3)), action());
        boolean reportedTheLoss = waitUpTo(Duration.ofSeconds(10), () -> !liveModel.lostLiveStarts.isEmpty() && logged.events.stream().anyMatch(event -> event.getLevel().isGreaterOrEqual(ch.qos.logback.classic.Level.WARN)));
        write(writtenAfterTheLoss);

        // Then
        assertThat(reportedTheLoss).as("the loss was reported").isTrue();
        String lost = liveModel.lostLiveStarts.getFirst().asString();
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(received).as("delivered after the loss").doesNotContain(writtenAfterTheLoss));
        assertAll(
                () -> assertThat(lost).as("the live start that was lost").isEmpty(),
                () -> assertThat(saved).as("stored for a replay").noneMatch(checkpoint -> checkpoint.startsWith("position:1;v:2;origin:1;replayTo:3")),
                () -> assertThat(logged.events).as("logged").noneMatch(event -> event.getFormattedMessage().contains("replays again from")),
                () -> assertThat(logged.events).as("logged").anyMatch(event -> event.getLevel() == ch.qos.logback.classic.Level.ERROR
                        && event.getFormattedMessage().contains("no longer has the history to resume catch-up subscription " + ID + " from " + lost + ",")
                        && event.getFormattedMessage().contains("so the subscription is paused and delivers nothing more")),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isTrue(),
                () -> assertThat(catchup.isRunning(ID)).as("running").isFalse(),
                () -> assertThat(catchThrowable(() -> catchup.resumeSubscription(ID))).as("thrown by a resume").isInstanceOf(CatchupCannotResumeException.class)
        );
    }

    @Test
    @Timeout(60)
    void a_takeover_of_a_catch_up_whose_start_resolves_to_nothing_for_the_durable_model_repositions_the_live_model_and_stores_nothing() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        CopyOnWriteArrayList<String> saved = new CopyOnWriteArrayList<>();
        storage = savesRecordedIn(saved);
        DurableSubscriptionModel durable = new DurableSubscriptionModel(liveModel, storage);
        catchup = new StreamCatchupSubscriptionModel(durable, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        StartAt resolvesToNothingForTheDurableModel = StartAt.dynamic(context ->
                context.hasSubscriptionModelType(DurableSubscriptionModel.class) ? null : StartAt.checkpoint(GlobalCheckpoint.of(0)));

        // When
        Subscription started = catchup.subscribe(ID, resolvesToNothingForTheDurableModel, action());
        boolean handedOver = started.waitUntilStarted(Duration.ofSeconds(10));
        NameDefined afterTheHandover = nameDefined("afterTheHandover");
        write(afterTheHandover);
        boolean delivered = waitUpTo(Duration.ofSeconds(5), () -> received.contains(afterTheHandover));

        // Then
        assertThat(handedOver).as("handed over").isTrue();
        Checkpoint lost = liveModel.lostLiveStarts.getFirst();
        assertAll(
                () -> assertThat(liveModel.lostLiveStarts).as("the live starts the live model lost").containsExactly(lost),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").containsExactly(liveModel.readLiveStarts.getLast()),
                () -> assertThat(saved).as("stored, each a position a replay reached and none where the takeover replays from")
                        .allMatch(checkpoint -> CatchupCheckpoints.isMarked(new StringBasedCheckpoint(checkpoint)))
                        .doesNotContain(CatchupCheckpoints.format(0, 0, 0, lost)),
                () -> assertThat(received).as("the event written in between").filteredOn(writtenInTheGap::equals).hasSize(1),
                () -> assertThat(delivered).as("the event written after the handover is delivered").isTrue()
        );
    }

    // A storage written in Kotlin can throw a checked exception without declaring it
    @Test
    @Timeout(60)
    void a_takeover_whose_storage_throws_a_checked_exception_tries_again_and_delivers_what_was_written_in_between() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        IOException unreachable = new IOException("The checkpoint storage cannot be reached right now");
        AtomicBoolean threw = new AtomicBoolean();
        storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String id, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                if (Thread.currentThread().getName().startsWith("occurrent-catchup-takeover-") && threw.compareAndSet(false, true)) {
                    throw sneaky(unreachable);
                }
                return super.save(id, checkpoint, condition);
            }
        };
        create(true);

        // When
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        boolean delivered = waitUpTo(Duration.ofSeconds(10), () -> received.contains(writtenInTheGap));

        // Then
        assertThat(threw).as("the storage threw as the takeover stored where it replays from").isTrue();
        assertThat(delivered).as("the event written in between, delivered once the takeover tried again").isTrue();
    }

    @Test
    @Timeout(60)
    void a_takeover_whose_storage_throws_an_InterruptedException_tries_again_and_delivers_what_was_written_in_between() {
        // Given
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        AtomicInteger savesByTheTakeover = new AtomicInteger();
        storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String id, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                if (Thread.currentThread().getName().startsWith("occurrent-catchup-takeover-") && savesByTheTakeover.incrementAndGet() == 1) {
                    throw sneaky(new InterruptedException("The checkpoint storage was interrupted"));
                }
                return super.save(id, checkpoint, condition);
            }
        };
        create(true);

        // When
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        boolean delivered = waitUpTo(Duration.ofSeconds(10), () -> received.contains(writtenInTheGap));

        // Then
        assertThat(savesByTheTakeover.get()).as("the saves the takeover made, the first of which threw").isGreaterThan(1);
        assertThat(delivered).as("the event written in between, delivered once the takeover tried again").isTrue();
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_subscription_the_live_model_holds_paused_reads_as_running_and_not_paused_while_the_takeover_replays(boolean storing) throws InterruptedException {
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        blocksInTheTakeoverReplay = true;
        create(storing);

        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(inTheTakeoverReplay.await(10, TimeUnit.SECONDS)).as("the takeover replays").isTrue();

        assertAll(
                () -> assertThat(liveModel.isPaused(ID)).as("held paused by the live model").isTrue(),
                () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse(),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").hasValue(0)
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void the_handle_of_a_subscription_stays_pending_while_the_takeover_replays_and_starts_once_it_has_handed_over(boolean storing) throws InterruptedException {
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        blocksInTheTakeoverReplay = true;
        create(storing);

        Subscription started = catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(inTheTakeoverReplay.await(10, TimeUnit.SECONDS)).as("the takeover replays").isTrue();

        assertThat(started.waitUntilStarted(Duration.ofMillis(300))).as("started while the takeover replays").isFalse();
        letTheTakeoverReplayGo.countDown();
        assertThat(started.waitUntilStarted(Duration.ofSeconds(10))).as("started once the takeover has handed over").isTrue();
        assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1);
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_start_whose_own_resume_resumes_the_subscription_where_the_live_model_lost_the_history_gets_a_takeover_that_skips_nothing_when_the_loss_is_reported_inside_that_resume(boolean storing) throws InterruptedException {
        verifiesAStartThatResumesTheLostLiveStartWhileTheTakeoverReplaysSkipsNothing(storing, true);
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_start_whose_own_resume_resumes_the_subscription_where_the_live_model_lost_the_history_gets_a_takeover_that_skips_nothing_when_the_loss_is_reported_while_the_start_waits_for_the_open(boolean storing) throws InterruptedException {
        verifiesAStartThatResumesTheLostLiveStartWhileTheTakeoverReplaysSkipsNothing(storing, false);
    }

    // The subscription is paused while the live model opens at the live start, so the live model holds it there, and
    // an event is written after that live start. The start's own resume of what the live model holds paused resumes it
    // there, and the live model reports the loss of that live start from inside that resume or while the start, which
    // waits for the open it resumed, is still running
    private void verifiesAStartThatResumesTheLostLiveStartWhileTheTakeoverReplaysSkipsNothing(boolean storing, boolean lossReportedFirst) throws InterruptedException {
        CountDownLatch inTheFirstOpen = new CountDownLatch(1);
        CountDownLatch letTheFirstOpenGo = new CountDownLatch(1);
        CountDownLatch theFirstOpenEnded = new CountDownLatch(1);
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap))
                .neverLosingAnOpen()
                .beforeTheFirstOpen(() -> {
                    inTheFirstOpen.countDown();
                    awaitUnchecked(letTheFirstOpenGo);
                })
                .afterTheNextOpenEnds(theFirstOpenEnded::countDown);
        create(storing);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(inTheFirstOpen.await(10, TimeUnit.SECONDS)).as("the live model opens at the live start").isTrue();
        catchup.pauseSubscription(ID);
        assertThat(waitUpTo(Duration.ofSeconds(10), () -> liveModel.isPaused(ID))).as("whether the pause took the place of the open in the live model").isTrue();
        letTheFirstOpenGo.countDown();
        assertThat(theFirstOpenEnded.await(10, TimeUnit.SECONDS)).as("the open the pause took the place of has ended").isTrue();
        write(writtenInTheGap);
        liveModel.nextResumeResumingWhereItWasHeldAsAStartDoes(lossReportedFirst);

        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> catchup.start(true));

        boolean resumedByTheStart = waitUpTo(Duration.ofSeconds(10), () -> !liveModel.resumedAsAStartAt.isEmpty());
        assertThat(resumedByTheStart).as("whether the start's resume of what the live model holds paused resumed it at a live start").isTrue();
        if (!lossReportedFirst) {
            assertThat(liveModel.lostLiveStarts).as("the live starts the live model lost before the loss was reported").isEmpty();
            liveModel.losesWhatAStartResumedAt(liveModel.resumedAsAStartAt.getFirst());
        }
        assertThat(start).as("the start that waits for the open it resumed returns once the loss was reported").succeedsWithin(Duration.ofSeconds(10));
        boolean handedOver = waitUpTo(Duration.ofSeconds(10), () -> !liveModel.openedAt.isEmpty() && !catchup.isCatchingUp(ID) && catchup.isRunning(ID));
        NameDefined afterTheHandover = nameDefined("afterTheHandover");
        write(afterTheHandover);
        boolean delivered = waitUpTo(Duration.ofSeconds(5), () -> received.contains(afterTheHandover));

        assertAll(
                () -> assertThat(liveModel.restartedFromThePresent).as("restarts from the present").isEmpty(),
                () -> assertThat(liveModel.lostLiveStarts).as("the live starts the live model lost").containsExactlyElementsOf(liveModel.resumedAsAStartAt),
                () -> assertThat(handedOver).as("the takeover resumed the subscription at the live start it read again").isTrue(),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse(),
                () -> assertThat(delivered).as("the event written after the handover is delivered").isTrue(),
                () -> assertThat(received).as("the event written in between").filteredOn(writtenInTheGap::equals).hasSize(1),
                () -> assertThat(received).as("the event written after the handover").filteredOn(afterTheHandover::equals).hasSize(1)
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_pause_while_the_takeover_replays_leaves_the_subscription_paused_until_it_is_resumed(boolean storing) throws InterruptedException {
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        blocksInTheTakeoverReplay = true;
        create(storing);
        Subscription started = catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(inTheTakeoverReplay.await(10, TimeUnit.SECONDS)).as("the takeover replays").isTrue();

        catchup.pauseSubscription(ID);
        letTheTakeoverReplayGo.countDown();

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(catchup.isCatchingUp(ID)).as("catching up").isFalse());
        assertAll(
                () -> assertThat(catchup.isPaused(ID)).as("paused").isTrue(),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").hasValue(0),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").isEmpty()
        );
        NameDefined writtenWhilePaused = nameDefined("writtenWhilePaused");
        write(writtenWhilePaused);
        assertThat(received).as("received while paused").doesNotContain(writtenWhilePaused);

        Subscription resumed = catchup.resumeSubscription(ID);

        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("started once resumed").isTrue();
        assertAll(
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1),
                () -> assertThat(received).as("the event written in between").contains(writtenInTheGap)
        );
        if (!storing) {
            assertThat(received).as("the event written while paused, which the replay that ran again delivers").filteredOn(writtenWhilePaused::equals).hasSize(1);
        }
        assertThat(started.waitUntilStarted(Duration.ofSeconds(10))).as("the first handle started").isTrue();
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_cancel_while_the_takeover_replays_ends_it_and_the_live_model_is_never_resumed(boolean storing) throws InterruptedException {
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        blocksInTheTakeoverReplay = true;
        create(storing);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(inTheTakeoverReplay.await(10, TimeUnit.SECONDS)).as("the takeover replays").isTrue();

        Thread canceller = onItsOwnThread(() -> catchup.cancelSubscription(ID));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(catchup.isCatchingUp(ID)).as("catching up once the cancel has ended the replay").isFalse());
        letTheTakeoverReplayGo.countDown();
        canceller.join(Duration.ofSeconds(10));

        assertThat(canceller.isAlive()).as("the cancel is still waiting").isFalse();
        NameDefined afterCancel = nameDefined("afterCancel");
        write(afterCancel);
        assertAll(
                () -> assertThat(failedOnTheirOwnThreads).as("failures").isEmpty(),
                () -> assertThat(received).as("received after the cancel").doesNotContain(writtenInTheGap, afterCancel),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").hasValue(0),
                () -> assertThat(catchup.isRunning(ID)).as("running").isFalse(),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse()
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void the_handle_of_a_subscription_cancelled_while_the_takeover_replays_stops_waiting_for_it_to_start(boolean storing) throws InterruptedException {
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap));
        blocksInTheTakeoverReplay = true;
        create(storing);
        Subscription handle = catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(inTheTakeoverReplay.await(10, TimeUnit.SECONDS)).as("the takeover replays").isTrue();

        Thread canceller = onItsOwnThread(() -> catchup.cancelSubscription(ID));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(catchup.isCatchingUp(ID)).as("catching up once the cancel has ended the replay").isFalse());
        letTheTakeoverReplayGo.countDown();
        canceller.join(Duration.ofSeconds(10));

        long before = System.nanoTime();
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(6));
        Duration waited = Duration.ofNanos(System.nanoTime() - before);
        assertAll(
                () -> assertThat(failedOnTheirOwnThreads).as("failures").isEmpty(),
                () -> assertThat(started).as("started").isFalse(),
                () -> assertThat(waited).as("how long the handle waited for a subscription that was cancelled").isLessThan(Duration.ofSeconds(2))
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_pause_that_gets_the_subscription_before_the_takeover_does_leaves_it_paused_until_it_is_resumed(boolean storing) throws InterruptedException {
        TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription theTakeover = new TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription(storing, () -> catchup.pauseSubscription(ID));

        theTakeover.isAskedForWhileACallIsQueued();

        assertAll(
                () -> assertThat(catchup.isRunning(ID)).as("running while the takeover starts").isTrue(),
                () -> assertThat(catchup.isPaused(ID)).as("paused while the takeover starts").isFalse()
        );
        theTakeover.letTheCallsGo();
        boolean decided = waitUpTo(Duration.ofSeconds(10), () -> logged.events.stream().anyMatch(StreamCatchupTakeoverLifecycleTest::decidesTheTakeover));
        assertThat(decided).as("the takeover found the pause or started its replay").isTrue();
        assertAll(
                () -> assertThat(failedOnTheirOwnThreads).as("failures").isEmpty(),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isTrue(),
                () -> assertThat(signals).as("the catch-up starts and has read its history once, since no replay runs for a paused subscription").containsExactly("catchupStarted", "historyRead"),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").hasValue(0),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").isEmpty()
        );
        NameDefined writtenWhilePaused = nameDefined("writtenWhilePaused");
        write(writtenWhilePaused);
        assertThat(received).as("received while paused").doesNotContain(writtenWhilePaused);

        Subscription resumed = catchup.resumeSubscription(ID);

        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("started once resumed").isTrue();
        assertAll(
                () -> assertThat(received).as("the event written in between").contains(writtenInTheGap),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse(),
                () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1)
        );
        if (!storing) {
            assertThat(received).as("the event written while paused, which the replay that ran again delivers").filteredOn(writtenWhilePaused::equals).hasSize(1);
        }
    }

    @Test
    @Timeout(60)
    void a_loss_the_live_model_reports_again_for_a_subscription_it_holds_paused_after_a_takeover_that_a_pause_beat_logs_that_a_cancel_deletes_the_checkpoint_and_how_to_delete_it_when_several_instances_run_it() throws InterruptedException {
        // Given a takeover that a pause got to first, so no replay runs and the live model holds the subscription paused
        TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription theTakeover = new TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription(true, () -> catchup.pauseSubscription(ID));
        theTakeover.isAskedForWhileACallIsQueued();
        theTakeover.letTheCallsGo();
        assertThat(waitUpTo(Duration.ofSeconds(10), () -> logged.events.stream().anyMatch(StreamCatchupTakeoverLifecycleTest::decidesTheTakeover))).as("the takeover found the pause").isTrue();
        assertThat(catchup.isPaused(ID)).as("paused").isTrue();

        // When the live model reports the loss of the same live start again
        liveModel.losesTheHistoryOfWhatItHoldsPaused(ID);

        // Then
        assertThat(logged.events).filteredOn(event -> event.getFormattedMessage().contains("again after the catch-up took it over")).singleElement().satisfies(event ->
                assertThat(event.getFormattedMessage())
                        .contains("No replay of the catch-up resumes it now. The subscription model holds the subscription paused until it is resumed.")
                        .contains("If the subscription model loses that position again, cancel the subscription, which deletes any checkpoint stored for it, and subscribe it again.")
                        .doesNotContain("which deletes the checkpoint stored for it")
                        .doesNotContain("cancel the subscription and subscribe it again.")
                        .endsWith(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                        .doesNotContain(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT));
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_cancel_that_gets_the_subscription_before_the_takeover_does_drops_the_takeover(boolean storing) throws InterruptedException {
        TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription theTakeover = new TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription(storing, () -> catchup.cancelSubscription(ID));

        theTakeover.isAskedForWhileACallIsQueued();
        theTakeover.letTheCallsGo();

        boolean takenOverAnyway = waitUpTo(Duration.ofMillis(1500), () -> signals.size() > 2 || liveModel.resumeCalls.get() > 0);
        assertThat(takenOverAnyway).as("a replay ran or the live model was resumed for a cancelled subscription").isFalse();
        assertAll(
                () -> assertThat(failedOnTheirOwnThreads).as("failures").isEmpty(),
                () -> assertThat(signals).as("the catch-up starts and has read its history once, since no replay runs for a cancelled subscription").containsExactly("catchupStarted", "historyRead"),
                () -> assertThat(received).as("received").doesNotContain(writtenInTheGap).hasSize(history.size()),
                () -> assertThat(catchup.isRunning(ID)).as("running").isFalse(),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse()
        );
    }

    @ParameterizedTest(name = "storing={0}")
    @ValueSource(booleans = {true, false})
    @Timeout(60)
    void a_resume_after_the_live_model_paused_the_subscription_for_the_takeover_and_before_the_takeover_starts_replays_instead_of_resuming_the_live_model_where_it_lost_the_history(boolean storing) throws InterruptedException {
        CountDownLatch pausedForTheTakeover = new CountDownLatch(1);
        CountDownLatch letTheTakeoverStart = new CountDownLatch(1);
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap))
                .betweenTheFirstTakeOverPauseAndWhatFollows(() -> {
                    pausedForTheTakeover.countDown();
                    awaitUnchecked(letTheTakeoverStart);
                })
                // Opens again where it lost the history once the takeover has started its replay, by when the catch-up no longer records that live start
                .resumingWhereItWasHeldOnceThisReturns(() -> waitUpTo(Duration.ofSeconds(5), () -> signals.size() > 2));
        create(storing);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(pausedForTheTakeover.await(10, TimeUnit.SECONDS)).as("the live model paused the subscription for the takeover").isTrue();

        Subscription resumed = catchup.resumeSubscription(ID);
        letTheTakeoverStart.countDown();

        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("started once resumed").isTrue();
        waitUpTo(Duration.ofSeconds(10), () -> signals.size() >= 4 && !liveModel.openedAt.isEmpty() || !liveModel.restartedFromThePresent.isEmpty());
        assertAll(
                () -> assertThat(liveModel.restartedFromThePresent).as("restarts from the present").isEmpty(),
                () -> assertThat(liveModel.lostLiveStarts).as("the live starts the live model lost").hasSize(1),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").hasSize(1),
                () -> assertThat(received).as("the event written in between").filteredOn(writtenInTheGap::equals).hasSize(1),
                () -> assertThat(signals).as("the catch-up starts and has read its history once more for the takeover")
                        .containsExactly("catchupStarted", "historyRead", "catchupStarted", "historyRead"),
                () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse(),
                () -> assertThat(failedOnTheirOwnThreads).as("failures").isEmpty()
        );
    }

    @Test
    @Timeout(60)
    void a_resume_that_started_the_takeover_outside_the_lock_returns_its_replay_and_does_not_read_again_once_the_replay_has_gone_live() throws InterruptedException {
        // Given a live model that lost the history and holds the subscription paused for the takeover, and a checkpoint storage
        // that makes a second read of the subscription by the resuming thread wait until the live model runs the subscription again
        CountDownLatch pausedForTheTakeover = new CountDownLatch(1);
        CountDownLatch letTheTakeoverStart = new CountDownLatch(1);
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap))
                .betweenTheFirstTakeOverPauseAndWhatFollows(() -> {
                    pausedForTheTakeover.countDown();
                    awaitUnchecked(letTheTakeoverStart);
                })
                .resumingWhereItWasHeldOnceThisReturns(() -> waitUpTo(Duration.ofSeconds(5), () -> signals.size() > 2));
        AtomicInteger readsOnTheResumingThread = new AtomicInteger();
        AtomicReference<Thread> resumingThread = new AtomicReference<>();
        storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint read(String subscriptionId) {
                if (ID.equals(subscriptionId) && Thread.currentThread() == resumingThread.get() && readsOnTheResumingThread.incrementAndGet() >= 2) {
                    waitUpTo(Duration.ofSeconds(10), () -> liveModel.isRunning(ID) && !liveModel.openedAt.isEmpty());
                }
                return super.read(subscriptionId);
            }
        };
        create(true);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(pausedForTheTakeover.await(10, TimeUnit.SECONDS)).as("the live model paused the subscription for the takeover").isTrue();

        // When
        resumingThread.set(Thread.currentThread());
        AtomicReference<Subscription> resumed = new AtomicReference<>();
        Throwable thrown = catchThrowable(() -> resumed.set(catchup.resumeSubscription(ID)));
        letTheTakeoverStart.countDown();

        // Then
        assertThat(thrown).as("what the resume threw, since the takeover it started has resumed the subscription in the live model by its second read").isNull();
        assertThat(resumed.get().waitUntilStarted(Duration.ofSeconds(10))).as("started once resumed").isTrue();
        NameDefined writtenWhileLive = nameDefined("writtenWhileLive");
        write(writtenWhileLive);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(received).as("the event written once live").contains(writtenWhileLive));
        assertAll(
                () -> assertThat(received).as("the history and the event written in between").containsAll(history).contains(writtenInTheGap),
                () -> assertThat(received).as("the event written once live").filteredOn(writtenWhileLive::equals).hasSize(1),
                () -> assertThat(liveModel.lostLiveStarts).as("the live starts the live model lost").hasSize(1),
                () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse(),
                () -> assertThat(failedOnTheirOwnThreads).as("failures").isEmpty()
        );
    }

    @Test
    @Timeout(60)
    void a_takeover_a_resume_finds_the_live_model_paused_for_does_not_store_its_position_under_the_model_lock_when_the_pause_lands_between_two_asks() throws InterruptedException {
        // Given a live model that lost the history and holds the subscription paused, which it first reports as not paused to the
        // thread that resumes, as when the pause lands only after that ask, and a checkpoint storage whose first save of the
        // subscription waits for the resume of another subscription, a call that waits for the model lock
        String other = "other";
        CountDownLatch pausedForTheTakeover = new CountDownLatch(1);
        CountDownLatch letTheTakeoverStart = new CountDownLatch(1);
        AtomicReference<Thread> resumingThread = new AtomicReference<>();
        AtomicInteger asksOnTheResumingThread = new AtomicInteger();
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap))
                .betweenTheFirstTakeOverPauseAndWhatFollows(() -> {
                    pausedForTheTakeover.countDown();
                    awaitUnchecked(letTheTakeoverStart);
                })
                .resumingWhereItWasHeldOnceThisReturns(() -> waitUpTo(Duration.ofSeconds(5), () -> signals.size() > 2))
                .answeringIsPausedWith(subscriptionId -> ID.equals(subscriptionId) && Thread.currentThread() == resumingThread.get() && asksOnTheResumingThread.incrementAndGet() == 1 ? Boolean.FALSE : null);
        AtomicBoolean armed = new AtomicBoolean();
        AtomicBoolean firstSave = new AtomicBoolean(true);
        CountDownLatch saving = new CountDownLatch(1);
        CountDownLatch otherResumed = new CountDownLatch(1);
        AtomicBoolean waitedForTheOtherResumeInVain = new AtomicBoolean();
        storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                if (armed.get() && ID.equals(subscriptionId) && firstSave.compareAndSet(true, false)) {
                    saving.countDown();
                    if (!awaitedWithin(otherResumed, Duration.ofSeconds(5))) {
                        waitedForTheOtherResumeInVain.set(true);
                    }
                }
                return super.save(subscriptionId, checkpoint, condition);
            }
        };
        create(true);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(pausedForTheTakeover.await(10, TimeUnit.SECONDS)).as("the live model paused the subscription for the takeover").isTrue();
        assertThat(catchup.subscribe(other, StartAt.now(), event -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).as("the other subscription started").isTrue();
        catchup.pauseSubscription(other);
        armed.set(true);

        // When the subscription is resumed, and the other one while its takeover stores the position
        Thread resuming = new Thread(() -> {
            try {
                resumingThread.set(Thread.currentThread());
                catchup.resumeSubscription(ID);
            } catch (Throwable e) {
                failedOnTheirOwnThreads.add(e);
            }
        }, "resuming-the-subscription");
        resuming.setDaemon(true);
        resuming.start();
        boolean storingOnTheResumingThread = waitUpTo(Duration.ofSeconds(10), () -> saving.getCount() == 0 || !resuming.isAlive());
        letTheTakeoverStart.countDown();
        boolean storing = storingOnTheResumingThread && saving.await(10, TimeUnit.SECONDS);
        Thread resumingTheOther = new Thread(() -> {
            try {
                catchup.resumeSubscription(other);
            } catch (Throwable e) {
                failedOnTheirOwnThreads.add(e);
            } finally {
                otherResumed.countDown();
            }
        }, "resuming-the-other-subscription");
        resumingTheOther.setDaemon(true);
        if (storing) {
            resumingTheOther.start();
        }
        resumingTheOther.join(Duration.ofSeconds(15));
        resuming.join(Duration.ofSeconds(15));

        // Then
        assertAll(
                () -> assertThat(storing).as("the takeover stored the position it replays from").isTrue(),
                () -> assertThat(waitedForTheOtherResumeInVain).as("whether the takeover's save waited the whole bound for the resume of another subscription, as it does when the save runs under the model lock that resume waits for").isFalse(),
                () -> assertThat(resuming.isAlive() || resumingTheOther.isAlive()).as("a resume is still waiting").isFalse()
        );
    }

    /**
     * Gets the live model to lose the live start while a pause that holds the subscription for as long as the test
     * wants is under way, and another call for the subscription waits for it. The takeover is asked for in between,
     * and waits for the subscription behind the call that waits.
     */
    private final class TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription {
        private final CountDownLatch openGate = new CountDownLatch(1);
        private final CountDownLatch holding = new CountDownLatch(1);
        private final CountDownLatch holdGate = new CountDownLatch(1);
        private final Runnable queuedCall;
        private Thread holder;
        private Thread queued;

        private TheTakeoverIsAskedForWhileAnotherCallHoldsTheSubscription(boolean storing, Runnable queuedCall) {
            this.queuedCall = queuedCall;
            liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> write(writtenInTheGap))
                    .beforeTheFirstOpen(() -> awaitUnchecked(openGate))
                    .beforeTheFirstPause(() -> {
                        holding.countDown();
                        awaitUnchecked(holdGate);
                    });
            create(storing);
        }

        void isAskedForWhileACallIsQueued() throws InterruptedException {
            catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(signals).as("signals").contains("historyRead");
                assertThat(catchup.isCatchingUp(ID)).as("catching up").isFalse();
            });
            holder = onItsOwnThread(() -> catchup.pauseSubscription(ID));
            assertThat(holding.await(10, TimeUnit.SECONDS)).as("a pause holds the subscription").isTrue();
            queued = onItsOwnThread(queuedCall);
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(queued.getState()).as("the queued call").isIn(Thread.State.WAITING, Thread.State.TIMED_WAITING));
            openGate.countDown();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(liveModel.takeOversAsked).as("takeovers asked for").hasValue(1));
        }

        void letTheCallsGo() throws InterruptedException {
            holdGate.countDown();
            holder.join(Duration.ofSeconds(10));
            queued.join(Duration.ofSeconds(10));
            assertThat(holder.isAlive() || queued.isAlive()).as("a call is still waiting").isFalse();
        }
    }

    @Test
    @Timeout(60)
    void a_resume_at_a_checkpoint_of_a_held_takeover_replay_stores_that_checkpoint_over_the_catch_up_position_the_replay_stored() {
        // Given
        heldTakeoverReplayWithACatchupPositionStored();
        Checkpoint resumedAt = new StringBasedCheckpoint("a checkpoint the live model has the history back to");

        // When
        Subscription resumed = catchup.resumeSubscription(ID, StartAt.checkpoint(resumedAt));

        // Then
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("the resumed subscription started").isTrue();
        assertAll(
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(resumedAt),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").containsExactly(resumedAt)
        );
    }

    @Test
    @Timeout(60)
    void a_pause_and_resume_after_a_resume_at_a_checkpoint_of_a_held_takeover_replay_resumes_the_live_model_and_replays_nothing_again() {
        // Given
        heldTakeoverReplayWithACatchupPositionStored();
        Checkpoint resumedAt = new StringBasedCheckpoint("a checkpoint the live model has the history back to");
        assertThat(catchup.resumeSubscription(ID, StartAt.checkpoint(resumedAt)).waitUntilStarted(Duration.ofSeconds(10))).as("the resume at a checkpoint started").isTrue();
        catchup.pauseSubscription(ID);
        List<DomainEvent> deliveredBefore = List.copyOf(received);

        // When
        AtomicBoolean started = new AtomicBoolean();
        Throwable thrown = catchThrowable(() -> started.set(catchup.resumeSubscription(ID).waitUntilStarted(Duration.ofSeconds(10))));
        write(writtenInTheGap);

        // Then
        assertThat(thrown).as("thrown by the resume").isNull();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(received).as("events delivered").contains(writtenInTheGap));
        assertAll(
                () -> assertThat(started).as("started").isTrue(),
                () -> assertThat(received.subList(deliveredBefore.size(), received.size())).as("events delivered since the resume, only the later event").containsExactly(writtenInTheGap),
                () -> assertThat(liveModel.resumedInTheDelegate).as("subscriptions the live model resumed where it paused them").containsExactly(ID),
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(resumedAt)
        );
    }

    @Test
    @Timeout(60)
    void a_resume_at_now_of_a_held_takeover_replay_stores_the_present_position_and_resumes_the_live_model_at_it() {
        // Given
        Checkpoint storedBefore = heldTakeoverReplayWithACatchupPositionStored();

        // When
        Subscription resumed = catchup.resumeSubscription(ID, StartAt.now());

        // Then
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("the resumed subscription started").isTrue();
        Checkpoint stored = storage.read(ID);
        assertThat(stored).as("stored position").isNotNull().isNotEqualTo(storedBefore);
        assertAll(
                () -> assertThat(GlobalCheckpoint.isGlobalCheckpoint(stored)).as("stored position is a catch-up position").isFalse(),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened, the present position stored").containsExactly(stored)
        );
    }

    @Test
    @Timeout(60)
    void a_resume_at_a_checkpoint_of_a_held_takeover_replay_that_the_live_model_throws_from_puts_the_catch_up_position_back_and_throws_what_the_live_model_threw() {
        // Given
        Checkpoint storedBefore = heldTakeoverReplayWithACatchupPositionStored();
        IllegalStateException liveModelDown = new IllegalStateException("live model down");
        liveModel.beforeTheNextResumeAt(() -> {
            throw liveModelDown;
        });

        // When
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(new StringBasedCheckpoint("a checkpoint the live model has the history back to"))));

        // Then
        assertThat(thrown).as("thrown by the resume").isSameAs(liveModelDown);
        assertAll(
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(storedBefore),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isTrue(),
                () -> assertThat(liveModel.openedAt).as("the live starts the live model opened").isEmpty()
        );
    }

    @Test
    @Timeout(60)
    void is_not_held_paused_for_the_refusal_it_reported_once_the_held_replay_is_resumed_and_the_subscription_is_paused_while_that_replay_fails() {
        // Given
        CatchupCannotResumeException reported = heldTakeoverReplayWhoseRefusalWasReported();
        failsEveryDelivery = true;
        catchup.resumeSubscription(ID);

        // When
        catchup.pauseSubscription(ID);

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(catchup.hasParkedReplay(ID)).as("replay held for the pause").isTrue());
        assertThat(catchup.isHeldPausedFor(ID, reported)).as("held paused for the refusal reported before the resume").isFalse();
    }

    @Test
    @Timeout(60)
    void is_not_held_paused_for_the_refusal_it_reported_once_the_held_replay_is_run_again_by_start_and_the_subscription_is_paused_while_that_replay_fails() {
        // Given
        CatchupCannotResumeException reported = heldTakeoverReplayWhoseRefusalWasReported();
        failsEveryDelivery = true;
        catchup.start(true);

        // When
        catchup.pauseSubscription(ID);

        // Then
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(catchup.hasParkedReplay(ID)).as("replay held for the pause").isTrue());
        assertThat(catchup.isHeldPausedFor(ID, reported)).as("held paused for the refusal reported before the start").isFalse();
    }

    private CatchupCannotResumeException heldTakeoverReplayWhoseRefusalWasReported() {
        heldTakeoverReplayWithACatchupPositionStored();
        CatchupCannotResumeException reported = heldPausedReports.get(0);
        assertThat(catchup.isHeldPausedFor(ID, reported)).as("held paused for the refusal reported").isTrue();
        return reported;
    }

    // A takeover replay from the beginning whose live start the live model loses at each open, held once the catch-up
    // made 4 replays, with the catch-up position it stored, and the hold reported. The live model keeps every open after this returns
    private Checkpoint heldTakeoverReplayWithACatchupPositionStored() {
        liveModel = new LiveStartLosingSubscriptionModel(inMemorySubscriptionModel, true, false, () -> {
        }).losingEveryOpen();
        create(true);
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        assertThat(waitUpTo(Duration.ofSeconds(10), () -> heldReplays() == 1)).as("the takeover replay was held").isTrue();
        Checkpoint stored = storage.read(ID);
        assertThat(stored).as("position the takeover replay stored").isNotNull().matches(GlobalCheckpoint::isGlobalCheckpoint, "a catch-up position");
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(heldPausedReports).as("refusals the held replay reported").hasSize(1));
        liveModel.keepingEveryOpen();
        return stored;
    }

    private void create(boolean storing) {
        CatchupSubscriptionModelConfig config = storing
                ? new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1))
                : new CatchupSubscriptionModelConfig(100);
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, config);
        catchup.addStartRefusalListener(new StartRefusalListener() {
            @Override
            public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
            }

            @Override
            public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
                heldPausedReports.add(refusal);
            }

            @Override
            public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
            }

            @Override
            public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
            }
        });
        catchup.listenForCatchup(ID, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                signals.add("catchupStarted");
            }

            @Override
            public void historyRead(Object episode) {
                signals.add("historyRead");
            }
        });
    }

    private Consumer<CloudEvent> action() {
        return cloudEvent -> {
            if (failsEveryDelivery) {
                throw new IllegalStateException("the action fails");
            }
            received.add(cloudEventConverter.toDomainEvent(cloudEvent));
            if ((blocksInTheTakeoverReplay && deliveries.incrementAndGet() == history.size() + 1) || blocksTheNextDelivery.compareAndSet(true, false)) {
                inTheTakeoverReplay.countDown();
                awaitUnchecked(letTheTakeoverReplayGo);
            }
        };
    }

    private Thread onItsOwnThread(Runnable call) {
        Thread thread = new Thread(() -> {
            try {
                call.run();
            } catch (Throwable e) {
                failedOnTheirOwnThreads.add(e);
            }
        });
        thread.start();
        return thread;
    }

    private static final class LoggedEvents extends AppenderBase<ILoggingEvent> {
        private final List<ILoggingEvent> events = new CopyOnWriteArrayList<>();

        @Override
        protected void append(ILoggingEvent event) {
            events.add(event);
        }
    }

    private static boolean decidesTheTakeover(ILoggingEvent logged) {
        return logged.getFormattedMessage().contains("lost the history from the live start that catch-up subscription");
    }

    private static boolean givesUpAfterFourReplays(ILoggingEvent logged) {
        IThrowableProxy failure = logged.getThrowableProxy();
        return failure != null && failure.getMessage() != null
                && failure.getMessage().contains("lost the live start during or right after each of its 4 replays");
    }

    // The replays held because the catch-up cannot resume, each logged once
    private long heldReplays() {
        return logged.events.stream().filter(StreamCatchupTakeoverLifecycleTest::isTheHoldOfAReplayFromTheBeginning).count();
    }

    private static boolean isTheHoldOfAReplayFromTheBeginning(ILoggingEvent logged) {
        return logged.getFormattedMessage().contains("failed, so the subscription is held paused, and resuming it or start(true) on this model replays again from the beginning")
                && logged.getThrowableProxy() instanceof ThrowableProxy proxy && proxy.getThrowable() instanceof CatchupCannotResumeException;
    }

    private static InMemoryCheckpointStorage savesRecordedIn(List<String> saved) {
        return new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String id, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                saved.add(checkpoint.asString());
                return super.save(id, checkpoint, condition);
            }
        };
    }

    private static boolean waitUpTo(Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            try {
                TimeUnit.MILLISECONDS.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> RuntimeException sneaky(Throwable t) throws E {
        throw (E) t;
    }

    private static void awaitUnchecked(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean awaitedWithin(CountDownLatch latch, Duration timeout) {
        try {
            return latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private NameDefined nameDefined(String name) {
        return new NameDefined(UUID.randomUUID().toString(), time, "name", name);
    }

    private void write(DomainEvent event) {
        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(List.of(event));
        eventStore.write(event.eventId(), cloudEvents);
    }
}
