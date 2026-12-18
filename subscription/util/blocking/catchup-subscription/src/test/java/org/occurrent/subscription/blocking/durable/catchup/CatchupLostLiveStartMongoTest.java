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
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import io.cloudevents.CloudEvent;
import org.assertj.core.api.ListAssert;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModelConfig;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoSubscriptionModelConfig;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.awaitility.core.ConditionTimeoutException;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * The oplog can lose the live start a catch-up hands over while the change stream opens, which MongoDB answers with
 * error 286. A failpoint does so once, right after the catch-up's final check, and an event is written at that moment.
 * The event must be delivered, whether the model restarts lost subscriptions from the present or gives them up.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupLostLiveStartMongoTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String SUBSCRIPTION_APP = "catchup-lost-live-start-subscription";
    private static final String SUBSCRIPTION_ID = "subscription";
    private static final int HISTORY_LOST = 286;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    enum Driver {SPRING, NATIVE}

    enum Replay {POSITION, TIME, DCB}

    static Stream<Arguments> everyCombination() {
        return Stream.of(Replay.values()).flatMap(replay -> Stream.of(true, false).flatMap(restart ->
                Stream.of(Arguments.of(Driver.SPRING, replay, restart, true),
                        Arguments.of(Driver.SPRING, replay, restart, false),
                        Arguments.of(Driver.NATIVE, replay, restart, false))));
    }

    private MongoClient client;
    private MongoClient subscriptionClient;
    private SubscriptionModel liveModel;
    private ExecutorService nativeExecutor;
    private CatchupSubscriptionModel catchup;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private final AtomicInteger historyLostReplies = new AtomicInteger();

    @AfterEach
    void shutdown() {
        if (client != null) {
            client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
        }
        if (catchup != null) {
            catchup.shutdown();
        }
        if (liveModel instanceof SpringMongoSubscriptionModel spring) {
            spring.shutdown();
        } else if (liveModel instanceof NativeMongoSubscriptionModel nativeModel) {
            nativeModel.shutdown();
        }
        if (nativeExecutor != null) {
            nativeExecutor.shutdownNow();
        }
        if (subscriptionClient != null) {
            subscriptionClient.close();
        }
        if (client != null) {
            client.close();
        }
    }

    @ParameterizedTest(name = "{0}, {1} replay, restartOnHistoryLost={2}, storing={3}")
    @MethodSource("everyCombination")
    void a_live_start_the_oplog_loses_as_the_change_stream_opens_replays_again_and_delivers_what_was_written_in_between(Driver driver, Replay replay, boolean restartOnHistoryLost, boolean storing) {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        SpringMongoEventStore eventStore = eventStoreAndLiveModel(connectionString, driver, replay, restartOnHistoryLost);
        MongoTemplate template = new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
        List<DomainEvent> history = List.of(nameDefined("event1"), nameDefined("event2"));
        history.forEach(event -> write(eventStore, replay, event));
        NameDefined writtenInTheGap = nameDefined("writtenInTheGap");
        CheckpointAwareSubscriptionModel mongoModel = (CheckpointAwareSubscriptionModel) liveModel;
        ArmsTheFailpointAfterTheFinalCheck armed = new ArmsTheFailpointAfterTheFinalCheck(mongoModel, () -> {
            client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("aggregate")).append("errorCode", HISTORY_LOST).append("appName", SUBSCRIPTION_APP)));
            write(eventStore, replay, writtenInTheGap);
        });
        SpringMongoCheckpointStorage storage = new SpringMongoCheckpointStorage(template, "storage");
        CatchupSubscriptionModelConfig config = storing
                ? new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1))
                : new CatchupSubscriptionModelConfig(100);
        catchup = switch (replay) {
            case POSITION, TIME -> new CatchupSubscriptionModel(armed, eventStore, config);
            case DCB -> new CatchupSubscriptionModel(armed, eventStore, DcbCriteria.tags(Tag.parse("name:1")), config);
        };
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> catchupStarts = new CopyOnWriteArrayList<>();
        catchup.listenForCatchup(SUBSCRIPTION_ID, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                catchupStarts.add("catchupStarted");
            }

            @Override
            public void historyRead(Object episode) {
            }
        });

        Subscription started = catchup.subscribe(SUBSCRIPTION_ID, replay == Replay.TIME ? StartAtTime.beginningOfTime() : StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received));

        assertThat(started.waitUntilStarted(Duration.ofSeconds(20))).as("started").isTrue();
        assertThat(historyLostReplies).as("the replies that said the oplog lost the history").hasValue(1);
        NameDefined afterHandOver = nameDefined("afterHandOver");
        write(eventStore, replay, afterHandOver);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).as("received after the hand over").contains(afterHandOver));
        assertAll(
                () -> {
                    ListAssert<DomainEvent> gapEvent = assertThat(received).as("the event written between the final check and the open of the change stream" + (replay == Replay.TIME
                            ? ", which can arrive twice since a time based live start rounds down to the second" : "")).filteredOn(writtenInTheGap::equals);
                    if (replay == Replay.TIME) {
                        gapEvent.hasSizeGreaterThanOrEqualTo(1);
                    } else {
                        gapEvent.hasSize(1);
                    }
                },
                () -> assertThat(received).as("the history").containsAll(history),
                () -> assertThat(received).as("the event written after the hand over").filteredOn(afterHandOver::equals).hasSize(1),
                () -> assertThat(catchupStarts).as("the catch-up started once for each replay").hasSize(2),
                () -> assertThat(catchup.isRunning(SUBSCRIPTION_ID)).as("running").isTrue(),
                () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("paused").isFalse()
        );
        if (storing) {
            Checkpoint lostLiveStart = armed.probes.getFirst();
            Checkpoint liveStartHandedOver = armed.probes.getLast();
            assertAll(
                    () -> assertThat(liveStartHandedOver.asString()).as("the live start probed last differs from the one that was lost").isNotEqualTo(lostLiveStart.asString()),
                    () -> assertThat(storage.read(SUBSCRIPTION_ID)).as("the position stored").isNotNull().extracting(Checkpoint::asString).isEqualTo(liveStartHandedOver.asString())
            );
        }
    }

    enum Start {WRAPPED_MODEL, CATCHUP_MODEL}

    static Stream<Arguments> everyStartCombination() {
        return Stream.of(Driver.values()).flatMap(driver -> Stream.of(Replay.values()).flatMap(replay -> Stream.of(true, false).flatMap(restart ->
                Stream.of(Start.values()).map(start -> Arguments.of(driver, replay, restart, start)))));
    }

    // The takeover's final check arms the failpoint again and writes an event after the new live start. A start(true)
    // comes just before the takeover resumes the subscription at that live start, and resumes it where the live start
    // was lost, which the failpoint then fails once more. Every event written meanwhile arrives at least once, since a
    // subscription resumed where the history was lost can deliver what the takeover's replay delivers too.
    @ParameterizedTest(name = "{0}, {1} replay, restartOnHistoryLost={2}, start(true) of the {3}")
    @MethodSource("everyStartCombination")
    void a_start_that_resumes_a_lost_live_start_just_before_the_takeover_resumes_the_subscription_skips_nothing(Driver driver, Replay replay, boolean restartOnHistoryLost, Start start) throws Exception {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        SpringMongoEventStore eventStore = eventStoreAndLiveModel(connectionString, driver, replay, restartOnHistoryLost);
        List<DomainEvent> history = List.of(nameDefined("event1"), nameDefined("event2"));
        history.forEach(event -> write(eventStore, replay, event));
        NameDefined writtenInTheGap = nameDefined("writtenInTheGap");
        NameDefined afterTheNewLiveStart = nameDefined("afterTheNewLiveStart");
        CheckpointAwareSubscriptionModel mongoModel = (CheckpointAwareSubscriptionModel) liveModel;
        AtomicInteger repliesWhenTheStartReturned = new AtomicInteger(-1);
        AtomicReference<@Nullable Future<?>> startOfTheCatchupModel = new AtomicReference<>();
        AtomicReference<@Nullable Thread> startingThread = new AtomicReference<>();
        AtomicBoolean startWaitedForTheTakeover = new AtomicBoolean();
        ExecutorService startThread = Executors.newSingleThreadExecutor();
        try {
            ArmsTheFailpointAfterTheFinalCheck armed = new ArmsTheFailpointAfterTheFinalCheck(mongoModel, () -> armsTheFailpointAfterWriting(eventStore, replay, writtenInTheGap),
                    () -> armsTheFailpointAfterWriting(eventStore, replay, afterTheNewLiveStart), () -> {
                if (start == Start.WRAPPED_MODEL) {
                    mongoModel.start(true);
                    // The start returns when the change stream it opened has failed, so it was the failpoint armed after the second final check that failed it
                    repliesWhenTheStartReturned.set(historyLostReplies.get());
                } else {
                    // On a thread of its own, since the takeover thread holds what the start waits for
                    startOfTheCatchupModel.set(startThread.submit(() -> {
                        startingThread.set(Thread.currentThread());
                        catchup.start(true);
                    }));
                    startWaitedForTheTakeover.set(awaitsThatTheStartWaitsInside(startingThread, startOfTheCatchupModel));
                }
            });
            catchup = switch (replay) {
                case POSITION, TIME -> new CatchupSubscriptionModel(armed, eventStore, new CatchupSubscriptionModelConfig(100));
                case DCB -> new CatchupSubscriptionModel(armed, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
            };
            CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();

            Subscription started = catchup.subscribe(SUBSCRIPTION_ID, replay == Replay.TIME ? StartAtTime.beginningOfTime() : StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received));

            assertThat(started.waitUntilStarted(Duration.ofSeconds(20))).as("started").isTrue();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertAll(
                    () -> assertThat(historyLostReplies).as("the replies that said the oplog lost the history").hasValue(2),
                    () -> assertThat(catchup.isRunning(SUBSCRIPTION_ID)).as("running").isTrue(),
                    () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("paused").isFalse(),
                    () -> assertThat(received).as("the event written after the live start the takeover hands over to").contains(afterTheNewLiveStart)));
            if (start == Start.CATCHUP_MODEL) {
                Future<?> startMade = requireNonNull(startOfTheCatchupModel.get(), "the start was made while the takeover resumed the subscription");
                assertThat(startWaitedForTheTakeover).as("the start(true) of the catch-up model was waiting inside CatchupSubscriptionModel.start when the takeover resumed the subscription, so it ran in the window rather than before or after it").isTrue();
                assertThat(catchThrowable(() -> startMade.get(30, TimeUnit.SECONDS))).as("what the start of the catch-up model threw").isNull();
            }
            NameDefined afterHandOver = nameDefined("afterHandOver");
            write(eventStore, replay, afterHandOver);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).as("received after the hand over").contains(afterHandOver));
            assertAll(
                    () -> assertThat(armed.firstResumePosition).as("the position the takeover first resumed the subscription at, which is the live start it read before it wrote the event after it, and not the lost live start or the present")
                            .isNotNull().isEqualTo(armed.liveStartOfTheSecondFinalCheck),
                    () -> assertThat(repliesWhenTheStartReturned.get()).as("the replies that said the oplog lost the history when the start returned, which is the second when it resumed the subscription at the lost live start before the takeover resumed it")
                            .isEqualTo(start == Start.WRAPPED_MODEL ? 2 : -1),
                    () -> assertThat(received).as("the event written between the final check and the open of the change stream").contains(writtenInTheGap),
                    () -> assertThat(received).as("the history").containsAll(history),
                    () -> assertThat(received).as("the event written after the hand over").contains(afterHandOver),
                    () -> assertThat(catchup.isRunning(SUBSCRIPTION_ID)).as("running").isTrue(),
                    () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("paused").isFalse()
            );
        } finally {
            startThread.shutdownNow();
        }
    }

    // Fails the next change stream open once with 286, and writes an event between the live start and that open
    private void armsTheFailpointAfterWriting(SpringMongoEventStore eventStore, Replay replay, DomainEvent event) {
        client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("aggregate")).append("errorCode", HISTORY_LOST).append("appName", SUBSCRIPTION_APP)));
        write(eventStore, replay, event);
        waitsUntilTheServerClockIsInALaterSecondThanTheWrite();
    }

    // A change stream opened at the present then opens in a later second than the one the event was written in, which
    // MongoDB rounds a time down to. So only a resume at the position the takeover keeps can deliver the event
    private void waitsUntilTheServerClockIsInALaterSecondThanTheWrite() {
        AtomicLong secondOfTheFirstRead = new AtomicLong(Long.MIN_VALUE);
        try {
            // The first read is made inside the polled condition, which Awaitility runs on a thread of its own, so the deadline bounds a reply that never comes
            await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(20)).untilAsserted(() -> {
                long second = secondOfTheServerClock();
                secondOfTheFirstRead.compareAndSet(Long.MIN_VALUE, second);
                assertThat(second).as("the second the server's clock shows, after the one the event was written in").isGreaterThan(secondOfTheFirstRead.get());
            });
        } catch (ConditionTimeoutException e) {
            throw new AssertionError("the server's clock did not show a later second than the one the event was written in within ten seconds", e);
        }
    }

    private long secondOfTheServerClock() {
        Date localTime = client.getDatabase("admin").runCommand(new Document("hello", 1)).get("localTime", Date.class);
        return Math.floorDiv(requireNonNull(localTime, "hello answered no localTime").getTime(), 1000L);
    }

    // Answers whether the thread the start runs on got to wait for the model's lifecycle turn, which it does for the lock
    // the thread that called this holds. With no checkpoint storage, the read of the resume state the start makes before
    // its turn asks nothing but memory, so the only thing the test can't hold is the wait for the handover lock itself.
    // That is a timed lock attempt inside production code on a private lock, so the only way to see it is the state and
    // stack of the thread, which is polled. A start that waits for the lock under the model lock gives up after ten
    // seconds, which bounds how long it can be seen, and one that has already returned stops the wait at once, since it ran outside the window
    static boolean awaitsThatTheStartWaitsInside(AtomicReference<@Nullable Thread> thread, AtomicReference<@Nullable Future<?>> start) {
        long giveUpAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < giveUpAt) {
            Thread startThread = thread.get();
            if (startThread != null && startWaitsForTheTurn(startThread.getState(), startThread.getStackTrace())) {
                return true;
            }
            Future<?> submitted = start.get();
            if (submitted != null && submitted.isDone()) {
                return false;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    // The start the takeover must overlap is parked in startInTurn, in the resume of its subscription that waits for the
    // handover lock the takeover holds. A start(true) first reads the resume state of its subscriptions in
    // readBeforeTheTurn, which can park on those reads, and that is before the turn and not the wait this looks for
    static boolean startWaitsForTheTurn(Thread.State state, StackTraceElement[] stack) {
        return state != Thread.State.RUNNABLE
                && Arrays.stream(stack).anyMatch(frame -> frame.getClassName().equals(CatchupSubscriptionModel.class.getName()) && frame.getMethodName().equals("start"))
                && Arrays.stream(stack).anyMatch(frame -> frame.getClassName().equals(CatchupSubscriptionModel.class.getName()) && frame.getMethodName().equals("startInTurn"))
                && Arrays.stream(stack).anyMatch(frame -> frame.getMethodName().equals("lockHandover"))
                && Arrays.stream(stack).noneMatch(frame -> frame.getMethodName().equals("readBeforeTheTurn"));
    }

    @Test
    void the_probe_of_the_start_accepts_the_wait_for_the_handover_lock_and_not_the_read_before_the_turn_or_a_running_thread() {
        String catchup = CatchupSubscriptionModel.class.getName();
        String abstractModel = "org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel";
        StackTraceElement[] readingBeforeTheTurn = {
                new StackTraceElement("jdk.internal.misc.Unsafe", "park", "Unsafe.java", -2),
                new StackTraceElement(abstractModel + "$StartResumes", "readBeforeTheTurn", "AbstractCatchupSubscriptionModel.java", 1380),
                new StackTraceElement(catchup, "lambda$start$0", "CatchupSubscriptionModel.java", 460),
                new StackTraceElement(abstractModel, "runInTurn", "AbstractCatchupSubscriptionModel.java", 1530),
                new StackTraceElement(catchup, "start", "CatchupSubscriptionModel.java", 458)};
        StackTraceElement[] waitingForTheHandoverLock = {
                new StackTraceElement("jdk.internal.misc.Unsafe", "park", "Unsafe.java", -2),
                new StackTraceElement(abstractModel, "lockHandover", "AbstractCatchupSubscriptionModel.java", 4434),
                new StackTraceElement(catchup, "resumeAlone", "CatchupSubscriptionModel.java", 726),
                new StackTraceElement(catchup, "startInTurn", "CatchupSubscriptionModel.java", 503),
                new StackTraceElement(abstractModel, "runInTurn", "AbstractCatchupSubscriptionModel.java", 1543),
                new StackTraceElement(catchup, "start", "CatchupSubscriptionModel.java", 458)};
        StackTraceElement[] waitingBeforeTheTurnBody = {
                new StackTraceElement("jdk.internal.misc.Unsafe", "park", "Unsafe.java", -2),
                new StackTraceElement(abstractModel, "runAfterTheHandedCalls", "AbstractCatchupSubscriptionModel.java", 6300),
                new StackTraceElement(abstractModel, "runInTurn", "AbstractCatchupSubscriptionModel.java", 1543),
                new StackTraceElement(catchup, "start", "CatchupSubscriptionModel.java", 458)};
        assertAll(
                () -> assertThat(startWaitsForTheTurn(Thread.State.TIMED_WAITING, readingBeforeTheTurn)).as("parked in the read before the turn").isFalse(),
                () -> assertThat(startWaitsForTheTurn(Thread.State.TIMED_WAITING, waitingBeforeTheTurnBody)).as("parked before the body of the turn ran").isFalse(),
                () -> assertThat(startWaitsForTheTurn(Thread.State.TIMED_WAITING, waitingForTheHandoverLock)).as("parked waiting for the handover lock in the turn").isTrue(),
                () -> assertThat(startWaitsForTheTurn(Thread.State.RUNNABLE, waitingForTheHandoverLock)).as("running").isFalse());
    }


    @Test
    void the_poll_of_the_start_answers_false_for_a_start_that_returned_without_waiting_for_the_handover_lock() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            AtomicReference<@Nullable Thread> thread = new AtomicReference<>();
            AtomicReference<@Nullable Future<?>> start = new AtomicReference<>();
            Future<?> returned = executor.submit(() -> thread.set(Thread.currentThread()));
            start.set(returned);
            returned.get(10, TimeUnit.SECONDS);
            assertThat(awaitsThatTheStartWaitsInside(thread, start)).as("a start that returned without waiting for the handover lock").isFalse();
        } finally {
            executor.shutdownNow();
        }
    }

    private static final class ArmsTheFailpointAfterTheFinalCheck implements CheckpointAwareSubscriptionModel, SubscriptionModelWrapper, RepositionableSubscriptions {
        private final CheckpointAwareSubscriptionModel delegate;
        private final Runnable afterTheFirstFinalCheck;
        private final @Nullable Runnable afterTheSecondFinalCheck;
        private final @Nullable Runnable beforeTheFirstResumeAtAPosition;
        private final AtomicInteger checksPassed = new AtomicInteger();
        private final AtomicBoolean resumedAtAPosition = new AtomicBoolean();
        private final AtomicBoolean armed = new AtomicBoolean();
        private volatile @Nullable Checkpoint armedFor;
        final List<Checkpoint> probes = new CopyOnWriteArrayList<>();
        // The live start the second final check passed, read before the task that writes after it runs
        volatile @Nullable String liveStartOfTheSecondFinalCheck;
        // The position the first resume at a position passed to the delegate, which is the takeover's resume of the subscription
        volatile @Nullable String firstResumePosition;

        private ArmsTheFailpointAfterTheFinalCheck(CheckpointAwareSubscriptionModel delegate, Runnable afterTheFirstFinalCheck) {
            this(delegate, afterTheFirstFinalCheck, null, null);
        }

        // With the second task, it runs once after the second resume check that passes, and the first resume at a
        // position runs the third before it resumes the subscription
        private ArmsTheFailpointAfterTheFinalCheck(CheckpointAwareSubscriptionModel delegate, Runnable afterTheFirstFinalCheck, @Nullable Runnable afterTheSecondFinalCheck,
                                                   @Nullable Runnable beforeTheFirstResumeAtAPosition) {
            this.delegate = delegate;
            this.afterTheFirstFinalCheck = afterTheFirstFinalCheck;
            this.afterTheSecondFinalCheck = afterTheSecondFinalCheck;
            this.beforeTheFirstResumeAtAPosition = beforeTheFirstResumeAtAPosition;
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            Checkpoint lost = armedFor;
            if (lost != null && lost.asString().equals(checkpoint.asString())) {
                probes.add(checkpoint);
                return false;
            }
            boolean canResume = delegate.canResumeFrom(checkpoint);
            probes.add(checkpoint);
            int passed = canResume ? checksPassed.incrementAndGet() : 0;
            if (canResume && armed.compareAndSet(false, true)) {
                armedFor = checkpoint;
                afterTheFirstFinalCheck.run();
            } else if (passed == 2 && afterTheSecondFinalCheck != null) {
                liveStartOfTheSecondFinalCheck = checkpoint.asString();
                afterTheSecondFinalCheck.run();
            }
            return canResume;
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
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
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            if (beforeTheFirstResumeAtAPosition != null && resumedAtAPosition.compareAndSet(false, true)) {
                firstResumePosition = startAt instanceof StartAt.StartAtCheckpoint atCheckpoint ? atCheckpoint.checkpoint.asString() : String.valueOf(startAt);
                beforeTheFirstResumeAtAPosition.run();
            }
            return RepositionableSubscriptions.findIn(delegate)
                    .orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " is not repositionable"))
                    .resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return RepositionableSubscriptions.findIn(delegate).map(model -> model.restartsAt(checkpoint)).orElse(true);
        }
    }

    private SpringMongoEventStore eventStoreAndLiveModel(ConnectionString connectionString, Driver driver, Replay replay, boolean restartOnHistoryLost) {
        client = MongoClients.create(connectionString);
        subscriptionClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).applicationName(SUBSCRIPTION_APP)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandFailed(CommandFailedEvent event) {
                        if (event.getThrowable() instanceof MongoCommandException e && e.getErrorCode() == HISTORY_LOST) {
                            historyLostReplies.incrementAndGet();
                        }
                    }
                }).build());
        MongoTemplate template = new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
        EventStoreConfig.Builder storeConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(client, requireNonNull(connectionString.getDatabase()))))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING);
        SpringMongoEventStore eventStore = new SpringMongoEventStore(template, switch (replay) {
            case POSITION -> storeConfig.eventStoreCapabilities(STREAM).withStreamPosition().build();
            case TIME -> storeConfig.eventStoreCapabilities(STREAM).withoutStreamPosition().build();
            case DCB -> storeConfig.eventStoreCapabilities(STREAM, DCB).build();
        });
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), SOURCE).idMapper(DomainEvent::eventId).build();
        RetryStrategy retries = RetryStrategy.fixed(Duration.ofMillis(100));
        if (driver == Driver.SPRING) {
            SpringMongoSubscriptionModel spring = new SpringMongoSubscriptionModel(new MongoTemplate(subscriptionClient, requireNonNull(connectionString.getDatabase())),
                    SpringMongoSubscriptionModelConfig.withConfig("events", TimeRepresentation.RFC_3339_STRING).restartSubscriptionsOnChangeStreamHistoryLost(restartOnHistoryLost).retryStrategy(retries));
            liveModel = spring;
        } else {
            nativeExecutor = Executors.newCachedThreadPool();
            NativeMongoSubscriptionModel nativeModel = new NativeMongoSubscriptionModel(subscriptionClient.getDatabase(requireNonNull(connectionString.getDatabase())), "events",
                    TimeRepresentation.RFC_3339_STRING, nativeExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(restartOnHistoryLost).retryStrategy(retries));
            liveModel = nativeModel;
        }
        return eventStore;
    }

    private NameDefined nameDefined(String name) {
        return new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", name);
    }

    private Consumer<CloudEvent> toDomainEvents(List<DomainEvent> target) {
        return cloudEvent -> target.add(cloudEventConverter.toDomainEvent(cloudEvent));
    }

    private void write(SpringMongoEventStore eventStore, Replay replay, DomainEvent event) {
        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(List.of(event));
        if (replay == Replay.DCB) {
            eventStore.append(cloudEvents.stream().map(cloudEvent -> DcbCloudEvents.withTags(cloudEvent, List.of(Tag.parse("name:1")))).toList());
        } else {
            eventStore.write(UUID.randomUUID().toString(), WriteCondition.anyStreamVersion(), cloudEvents);
        }
    }
}
