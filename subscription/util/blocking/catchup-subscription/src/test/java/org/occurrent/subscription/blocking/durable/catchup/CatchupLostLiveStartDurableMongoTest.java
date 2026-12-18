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
import org.junit.jupiter.params.provider.EnumSource;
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
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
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
 * A catch-up over a durable model over a MongoDB model, which is how the Spring Boot starter stacks them, with the
 * durable model and the catch-up sharing one checkpoint storage. The oplog loses the live start the catch-up hands
 * over while the change stream opens, which MongoDB answers with error 286. A failpoint does so once, right after the
 * catch-up's final check, and an event is written at that moment. The event must be delivered, and the durable model
 * must not store the present the MongoDB model would restart from, whether that model restarts lost subscriptions or
 * gives them up.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupLostLiveStartDurableMongoTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String SUBSCRIPTION_APP = "catchup-lost-live-start-durable-subscription";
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
                        Arguments.of(Driver.NATIVE, replay, restart, true),
                        Arguments.of(Driver.NATIVE, replay, restart, false))));
    }

    private MongoClient client;
    private MongoClient subscriptionClient;
    private SubscriptionModel liveModel;
    private DurableSubscriptionModel durable;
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
        if (durable != null) {
            durable.shutdown();
        } else if (liveModel instanceof SpringMongoSubscriptionModel spring) {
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

    // A storage that keeps strings, such as SpringRedisCheckpointStorage, reads every checkpoint back as a
    // StringBasedCheckpoint, while the MongoDB storages read a change stream position back as the typed one
    enum Storage {MONGO, STRINGS}

    static Stream<Arguments> everyDriverAndStorage() {
        return Stream.of(Driver.values()).flatMap(driver -> Stream.of(true, false).flatMap(restart ->
                Stream.of(Storage.values()).map(storage -> Arguments.of(driver, restart, storage))));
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
        SpringMongoCheckpointStorage storage = new SpringMongoCheckpointStorage(template, "storage");
        CopyOnWriteArrayList<Checkpoint> saved = new CopyOnWriteArrayList<>();
        CheckpointStorage sharedStorage = recordingSavesOf(storage, saved);
        durable = new DurableSubscriptionModel(mongoModel, sharedStorage);
        ArmsTheFailpointAfterTheFinalCheck armed = new ArmsTheFailpointAfterTheFinalCheck(durable, () -> {
            client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("aggregate")).append("errorCode", HISTORY_LOST).append("appName", SUBSCRIPTION_APP)));
            write(eventStore, replay, writtenInTheGap);
        });
        CatchupSubscriptionModelConfig config = storing
                ? new CatchupSubscriptionModelConfig(100, useCheckpointStorage(sharedStorage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1))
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
        Checkpoint lostLiveStart = armed.probes.getFirst();
        Checkpoint liveStartHandedOver = armed.probes.getLast();
        if (storing) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(storage.read(SUBSCRIPTION_ID)).as("the position stored when the live start was handed over").isNotNull().extracting(Checkpoint::asString).isEqualTo(liveStartHandedOver.asString()));
        }
        List<String> operationTimesStoredBeforeLiveEvents = operationTimesIn(saved);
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
                () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("paused").isFalse(),
                () -> assertThat(liveStartHandedOver.asString()).as("the live start probed last differs from the one that was lost").isNotEqualTo(lostLiveStart.asString()),
                () -> assertThat(operationTimesStoredBeforeLiveEvents).as("the operation times stored before any live event, none of which is the present the MongoDB model would restart from")
                        .isSubsetOf(lostLiveStart.asString(), liveStartHandedOver.asString())
        );
    }

    enum Start {WRAPPED_MODEL, CATCHUP_MODEL}

    static Stream<Arguments> everyStartCombination() {
        return Stream.of(Driver.values()).flatMap(driver -> Stream.of(Replay.values()).flatMap(replay -> Stream.of(true, false).flatMap(restart ->
                Stream.of(Start.values()).map(start -> Arguments.of(driver, replay, restart, start)))));
    }

    // The takeover's final check arms the failpoint again and writes an event after the new live start. A start(true)
    // of the durable model comes just before the takeover resumes the subscription at that live start, and resumes it
    // where the live start was lost, which the failpoint then fails once more. Every event written meanwhile arrives
    // at least once, since a subscription resumed where the history was lost can deliver what the takeover's replay
    // delivers too.
    @ParameterizedTest(name = "{0}, {1} replay, restartOnHistoryLost={2}, start(true) of the {3}")
    @MethodSource("everyStartCombination")
    void a_start_that_resumes_a_lost_live_start_just_before_the_takeover_resumes_the_subscription_skips_nothing(Driver driver, Replay replay, boolean restartOnHistoryLost, Start start) throws Exception {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        SpringMongoEventStore eventStore = eventStoreAndLiveModel(connectionString, driver, replay, restartOnHistoryLost);
        MongoTemplate template = new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
        List<DomainEvent> history = List.of(nameDefined("event1"), nameDefined("event2"));
        history.forEach(event -> write(eventStore, replay, event));
        NameDefined writtenInTheGap = nameDefined("writtenInTheGap");
        NameDefined afterTheNewLiveStart = nameDefined("afterTheNewLiveStart");
        CountDownLatch readBeforeTheTurnReturned = new CountDownLatch(1);
        AtomicLong longestReadBeforeTheTurnNanos = new AtomicLong();
        CheckpointStorage sharedStorage = notingTheReadsBeforeTheTurnOfAStart(new SpringMongoCheckpointStorage(template, "storage"), readBeforeTheTurnReturned, longestReadBeforeTheTurnNanos);
        durable = new DurableSubscriptionModel((CheckpointAwareSubscriptionModel) liveModel, sharedStorage);
        AtomicInteger repliesWhenTheStartReturned = new AtomicInteger(-1);
        AtomicReference<@Nullable Future<?>> startOfTheCatchupModel = new AtomicReference<>();
        AtomicReference<@Nullable Thread> startingThread = new AtomicReference<>();
        AtomicBoolean startWaitedForTheTakeover = new AtomicBoolean();
        AtomicBoolean startReadBeforeTheTurnReturned = new AtomicBoolean();
        ExecutorService startThread = Executors.newSingleThreadExecutor();
        try {
            ArmsTheFailpointAfterTheFinalCheck armed = new ArmsTheFailpointAfterTheFinalCheck(durable, () -> armsTheFailpointAfterWriting(eventStore, replay, writtenInTheGap),
                    () -> armsTheFailpointAfterWriting(eventStore, replay, afterTheNewLiveStart), () -> {
                if (start == Start.WRAPPED_MODEL) {
                    durable.start(true);
                    // The start returns when the change stream it opened has failed, so it was the failpoint armed after the second final check that failed it
                    repliesWhenTheStartReturned.set(historyLostReplies.get());
                } else {
                    // On a thread of its own, since the takeover thread holds what the start waits for
                    startOfTheCatchupModel.set(startThread.submit(() -> {
                        startingThread.set(Thread.currentThread());
                        catchup.start(true);
                    }));
                    // Signalled by the storage, not polled for. The probe then looks only for the wait for the lock
                    startReadBeforeTheTurnReturned.set(awaitsTheReadBeforeTheTurn(readBeforeTheTurnReturned, startOfTheCatchupModel));
                    startWaitedForTheTakeover.set(startReadBeforeTheTurnReturned.get() && awaitsThatTheStartWaitsInside(startingThread, startOfTheCatchupModel));
                }
            });
            CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(sharedStorage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
            catchup = switch (replay) {
                case POSITION, TIME -> new CatchupSubscriptionModel(armed, eventStore, config);
                case DCB -> new CatchupSubscriptionModel(armed, eventStore, DcbCriteria.tags(Tag.parse("name:1")), config);
            };
            CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();

            Subscription started = catchup.subscribe(SUBSCRIPTION_ID, replay == Replay.TIME ? StartAtTime.beginningOfTime() : StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received));

            assertThat(started.waitUntilStarted(Duration.ofSeconds(45))).as("started").isTrue();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertAll(
                    () -> assertThat(historyLostReplies).as("the replies that said the oplog lost the history").hasValue(2),
                    () -> assertThat(catchup.isRunning(SUBSCRIPTION_ID)).as("running").isTrue(),
                    () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("paused").isFalse(),
                    () -> assertThat(received).as("the event written after the live start the takeover hands over to").contains(afterTheNewLiveStart)));
            if (start == Start.CATCHUP_MODEL) {
                Future<?> startMade = requireNonNull(startOfTheCatchupModel.get(), "the start was made while the takeover resumed the subscription");
                assertThat(startReadBeforeTheTurnReturned).as("the read of the resume state the start(true) of the catch-up model makes before its turn returned before the takeover resumed the subscription").isTrue();
                assertThat(startWaitedForTheTakeover).as("the start(true) of the catch-up model was waiting on the handover lock inside CatchupSubscriptionModel.start when the takeover resumed the subscription. If it had returned or never got there, it ran outside the takeover, for example because its read of the resume state missed the lifecycle deadline (the longest such read took "
                        + TimeUnit.NANOSECONDS.toMillis(longestReadBeforeTheTurnNanos.get()) + " ms of the 10000 ms it is given) and the resume was deferred until after its turn").isTrue();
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

    // Answers whether the start has read the resume state of its subscriptions from the checkpoint storage, which the
    // storage signals when the read returns. The start returns the read to production within LIFECYCLE_WAIT (ten
    // seconds), or defers the resume until after its turn, where it doesn't wait for the lock. The latch is waited on,
    // not polled for. The only poll is the check whether a start that never reads has already returned, which ends the wait
    private static boolean awaitsTheReadBeforeTheTurn(CountDownLatch returned, AtomicReference<@Nullable Future<?>> start) {
        long giveUpAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        try {
            while (System.nanoTime() < giveUpAt) {
                if (returned.await(50, TimeUnit.MILLISECONDS)) {
                    return true;
                }
                Future<?> submitted = start.get();
                if (submitted != null && submitted.isDone()) {
                    return returned.getCount() == 0;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return false;
    }

    // Answers whether the thread the start runs on got to wait for the lock the thread that called this holds, once the
    // read before its turn has returned. That wait is a timed lock attempt inside CatchupSubscriptionModel and the
    // handover lock is private, so the only way to see the start parked on it is the state and stack of its thread, which
    // is what is polled here. A start that waits for the lock under the model lock gives up after LIFECYCLE_WAIT, which
    // bounds how long it can be seen, and a start that has already returned stops the wait at once, since it ran outside
    // the takeover
    private static boolean awaitsThatTheStartWaitsInside(AtomicReference<@Nullable Thread> thread, AtomicReference<@Nullable Future<?>> start) {
        long giveUpAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(10 + 5);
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


    @ParameterizedTest(name = "{0}, restartOnHistoryLost={1}, {2} storage")
    @MethodSource("everyDriverAndStorage")
    void a_live_start_the_oplog_loses_as_a_resume_opens_it_again_replays_again_whatever_type_the_storage_reads_it_back_as(Driver driver, boolean restartOnHistoryLost, Storage storageKind) {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        SpringMongoEventStore eventStore = eventStoreAndLiveModel(connectionString, driver, Replay.POSITION, restartOnHistoryLost);
        MongoTemplate template = new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
        List<DomainEvent> history = List.of(nameDefined("event1"), nameDefined("event2"));
        history.forEach(event -> write(eventStore, Replay.POSITION, event));
        SpringMongoCheckpointStorage mongoStorage = new SpringMongoCheckpointStorage(template, "storage");
        CheckpointStorage storage = storageKind == Storage.MONGO ? mongoStorage : readingBackStringsOf(mongoStorage);
        durable = new DurableSubscriptionModel((CheckpointAwareSubscriptionModel) liveModel, storage);
        catchup = new CatchupSubscriptionModel(durable, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        Subscription started = catchup.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received));
        assertThat(started.waitUntilStarted(Duration.ofSeconds(20))).as("started").isTrue();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(liveModel.isRunning(SUBSCRIPTION_ID)).as("handed over").isTrue());
        catchup.pauseSubscription(SUBSCRIPTION_ID);
        client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("aggregate")).append("errorCode", HISTORY_LOST).append("appName", SUBSCRIPTION_APP)));
        NameDefined writtenWhilePaused = nameDefined("writtenWhilePaused");
        write(eventStore, Replay.POSITION, writtenWhilePaused);

        catchup.resumeSubscription(SUBSCRIPTION_ID);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(historyLostReplies).as("the replies that said the oplog lost the history").hasValue(1));
        NameDefined afterResume = nameDefined("afterResume");
        write(eventStore, Replay.POSITION, afterResume);
        // A MongoDB model that gives up the subscription neither runs it nor holds it paused
        await().atMost(Duration.ofSeconds(30)).until(() -> received.contains(afterResume) || !liveModel.isRunning(SUBSCRIPTION_ID) && !liveModel.isPaused(SUBSCRIPTION_ID));
        assertThat(received).as("the event written while the subscription was paused at its live start").filteredOn(writtenWhilePaused::equals).hasSize(1);
        assertThat(received).as("the event written after the resume").filteredOn(afterResume::equals).hasSize(1);
    }

    /**
     * A pause that comes after the catch-up answered that it takes a lost live start over, and before the MongoDB model
     * paused the subscription for the takeover, goes to the MongoDB model, which pauses the subscription and then drops
     * the takeover without running what follows the pause. The catch-up stores the position its replay starts from
     * itself then, so a stack made after a restart replays from it. Without it, storage keeps the live start that was
     * lost, which a default start resumes from, and the history before it is never delivered.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Driver.class)
    void a_pause_made_after_the_catch_up_took_a_lost_live_start_over_and_before_it_was_paused_stores_the_replay_origin_that_a_stack_made_after_a_restart_replays_from(Driver driver) {
        // Given a catch-up whose live start the oplog loses, and a pause that is made when it has answered that it takes the subscription over
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        SpringMongoEventStore eventStore = eventStoreAndLiveModel(connectionString, driver, Replay.POSITION, true);
        MongoTemplate template = new MongoTemplate(client, requireNonNull(connectionString.getDatabase()));
        List<DomainEvent> history = List.of(nameDefined("event1"), nameDefined("event2"));
        history.forEach(event -> write(eventStore, Replay.POSITION, event));
        NameDefined writtenInTheGap = nameDefined("writtenInTheGap");
        CopyOnWriteArrayList<Checkpoint> saved = new CopyOnWriteArrayList<>();
        CheckpointStorage sharedStorage = recordingSavesOf(new SpringMongoCheckpointStorage(template, "storage"), saved);
        durable = new DurableSubscriptionModel((CheckpointAwareSubscriptionModel) liveModel, sharedStorage);
        ArmsTheFailpointAfterTheFinalCheck armed = new ArmsTheFailpointAfterTheFinalCheck(durable, () -> {
            client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("aggregate")).append("errorCode", HISTORY_LOST).append("appName", SUBSCRIPTION_APP)));
            write(eventStore, Replay.POSITION, writtenInTheGap);
        });
        catchup = new CatchupSubscriptionModel(armed, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(sharedStorage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        AtomicInteger pausesMade = new AtomicInteger();
        AtomicReference<@Nullable Throwable> pauseThrew = new AtomicReference<>();
        armed.afterEachTakeOverAnswer(subscriptionId -> {
            pausesMade.incrementAndGet();
            try {
                catchup.pauseSubscription(subscriptionId);
            } catch (Throwable e) {
                pauseThrew.set(e);
            }
        });
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();

        // When the subscription is started and the MongoDB model finds its live start lost
        catchup.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received));

        // Then the pause returned, the subscription is held paused and delivers nothing more, since a paused subscription
        // replays nothing until it is resumed, and the position the replay starts from is stored once
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(saved.stream().map(Checkpoint::asString).filter(position -> position.startsWith("position:0;")).toList())
                .as("the saves of the position the takeover replays from").hasSize(1));
        await().atMost(Duration.ofSeconds(10)).during(Duration.ofSeconds(2)).untilAsserted(() -> assertAll(
                () -> assertThat(historyLostReplies).as("the replies that said the oplog lost the history").hasValue(1),
                () -> assertThat(pausesMade).as("the pauses made after the catch-up answered that it takes the subscription over").hasValue(1),
                () -> assertThat(pauseThrew.get()).as("what the pause threw").isNull(),
                () -> assertThat(catchup.isPaused(SUBSCRIPTION_ID)).as("paused").isTrue(),
                () -> assertThat(received).as("the events the paused subscription got, which are those of the history it replayed first").containsExactlyInAnyOrderElementsOf(history),
                () -> assertThat(saved.stream().map(Checkpoint::asString).filter(position -> position.startsWith("position:0;")).toList()).as("the saves of the position the takeover replays from").hasSize(1)));

        // And a stack made over the same storage and event store, as after a restart, subscribes with its default start and delivers every event of the lost history
        Checkpoint lostLiveStart = armed.probes.getFirst();
        shutDownTheStack();
        SpringMongoEventStore restartedEventStore = eventStoreAndLiveModel(connectionString, driver, Replay.POSITION, true);
        CheckpointStorage restartedStorage = new SpringMongoCheckpointStorage(new MongoTemplate(client, requireNonNull(connectionString.getDatabase())), "storage");
        assertThat(Optional.ofNullable(restartedStorage.read(SUBSCRIPTION_ID)).map(Checkpoint::asString).orElse("nothing")).as("the position stored when the process went down, among the saves " + saved.stream().map(Checkpoint::asString).toList()).startsWith("position:0;");
        durable = new DurableSubscriptionModel((CheckpointAwareSubscriptionModel) liveModel, restartedStorage);
        // The oplog doesn't come back, so the live start it lost stays lost for the stack made after the restart
        ArmsTheFailpointAfterTheFinalCheck restartedLiveModel = new ArmsTheFailpointAfterTheFinalCheck(durable, () -> {
        }).losing(lostLiveStart);
        catchup = new CatchupSubscriptionModel(restartedLiveModel, restartedEventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(restartedStorage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        CopyOnWriteArrayList<DomainEvent> receivedAfterTheRestart = new CopyOnWriteArrayList<>();
        Throwable subscribeThrew = catchThrowable(() -> catchup.subscribe(SUBSCRIPTION_ID, StartAt.subscriptionModelDefault(), toDomainEvents(receivedAfterTheRestart)));
        assertThat(subscribeThrew).as("what the default subscribe after the restart threw, which is CatchupCannotResumeException when the live start the MongoDB model lost is stored").isNull();
        List<DomainEvent> everyEvent = Stream.concat(history.stream(), Stream.of(writtenInTheGap)).toList();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(receivedAfterTheRestart).as("the events the stack made after the restart got").containsAll(everyEvent));
    }

    // Closes what the test made, as the shutdown after each test does, so a stack can be made again over the same database
    private void shutDownTheStack() {
        catchup.shutdown();
        durable.shutdown();
        if (nativeExecutor != null) {
            nativeExecutor.shutdownNow();
        }
        subscriptionClient.close();
        client.close();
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
            liveModel = new SpringMongoSubscriptionModel(new MongoTemplate(subscriptionClient, requireNonNull(connectionString.getDatabase())),
                    SpringMongoSubscriptionModelConfig.withConfig("events", TimeRepresentation.RFC_3339_STRING).restartSubscriptionsOnChangeStreamHistoryLost(restartOnHistoryLost).retryStrategy(retries));
        } else {
            nativeExecutor = Executors.newCachedThreadPool();
            liveModel = new NativeMongoSubscriptionModel(subscriptionClient.getDatabase(requireNonNull(connectionString.getDatabase())), "events",
                    TimeRepresentation.RFC_3339_STRING, nativeExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(restartOnHistoryLost).retryStrategy(retries));
        }
        return eventStore;
    }

    // Reads back what the storage holds as SpringRedisCheckpointStorage reads it back, as a StringBasedCheckpoint
    private static CheckpointStorage readingBackStringsOf(CheckpointStorage storage) {
        return (CheckpointStorage) Proxy.newProxyInstance(CheckpointStorage.class.getClassLoader(), new Class<?>[]{CheckpointStorage.class}, (proxy, method, args) -> {
            final Object result;
            try {
                result = method.invoke(storage, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            return method.getName().equals("read") && result instanceof Checkpoint checkpoint ? new StringBasedCheckpoint(checkpoint.asString()) : result;
        });
    }

    private static List<String> operationTimesIn(List<Checkpoint> saved) {
        return saved.stream().filter(MongoOperationTimeCheckpoint.class::isInstance).map(Checkpoint::asString).toList();
    }

    private static CheckpointStorage recordingSavesOf(CheckpointStorage storage, List<Checkpoint> saved) {
        return (CheckpointStorage) Proxy.newProxyInstance(CheckpointStorage.class.getClassLoader(), new Class<?>[]{CheckpointStorage.class}, (proxy, method, args) -> {
            if (method.getName().equals("save") && args[0].equals(SUBSCRIPTION_ID)) {
                saved.add((Checkpoint) args[1]);
            }
            try {
                return method.invoke(storage, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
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

    // Notes the reads a start(true) makes of the resume state before its turn, which production makes on virtual threads
    // of this name, and counts down once the first of them has returned, whatever it returned
    private static CheckpointStorage notingTheReadsBeforeTheTurnOfAStart(CheckpointStorage storage, CountDownLatch firstReadReturned, AtomicLong longestReadNanos) {
        return (CheckpointStorage) Proxy.newProxyInstance(CheckpointStorage.class.getClassLoader(), new Class<?>[]{CheckpointStorage.class}, (proxy, method, args) -> {
            boolean readBeforeTheTurn = method.getName().equals("read") && Thread.currentThread().getName().equals("occurrent-catchup-start-read");
            long began = System.nanoTime();
            try {
                return method.invoke(storage, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            } finally {
                if (readBeforeTheTurn) {
                    longestReadNanos.accumulateAndGet(System.nanoTime() - began, Math::max);
                    firstReadReturned.countDown();
                }
            }
        });
    }

    private static final class ArmsTheFailpointAfterTheFinalCheck implements CheckpointAwareSubscriptionModel, SubscriptionModelWrapper, RepositionableSubscriptions, HistoryLossReportingSubscriptions {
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
        private volatile @Nullable Consumer<String> afterEachTakeOverAnswer;
        private final Map<HistoryLossListener, HistoryLossListener> addedToTheDelegate = new ConcurrentHashMap<>();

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

        // Runs on the thread the MongoDB model asks the listener on, without a lock of the model, once a listener
        // answered that it takes the subscription over and before the answer reaches the model
        void afterEachTakeOverAnswer(Consumer<String> afterEachTakeOverAnswer) {
            this.afterEachTakeOverAnswer = afterEachTakeOverAnswer;
        }

        // The history doesn't reach back to checkpoint, so the model can't resume from it, and it never arms the failpoint
        ArmsTheFailpointAfterTheFinalCheck losing(Checkpoint checkpoint) {
            armed.set(true);
            armedFor = checkpoint;
            return this;
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
            HistoryLossListener added = new HistoryLossListener() {
                @Override
                public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
                    HistoryLossHandling answer = listener.handleHistoryLoss(subscriptionId, lostFrom);
                    Consumer<String> after = afterEachTakeOverAnswer;
                    if (after != null && answer instanceof HistoryLossHandling.TakeOver) {
                        after.accept(subscriptionId);
                    }
                    return answer;
                }

                @Override
                public void restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, BooleanSupplier stillCurrent) {
                    listener.restartingAfterHistoryLoss(subscriptionId, restartedFrom, stillCurrent);
                }

                @Override
                public boolean storesRestartPositionOf(String subscriptionId) {
                    return listener.storesRestartPositionOf(subscriptionId);
                }
            };
            addedToTheDelegate.put(listener, added);
            historyLossReportingDelegate().addHistoryLossListener(added);
        }

        @Override
        public void removeHistoryLossListener(HistoryLossListener listener) {
            HistoryLossListener added = addedToTheDelegate.remove(listener);
            if (added != null) {
                historyLossReportingDelegate().removeHistoryLossListener(added);
            }
        }

        private HistoryLossReportingSubscriptions historyLossReportingDelegate() {
            return HistoryLossReportingSubscriptions.findIn(delegate).orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " doesn't report lost history"));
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
