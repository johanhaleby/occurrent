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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.sun.management.HotSpotDiagnosticMXBean;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.Awaitility;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.ManualStartSubscriptionModel;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.HistoryLossMessages;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoSubscriptionModel;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.slf4j.helpers.MessageFormatter;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A subscription held paused with nothing stored, whose id another catch-up instance has since stored a position for,
 * replays from that position when it is resumed, or when the model it is made through is started again. Two
 * {@link StreamCatchupSubscriptionModel} instances over one event store and one checkpoint storage stand in for two
 * nodes.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupResumeReplayMongoTest {

    /*
     * The state model these tests check. A replay a resume started has one state per subscription id, and runAgainAfter
     * moves it after a failure, under the handover lock of the id.
     *
     * LIVE          no resume replay, the live delegate holds the subscription, running or paused
     * REPLAYING     the replay reads history, so isCatchingUp and isRunning, and isPaused only once a pause was asked
     * HANDING_OVER  the replay stays current under the handover lock until the live delegate has resumed, so isRunning,
     *               and not isCatchingUp or isPaused. Lifecycle calls wait for the lock, and a failure is decided
     *               before the lock is released, so no call finds a failed handover whose next state isn't decided.
     * BACKING_OFF   after a failure the replay stays current and its thread sleeps in slices of at most 100 ms,
     *               isCatchingUp and isRunning, not isPaused
     * HELD          the replay is parked and isPaused, it runs again only on resumeSubscription(id) or start(true)
     *
     * Each call below, apart from shutdown, holds the claim of the id for as long as it runs, as does the backoff timer
     * when it decides, so the calls for one id run one at a time on the dispatcher and on its children. A call that
     * waits 10 s for the claim logs at ERROR and throws IllegalStateException, and changes nothing for the id after
     * that. Its message says what it did before it waited. A stop has stopped the model, a start(true) has started it
     * and resumed the other ids, a resumeSubscription(id) of a stopped model has started it, and any other call has
     * done nothing. A call from inside the action, on a replay thread of the id, goes ahead when the claim is free and
     * throws IllegalStateException at once when it isn't.
     *
     * pauseSubscription
     *   LIVE          the live delegate pauses
     *   REPLAYING     the pause is recorded for the handover, a second one changes nothing
     *   HANDING_OVER  waits for the lock, then as LIVE once the handover went live, or as BACKING_OFF or HELD once it failed
     *   BACKING_OFF   goes to HELD
     *   HELD          the live delegate throws SubscriptionNotRunningException
     * the replay has delivered the history
     *   REPLAYING     goes to HANDING_OVER, or to HELD without resuming the live delegate when a pause was recorded
     * resumeSubscription(id)
     *   LIVE          replays first when paused and a catch-up position is stored, else the live delegate resumes
     *   REPLAYING     returns the running handle and drops a pause that was asked, on this model and on the dispatcher
     *   BACKING_OFF   returns the running handle
     *   HELD          goes to REPLAYING
     * resumeSubscription(id, startAt) on this model or the dispatcher
     *   LIVE          the live delegate repositions
     *   other states  the replay goes to HELD while the call waits up to 10 s for the action the replay is in to
     *                 return, then the live delegate repositions and the replay ends. When the action doesn't return in
     *                 time, a replay the call took to HELD goes to REPLAYING, its new attempt waiting for that action,
     *                 and the call logs at ERROR and throws IllegalStateException. When the live delegate throws, a
     *                 replay the call took to HELD goes to REPLAYING the same way, one that was HELD before stays HELD,
     *                 and the call throws what the live delegate threw. From inside the action, on the replay thread, it
     *                 throws IllegalStateException and changes nothing
     *   every state   while the call runs, an id that read as isRunning and not isPaused when it began keeps reading so,
     *                 also while its replay is HELD, and one that read as isPaused keeps reading as isPaused
     * cancelSubscription
     *   every state   the replay is gone
     * stop()
     *   LIVE          the live delegate stops
     *   REPLAYING     goes to HELD, also when a pause was asked
     *   BACKING_OFF   goes to HELD
     *   HELD          stays HELD
     * start(false)
     *   LIVE          the live delegate starts
     *   REPLAYING     unchanged, also when a pause was asked
     *   BACKING_OFF   unchanged
     *   HELD          stays HELD
     * start(true)
     *   LIVE          the live delegate starts, then each paused id resumes, and one that runs by then counts as resumed
     *   REPLAYING     unchanged, but a pause that was asked is dropped as resumeSubscription(id) drops it
     *   BACKING_OFF   unchanged
     *   HELD          goes to REPLAYING
     * shutdown
     *   every state   the replay ends silently
     * replay or handover fails, logged at ERROR
     *   REPLAYING     goes to BACKING_OFF, or to HELD when stopped or a pause was asked
     *   HANDING_OVER  the same, decided before the handover lock is released
     * backoff timer wakes, decided under the claim and the lock
     *   BACKING_OFF   goes to REPLAYING, or to HELD when stopped or paused, or is gone when cancelled, repositioned or shut down
     * the replay thread is interrupted while it waits to run again
     *   BACKING_OFF   goes to HELD, logged at ERROR
     * handover finds the live delegate already running the subscription (SubscriptionAlreadyRunningException)
     *   REPLAYING     the replay ends with no retry, logged at ERROR
     * subscribe again with the id, through this model or the dispatcher, also while a replay a subscribe started runs
     *   every state   DuplicateSubscriptionIdException, decided under the handover lock, and the subscription and its
     *                 replays are untouched
     *   cancelled     accepted, as is a subscribe after a replay a subscribe started failed before the live delegate got it
     *
     * No event is lost, though one can arrive twice. A subscription never stalls silently, so it is not paused with
     * no pending retry unless the caller asked, and every failure is logged at ERROR. A pause or a stop wins over a
     * pending retry, checked under the lock when the backoff ends. In every state the subscription reads as isRunning
     * or isPaused, on this model and on CatchupSubscriptionModel.
     */

    private static final URI SOURCE = URI.create("urn:test");
    private static final String REPLAY_THREAD_PREFIX = "occurrent-catchup-";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private SpringMongoEventStore eventStore;
    private MongoTemplate mongoTemplate;
    private MongoClient mongoClient;
    private String eventCollectionName;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private StreamCatchupSubscriptionModel catchupA;
    private StreamCatchupSubscriptionModel catchupB;
    private boolean handoverLockOfBCanFail;
    private @Nullable HandoverLockFailingModel handoverLockFailingOfB;
    private DurableSubscriptionModel durableB;
    private BlockingStorage storage;
    private FlakyReader readerOfB;
    private ScriptedLiveModel liveOfB;
    private final ErrorLog errorLog = new ErrorLog();
    private final Logger modelLogger = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
    private final CountDownLatch releaseA = new CountDownLatch(1);
    private final CountDownLatch releaseTheClaim = new CountDownLatch(1);
    private final String subscriptionId = aSubscriptionIdThatAnotherIdPrecedes();
    private final CopyOnWriteArrayList<String> receivedByB = new CopyOnWriteArrayList<>();

    @BeforeEach
    void create_instances() {
        Awaitility.setDefaultPollInterval(Duration.ofMillis(10));
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        mongoTemplate = new MongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        eventCollectionName = requireNonNull(connectionString.getCollection());
        MongoTransactionManager mongoTransactionManager = new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase())));
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollectionName)
                .transactionConfig(mongoTransactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .build();
        eventStore = new SpringMongoEventStore(mongoTemplate, eventStoreConfig);
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), SOURCE).idMapper(DomainEvent::eventId).build();
        storage = new BlockingStorage(new SpringMongoCheckpointStorage(mongoTemplate, "storage-" + UUID.randomUUID()));
        readerOfB = new FlakyReader(eventStore);
        liveOfB = new ScriptedLiveModel(mongoTemplate, eventCollectionName);
        errorLog.start();
        modelLogger.addAppender(errorLog);
    }

    @AfterEach
    void shutdown() {
        Awaitility.reset();
        modelLogger.detachAppender(errorLog);
        errorLog.stop();
        liveOfB.releaseTheListing();
        storage.unblock();
        releaseA.countDown();
        releaseTheClaim.countDown();
        if (catchupA != null) {
            catchupA.shutdown();
        }
        if (catchupB != null) {
            catchupB.shutdown();
        }
        mongoClient.close();
    }

    @Test
    void a_pause_that_comes_while_the_resume_replay_hands_over_leaves_the_subscription_paused() throws Exception {
        // Given B has replayed the history another node's position leaves out, and is about to hand over
        CountDownLatch bIsStalled = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h3", bIsStalled, releaseB));
        CompletableFuture<Subscription> resumed = CompletableFuture.supplyAsync(() -> catchupB.resumeSubscription(subscriptionId));
        assertThat(bIsStalled.await(10, SECONDS)).as("B's replay reaches h3").isTrue();
        storage.blockReadsOn(thread -> thread.getName().startsWith(REPLAY_THREAD_PREFIX));
        releaseB.countDown();
        assertThat(storage.blocked.await(10, SECONDS)).as("the handover reads the storage").isTrue();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay has ended, and the live delegate is not resumed yet").isFalse();

        // When the subscription is paused in that window, off the test thread since the pause may wait for the handover
        AtomicReference<Thread> pausingThread = new AtomicReference<>();
        CompletableFuture<Void> pausing = CompletableFuture.runAsync(() -> {
            pausingThread.set(Thread.currentThread());
            catchupB.pauseSubscription(subscriptionId);
        });
        awaitParkedIn(pausing, pausingThread, "pauseSubscription");
        storage.unblock();

        // Then the pause returned without failing
        assertThat(failureOf(pausing)).as("the pause returned without throwing").isNull();
        awaitHandover(resumed);
        // And the subscription is paused, and holds back what is written after the pause
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused after the pause returned").isTrue();
        append("afterPause", 4);
        await("nothing written after the pause reaches B while it is paused").during(2, SECONDS).atMost(5, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterPause"));
    }

    @Test
    void the_subscription_reads_as_running_and_not_catching_up_while_the_resume_replay_hands_over() throws Exception {
        // Given B has replayed the history another node's position leaves out, and its handover waits for the storage
        CountDownLatch bIsStalled = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h3", bIsStalled, releaseB));
        CompletableFuture<Subscription> resumed = CompletableFuture.supplyAsync(() -> catchupB.resumeSubscription(subscriptionId));
        assertThat(bIsStalled.await(10, SECONDS)).as("B's replay reaches h3").isTrue();
        storage.blockReadsOn(thread -> thread.getName().startsWith(REPLAY_THREAD_PREFIX));
        releaseB.countDown();
        assertThat(storage.blocked.await(10, SECONDS)).as("the handover reads the storage").isTrue();

        // When the subscription is asked about in that window
        boolean running = catchupB.isRunning(subscriptionId);
        boolean paused = catchupB.isPaused(subscriptionId);
        boolean catchingUp = catchupB.isCatchingUp(subscriptionId);
        storage.unblock();
        awaitHandover(resumed);

        // Then it reads as running or paused
        assertThat(running || paused).as("the subscription is running or paused while the replay hands over").isTrue();
        // And as running, though no longer catching up
        assertThat(running).as("the subscription is running while the replay hands over").isTrue();
        assertThat(catchingUp).as("the replay has ended, so the subscription is not catching up").isFalse();
        // And it keeps running once the handover is done
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the handover").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the handover").isFalse();
    }

    @Test
    void a_pause_that_comes_right_after_a_failed_resume_handover_gave_up_the_lock_holds_the_replay_until_the_subscription_is_resumed() throws Exception {
        // Given the storage fails the first read the handover of the resume replay makes, and the replay thread
        // is descheduled right after it has given up the handover lock
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        GapLock gapLock = new GapLock(storage);
        plantHandoverLock(catchupB, subscriptionId, gapLock);
        storage.failTheNextHandoverReads(1);
        gapLock.armed = true;
        catchupB.resumeSubscription(subscriptionId);
        assertThat(gapLock.inGap.await(10, SECONDS)).as("the handover failed and the replay thread gave up the lock").isTrue();

        // When the subscription is paused in that gap
        Throwable pauseFailure = catchThrowable(() -> catchupB.pauseSubscription(subscriptionId));
        boolean paused = catchupB.isPaused(subscriptionId);
        boolean running = catchupB.isRunning(subscriptionId);
        gapLock.leaveGap.countDown();

        // Then the pause returned without failing
        assertThat(pauseFailure).as("the pause returned without throwing").isNull();
        // And the subscription is paused right away
        assertThat(paused).as("the subscription is paused after the pause returned").isTrue();
        assertThat(running || paused).as("the subscription is running or paused in that gap").isTrue();
        // And what is written after the pause is held back
        append("afterPause", 4);
        await("nothing written after the pause reaches B while it is paused").during(3, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterPause"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is still paused").isTrue();

        // And a later resume delivers the history and what was written after the pause
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers what was written after the pause").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterPause"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        assertThat(storage.handoverReadFailures.get()).as("the read in the handover failed once").isEqualTo(1);
    }

    @Test
    void a_pause_during_the_resume_replay_leaves_the_live_delegate_paused_without_asking_it_to_pause_again() throws Exception {
        // Given B's resume replay has delivered h3 and stays in the action, and the live delegate would fail a pause
        CountDownLatch bIsStalled = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h3", bIsStalled, releaseB));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(bIsStalled.await(10, SECONDS)).as("B's replay reaches h3").isTrue();
        int pausesAskedBeforeThePause = liveOfB.pauseCalls.get();
        liveOfB.failTheNextPause();

        // When the subscription is paused, and the replay then hands over
        assertThatCode(() -> catchupB.pauseSubscription(subscriptionId)).as("the pause").doesNotThrowAnyException();
        releaseB.countDown();
        append("afterPause", 4);

        // Then what is written after the pause does not reach B
        await("nothing written after the pause reaches B while it is paused").during(3, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterPause"));
        // And the subscription is paused
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        // And the live delegate still holds it paused, without having been asked to pause it
        assertThat(durableB.isPaused(subscriptionId)).as("the live delegate holds the subscription paused").isTrue();
        assertThat(liveOfB.pauseCalls.get() - pausesAskedBeforeThePause).as("the pauses the live delegate was asked for").isZero();
        // And the handover is not logged as one that did not go live
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").noneMatch(message -> message.contains("did not go live"));

        // And a later resume delivers what was written after the pause
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers what was written after the pause").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterPause"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the resume").isTrue();
    }

    @Test
    void a_pause_during_a_catch_up_holds_the_replay_without_asking_a_live_delegate_that_would_fail_it_so_the_resumed_replay_goes_live_and_nothing_is_logged_as_failed() throws Exception {
        // Given a catch-up that replays the history and stays in the action of h2, and the live delegate would fail a pause
        givenTwoNodes(durable -> durable);
        append("h1", 0);
        append("h2", 1);
        append("h3", 2);
        CountDownLatch bIsStalled = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        catchupB.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), recording("h2", bIsStalled, releaseB));
        assertThat(bIsStalled.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        int pausesAskedBeforeThePause = liveOfB.pauseCalls.get();
        liveOfB.failTheNextPause();

        // When the subscription is paused during the replay, which holds the replay and returns once the action of h2 has
        CompletableFuture<Void> paused = CompletableFuture.runAsync(() -> catchupB.pauseSubscription(subscriptionId));
        await("the pause holds B's replay").atMost(10, SECONDS).until(() -> catchupB.isPaused(subscriptionId));
        releaseB.countDown();
        assertThatCode(() -> paused.get(10, SECONDS)).as("the pause").doesNotThrowAnyException();
        // And then resumed
        catchupB.resumeSubscription(subscriptionId);
        append("afterResume", 3);

        // Then the replay the resume runs again goes live and delivers the history and what is written after the resume
        await("B delivers what is written after the resume").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h1", "h2", "h3", "afterResume"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the resume").isTrue();
        // And the live delegate was never asked to pause it
        assertThat(liveOfB.pauseCalls.get() - pausesAskedBeforeThePause).as("the pauses the live delegate was asked for").isZero();
        // And nothing is logged at ERROR, neither a failed pause nor a subscription that did not go live
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").isEmpty();
    }

    @Test
    void start_with_resume_replays_from_the_position_another_catch_up_stored_as_a_resume_does() throws Exception {
        // Given B holds the subscription paused, and another node stored a position for it
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        catchupB.stop();

        // When B is started again, resuming what it holds paused
        catchupB.start(true);
        append("afterStart", 4);

        // Then everything after the stored position is delivered, not only what is written from now on
        await("B delivers what is written after the start").atMost(10, SECONDS).until(() -> receivedByB.contains("afterStart"));
        assertThat(receivedByB).as("the history after the stored position").contains("h2", "h3", "afterBRegistered");
    }

    @Test
    void a_resume_replay_that_fails_is_run_again_until_it_has_delivered_the_history_and_the_subscription_runs() throws Exception {
        // Given the event store fails the first read of the resume replay
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(1);

        // When B is resumed
        catchupB.resumeSubscription(subscriptionId);

        // Then the replay runs again and delivers the history after the stored position
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(readerOfB.failures.get()).as("the read failed once").isEqualTo(1);
        // And goes live
        append("afterRetry", 4);
        await("B delivers what is written after the replay").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterRetry"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
    }

    @Test
    void cancelling_the_subscription_while_a_failed_resume_replay_waits_to_run_again_stops_the_retries() throws Exception {
        // Given the event store fails every read of the resume replay
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        await("the replay is run again after it failed").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(3));

        Thread replayThread = requireNonNull(readerOfB.lastFailedOn, "the thread the last read failed on");
        int failuresAtCancel = readerOfB.failures.get();

        // When the subscription is cancelled
        catchupB.cancelSubscription(subscriptionId);

        // Then the replay thread ends, so no attempt runs again, and an attempt that was reading when the cancel came fails at most once
        awaitEnded(replayThread);
        assertThat(readerOfB.failures.get()).as("the reads that failed after the cancel").isLessThanOrEqualTo(failuresAtCancel + 1);
        assertThat(receivedByB).as("nothing is delivered after the cancel").isEmpty();
    }

    @Test
    void a_resume_after_a_cancel_that_the_live_delegate_failed_replays_from_the_position_another_node_stored() throws Exception {
        // Given the live delegate fails the cancel while it still holds the subscription paused
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)), CancelFailingModel::new);

        // When the subscription is cancelled, and then resumed
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        assertThat(GlobalCheckpoint.isGlobalCheckpoint(storage.read(subscriptionId))).as("the position another node stored is kept by the failed cancel").isTrue();
        catchupB.resumeSubscription(subscriptionId);
        append("afterResume", 4);

        // Then the history after the stored position is delivered, with what is written after the resume
        await("B delivers the history after the stored position and what is written after the resume").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterResume"));
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    @Test
    void a_pause_that_holds_a_failed_resume_replay_before_the_failure_deciding_it_is_ended_leaves_the_replay_held_so_a_later_resume_runs_it_and_its_handle_completes() throws Exception {
        // Given the event store fails the first read of the resume replay, and writing the log line that says it runs
        // again throws, so the failure is not decided and the replay thread is descheduled just before it takes the
        // handover lock to end the attempt
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        ThrowingWhenItIsToldTheReplayRunsAgain decisionLog = new ThrowingWhenItIsToldTheReplayRunsAgain(subscriptionId);
        decisionLog.setContext(modelLogger.getLoggerContext());
        decisionLog.start();
        modelLogger.addAppender(decisionLog);
        try {
            UndecidedFailureGapLock gapLock = new UndecidedFailureGapLock(decisionLog);
            plantHandoverLock(catchupB, subscriptionId, gapLock);
            readerOfB.failTheNext(1);
            gapLock.armed = true;
            catchupB.resumeSubscription(subscriptionId);
            assertThat(gapLock.inGap.await(10, SECONDS)).as("the replay thread is about to take the lock to end the attempt after the log line that says it runs again threw").isTrue();
            Thread replayThread = requireNonNull(readerOfB.lastFailedOn, "the thread the read failed on");

            // When the subscription is paused in that gap, while the replay waits to run again
            Throwable pauseFailure = catchThrowable(() -> catchupB.pauseSubscription(subscriptionId));
            gapLock.leaveGap.countDown();

            // Then the pause returned without failing, and the subscription is paused
            assertThat(pauseFailure).as("the pause returned without throwing").isNull();
            assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused after the pause returned").isTrue();
            awaitEnded(replayThread);
            assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is still paused once the replay thread has ended").isTrue();
            assertThat(receivedByB).as("nothing is delivered while the replay is held").isEmpty();
            // And a later resume runs the replay, whose handle completes
            Subscription resumed = catchupB.resumeSubscription(subscriptionId);
            await("B delivers the history after the stored position").atMost(10, SECONDS)
                    .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
            Throwable startFailure = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
            assertThat(startFailure).as("waiting until the resumed replay has handed over").isNull();
            assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
            assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        } finally {
            modelLogger.detachAppender(decisionLog);
            decisionLog.stop();
        }
    }

    @Test
    void two_resumes_at_the_same_time_never_run_the_action_concurrently() throws Exception {
        // Given an action that stays in its first call until a second call comes, or a second has passed
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch firstCall = new CountDownLatch(1);
        CountDownLatch secondCall = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(event -> {
            maxInAction.accumulateAndGet(inAction.incrementAndGet(), Math::max);
            try {
                receivedByB.add(nameOf(event));
                if (calls.incrementAndGet() == 1) {
                    firstCall.countDown();
                    awaitUpTo(secondCall, 1);
                } else {
                    secondCall.countDown();
                }
            } finally {
                inAction.decrementAndGet();
            }
        });
        // And the second resume reads the storage once the first one's replay is in the action, or a second has passed
        // without that happening. A second resume that waits for the first one never gets as far as the read.
        storage.holdReadsOn(thread -> thread.getName().equals("resume-2"), firstCall);

        // When B is resumed from two threads at once
        Thread first = Thread.ofPlatform().name("resume-1").start(() -> catchupB.resumeSubscription(subscriptionId));
        Thread second = Thread.ofPlatform().name("resume-2").start(() -> catchupB.resumeSubscription(subscriptionId));
        first.join(10_000);
        second.join(10_000);

        // Then the history after the stored position is delivered
        await("B delivers the history after the stored position").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        // And no two calls of the action overlapped
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
    }

    @Test
    void a_resume_over_a_live_delegate_that_cannot_be_repositioned_is_refused_naming_that_delegate() throws Exception {
        // Given B's live delegate has no way to be resumed at a position
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)), DelegatingModel::new);

        // When B is resumed from the position another node stored, then the resume is refused
        assertThatThrownBy(() -> catchupB.resumeSubscription(subscriptionId))
                .as("the resume of a subscription whose live delegate cannot be repositioned")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(DelegatingModel.class.getSimpleName());
    }

    @Test
    void a_resume_at_a_position_through_the_model_found_for_a_standalone_catch_up_waits_for_the_action_the_resume_replay_is_in_and_delivers_from_that_position() throws Exception {
        // Given B's resume replay is in the action, blocked on h2
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the model found for B resumes the subscription at the present from another thread, and an event is written after that position
        Optional<RepositionableSubscriptions> found = RepositionableSubscriptions.findIn(catchupB);
        assertThat(found.orElse(null)).as("the model found for B").isSameAs(catchupB);
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        AtomicReference<Thread> repositioningThread = new AtomicReference<>();
        CompletableFuture<Subscription> repositioning = CompletableFuture.supplyAsync(() -> {
            repositioningThread.set(Thread.currentThread());
            return found.orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(present));
        });
        append("afterReposition", 4);
        awaitParkedIn(repositioning, repositioningThread, "awaitTheActions");

        // Then the resume has not returned, the subscription reads as running and not paused, and the live delegate has not called the action
        assertSoftly(softly -> {
            softly.assertThat(repositioning.isDone()).as("the resume at a position returned while the replay was in the action").isFalse();
            softly.assertThat(catchupB.isRunning(subscriptionId)).as("running while the resume at a position waits").isTrue();
            softly.assertThat(catchupB.isPaused(subscriptionId)).as("paused while the resume at a position waits").isFalse();
            softly.assertThat(receivedByB).as("what the action received while the replay was in it").doesNotContain("afterReposition");
            softly.assertThat(maxInAction.get()).as("the most calls of the action in flight at once while the replay was in it").isEqualTo(1);
        });
        // And once the action returns, the resume returns and the event written after the position is delivered
        releaseH2.countDown();
        repositioning.get(10, SECONDS);
        await("B delivers what is written after the position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterReposition"));
        // And the replay does not go on with what the position excludes, and no two calls of the action overlapped
        assertThat(receivedByB).as("what the action received").containsExactly("h2", "afterReposition");
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
    }

    @Test
    void a_subscription_that_reads_as_paused_because_a_stop_held_its_replay_in_the_action_still_reads_as_paused_while_a_resume_at_a_position_waits_for_the_action_and_runs_once_the_resume_has_returned() throws Exception {
        // Given B's resume replay is blocked in the action on h2, and a stop has held it
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(new AtomicInteger(), new AtomicInteger(), recording("h2", inH2, releaseH2)));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        catchupB.stop();
        catchupB.start(false);
        boolean runningBefore = catchupB.isRunning(subscriptionId);
        assertThat(catchupB.isPaused(subscriptionId)).as("the replay is held").isTrue();

        // When the subscription is resumed at the present from another thread, and waits for the action
        RepositionableSubscriptions found = RepositionableSubscriptions.findIn(catchupB).orElseThrow();
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        AtomicReference<Thread> repositioningThread = new AtomicReference<>();
        CompletableFuture<Subscription> repositioning = CompletableFuture.supplyAsync(() -> {
            repositioningThread.set(Thread.currentThread());
            return found.resumeSubscription(subscriptionId, StartAt.checkpoint(present));
        });
        awaitParkedIn(repositioning, repositioningThread, "awaitTheActions");

        // Then the subscription reads as it did before, since it did not run
        assertThat(repositioning.isDone()).as("the resume at a position returned while the held replay was in the action").isFalse();
        assertThat(catchupB.isPaused(subscriptionId)).as("paused while the resume at a position waits").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("running while the resume at a position waits").isEqualTo(runningBefore);
        // And it runs once the action has returned and the resume has returned
        releaseH2.countDown();
        repositioning.get(10, SECONDS);
        assertThat(catchupB.isRunning(subscriptionId)).as("running once the resume at a position returned").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("paused once the resume at a position returned").isFalse();
    }

    @Test
    void a_resume_at_a_position_whose_live_delegate_fails_after_waiting_for_the_action_of_the_resume_replay_leaves_the_replay_running_and_it_hands_over() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the next resume
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)));
        Subscription handleOfTheReplay = catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        liveOfB.failTheNextResumes(1);

        // When the subscription is resumed at the present from another thread, and waits for the action
        RepositionableSubscriptions found = RepositionableSubscriptions.findIn(catchupB).orElseThrow();
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        CompletableFuture<Subscription> repositioning = CompletableFuture.supplyAsync(() -> found.resumeSubscription(subscriptionId, StartAt.checkpoint(present)));
        append("duringTheCall", 4);
        waitUpTo(repositioning, 1);
        assertThat(repositioning.isDone()).as("the resume at a position returned while the replay was in the action").isFalse();
        // And the action returns, so the live delegate is asked to resume and fails
        releaseH2.countDown();
        Throwable failure = failureOf(repositioning);
        append("afterTheFailedCall", 5);

        // Then what the live delegate threw reaches the caller
        assertThat(failure).as("the resume at a position").isInstanceOf(IllegalStateException.class).hasMessageContaining(ScriptedLiveModel.UNAVAILABLE);
        // And the subscription runs, with its replay as it was
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the failed resume at a position").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("paused after the failed resume at a position").isFalse();
        // And the replay hands over, so the handle of the first resume starts
        assertThat(handleOfTheReplay.waitUntilStarted(Duration.ofSeconds(15))).as("the handle of the replay started").isTrue();
        // And no event is lost, whether written before the call, during it or after it
        await("B delivers the history and what was written during and after the failed call").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "duringTheCall", "afterTheFailedCall"));
        assertThat(liveOfB.resumeFailures.get()).as("the resumes of the live delegate that failed").isEqualTo(1);
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
    }

    @Test
    void a_resume_at_a_position_whose_live_delegate_fails_while_the_resume_replay_waits_to_run_again_leaves_the_retries_going_until_the_replay_hands_over() throws Exception {
        // Given B's resume replay fails reading the history, so it waits to run again, and the live delegate fails the next resume
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        Subscription handleOfTheReplay = catchupB.resumeSubscription(subscriptionId);
        await("the replay is run again after it failed").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(2));
        liveOfB.failTheNextResumes(1);

        // When the subscription is resumed at the present
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        Throwable failure = catchThrowable(() -> ((RepositionableSubscriptions) catchupB).resumeSubscription(subscriptionId, StartAt.checkpoint(present)));
        append("afterTheFailedCall", 4);

        // Then what the live delegate threw reaches the caller
        assertThat(failure).as("the resume at a position").isInstanceOf(IllegalStateException.class).hasMessageContaining(ScriptedLiveModel.UNAVAILABLE);
        // And the subscription runs, with its replay as it was
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the failed resume at a position").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("paused after the failed resume at a position").isFalse();
        // And once the event store serves the replay, it hands over, so the handle of the first resume starts and no event is lost
        readerOfB.failTheNext(0);
        assertThat(handleOfTheReplay.waitUntilStarted(Duration.ofSeconds(20))).as("the handle of the replay started").isTrue();
        await("B delivers the history and what was written after the failed call").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterTheFailedCall"));
    }

    @Test
    void a_resume_at_a_position_whose_live_delegate_fails_leaves_a_replay_held_by_a_pause_held_until_the_subscription_is_resumed() throws Exception {
        // Given B's resume replay is in the action on h3, and a pause during the replay holds it once the history is delivered
        CountDownLatch bIsStalled = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h3", bIsStalled, releaseB));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(bIsStalled.await(10, SECONDS)).as("B's replay reaches h3").isTrue();
        catchupB.pauseSubscription(subscriptionId);
        releaseB.countDown();
        await("the replay is held by the pause").atMost(10, SECONDS).until(() -> catchupB.hasParkedReplay(subscriptionId));
        liveOfB.failTheNextResumes(1);

        // When the subscription is resumed at the present
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        Throwable failure = catchThrowable(() -> ((RepositionableSubscriptions) catchupB).resumeSubscription(subscriptionId, StartAt.checkpoint(present)));
        append("afterTheFailedCall", 4);

        // Then what the live delegate threw reaches the caller
        assertThat(failure).as("the resume at a position").isInstanceOf(IllegalStateException.class).hasMessageContaining(ScriptedLiveModel.UNAVAILABLE);
        // And the subscription is still paused, with the replay held
        assertThat(catchupB.isPaused(subscriptionId)).as("paused after the failed resume at a position").isTrue();
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("the replay is still held after the failed resume at a position").isTrue();
        await("nothing written after the failed call reaches B while it is paused").during(2, SECONDS).atMost(5, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterTheFailedCall"));
        // And a later resume runs the replay, so every event arrives
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers the history and what was written after the failed call").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterTheFailedCall"));
        assertThat(catchupB.isPaused(subscriptionId)).as("paused after the resume").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the resume").isTrue();
    }

    @Test
    void a_replay_put_back_after_a_failed_resume_at_a_position_does_not_deliver_the_event_that_was_in_the_action_again() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the next resume
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h2", inH2, releaseH2));
        Subscription handleOfTheReplay = catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        liveOfB.failTheNextResumes(1);

        // When the subscription is resumed at the present from another thread, and the action returns, so the live delegate fails
        CompletableFuture<Subscription> repositioning = resumeAtThePresentFromAnotherThread();
        releaseH2.countDown();
        Throwable failure = failureOf(repositioning);

        // Then the replay is put back and hands over, and delivers the rest of the history
        assertThat(failure).as("the resume at a position").isInstanceOf(IllegalStateException.class).hasMessageContaining(ScriptedLiveModel.UNAVAILABLE);
        assertThat(handleOfTheReplay.waitUntilStarted(Duration.ofSeconds(15))).as("the handle of the replay started").isTrue();
        await("B delivers the rest of the history").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h3", "afterBRegistered"));
        // And h2 was delivered once, since the held replay stores the position of the event in its action, and the replay put back after the failed live resume starts after it
        assertThat(receivedByB).as("what B received").containsOnlyOnce("h2");
    }

    @Test
    void a_resume_at_a_position_whose_live_delegate_throws_an_error_after_waiting_for_the_action_of_the_resume_replay_rethrows_it_and_leaves_the_replay_running() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate throws an error on the next resume
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h2", inH2, releaseH2));
        Subscription handleOfTheReplay = catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        AssertionError error = new AssertionError("The live delegate broke");
        liveOfB.throwOnTheNextResume(error);

        // When the subscription is resumed at the present from another thread, and the action returns, so the live delegate throws
        CompletableFuture<Subscription> repositioning = resumeAtThePresentFromAnotherThread();
        releaseH2.countDown();
        Throwable failure = failureOf(repositioning);

        // Then the error reaches the caller
        assertThat(failure).as("the resume at a position").isSameAs(error);
        // And the replay runs as before
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the resume at a position threw an error").isTrue();
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("a replay is held after the resume at a position threw an error").isFalse();
        // And it hands over, so the handle of the first resume starts and the rest of the history arrives
        assertThat(handleOfTheReplay.waitUntilStarted(Duration.ofSeconds(15))).as("the handle of the replay started").isTrue();
        await("B delivers the rest of the history").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h3", "afterBRegistered"));
        assertThat(liveOfB.resumeFailures.get()).as("the resumes of the live delegate that threw").isEqualTo(1);
    }

    @Test
    void a_catch_up_listener_that_fails_when_the_resume_replay_starts_leaves_the_subscription_paused_and_a_later_resume_runs_the_replay() throws Exception {
        // Given the listener of the subscription fails the first time a catch-up starts
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        FailingCatchupListener listener = new FailingCatchupListener(1);
        catchupB.listenForCatchup(subscriptionId, listener);

        // When the subscription is resumed, so its resume replay starts
        catchThrowable(() -> catchupB.resumeSubscription(subscriptionId));

        // Then nothing runs the replay, so the subscription does not read as running
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the replay failed to start").isFalse();
        // And the failure is logged
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").isNotEmpty();
        // And a later resume runs the replay, which hands over, so every event arrives
        Subscription resumed = catchupB.resumeSubscription(subscriptionId);
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(15))).as("the replay handed over").isTrue();
        append("afterTheResume", 4);
        await("B delivers the history and what was written after the resume").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterTheResume"));
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the later resume").isTrue();
        assertThat(listener.starts.get()).as("the catch-ups the listener was told about").isEqualTo(2);
    }

    @Test
    void a_catch_up_listener_that_fails_when_a_replay_is_put_back_after_a_failed_resume_at_a_position_leaves_the_subscription_paused_and_a_later_resume_runs_the_replay() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, the live delegate fails the next resume, and the listener fails the second time a catch-up starts
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h2", inH2, releaseH2));
        FailingCatchupListener listener = new FailingCatchupListener(2);
        catchupB.listenForCatchup(subscriptionId, listener);
        Subscription handleOfTheReplay = catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        liveOfB.failTheNextResumes(1);

        // When the subscription is resumed at the present from another thread, and the action returns, so the live delegate fails and the replay is put back
        CompletableFuture<Subscription> repositioning = resumeAtThePresentFromAnotherThread();
        releaseH2.countDown();
        Throwable failure = failureOf(repositioning);

        // Then what the live delegate threw reaches the caller
        assertThat(failure).as("the resume at a position").isInstanceOf(IllegalStateException.class).hasMessageContaining(ScriptedLiveModel.UNAVAILABLE);
        // And nothing runs the replay, so the subscription does not read as running
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the put back replay failed to start").isFalse();
        // And the failure is logged
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").isNotEmpty();
        // And a later resume runs the replay, which hands over, so the rest of the history arrives
        catchupB.resumeSubscription(subscriptionId);
        assertThat(handleOfTheReplay.waitUntilStarted(Duration.ofSeconds(15))).as("the handle of the replay started").isTrue();
        await("B delivers the rest of the history").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h3", "afterBRegistered"));
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the later resume").isTrue();
    }

    @Test
    void a_catch_up_listener_that_fails_when_a_subscribe_starts_its_replay_leaves_the_subscription_paused_and_a_later_resume_runs_the_replay() throws Exception {
        // Given a history, and a listener that fails the first time a catch-up starts
        givenTwoNodes(durable -> durable);
        append("h1", 0);
        append("h2", 1);
        append("h3", 2);
        FailingCatchupListener listener = new FailingCatchupListener(1);
        catchupB.listenForCatchup(subscriptionId, listener);

        // When the subscription is made, so its replay starts
        catchThrowable(() -> catchupB.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> receivedByB.add(nameOf(event))));

        // Then nothing runs the replay, so the subscription does not read as running
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the replay failed to start").isFalse();
        // And the failure is logged
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").isNotEmpty();
        // And a later resume runs the replay, which hands over, so every event arrives
        Subscription resumed = catchupB.resumeSubscription(subscriptionId);
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(15))).as("the replay handed over").isTrue();
        append("afterTheResume", 3);
        await("B delivers the history and what was written after the resume").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h1", "h2", "h3", "afterTheResume"));
        assertThat(catchupB.isRunning(subscriptionId)).as("running after the later resume").isTrue();
    }

    @Test
    void a_pause_of_a_replay_a_subscribe_started_that_a_failing_catch_up_listener_holds_is_refused_as_already_paused_and_a_later_resume_runs_the_replay() throws Exception {
        // Given a history, and a subscribe whose replay is held because the listener failed when it started
        givenTwoNodes(durable -> durable);
        append("h1", 0);
        append("h2", 1);
        append("h3", 2);
        catchupB.listenForCatchup(subscriptionId, new FailingCatchupListener(1));
        catchThrowable(() -> catchupB.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> receivedByB.add(nameOf(event))));
        assertThat(catchupB.isPaused(subscriptionId)).as("the held replay reads as paused").isTrue();

        // When the subscription is paused
        Throwable pauseFailure = catchThrowable(() -> catchupB.pauseSubscription(subscriptionId));

        // Then the pause is refused as the subscription already being paused
        assertThat(pauseFailure).as("the pause of the held replay").isInstanceOf(SubscriptionNotRunningException.class).hasMessageContaining("already paused");
        // And the replay is still held
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("the replay is still held").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription does not run").isFalse();
        // And a resume, with the listener no longer failing, runs the replay and delivers the history and what is written after it
        Subscription resumed = catchupB.resumeSubscription(subscriptionId);
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(15))).as("the replay handed over").isTrue();
        append("afterTheResume", 3);
        await("B delivers the history and what was written after the resume").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h1", "h2", "h3", "afterTheResume"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
    }

    @Test
    void a_catch_up_listener_that_fails_when_a_failed_resume_replay_runs_again_holds_the_replay_and_a_later_resume_runs_it() throws Exception {
        // Given the handover of the resume replay fails once, and the listener fails the second time a catch-up starts, which is when the replay runs again after its backoff
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        FailingCatchupListener listener = new FailingCatchupListener(2);
        catchupB.listenForCatchup(subscriptionId, listener);
        storage.failTheNextHandoverReads(1);

        // When the subscription is resumed
        catchupB.resumeSubscription(subscriptionId);
        await("the listener is told the replay runs again").atMost(10, SECONDS).until(() -> listener.starts.get() >= 2);

        // Then the replay is held, so the subscription reads as paused and not running
        await("the replay is held").atMost(10, SECONDS).untilAsserted(() -> assertThat(catchupB.isPaused(subscriptionId)).isTrue());
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("the replay is held").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription runs").isFalse();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay runs").isFalse();
        // And the failure of the listener is logged at ERROR
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR about the listener").filteredOn(message -> message.contains("catch-up listener")).hasSize(1);
        // And what is written while the replay is held is not delivered
        append("afterHeld", 4);
        await("nothing written while the replay is held reaches B").during(2, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterHeld"));
        // And a resume, with the listener no longer failing, runs the replay and delivers it
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers what was written while the replay was held").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterHeld"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the resume").isTrue();
        assertThat(storage.handoverReadFailures.get()).as("the read in the handover failed once").isEqualTo(1);
        assertThat(listener.starts.get()).as("the catch-ups the listener was told about").isEqualTo(3);
    }

    @Test
    void a_catch_up_listener_that_fails_when_a_failed_resume_replay_runs_again_holds_the_replay_until_a_start_that_resumes_runs_it() throws Exception {
        // Given the handover of the resume replay fails once, and the listener fails when the replay runs again after its backoff, so the replay is held
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        FailingCatchupListener listener = new FailingCatchupListener(2);
        catchupB.listenForCatchup(subscriptionId, listener);
        storage.failTheNextHandoverReads(1);
        catchupB.resumeSubscription(subscriptionId);
        await("the replay is held").atMost(10, SECONDS).untilAsserted(() -> assertThat(catchupB.hasParkedReplay(subscriptionId)).isTrue());

        // When the model is stopped and started again, resuming what it holds paused
        append("afterHeld", 4);
        catchupB.stop();
        catchupB.start(true);

        // Then the replay runs and delivers what was written while it was held
        await("B delivers what was written while the replay was held").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterHeld"));
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("the replay is held after the start that resumes").isFalse();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the start that resumes").isFalse();
    }

    @Test
    void a_catch_up_listener_that_throws_an_error_when_a_failed_resume_replay_runs_again_holds_the_replay_and_a_later_resume_runs_it() throws Exception {
        // Given the handover of the resume replay fails once, and the listener throws an Error the second time a catch-up starts, which is when the replay runs again after its backoff
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        ErrorThrowingCatchupListener listener = new ErrorThrowingCatchupListener(2);
        catchupB.listenForCatchup(subscriptionId, listener);
        storage.failTheNextHandoverReads(1);

        // When the subscription is resumed
        catchupB.resumeSubscription(subscriptionId);
        await("the listener is told the replay runs again").atMost(10, SECONDS).until(() -> listener.starts.get() >= 2);

        // Then the replay is held, so the subscription reads as paused and not running
        await("the replay is held").atMost(10, SECONDS).untilAsserted(() -> assertThat(catchupB.isPaused(subscriptionId)).isTrue());
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("the replay is held").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription runs").isFalse();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay runs").isFalse();
        // And the Error of the listener is logged at ERROR
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR about the listener").filteredOn(message -> message.contains("catch-up listener")).hasSize(1);
        // And what is written while the replay is held is not delivered
        append("afterHeld", 4);
        await("nothing written while the replay is held reaches B").during(2, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterHeld"));
        // And a resume, with the listener no longer throwing, runs the replay and delivers it
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers what was written while the replay was held").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterHeld"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the resume").isTrue();
        assertThat(storage.handoverReadFailures.get()).as("the read in the handover failed once").isEqualTo(1);
        assertThat(listener.starts.get()).as("the catch-ups the listener was told about").isEqualTo(3);
    }

    @Test
    void a_resume_after_a_catch_up_listener_threw_an_error_when_a_failed_resume_replay_ran_again_delivers_what_was_written_after_the_error() throws Exception {
        // Given the handover of the resume replay fails once, and the listener throws an Error the second time a catch-up starts, which is when the replay runs again after its backoff
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        ErrorThrowingCatchupListener listener = new ErrorThrowingCatchupListener(2);
        catchupB.listenForCatchup(subscriptionId, listener);
        storage.failTheNextHandoverReads(1);
        catchupB.resumeSubscription(subscriptionId);
        await("the listener is told the replay runs again").atMost(10, SECONDS).until(() -> listener.starts.get() >= 2);

        // When an event is written after the Error, and the subscription is resumed
        append("afterTheError", 4);
        Subscription resumed = catchupB.resumeSubscription(subscriptionId);

        // Then the resume runs the replay again, so it delivers the history and what was written after the Error
        await("B delivers what was written after the Error").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterTheError"));
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(15))).as("the replay the resume ran handed over").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the resume").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
    }

    @Test
    void a_pause_that_comes_after_a_cancel_of_a_resume_replay_that_waits_to_run_again_does_not_hold_the_cancelled_replay_so_a_new_subscribe_for_the_id_runs_and_can_be_paused() throws Exception {
        // Given the storage fails the first read the handover of the resume replay makes, and the replay thread
        // is descheduled right after it has given up the handover lock, so the replay waits to run again
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        GapLock gapLock = new GapLock(storage);
        plantHandoverLock(catchupB, subscriptionId, gapLock);
        storage.failTheNextHandoverReads(1);
        gapLock.armed = true;
        catchupB.resumeSubscription(subscriptionId);
        assertThat(gapLock.inGap.await(10, SECONDS)).as("the handover failed and the replay thread gave up the lock").isTrue();

        // When the subscription is cancelled and then paused while the replay waits, and the id is subscribed again
        catchupB.cancelSubscription(subscriptionId);
        catchThrowable(() -> catchupB.pauseSubscription(subscriptionId));
        gapLock.leaveGap.countDown();
        CopyOnWriteArrayList<String> receivedByNew = new CopyOnWriteArrayList<>();
        Subscription newSubscription = catchupB.subscribe(subscriptionId, StartAt.now(), event -> receivedByNew.add(nameOf(event)));
        Object recordOfTheNewSubscribe = subscribedOf(catchupB).get(subscriptionId);

        // Then the cancelled replay was not held, so the new subscription is not paused
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("the cancelled replay is held").isFalse();
        assertThat(catchupB.isPaused(subscriptionId)).as("the new subscription is paused").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the new subscription runs").isTrue();
        // And it delivers what is written after it started
        boolean started = newSubscription.waitUntilStarted(Duration.ofSeconds(10));
        if (!started) {
            printTheStateOf(catchupB, subscriptionId, recordOfTheNewSubscribe);
        }
        assertThat(started).as("the new subscription started").isTrue();
        append("afterTheSubscribe", 4);
        try {
            await("the new subscription delivers what was written after it started").atMost(10, SECONDS)
                    .untilAsserted(() -> assertThat(receivedByNew).contains("afterTheSubscribe"));
        } catch (Throwable timedOut) {
            printTheStateOf(catchupB, subscriptionId, recordOfTheNewSubscribe);
            throw timedOut;
        }
        // And a pause of it succeeds and pauses it
        assertThatCode(() -> catchupB.pauseSubscription(subscriptionId)).as("the pause of the new subscription").doesNotThrowAnyException();
        assertThat(catchupB.isPaused(subscriptionId)).as("the new subscription is paused after the pause").isTrue();
        assertThat(receivedByB).as("what the cancelled subscription received").doesNotContain("afterTheSubscribe");
    }

    // The subscription is resumed at the present from another thread, which returns once it waits for the action of the replay it holds
    private CompletableFuture<Subscription> resumeAtThePresentFromAnotherThread() {
        RepositionableSubscriptions found = RepositionableSubscriptions.findIn(catchupB).orElseThrow();
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        AtomicReference<Thread> repositioningThread = new AtomicReference<>();
        CompletableFuture<Subscription> repositioning = CompletableFuture.supplyAsync(() -> {
            repositioningThread.set(Thread.currentThread());
            return found.resumeSubscription(subscriptionId, StartAt.checkpoint(present));
        });
        awaitParkedIn(repositioning, repositioningThread, "awaitTheActions");
        return repositioning;
    }

    @Test
    void a_standalone_catch_up_over_a_live_delegate_that_cannot_be_repositioned_is_not_found_as_repositionable() throws Exception {
        // Given B's live delegate has no way to be resumed at a position
        givenTwoNodes(DelegatingModel::new);

        // When a repositionable model is looked for through B
        Optional<RepositionableSubscriptions> found = RepositionableSubscriptions.findIn(catchupB);

        // Then none is found
        assertThat(found).as("the repositionable model found for B").isEmpty();
    }

    @Test
    void a_resume_at_a_position_directly_on_a_standalone_catch_up_over_a_live_delegate_that_cannot_be_repositioned_is_refused_naming_that_delegate() throws Exception {
        // Given B's live delegate has no way to be resumed at a position
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)), DelegatingModel::new);
        assertThat(catchupB).as("B").isInstanceOf(RepositionableSubscriptions.class);

        // When B is resumed at a position, then the resume is refused
        assertThatThrownBy(() -> ((RepositionableSubscriptions) catchupB).resumeSubscription(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(1))))
                .as("the resume at a position of a subscription whose live delegate cannot be repositioned")
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(DelegatingModel.class.getSimpleName());
        // And the subscription is as it was
        assertThat(catchupB.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(receivedByB).as("what the action received").isEmpty();
    }

    @Test
    void a_resume_of_a_stopped_model_that_cannot_get_the_claim_of_the_subscription_says_the_model_was_started_and_leaves_the_subscription_paused() throws Exception {
        // Given a subscription on a stopped model, and another call that holds the claim of the subscription for longer than a call waits
        givenTwoNodes(durable -> durable);
        append("h1", 0);
        catchupB.subscribe(subscriptionId, StartAt.subscriptionModelDefault(), event -> receivedByB.add(nameOf(event)));
        await("the live delegate runs the subscription").atMost(10, SECONDS).until(() -> liveOfB.isRunning(subscriptionId));
        catchupB.stop();
        assertThat(liveOfB.isRunning()).as("the live delegate runs before the resume").isFalse();
        holdTheClaimOf(subscriptionId);

        // When the subscription is resumed
        Throwable resume = catchThrowable(() -> catchupB.resumeSubscription(subscriptionId));

        // Then the resume fails with IllegalStateException that says the model was started, not that nothing was changed
        assertThat(resume).as("the resume").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(subscriptionId).hasMessageContaining("started").hasMessageNotContaining("Nothing was changed");
        // And the model is started, with the subscription not resumed
        assertThat(liveOfB.isRunning()).as("the live delegate runs after the resume").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        // And it logs the same at ERROR
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR for the subscription")
                .anyMatch(message -> message.contains("10000 ms") && message.contains("started"));
        // And once the other call returns, a resume resumes the subscription
        releaseTheClaim.countDown();
        catchupB.resumeSubscription(subscriptionId);
        append("afterResume", 4);
        await("B delivers what is written after the resume").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterResume"));
    }

    @Test
    void a_start_that_resumes_and_cannot_get_the_claim_of_a_parked_replay_says_the_model_was_started_and_still_resumes_the_other_subscriptions() throws Exception {
        // Given B's resume replay of one subscription is parked by a stop, with another call holding its claim for longer than a call waits
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        CopyOnWriteArrayList<String> receivedByOther = new CopyOnWriteArrayList<>();
        String other = subscriptionId + "-other";
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)));
        catchupB.subscribePaused(other, null, StartAt.subscriptionModelDefault(), event -> receivedByOther.add(nameOf(event)));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        catchupB.stop();
        assertThat(catchupB.isPaused(subscriptionId)).as("the replay is held").isTrue();
        holdTheClaimOf(subscriptionId);

        // When the model is started with the subscriptions resumed
        Throwable start = catchThrowable(() -> catchupB.start(true));
        append("afterStart", 4);

        // Then the start fails with IllegalStateException that says the model was started, not that nothing was changed
        // And the model is started, with the other subscription resumed
        assertSoftly(softly -> {
            softly.assertThat(start).as("the start").isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(subscriptionId).hasMessageContaining("started").hasMessageNotContaining("Nothing was changed");
            softly.assertThat(liveOfB.isRunning()).as("the live delegate runs after the start").isTrue();
            softly.assertThat(liveOfB.isRunning(other)).as("the other subscription runs after the start").isTrue();
        });
        // And the other subscription delivers what is written after the start
        await("the other subscription delivers what is written after the start").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByOther).contains("afterStart"));
        // And the parked replay delivered nothing more, but runs when it is resumed once the other call has returned
        assertThat(receivedByB).as("what the action of the parked replay received").containsExactly("h2");
        releaseTheClaim.countDown();
        releaseH2.countDown();
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers the rest of the history").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
    }

    @Test
    void a_start_that_resumes_and_cannot_get_the_claim_of_a_replay_held_by_a_pause_says_the_replay_was_not_run_again_without_blaming_a_stop() throws Exception {
        // Given B's resume replay is held by a pause during the replay, with no stop, and another call holds its claim for longer than a call waits
        CountDownLatch bIsStalled = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h3", bIsStalled, releaseB));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(bIsStalled.await(10, SECONDS)).as("B's replay reaches h3").isTrue();
        catchupB.pauseSubscription(subscriptionId);
        releaseB.countDown();
        await("the replay is held by the pause").atMost(10, SECONDS).until(() -> catchupB.hasParkedReplay(subscriptionId));
        holdTheClaimOf(subscriptionId);

        // When the model is started with the subscriptions resumed
        Throwable start = catchThrowable(() -> catchupB.start(true));

        // Then the start fails with IllegalStateException that says the replay held for the subscription wasn't run again, and doesn't blame a stop
        assertThat(start).as("the start").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(subscriptionId)
                .hasMessageContaining("The catch-up replay held for the subscription wasn't run again")
                .hasMessageNotContaining("its stop");
        // And the replay runs when it is resumed once the other call has returned
        releaseTheClaim.countDown();
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers the history after the stored position").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
    }

    @Test
    void a_cancel_that_comes_while_the_subscription_is_being_made_leaves_nothing_that_replays_for_a_later_subscription_with_the_same_id() throws Exception {
        // Given a history, and a catch-up model whose live delegate holds back the first subscribePaused
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
        durableB = new DurableSubscriptionModel(springModel(), storage);
        HoldingModel holdingModel = new HoldingModel(durableB);
        catchupB = new StreamCatchupSubscriptionModel(holdingModel, eventStore, config);
        CopyOnWriteArrayList<String> receivedByTheCancelledAction = new CopyOnWriteArrayList<>();
        append("h1", 0);
        append("h2", 1);
        append("h3", 2);
        Thread subscribing = Thread.ofPlatform().name("subscribing").start(() ->
                catchupB.subscribePaused(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByTheCancelledAction.add(nameOf(event))));
        assertThat(holdingModel.enteredSubscribePaused.await(10, SECONDS)).as("the live delegate is asked to hold the subscription").isTrue();

        // When the subscription is cancelled while that is still running, off the test thread since the cancel may wait for it
        AtomicReference<Thread> cancellingThread = new AtomicReference<>();
        CompletableFuture<Void> cancelling = CompletableFuture.runAsync(() -> {
            cancellingThread.set(Thread.currentThread());
            catchupB.cancelSubscription(subscriptionId);
        });
        awaitParkedIn(cancelling, cancellingThread, "cancelSubscription");
        holdingModel.releaseSubscribePaused.countDown();
        subscribing.join(10_000);
        assertThat(failureOf(cancelling)).as("the cancel returned without throwing").isNull();

        // And a new subscription with that id is made on the live delegate itself, held paused, with a position stored
        CopyOnWriteArrayList<String> receivedByTheNewAction = new CopyOnWriteArrayList<>();
        durableB.cancelSubscription(subscriptionId);
        durableB.subscribePaused(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByTheNewAction.add(nameOf(event)));
        storage.save(subscriptionId, GlobalCheckpoint.of(1));

        // And it is resumed through the catch-up model
        catchupB.resumeSubscription(subscriptionId);

        // Then the action of the cancelled subscription receives nothing
        await("the cancelled subscription's action receives nothing").during(2, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByTheCancelledAction).isEmpty());
    }

    @Test
    void a_resume_from_a_time_another_catch_up_stored_delivers_an_event_with_an_earlier_time_written_while_the_subscription_was_paused() throws Exception {
        // Given B holds the subscription paused, with nothing stored
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
        catchupA = new StreamCatchupSubscriptionModel(new DurableSubscriptionModel(springModel(), storage), eventStore, config);
        durableB = new DurableSubscriptionModel(springModel(), storage);
        catchupB = new StreamCatchupSubscriptionModel(durableB, eventStore, config);
        appendAt("h1", OffsetDateTime.parse("2026-01-01T00:00:00Z"));
        appendAt("h2", OffsetDateTime.parse("2026-01-01T00:00:01Z"));
        appendAt("h3", OffsetDateTime.parse("2026-01-01T00:00:02Z"));
        catchupB.subscribePaused(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByB.add(nameOf(event)));
        // And A replays by time and stalls in its second event, with the time of the first stored
        AtomicInteger deliveredToA = new AtomicInteger();
        CountDownLatch aIsStalled = new CountDownLatch(1);
        catchupA.subscribe(subscriptionId, StartAtTime.offsetDateTime(OffsetDateTime.parse("2025-12-31T00:00:00Z")), event -> {
            if (deliveredToA.incrementAndGet() > 1) {
                aIsStalled.countDown();
                awaitUninterrupted(releaseA);
            }
        });
        assertThat(aIsStalled.await(10, SECONDS)).as("A's replay reaches its second event").isTrue();
        assertThat(CatchupCheckpoints.isMarkedTime(requireNonNull(storage.read(subscriptionId)))).as("what A's replay stored is the marked time form, since it replays from a time past the beginning of time").isTrue();
        // And an event is written that has a time earlier than the one stored, after the live start A read
        appendAt("late", OffsetDateTime.parse("2025-12-31T12:00:00Z"));

        // When B is resumed, and the replay has handed over to the live subscription
        CatchupSubscription resumed = (CatchupSubscription) catchupB.resumeSubscription(subscriptionId);
        resumed.delegatedSubscription().get(10, SECONDS);
        appendAt("afterResume", OffsetDateTime.parse("2026-01-01T00:00:04Z"));

        // Then everything written while the subscription was paused is delivered, also what has the earlier time
        await("B delivers what is written after the resume").atMost(10, SECONDS).until(() -> receivedByB.contains("afterResume"));
        assertThat(receivedByB).as("what B received").contains("late", "h2", "h3", "afterResume");
    }

    @Test
    void a_resume_of_a_subscription_with_a_bare_time_stored_is_held_and_the_stored_checkpoint_is_left_as_it_was() throws Exception {
        // Given B holds the subscription paused, and a bare time is stored for it
        Checkpoint bareTime = TimeBasedCheckpoint.from(OffsetDateTime.parse("2026-01-01T00:00:00Z"));
        givenBHoldsTheSubscriptionPausedWithStored(bareTime, durable -> durable);

        // When B is resumed
        catchupB.resumeSubscription(subscriptionId);

        // Then the replay is held and refused once, naming the subscription and the way out
        assertTheRefusedReplayIsHeldAndNothingIsStoredOrDelivered(bareTime, "holds no live start", SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT, SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT);
    }

    @Test
    void a_resume_of_a_subscription_with_a_bare_position_above_zero_stored_is_held_and_the_stored_checkpoint_is_left_as_it_was() throws Exception {
        // Given B holds the subscription paused, and a bare position stored by 0.34 or earlier
        Checkpoint barePosition = GlobalCheckpoint.of(2);
        givenBHoldsTheSubscriptionPausedWithStored(barePosition, durable -> durable);

        // When B is resumed
        catchupB.resumeSubscription(subscriptionId);

        // Then the replay is held and refused once, naming the subscription and the way out
        assertTheRefusedReplayIsHeldAndNothingIsStoredOrDelivered(barePosition, "after position 2", SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT, SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT);
        assertThat(errorLog.failures).as("the failure of the held replay").singleElement().asString()
                .contains("If the subscription stores its checkpoint, cancel it first, which deletes that checkpoint. ")
                .doesNotContain("Cancel the subscription first, which deletes the checkpoint stored for it.");
    }

    @Test
    void a_resume_of_a_subscription_whose_stored_live_start_is_lost_is_held_when_the_replay_began_above_the_beginning_and_the_stored_checkpoint_is_left_as_it_was() throws Exception {
        // Given B holds the subscription paused, and a position is stored with a live start the live delegate no longer has, from a replay that began at position 1
        Checkpoint stored = GlobalCheckpoint.of(2, new StringBasedCheckpoint(LiveStartLosingModel.LOST), 1, 3);
        givenBHoldsTheSubscriptionPausedWithStored(stored, LiveStartLosingModel::new);

        // When B is resumed
        catchupB.resumeSubscription(subscriptionId);

        // Then the replay is held and the loss recorded and logged once, instead of replaying again
        await("the replay is held").atMost(10, SECONDS).untilAsserted(() -> assertThat(catchupB.hasParkedReplay(subscriptionId)).isTrue());
        assertThat(catchupB.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("catching up").isFalse();
        String heldLog = MessageFormatter.arrayFormat(HistoryLossMessages.LIVE_START_LOST_LOG, new Object[]{subscriptionId, LiveStartLosingModel.LOST, LiveStartLosingModel.LOST}).getMessage();
        await("the loss is logged once").during(2, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(errorLog.messagesAbout(subscriptionId)).containsExactly(heldLog));
        assertThat(errorLog.thrown).as("the throwable of the held replay").singleElement().isInstanceOf(CatchupCannotResumeException.class);
        assertThat(errorLog.failures).as("the failure of the held replay").singleElement().asString()
                .contains(subscriptionId).contains("from the beginning again")
                .contains("If the subscription stores its checkpoint, cancel it first, which deletes that checkpoint. ")
                .doesNotContain("Cancel the subscription first, which deletes the checkpoint stored for it.")
                .contains(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .doesNotContain(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT);
        assertThat(storage.read(subscriptionId)).as("the stored checkpoint").isNotNull().extracting(Checkpoint::asString).isEqualTo(stored.asString());
        assertThat(receivedByB).as("delivered").isEmpty();
    }

    @Test
    void a_resume_of_a_subscription_whose_stored_live_start_is_lost_replays_again_from_the_beginning_when_the_replay_began_at_position_zero() throws Exception {
        // Given B holds the subscription paused, and a position is stored with a live start the live delegate no longer has, from a replay that began at the beginning
        Checkpoint stored = GlobalCheckpoint.of(2, new StringBasedCheckpoint(LiveStartLosingModel.LOST), 0, 3);
        givenBHoldsTheSubscriptionPausedWithStored(stored, LiveStartLosingModel::new);

        // When B is resumed
        catchupB.resumeSubscription(subscriptionId);
        append("afterResume", 4);

        // Then the whole history is delivered again and the subscription runs
        await("B delivers the whole history and what is written after the resume").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h1", "h2", "h3", "afterResume"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
    }

    @Test
    void a_resume_replay_whose_handover_fails_reading_the_storage_is_run_again_and_the_subscription_goes_live() throws Exception {
        // Given the storage fails the first read the handover of the resume replay makes
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        storage.failTheNextHandoverReads(1);

        // When B is resumed
        catchupB.resumeSubscription(subscriptionId);

        // Then the history after the stored position is delivered
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3"));
        // And the handover is tried again, so the subscription goes live and delivers what was written after the history it replayed
        append("afterRetry", 4);
        await("B delivers what is written after the handover failed").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterBRegistered", "afterRetry"));
        assertThat(storage.handoverReadFailures.get()).as("the read in the handover failed once").isEqualTo(1);
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        // And the failure is logged at ERROR
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").isNotEmpty();
    }

    @Test
    void a_resume_replay_whose_live_delegate_fails_to_resume_is_run_again_and_the_subscription_goes_live() throws Exception {
        // Given the live delegate fails the first resume
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        liveOfB.failTheNextResumes(1);

        // When B is resumed
        catchupB.resumeSubscription(subscriptionId);

        // Then the history after the stored position is delivered
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3"));
        // And the handover is tried again, so the subscription goes live and delivers what was written after the history it replayed
        append("afterRetry", 4);
        await("B delivers what is written after the resume failed").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterBRegistered", "afterRetry"));
        assertThat(liveOfB.resumeFailures.get()).as("the resume of the live delegate failed once").isEqualTo(1);
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        // And the failure is logged at ERROR
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").isNotEmpty();
    }

    @Test
    void a_pause_while_a_failed_resume_replay_waits_to_run_again_holds_it_until_the_subscription_is_resumed() throws Exception {
        // Given the event store fails every read of the resume replay, so it waits to run again
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        // And it has failed often enough for the wait before the next run to last about two seconds
        await("the replay is run again after it failed").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(6));
        Thread replayThread = requireNonNull(readerOfB.lastFailedOn, "the thread the last read failed on");
        awaitAsleep(replayThread);

        // When the subscription is paused, and the event store would serve a replay that ran now
        assertThatCode(() -> catchupB.pauseSubscription(subscriptionId)).as("the pause").doesNotThrowAnyException();
        boolean pausedAtOnce = catchupB.isPaused(subscriptionId);
        boolean catchingUpAtOnce = catchupB.isCatchingUp(subscriptionId);
        readerOfB.failTheNext(0);

        // Then the replay is held at once, not left to be held when the wait ends
        assertThat(pausedAtOnce).as("the subscription is paused right after the pause returned").isTrue();
        assertThat(catchingUpAtOnce).as("the replay is held right after the pause returned, not waiting to run again").isFalse();
        // And the subscription is paused, and the replay does not run again
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused after the pause returned").isTrue();
        awaitEnded(replayThread);
        await("nothing is delivered while the subscription is paused").during(3, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).isEmpty());
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay is not running").isFalse();

        // And a later resume delivers the history
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
    }

    @Test
    void a_stop_and_a_start_without_resuming_while_a_failed_resume_replay_waits_to_run_again_leave_it_held_until_a_start_that_resumes() throws Exception {
        // Given the event store fails every read of the resume replay, so it waits to run again
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        await("the replay is run again after it failed").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(3));

        Thread replayThread = requireNonNull(readerOfB.lastFailedOn, "the thread the last read failed on");

        // When B is stopped and started again without resuming, and the event store would serve a replay that ran now
        catchupB.stop();
        catchupB.start(false);
        readerOfB.failTheNext(0);

        // Then the replay does not run, and the subscription is paused
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused after the start").isTrue();
        awaitEnded(replayThread);
        await("nothing is delivered while the replay is held").during(3, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).isEmpty());

        // And a start that resumes runs it
        catchupB.start(true);
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the start that resumes").isFalse();
    }

    @Test
    void a_start_that_fails_listing_the_replays_a_resume_runs_stops_the_model_again_as_a_start_whose_live_delegate_fails_does() throws Exception {
        // Given B is stopped, holds a subscription paused, and its live delegate fails the first time it is asked if one is paused
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        catchupB.stop();
        liveOfB.failTheNextIsPausedOn(Thread.currentThread());

        // When B is started, resuming what it holds paused, then the start fails
        assertThatThrownBy(() -> catchupB.start(true))
                .as("the start")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(ScriptedLiveModel.UNAVAILABLE);

        // Then a replay of a subscription made afterwards is held, as in a stopped model
        String laterId = UUID.randomUUID().toString();
        CopyOnWriteArrayList<String> receivedByLater = new CopyOnWriteArrayList<>();
        catchupB.subscribe(laterId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> receivedByLater.add(nameOf(event)));
        assertThat(catchupB.isPaused(laterId)).as("the subscription made after the failed start is paused").isTrue();
        await("nothing is delivered to the subscription made after the failed start").during(2, SECONDS).atMost(5, SECONDS)
                .untilAsserted(() -> assertThat(receivedByLater).isEmpty());

        // And a start that succeeds runs both replays
        catchupB.start(true);
        await("B delivers the history of both subscriptions").atMost(10, SECONDS).untilAsserted(() -> {
            assertThat(receivedByLater).contains("h3");
            assertThat(receivedByB).as("the history after the stored position").contains("h2", "h3", "afterBRegistered");
        });
    }

    @Test
    void a_duplicate_live_subscribe_that_fails_leaves_the_subscription_replaying_from_the_position_another_node_stored_on_resume() throws Exception {
        aFailedDuplicateSubscribeLeavesTheSubscriptionReplayingOnResume(StartAt.subscriptionModelDefault());
    }

    @Test
    void a_duplicate_catch_up_subscribe_that_fails_leaves_the_subscription_replaying_from_the_position_another_node_stored_on_resume() throws Exception {
        aFailedDuplicateSubscribeLeavesTheSubscriptionReplayingOnResume(StartAt.checkpoint(GlobalCheckpoint.of(0)));
    }

    private void aFailedDuplicateSubscribeLeavesTheSubscriptionReplayingOnResume(StartAt duplicateStartAt) throws Exception {
        // Given B runs the subscription live, after the history was written
        givenTwoNodes(durable -> durable);
        append("h1", 0);
        append("h2", 1);
        append("h3", 2);
        catchupB.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByB.add(nameOf(event)));

        // When the id is subscribed again, which the live delegate refuses
        CopyOnWriteArrayList<String> receivedByDuplicate = new CopyOnWriteArrayList<>();
        assertThatThrownBy(() -> catchupB.subscribe(subscriptionId, null, duplicateStartAt, event -> receivedByDuplicate.add(nameOf(event))))
                .as("the second subscribe of an id that runs")
                .isInstanceOf(DuplicateSubscriptionIdException.class);
        // And the subscription is paused, and another node stores a position for it
        catchupB.pauseSubscription(subscriptionId);
        anotherNodeStoresAPosition();
        append("afterBRegistered", 3);

        // And B is resumed
        catchupB.resumeSubscription(subscriptionId);

        // Then the history after the stored position is delivered to the first subscription
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(receivedByDuplicate).as("what the refused subscription received").isEmpty();
    }

    @Test
    void a_duplicate_subscribe_while_the_resume_replay_runs_is_refused_and_the_replay_still_hands_over() throws Exception {
        // Given B's resume replay has delivered h3 and stays in the action
        CountDownLatch bIsStalled = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h3", bIsStalled, releaseB));
        CatchupSubscription resumed = (CatchupSubscription) catchupB.resumeSubscription(subscriptionId);
        assertThat(bIsStalled.await(10, SECONDS)).as("B's replay reaches h3").isTrue();

        // When the id is subscribed again
        CopyOnWriteArrayList<String> receivedByDuplicate = new CopyOnWriteArrayList<>();
        assertThatThrownBy(() -> catchupB.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByDuplicate.add(nameOf(event))))
                .as("the second subscribe of an id whose resume replay runs")
                .isInstanceOf(DuplicateSubscriptionIdException.class);

        // Then the replay hands over, and the subscription goes live
        releaseB.countDown();
        resumed.delegatedSubscription().get(10, SECONDS);
        append("afterHandover", 4);
        await("B delivers what is written after the handover").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterHandover"));
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(receivedByDuplicate).as("what the refused subscription received").isEmpty();
    }

    @Test
    void a_start_that_resumes_does_not_fail_when_the_replay_it_ran_again_hands_over_before_it_resumes_that_subscription() throws Exception {
        // Given a resume replay that failed and was held by a stop
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        await("the replay is run again after it failed").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(2));
        catchupB.stop();
        readerOfB.failTheNext(0);
        // And a start that resumes has listed the subscription the live delegate holds paused, and waits
        CompletableFuture<Void> starting = new CompletableFuture<>();
        Thread starter = Thread.ofPlatform().name("start-with-resume").unstarted(() -> {
            try {
                catchupB.start(true);
                starting.complete(null);
            } catch (Throwable e) {
                starting.completeExceptionally(e);
            }
        });
        liveOfB.holdTheListingOn(starter);
        starter.start();
        assertThat(liveOfB.listed.await(10, SECONDS)).as("the start has listed what the live delegate holds paused").isTrue();

        // When the replay the start ran again has handed over
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        await("the live delegate runs the subscription").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(liveOfB.isRunning(subscriptionId)).isTrue());
        liveOfB.releaseTheListing();

        // Then the start returns without failing
        assertThat(failureOf(starting)).as("the start that resumes").isNull();
        // And the subscription runs
        append("afterStart", 4);
        await("B delivers what is written after the start").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterStart"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
    }

    @Test
    void a_stop_that_comes_right_after_a_failed_resume_handover_gave_up_the_lock_holds_the_replay_until_a_start_that_resumes() throws Exception {
        // Given the storage fails the first read the handover of the resume replay makes, and the replay thread
        // is descheduled right after it has given up the handover lock
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        GapLock gapLock = new GapLock(storage);
        plantHandoverLock(catchupB, subscriptionId, gapLock);
        storage.failTheNextHandoverReads(1);
        gapLock.armed = true;
        catchupB.resumeSubscription(subscriptionId);
        assertThat(gapLock.inGap.await(10, SECONDS)).as("the handover failed and the replay thread gave up the lock").isTrue();

        // When the model is stopped in that gap
        Throwable stopFailure = catchThrowable(() -> catchupB.stop());
        boolean pausedInTheGap = catchupB.isPaused(subscriptionId);
        boolean catchingUpInTheGap = catchupB.isCatchingUp(subscriptionId);
        gapLock.leaveGap.countDown();

        // Then the stop returned without failing
        assertThat(stopFailure).as("the stop returned without throwing").isNull();
        // And the replay is held, so the subscription is paused and not catching up
        assertThat(pausedInTheGap).as("the subscription is paused after the stop returned").isTrue();
        assertThat(catchingUpInTheGap).as("the replay is held after the stop returned").isFalse();
        // And it stays held, so what is written after the stop is not delivered, once the replay thread left the gap
        append("afterStop", 4);
        await("nothing written after the stop reaches B while the replay is held").during(3, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterStop"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is still paused").isTrue();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay does not run").isFalse();

        // And a start that resumes delivers the history and what was written after the stop
        catchupB.start(true);
        await("B delivers what was written after the stop").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterStop"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the start that resumes").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the start that resumes").isTrue();
        assertThat(storage.handoverReadFailures.get()).as("the read in the handover failed once").isEqualTo(1);
    }

    @Test
    void a_cancel_that_comes_right_after_a_failed_resume_handover_gave_up_the_lock_ends_the_replay_and_the_id_can_be_subscribed_again() throws Exception {
        // Given the storage fails the first read the handover of the resume replay makes, and the replay thread
        // is descheduled right after it has given up the handover lock
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        GapLock gapLock = new GapLock(storage);
        plantHandoverLock(catchupB, subscriptionId, gapLock);
        storage.failTheNextHandoverReads(1);
        gapLock.armed = true;
        catchupB.resumeSubscription(subscriptionId);
        assertThat(gapLock.inGap.await(10, SECONDS)).as("the handover failed and the replay thread gave up the lock").isTrue();

        // When the subscription is cancelled in that gap
        Throwable cancelFailure = catchThrowable(() -> catchupB.cancelSubscription(subscriptionId));
        gapLock.leaveGap.countDown();

        // Then the cancel returned without failing
        assertThat(cancelFailure).as("the cancel returned without throwing").isNull();
        // And the replay does not run again, so what is written after the cancel is not delivered, and nothing is left running or paused
        append("afterCancel", 4);
        await("nothing written after the cancel reaches B").during(3, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterCancel"));
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay does not run").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription does not run").isFalse();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(storage.handoverReadFailures.get()).as("the read in the handover failed once").isEqualTo(1);

        // And the id can be subscribed again, and the new subscription delivers
        CopyOnWriteArrayList<String> receivedByNew = new CopyOnWriteArrayList<>();
        catchupB.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> receivedByNew.add(nameOf(event)));
        await("the new subscription delivers the history and what was written after the cancel").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByNew).contains("h1", "h2", "h3", "afterCancel"));
        assertThat(receivedByB).as("what the cancelled subscription received").doesNotContain("afterCancel");
    }

    @Test
    void a_replay_thread_that_is_interrupted_while_a_failed_resume_replay_waits_to_run_again_holds_the_replay_and_logs_it_until_the_subscription_is_resumed() throws Exception {
        // Given the event store fails every read of the resume replay, so it waits to run again
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        // And it has failed often enough for the wait before the next run to last about two seconds
        await("the replay is run again after it failed").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(6));
        Thread replayThread = requireNonNull(readerOfB.lastFailedOn, "the thread the last read failed on");
        awaitAsleep(replayThread);
        assertThat(replayThread.getName()).as("the thread that waits to run again").startsWith(REPLAY_THREAD_PREFIX);

        // When that thread is interrupted while it waits, and the event store would serve a replay that ran now
        replayThread.interrupt();
        readerOfB.failTheNext(0);

        // Then the replay is held and the interruption is logged at ERROR
        await("the interruption is logged").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(errorLog.messagesAbout(subscriptionId))
                        .filteredOn(message -> message.contains("was interrupted while it waited to run again"))
                        .hasSize(1));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay is held, not waiting to run again").isFalse();
        awaitEnded(replayThread);
        await("nothing is delivered while the replay is held").during(3, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).isEmpty());

        // And a resume runs it and delivers the history
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running after the resume").isTrue();
    }

    @Test
    void a_subscribe_for_the_id_while_a_failed_resume_replay_waits_to_run_again_is_refused_and_the_replay_still_hands_over() throws Exception {
        // Given the event store fails every read of the resume replay, so it waits to run again
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        await("the replay is run again after it failed").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(3));

        // When the id is subscribed again
        CopyOnWriteArrayList<String> receivedByDuplicate = new CopyOnWriteArrayList<>();
        assertSubscribingTheIdAgainIsRefused(receivedByDuplicate);

        // Then the replay still hands over once the event store serves it
        readerOfB.failTheNext(0);
        await("B delivers the history after the stored position").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        await("the subscription runs").atMost(10, SECONDS).untilAsserted(() -> assertThat(catchupB.isRunning(subscriptionId)).isTrue());
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
        assertThat(receivedByDuplicate).as("what the refused subscriptions received").isEmpty();
    }

    @Test
    void a_subscribe_for_the_id_while_a_failed_resume_replay_is_held_by_a_pause_is_refused_and_a_resume_still_runs_the_replay() throws Exception {
        // Given the event store fails every read of the resume replay, and a pause holds it
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        await("the replay is run again after it failed").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(3));
        catchupB.pauseSubscription(subscriptionId);
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("the replay is held").isFalse();

        // When the id is subscribed again
        CopyOnWriteArrayList<String> receivedByDuplicate = new CopyOnWriteArrayList<>();
        assertSubscribingTheIdAgainIsRefused(receivedByDuplicate);

        // Then the replay is still held, and a resume runs it
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is still paused").isTrue();
        readerOfB.failTheNext(0);
        catchupB.resumeSubscription(subscriptionId);
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        assertThat(receivedByDuplicate).as("what the refused subscriptions received").isEmpty();
    }

    @Test
    void a_subscribe_for_the_id_while_a_failed_resume_replay_is_held_by_a_stop_is_refused_and_a_start_that_resumes_still_runs_the_replay() throws Exception {
        // Given the event store fails every read of the resume replay, and a stop holds it
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        readerOfB.failTheNext(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        await("the replay is run again after it failed").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(readerOfB.failures.get()).isGreaterThanOrEqualTo(3));
        catchupB.stop();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();

        // When the id is subscribed again
        CopyOnWriteArrayList<String> receivedByDuplicate = new CopyOnWriteArrayList<>();
        assertSubscribingTheIdAgainIsRefused(receivedByDuplicate);

        // Then the replay is still held, and a start that resumes runs it
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is still paused").isTrue();
        readerOfB.failTheNext(0);
        catchupB.start(true);
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the start that resumes").isFalse();
        assertThat(receivedByDuplicate).as("what the refused subscriptions received").isEmpty();
    }

    @Test
    void a_resume_through_a_manual_start_model_that_failed_starting_the_catch_up_model_is_retried_without_subscribing_again() throws Exception {
        // Given a manual start model over the catch-up model, with a subscription registered and the model stopped
        givenTwoNodes(durable -> durable);
        ManualStartSubscriptionModel manualStart = ManualStartSubscriptionModel.stoppedByDefault(catchupB);
        append("h1", 0);
        append("h2", 1);
        manualStart.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> receivedByB.add(nameOf(event)));
        manualStart.stop();
        // And the live delegate fails the start the first resume makes
        liveOfB.failTheNextStart();
        assertThatThrownBy(() -> manualStart.resumeSubscription(subscriptionId))
                .as("the first resume")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(ScriptedLiveModel.UNAVAILABLE);

        // When the subscription is resumed again
        Throwable retryFailure = catchThrowable(() -> manualStart.resumeSubscription(subscriptionId));

        // Then the retry went through without a second subscribe being refused
        assertThat(retryFailure).as("the retry").isNull();
        // And the subscription receives the history, then what is written after the retry
        await("B delivers the history").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h1", "h2"));
        append("afterRetry", 2);
        await("B delivers what is written after the retry").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterRetry"));
        assertThat(manualStart.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(manualStart.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    @Test
    void a_resume_that_comes_after_a_pause_during_a_replay_a_subscribe_started_returns_without_failing_and_the_subscription_runs() throws Exception {
        // Given a replay a subscribe started is blocked in the action on h1
        givenTwoNodes(durable -> durable);
        append("h1", 0);
        append("h2", 1);
        CountDownLatch inH1 = new CountDownLatch(1);
        CountDownLatch releaseH1 = new CountDownLatch(1);
        Subscription subscription = catchupB.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), recording("h1", inH1, releaseH1));
        assertThat(inH1.await(10, SECONDS)).as("B's replay reaches h1").isTrue();

        // When the subscription is paused and then resumed during the replay
        catchupB.pauseSubscription(subscriptionId);
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused after the pause").isTrue();
        Throwable resumeFailure = catchThrowable(() -> catchupB.resumeSubscription(subscriptionId));
        releaseH1.countDown();

        // Then the resume returned without failing, and the subscription is not paused
        assertThat(resumeFailure).as("the resume during the replay").isNull();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused after the resume").isFalse();
        // And the subscription receives the history, then what is written after the replay
        ((CatchupSubscription) subscription).delegatedSubscription().get(10, SECONDS);
        append("afterResume", 3);
        await("B delivers the history and what is written after the replay").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h1", "h2", "afterResume"));
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
    }

    @Test
    void a_start_that_resumes_still_resumes_the_other_subscriptions_when_resuming_one_of_them_throws_an_error() throws Exception {
        // Given B holds three subscriptions paused, one of which replays from the position another node stored
        String firstOther = subscriptionId + "-first";
        String secondOther = subscriptionId + "-second";
        CopyOnWriteArrayList<String> receivedByOthers = new CopyOnWriteArrayList<>();
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        catchupB.subscribePaused(firstOther, null, StartAt.subscriptionModelDefault(), event -> receivedByOthers.add(nameOf(event)));
        catchupB.subscribePaused(secondOther, null, StartAt.subscriptionModelDefault(), event -> receivedByOthers.add(nameOf(event)));
        catchupB.stop();
        // And the live delegate throws an error for the first subscription the start resumes through it
        AssertionError error = new AssertionError("The live delegate broke");
        liveOfB.throwOnTheNextResumeOn(Thread.currentThread(), error);

        // When B is started with the subscriptions resumed
        Throwable start = catchThrowable(() -> catchupB.start(true));
        append("afterStart", 4);

        // Then the error reaches the caller
        assertThat(start).as("the start").isSameAs(error);
        // And the subscription that replays is resumed
        await("B delivers the history after the stored position").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h2", "h3", "afterBRegistered", "afterStart"));
        // And the subscription the error did not hit is resumed, so one of the two others runs
        await("the subscription the error did not hit delivers what is written after the start").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByOthers).contains("afterStart"));
        assertThat(Stream.of(firstOther, secondOther).filter(liveOfB::isRunning).count()).as("the subscriptions of the two others that run after the start").isEqualTo(1);
        assertThat(liveOfB.resumeFailures.get()).as("the resumes of the live delegate that threw").isEqualTo(1);
    }

    @Test
    void a_pause_during_a_replay_a_subscribe_started_does_not_come_back_when_the_handover_after_the_resume_fails_so_the_subscription_does_not_read_as_paused() throws Exception {
        // Given a pause held a replay a subscribe started, and the live delegate failed the handover of the replay the resume ran again
        givenAPauseHeldASubscribeReplayWhoseHandoverFailedOnceResumed();

        // When the subscription is asked about
        boolean paused = catchupB.isPaused(subscriptionId);

        // Then it does not read as paused
        assertThat(paused).as("the subscription reads as paused after the handover failed").isFalse();
    }

    @Test
    void a_subscribe_for_the_id_after_the_replay_a_pause_held_failed_to_hand_over_once_resumed_is_not_held_paused_by_that_pause() throws Exception {
        // Given a pause held a replay a subscribe started, and the live delegate failed the handover of the replay the resume ran again
        givenAPauseHeldASubscribeReplayWhoseHandoverFailedOnceResumed();

        // When the id is subscribed again, and an event is written
        CopyOnWriteArrayList<String> received2 = new CopyOnWriteArrayList<>();
        catchupB.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> received2.add(nameOf(event)));
        append("live", 5);

        // Then the new subscription delivers it
        await("the second subscription delivers what is written after it was made").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(received2).as("delivered to the second subscription").contains("live"));
        assertThat(catchupB.isPaused(subscriptionId)).as("the new subscription is not paused").isFalse();
    }

    // The replay a subscribe started is in the action on h1 when the pause holds it. The resume runs it again, and it
    // hands over to a live delegate whose first subscribe throws
    private void givenAPauseHeldASubscribeReplayWhoseHandoverFailedOnceResumed() throws Exception {
        givenTwoNodes(SubscribeFailingModel::new);
        append("h1", 0);
        append("h2", 1);
        CountDownLatch inH1 = new CountDownLatch(1);
        CountDownLatch releaseH1 = new CountDownLatch(1);
        catchupB.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), recording("h1", inH1, releaseH1));
        assertThat(inH1.await(10, SECONDS)).as("B's replay reaches h1").isTrue();
        CompletableFuture<Void> paused = CompletableFuture.runAsync(() -> catchupB.pauseSubscription(subscriptionId));
        await("the pause holds B's replay").atMost(10, SECONDS).until(() -> catchupB.isPaused(subscriptionId));
        releaseH1.countDown();
        paused.get(10, SECONDS);
        assertThat(errorLog.messagesAbout(subscriptionId)).as("window: what was logged at ERROR before the resume, so the held replay did not hand over").isEmpty();
        catchupB.resumeSubscription(subscriptionId);
        await("the handover is logged as one that did not go live").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR").anyMatch(message -> message.contains("did not go live")));
    }

    @Test
    void a_resume_after_a_cancel_that_came_while_the_resume_replay_was_in_the_action_is_refused_as_for_an_id_that_was_never_subscribed() throws Exception {
        // Given B's resume replay is in the action, blocked on h2
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h2", inH2, releaseH2));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        Throwable neverSubscribed = catchThrowable(() -> catchupB.resumeSubscription(subscriptionId + "-never-subscribed"));
        assertThat(neverSubscribed).as("a resume of an id that was never subscribed").isNotNull();

        // When the subscription is cancelled while the replay is in the action, and then resumed
        catchupB.cancelSubscription(subscriptionId);
        Throwable resume = catchThrowable(() -> catchupB.resumeSubscription(subscriptionId));
        releaseH2.countDown();

        // Then the resume fails as the resume of an id that was never subscribed does
        assertThat(resume).as("the resume after the cancel").isInstanceOf(neverSubscribed.getClass());
        // And the cancelled replay delivers nothing more once its action returns
        await("the cancelled replay delivers nothing more").during(1, SECONDS).atMost(5, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).as("what the action received").containsExactly("h2"));
    }

    @Test
    void a_resume_after_a_stop_and_a_failed_cancel_does_not_run_the_action_while_the_cancelled_resume_replay_is_still_in_it() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the cancel while holding the subscription paused
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the model is stopped, the cancel fails, and the subscription is resumed
        catchupB.stop();
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        catchupB.resumeSubscription(subscriptionId);

        // Then the new replay doesn't run the action while the cancelled replay is in it
        assertTheNewReplayWaitsForTheCancelledReplayInTheAction(maxInAction, releaseH2);
    }

    @Test
    void a_resume_after_a_failed_cancel_and_a_stop_does_not_run_the_action_while_the_cancelled_resume_replay_is_still_in_it() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the cancel while holding the subscription paused
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the cancel fails, the model is stopped, and the subscription is resumed
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        catchupB.stop();
        catchupB.resumeSubscription(subscriptionId);

        // Then the new replay doesn't run the action while the cancelled replay is in it
        assertTheNewReplayWaitsForTheCancelledReplayInTheAction(maxInAction, releaseH2);
    }

    @Test
    void a_resume_at_a_position_after_a_failed_cancel_and_a_stop_waits_for_the_cancelled_resume_replay_to_leave_the_action() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the cancel while holding the subscription paused
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the cancel fails, the model is stopped and started, and the subscription is resumed at the present from another thread
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        catchupB.stop();
        catchupB.start(false);
        CompletableFuture<Subscription> repositioning = resumeAtThePresentFromAnotherThread();
        append("duringTheHold", 4);

        // Then the resume does not return, and the action is not called again, while the cancelled replay is in it
        assertTheCallWaitsForTheCancelledReplayInTheAction(repositioning, maxInAction);
        // And once the cancelled replay has left the action, the resume returns and the subscription runs
        assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(repositioning, maxInAction, releaseH2);
    }

    @Test
    void a_resume_at_a_position_after_a_stop_and_a_failed_cancel_waits_for_the_cancelled_resume_replay_to_leave_the_action() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the cancel while holding the subscription paused
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the model is stopped, the cancel fails, the model is started, and the subscription is resumed at the present from another thread
        catchupB.stop();
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        catchupB.start(false);
        CompletableFuture<Subscription> repositioning = resumeAtThePresentFromAnotherThread();
        append("duringTheHold", 4);

        // Then the resume does not return, and the action is not called again, while the cancelled replay is in it
        assertTheCallWaitsForTheCancelledReplayInTheAction(repositioning, maxInAction);
        // And once the cancelled replay has left the action, the resume returns and the subscription runs
        assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(repositioning, maxInAction, releaseH2);
    }

    @Test
    void a_resume_that_does_not_replay_because_the_stored_position_is_gone_waits_for_the_cancelled_resume_replay_to_leave_the_action() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the cancel while holding the subscription paused
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the model is stopped, the cancel fails, and the position stored for the subscription is gone, so the resume has nothing to replay from
        catchupB.stop();
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        storage.delete(subscriptionId);
        CompletableFuture<Subscription> resuming = callFromAnotherThreadUntilItWaitsIn(() -> catchupB.resumeSubscription(subscriptionId), "awaitTheCancelledReplay");
        append("duringTheHold", 4);

        // Then the resume does not return, and the live delegate does not call the action, while the cancelled replay is in it
        assertTheCallWaitsForTheCancelledReplayInTheAction(resuming, maxInAction);
        // And once the cancelled replay has left the action, the resume returns and the subscription runs
        assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(resuming, maxInAction, releaseH2);
    }

    @Test
    void a_start_that_resumes_does_not_let_the_live_delegate_resume_a_subscription_whose_cancelled_resume_replay_is_still_in_the_action() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, and the live delegate fails the cancel while holding the subscription paused
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the cancel fails, the model is stopped, the position stored for the subscription is gone, and the model is started with the subscriptions resumed
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        catchupB.stop();
        storage.delete(subscriptionId);
        CompletableFuture<Void> starting = callFromAnotherThreadUntilItWaitsIn(() -> {
            catchupB.start(true);
            return null;
        }, "awaitTheCancelledReplay");
        append("duringTheHold", 4);

        // Then the start does not return, and the live delegate does not call the action, while the cancelled replay is in it
        assertTheCallWaitsForTheCancelledReplayInTheAction(starting, maxInAction);
        // And once the cancelled replay has left the action, the start returns and the subscription runs
        assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(starting, maxInAction, releaseH2);
    }

    @Test
    void a_resume_at_a_position_from_inside_the_action_of_a_cancelled_resume_replay_that_a_stop_took_away_throws_at_once_and_changes_nothing() throws Exception {
        // Given B's resume replay is in the action on h2, which waits for a signal and then resumes the subscription at the present
        AtomicReference<Throwable> thrownInsideTheAction = new AtomicReference<>();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch resumeFromInside = new CountDownLatch(1);
        CountDownLatch resumedFromInside = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(event -> {
            String name = nameOf(event);
            receivedByB.add(name);
            if (name.equals("h2") && inH2.getCount() > 0) {
                inH2.countDown();
                awaitUninterrupted(resumeFromInside);
                Checkpoint present = requireNonNull(durableB.globalCheckpoint());
                thrownInsideTheAction.set(catchThrowable(() -> catchupB.resumeSubscription(subscriptionId, StartAt.checkpoint(present))));
                resumedFromInside.countDown();
            }
        }, CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        catchupB.stop();
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        catchupB.start(false);

        // When the action resumes the subscription at the present
        resumeFromInside.countDown();
        assertThat(resumedFromInside.await(10, SECONDS)).as("the call from inside the action returned").isTrue();

        // Then the call threw IllegalStateException at once, and the subscription is as it was
        assertThat(thrownInsideTheAction.get()).as("what the resume from inside the action threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(subscriptionId).hasMessageContaining("from inside its own action");
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
    }

    @Test
    void a_resume_at_a_position_that_times_out_and_cannot_put_the_replay_back_says_so_and_adds_the_failure_as_suppressed() throws Exception {
        // Given B's resume replay is in the action, blocked on h2 for longer than a resume at a position waits, and putting a replay back fails
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        handoverLockOfBCanFail = true;
        givenAnotherNodeStoredAPosition(recording("h2", inH2, releaseH2));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        IllegalStateException putBackFailure = new IllegalStateException("The handover lock is unavailable");
        requireNonNull(handoverLockFailingOfB).failWhilePuttingBack(putBackFailure);

        // When the subscription is resumed at the present from another thread, and the action is not released within the bound
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        CompletableFuture<Subscription> repositioning = CompletableFuture.supplyAsync(() -> catchupB.resumeSubscription(subscriptionId, StartAt.checkpoint(present)));
        waitUpTo(repositioning, 30);
        Throwable failure = failureOf(repositioning);
        releaseH2.countDown();

        // Then it fails with IllegalStateException that says the replay could not be run again, not that nothing was changed
        assertThat(failure).as("the resume at a position").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(subscriptionId).hasMessageContaining("couldn't be run again").hasMessageNotContaining("Nothing was changed");
        // And the failure of the put back is added to it as suppressed
        assertThat(requireNonNull(failure).getSuppressed()).as("what the resume at a position suppressed").containsExactly(putBackFailure);
        // And it logs the same at ERROR
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR for the subscription")
                .anyMatch(message -> message.contains("10000 ms") && message.contains("couldn't be run again") && !message.contains("Nothing was changed"));
    }

    @Test
    void a_start_that_resumes_from_another_thread_inside_a_failing_cancel_does_not_let_the_live_delegate_resume_a_subscription_whose_parked_resume_replay_is_in_the_action() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, a stop has parked it, and the live delegate starts the model on another thread, with the subscriptions resumed, as it fails the cancel
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        AtomicReference<CompletableFuture<?>> startingInTheCancel = new AtomicReference<>();
        Runnable startFromAnotherThread = () -> {
            startingInTheCancel.set(CompletableFuture.runAsync(() -> catchupB.start(true)));
            ((CancelFailingModel) catchupB.getWrappedSubscriptionModel()).awaitStartCheckingPausedSubscriptions();
        };
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), durable -> new CancelFailingModel(durable, startFromAnotherThread));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        catchupB.stop();

        // When the subscription is cancelled, and something is written afterwards
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        append("duringTheHold", 4);

        // Then the action is not called again while the cancelled replay is in it
        assertTheActionIsNotCalledAgainWhileTheCancelledReplayIsInIt(maxInAction);
        // And once the cancelled replay has left the action, the start returns and the subscription runs
        assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(requireNonNull(startingInTheCancel.get()), maxInAction, releaseH2);
    }

    @Test
    void a_start_that_resumes_from_another_thread_inside_a_cancel_that_succeeds_returns_without_failing_and_resumes_nothing() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, a stop has parked it, and the live delegate starts the model on another thread, with the subscriptions resumed, as it cancels
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        AtomicReference<CompletableFuture<?>> startingInTheCancel = new AtomicReference<>();
        Runnable startFromAnotherThread = () -> {
            startingInTheCancel.set(CompletableFuture.runAsync(() -> catchupB.start(true)));
            ((CancelFailingModel) catchupB.getWrappedSubscriptionModel()).awaitStartCheckingPausedSubscriptions();
        };
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), durable -> new CancelFailingModel(durable, startFromAnotherThread, false));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        catchupB.stop();

        // When the subscription is cancelled, and something is written afterwards
        assertThatCode(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").doesNotThrowAnyException();
        append("afterTheCancel", 4);

        // Then the action is not called again while the cancelled replay is in it
        assertTheActionIsNotCalledAgainWhileTheCancelledReplayIsInIt(maxInAction);
        // And once the cancelled replay has left the action, the start has returned without failing
        releaseH2.countDown();
        assertThat(failureOf(requireNonNull(startingInTheCancel.get()))).as("what the start threw").isNull();
        // And the subscription is gone, so nothing written after the cancel reaches B
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription runs").isFalse();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isFalse();
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("a replay is held").isFalse();
        await("nothing written after the cancel reaches B").during(2, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("afterTheCancel"));
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
    }

    @Test
    void a_resume_from_another_thread_inside_a_failing_cancel_waits_for_the_cancelled_resume_replay_to_leave_the_action() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, the position stored for the subscription is gone, and the live delegate resumes the subscription on another thread as it fails the cancel
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        AtomicReference<CompletableFuture<?>> resumingInTheCancel = new AtomicReference<>();
        Runnable resumeFromAnotherThread = () -> resumingInTheCancel.set(callFromAnotherThreadUntilItWaitsIn(() -> catchupB.resumeSubscription(subscriptionId), "tryLockWithin"));
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), durable -> new CancelFailingModel(durable, resumeFromAnotherThread));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        storage.delete(subscriptionId);

        // When the subscription is cancelled, and something is written afterwards
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        append("duringTheHold", 4);

        // Then the resume does not return, and the live delegate does not call the action, while the cancelled replay is in it
        assertTheCallWaitsForTheCancelledReplayInTheAction(requireNonNull(resumingInTheCancel.get()), maxInAction);
        // And once the cancelled replay has left the action, the resume returns and the subscription runs
        assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(requireNonNull(resumingInTheCancel.get()), maxInAction, releaseH2);
    }

    @Test
    void a_resume_on_the_cancelling_thread_inside_a_failing_cancel_waits_for_the_cancelled_resume_replay_to_leave_the_action() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, the position stored for the subscription is gone, and the live delegate resumes the subscription on the cancelling thread as it fails the cancel
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)),
                durable -> new CancelFailingModel(durable, () -> catchupB.resumeSubscription(subscriptionId)));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        storage.delete(subscriptionId);

        // When the subscription is cancelled from another thread, and something is written afterwards
        CompletableFuture<Void> cancelling = callFromAnotherThreadUntilItWaitsIn(() -> {
            catchupB.cancelSubscription(subscriptionId);
            return null;
        }, "awaitTheCancelledReplay");
        append("duringTheHold", 4);

        // Then the cancel does not return, and the live delegate does not call the action, while the cancelled replay is in it
        assertTheCallWaitsForTheCancelledReplayInTheAction(cancelling, maxInAction);
        // And once the cancelled replay has left the action, the cancel fails as the live delegate made it, and the subscription runs
        releaseH2.countDown();
        assertThat(failureOf(cancelling)).as("the cancel").isInstanceOf(IllegalStateException.class).hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        assertTheSubscriptionRuns(maxInAction);
    }

    @Test
    void a_resume_on_the_cancelling_thread_inside_a_failing_cancel_is_refused_when_it_would_replay_from_the_position_another_node_stored() throws Exception {
        // Given B holds the subscription paused, with the position another node stored, and the live delegate resumes the subscription on the cancelling thread as it fails the cancel
        AtomicReference<@Nullable Throwable> resumeInTheCancel = new AtomicReference<>();
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)),
                durable -> new CancelFailingModel(durable, () -> resumeInTheCancel.set(catchThrowable(() -> catchupB.resumeSubscription(subscriptionId)))));

        // When the subscription is cancelled
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").isInstanceOf(IllegalStateException.class).hasMessageContaining(CancelFailingModel.UNAVAILABLE);

        // Then the resume inside the cancel was refused, and says that a cancel of the subscription is under way
        assertThat(resumeInTheCancel.get()).as("what the resume inside the cancel threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(subscriptionId).hasMessageContaining("a cancel of it is under way");
        // And the live delegate still holds the subscription paused
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        assertThat(receivedByB).as("what B received").isEmpty();
        // And a resume once the cancel has returned replays from the position another node stored
        catchupB.resumeSubscription(subscriptionId);
        append("afterTheResume", 4);
        await("B delivers the history after the stored position and what is written after the resume").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterTheResume"));
        assertThat(receivedByB).as("what B received").contains("h2", "h3", "afterBRegistered", "afterTheResume");
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    @Test
    void a_resume_on_the_cancelling_thread_inside_a_failing_cancel_that_reports_the_subscription_as_not_paused_is_refused_when_it_would_replay_from_the_position_another_node_stored() throws Exception {
        // Given B holds the subscription paused, with the position another node stored, and the live delegate resumes the subscription on the cancelling thread as it fails the cancel, reporting the subscription as not paused
        AtomicReference<@Nullable Throwable> resumeInTheCancel = new AtomicReference<>();
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)),
                durable -> new UnpausingCancelFailingModel(durable, () -> resumeInTheCancel.set(catchThrowable(() -> catchupB.resumeSubscription(subscriptionId)))));
        ((UnpausingCancelFailingModel) catchupB.getWrappedSubscriptionModel()).endTheCancel();
        Checkpoint storedByAnotherNode = requireNonNull(storage.read(subscriptionId));

        // When the subscription is cancelled
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").isInstanceOf(IllegalStateException.class).hasMessageContaining(UnpausingCancelFailingModel.UNAVAILABLE);

        // Then the resume inside the cancel was refused, and says that a cancel of the subscription is under way
        assertThat(resumeInTheCancel.get()).as("what the resume inside the cancel threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(subscriptionId).hasMessageContaining("a cancel of it is under way");
        // And the live delegate still holds the subscription paused, with the position another node stored
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        assertThat(storage.read(subscriptionId)).as("the position stored for the subscription").isEqualTo(storedByAnotherNode);
        assertThat(receivedByB).as("what B received").isEmpty();
        // And a resume once the cancel has returned replays from the position another node stored
        catchupB.resumeSubscription(subscriptionId);
        append("afterTheResume", 4);
        await("B delivers the history after the stored position and what is written after the resume").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterTheResume"));
        assertThat(receivedByB).as("what B received").contains("h2", "h3", "afterBRegistered", "afterTheResume");
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    @Test
    void a_start_that_resumes_while_a_failing_cancel_reports_the_subscription_as_not_paused_until_it_throws_replays_it_from_the_position_another_node_stored() throws Exception {
        // Given B holds the subscription paused, with the position another node stored, B is stopped, and the live delegate reports the subscription as not paused while it fails the cancel
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)), UnpausingCancelFailingModel::new);
        UnpausingCancelFailingModel liveDelegate = (UnpausingCancelFailingModel) catchupB.getWrappedSubscriptionModel();
        catchupB.stop();
        CompletableFuture<Void> cancelling = CompletableFuture.runAsync(() -> catchupB.cancelSubscription(subscriptionId));
        assertThat(liveDelegate.inCancel.await(10, SECONDS)).as("the live delegate is in the cancel").isTrue();

        // When a start that resumes comes on another thread, and the cancel ends after the start has asked whether the subscription is paused
        CompletableFuture<Void> starting = new CompletableFuture<>();
        Thread starter = Thread.ofPlatform().name("start-with-resume").unstarted(() -> {
            try {
                catchupB.start(true);
                starting.complete(null);
            } catch (Throwable e) {
                starting.completeExceptionally(e);
            }
        });
        CountDownLatch startSawTheSubscriptionAsNotPaused = new CountDownLatch(1);
        liveDelegate.endTheCancelWhenAskedByTheStartOf(starter, () -> {
            startSawTheSubscriptionAsNotPaused.countDown();
            liveDelegate.endTheCancel();
            waitUpTo(cancelling, 10);
        });
        starter.start();
        try {
            assertThat(startSawTheSubscriptionAsNotPaused.await(10, SECONDS)).as("the start sees the subscription as not paused during the cancel").isTrue();
        } finally {
            liveDelegate.endTheCancel();
        }
        append("afterTheRace", 4);

        // Then the cancel threw what the live delegate made it
        assertThat(failureOf(cancelling)).as("the cancel").isInstanceOf(IllegalStateException.class).hasMessageContaining(UnpausingCancelFailingModel.UNAVAILABLE);
        // And the start returned without failing
        assertThat(failureOf(starting)).as("what the start threw").isNull();
        // And the subscription replays from the position another node stored, instead of the live delegate resuming it from its own
        await("B delivers what is written after the race").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterTheRace"));
        assertThat(receivedByB).as("what B received").contains("h2", "h3", "afterBRegistered", "afterTheRace");
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    @Test
    void a_subscribe_on_the_cancelling_thread_inside_a_cancel_that_succeeds_is_still_remembered_when_the_cancel_returns() throws Exception {
        // Given B holds the subscription paused, and the live delegate subscribes the same id on the cancelling thread once it has cancelled
        AtomicReference<@Nullable Throwable> subscribeInTheCancel = new AtomicReference<>();
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)), durable -> new CancelFollowedByModel(durable,
                () -> subscribeInTheCancel.set(catchThrowable(() -> catchupB.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByB.add(nameOf(event)))))));

        // When the subscription is cancelled
        assertThat(catchThrowable(() -> catchupB.cancelSubscription(subscriptionId))).as("what the cancel threw").isNull();

        // Then the subscribe inside the cancel was accepted, and the subscription runs
        assertThat(subscribeInTheCancel.get()).as("what the subscribe inside the cancel threw").isNull();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        // And subscribing the id again is refused, as it is for a subscription made outside a cancel
        CopyOnWriteArrayList<String> receivedByDuplicate = new CopyOnWriteArrayList<>();
        assertSubscribingTheIdAgainIsRefused(receivedByDuplicate);
        assertThat(receivedByDuplicate).as("what the refused subscriptions received").isEmpty();
    }

    @Test
    void a_subscribe_on_the_cancelling_thread_inside_a_cancel_that_succeeds_keeps_the_position_stored_for_the_subscription_when_the_cancel_returns() throws Exception {
        // Given B holds the subscription paused, and the live delegate subscribes the same id on the cancelling thread once it has cancelled
        AtomicReference<@Nullable Throwable> subscribeInTheCancel = new AtomicReference<>();
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)), durable -> new CancelFollowedByModel(durable,
                () -> subscribeInTheCancel.set(catchThrowable(() -> catchupB.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByB.add(nameOf(event)))))));

        // When the subscription is cancelled
        assertThat(catchThrowable(() -> catchupB.cancelSubscription(subscriptionId))).as("what the cancel threw").isNull();

        // Then the subscribe inside the cancel was accepted, and the subscription runs
        assertThat(subscribeInTheCancel.get()).as("what the subscribe inside the cancel threw").isNull();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        // And the position the subscribe stored is still there
        assertThat(storage.read(subscriptionId)).as("the position stored for the subscription").isNotNull();
    }

    @Test
    void a_resume_whose_registration_fails_to_take_the_handover_lock_leaves_no_resume_replay_registered() throws Exception {
        // Given B holds the subscription paused, with the position another node stored, and taking the handover lock fails while a resume replay is registered
        handoverLockOfBCanFail = true;
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)));
        IllegalStateException registrationFailure = new IllegalStateException("The handover lock is unavailable");
        requireNonNull(handoverLockFailingOfB).failWhileRegistering(registrationFailure);

        // When the subscription is resumed
        assertThat(catchThrowable(() -> catchupB.resumeSubscription(subscriptionId))).as("what the resume threw").isSameAs(registrationFailure);
        // And nothing else is left that would resume it from a replay
        storage.delete(subscriptionId);

        // Then no resume replay is registered, so a start that resumes lets the live delegate resume the subscriptions
        var resumes = catchupB.new StartResumes(catchupB, List.of(catchupB), (id, read, mayStart, owed, pausesAsTheStartBegan, registrationKept) -> null);
        resumes.readBeforeTheTurn();
        assertThat(catchupB.anyResumeReplays(resumes.reads())).as("a resume replay or a cancel is registered").isFalse();
    }

    @Test
    void a_resume_at_a_position_that_times_out_and_finds_the_catch_up_listener_failing_as_the_replay_is_put_back_says_the_replay_is_still_held() throws Exception {
        // Given B's resume replay is in the action, blocked on h2 for longer than a resume at a position waits, and the listener fails the second time a catch-up starts
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(recording("h2", inH2, releaseH2));
        catchupB.listenForCatchup(subscriptionId, new FailingCatchupListener(2));
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();

        // When the subscription is resumed at the present from another thread, and the action is not released within the bound
        Checkpoint present = requireNonNull(durableB.globalCheckpoint());
        CompletableFuture<Subscription> repositioning = CompletableFuture.supplyAsync(() -> catchupB.resumeSubscription(subscriptionId, StartAt.checkpoint(present)));
        waitUpTo(repositioning, 30);
        Throwable failure = failureOf(repositioning);

        // Then it fails with IllegalStateException that says the replay is still held, not that nothing was changed
        assertThat(failure).as("the resume at a position").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(subscriptionId).hasMessageContaining("10000 ms").hasMessageContaining("still held").hasMessageNotContaining("Nothing was changed");
        // And it logs the same at ERROR
        assertThat(errorLog.messagesAbout(subscriptionId)).as("what was logged at ERROR for the subscription")
                .anyMatch(message -> message.contains("10000 ms") && message.contains("still held") && !message.contains("Nothing was changed"));
        // And the subscription reads as paused, with the replay held
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription runs").isFalse();
        assertThat(catchupB.hasParkedReplay(subscriptionId)).as("the replay is held").isTrue();
        releaseH2.countDown();
    }

    @Test
    void a_resume_that_falls_through_to_the_live_delegate_fails_when_the_cancelled_resume_replay_does_not_leave_the_action_in_time_and_resumes_nothing() throws Exception {
        // Given B's resume replay is in the action, blocked on h2 for longer than a resume waits, the live delegate failed the cancel, and the position stored for the subscription is gone
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        storage.delete(subscriptionId);

        // When the subscription is resumed from another thread, and the action is not released within the bound
        CompletableFuture<Subscription> resuming = CompletableFuture.supplyAsync(() -> catchupB.resumeSubscription(subscriptionId));
        waitUpTo(resuming, 30);
        Throwable failure = failureOf(resuming);

        // Then it fails with IllegalStateException that names the subscription and the bound
        assertThat(failure).as("the resume").isInstanceOf(IllegalStateException.class).hasMessageContaining(subscriptionId).hasMessageContaining("10000 ms");
        // And the live delegate did not resume the subscription, so it is paused and the action is not called again
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is paused").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription runs").isFalse();
        append("duringTheHold", 4);
        await("nothing written after the failed resume reaches B while the cancelled replay is in the action").during(2, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).doesNotContain("duringTheHold"));
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
        releaseH2.countDown();
    }

    @Test
    void a_resume_from_inside_the_action_of_a_cancelled_resume_replay_returns_at_once_and_runs_once_the_action_has_returned() throws Exception {
        // Given B's resume replay is in the action on h2, which waits for a signal and then resumes the subscription, the live delegate failed the cancel, and the position stored for the subscription is gone
        AtomicReference<Throwable> thrownInsideTheAction = new AtomicReference<>();
        AtomicReference<Subscription> handleFromInside = new AtomicReference<>();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch resumeFromInside = new CountDownLatch(1);
        CountDownLatch resumedFromInside = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(event -> {
            String name = nameOf(event);
            receivedByB.add(name);
            if (name.equals("h2") && inH2.getCount() > 0) {
                inH2.countDown();
                awaitUninterrupted(resumeFromInside);
                thrownInsideTheAction.set(catchThrowable(() -> handleFromInside.set(catchupB.resumeSubscription(subscriptionId))));
                resumedFromInside.countDown();
            }
        }, CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        storage.delete(subscriptionId);

        // When the action resumes the subscription
        resumeFromInside.countDown();
        assertThat(resumedFromInside.await(5, SECONDS)).as("the call from inside the action returned").isTrue();

        // Then the call returned a handle at once and threw nothing inside the action, and the resume ran once the action had returned
        assertThat(thrownInsideTheAction.get()).as("what the call from inside the action threw").isNull();
        assertThat(handleFromInside.get().waitUntilStarted(Duration.ofSeconds(15))).as("whether the handle from inside the action answers started").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("whether the subscription runs once the action has returned").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("whether the subscription is paused once the action has returned").isFalse();
    }

    @Test
    void a_resume_that_does_not_replay_waits_for_the_cancelled_resume_replay_to_leave_the_action_also_when_no_stop_took_the_replay_away() throws Exception {
        // Given B's resume replay is in the action, blocked on h2, the live delegate fails the cancel while holding the subscription paused, and the position stored for the subscription is gone
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        CountDownLatch inH2 = new CountDownLatch(1);
        CountDownLatch releaseH2 = new CountDownLatch(1);
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, recording("h2", inH2, releaseH2)), CancelFailingModel::new);
        catchupB.resumeSubscription(subscriptionId);
        assertThat(inH2.await(10, SECONDS)).as("B's replay reaches h2").isTrue();
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        storage.delete(subscriptionId);

        // When the subscription is resumed from another thread, and something is written afterwards
        CompletableFuture<Subscription> resuming = callFromAnotherThreadUntilItWaitsIn(() -> catchupB.resumeSubscription(subscriptionId), "awaitTheCancelledReplay");
        append("duringTheHold", 4);

        // Then the resume does not return, and the live delegate does not call the action, while the cancelled replay is in it
        assertTheCallWaitsForTheCancelledReplayInTheAction(resuming, maxInAction);
        // And once the cancelled replay has left the action, the resume returns and the subscription runs
        assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(resuming, maxInAction, releaseH2);
    }

    @Test
    void a_start_that_resumes_and_is_held_up_reading_the_position_of_another_subscription_does_not_let_the_live_delegate_resume_a_subscription_whose_cancel_the_live_delegate_fails_meanwhile() throws Exception {
        // Given B holds the subscription paused, with the position another node stored, and a second subscription that a start that resumes reads the position of first
        Runnable letTheStartReadOnAndWaitForIt = () -> {
            storage.releaseTheHeldRead();
            ((CancelFailingModel) catchupB.getWrappedSubscriptionModel()).awaitStartCheckingPausedSubscriptions();
        };
        givenAnotherNodeStoredAPosition(event -> receivedByB.add(nameOf(event)), durable -> new CancelFailingModel(durable, letTheStartReadOnAndWaitForIt));
        String otherId = requireNonNull(anIdIteratedBefore(subscriptionId));
        catchupB.subscribePaused(otherId, null, StartAt.subscriptionModelDefault(), event -> {
        });
        storage.delete(otherId);
        assertThat(subscribedOf(catchupB).keySet()).as("the subscriptions B holds, in the order a start reads them").containsExactly(otherId, subscriptionId);
        assertThat(storage.read(otherId)).as("what is stored for the other subscription").isNull();
        catchupB.stop();
        storage.holdTheNextReadOf(otherId);

        // When B is started with the subscriptions resumed, and it reads the position of the other subscription first
        CompletableFuture<Void> starting = CompletableFuture.runAsync(() -> catchupB.start(true));
        assertThat(storage.heldRead.await(10, SECONDS)).as("the start reads the position stored for the other subscription").isTrue();
        // And the live delegate fails to cancel the subscription meanwhile, and something is written afterwards
        assertThatThrownBy(() -> catchupB.cancelSubscription(subscriptionId)).as("the cancel").hasMessageContaining(CancelFailingModel.UNAVAILABLE);
        append("afterTheRace", 4);

        // Then the start returns without failing
        assertThat(failureOf(starting)).as("what the start threw").isNull();
        // And the subscription replays from the position the other node stored, instead of the live delegate resuming it from its own
        await("B delivers what is written after the race").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterTheRace"));
        assertThat(receivedByB).as("what B received").contains("h2", "h3", "afterBRegistered", "afterTheRace");
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    @Test
    void a_start_that_resumes_while_a_resume_runs_a_held_replay_again_does_not_let_the_live_delegate_resume_the_subscription() throws Exception {
        // Given a resume replay whose handover failed to resume the subscription in the live delegate, and a pause holds it
        AtomicInteger inAction = new AtomicInteger();
        AtomicInteger maxInAction = new AtomicInteger();
        givenAnotherNodeStoredAPosition(countingEntries(inAction, maxInAction, event -> receivedByB.add(nameOf(event))));
        liveOfB.failTheNextResumes(Integer.MAX_VALUE);
        catchupB.resumeSubscription(subscriptionId);
        await("the handover fails to resume the subscription in the live delegate").atMost(15, SECONDS)
                .untilAsserted(() -> assertThat(liveOfB.resumeFailures.get()).isGreaterThanOrEqualTo(1));
        catchupB.pauseSubscription(subscriptionId);
        await("the pause holds the replay").atMost(10, SECONDS).until(() -> catchupB.hasParkedReplay(subscriptionId));
        liveOfB.failTheNextResumes(0);
        // And what is stored for the subscription is the live start the handover stored, not a position a catch-up replays from
        assertThat(storage.read(subscriptionId)).as("what is stored for the subscription").isNotNull();
        assertThat(GlobalCheckpoint.isGlobalCheckpoint(storage.read(subscriptionId))).as("what is stored for the subscription is a global checkpoint").isFalse();
        // And a resume runs the held replay again, and waits in the listener that is told the replay starts
        BlockingCatchupListener listener = new BlockingCatchupListener();
        catchupB.listenForCatchup(subscriptionId, listener);
        CompletableFuture<Subscription> resuming = CompletableFuture.supplyAsync(() -> catchupB.resumeSubscription(subscriptionId));
        assertThat(listener.started.await(10, SECONDS)).as("the resume tells the listener that the replay starts").isTrue();

        // When B is started with the subscriptions resumed
        CompletableFuture<Void> starting = callFromAnotherThreadUntilItWaitsIn(() -> {
            catchupB.start(true);
            return null;
        }, "tryLockWithin");

        // Then the live delegate still holds the subscription paused, since the replay the resume runs again hands over to it
        assertThat(liveOfB.isPaused(subscriptionId)).as("the live delegate holds the subscription paused").isTrue();
        assertThat(resuming).as("the resume that waits in the listener").isNotDone();
        // And once the listener returns, both calls return without failing and the subscription runs
        listener.release.countDown();
        assertThat(failureOf(resuming)).as("what the resume threw").isNull();
        assertThat(failureOf(starting)).as("what the start threw").isNull();
        assertTheSubscriptionRuns(maxInAction);
    }

    private <T> CompletableFuture<T> callFromAnotherThreadUntilItWaitsIn(Supplier<T> call, String method) {
        AtomicReference<Thread> callingThread = new AtomicReference<>();
        CompletableFuture<T> calling = CompletableFuture.supplyAsync(() -> {
            callingThread.set(Thread.currentThread());
            return call.get();
        });
        awaitParkedIn(calling, callingThread, method);
        return calling;
    }

    private void assertTheActionIsNotCalledAgainWhileTheCancelledReplayIsInIt(AtomicInteger maxInAction) {
        await("the action is not called again while the cancelled replay is in it").during(1, SECONDS).atMost(5, SECONDS)
                .untilAsserted(() -> assertThat(maxInAction.get()).as("the most calls of the action in flight at once while the cancelled replay was in it").isEqualTo(1));
    }

    private void assertTheCallWaitsForTheCancelledReplayInTheAction(CompletableFuture<?> call, AtomicInteger maxInAction) {
        await("the call waits and the action is not called again while the cancelled replay is in it").during(1, SECONDS).atMost(5, SECONDS)
                .untilAsserted(() -> assertSoftly(softly -> {
                    softly.assertThat(call).as("the call that waits for the cancelled replay").isNotDone();
                    softly.assertThat(maxInAction.get()).as("the most calls of the action in flight at once while the cancelled replay was in it").isEqualTo(1);
                }));
    }

    private void assertTheSubscriptionRunsOnceTheCancelledReplayHasLeftTheAction(CompletableFuture<?> call, AtomicInteger maxInAction, CountDownLatch releaseCancelledReplay) throws Exception {
        releaseCancelledReplay.countDown();
        assertThat(failureOf(call)).as("what the call that waited threw").isNull();
        assertTheSubscriptionRuns(maxInAction);
    }

    private void assertTheSubscriptionRuns(AtomicInteger maxInAction) {
        append("afterResume", 5);
        await("B delivers what is written after the resume").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("afterResume"));
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    private void assertTheNewReplayWaitsForTheCancelledReplayInTheAction(AtomicInteger maxInAction, CountDownLatch releaseCancelledReplay) {
        await("the new replay stays out of the action while the cancelled replay is in it").during(1, SECONDS).atMost(5, SECONDS)
                .untilAsserted(() -> assertThat(maxInAction.get()).as("the most calls of the action in flight at once while the cancelled replay was in it").isEqualTo(1));
        // And the new replay delivers once the cancelled replay has left the action, with what is written after that
        releaseCancelledReplay.countDown();
        append("afterResume", 4);
        await("B delivers the history after the stored position and what is written after the resume").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(receivedByB).contains("h3", "afterBRegistered", "afterResume"));
        assertThat(maxInAction.get()).as("the most calls of the action in flight at once").isEqualTo(1);
        assertThat(catchupB.isRunning(subscriptionId)).as("the subscription is running").isTrue();
        assertThat(catchupB.isPaused(subscriptionId)).as("the subscription is not paused").isFalse();
    }

    // Both a subscribe that catches up and one that goes live are refused
    private void assertSubscribingTheIdAgainIsRefused(CopyOnWriteArrayList<String> receivedByDuplicate) {
        assertThatThrownBy(() -> catchupB.subscribe(subscriptionId, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> receivedByDuplicate.add(nameOf(event))))
                .as("a subscribe that catches up")
                .isInstanceOf(DuplicateSubscriptionIdException.class);
        assertThatThrownBy(() -> catchupB.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByDuplicate.add(nameOf(event))))
                .as("a subscribe that goes live")
                .isInstanceOf(DuplicateSubscriptionIdException.class);
    }

    // Holds the claim of the subscription on another thread until releaseTheClaim is counted down
    private void holdTheClaimOf(String id) throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        Thread.ofPlatform().daemon().start(() -> {
            try (AbstractCatchupSubscriptionModel.Claim ignored = catchupB.claim(id)) {
                held.countDown();
                awaitUninterrupted(releaseTheClaim);
            }
        });
        assertThat(held.await(5, SECONDS)).as("the other call holds the claim of " + id).isTrue();
    }

    private static Consumer<CloudEvent> countingEntries(AtomicInteger inAction, AtomicInteger maxInAction, Consumer<CloudEvent> action) {
        return event -> {
            maxInAction.accumulateAndGet(inAction.incrementAndGet(), Math::max);
            try {
                action.accept(event);
            } finally {
                inAction.decrementAndGet();
            }
        };
    }

    // B holds the subscription paused with the checkpoint stored by something else, the history is written
    private void givenBHoldsTheSubscriptionPausedWithStored(Checkpoint stored, Function<DurableSubscriptionModel, CheckpointAwareSubscriptionModel> liveDelegateOfB) {
        givenTwoNodes(liveDelegateOfB);
        append("h1", 0);
        append("h2", 1);
        append("h3", 2);
        catchupB.subscribePaused(subscriptionId, null, StartAt.subscriptionModelDefault(), event -> receivedByB.add(nameOf(event)));
        storage.save(subscriptionId, stored);
    }

    private void assertTheRefusedReplayIsHeldAndNothingIsStoredOrDelivered(Checkpoint stored, String messagePart, String expectedClause, String unexpectedClause) {
        await("the replay is held").atMost(10, SECONDS).untilAsserted(() -> assertThat(catchupB.hasParkedReplay(subscriptionId)).isTrue());
        assertThat(catchupB.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(catchupB.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(catchupB.isCatchingUp(subscriptionId)).as("catching up").isFalse();
        // The held replay is not run again, so the refusal is logged once and nothing is stored or delivered meanwhile
        await("the refusal is logged once").during(2, SECONDS).atMost(6, SECONDS)
                .untilAsserted(() -> assertThat(errorLog.messagesAbout(subscriptionId)).filteredOn(message -> message.contains("it was held")).hasSize(1));
        assertThat(errorLog.failures).as("the failure of the held replay").singleElement().asString()
                .startsWith(CatchupCannotResumeException.class.getName()).contains(subscriptionId).contains(messagePart)
                .contains(expectedClause)
                .doesNotContain(unexpectedClause);
        assertThat(storage.read(subscriptionId)).as("the stored checkpoint").isNotNull().extracting(Checkpoint::asString).isEqualTo(stored.asString());
        assertThat(receivedByB).as("delivered").isEmpty();
    }

    // B holds the subscription paused with nothing stored. A replays from the start and stalls in its second event,
    // with the position after the first stored. An event is written after B registered.
    private void givenAnotherNodeStoredAPosition(Consumer<CloudEvent> actionOfB) throws Exception {
        givenAnotherNodeStoredAPosition(actionOfB, durable -> durable);
    }

    private void givenAnotherNodeStoredAPosition(Consumer<CloudEvent> actionOfB, Function<DurableSubscriptionModel, CheckpointAwareSubscriptionModel> liveDelegateOfB) throws Exception {
        givenTwoNodes(liveDelegateOfB);
        append("h1", 0);
        append("h2", 1);
        append("h3", 2);
        catchupB.subscribePaused(subscriptionId, null, StartAt.subscriptionModelDefault(), actionOfB);
        anotherNodeStoresAPosition();
        append("afterBRegistered", 3);
    }

    private void givenTwoNodes(Function<DurableSubscriptionModel, CheckpointAwareSubscriptionModel> liveDelegateOfB) {
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
        catchupA = new StreamCatchupSubscriptionModel(new DurableSubscriptionModel(springModel(), storage), eventStore, config);
        durableB = new DurableSubscriptionModel(liveOfB, storage);
        if (handoverLockOfBCanFail) {
            handoverLockFailingOfB = new HandoverLockFailingModel(liveDelegateOfB.apply(durableB), readerOfB, config);
            catchupB = handoverLockFailingOfB;
        } else {
            catchupB = new StreamCatchupSubscriptionModel(liveDelegateOfB.apply(durableB), readerOfB, config);
        }
    }

    // A replays from the start and stalls in its second event, with the position after the first stored
    private void anotherNodeStoresAPosition() throws Exception {
        AtomicInteger deliveredToA = new AtomicInteger();
        CountDownLatch aIsStalled = new CountDownLatch(1);
        Consumer<CloudEvent> stallingA = event -> {
            if (deliveredToA.incrementAndGet() > 1) {
                aIsStalled.countDown();
                awaitUninterrupted(releaseA);
            }
        };
        catchupA.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), stallingA);
        assertThat(aIsStalled.await(10, SECONDS)).as("A's replay reaches its second event").isTrue();
        assertThat(GlobalCheckpoint.isGlobalCheckpoint(storage.read(subscriptionId))).as("what A's replay stored is a global checkpoint").isTrue();
    }

    private Consumer<CloudEvent> recording(String stallOn, CountDownLatch stalled, CountDownLatch release) {
        return event -> {
            String name = nameOf(event);
            receivedByB.add(name);
            if (name.equals(stallOn) && stalled.getCount() > 0) {
                stalled.countDown();
                awaitUninterrupted(release);
            }
        };
    }

    private static void awaitHandover(CompletableFuture<Subscription> resumed) throws Exception {
        ((CatchupSubscription) resumed.get(10, SECONDS)).delegatedSubscription().get(10, SECONDS);
    }

    // Puts lock behind the handover lock of subscriptionId, as the model makes one for an id, with the user count of one
    // that nothing releases, so the entry stays however the calls that take the lock come and go
    private static void plantHandoverLock(AbstractCatchupSubscriptionModel model, String subscriptionId, ReentrantLock lock) throws Exception {
        Field field = AbstractCatchupSubscriptionModel.class.getDeclaredField("handoverLocks");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        ConcurrentMap<String, AbstractCatchupSubscriptionModel.CountedLock> locks = (ConcurrentMap<String, AbstractCatchupSubscriptionModel.CountedLock>) field.get(model);
        Constructor<AbstractCatchupSubscriptionModel.CountedLock> constructor = AbstractCatchupSubscriptionModel.CountedLock.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        AbstractCatchupSubscriptionModel.CountedLock entry = constructor.newInstance();
        Field lockOfEntry = AbstractCatchupSubscriptionModel.CountedLock.class.getDeclaredField("lock");
        lockOfEntry.setAccessible(true);
        lockOfEntry.set(entry, lock);
        locks.put(subscriptionId, entry);
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentMap<String, ?> subscribedOf(AbstractCatchupSubscriptionModel model) throws Exception {
        Field field = AbstractCatchupSubscriptionModel.class.getDeclaredField("subscribed");
        field.setAccessible(true);
        return (ConcurrentMap<String, ?>) field.get(model);
    }

    // Prints what the model holds for subscriptionId and a dump of the threads, for a failure that only CI has shown.
    // Nothing is thrown from here, so the failure being reported stays the one the test fails with
    private static void printTheStateOf(AbstractCatchupSubscriptionModel model, String subscriptionId, @Nullable Object recordOfTheNewSubscribe) {
        System.out.println("STATE of " + subscriptionId);
        printStateLine("currentAttempt", () -> {
            Object attempt = entryOf(model, "currentAttempt", subscriptionId);
            if (attempt == null) {
                return "none";
            }
            return "present, done.isDone=" + ((CompletableFuture<?>) fieldOf(attempt, "done")).isDone()
                    + ", earlierAttemptsDone.isDone=" + ((CompletableFuture<?>) fieldOf(attempt, "earlierAttemptsDone")).isDone();
        });
        printStateLine("droppedReplaysReturned", () -> {
            Object returned = entryOf(model, "droppedReplaysReturned", subscriptionId);
            return returned == null ? "none" : "present, isDone=" + ((CompletableFuture<?>) returned).isDone();
        });
        printStateLine("subscribed", () -> {
            Object record = subscribedOf(model).get(subscriptionId);
            if (record == null) {
                return "none";
            }
            return "present, made by the new subscribe=" + (record == recordOfTheNewSubscribe)
                    + ", liveCalls.inAction=" + fieldOf(fieldOf(record, "liveCalls"), "inAction");
        });
        printStateLine("thread dump", () -> {
            Path dump = Path.of("target", "thread-dump-" + subscriptionId + "-" + System.nanoTime() + ".txt").toAbsolutePath();
            Files.createDirectories(dump.getParent());
            ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
                    .dumpThreads(dump.toString(), HotSpotDiagnosticMXBean.ThreadDumpFormat.TEXT_PLAIN);
            return dump + "\n" + Files.readString(dump);
        });
    }

    private static void printStateLine(String name, Callable<String> read) {
        try {
            System.out.println("STATE " + name + ": " + read.call());
        } catch (Throwable unreadable) {
            System.out.println("STATE " + name + ": could not be read, " + unreadable);
        }
    }

    private static @Nullable Object entryOf(AbstractCatchupSubscriptionModel model, String mapName, String subscriptionId) throws Exception {
        Field field = AbstractCatchupSubscriptionModel.class.getDeclaredField(mapName);
        field.setAccessible(true);
        return ((ConcurrentMap<?, ?>) field.get(model)).get(subscriptionId);
    }

    private static Object fieldOf(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    // An id that a ConcurrentHashMap holding exactly it and the given id iterates first, as the map of what B's subscriptions were made with
    // does, or null for an id in the first bin of the map, which no other id precedes
    private static @Nullable String anIdIteratedBefore(String id) {
        for (int attempt = 0; attempt < 1_000; attempt++) {
            String candidate = UUID.randomUUID().toString();
            ConcurrentMap<String, Boolean> map = new ConcurrentHashMap<>();
            map.put(id, true);
            map.put(candidate, true);
            if (map.keySet().iterator().next().equals(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    // A subscription id that another id is iterated before, so a test can make a subscription that a start reads the position of first
    private static String aSubscriptionIdThatAnotherIdPrecedes() {
        while (true) {
            String id = UUID.randomUUID().toString();
            if (anIdIteratedBefore(id) != null) {
                return id;
            }
        }
    }

    // Waits until the call has returned or its thread waits inside the method, as a call does while another call or an action holds it up
    private static void awaitParkedIn(CompletableFuture<?> call, AtomicReference<Thread> callingThread, String method) {
        await("the call waits inside " + method).atMost(10, SECONDS).until(() -> {
            Thread thread = callingThread.get();
            if (call.isDone()) {
                return true;
            }
            if (thread == null || (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING)) {
                return false;
            }
            return Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
        });
    }

    // A replay thread sleeps while it waits to run again
    private static void awaitAsleep(Thread thread) {
        await("the replay thread waits to run again").atMost(10, SECONDS).until(() -> thread.getState() == Thread.State.TIMED_WAITING);
    }

    private static void awaitEnded(Thread thread) {
        await("the replay thread ends").atMost(10, SECONDS).until(() -> !thread.isAlive());
    }

    private static void waitUpTo(CompletableFuture<?> future, int seconds) {
        try {
            future.get(seconds, SECONDS);
        } catch (TimeoutException | ExecutionException ignored) {
            // Looked at by failureOf, once the future has had its time
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // What the future failed with, or null when it completed normally
    private static @Nullable Throwable failureOf(CompletableFuture<?> future) throws InterruptedException, TimeoutException {
        try {
            future.get(10, SECONDS);
            return null;
        } catch (ExecutionException e) {
            return e.getCause();
        }
    }

    private static void awaitUninterrupted(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void awaitUpTo(CountDownLatch latch, int seconds) {
        try {
            latch.await(seconds, SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private SpringMongoSubscriptionModel springModel() {
        return new SpringMongoSubscriptionModel(mongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING);
    }

    private String nameOf(CloudEvent cloudEvent) {
        return ((NameDefined) cloudEventConverter.toDomainEvent(cloudEvent)).name();
    }

    private void append(String name, int secondsAfterStart) {
        DomainEvent event = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.of(2026, 1, 1, 0, 0, secondsAfterStart), "name", name);
        eventStore.write(UUID.randomUUID().toString(), cloudEventConverter.toCloudEvents(List.of(event)));
    }

    // The converter gives an event the time it is written, so a test that needs a given time sets it on the cloud event
    private void appendAt(String name, OffsetDateTime time) {
        DomainEvent event = new NameDefined(UUID.randomUUID().toString(), time.toLocalDateTime(), "name", name);
        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(List.of(event)).stream().map(cloudEvent -> CloudEventBuilder.v1(cloudEvent).withTime(time).build()).toList();
        eventStore.write(UUID.randomUUID().toString(), cloudEvents);
    }

    /**
     * The live delegate as it is, except that it can fail a resume, fail a pause, fail a start, fail the first question whether a
     * subscription is paused on a chosen thread, or hold the listing of the paused subscriptions of a start after it
     * answered.
     */
    private static final class ScriptedLiveModel extends SpringMongoSubscriptionModel {
        static final String UNAVAILABLE = "The live delegate is unavailable";
        private final AtomicInteger resumeFailuresLeft = new AtomicInteger();
        private volatile @Nullable Error resumeError;
        private volatile @Nullable Thread resumeErrorOn;
        private volatile @Nullable Error resumeErrorOnThread;
        final AtomicInteger resumeFailures = new AtomicInteger();
        private final AtomicInteger pauseFailuresLeft = new AtomicInteger();
        private final AtomicInteger startFailuresLeft = new AtomicInteger();
        final AtomicInteger pauseCalls = new AtomicInteger();
        private volatile @Nullable Thread failIsPausedOn;
        private volatile @Nullable Thread holdTheListingOn;
        final CountDownLatch listed = new CountDownLatch(1);
        private final CountDownLatch releaseListing = new CountDownLatch(1);

        ScriptedLiveModel(MongoTemplate mongoTemplate, String eventCollection) {
            super(mongoTemplate, eventCollection, TimeRepresentation.RFC_3339_STRING);
        }

        void failTheNextResumes(int times) {
            resumeFailuresLeft.set(times);
        }

        void throwOnTheNextResume(Error error) {
            resumeError = error;
        }

        void throwOnTheNextResumeOn(Thread thread, Error error) {
            resumeErrorOnThread = error;
            resumeErrorOn = thread;
        }

        void failTheNextPause() {
            pauseFailuresLeft.set(1);
        }

        void failTheNextStart() {
            startFailuresLeft.set(1);
        }

        void failTheNextIsPausedOn(Thread thread) {
            failIsPausedOn = thread;
        }

        void holdTheListingOn(Thread thread) {
            holdTheListingOn = thread;
        }

        void releaseTheListing() {
            holdTheListingOn = null;
            releaseListing.countDown();
        }

        private void failIfAsked() {
            Error errorOnThread = resumeErrorOnThread;
            if (errorOnThread != null && Thread.currentThread() == resumeErrorOn) {
                resumeErrorOn = null;
                resumeErrorOnThread = null;
                resumeFailures.incrementAndGet();
                throw errorOnThread;
            }
            Error error = resumeError;
            if (error != null) {
                resumeError = null;
                resumeFailures.incrementAndGet();
                throw error;
            }
            if (resumeFailuresLeft.getAndUpdate(left -> left > 0 ? left - 1 : 0) > 0) {
                resumeFailures.incrementAndGet();
                throw new IllegalStateException(UNAVAILABLE);
            }
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            if (startFailuresLeft.getAndUpdate(left -> left > 0 ? left - 1 : 0) > 0) {
                throw new IllegalStateException(UNAVAILABLE);
            }
            super.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            pauseCalls.incrementAndGet();
            if (pauseFailuresLeft.getAndUpdate(left -> left > 0 ? left - 1 : 0) > 0) {
                throw new IllegalStateException(UNAVAILABLE);
            }
            super.pauseSubscription(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            failIfAsked();
            return super.resumeSubscription(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            failIfAsked();
            return super.resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            Thread asked = Thread.currentThread();
            // Not in the listing a start(true) makes before its turn, since a failure there reads nothing and throws nothing
            if (asked == failIsPausedOn && StackWalker.getInstance().walk(frames -> frames.noneMatch(frame -> frame.getMethodName().equals("readBeforeTheTurn")))) {
                failIsPausedOn = null;
                throw new IllegalStateException(UNAVAILABLE);
            }
            boolean paused = super.isPaused(subscriptionId);
            if (asked == holdTheListingOn && StackWalker.getInstance().walk(frames -> {
                List<String> methods = frames.map(StackWalker.StackFrame::getMethodName).toList();
                return methods.contains("subscriptionsTheLiveDelegateHoldsPaused") && !methods.contains("readBeforeTheTurn");
            })) {
                holdTheListingOn = null;
                listed.countDown();
                awaitUninterrupted(releaseListing);
            }
            return paused;
        }
    }

    /**
     * The handover lock of an id, except that the replay thread waits once it has given the lock up for good after its
     * handover failed, which stands in for a scheduler that deschedules it there.
     */
    private static final class GapLock extends ReentrantLock {
        private final BlockingStorage storage;
        volatile boolean armed = false;
        final CountDownLatch inGap = new CountDownLatch(1);
        final CountDownLatch leaveGap = new CountDownLatch(1);

        GapLock(BlockingStorage storage) {
            this.storage = storage;
        }

        @Override
        public void unlock() {
            super.unlock();
            if (armed && !isHeldByCurrentThread() && Thread.currentThread().getName().startsWith(REPLAY_THREAD_PREFIX) && storage.handoverReadFailures.get() > 0) {
                armed = false;
                inGap.countDown();
                awaitUpTo(leaveGap, 10);
            }
        }
    }

    /**
     * Fails the chosen time it is told a catch-up started, and counts how many times it is told.
     */
    /**
     * Drops every line, except that it throws from the first ERROR line about a subscription that says its catch-up
     * replay runs again in some milliseconds, as a log appender that fails does. Logback doesn't catch what a custom
     * appender throws from doAppend.
     */
    private static final class ThrowingWhenItIsToldTheReplayRunsAgain extends AppenderBase<ILoggingEvent> {
        private final String subscriptionId;
        final AtomicBoolean threw = new AtomicBoolean();

        ThrowingWhenItIsToldTheReplayRunsAgain(String subscriptionId) {
            this.subscriptionId = subscriptionId;
        }

        @Override
        public void doAppend(ILoggingEvent event) {
            String message = event.getFormattedMessage();
            if (event.getLevel() == Level.ERROR && message.contains(subscriptionId) && message.contains("it runs again in") && threw.compareAndSet(false, true)) {
                throw new IllegalStateException("The log line could not be written");
            }
        }

        @Override
        protected void append(ILoggingEvent event) {
        }
    }

    /**
     * Holds a replay thread just before it takes the handover lock for the first time since the log line that says its
     * replay runs again threw, which is where it ends the attempt whose failure was not decided. The lock is free
     * meanwhile, so another call can take it first.
     */
    private static final class UndecidedFailureGapLock extends ReentrantLock {
        private final ThrowingWhenItIsToldTheReplayRunsAgain decisionLog;
        volatile boolean armed = false;
        final CountDownLatch inGap = new CountDownLatch(1);
        final CountDownLatch leaveGap = new CountDownLatch(1);

        UndecidedFailureGapLock(ThrowingWhenItIsToldTheReplayRunsAgain decisionLog) {
            this.decisionLog = decisionLog;
        }

        @Override
        public void lock() {
            if (armed && !isHeldByCurrentThread() && Thread.currentThread().getName().startsWith(REPLAY_THREAD_PREFIX) && decisionLog.threw.get()) {
                armed = false;
                inGap.countDown();
                awaitUpTo(leaveGap, 10);
            }
            super.lock();
        }
    }

    private static final class FailingCatchupListener implements CatchupListener {
        private final int failOnStart;
        final AtomicInteger starts = new AtomicInteger();

        FailingCatchupListener(int failOnStart) {
            this.failOnStart = failOnStart;
        }

        @Override
        public void catchupStarted(Object episode) {
            if (starts.incrementAndGet() == failOnStart) {
                throw new IllegalStateException("The listener failed");
            }
        }

        @Override
        public void historyRead(Object episode) {
        }
    }

    /**
     * Waits the first time it is told a catch-up started, until it is released.
     */
    private static final class BlockingCatchupListener implements CatchupListener {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @Override
        public void catchupStarted(Object episode) {
            if (started.getCount() > 0) {
                started.countDown();
                awaitUninterrupted(release);
            }
        }

        @Override
        public void historyRead(Object episode) {
        }
    }

    /**
     * Throws an Error the chosen time it is told a catch-up started, and counts how many times it is told.
     */
    private static final class ErrorThrowingCatchupListener implements CatchupListener {
        private final int failOnStart;
        final AtomicInteger starts = new AtomicInteger();

        ErrorThrowingCatchupListener(int failOnStart) {
            this.failOnStart = failOnStart;
        }

        @Override
        public void catchupStarted(Object episode) {
            if (starts.incrementAndGet() == failOnStart) {
                throw new AssertionError("The listener failed with an Error");
            }
        }

        @Override
        public void historyRead(Object episode) {
        }
    }

    /**
     * Keeps what the catch-up models log at ERROR.
     */
    private static final class ErrorLog extends AppenderBase<ILoggingEvent> {
        private final CopyOnWriteArrayList<String> messages = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<String> failures = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<Throwable> thrown = new CopyOnWriteArrayList<>();

        @Override
        protected void append(ILoggingEvent event) {
            if (event.getLevel() == Level.ERROR) {
                messages.add(event.getFormattedMessage());
                if (event.getThrowableProxy() != null) {
                    failures.add(event.getThrowableProxy().getClassName() + ": " + event.getThrowableProxy().getMessage());
                    if (event.getThrowableProxy() instanceof ThrowableProxy proxy) {
                        thrown.add(proxy.getThrowable());
                    }
                }
            }
        }

        List<String> messagesAbout(String subscriptionId) {
            return messages.stream().filter(message -> message.contains(subscriptionId)).toList();
        }
    }

    /**
     * Reads the storage as it is, except that a read on a chosen thread either waits to be released or is held back
     * until something else has happened.
     */
    private static final class BlockingStorage implements CheckpointStorage {
        private final CheckpointStorage delegate;
        private volatile Predicate<Thread> blockOn = thread -> false;
        private volatile @Nullable CountDownLatch holdUntil;
        final CountDownLatch blocked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicReference<@Nullable String> readToHold = new AtomicReference<>();
        final CountDownLatch heldRead = new CountDownLatch(1);
        private final CountDownLatch releaseHeldRead = new CountDownLatch(1);
        private final AtomicInteger handoverReadFailuresLeft = new AtomicInteger();
        final AtomicInteger handoverReadFailures = new AtomicInteger();

        BlockingStorage(CheckpointStorage delegate) {
            this.delegate = delegate;
        }

        // A read on such a thread waits until unblock()
        void blockReadsOn(Predicate<Thread> predicate) {
            blockOn = predicate;
        }

        // A read on such a thread waits until the latch is counted down, but no longer than a second
        void holdReadsOn(Predicate<Thread> predicate, CountDownLatch latch) {
            holdUntil = latch;
            blockOn = predicate;
        }

        // The next read of the subscription, by any thread, waits until releaseTheHeldRead(), and later reads of it do not
        void holdTheNextReadOf(String subscriptionId) {
            readToHold.set(subscriptionId);
        }

        void releaseTheHeldRead() {
            releaseHeldRead.countDown();
        }

        void unblock() {
            blockOn = thread -> false;
            release.countDown();
            releaseHeldRead.countDown();
        }

        // The next reads made while a resume replay hands over to the live delegate throw
        void failTheNextHandoverReads(int times) {
            handoverReadFailuresLeft.set(times);
        }

        private static boolean handsOverToTheLiveDelegate() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("resumeTheLiveDelegate")));
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (handoverReadFailuresLeft.get() > 0 && handsOverToTheLiveDelegate() && handoverReadFailuresLeft.getAndUpdate(left -> left > 0 ? left - 1 : 0) > 0) {
                handoverReadFailures.incrementAndGet();
                throw new IllegalStateException("The storage is unavailable");
            }
            if (readToHold.compareAndSet(subscriptionId, null)) {
                heldRead.countDown();
                awaitUninterrupted(releaseHeldRead);
            }
            if (blockOn.test(Thread.currentThread())) {
                CountDownLatch until = holdUntil;
                if (until != null) {
                    awaitUpTo(until, 1);
                } else {
                    blocked.countDown();
                    awaitUninterrupted(release);
                }
            }
            return delegate.read(subscriptionId);
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            return delegate.save(subscriptionId, checkpoint, condition);
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return delegate.evaluatesWriteConditions();
        }

        @Override
        public boolean evaluatesWriteConditionsFor(String subscriptionId) {
            return delegate.evaluatesWriteConditionsFor(subscriptionId);
        }

        @Override
        public OptionalLong writeVersion(String subscriptionId) {
            return delegate.writeVersion(subscriptionId);
        }

        @Override
        public void delete(String subscriptionId) {
            delegate.delete(subscriptionId);
        }

        @Override
        public boolean exists(String subscriptionId) {
            return delegate.exists(subscriptionId);
        }

        @Override
        public Optional<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
            return delegate.resolveFirstCheckpointRace(subscriptionId, candidate);
        }
    }

    /**
     * Reads the event store as it is, except that the history read of a replay fails a set number of times.
     */
    private static final class FlakyReader implements EventStoreQueries, PositionOrderedReader, CatchupReads {
        private final SpringMongoEventStore delegate;
        private final AtomicInteger failuresLeft = new AtomicInteger();
        final AtomicInteger failures = new AtomicInteger();
        volatile @Nullable Thread lastFailedOn;

        FlakyReader(SpringMongoEventStore delegate) {
            this.delegate = delegate;
        }

        void failTheNext(int times) {
            failuresLeft.set(times);
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            failIfScheduledTo();
            return delegate.readInPositionOrder(filter, range);
        }

        private void failIfScheduledTo() {
            if (Thread.currentThread().getName().startsWith(REPLAY_THREAD_PREFIX) && failuresLeft.getAndUpdate(left -> left > 0 ? left - 1 : 0) > 0) {
                failures.incrementAndGet();
                lastFailedOn = Thread.currentThread();
                throw new IllegalStateException("The event store is unavailable");
            }
        }

        // The history read of a replay goes through the scope the delegate opens, so the failure applies to it
        @Override
        public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
            return new ForwardingCatchupReadScope(delegate.openCatchupReadScope(notBefore)) {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    failIfScheduledTo();
                    return super.readInPositionOrder(filter, range);
                }
            };
        }

        @Override
        public long currentPosition() {
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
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
    }

    /**
     * Passes everything on to the model it is made over, and says nothing about being a wrapper of it, so no
     * capability of that model can be found through it.
     */
    private static class DelegatingModel implements CheckpointAwareSubscriptionModel {
        final CheckpointAwareSubscriptionModel delegate;

        DelegatingModel(CheckpointAwareSubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribePaused(subscriptionId, filter, startAt, action);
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
        public void shutdown() {
            delegate.shutdown();
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return delegate.globalCheckpoint();
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return delegate.canResumeFrom(checkpoint);
        }
    }

    /**
     * A catch-up model that is the one it extends, except that it can fail to take the handover lock while a replay a
     * resume at a position held is put back, or while a replay is registered.
     */
    private static final class HandoverLockFailingModel extends StreamCatchupSubscriptionModel {
        private volatile @Nullable RuntimeException failWhilePuttingBack;
        private final AtomicReference<@Nullable RuntimeException> failWhileRegistering = new AtomicReference<>();

        HandoverLockFailingModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, CatchupSubscriptionModelConfig config) {
            super(subscriptionModel, eventStoreQueries, config);
        }

        void failWhilePuttingBack(RuntimeException failure) {
            failWhilePuttingBack = failure;
        }

        // Fails the next time a replay a resume started is registered
        void failWhileRegistering(RuntimeException failure) {
            failWhileRegistering.set(failure);
        }

        @Override
        protected HandoverLock lockHandover(String subscriptionId) {
            RuntimeException failure = failWhilePuttingBack;
            if (failure != null && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("putBack")))) {
                throw failure;
            }
            if (failWhileRegistering.get() != null && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("startCatchupAsync")))) {
                RuntimeException registrationFailure = failWhileRegistering.getAndSet(null);
                if (registrationFailure != null) {
                    throw registrationFailure;
                }
            }
            return super.lockHandover(subscriptionId);
        }
    }

    /**
     * A wrapper of the model it is made over, whose first cancel runs a step and then throws without reaching that model,
     * so the model still holds the subscription. Every later cancel goes through.
     */
    private static final class CancelFailingModel extends DelegatingModel implements SubscriptionModelWrapper, RepositionableSubscriptions {
        static final String UNAVAILABLE = "The live delegate cannot cancel";
        private final AtomicBoolean failed = new AtomicBoolean();
        private final CountDownLatch startCheckedPaused = new CountDownLatch(1);
        private final Runnable beforeItFails;
        private final boolean failsTheCancel;

        CancelFailingModel(CheckpointAwareSubscriptionModel delegate) {
            this(delegate, () -> {
            });
        }

        CancelFailingModel(CheckpointAwareSubscriptionModel delegate, Runnable beforeItFails) {
            this(delegate, beforeItFails, true);
        }

        // With failsTheCancel false, the first cancel runs the step and then goes through like every other
        CancelFailingModel(CheckpointAwareSubscriptionModel delegate, Runnable beforeItFails, boolean failsTheCancel) {
            super(delegate);
            this.beforeItFails = beforeItFails;
            this.failsTheCancel = failsTheCancel;
        }

        void awaitStartCheckingPausedSubscriptions() {
            await("the start checks which subscriptions are paused while the cancel is still in progress").atMost(10, SECONDS)
                    .until(() -> startCheckedPaused.getCount() == 0);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            boolean paused = super.isPaused(subscriptionId);
            if (failed.get() && isRunning()) {
                startCheckedPaused.countDown();
            }
            return paused;
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            if (failed.compareAndSet(false, true)) {
                beforeItFails.run();
                if (failsTheCancel) {
                    throw new IllegalStateException(UNAVAILABLE);
                }
            }
            super.cancelSubscription(subscriptionId);
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return RepositionableSubscriptions.findIn(delegate)
                    .orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " is not repositionable"))
                    .resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return RepositionableSubscriptions.findIn(delegate).map(model -> model.restartsAt(checkpoint)).orElse(true);
        }
    }

    /**
     * A wrapper of the model it is made over, whose first cancel reports every subscription as not paused until it is
     * ended, and then throws without reaching that model, so the model still holds the subscription paused. Every later
     * cancel goes through.
     */
    private static final class UnpausingCancelFailingModel extends DelegatingModel implements SubscriptionModelWrapper, RepositionableSubscriptions {
        static final String UNAVAILABLE = "The live delegate cannot cancel";
        final CountDownLatch inCancel = new CountDownLatch(1);
        private final CountDownLatch endCancel = new CountDownLatch(1);
        private final AtomicBoolean failed = new AtomicBoolean();
        private volatile boolean reportsNotPaused;
        private volatile @Nullable Thread whenAskedBy;
        private volatile @Nullable Runnable whenAsked;
        private final Runnable inTheCancel;

        UnpausingCancelFailingModel(CheckpointAwareSubscriptionModel delegate) {
            this(delegate, () -> {
            });
        }

        // Runs the step in the first cancel, while the subscription reads as not paused
        UnpausingCancelFailingModel(CheckpointAwareSubscriptionModel delegate, Runnable inTheCancel) {
            super(delegate);
            this.inTheCancel = inTheCancel;
        }

        void endTheCancel() {
            endCancel.countDown();
        }

        // Runs the step once, after the start has read the false answer and before it receives it.
        void endTheCancelWhenAskedByTheStartOf(Thread thread, Runnable step) {
            whenAsked = step;
            whenAskedBy = thread;
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            if (failed.compareAndSet(false, true)) {
                reportsNotPaused = true;
                inCancel.countDown();
                inTheCancel.run();
                awaitUninterrupted(endCancel);
                reportsNotPaused = false;
                throw new IllegalStateException(UNAVAILABLE);
            }
            super.cancelSubscription(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            boolean paused = !reportsNotPaused && super.isPaused(subscriptionId);
            Runnable step = whenAsked;
            if (step != null && Thread.currentThread() == whenAskedBy && reportsNotPaused) {
                whenAsked = null;
                step.run();
            }
            return paused;
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return RepositionableSubscriptions.findIn(delegate)
                    .orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " is not repositionable"))
                    .resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return RepositionableSubscriptions.findIn(delegate).map(model -> model.restartsAt(checkpoint)).orElse(true);
        }
    }

    /**
     * A wrapper of the model it is made over, whose first cancel runs a step once that model has cancelled.
     */
    private static final class CancelFollowedByModel extends DelegatingModel implements SubscriptionModelWrapper, RepositionableSubscriptions {
        private final AtomicBoolean followed = new AtomicBoolean();
        private final Runnable afterTheCancel;

        CancelFollowedByModel(CheckpointAwareSubscriptionModel delegate, Runnable afterTheCancel) {
            super(delegate);
            this.afterTheCancel = afterTheCancel;
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            super.cancelSubscription(subscriptionId);
            if (followed.compareAndSet(false, true)) {
                afterTheCancel.run();
            }
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return RepositionableSubscriptions.findIn(delegate)
                    .orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " is not repositionable"))
                    .resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return RepositionableSubscriptions.findIn(delegate).map(model -> model.restartsAt(checkpoint)).orElse(true);
        }
    }

    /**
     * A wrapper of the model it is made over, which waits before it holds the first subscription paused.
     */
    private static final class HoldingModel extends DelegatingModel implements SubscriptionModelWrapper, RepositionableSubscriptions {
        final CountDownLatch enteredSubscribePaused = new CountDownLatch(1);
        final CountDownLatch releaseSubscribePaused = new CountDownLatch(1);

        HoldingModel(CheckpointAwareSubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            if (enteredSubscribePaused.getCount() > 0) {
                enteredSubscribePaused.countDown();
                awaitUninterrupted(releaseSubscribePaused);
            }
            return super.subscribePaused(subscriptionId, filter, startAt, action);
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return RepositionableSubscriptions.findIn(delegate)
                    .orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " is not repositionable"))
                    .resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return RepositionableSubscriptions.findIn(delegate).map(model -> model.restartsAt(checkpoint)).orElse(true);
        }
    }

    /**
     * A wrapper of the model it is made over, whose first subscribe throws without reaching that model. Every later
     * subscribe goes through.
     */
    private static final class SubscribeFailingModel extends DelegatingModel implements SubscriptionModelWrapper, RepositionableSubscriptions {
        static final String UNAVAILABLE = "The live delegate cannot subscribe";
        private final AtomicBoolean failed = new AtomicBoolean();

        SubscribeFailingModel(CheckpointAwareSubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            if (failed.compareAndSet(false, true)) {
                throw new IllegalStateException(UNAVAILABLE);
            }
            return super.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return RepositionableSubscriptions.findIn(delegate)
                    .orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " is not repositionable"))
                    .resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return RepositionableSubscriptions.findIn(delegate).map(model -> model.restartsAt(checkpoint)).orElse(true);
        }
    }

    /**
     * A wrapper of the model it is made over that no longer has the live start named by {@link #LOST}.
     */
    private static final class LiveStartLosingModel extends DelegatingModel implements SubscriptionModelWrapper, RepositionableSubscriptions {
        static final String LOST = "aged out live start";

        LiveStartLosingModel(CheckpointAwareSubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return !checkpoint.asString().equals(LOST) && super.canResumeFrom(checkpoint);
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return delegate;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return RepositionableSubscriptions.findIn(delegate)
                    .orElseThrow(() -> new UnsupportedOperationException(delegate.getClass().getSimpleName() + " is not repositionable"))
                    .resumeSubscription(subscriptionId, startAt);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return RepositionableSubscriptions.findIn(delegate).map(model -> model.restartsAt(checkpoint)).orElse(true);
        }
    }
}
