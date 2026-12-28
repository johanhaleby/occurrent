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

package org.occurrent.subscription.mongodb.nativedriver.blocking;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.bson.BsonDocument;
import org.bson.BsonElement;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.invocation.Invocation;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.internal.ExecutorShutdown;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static java.time.ZoneOffset.UTC;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.awaitility.Awaitility.await;
import static org.awaitility.Durations.FIVE_SECONDS;
import static org.awaitility.Durations.TEN_SECONDS;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.occurrent.filter.Filter.type;
import static org.occurrent.functional.CheckedFunction.unchecked;
import static org.occurrent.time.TimeConversion.toLocalDateTime;

/**
 * A {@link NativeMongoSubscriptionModel} subscribed at the present records where the present is when MongoDB's reply
 * to the operation time question has no {@code operationTime}, by reading its change stream once. These tests stub the
 * reply, and either let that read go to the real replica set or answer it themselves, so a refusal and a read that
 * returns an event can be arranged. The read is the first {@code watch(..)} with an empty pipeline, so every
 * subscription here has a filter, which gives the change stream it opens a pipeline of its own.
 */
@Testcontainers
@Timeout(30)
@DisplayName("NativeMongoSubscriptionModelNoOperationTime")
@DisplayNameGeneration(ReplaceUnderscores.class)
class NativeMongoSubscriptionModelNoOperationTimeTest {

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion()
                    .withReuse(true)
                    .withReplicaSet();

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final AtomicInteger repliesWithoutOperationTime = new AtomicInteger();
    private final AtomicReference<Runnable> beforeNextCursor = new AtomicReference<>();
    // What answers the read that records the present, or nothing to let it go to the real change stream
    private final AtomicReference<Supplier<MongoChangeStreamCursor<ChangeStreamDocument<Document>>>> presentRead = new AtomicReference<>();
    private final AtomicInteger presentReads = new AtomicInteger();
    private final AtomicBoolean historyLost = new AtomicBoolean();
    // Loses the history as the next change stream with the subscription's pipeline opens, rather than when its cursor is read
    private final AtomicBoolean historyLostWhenOpening = new AtomicBoolean();
    // The change streams the model opened with its subscription's pipeline, as spies, so the position each opened at can be read back
    private final List<ChangeStreamIterable<Document>> opened = new CopyOnWriteArrayList<>();
    private final List<CountDownLatch> heldReads = new CopyOnWriteArrayList<>();
    // Holds the run of the first change stream that is read, right after the read returns, when it is set
    private final AtomicReference<HoldsTheFirstReply> holdsTheFirstReply = new AtomicReference<>();
    private MongoClient mongoClient;
    private MongoDatabase database;
    private MongoCollection<Document> eventCollection;
    private MongoEventStore mongoEventStore;
    private final Logger modelLog = (Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private ThreadPoolExecutor subscriptionExecutor;
    private NativeMongoSubscriptionModel subscriptionModel;

    @BeforeEach
    void createEventStore() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".noOperationTime");
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        eventCollection = database.getCollection(requireNonNull(connectionString.getCollection()));
        mongoEventStore = new MongoEventStore(mongoClient, connectionString.getDatabase(), connectionString.getCollection(), new EventStoreConfig(TimeRepresentation.RFC_3339_STRING));
        subscriptionExecutor = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 60, TimeUnit.SECONDS, new SynchronousQueue<>());
        logged.start();
        modelLog.addAppender(logged);
    }

    @AfterEach
    void shutdown() {
        modelLog.detachAppender(logged);
        logged.stop();
        heldReads.forEach(CountDownLatch::countDown);
        HoldsTheFirstReply held = holdsTheFirstReply.get();
        if (held != null) {
            held.release.countDown();
        }
        if (subscriptionModel != null) {
            subscriptionModel.shutdown();
        }
        ExecutorShutdown.shutdownSafely(subscriptionExecutor, 10, TimeUnit.SECONDS);
        mongoClient.close();
    }

    @Test
    void a_rewind_paused_after_pinning_the_present_keeps_its_id_if_the_inherited_checkpoint_is_refused() throws InterruptedException {
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String id = UUID.randomUUID().toString();
        var handled = new CopyOnWriteArrayList<String>();
        assertThat(subscriptionModel.subscribe(id, filter(), StartAt.now(), event -> handled.add(event.getId())).waitUntilStarted(FIVE_SECONDS)).isTrue();
        NameDefined first = nameDefined("first");
        mongoEventStore.write("1", 0, serialize(first));
        await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).containsExactly(first.eventId()));
        subscriptionModel.pauseSubscription(id);

        NameDefined duringPause = nameDefined("during pause");
        mongoEventStore.write("2", 0, serialize(duringPause));
        StartAt invalid = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        AtomicReference<StartAt> rewind = new AtomicReference<>(StartAt.now());
        CountDownLatch openingCursor = new CountDownLatch(1);
        CountDownLatch finishOpening = new CountDownLatch(1);
        beforeNextCursor.set(() -> {
            openingCursor.countDown();
            awaitRewind(finishOpening);
        });
        try {
            subscriptionModel.resumeSubscription(id, StartAt.dynamic(rewind::get));
            assertThat(openingCursor.await(5, TimeUnit.SECONDS)).as("cursor opening after the present was pinned").isTrue();
            subscriptionModel.pauseSubscription(id);
            rewind.set(invalid);
            finishOpening.countDown();

            Subscription refused = subscriptionModel.resumeSubscription(id);
            assertThat(catchThrowable(() -> refused.waitUntilStarted(FIVE_SECONDS)))
                    .isInstanceOfSatisfying(UnsupportedStartAtException.class, failure -> assertThat(failure.startAt()).isSameAs(invalid));
            assertThat(subscriptionModel.isPaused(id)).as("the inherited rewind refusal leaves the id paused").isTrue();

            assertThat(subscriptionModel.resumeSubscription(id).waitUntilStarted(FIVE_SECONDS)).isTrue();
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).containsExactly(first.eventId(), duringPause.eventId()));
        } finally {
            finishOpening.countDown();
        }
    }

    private static void awaitRewind(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).as("release of the rewind").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    void a_pause_and_resume_after_the_action_of_the_first_event_threw_delivers_that_event_again_when_mongodb_sent_no_operation_time() {
        // Given: a backoff of 2 s between attempts, so the pause comes during the first backoff
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), RetryStrategy.fixed(2000), Duration.ofSeconds(5));
        AtomicBoolean failing = new AtomicBoolean(true);
        AtomicInteger failures = new AtomicInteger();
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
            if (failing.get()) {
                failures.incrementAndGet();
                throw new IllegalStateException("expected");
            }
            handled.add(cloudEvent.getId());
        }).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        NameDefined e2 = nameDefined("name2");
        mongoEventStore.write("1", 0, serialize(e1));
        await().atMost(FIVE_SECONDS).until(() -> failures.get() >= 1);

        // When: paused while the retry backs off, then resumed once the listener works again
        subscriptionModel.pauseSubscription(subscriptionId);
        failing.set(false);
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        mongoEventStore.write("2", 0, serialize(e2));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e2.eventId()));

        // Then
        assertThat(handled).containsExactly(e1.eventId(), e2.eventId());
        assertThat(repliesWithoutOperationTime).as("replies without an operation time").hasValueGreaterThan(0);
    }

    @Test
    void a_pause_and_resume_while_the_action_of_the_second_of_two_events_in_one_write_fails_does_not_deliver_the_first_again() {
        // Given: two events written together, so the position recorded for the present is before both
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), RetryStrategy.fixed(2000), Duration.ofSeconds(5));
        AtomicBoolean failing = new AtomicBoolean(true);
        AtomicInteger failuresOnE2 = new AtomicInteger();
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        NameDefined e1 = nameDefined("name1");
        NameDefined e2 = nameDefined("name2");
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
            if (cloudEvent.getId().equals(e2.eventId()) && failing.get()) {
                failuresOnE2.incrementAndGet();
                throw new IllegalStateException("expected");
            }
            handled.add(cloudEvent.getId());
        }).waitUntilStarted(Duration.ofSeconds(10));
        List<CloudEvent> both = new ArrayList<>(serialize(e1));
        both.addAll(serialize(e2));
        mongoEventStore.write("1", 0, both);
        await().atMost(FIVE_SECONDS).until(() -> handled.contains(e1.eventId()) && failuresOnE2.get() >= 1);

        // When: paused while the second event's action fails, then resumed once it works again
        subscriptionModel.pauseSubscription(subscriptionId);
        failing.set(false);
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e2.eventId()));

        // Then
        assertThat(handled).containsExactly(e1.eventId(), e2.eventId());
        assertThat(repliesWithoutOperationTime).as("replies without an operation time").hasValueGreaterThan(0);
    }

    @Test
    void an_empty_read_of_the_change_stream_records_its_resume_token_as_the_present_and_an_event_written_while_paused_is_delivered() {
        // Given: a real change stream that has nothing to read, so the resume token is the one the server sent with the empty batch
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();

        // When
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(repliesWithoutOperationTime).as("replies without an operation time").hasValueGreaterThan(0);
        assertThat(callsTo("startAfter", opened.get(0))).as("positions the first change stream opened after").singleElement()
                .isInstanceOfSatisfying(BsonDocument.class, resumeToken -> assertThat(resumeToken).containsKey("_data"));
        assertThat(callsTo("startAtOperationTime", opened.get(0))).as("operation times the first change stream opened at").isEmpty();
        assertThat(handled).containsExactly(e1.eventId());
    }

    @Test
    void a_read_of_the_change_stream_that_returns_an_event_records_the_commit_time_of_that_event_as_the_present() {
        // Given: an event that the read returns, so the present is its commit time
        NameDefined e0 = nameDefined("name0");
        ChangeStreamDocument<Document> readOfE0;
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> observer = eventCollection.watch().cursor()) {
            mongoEventStore.write("0", 0, serialize(e0));
            AtomicReference<ChangeStreamDocument<Document>> observed = new AtomicReference<>();
            await().atMost(FIVE_SECONDS).until(() -> {
                observed.compareAndSet(null, observer.tryNext());
                return observed.get() != null;
            });
            readOfE0 = observed.get();
        }
        presentRead.set(() -> cursorReading(readOfE0, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();

        // When
        subscriptionModel.subscribe(UUID.randomUUID().toString(), filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(callsTo("startAtOperationTime", opened.get(0))).as("operation times the first change stream opened at").containsExactly(readOfE0.getClusterTime());
        assertThat(handled).containsExactly(e0.eventId(), e1.eventId());
    }

    @Test
    void a_pause_and_resume_right_after_subscribe_skips_no_event_written_before_the_read_that_records_the_present_returns() {
        // Given: a read that returns when released, from a position taken before any event was written, and a later position for any other read
        BsonDocument resumeTokenBeforeTheEvents = realResumeToken();
        AtomicReference<BsonDocument> resumeTokenAfterTheEvents = new AtomicReference<>();
        CountDownLatch released = new CountDownLatch(1);
        heldReads.add(released);
        AtomicInteger reads = new AtomicInteger();
        presentRead.set(() -> reads.getAndIncrement() == 0 ? cursorHeldUntil(released, resumeTokenBeforeTheEvents) : cursorReading(null, resumeTokenAfterTheEvents.get()));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();

        // When: paused and resumed while the read is held, with two events written and a third after it returns
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId()));
        subscriptionModel.pauseSubscription(subscriptionId);
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId);
        NameDefined e1 = nameDefined("name1");
        NameDefined e2 = nameDefined("name2");
        NameDefined e3 = nameDefined("name3");
        mongoEventStore.write("1", 0, serialize(e1));
        mongoEventStore.write("2", 0, serialize(e2));
        resumeTokenAfterTheEvents.set(realResumeToken());
        released.countDown();
        resumed.waitUntilStarted(Duration.ofSeconds(10));
        mongoEventStore.write("3", 0, serialize(e3));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e3.eventId()));

        // Then
        assertThat(handled).containsExactly(e1.eventId(), e2.eventId(), e3.eventId());
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
    }

    @Test
    void a_running_model_refuses_a_subscription_at_the_present_when_the_read_of_the_change_stream_returns_no_event_and_no_resume_token() {
        // Given
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();

        // When
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId()));

        // Then
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));
        assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageContaining("MongoDB gave neither an operation time nor a change stream position").hasMessageContaining(subscriptionId);
        await().atMost(FIVE_SECONDS).until(() -> refused.contains(subscriptionId));
        assertThat(refused).containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
        assertThat(subscriptionModel.isRunning(subscriptionId)).isFalse();
        assertThat(subscriptionModel.isPaused(subscriptionId)).isFalse();
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(opened.size()).as("number of change streams opened for the subscription").isZero();
    }

    @Test
    void a_running_model_refuses_a_subscription_at_the_present_when_the_read_of_the_change_stream_returns_an_event_without_a_commit_time() {
        // Given
        ChangeStreamDocument<Document> withoutCommitTime = mock(ChangeStreamDocument.class);
        presentRead.set(() -> cursorReading(withoutCommitTime, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        String subscriptionId = UUID.randomUUID().toString();

        // When
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });

        // Then
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));
        assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        await().atMost(FIVE_SECONDS).until(() -> refused.contains(subscriptionId));
        assertThat(refused).containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
        assertThat(subscriptionModel.isRunning(subscriptionId)).isFalse();
        assertThat(subscriptionModel.isPaused(subscriptionId)).isFalse();
    }

    @Test
    void a_stopped_model_refuses_a_subscription_at_the_present_when_the_read_of_the_change_stream_returns_no_event_and_no_resume_token_and_start_throws() {
        // Given
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        subscriptionModel.stop();
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused until the model starts").isTrue();

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.start(true));

        // Then
        assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageContaining("MongoDB gave neither an operation time nor a change stream position").hasMessageContaining(subscriptionId);
        assertThat(catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)))).isExactlyInstanceOf(UnsupportedStartAtException.class);
        await().atMost(FIVE_SECONDS).until(() -> refused.contains(subscriptionId));
        assertThat(refused).containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
        assertThat(subscriptionModel.isRunning(subscriptionId)).isFalse();
        assertThat(subscriptionModel.isPaused(subscriptionId)).isFalse();
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
    }

    @Test
    void a_stopped_model_refuses_a_subscription_at_the_present_when_the_read_of_the_change_stream_returns_an_event_without_a_commit_time_and_start_throws() {
        // Given
        ChangeStreamDocument<Document> withoutCommitTime = mock(ChangeStreamDocument.class);
        presentRead.set(() -> cursorReading(withoutCommitTime, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        subscriptionModel.stop();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.start(true));

        // Then
        assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        await().atMost(FIVE_SECONDS).until(() -> refused.contains(subscriptionId));
        assertThat(refused).containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
    }

    @Test
    void resuming_a_subscription_that_has_run_at_the_present_is_held_paused_when_the_read_of_the_change_stream_returns_no_event_and_no_resume_token_and_resuming_it_asks_again() {
        // Given: a subscription that has run, and a server whose change stream gives no position now
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));

        // When
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());

        // Then: held paused, with the handle it returned told, and not refused
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position")
                .hasMessageContaining("It is paused, and resuming it asks MongoDB again.").hasMessageNotContaining("Subscribe it at a checkpoint");
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(refused).as("start refusals told").isEmpty();
        waitAtMostFor(FIVE_SECONDS, () -> !errorsLoggedAbout(subscriptionId).isEmpty());
        assertThat(errorsLoggedAbout(subscriptionId)).as("errors logged").singleElement().satisfies(message -> {
            assertThat(message).contains("Cannot open the change stream of subscription").contains("at the present");
            assertThat(message).contains("It is paused, and resuming it asks MongoDB again.");
        });

        // And when it is resumed once the server gives a position again
        int readsBeforeTheResume = presentReads.get();
        BsonDocument position = realResumeToken();
        presentRead.set(() -> cursorReading(null, position));
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(presentReads.get() - readsBeforeTheResume).as("reads of the change stream that records the present for the resume").isEqualTo(1);
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
        assertThat(refused).as("start refusals told").isEmpty();
    }

    @Test
    void a_dynamic_position_that_answers_a_checkpoint_opens_at_it_and_is_not_refused_when_the_read_of_the_change_stream_gives_no_position() {
        // Given: an event written after the checkpoint, and a server whose change stream gives no position
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = subscriptionModel.subscribe(UUID.randomUUID().toString(), filter(), StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)), cloudEvent -> handled.add(cloudEvent.getId()));
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(thrown).as("thrown by the handle").isNull();
        assertThat(handled).containsExactly(e1.eventId());
        assertThat(callsTo("startAtOperationTime", opened.get(0))).containsExactly(checkpoint.operationTime);
        assertThat(refused).isEmpty();
    }

    @Test
    void a_history_loss_listener_is_asked_about_the_resume_token_the_empty_read_recorded_and_the_subscription_it_takes_over_ends_paused() {
        // Given: a subscription at now whose read of the change stream is empty and gives a resume token, and a listener that takes it over
        BsonDocument resumeToken = realResumeToken();
        presentRead.set(() -> cursorReading(null, resumeToken));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<Checkpoint> askedAbout = new CopyOnWriteArrayList<>();
        AtomicInteger restarts = new AtomicInteger();
        subscriptionModel.addHistoryLossListener(new HistoryLossListener() {
            @Override
            public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
                askedAbout.add(lostFrom);
                return HistoryLossHandling.takeOver(() -> {
                });
            }

            @Override
            public void restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, BooleanSupplier stillCurrent) {
                restarts.incrementAndGet();
            }
        });
        String subscriptionId = UUID.randomUUID().toString();

        // When: the history is lost on the first read of the subscription's change stream, before any batch came back
        historyLost.set(true);
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        waitAtMostFor(TEN_SECONDS, () -> !askedAbout.isEmpty() && subscriptionModel.isPaused(subscriptionId));

        // Then
        assertThat(askedAbout).as("positions the listener was asked about").containsExactly(new MongoResumeTokenCheckpoint(resumeToken));
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(restarts).as("restarts from now the listener was told about").hasValue(0);
    }

    @Test
    void a_run_that_restarts_from_now_after_its_history_was_lost_is_held_paused_when_the_read_of_the_change_stream_gives_no_position_and_resuming_it_asks_again() {
        // Given: a subscription that has started
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        Subscription started = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId()));
        started.waitUntilStarted(Duration.ofSeconds(10));

        // When: its history is lost while the server gives no position to restart from
        presentRead.set(() -> cursorReading(null, null));
        historyLost.set(true);
        waitAtMostFor(TEN_SECONDS, () -> subscriptionModel.isPaused(subscriptionId));

        // Then
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(catchThrowable(() -> started.waitUntilStarted(Duration.ofSeconds(1)))).as("thrown by the handle it started on").isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(refused).as("start refusals told").isEmpty();

        // And when it is resumed once the server gives a position again
        presentRead.set(null);
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        assertThat(started.waitUntilStarted(Duration.ofSeconds(1))).as("handle it started on answers started once the resume started it").isTrue();
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(handled).containsExactly(e1.eventId());
        assertThat(subscriptionModel.isRunning(subscriptionId)).isTrue();
        assertThat(refused).isEmpty();
    }

    @Test
    void a_resumed_run_that_loses_its_history_as_it_opens_is_held_paused_when_the_read_of_the_change_stream_gives_no_position_and_resuming_it_asks_again() {
        // Given: a paused subscription
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);

        // When: its history is lost as the resumed run opens its change stream, while the server gives no position to restart from
        subscriptionModel.resumeSubscription(subscriptionId);
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() > 0 && subscriptionModel.isPaused(subscriptionId));

        // Then
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(refused).as("start refusals told").isEmpty();

        // And when it is resumed once the server gives a position again
        presentRead.set(null);
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(handled).containsExactly(e1.eventId());
        assertThat(subscriptionModel.isRunning(subscriptionId)).isTrue();
        assertThat(refused).isEmpty();
    }

    @Test
    void a_held_subscription_stays_held_paused_when_it_is_resumed_and_the_read_of_the_change_stream_still_gives_no_position() {
        // Given: a subscription held paused after its history was lost while the server gave no position
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        presentRead.set(() -> cursorReading(null, null));
        historyLost.set(true);
        waitAtMostFor(TEN_SECONDS, () -> subscriptionModel.isPaused(subscriptionId));
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("held paused before the resume").isTrue();
        int readsBeforeTheResume = presentReads.get();

        // When: it is resumed without a position and the server still gives none
        subscriptionModel.resumeSubscription(subscriptionId);
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() > readsBeforeTheResume && subscriptionModel.isPaused(subscriptionId));

        // Then
        assertThat(presentReads.get()).as("reads of the change stream that records the present, the resume asking again").isGreaterThan(readsBeforeTheResume);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(refused).as("start refusals told").isEmpty();
    }

    @Test
    void a_subscription_at_a_checkpoint_that_loses_its_history_as_it_first_opens_is_held_paused_when_the_read_of_the_change_stream_gives_no_position() {
        // Given: a checkpoint, and a server whose change stream gives no position
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();

        // When: its history is lost as it opens for the first time
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.checkpoint(checkpoint), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() > 0 && subscriptionModel.isPaused(subscriptionId));
        Throwable thrownByTheHandle = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(1)));
        Throwable thrownWithoutATimeout = catchThrowable(() -> assertTimeoutPreemptively(Duration.ofSeconds(5), () -> subscription.waitUntilStarted()));

        // Then
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(refused).as("start refusals told").isEmpty();
        assertThat(thrownByTheHandle).as("thrown by the handle it was subscribed on").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(thrownWithoutATimeout).as("thrown by the handle it was subscribed on, waiting with no timeout").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");

        // And when it is resumed once the server gives a position again
        presentRead.set(null);
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(handled).containsExactly(e1.eventId());
        assertThat(refused).isEmpty();
    }

    @Test
    void the_handle_of_a_subscription_held_paused_before_it_started_answers_that_it_started_once_a_resume_has_started_it() {
        // Given: a subscription made at a checkpoint, held paused after its history was lost as it first opened, so its handle throws
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.checkpoint(checkpoint), cloudEvent -> {
        });
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() > 0 && subscriptionModel.isPaused(subscriptionId));
        Throwable thrownWhileHeld = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(1)));
        assertThat(thrownWhileHeld).as("thrown by the handle while the subscription is held").isExactlyInstanceOf(UnsupportedStartAtException.class);

        // When: the server gives a position again and a resume starts it
        presentRead.set(null);
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));

        // Then: the handle it was subscribed on answers that it started, and does not throw
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(1))).as("handle it was subscribed on answers started").isTrue();
        assertThat(catchThrowable(() -> assertTimeoutPreemptively(Duration.ofSeconds(5), () -> subscription.waitUntilStarted()))).as("thrown by the handle it was subscribed on, waiting with no timeout").isNull();
    }

    @Test
    void a_held_subscription_made_at_a_checkpoint_is_held_paused_again_when_it_is_resumed_and_the_read_of_the_change_stream_still_gives_no_position() {
        // Given: a subscription made at a checkpoint, held paused after its history was lost as it first opened
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.checkpoint(checkpoint), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() > 0 && subscriptionModel.isPaused(subscriptionId));
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("held paused before the resume").isTrue();
        int readsBeforeTheResume = presentReads.get();

        // When: it is resumed without a position and the server still gives none
        subscriptionModel.resumeSubscription(subscriptionId);
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() > readsBeforeTheResume);
        waitAtMostFor(TEN_SECONDS, () -> subscriptionModel.isPaused(subscriptionId) || refused.contains(subscriptionId));

        // Then
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(refused).as("start refusals told").isEmpty();
        assertThat(presentReads.get() - readsBeforeTheResume).as("reads of the change stream that records the present for the resume, the read at the opening and none by the question").isEqualTo(1);

        // And when it is resumed once the server gives a position again
        presentRead.set(null);
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(handled).as("events handled").containsExactly(e1.eventId());
        assertThat(refused).as("start refusals told").isEmpty();
    }

    @Test
    void a_held_subscription_resumed_at_the_present_is_held_paused_again_when_the_read_of_the_change_stream_still_gives_no_position_and_resuming_it_asks_again() {
        // Given: a subscription held paused after its history was lost while the server gave no position
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        presentRead.set(() -> cursorReading(null, null));
        historyLost.set(true);
        waitAtMostFor(TEN_SECONDS, () -> subscriptionModel.isPaused(subscriptionId));
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("held paused before the resume").isTrue();
        int readsBeforeTheResume = presentReads.get();

        // When: it is resumed at the present and the server still gives no position
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());

        // Then: held paused again, with the handle it returned told, and not refused
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position")
                .hasMessageContaining("It is paused, and resuming it asks MongoDB again.").hasMessageNotContaining("Subscribe it at a checkpoint");
        assertThat(presentReads.get() - readsBeforeTheResume).as("reads of the change stream that records the present for the resume").isEqualTo(1);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(refused).as("start refusals told").isEmpty();

        // And when it is resumed once the server gives a position again
        BsonDocument position = realResumeToken();
        presentRead.set(() -> cursorReading(null, position));
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(presentReads.get() - readsBeforeTheResume).as("reads of the change stream that records the present since the first resume").isEqualTo(2);
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
        assertThat(refused).as("start refusals told").isEmpty();
    }

    @Test
    void a_dynamic_resume_that_resolves_to_the_present_is_held_paused_when_the_read_of_the_change_stream_gives_no_position_and_resuming_it_asks_again() {
        // Given: a subscription that has run and is paused, and a server whose change stream gives no position now
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));

        // When: it is resumed at a position that resolves to the present
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.dynamic(ctx -> StartAt.now()));

        // Then: held paused, with the handle it returned told, and not refused
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(refused).as("start refusals told").isEmpty();

        // And when it is resumed once the server gives a position again
        int readsBeforeTheResume = presentReads.get();
        BsonDocument position = realResumeToken();
        presentRead.set(() -> cursorReading(null, position));
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(presentReads.get() - readsBeforeTheResume).as("reads of the change stream that records the present for the second resume").isEqualTo(1);
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
        assertThat(refused).as("start refusals told").isEmpty();
    }

    @Test
    void a_dynamic_resume_that_loses_its_history_as_it_opens_falls_back_to_the_restart_from_now_and_is_held_paused_when_the_read_of_the_change_stream_gives_no_position() {
        // Given: a subscription that has run and is paused, a checkpoint, and a server whose change stream gives no position now
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);

        // When: it is resumed at a position that resolves to a checkpoint, whose history is lost as the change stream opens
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)));
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() > 0 && subscriptionModel.isPaused(subscriptionId));

        // Then: the restart from now asked MongoDB, which gave no position, so it is held paused and not refused
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(refused).as("start refusals told").isEmpty();

        // And when it is resumed once the server gives a position again
        BsonDocument position = realResumeToken();
        presentRead.set(() -> cursorReading(null, position));
        subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));
        assertThat(presentReads).as("reads of the change stream that records the present, the resume asking again").hasValue(2);
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
        assertThat(refused).as("start refusals told").isEmpty();
    }

    @Test
    void a_subscription_at_the_present_is_refused_when_the_read_of_the_change_stream_gives_no_position_and_the_retry_strategy_maps_errors() {
        // Given: a retry strategy that wraps every error it sees, and a server whose change stream gives no position
        AtomicInteger mapped = new AtomicInteger();
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), mappingErrors(mapped));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        String subscriptionId = UUID.randomUUID().toString();

        // When
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(FIVE_SECONDS, () -> refused.contains(subscriptionId));

        // Then
        assertThat(thrown).as("thrown by the handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(refused).as("start refusals told").containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(mapped).as("errors the retry strategy mapped").hasValue(0);
    }

    @Test
    void a_resume_of_a_subscription_at_the_present_is_refused_without_reading_the_present_again_when_the_read_at_the_subscribe_gave_no_position_and_the_retry_strategy_maps_errors() {
        // Given: a stopped model, a retry strategy that wraps every error it sees, and a subscription at now whose read at the subscribe gave no position
        AtomicInteger mapped = new AtomicInteger();
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), mappingErrors(mapped));
        subscriptionModel.stop();
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        BsonDocument position = realResumeToken();
        presentRead.set(() -> cursorReading(null, position));

        // When: it is resumed once the server gives a position
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId);
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(FIVE_SECONDS, () -> refused.contains(subscriptionId));

        // Then: refused with the answer of the read at the subscribe, and not asked again
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(refused).as("start refusals told").containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(mapped).as("errors the retry strategy mapped").hasValue(0);
    }

    @Test
    void the_read_of_the_change_stream_that_records_the_present_closes_its_cursor_when_it_returns_a_position() {
        // Given
        BsonDocument position = realResumeToken();
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = cursorReading(null, position);
        presentRead.set(() -> cursor);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));

        // When
        subscriptionModel.subscribe(UUID.randomUUID().toString(), filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));

        // Then
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        verify(cursor).close();
    }

    @Test
    void the_read_of_the_change_stream_that_records_the_present_closes_its_cursor_when_it_returns_no_position() {
        // Given
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = cursorReading(null, null);
        presentRead.set(() -> cursor);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));

        // When
        Subscription subscription = subscriptionModel.subscribe(UUID.randomUUID().toString(), filter(), StartAt.now(), cloudEvent -> {
        });
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));

        // Then
        assertThat(thrown).as("thrown by the handle").isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        verify(cursor).close();
    }

    @Test
    void a_dynamic_position_that_resolves_to_the_present_is_refused_when_the_read_of_the_change_stream_gives_no_position() {
        // Given: a server whose change stream gives no position
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        String subscriptionId = UUID.randomUUID().toString();

        // When
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> StartAt.now()), cloudEvent -> {
        });
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(TEN_SECONDS, () -> refused.contains(subscriptionId));

        // Then
        assertThat(thrown).as("thrown by the handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(refused).as("start refusals told").containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isFalse();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
        assertThat(cursorsOpened()).as("cursors of the subscription's change streams opened").isZero();
    }

    @Test
    void a_dynamic_position_that_resolves_to_the_present_on_a_stopped_model_is_refused_when_the_read_of_the_change_stream_gave_no_position_and_skips_no_event_written_since() {
        // Given: a stopped model, and a subscription whose position resolves to the present while the read at the subscribe gave no position
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        subscriptionModel.stop();
        String subscriptionId = UUID.randomUUID().toString();
        List<String> handled = new CopyOnWriteArrayList<>();
        Subscription subscription = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> StartAt.now()), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        presentRead.set(null);
        mongoEventStore.write("1", 0, serialize(nameDefined("written since the subscribe")));

        // When
        catchThrowable(() -> subscriptionModel.start(true));
        Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(10)));

        // Then: refused, and not started at a present later than the subscribe, which would skip the event
        assertThat(thrown).as("thrown by the handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(handled).as("events delivered").isEmpty();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void a_resume_at_now_on_a_stopped_model_reads_the_present_for_itself_and_is_not_refused_when_the_read_at_the_subscribe_gave_no_position() {
        // Given: a stopped model, and a subscription at now whose read at the subscribe gave no position
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        subscriptionModel.stop();
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        presentRead.set(null);

        // When: it is resumed at now once the server gives a position
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(thrown).as("thrown by the resume handle").isNull();
        assertThat(refused).as("start refusals told").isEmpty();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
    }

    @Test
    void a_dynamic_resume_that_falls_back_to_the_position_the_subscription_was_made_with_is_refused_and_skips_no_event_written_since_when_the_read_at_the_subscribe_gave_no_position() {
        // Given: a stopped model, a subscription at now whose read at the subscribe gave no position, and an event written since
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        subscriptionModel.stop();
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        List<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        presentRead.set(null);
        mongoEventStore.write("1", 0, serialize(nameDefined("written since the subscribe")));

        // When: it is resumed at a position that resolves to a checkpoint the change stream can't open at
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(7))));
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(FIVE_SECONDS, () -> refused.contains(subscriptionId));

        // Then: refused, and not opened at a present later than the subscribe, which would skip the event
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(refused).as("start refusals told").containsExactly(subscriptionId);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(handled).as("events delivered").isEmpty();
        assertThat(cursorsOpened()).as("cursors of the subscription's change streams opened").isZero();
    }

    @Test
    void a_resume_at_now_of_a_dynamic_subscription_that_started_when_the_read_at_the_subscribe_gave_no_position_reads_the_present_for_itself_and_is_not_refused() {
        // Given: a subscription made at a dynamic position that resolves to a checkpoint, whose read at the subscribe gave no position, and that is paused
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        presentRead.set(null);
        subscriptionModel.pauseSubscription(subscriptionId);

        // When: it is resumed at now once the server gives a position
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(thrown).as("thrown by the resume handle").isNull();
        assertThat(refused).as("start refusals told").isEmpty();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
    }

    @Test
    void a_run_of_a_dynamic_subscription_that_started_when_the_read_at_the_subscribe_gave_no_position_restarts_from_now_after_its_history_was_lost_and_is_not_held_paused() {
        // Given: a subscription made at a dynamic position that resolves to a checkpoint, whose read at the subscribe gave no position, and that has started
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted(Duration.ofSeconds(10));
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        presentRead.set(null);

        // When: its history is lost once the server gives a position, and the restart from now has opened its change stream
        historyLost.set(true);
        waitAtMostFor(TEN_SECONDS, () -> cursorsOpened() == 2 || subscriptionModel.isPaused(subscriptionId));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isFalse();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
        assertThat(refused).as("start refusals told").isEmpty();
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
    }

    @Test
    void a_resume_at_a_checkpoint_waits_for_the_read_at_the_subscribe_and_a_run_held_paused_after_its_history_was_lost_then_reads_the_present_for_itself_and_is_not_refused() {
        // Given: a dynamic subscription on a stopped model whose read at the subscribe is held, while the server gives no position to restart from
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        CountDownLatch released = new CountDownLatch(1);
        heldReads.add(released);
        AtomicInteger reads = new AtomicInteger();
        presentRead.set(() -> reads.getAndIncrement() == 0 ? cursorHeldUntil(released, null) : cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        subscriptionModel.stop();
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        FutureTask<Subscription> subscribing = new FutureTask<>(() -> subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)), cloudEvent -> handled.add(cloudEvent.getId())));
        Thread.ofPlatform().start(subscribing);
        Subscription resumedAtTheCheckpoint;
        Object answerWhileHeld;
        int openedWhileHeld;
        int presentReadsWhileHeld;
        boolean subscribeReadingWhileHeld;

        // When: it is resumed at the checkpoint while the read at the subscribe is held
        try {
            waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1);
            assertThat(presentReads).as("reads of the change stream that records the present at the subscribe, held").hasValue(1);
            resumedAtTheCheckpoint = subscriptionModel.resumeSubscription(subscriptionId, StartAt.checkpoint(checkpoint));
            answerWhileHeld = answerOf(resumedAtTheCheckpoint, Duration.ofMillis(500));
            openedWhileHeld = opened.size();
            presentReadsWhileHeld = presentReads.get();
            subscribeReadingWhileHeld = !subscribing.isDone();
        } finally {
            released.countDown();
        }
        Throwable thrownBySubscribe = catchThrowable(() -> subscribing.get(10, TimeUnit.SECONDS));
        Object answerOnceRead = answerOf(resumedAtTheCheckpoint, Duration.ofSeconds(10));

        // Then: the resumed run opened nothing until the read at the subscribe ended, and started once it had
        assertThat(openedWhileHeld).as("change streams opened while the read at the subscribe was held").isZero();
        assertThat(answerWhileHeld).as("answer of the resume handle while the read at the subscribe was held").isEqualTo(false);
        assertThat(presentReadsWhileHeld).as("reads of the present while the read at the subscribe was held").isEqualTo(1);
        assertThat(subscribeReadingWhileHeld).as("subscribe still reading the present when it was resumed").isTrue();
        assertThat(thrownBySubscribe).as("thrown by subscribe").isNull();
        assertThat(answerOnceRead).as("answer of the resume handle once the read at the subscribe ended").isEqualTo(true);

        // When: its history is lost, so the run is held paused after a read of the present that gives no position, and it is resumed
        historyLost.set(true);
        waitAtMostFor(TEN_SECONDS, () -> presentReads.get() == 2 && subscriptionModel.isPaused(subscriptionId));
        boolean heldPausedAfterTheHistoryWasLost = subscriptionModel.isPaused(subscriptionId);
        presentRead.set(null);
        Throwable thrown = catchThrowable(() -> subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10)));
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(heldPausedAfterTheHistoryWasLost).as("held paused after the history was lost").isTrue();
        assertThat(thrown).as("thrown by the resume").isNull();
        assertThat(refused).as("start refusals told").isEmpty();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
    }

    @Test
    void a_dynamic_resume_that_falls_back_to_a_dynamic_position_that_resolves_to_a_checkpoint_opens_at_it_and_is_not_refused_when_the_read_at_the_subscribe_gave_no_position() {
        // Given: a stopped model, a subscription made at a dynamic position that resolves to a checkpoint, whose read at the subscribe gave no position, and an event written since
        MongoOperationTimeCheckpoint checkpoint = new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        subscriptionModel.stop();
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        presentRead.set(null);
        NameDefined e1 = nameDefined("name1");
        mongoEventStore.write("1", 0, serialize(e1));

        // When: it is resumed at a position that resolves to a checkpoint the change stream can't open at
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(7))));
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(TEN_SECONDS, () -> handled.contains(e1.eventId()));

        // Then
        assertThat(thrown).as("thrown by the resume handle").isNull();
        assertThat(refused).as("start refusals told").isEmpty();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(handled).as("events delivered").containsExactly(e1.eventId());
    }

    @Test
    void a_dynamic_resume_that_falls_back_to_a_dynamic_position_that_now_resolves_to_the_present_is_refused_and_skips_no_event_written_since_when_the_read_at_the_subscribe_gave_no_position() {
        // Given: a subscription made at a dynamic position that fails until released and then resolves to the present, whose read at the subscribe gave no position, that is paused before it opened, and an event written since
        BsonDocument recorded = realResumeToken();
        AtomicBoolean released = new AtomicBoolean();
        AtomicInteger evaluations = new AtomicInteger();
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> {
            evaluations.incrementAndGet();
            if (!released.get()) {
                throw new IllegalStateException("not yet");
            }
            return StartAt.now();
        }), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1 && evaluations.get() > 0);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        subscriptionModel.pauseSubscription(subscriptionId);
        released.set(true);
        presentRead.set(() -> cursorReading(null, recorded));
        mongoEventStore.write("1", 0, serialize(nameDefined("written since the subscribe")));

        // When: it is resumed at a position that resolves to a checkpoint the change stream can't open at, once the server gives a position
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(7))));
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(FIVE_SECONDS, () -> refused.contains(subscriptionId));

        // Then: refused, and not opened at a present later than the subscribe, which would skip the event
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(refused).as("start refusals told").containsExactly(subscriptionId);
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(cursorsOpened()).as("cursors of the subscription's change streams opened").isZero();
        assertThat(handled).as("events delivered").isEmpty();
    }

    @Test
    void a_dynamic_position_that_resolves_to_the_present_is_refused_when_it_is_paused_and_resumed_before_it_opened_and_the_read_at_the_subscribe_gave_no_position() {
        // Given: a subscription made at a dynamic position that fails until released and then resolves to the present, whose read at the subscribe gave no position, that is paused before it opened, and an event written since
        BsonDocument recorded = realResumeToken();
        AtomicBoolean released = new AtomicBoolean();
        AtomicInteger evaluations = new AtomicInteger();
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.dynamic(ctx -> {
            evaluations.incrementAndGet();
            if (!released.get()) {
                throw new IllegalStateException("not yet");
            }
            return StartAt.now();
        }), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1 && evaluations.get() > 0);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe").hasValue(1);
        subscriptionModel.pauseSubscription(subscriptionId);
        released.set(true);
        presentRead.set(() -> cursorReading(null, recorded));
        mongoEventStore.write("1", 0, serialize(nameDefined("written since the subscribe")));

        // When: it is resumed, once the server gives a position
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId);
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(FIVE_SECONDS, () -> refused.contains(subscriptionId));

        // Then: refused, and not opened at a present later than the subscribe, which would skip the event
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(refused).as("start refusals told").containsExactly(subscriptionId);
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(cursorsOpened()).as("cursors of the subscription's change streams opened").isZero();
        assertThat(handled).as("events delivered").isEmpty();
    }

    @Test
    void a_subscription_at_now_that_is_paused_while_the_read_at_the_subscribe_runs_is_refused_when_resumed_and_the_read_gave_no_position() {
        // Given: a subscription at now whose read at the subscribe is held, then paused, and the read let go to give no position
        BsonDocument recorded = realResumeToken();
        CountDownLatch released = new CountDownLatch(1);
        heldReads.add(released);
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> held = cursorHeldUntil(released, null);
        AtomicInteger reads = new AtomicInteger();
        presentRead.set(() -> reads.getAndIncrement() == 0 ? held : cursorReading(null, recorded));
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptionModel.addStartRefusalListener(onStartRefusal((id, refusal) -> refused.add(id)));
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> handled.add(cloudEvent.getId()));
        waitAtMostFor(FIVE_SECONDS, () -> presentReads.get() == 1);
        assertThat(presentReads).as("reads of the change stream that records the present at the subscribe, held").hasValue(1);
        subscriptionModel.pauseSubscription(subscriptionId);
        released.countDown();
        waitAtMostFor(FIVE_SECONDS, () -> mockingDetails(held).getInvocations().stream().anyMatch(invocation -> invocation.getMethod().getName().equals("getResumeToken")));
        // The read has answered, and the subscription takes its answer in a few more steps that only end with its task on the executor
        await().atMost(FIVE_SECONDS).until(() -> subscriptionExecutor.getActiveCount() == 0);
        mongoEventStore.write("1", 0, serialize(nameDefined("written since the subscribe")));

        // When: it is resumed, once the server gives a position
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId);
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
        waitAtMostFor(FIVE_SECONDS, () -> refused.contains(subscriptionId));

        // Then: refused, and not opened at a present later than the subscribe, which would skip the event
        assertThat(thrown).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(refused).as("start refusals told").containsExactly(subscriptionId);
        assertThat(presentReads).as("reads of the change stream that records the present").hasValue(1);
        assertThat(cursorsOpened()).as("cursors of the subscription's change streams opened").isZero();
        assertThat(handled).as("events delivered").isEmpty();
    }

    @Test
    void a_resume_at_the_present_that_is_held_paused_tells_the_start_refusal_listeners_it_is_held_and_not_that_it_is_refused() {
        // Given: a subscription that has run, and a server whose change stream gives no position now
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        RecordingStartRefusalListener listener = new RecordingStartRefusalListener();
        subscriptionModel.addStartRefusalListener(listener);
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));

        // When
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        waitAtMostFor(TEN_SECONDS, () -> !listener.heldPaused.isEmpty());

        // Then: the listeners were told it is held paused, with the refusal a handle throws, and not that it is refused
        assertThat(listener.heldPaused).as("subscriptions the listener was told are held paused").containsExactly(subscriptionId);
        assertThat(listener.heldPausedWith).as("refusals the listener was told with").singleElement()
                .satisfies(refusal -> assertThat(refusal).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position"));
        assertThat(listener.refused).as("start refusals told").isEmpty();
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
    }

    @Test
    void a_run_held_paused_after_it_waited_for_a_stuck_call_and_its_handle_answered_true_still_tells_the_start_refusal_listeners_it_is_held() {
        // Given: the call of the action for the first event is stuck, and a listener of start refusals
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        RecordingStartRefusalListener listener = new RecordingStartRefusalListener();
        subscriptionModel.addStartRefusalListener(listener);
        CountDownLatch releaseTheStuckCall = new CountDownLatch(1);
        heldReads.add(releaseTheStuckCall);
        CountDownLatch actionCalled = new CountDownLatch(1);
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
            actionCalled.countDown();
            awaitUninterruptibly(releaseTheStuckCall);
        }).waitUntilStarted(Duration.ofSeconds(10));
        mongoEventStore.write("1", 0, serialize(nameDefined("name1")));
        assertThat(awaitUnlessInterrupted(actionCalled, Duration.ofSeconds(10))).as("action called for the first event").isTrue();

        // When: it is paused, which returns while that call still runs, and resumed as its history is lost as the resumed run opens, while the server gives no position to restart from
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId);
        boolean startedWhileTheCallIsStuck = resumed.waitUntilStarted(Duration.ofSeconds(10));
        waitAtMostFor(TEN_SECONDS, () -> !historyLostWhenOpening.get());
        int readsWhileTheCallIsStuck = presentReads.get();
        List<String> toldWhileTheCallIsStuck = List.copyOf(listener.heldPaused);

        // And: the stuck call returns, so the restart from the present reads no position
        releaseTheStuckCall.countDown();
        waitAtMostFor(TEN_SECONDS, () -> !listener.heldPaused.isEmpty());

        // Then: the handle had answered true, and the listeners were told only once the run was held, and not that it is refused
        assertThat(startedWhileTheCallIsStuck).as("resume handle answered while the call is stuck").isTrue();
        assertThat(catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(1)))).as("thrown by the resume handle once the run is held")
                .isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(readsWhileTheCallIsStuck).as("reads of the change stream that records the present while the call is stuck").isZero();
        assertThat(toldWhileTheCallIsStuck).as("subscriptions the listener was told are held paused while the call is stuck").isEmpty();
        assertThat(listener.heldPaused).as("subscriptions the listener was told are held paused").containsExactly(subscriptionId);
        assertThat(listener.refused).as("start refusals told").isEmpty();
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isFalse();
    }

    @Test
    void a_cancel_of_a_resume_at_now_whose_read_of_the_present_waits_closes_that_read_and_frees_its_thread() {
        // Given: a subscription that has run, and a resume at now whose read blocks until its cursor is closed
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100), Duration.ofSeconds(30));
        BsonDocument resumeToken = realResumeToken();
        presentRead.set(() -> cursorReading(null, resumeToken));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        BlockingRead blocking = new BlockingRead();
        presentRead.set(() -> blocking.cursor);
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        assertThat(awaitUnlessInterrupted(blocking.entered, Duration.ofSeconds(10))).as("read of the present entered").isTrue();

        // When
        subscriptionModel.cancelSubscription(subscriptionId);

        // Then
        assertThat(awaitUnlessInterrupted(blocking.returned, Duration.ofSeconds(2))).as("read of the present returned within two seconds of the cancel").isTrue();
        verify(blocking.cursor, atLeastOnce()).close();
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void a_pause_of_a_resume_at_now_whose_read_of_the_present_waits_closes_that_read_and_frees_its_thread() {
        // Given: a subscription that has run, and a resume at now whose read blocks until its cursor is closed
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100), Duration.ofSeconds(30));
        BsonDocument resumeToken = realResumeToken();
        presentRead.set(() -> cursorReading(null, resumeToken));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        BlockingRead blocking = new BlockingRead();
        presentRead.set(() -> blocking.cursor);
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        assertThat(awaitUnlessInterrupted(blocking.entered, Duration.ofSeconds(10))).as("read of the present entered").isTrue();

        // When
        subscriptionModel.pauseSubscription(subscriptionId);

        // Then
        assertThat(awaitUnlessInterrupted(blocking.returned, Duration.ofSeconds(2))).as("read of the present returned within two seconds of the pause").isTrue();
        verify(blocking.cursor, atLeastOnce()).close();
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
    }

    @Test
    void a_cancel_of_a_subscription_at_now_whose_read_of_the_present_at_the_subscribe_waits_closes_that_read() {
        // Given: a subscription at now whose read at the subscribe blocks until its cursor is closed
        BlockingRead blocking = new BlockingRead();
        presentRead.set(() -> blocking.cursor);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100), Duration.ofSeconds(30));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        assertThat(awaitUnlessInterrupted(blocking.entered, Duration.ofSeconds(10))).as("read of the present at the subscribe entered").isTrue();

        // When
        subscriptionModel.cancelSubscription(subscriptionId);

        // Then
        assertThat(awaitUnlessInterrupted(blocking.returned, Duration.ofSeconds(2))).as("read of the present at the subscribe returned within two seconds of the cancel").isTrue();
        verify(blocking.cursor, atLeastOnce()).close();
        await().atMost(FIVE_SECONDS).until(() -> subscriptionExecutor.getActiveCount() == 0);
    }

    @Test
    void start_true_on_a_stopped_model_throws_the_refusal_of_a_resumed_run_held_paused_even_when_the_run_has_left_the_running_subscriptions_before_the_refusal_is_released() {
        // Given: a subscription that has run, a stopped model, and a server whose change stream gives no position now
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.stop();
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);
        HoldsTheLeaveOfAHeldRun holdsTheLeave = new HoldsTheLeaveOfAHeldRun();
        replaceRunningSubscriptionsOf(subscriptionModel, holdsTheLeave);

        // When: start(true) resumes it, its history is lost as the resumed run opens, and the thread that holds the run paused is held right after the run left the running subscriptions
        CompletableFuture<Void> starting = CompletableFuture.runAsync(() -> subscriptionModel.start(true));
        assertThat(awaitUnlessInterrupted(holdsTheLeave.held, Duration.ofSeconds(10))).as("run held paused left the running subscriptions").isTrue();
        Throwable thrown = catchThrowable(() -> starting.get(5, TimeUnit.SECONDS));
        holdsTheLeave.release.countDown();

        // Then
        assertThat(thrown).as("thrown by start(true) while the thread that holds the run is held").isInstanceOf(ExecutionException.class).hasCauseExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(thrown.getCause()).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position").hasMessageContaining(subscriptionId)
                .hasMessageContaining("It is paused, and resuming it asks MongoDB again.").hasMessageNotContaining("Subscribe it at a checkpoint");
        await().atMost(FIVE_SECONDS).until(() -> subscriptionModel.isPaused(subscriptionId));
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
    }

    @Test
    void start_true_on_a_stopped_model_throws_when_the_read_of_the_present_of_a_resumed_run_gives_no_position() {
        // Given: a subscription that has run, a stopped model, and a server whose change stream gives no position now
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.stop();
        presentRead.set(() -> cursorReading(null, null));
        historyLostWhenOpening.set(true);

        // When
        Throwable thrown = catchThrowable(() -> subscriptionModel.start(true));

        // Then
        assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining(subscriptionId)
                .hasMessageContaining("It is paused, and resuming it asks MongoDB again.").hasMessageNotContaining("Subscribe it at a checkpoint");
        await().atMost(FIVE_SECONDS).until(() -> subscriptionModel.isPaused(subscriptionId));
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").contains(subscriptionId);
    }

    @Test
    void a_start_refusal_listener_that_throws_when_told_a_run_is_held_paused_does_not_keep_the_next_listener_from_being_told() {
        // Given: a subscription that has run, a first listener that throws when told a run is held, and a second that records it
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        subscriptionModel.addStartRefusalListener(new StartRefusalListener() {
            @Override
            public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
            }

            @Override
            public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
                throw new IllegalStateException("listener failed");
            }

            @Override
            public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
            }

            @Override
            public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
            }
        });
        RecordingStartRefusalListener listener = new RecordingStartRefusalListener();
        subscriptionModel.addStartRefusalListener(listener);
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));

        // When
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        waitAtMostFor(TEN_SECONDS, () -> !listener.heldPaused.isEmpty());

        // Then
        assertThat(listener.heldPaused).as("subscriptions the listener after the one that throws was told are held paused").containsExactly(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
    }

    @Test
    void a_hold_reported_before_a_cancel_is_not_held_once_the_same_id_is_held_again_and_the_report_of_the_new_hold_is() {
        // Given: a subscription held paused for want of a position, and the instance the listener got for that hold
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        RecordingStartRefusalListener listener = new RecordingStartRefusalListener();
        subscriptionModel.addStartRefusalListener(listener);
        String subscriptionId = UUID.randomUUID().toString();
        holdPausedForWantOfAPosition(subscriptionId, listener, 1);
        UnsupportedStartAtException first = listener.heldPausedWith.get(0);
        assertThat(subscriptionModel.isHeldPausedFor(subscriptionId, first)).as("held paused for the first report while the hold lasts").isTrue();

        // When: it is cancelled, and the same id subscribed again and held again
        subscriptionModel.cancelSubscription(subscriptionId);
        presentRead.set(null);
        holdPausedForWantOfAPosition(subscriptionId, listener, 2);
        UnsupportedStartAtException second = listener.heldPausedWith.get(1);

        // Then: the first report is stale, and only the second is held
        assertThat(second).as("the second hold reported another instance").isNotSameAs(first);
        assertThat(subscriptionModel.isHeldPausedFor(subscriptionId, first)).as("held paused for the report of the cancelled hold").isFalse();
        assertThat(subscriptionModel.isHeldPausedFor(subscriptionId, second)).as("held paused for the report of the new hold").isTrue();
    }

    @Test
    void a_hold_ends_when_the_held_subscription_is_resumed() {
        // Given: a subscription held paused for want of a position, and the instance the listener got for that hold
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        RecordingStartRefusalListener listener = new RecordingStartRefusalListener();
        subscriptionModel.addStartRefusalListener(listener);
        String subscriptionId = UUID.randomUUID().toString();
        holdPausedForWantOfAPosition(subscriptionId, listener, 1);
        UnsupportedStartAtException reported = listener.heldPausedWith.get(0);
        assertThat(subscriptionModel.isHeldPausedFor(subscriptionId, reported)).as("held paused for the report while the hold lasts").isTrue();

        // When: the present can be read again and the subscription is resumed
        presentRead.set(null);
        assertThat(subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10))).as("resumed run started").isTrue();

        // Then
        assertThat(subscriptionModel.isRunning(subscriptionId)).as("running").isTrue();
        assertThat(subscriptionModel.isHeldPausedFor(subscriptionId, reported)).as("held paused for the report of the hold the resume ended").isFalse();
    }

    @Test
    void a_hold_that_a_resume_ended_is_not_held_again_once_a_pause_holds_the_subscription_paused() {
        // Given: a held subscription that was resumed
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        RecordingStartRefusalListener listener = new RecordingStartRefusalListener();
        subscriptionModel.addStartRefusalListener(listener);
        String subscriptionId = UUID.randomUUID().toString();
        holdPausedForWantOfAPosition(subscriptionId, listener, 1);
        UnsupportedStartAtException reported = listener.heldPausedWith.get(0);
        presentRead.set(null);
        assertThat(subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10))).as("resumed run started").isTrue();

        // When: a pause holds it paused again
        subscriptionModel.pauseSubscription(subscriptionId);

        // Then
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        assertThat(subscriptionModel.isHeldPausedFor(subscriptionId, reported)).as("held paused for the report of the hold the resume ended").isFalse();
        assertThat(listener.heldPausedWith).as("holds reported").containsExactly(reported);
    }

    // Subscribes, pauses and resumes at the present while the server gives no position, until the listener has been told of holds holds in all
    private void holdPausedForWantOfAPosition(String subscriptionId, RecordingStartRefusalListener listener, int holds) {
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        waitAtMostFor(TEN_SECONDS, () -> listener.heldPausedWith.size() == holds);
    }

    @Test
    void a_run_that_a_pause_closed_before_its_first_reply_counted_does_not_clear_the_hold_of_the_run_a_resume_made_in_its_place() throws InterruptedException {
        // Given: a subscription at a position of the past, which counts as started once the first reply of its change
        // stream came since MongoDB cannot say whether it is a mongos, and whose run is held right after that reply
        HoldsTheFirstReply firstReply = new HoldsTheFirstReply();
        holdsTheFirstReply.set(firstReply);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTimeAndCannotSayWhetherItIsAMongos(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.checkpoint(new MongoResumeTokenCheckpoint(realResumeToken())), cloudEvent -> {
        });
        assertThat(firstReply.replied.await(10, TimeUnit.SECONDS)).as("the first reply came").isTrue();

        // And a pause and a resume at the present while the server gives no position, which hold the subscription paused
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        assertThat(catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)))).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("held paused").isTrue();

        // When: the first run goes on after the first reply, and ends
        firstReply.release.countDown();
        assertThat(firstReply.ended.await(10, TimeUnit.SECONDS)).as("the first run ended").isTrue();

        // Then: the handle subscribe returned still throws the hold
        assertThat(catchThrowable(() -> subscribed.waitUntilStarted(Duration.ofSeconds(1)))).as("thrown by the handle subscribe returned").isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
    }

    @Test
    void a_hold_of_a_later_run_makes_the_next_wait_of_a_handle_an_earlier_resume_returned_throw() {
        // Given: a subscription that was resumed, whose resumed run answered that it started, and that was paused again
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        Subscription earlier = subscriptionModel.resumeSubscription(subscriptionId);
        assertThat(earlier.waitUntilStarted(Duration.ofSeconds(10))).as("answer of the earlier resume").isTrue();
        subscriptionModel.pauseSubscription(subscriptionId);

        // When: a later resume is held paused, since the server gives no position
        presentRead.set(() -> cursorReading(null, null));
        Subscription later = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        assertThat(catchThrowable(() -> later.waitUntilStarted(Duration.ofSeconds(10)))).as("thrown by the later resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class);

        // Then
        assertThat(catchThrowable(() -> earlier.waitUntilStarted(Duration.ofSeconds(1)))).as("thrown by the earlier resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageContaining("MongoDB gave neither an operation time nor a change stream position").hasMessageContaining(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
    }

    @Test
    void a_hold_of_a_later_run_makes_the_wait_of_a_handle_a_resume_returned_for_a_run_paused_before_it_started_throw_instead_of_hang() throws InterruptedException {
        // Given: a subscription whose first run is held right after its first reply, and a resume whose run is held there too and then paused
        HoldsTheFirstReply firstRunReply = new HoldsTheFirstReply();
        holdsTheFirstReply.set(firstRunReply);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTimeAndCannotSayWhetherItIsAMongos(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        subscriptionModel.subscribe(subscriptionId, filter(), StartAt.checkpoint(new MongoResumeTokenCheckpoint(realResumeToken())), cloudEvent -> {
        });
        assertThat(firstRunReply.replied.await(10, TimeUnit.SECONDS)).as("the first reply of the first run came").isTrue();
        subscriptionModel.pauseSubscription(subscriptionId);
        HoldsTheFirstReply resumedRunReply = new HoldsTheFirstReply();
        holdsTheFirstReply.set(resumedRunReply);
        Subscription earlier = subscriptionModel.resumeSubscription(subscriptionId);
        assertThat(resumedRunReply.replied.await(10, TimeUnit.SECONDS)).as("the first reply of the resumed run came, before it counted as started").isTrue();
        subscriptionModel.pauseSubscription(subscriptionId);

        try {
            // When: a later resume is held paused, since the server gives no position
            presentRead.set(() -> cursorReading(null, null));
            Subscription later = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
            Throwable thrownByLater = catchThrowable(() -> later.waitUntilStarted(Duration.ofSeconds(10)));
            assertThat(thrownByLater).as("thrown by the later resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class);

            // Then: the untimed wait of the earlier handle throws the same refusal instead of hanging
            Throwable thrownByEarlier = assertTimeoutPreemptively(Duration.ofSeconds(15), () -> catchThrowable(() -> earlier.waitUntilStarted()));
            assertThat(thrownByEarlier).as("thrown by the earlier resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class)
                    .hasMessage(thrownByLater.getMessage());
            assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isTrue();
        } finally {
            firstRunReply.release.countDown();
            resumedRunReply.release.countDown();
        }
    }

    @Test
    void a_later_run_that_starts_makes_every_handle_of_a_held_subscription_answer_started_again() {
        // Given: a subscription held paused by a resume, with the handles subscribe, an earlier resume and the held resume returned
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        subscribed.waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        Subscription earlier = subscriptionModel.resumeSubscription(subscriptionId);
        earlier.waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        Subscription held = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        assertThat(catchThrowable(() -> held.waitUntilStarted(Duration.ofSeconds(10)))).as("thrown by the held resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class);

        // When: a later resume starts the subscription once the server gives a position again
        presentRead.set(null);
        assertThat(subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10))).as("answer of the later resume").isTrue();

        // Then
        assertThat(answerOf(subscribed)).as("answer of the handle subscribe returned").isEqualTo(true);
        assertThat(answerOf(earlier)).as("answer of the handle the earlier resume returned").isEqualTo(true);
        assertThat(answerOf(held)).as("answer of the handle the held resume returned").isEqualTo(true);
    }

    @Test
    void a_cancel_of_a_subscription_held_paused_before_it_started_makes_its_handles_throw_that_it_was_cancelled_and_frees_the_id() throws InterruptedException {
        // Given: a subscription that never started, held paused by a resume
        String subscriptionId = UUID.randomUUID().toString();
        HeldBeforeItStarted held = aSubscriptionHeldPausedBeforeItStarted(subscriptionId);

        // When
        subscriptionModel.cancelSubscription(subscriptionId);

        // Then
        assertIsTheCancelOfAHeldSubscription("thrown by the handle subscribe returned", subscriptionId, catchThrowable(() -> held.subscribed.waitUntilStarted(Duration.ofSeconds(1))));
        assertIsTheCancelOfAHeldSubscription("thrown by the handle the resume returned", subscriptionId, catchThrowable(() -> held.resumed.waitUntilStarted(Duration.ofSeconds(1))));
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        presentRead.set(null);
        assertThat(subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).as("the id is free to subscribe with again").isTrue();
    }

    @Test
    void a_shutdown_of_a_model_with_a_subscription_held_paused_before_it_started_makes_its_handles_throw_that_it_was_cancelled_and_frees_the_id() throws InterruptedException {
        // Given: a subscription that never started, held paused by a resume
        String subscriptionId = UUID.randomUUID().toString();
        HeldBeforeItStarted held = aSubscriptionHeldPausedBeforeItStarted(subscriptionId);

        // When
        subscriptionModel.shutdown();

        // Then: the model no longer knows the id, so it is free
        assertIsTheCancelOfAHeldSubscription("thrown by the handle subscribe returned", subscriptionId, catchThrowable(() -> held.subscribed.waitUntilStarted(Duration.ofSeconds(1))));
        assertIsTheCancelOfAHeldSubscription("thrown by the handle the resume returned", subscriptionId, catchThrowable(() -> held.resumed.waitUntilStarted(Duration.ofSeconds(1))));
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        assertThat(subscriptionModel.isPaused(subscriptionId)).as("paused").isFalse();
    }

    @Test
    void a_cancel_of_a_subscription_that_started_and_is_held_paused_by_a_resume_makes_its_handles_answer_started_and_frees_the_id() {
        // Given: a subscription that started, with a handle from the subscribe and one from a resume held paused
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        subscribed.waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        Subscription held = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        assertThat(catchThrowable(() -> held.waitUntilStarted(Duration.ofSeconds(10)))).as("thrown by the held resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class);

        // When
        subscriptionModel.cancelSubscription(subscriptionId);

        // Then
        assertThat(answerOf(subscribed)).as("answer of the handle subscribe returned").isEqualTo(true);
        assertThat(answerOf(held)).as("answer of the handle the held resume returned").isEqualTo(true);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        presentRead.set(null);
        assertThat(subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).as("the id is free to subscribe with again").isTrue();
    }

    @Test
    void a_cancel_before_a_held_resume_run_is_answered_makes_its_handle_answer_that_it_was_cancelled_before_it_started() throws Exception {
        // Given: a subscription that started and is paused
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        subscribed.waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);

        // When: the resume is held and cancelled while its reader waits for the monitor of the model, before it records
        // the hold and answers the run
        FutureTask<Subscription> resumeHeldAndCancel = new FutureTask<>(() -> {
            synchronized (subscriptionModel) {
                presentRead.set(() -> cursorReading(null, null));
                Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
                awaitAThreadWaitingForTheMonitorOf(subscriptionModel);
                subscriptionModel.cancelSubscription(subscriptionId);
                return resumed;
            }
        });
        new Thread(resumeHeldAndCancel, "resume-held-and-cancel").start();
        Subscription held = resumeHeldAndCancel.get(15, TimeUnit.SECONDS);

        // Then
        assertIsTheCancelBeforeItStarted("answer of the handle the held resume returned", subscriptionId, releasedAnswerOf(held));
        assertThat(answerOf(subscribed)).as("answer of the handle subscribe returned").isEqualTo(true);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        presentRead.set(null);
        assertThat(subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).as("the id is free to subscribe with again").isTrue();
    }

    @Test
    void a_cancel_after_a_held_resume_handle_threw_the_hold_makes_the_handle_answer_started() throws Exception {
        // Given: a subscription that started and is paused
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        subscribed.waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        Object firstStart = firstStartOf(subscriptionId);

        // When: the resume is held and cancelled once its handle threw the hold, which the reader records and answers
        // the run for in one step
        AtomicReference<FutureTask<Throwable>> thrownByTheHandle = new AtomicReference<>();
        FutureTask<Subscription> resumeHeldAndCancel = new FutureTask<>(() -> {
            presentRead.set(() -> cursorReading(null, null));
            Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
            awaitTheHoldOf(firstStart);
            thrownByTheHandle.set(new FutureTask<>(() -> catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(30)))));
            thrownByTheHandle.get().run();
            subscriptionModel.cancelSubscription(subscriptionId);
            return resumed;
        });
        new Thread(resumeHeldAndCancel, "resume-held-and-cancel").start();
        Subscription held = resumeHeldAndCancel.get(15, TimeUnit.SECONDS);

        // Then
        assertThat(thrownByTheHandle.get().get()).as("thrown by the held resume handle before the cancel").isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(releasedAnswerOf(held)).as("answer of the handle the held resume returned").isEqualTo(true);
        assertThat(answerOf(subscribed)).as("answer of the handle subscribe returned").isEqualTo(true);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
        presentRead.set(null);
        assertThat(subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).as("the id is free to subscribe with again").isTrue();
    }

    @Test
    void a_cancel_after_a_held_resume_handle_was_polled_while_its_hold_was_published_makes_the_handle_answer_started() throws Exception {
        // Given: a subscription that started and is paused
        subscriptionModel = modelOver(databaseThatSendsNoOperationTime(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        subscribed.waitUntilStarted(Duration.ofSeconds(10));
        subscriptionModel.pauseSubscription(subscriptionId);
        Object firstStart = firstStartOf(subscriptionId);

        // When: the resume is held while its reader waits for the monitor of firstStart, its handle is polled without
        // waiting once the hold is published, and the subscription is cancelled. A hold published while the monitor is
        // held is a hold the reader has not answered yet, otherwise the handle is polled once the reader left the monitor
        AtomicReference<Throwable> polled = new AtomicReference<>();
        FutureTask<Subscription> resumeHeldPollAndCancel = new FutureTask<>(() -> {
            Subscription resumed;
            synchronized (firstStart) {
                presentRead.set(() -> cursorReading(null, null));
                resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
                awaitAThreadWaitingForTheMonitorOf(firstStart);
                if (readField(firstStart, "hold") != null) {
                    polled.set(catchThrowable(() -> resumed.waitUntilStarted(Duration.ZERO)));
                    subscriptionModel.cancelSubscription(subscriptionId);
                    return resumed;
                }
            }
            awaitTheHoldOf(firstStart);
            synchronized (firstStart) {
                polled.set(catchThrowable(() -> resumed.waitUntilStarted(Duration.ZERO)));
            }
            subscriptionModel.cancelSubscription(subscriptionId);
            return resumed;
        });
        new Thread(resumeHeldPollAndCancel, "resume-held-poll-and-cancel").start();
        Subscription held = resumeHeldPollAndCancel.get(15, TimeUnit.SECONDS);

        // Then
        assertThat(polled.get()).as("thrown by the poll of the held resume handle before the cancel").isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(releasedAnswerOf(held)).as("answer of the handle the held resume returned").isEqualTo(true);
        assertThat(answerOf(subscribed)).as("answer of the handle subscribe returned").isEqualTo(true);
        assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
    }

    @Test
    void a_cancel_before_a_held_run_is_answered_makes_the_handle_of_an_earlier_resume_whose_run_never_started_answer_that_it_was_cancelled_before_it_started() throws Exception {
        // Given: a subscription that started and is paused, and a resume whose run is held after its first reply and then paused
        subscriptionModel = modelOver(databaseThatSendsNoOperationTimeAndCannotSayWhetherItIsAMongos(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
        });
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("started before the pause").isTrue();
        subscriptionModel.pauseSubscription(subscriptionId);
        HoldsTheFirstReply earlierRunReply = new HoldsTheFirstReply();
        holdsTheFirstReply.set(earlierRunReply);
        Subscription earlier = subscriptionModel.resumeSubscription(subscriptionId);
        assertThat(earlierRunReply.replied.await(10, TimeUnit.SECONDS)).as("the first reply of the earlier resumed run came, before it counted as started").isTrue();
        subscriptionModel.pauseSubscription(subscriptionId);

        try {
            // When: a later resume is held and cancelled while its reader waits for the monitor of the model, before it
            // records the hold and answers the runs
            AtomicReference<Subscription> laterResume = new AtomicReference<>();
            FutureTask<Object> resumeHeldAndCancel = new FutureTask<>(() -> {
                synchronized (subscriptionModel) {
                    presentRead.set(() -> cursorReading(null, null));
                    laterResume.set(subscriptionModel.resumeSubscription(subscriptionId, StartAt.now()));
                    awaitAThreadWaitingForTheMonitorOf(subscriptionModel);
                    subscriptionModel.cancelSubscription(subscriptionId);
                    return releasedAnswerOf(earlier);
                }
            });
            new Thread(resumeHeldAndCancel, "resume-held-and-cancel").start();
            Object earlierAnswerBeforeTheHeldRunWasAnswered = resumeHeldAndCancel.get(15, TimeUnit.SECONDS);

            // Then
            assertIsTheCancelBeforeItStarted("answer of the earlier resume handle, before the held run is answered", subscriptionId, earlierAnswerBeforeTheHeldRunWasAnswered);
            assertIsTheCancelBeforeItStarted("answer of the handle the held resume returned", subscriptionId, releasedAnswerOf(laterResume.get()));
            assertThat(answerOf(subscribed)).as("answer of the handle subscribe returned").isEqualTo(true);
            assertThat(subscriptionModel.subscriptionIds()).as("known subscriptions").doesNotContain(subscriptionId);
            presentRead.set(null);
            assertThat(subscriptionModel.subscribe(subscriptionId, filter(), StartAt.now(), cloudEvent -> {
            }).waitUntilStarted(Duration.ofSeconds(10))).as("the id is free to subscribe with again").isTrue();
        } finally {
            earlierRunReply.release.countDown();
        }
    }

    // Holding this monitor keeps the resumed run's reader from recording the hold and answering the run
    private Object firstStartOf(String subscriptionId) throws ReflectiveOperationException {
        Object subscriptions = readField(subscriptionModel, "subscriptions");
        Object held = ((Map<?, ?>) readField(subscriptions, "held")).get(subscriptionId);
        Method runAccessor = held.getClass().getDeclaredMethod("run");
        runAccessor.setAccessible(true);
        return readField(runAccessor.invoke(held), "firstStart");
    }

    // The reader records the hold and answers the run under the monitor of firstStart
    private static void awaitTheHoldOf(Object firstStart) {
        await("the hold is recorded").atMost(TEN_SECONDS).until(() -> readField(firstStart, "hold") != null);
    }

    // Called with the monitor of owner held, so the thread found waits for the caller to leave it
    private static void awaitAThreadWaitingForTheMonitorOf(Object owner) {
        int monitor = System.identityHashCode(owner);
        long caller = Thread.currentThread().threadId();
        await("a thread waits for the monitor the caller holds").atMost(TEN_SECONDS).until(() ->
                Arrays.stream(ManagementFactory.getThreadMXBean().dumpAllThreads(false, false)).anyMatch(thread ->
                        thread.getThreadState() == Thread.State.BLOCKED && thread.getLockOwnerId() == caller
                                && thread.getLockInfo() != null && thread.getLockInfo().getIdentityHashCode() == monitor));
    }

    private static Object readField(Object owner, String name) throws ReflectiveOperationException {
        Field field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    private record HeldBeforeItStarted(Subscription subscribed, Subscription resumed) {
    }

    // A subscription at a position of the past, which counts as started only once the first reply of its change stream
    // came, paused before that reply and then resumed at the present while the server gives no position. Its first run
    // is let go once the hold is in place, so no run is left that could report that the subscription started
    private HeldBeforeItStarted aSubscriptionHeldPausedBeforeItStarted(String subscriptionId) throws InterruptedException {
        HoldsTheFirstReply firstReply = new HoldsTheFirstReply();
        holdsTheFirstReply.set(firstReply);
        subscriptionModel = modelOver(databaseThatSendsNoOperationTimeAndCannotSayWhetherItIsAMongos(), collectionThatAnswersThePresentRead(), RetryStrategy.fixed(100));
        Subscription subscribed = subscriptionModel.subscribe(subscriptionId, filter(), StartAt.checkpoint(new MongoResumeTokenCheckpoint(realResumeToken())), cloudEvent -> {
        });
        assertThat(firstReply.replied.await(10, TimeUnit.SECONDS)).as("the first reply came").isTrue();
        subscriptionModel.pauseSubscription(subscriptionId);
        presentRead.set(() -> cursorReading(null, null));
        Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now());
        assertThat(catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)))).as("thrown by the resume handle").isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
        firstReply.release.countDown();
        assertThat(firstReply.ended.await(10, TimeUnit.SECONDS)).as("the first run ended").isTrue();
        return new HeldBeforeItStarted(subscribed, resumed);
    }

    private static void assertIsTheCancelOfAHeldSubscription(String description, String subscriptionId, Throwable thrown) {
        assertThat(thrown).as(description).isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageStartingWith("Subscription \"" + subscriptionId + "\" was cancelled while it was held paused, before it started.")
                .cause().isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageStartingWith("Subscription \"" + subscriptionId + "\" was cancelled while it was held paused, before it started.")
                .cause().isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("MongoDB gave neither an operation time nor a change stream position");
    }

    // What a wait of the handle gives, the answer or what it throws, so that an assertion on it reports either
    private static Object answerOf(Subscription subscription) {
        return answerOf(subscription, Duration.ofSeconds(1));
    }

    private static Object answerOf(Subscription subscription, Duration wait) {
        try {
            return subscription.waitUntilStarted(wait);
        } catch (RuntimeException e) {
            return e;
        }
    }

    // The answer of a wait the handle is released from within a second, since a timed wait reads an answer also when it times out
    private static Object releasedAnswerOf(Subscription subscription) throws Exception {
        FutureTask<Object> answer = new FutureTask<>(() -> answerOf(subscription, Duration.ofSeconds(30)));
        Thread waiter = new Thread(answer, "released-answer");
        waiter.setDaemon(true);
        waiter.start();
        try {
            return answer.get(1, TimeUnit.SECONDS);
        } catch (TimeoutException notReleased) {
            throw new AssertionError("The handle was not released within a second", notReleased);
        }
    }

    private static void assertIsTheCancelBeforeItStarted(String description, String subscriptionId, Object answer) {
        assertThat(answer).as(description).isInstanceOfSatisfying(IllegalStateException.class, thrown ->
                assertThat(thrown).as(description).hasMessage("Subscription \"" + subscriptionId + "\" was cancelled before it started."));
    }

    // A read of the present whose cursor blocks in tryNext() until it is closed, for far longer than any wait of the test
    private final class BlockingRead {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch returned = new CountDownLatch(1);
        private final CountDownLatch closed = new CountDownLatch(1);
        final MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = blockingUntilClosed();

        @SuppressWarnings("unchecked")
        private MongoChangeStreamCursor<ChangeStreamDocument<Document>> blockingUntilClosed() {
            heldReads.add(closed);
            MongoChangeStreamCursor<ChangeStreamDocument<Document>> mock = mock(MongoChangeStreamCursor.class);
            doAnswer(invocation -> {
                entered.countDown();
                closed.await(20, TimeUnit.SECONDS);
                returned.countDown();
                return null;
            }).when(mock).tryNext();
            doAnswer(invocation -> {
                closed.countDown();
                return null;
            }).when(mock).close();
            return mock;
        }
    }

    // Holds the thread that reads the first change stream opened after this holder was installed, right after the read
    // returned, so a test can act before that thread reports that the subscription started. Counts down ended when that
    // thread closes its cursor the second time, which it does last when it stops, after a pause closed it first
    private static final class HoldsTheFirstReply {
        final CountDownLatch replied = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch ended = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean(true);
        private final AtomicInteger closes = new AtomicInteger();
        private volatile Object heldCursor;

        void holdAfterTheRead(Object cursor) {
            if (first.getAndSet(false)) {
                heldCursor = cursor;
                replied.countDown();
                awaitUnlessInterrupted(release, Duration.ofSeconds(20));
            }
        }

        void closed(Object cursor) {
            if (cursor == heldCursor && closes.incrementAndGet() == 2) {
                ended.countDown();
            }
        }
    }

    // The thread that moves a run from running to held paused is held right after it did
    private static final class HoldsTheLeaveOfAHeldRun extends ConcurrentHashMap<String, Object> {
        final CountDownLatch held = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean(true);

        @Override
        public boolean replace(String key, Object oldValue, Object newValue) {
            boolean replaced = super.replace(key, oldValue, newValue);
            if (replaced && first.getAndSet(false)) {
                held.countDown();
                awaitUnlessInterrupted(release, Duration.ofSeconds(10));
            }
            return replaced;
        }
    }

    // The map of the held subscriptions can't be reached from a public method, so it is replaced through the private fields
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void replaceRunningSubscriptionsOf(NativeMongoSubscriptionModel model, ConcurrentHashMap replacement) {
        try {
            Field subscriptionsField = NativeMongoSubscriptionModel.class.getDeclaredField("subscriptions");
            subscriptionsField.setAccessible(true);
            Object subscriptions = subscriptionsField.get(model);
            Field runningField = subscriptions.getClass().getDeclaredField("held");
            runningField.setAccessible(true);
            replacement.putAll((Map) runningField.get(subscriptions));
            runningField.set(subscriptions, replacement);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static final class RecordingStartRefusalListener implements StartRefusalListener {
        private final List<String> refused = new CopyOnWriteArrayList<>();
        private final List<String> heldPaused = new CopyOnWriteArrayList<>();
        private final List<UnsupportedStartAtException> heldPausedWith = new CopyOnWriteArrayList<>();

        @Override
        public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
            refused.add(subscriptionId);
        }

        @Override
        public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
            heldPausedWith.add(refusal);
            heldPaused.add(subscriptionId);
        }

        @Override
        public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
        }

        @Override
        public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
        }
    }

    private static boolean awaitUnlessInterrupted(CountDownLatch latch, Duration timeout) {
        try {
            return latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private List<String> errorsLoggedAbout(String subscriptionId) {
        synchronized (logged) {
            return logged.list.stream().filter(event -> event.getLevel() == Level.ERROR).map(ILoggingEvent::getFormattedMessage).filter(message -> message.contains(subscriptionId)).toList();
        }
    }

    private static RetryStrategy mappingErrors(AtomicInteger mapped) {
        return RetryStrategy.fixed(100).mapError(error -> {
            mapped.incrementAndGet();
            return new RuntimeException("wrapped", error);
        });
    }

    private long cursorsOpened() {
        return opened.stream().filter(iterable -> mockingDetails(iterable).getInvocations().stream().anyMatch(invocation -> invocation.getMethod().getName().equals("cursor"))).count();
    }

    private NativeMongoSubscriptionModel modelOver(MongoDatabase databaseToAsk, MongoCollection<Document> collectionToWatch, RetryStrategy retryStrategy) {
        return modelOver(databaseToAsk, collectionToWatch, retryStrategy, Duration.ofSeconds(1));
    }

    private NativeMongoSubscriptionModel modelOver(MongoDatabase databaseToAsk, RetryStrategy retryStrategy, Duration maxAwaitTime) {
        return modelOver(databaseToAsk, eventCollection, retryStrategy, maxAwaitTime);
    }

    private NativeMongoSubscriptionModel modelOver(MongoDatabase databaseToAsk, MongoCollection<Document> collectionToWatch, RetryStrategy retryStrategy, Duration maxAwaitTime) {
        return new NativeMongoSubscriptionModel(databaseToAsk, collectionToWatch, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(retryStrategy).restartSubscriptionsOnChangeStreamHistoryLost(true).maxAwaitTime(maxAwaitTime));
    }

    private static AgnosticSubscriptionFilter filter() {
        return AgnosticSubscriptionFilter.filter(type(NameDefined.class.getName()));
    }

    /**
     * Wraps {@code database} so that the reply to the operation time question has no {@code operationTime}, as a server
     * that doesn't send one answers. Every other command gets its real reply.
     */
    private MongoDatabase databaseThatSendsNoOperationTime() {
        return databaseThatSendsNoOperationTime(false);
    }

    /**
     * As {@link #databaseThatSendsNoOperationTime()}, and the question whether MongoDB is a mongos fails, so a run at a
     * position of the past counts as started only once the first reply of its change stream came.
     */
    private MongoDatabase databaseThatSendsNoOperationTimeAndCannotSayWhetherItIsAMongos() {
        return databaseThatSendsNoOperationTime(true);
    }

    private MongoDatabase databaseThatSendsNoOperationTime(boolean cannotSayWhetherItIsAMongos) {
        MongoDatabase wrapped = spy(database);
        doAnswer(invocation -> {
            if (MongoCommons.CURRENT_OPERATION_TIME_COMMAND.equals(invocation.getArgument(0))) {
                repliesWithoutOperationTime.incrementAndGet();
                return new Document("ok", 1.0);
            }
            if (cannotSayWhetherItIsAMongos && MongoCommons.SERVER_CLOCK_COMMAND.equals(invocation.getArgument(0))) {
                throw new MongoTimeoutException("MongoDB cannot be reached");
            }
            return invocation.callRealMethod();
        }).when(wrapped).runCommand(any(Bson.class));
        return wrapped;
    }

    /**
     * Wraps the event collection so that the change stream with an empty pipeline, which is the read that records the
     * present, is answered by {@link #presentRead} when it holds an answer and by the real collection otherwise. A
     * change stream with a pipeline is the real one, as a spy kept in {@link #opened}, which also loses its history
     * once {@link #historyLost} is set, or when it opens once {@link #historyLostWhenOpening} is set.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatAnswersThePresentRead() {
        MongoCollection<Document> wrapped = spy(eventCollection);
        doAnswer(invocation -> {
            List<Bson> pipeline = invocation.getArgument(0);
            if (pipeline.isEmpty()) {
                Supplier<MongoChangeStreamCursor<ChangeStreamDocument<Document>>> answer = presentRead.get();
                return answer == null ? invocation.callRealMethod() : iterableReading(readCounted(answer));
            }
            ChangeStreamIterable<Document> recorded = spy((ChangeStreamIterable<Document>) invocation.callRealMethod());
            doAnswer(cursorInvocation -> {
                Runnable beforeOpening = beforeNextCursor.getAndSet(null);
                if (beforeOpening != null) {
                    beforeOpening.run();
                }
                if (historyLostWhenOpening.compareAndSet(true, false)) {
                    throw historyLostError();
                }
                return losingItsHistoryWhenAsked((MongoChangeStreamCursor<ChangeStreamDocument<Document>>) cursorInvocation.callRealMethod());
            }).when(recorded).cursor();
            opened.add(recorded);
            return recorded;
        }).when(wrapped).watch(anyList(), eq(Document.class));
        return wrapped;
    }

    private MongoChangeStreamCursor<ChangeStreamDocument<Document>> readCounted(Supplier<MongoChangeStreamCursor<ChangeStreamDocument<Document>>> answer) {
        presentReads.incrementAndGet();
        return answer.get();
    }

    @SuppressWarnings("unchecked")
    private static ChangeStreamIterable<Document> iterableReading(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor) {
        ChangeStreamIterable<Document> iterable = mock(ChangeStreamIterable.class, RETURNS_SELF);
        doReturn(cursor).when(iterable).cursor();
        return iterable;
    }

    @SuppressWarnings("unchecked")
    private static MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursorReading(ChangeStreamDocument<Document> document, BsonDocument resumeToken) {
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = mock(MongoChangeStreamCursor.class);
        doReturn(document).when(cursor).tryNext();
        doReturn(resumeToken).when(cursor).getResumeToken();
        return cursor;
    }

    @SuppressWarnings("unchecked")
    private static MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursorHeldUntil(CountDownLatch released, BsonDocument resumeToken) {
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = mock(MongoChangeStreamCursor.class);
        doAnswer(invocation -> {
            released.await(20, TimeUnit.SECONDS);
            return null;
        }).when(cursor).tryNext();
        doReturn(resumeToken).when(cursor).getResumeToken();
        return cursor;
    }

    @SuppressWarnings("unchecked")
    private MongoChangeStreamCursor<ChangeStreamDocument<Document>> losingItsHistoryWhenAsked(MongoChangeStreamCursor<ChangeStreamDocument<Document>> real) {
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = mock(MongoChangeStreamCursor.class, delegatesTo(real));
        // Read once at open, so a run already reading cannot claim a holder installed later
        HoldsTheFirstReply holding = holdsTheFirstReply.get();
        doAnswer(invocation -> {
            if (historyLost.compareAndSet(true, false)) {
                throw historyLostError();
            }
            ChangeStreamDocument<Document> read = real.tryNext();
            if (holding != null) {
                holding.holdAfterTheRead(invocation.getMock());
            }
            return read;
        }).when(cursor).tryNext();
        doAnswer(invocation -> {
            real.close();
            if (holding != null) {
                holding.closed(invocation.getMock());
            }
            return null;
        }).when(cursor).close();
        return cursor;
    }

    private static MongoCommandException historyLostError() {
        List<BsonElement> elements = List.of(new BsonElement("code", new BsonInt32(MongoCommons.CHANGE_STREAM_HISTORY_LOST_ERROR_CODE)), new BsonElement("codeName", new BsonString("ChangeStreamHistoryLost")));
        return new MongoCommandException(new BsonDocument(elements), new ServerAddress());
    }

    /**
     * A resume token the server sends with an empty batch, before anything was written.
     */
    private BsonDocument realResumeToken() {
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = eventCollection.watch().cursor()) {
            assertThat(cursor.tryNext()).isNull();
            return requireNonNull(cursor.getResumeToken());
        }
    }

    /**
     * The arguments of the calls of {@code method} on a spy of {@link #opened}.
     */
    private static List<Object> callsTo(String method, ChangeStreamIterable<Document> iterable) {
        return mockingDetails(iterable).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals(method))
                .map((Invocation invocation) -> invocation.getArguments()[0])
                .toList();
    }

    private static void waitAtMostFor(Duration timeout, Callable<Boolean> condition) {
        try {
            await().dontCatchUncaughtExceptions().atMost(timeout).until(condition);
        } catch (ConditionTimeoutException ignored) {
            // The assertions that follow fail with what the model did instead, and an exception that ends a thread of the model is not this wait's to throw
        }
    }

    private static NameDefined nameDefined(String name) {
        return new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", name);
    }

    private List<CloudEvent> serialize(DomainEvent e) {
        return List.of(CloudEventBuilder.v1()
                .withId(e.eventId())
                .withSource(URI.create("http://name"))
                .withType(e.getClass().getName())
                .withTime(toLocalDateTime(e.timestamp()).atOffset(UTC))
                .withSubject(e.name())
                .withDataContentType("application/json")
                .withData(unchecked(objectMapper::writeValueAsBytes).apply(e))
                .build());
    }

    private static StartRefusalListener onStartRefusal(BiConsumer<String, UnsupportedStartAtException> onRefusal) {
        return new StartRefusalListener() {
            @Override
            public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
                onRefusal.accept(subscriptionId, refusal);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
                throw new AssertionError("A MongoDB model never holds a subscription paused, but was asked to for " + subscriptionId, refusal);
            }

            @Override
            public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
                throw new AssertionError("A MongoDB model never reports a stored position moved earlier, but was asked to for " + subscriptionId, refusal);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
            }
        };
    }
}
