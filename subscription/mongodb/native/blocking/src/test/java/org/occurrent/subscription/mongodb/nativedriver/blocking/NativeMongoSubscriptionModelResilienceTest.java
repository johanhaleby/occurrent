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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.client.*;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.bson.*;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartPositionLostException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.internal.ExecutorShutdown;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static java.time.ZoneOffset.UTC;
import static java.time.temporal.ChronoUnit.MILLIS;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.awaitility.Durations.FIVE_SECONDS;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.occurrent.functional.CheckedFunction.unchecked;
import static org.occurrent.retry.RetryStrategy.exponentialBackoff;
import static org.occurrent.time.TimeConversion.toLocalDateTime;

/**
 * Tests that {@link NativeMongoSubscriptionModel} survives the same class of MongoDB operational failures
 * (leader elections/failovers, transient network errors, change stream history lost) that
 * {@code SpringMongoSubscriptionModel} has been hardened against in production, and that it recovers gap-free.
 */
@Testcontainers
@Timeout(20)
public class NativeMongoSubscriptionModelResilienceTest {

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion()
                    .withReuse(true)
                    .withReplicaSet();

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoEventStore mongoEventStore;
    private ObjectMapper objectMapper;
    private MongoClient mongoClient;
    private ExecutorService subscriptionExecutor;
    private MongoDatabase database;
    private MongoCollection<Document> realEventCollection;
    private NativeMongoSubscriptionModel subscriptionModel;
    private final List<FirstReplyHeld> heldReplies = new CopyOnWriteArrayList<>();

    @BeforeEach
    void createEventStore() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".resilience");
        this.mongoClient = MongoClients.create(connectionString);
        TimeRepresentation timeRepresentation = TimeRepresentation.RFC_3339_STRING;
        EventStoreConfig config = new EventStoreConfig(timeRepresentation);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        realEventCollection = database.getCollection(requireNonNull(connectionString.getCollection()));
        mongoEventStore = new MongoEventStore(mongoClient, connectionString.getDatabase(), connectionString.getCollection(), config);
        subscriptionExecutor = Executors.newCachedThreadPool();
        objectMapper = new ObjectMapper();
    }

    @AfterEach
    void shutdown() {
        // Nothing interrupts a held reply, so the model's shutdown would otherwise wait for it
        heldReplies.forEach(FirstReplyHeld::release);
        if (subscriptionModel != null) {
            subscriptionModel.shutdown();
        }
        ExecutorShutdown.shutdownSafely(subscriptionExecutor, 10, TimeUnit.SECONDS);
        mongoClient.close();
    }

    /**
     * Wraps {@code realEventCollection} so that the very first {@code watch(...)} call throws {@code exception},
     * simulating a change-stream disruption (a failover, a transient network error, history lost, ...), while every
     * subsequent call behaves exactly like the real collection. Mirrors how {@code SpringMongoSubscriptionModelTest}
     * injects the same class of failure.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatFailsOnce(RuntimeException exception) {
        MongoCollection<Document> throwingCollection = mock(MongoCollection.class);
        when(throwingCollection.watch(anyList(), eq(Document.class)))
                .thenThrow(exception)
                .thenAnswer(invocation -> realEventCollection.watch((List<? extends Bson>) invocation.getArgument(0), Document.class));
        return throwingCollection;
    }

    /**
     * Wraps {@code realEventCollection} so that {@code watch(...)} succeeds (registering the subscription normally),
     * but the cursor throws {@code exception} as soon as it is iterated, simulating a change-stream disruption that
     * happens mid-subscription rather than at cursor-open time.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatFailsDuringIteration(RuntimeException exception) {
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> throwingCursor = mock(MongoChangeStreamCursor.class);
        doThrow(exception).when(throwingCursor).tryNext();
        ChangeStreamIterable<Document> throwingIterable = iterableOf(throwingCursor);
        MongoCollection<Document> throwingCollection = mock(MongoCollection.class);
        when(throwingCollection.watch(anyList(), eq(Document.class))).thenReturn(throwingIterable);
        return throwingCollection;
    }

    // Returns itself from the calls that set where the change stream opens, as the driver's iterable does, so the
    // model reaches the cursor rather than failing on a null iterable first
    @SuppressWarnings("unchecked")
    private static ChangeStreamIterable<Document> iterableOf(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor) {
        ChangeStreamIterable<Document> iterable = mock(ChangeStreamIterable.class, RETURNS_SELF);
        when(iterable.cursor()).thenReturn(cursor);
        return iterable;
    }

    /**
     * Wraps {@code realEventCollection} so that the first change stream fails with a failover-like error as soon as
     * it is iterated, while every later {@code watch(...)} call behaves like the real collection and is counted in
     * {@code reopened}. {@code failed} counts down when the model closes the first one's cursor, which it does after it
     * has decided to restart and before the backoff starts. A test that acts right after that, with a backoff much
     * longer than the time it takes to act, acts during the backoff.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatFailsDuringIterationOnce(CountDownLatch failed, AtomicInteger reopened) {
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> throwingCursor = mock(MongoChangeStreamCursor.class);
        doThrow(failoverLikeException()).when(throwingCursor).tryNext();
        doAnswer(invocation -> {
            failed.countDown();
            return null;
        }).when(throwingCursor).close();
        ChangeStreamIterable<Document> throwingIterable = iterableOf(throwingCursor);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.watch(anyList(), eq(Document.class)))
                .thenReturn(throwingIterable)
                .thenAnswer(invocation -> {
                    reopened.incrementAndGet();
                    return realEventCollection.watch((List<? extends Bson>) invocation.getArgument(0), Document.class);
                });
        return collection;
    }

    /**
     * Wraps {@code realEventCollection} so that every {@code watch(...)} call throws what {@code failure} supplies
     * while {@code failing} is set, counting each one in {@code refused}, and behaves like the real collection
     * otherwise.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatFailsWhile(AtomicBoolean failing, AtomicInteger refused, Supplier<RuntimeException> failure) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.watch(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            if (failing.get()) {
                refused.incrementAndGet();
                throw failure.get();
            }
            return realEventCollection.watch((List<? extends Bson>) invocation.getArgument(0), Document.class);
        });
        return collection;
    }

    /**
     * Wraps {@code realEventCollection} so that a change stream asked to open before the operation time in
     * {@code oldestKept} fails with lost history, the way MongoDB answers once its oplog no longer reaches back that
     * far. Every other change stream behaves like the real collection's.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionWhoseHistoryStartsAt(AtomicReference<BsonTimestamp> oldestKept) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.watch(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            ChangeStreamIterable<Document> iterable = spy(realEventCollection.watch((List<? extends Bson>) invocation.getArgument(0), Document.class));
            doAnswer(startAt -> {
                BsonTimestamp operationTime = startAt.getArgument(0);
                BsonTimestamp oldest = oldestKept.get();
                if (oldest != null && operationTime.compareTo(oldest) < 0) {
                    throw changeStreamHistoryLostException();
                }
                return startAt.callRealMethod();
            }).when(iterable).startAtOperationTime(any(BsonTimestamp.class));
            return iterable;
        });
        return collection;
    }

    /**
     * Wraps {@code database} so that {@code runCommand(..)} fails with a {@code MongoTimeoutException}, counted in
     * {@code refused}, while {@code unreachable} is set, and behaves like the real database otherwise, counting each
     * reply in {@code answered}.
     */
    private MongoDatabase databaseThatCannotBeReachedWhile(AtomicBoolean unreachable, AtomicInteger refused, AtomicInteger answered) {
        MongoDatabase unreachableDatabase = spy(database);
        doAnswer(invocation -> {
            if (unreachable.get()) {
                refused.incrementAndGet();
                throw new MongoTimeoutException("MongoDB cannot be reached");
            }
            Object reply = invocation.callRealMethod();
            answered.incrementAndGet();
            return reply;
        }).when(unreachableDatabase).runCommand(any(Bson.class));
        return unreachableDatabase;
    }

    /**
     * Waits until {@code condition} holds or {@code timeout} passes, whichever comes first. The assertions that follow
     * say whether the model did what was waited for.
     */
    private static void waitAtMostFor(Duration timeout, Callable<Boolean> condition) {
        try {
            await().atMost(timeout).until(condition);
        } catch (ConditionTimeoutException ignored) {
            // The assertions that follow fail with what the model did instead
        }
    }

    private FirstReplyHeld firstReplyHeld() {
        FirstReplyHeld held = new FirstReplyHeld();
        heldReplies.add(held);
        return held;
    }

    /**
     * Holds back MongoDB's reply to the first {@code runCommand(..)} on the database {@link #wrap(MongoDatabase)}
     * returns until {@link #release()}, so a test can act between MongoDB answering and the model getting the answer.
     * An interrupt ends the wait with a {@code MongoInterruptedException}, like the driver's own waits. Every later
     * call gets its reply straight away.
     */
    private static final class FirstReplyHeld {
        private final AtomicBoolean first = new AtomicBoolean(true);
        private final CountDownLatch answered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicInteger waiting = new AtomicInteger();

        MongoDatabase wrap(MongoDatabase database) {
            MongoDatabase held = spy(database);
            doAnswer(invocation -> {
                Object reply = invocation.callRealMethod();
                if (first.getAndSet(false)) {
                    waiting.incrementAndGet();
                    answered.countDown();
                    try {
                        released.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new MongoInterruptedException("Interrupted while the reply was held back", e);
                    } finally {
                        waiting.decrementAndGet();
                    }
                }
                return reply;
            }).when(held).runCommand(any(Bson.class));
            return held;
        }

        void awaitAnswered() {
            await().atMost(FIVE_SECONDS).until(() -> answered.getCount() == 0);
        }

        void release() {
            released.countDown();
        }

        int waiting() {
            return waiting.get();
        }
    }

    private static MongoCommandException changeStreamHistoryLostException() {
        return new MongoCommandException(changeStreamHistoryLostResponse(), new ServerAddress());
    }

    private static BsonDocument changeStreamHistoryLostResponse() {
        List<BsonElement> elements = new ArrayList<>();
        elements.add(new BsonElement("code", new BsonInt32(286)));
        elements.add(new BsonElement("codeName", new BsonString("ChangeStreamHistoryLost")));
        return new BsonDocument(elements);
    }

    /**
     * Wraps a cursor whose change stream fails with lost history as soon as it is iterated. The model reads the
     * error code only after it has checked that the subscription wasn't closed, so {@code checkingErrorCode} counts
     * down once the model has decided the failure is its own, and the error code isn't returned until the model
     * closes the cursor.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatLosesHistoryUntilItsCursorIsClosed(CountDownLatch checkingErrorCode) {
        CountDownLatch closed = new CountDownLatch(1);
        MongoCommandException historyLost = new MongoCommandException(changeStreamHistoryLostResponse(), new ServerAddress()) {
            @Override
            public int getErrorCode() {
                checkingErrorCode.countDown();
                try {
                    closed.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return super.getErrorCode();
            }
        };
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = mock(MongoChangeStreamCursor.class);
        doThrow(historyLost).when(cursor).tryNext();
        doAnswer(invocation -> {
            closed.countDown();
            return null;
        }).when(cursor).close();
        ChangeStreamIterable<Document> iterable = iterableOf(cursor);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.watch(anyList(), eq(Document.class))).thenReturn(iterable);
        return collection;
    }

    /**
     * Wraps a collection whose first change stream fails with lost history as soon as it is iterated, and whose error
     * code isn't returned until {@code released}. {@code checkingErrorCode} counts down when the model reads it, and
     * {@code firstStreamEnded} when the model closes that stream a second time, which it does last when it has handled
     * the failure. A later change stream reads nothing.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionWhoseFirstStreamLosesItsHistoryOnceReleased(CountDownLatch checkingErrorCode, CountDownLatch released, CountDownLatch firstStreamEnded) {
        MongoCommandException historyLost = new MongoCommandException(changeStreamHistoryLostResponse(), new ServerAddress()) {
            @Override
            public int getErrorCode() {
                checkingErrorCode.countDown();
                try {
                    released.await(10, SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return super.getErrorCode();
            }
        };
        AtomicInteger closes = new AtomicInteger();
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> firstCursor = mock(MongoChangeStreamCursor.class);
        doThrow(historyLost).when(firstCursor).tryNext();
        doAnswer(invocation -> {
            if (closes.incrementAndGet() == 2) {
                firstStreamEnded.countDown();
            }
            return null;
        }).when(firstCursor).close();
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> laterCursor = mock(MongoChangeStreamCursor.class);
        doAnswer(invocation -> {
            // An empty batch, after the wait the server would have made
            Thread.sleep(50);
            return null;
        }).when(laterCursor).tryNext();
        ChangeStreamIterable<Document> firstIterable = iterableOf(firstCursor);
        ChangeStreamIterable<Document> laterIterable = iterableOf(laterCursor);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.watch(anyList(), eq(Document.class))).thenReturn(firstIterable).thenReturn(laterIterable);
        return collection;
    }

    /**
     * Wraps {@code realEventCollection} so that the first change stream hands {@code batch} to the model one document
     * at a time and ignores being closed, as the driver's own cursor does for the documents it has already fetched.
     * Every later {@code watch(...)} call behaves like the real collection.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatHasFetched(List<ChangeStreamDocument<Document>> batch) {
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = mock(MongoChangeStreamCursor.class);
        java.util.Iterator<ChangeStreamDocument<Document>> fetched = batch.iterator();
        doAnswer(invocation -> {
            if (fetched.hasNext()) {
                return fetched.next();
            }
            // An empty batch, after the wait the server would have made
            Thread.sleep(50);
            return null;
        }).when(cursor).tryNext();
        ChangeStreamIterable<Document> iterable = iterableOf(cursor);
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.watch(anyList(), eq(Document.class)))
                .thenReturn(iterable)
                .thenAnswer(invocation -> realEventCollection.watch((List<? extends Bson>) invocation.getArgument(0), Document.class));
        return collection;
    }

    /**
     * Wraps {@code realEventCollection} so that every change stream it opens is the real one, whose reads fail with
     * {@code exception} while {@code losing} is set, the way MongoDB answers a {@code getMore} once the history is gone.
     */
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionThatLosesItsHistoryWhenReadWhile(AtomicBoolean losing, RuntimeException exception) {
        MongoCollection<Document> collection = mock(MongoCollection.class);
        when(collection.watch(anyList(), eq(Document.class))).thenAnswer(watch -> {
            ChangeStreamIterable<Document> iterable = spy(realEventCollection.watch((List<? extends Bson>) watch.getArgument(0), Document.class));
            doAnswer(open -> {
                MongoChangeStreamCursor<ChangeStreamDocument<Document>> real = (MongoChangeStreamCursor<ChangeStreamDocument<Document>>) open.callRealMethod();
                MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = mock(MongoChangeStreamCursor.class, delegatesTo(real));
                doAnswer(read -> {
                    if (losing.get()) {
                        throw exception;
                    }
                    return real.tryNext();
                }).when(cursor).tryNext();
                return cursor;
            }).when(iterable).cursor();
            return iterable;
        });
        return collection;
    }

    // What a handle of a subscription whose history was lost throws, a copy of the refusal the model made with the MongoDB error beneath it
    private static void assertRefusedBecauseTheHistoryWasLost(Throwable thrown, String subscriptionId) {
        assertThat(thrown).isExactlyInstanceOf(StartPositionLostException.class)
                .hasMessageStartingWith("There was not enough oplog to resume subscription \"" + subscriptionId + "\"")
                .hasMessageContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .rootCause().isInstanceOfSatisfying(MongoCommandException.class, e -> assertThat(e.getErrorCode()).isEqualTo(MongoCommons.CHANGE_STREAM_HISTORY_LOST_ERROR_CODE));
    }

    private static StartRefusalReportingSubscriptions.StartRefusalListener onStartRefusal(BiConsumer<String, UnsupportedStartAtException> onRefusal) {
        return new StartRefusalReportingSubscriptions.StartRefusalListener() {
            @Override
            public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
                onRefusal.accept(subscriptionId, refusal);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
                throw new AssertionError("A MongoDB model never holds a subscription paused for a lost history, but was asked to for " + subscriptionId, refusal);
            }

            @Override
            public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
                throw new AssertionError("A MongoDB model never reports a stored position moved earlier, but was asked to for " + subscriptionId, refusal);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
                throw new AssertionError("A lost history is refused, not held paused, but was held for " + subscriptionId, refusal);
            }
        };
    }

    // Real change-stream documents for events written to the real collection, with real resume tokens
    private List<ChangeStreamDocument<Document>> changeStreamDocumentsFor(List<CloudEvent> events) {
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = realEventCollection.watch(Document.class).cursor()) {
            mongoEventStore.write("fetched", 0, events);
            List<ChangeStreamDocument<Document>> documents = new ArrayList<>();
            await().atMost(FIVE_SECONDS).until(() -> {
                ChangeStreamDocument<Document> document = cursor.tryNext();
                if (document != null) {
                    documents.add(document);
                }
                return documents.size() == events.size();
            });
            return documents;
        }
    }

    /**
     * Simulates the class of error a driver surfaces during a replica-set primary election/failover: the change
     * stream cursor becomes unusable and a socket-level read fails until a new primary is elected.
     */
    private static MongoSocketReadException failoverLikeException() {
        return new MongoSocketReadException("expected: simulated primary election/failover", new ServerAddress(), new java.io.IOException("Connection reset by peer"));
    }

    @Nested
    @DisplayName("ChangeStreamHistoryLost")
    class ChangeStreamHistoryLostTest {

        private final MongoOperationTimeCheckpoint start = new MongoOperationTimeCheckpoint(new BsonTimestamp(1, 1));
        private final CountDownLatch errorCodeReleased = new CountDownLatch(1);
        private final CountDownLatch firstStreamEnded = new CountDownLatch(1);
        private final CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();

        @Test
        void a_subscription_made_while_the_model_is_stopped_whose_history_is_lost_before_start_gets_the_history_lost_handling() {
            // Given a subscription made while the model is stopped
            AtomicReference<BsonTimestamp> oldestKept = new AtomicReference<>();
            FirstReplyHeld operationTimeAtSubscribe = firstReplyHeld();
            operationTimeAtSubscribe.release();
            subscriptionModel = new NativeMongoSubscriptionModel(operationTimeAtSubscribe.wrap(database), collectionWhoseHistoryStartsAt(oldestKept), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            subscriptionModel.stop();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, __ -> {
            });
            operationTimeAtSubscribe.awaitAnswered();
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1")));

            // When the oplog no longer holds anything written before start()
            oldestKept.set(requireNonNull(MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND))));
            Throwable thrownByStart = catchThrowable(subscriptionModel::start);

            // Then
            assertRefusedBecauseTheHistoryWasLost(thrownByStart, subscriptionId);
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId));
        }

        @Test
        void restarts_subscription_from_now_when_configured_to_do_so() {
            // Given
            MongoCollection<Document> throwingCollection = collectionThatFailsOnce(changeStreamHistoryLostException());
            subscriptionModel = new NativeMongoSubscriptionModel(database, throwingCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(true).retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));

            LocalDateTime now = LocalDateTime.now();
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe(UUID.randomUUID().toString(), state::add).waitUntilStarted(Duration.ofSeconds(10));

            // When
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name1")));

            // Then
            await().atMost(10, SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).hasSize(1));
        }

        @Test
        void removes_the_subscription_entry_when_history_is_lost_mid_subscription_and_not_configured_to_restart() {
            // Given: unlike collectionThatFailsOnce, the failure happens once the cursor is already registered in
            // the held subscriptions, proving the entry isn't leaked once the subscription gives up.
            MongoCollection<Document> throwingCollection = collectionThatFailsDuringIteration(changeStreamHistoryLostException());
            subscriptionModel = new NativeMongoSubscriptionModel(database, throwingCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            String subscriptionId = UUID.randomUUID().toString();

            // When
            Subscription subscription = subscriptionModel.subscribe(subscriptionId, __ -> {});
            awaitGivenUp(subscriptionId);
            Throwable waitOfFirst = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(2)));

            // Then
            assertRefusedBecauseTheHistoryWasLost(waitOfFirst, subscriptionId);
            // The strongest proof the entry isn't leaked: the id is free to reuse. If it were still in either map,
            // this would throw IllegalArgumentException("Subscription ... is already defined.").
            AtomicReference<Subscription> resubscribed = new AtomicReference<>();
            assertThatCode(() -> resubscribed.set(subscriptionModel.subscribe(subscriptionId, __ -> {}))).doesNotThrowAnyException();
            awaitGivenUp(subscriptionId);
            assertRefusedBecauseTheHistoryWasLost(catchThrowable(() -> resubscribed.get().waitUntilStarted(Duration.ofSeconds(2))), subscriptionId);
        }

        // The refusal is recorded before the id is freed, so a wait of the handle after this throws it
        private void awaitGivenUp(String subscriptionId) {
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(subscriptionModel.isRunning(subscriptionId)).isFalse();
                assertThat(subscriptionModel.isPaused(subscriptionId)).isFalse();
            });
        }

        @Test
        void does_not_restart_subscription_when_not_configured_to_do_so() {
            // Given
            MongoCollection<Document> throwingCollection = collectionThatFailsOnce(changeStreamHistoryLostException());
            subscriptionModel = new NativeMongoSubscriptionModel(database, throwingCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));

            LocalDateTime now = LocalDateTime.now();
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            Subscription subscription = subscriptionModel.subscribe(subscriptionId, state::add);

            // When
            Throwable timedWait = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(2)));
            Throwable untimedWait = catchThrowable(() -> assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                subscription.waitUntilStarted();
            }));
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name1")));

            // Then
            assertRefusedBecauseTheHistoryWasLost(timedWait, subscriptionId);
            assertRefusedBecauseTheHistoryWasLost(untimedWait, subscriptionId);
            await().atMost(Duration.ofSeconds(1)).during(Duration.ofMillis(500)).untilAsserted(() -> assertThat(state).isEmpty());
            assertThat(subscriptionModel.isRunning(subscriptionId)).isFalse();
            assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
            assertThat(subscriptionModel.subscribe(subscriptionId, __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10))).as("the id is free to subscribe with again").isTrue();
        }

        @Test
        void a_history_loss_after_the_subscription_started_makes_the_next_wait_of_its_handle_throw_frees_the_id_and_tells_the_start_refusal_listeners() {
            // Given a subscription whose change stream opened and answered that it started
            AtomicBoolean losing = new AtomicBoolean();
            MongoCommandException historyLost = changeStreamHistoryLostException();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatLosesItsHistoryWhenReadWhile(losing, historyLost), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            CopyOnWriteArrayList<String> refusedIds = new CopyOnWriteArrayList<>();
            CopyOnWriteArrayList<UnsupportedStartAtException> refusals = new CopyOnWriteArrayList<>();
            subscriptionModel.addStartRefusalListener(onStartRefusal((refusedId, refusal) -> {
                // What the listener is told is what the subscription is made again with, so a loss that kept coming would
                // refuse the second subscription too
                losing.set(false);
                refusedIds.add(refusedId);
                refusals.add(refusal);
            }));
            String subscriptionId = UUID.randomUUID().toString();
            Subscription subscription = subscriptionModel.subscribe(subscriptionId, __ -> {
            });
            boolean started = subscription.waitUntilStarted(Duration.ofSeconds(10));

            // When its history is lost on a later read
            losing.set(true);
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(refusals).hasSize(1));

            // Then
            assertThat(started).as("answer while the change stream was open").isTrue();
            Throwable timedWait = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(1)));
            Throwable untimedWait = catchThrowable(() -> assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                subscription.waitUntilStarted();
            }));
            assertRefusedBecauseTheHistoryWasLost(timedWait, subscriptionId);
            assertRefusedBecauseTheHistoryWasLost(untimedWait, subscriptionId);
            assertThat(refusedIds).containsExactly(subscriptionId);
            assertThat(refusals.getFirst()).hasMessageStartingWith("There was not enough oplog to resume subscription \"" + subscriptionId + "\"").rootCause().isSameAs(historyLost);
            assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
            assertThat(subscriptionModel.subscribe(subscriptionId, __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10))).as("the id is free to subscribe with again").isTrue();
        }

        @Test
        void a_history_loss_after_a_resumed_run_started_makes_the_next_wait_of_the_handle_the_resume_returned_throw() {
            // Given a subscription that was paused and resumed, and whose resumed run answered that it started
            AtomicBoolean losing = new AtomicBoolean();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatLosesItsHistoryWhenReadWhile(losing, changeStreamHistoryLostException()), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.pauseSubscription(subscriptionId);
            Subscription resumed = subscriptionModel.resumeSubscription(subscriptionId);
            boolean started = resumed.waitUntilStarted(Duration.ofSeconds(10));

            // When its history is lost on a later read
            losing.set(true);
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId));

            // Then
            assertThat(started).as("answer while the resumed change stream was open").isTrue();
            assertRefusedBecauseTheHistoryWasLost(catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(1))), subscriptionId);
            assertRefusedBecauseTheHistoryWasLost(catchThrowable(() -> assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                resumed.waitUntilStarted();
            })), subscriptionId);
        }

        @Test
        void a_history_loss_after_a_later_resumed_run_started_makes_the_next_wait_of_a_handle_an_earlier_resume_returned_throw() {
            // Given a subscription that was paused and resumed twice, whose earlier resume handle answered that it started, and whose later resumed run answered that it started
            AtomicBoolean losing = new AtomicBoolean();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatLosesItsHistoryWhenReadWhile(losing, changeStreamHistoryLostException()), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.pauseSubscription(subscriptionId);
            Subscription earlier = subscriptionModel.resumeSubscription(subscriptionId);
            boolean earlierStarted = earlier.waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.pauseSubscription(subscriptionId);
            boolean laterStarted = subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));

            // When its history is lost on a later read
            losing.set(true);
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId));

            // Then
            assertThat(earlierStarted).as("answer of the earlier resume while its change stream was open").isTrue();
            assertThat(laterStarted).as("answer of the later resume while its change stream was open").isTrue();
            assertRefusedBecauseTheHistoryWasLost(catchThrowable(() -> earlier.waitUntilStarted(Duration.ofSeconds(1))), subscriptionId);
            assertRefusedBecauseTheHistoryWasLost(catchThrowable(() -> assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                earlier.waitUntilStarted();
            })), subscriptionId);
        }

        @Test
        void a_pause_does_not_wait_for_a_subscription_whose_history_was_lost_just_before_it() throws InterruptedException {
            // Given a subscription the model is about to forget because its history was lost
            CountDownLatch checkingErrorCode = new CountDownLatch(1);
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatLosesHistoryUntilItsCursorIsClosed(checkingErrorCode), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, __ -> {
            });
            assertThat(checkingErrorCode.await(10, SECONDS)).isTrue();

            // When
            long pauseStarted = System.nanoTime();
            subscriptionModel.pauseSubscription(subscriptionId);
            Duration pausing = Duration.ofNanos(System.nanoTime() - pauseStarted);

            // Then
            assertThat(pausing).isLessThan(Duration.ofMillis(500));
            assertThat(subscriptionModel.isPaused(subscriptionId)).isTrue();
        }

        @Test
        void a_history_loss_reported_by_a_run_that_was_cancelled_meanwhile_does_not_reach_the_listeners_of_the_subscription_made_in_its_place() throws InterruptedException {
            // Given a subscription whose change stream lost its history, and a model that has not asked the listeners yet
            String subscriptionId = subscribedWhoseHistoryLossIsHeldAtTheErrorCode();

            // When the subscription is cancelled and made again
            subscriptionModel.cancelSubscription(subscriptionId);
            subscriptionModel.subscribe(subscriptionId, StartAt.checkpoint(start), __ -> {
            });
            errorCodeReleased.countDown();
            assertThat(firstStreamEnded.await(10, SECONDS)).as("the first change stream ended").isTrue();

            // Then
            assertThat(asked).as("positions the listener was asked about").isEmpty();
            assertThat(subscriptionModel.isRunning(subscriptionId)).as("the subscription made in its place runs").isTrue();
        }

        @Test
        void a_history_loss_reported_by_the_run_that_is_current_reaches_the_listeners() throws InterruptedException {
            // Given a subscription whose change stream lost its history, and a model that has not asked the listeners yet
            String subscriptionId = subscribedWhoseHistoryLossIsHeldAtTheErrorCode();

            // When nothing happens to the subscription meanwhile
            errorCodeReleased.countDown();

            // Then
            await().atMost(10, SECONDS).untilAsserted(() -> assertThat(asked).containsExactly(subscriptionId + "@" + start.asString()));
        }

        // The model reads the error code before it asks the listeners, and is held there until errorCodeReleased
        private String subscribedWhoseHistoryLossIsHeldAtTheErrorCode() throws InterruptedException {
            CountDownLatch checkingErrorCode = new CountDownLatch(1);
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionWhoseFirstStreamLosesItsHistoryOnceReleased(checkingErrorCode, errorCodeReleased, firstStreamEnded),
                    TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.addHistoryLossListener(new HistoryLossReportingSubscriptions.HistoryLossListener() {
                @Override
                public HistoryLossHandling handleHistoryLoss(String listenedSubscriptionId, Checkpoint lostFrom) {
                    asked.add(listenedSubscriptionId + "@" + lostFrom.asString());
                    return HistoryLossHandling.leaveToSubscriptionModel();
                }

                @Override
                public void restartingAfterHistoryLoss(String listenedSubscriptionId, Checkpoint restartedFrom, BooleanSupplier stillCurrent) {
                }
            });
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, StartAt.checkpoint(start), __ -> {
            });
            assertThat(checkingErrorCode.await(10, SECONDS)).as("the model reads the error code").isTrue();
            return subscriptionId;
        }

        @Test
        void start_throws_the_refusal_when_a_subscription_it_resumes_loses_its_history_before_start_waits_for_it() {
            // Given a dispatcher that runs a subscription on the thread that starts it, so the model has forgotten the
            // subscription whose history was lost by the time the resume inside start() returns
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsOnce(changeStreamHistoryLostException()), TimeRepresentation.RFC_3339_STRING, new CallerRunsExecutorService(),
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.stop();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, __ -> {
            });

            // When
            Throwable thrown = catchThrowable(subscriptionModel::start);

            // Then
            assertRefusedBecauseTheHistoryWasLost(thrown, subscriptionId);
            assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
        }
    }

    // Runs each task on the calling thread
    private static class CallerRunsExecutorService extends AbstractExecutorService {
        private volatile boolean shutdown;

        @Override
        public void execute(Runnable command) {
            command.run();
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown = true;
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return shutdown;
        }
    }

    @Nested
    @DisplayName("Pause while delivering")
    class PauseWhileDeliveringTest {

        @Test
        void events_the_change_stream_fetched_before_a_pause_are_delivered_after_the_resume_rather_than_the_pause() throws InterruptedException {
            // Given three events fetched in one batch, and a handler still busy with the first one when the pause comes
            List<CloudEvent> events = new ArrayList<>();
            for (String eventId : List.of("e1", "e2", "e3")) {
                events.addAll(serialize(new NameDefined(eventId, LocalDateTime.now(), "name", eventId)));
            }
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatHasFetched(changeStreamDocumentsFor(events)), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            CountDownLatch handlingFirst = new CountDownLatch(1);
            CountDownLatch finishFirst = new CountDownLatch(1);
            AtomicBoolean pauseReturned = new AtomicBoolean();
            AtomicBoolean resumed = new AtomicBoolean();
            CopyOnWriteArrayList<String> deliveredAfterPause = new CopyOnWriteArrayList<>();
            CopyOnWriteArrayList<String> deliveredAfterResume = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, cloudEvent -> {
                if (resumed.get()) {
                    deliveredAfterResume.add(cloudEvent.getId());
                } else if (pauseReturned.get()) {
                    deliveredAfterPause.add(cloudEvent.getId());
                } else if (handlingFirst.getCount() == 1) {
                    handlingFirst.countDown();
                    try {
                        finishFirst.await(10, SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            assertThat(handlingFirst.await(10, SECONDS)).isTrue();

            // When
            subscriptionModel.pauseSubscription(subscriptionId);
            pauseReturned.set(true);
            finishFirst.countDown();

            // Then
            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(deliveredAfterPause).isEmpty());
            resumed.set(true);
            subscriptionModel.resumeSubscription(subscriptionId);
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(deliveredAfterResume).containsExactly("e2", "e3"));
        }
    }

    @Nested
    @DisplayName("Failover / transient errors")
    class FailoverTest {

        @Test
        void restarts_and_resumes_gap_free_after_a_failover_like_error() {
            // Given
            MongoCollection<Document> throwingCollection = collectionThatFailsOnce(failoverLikeException());
            subscriptionModel = new NativeMongoSubscriptionModel(database, throwingCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));

            LocalDateTime now = LocalDateTime.now();
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe(UUID.randomUUID().toString(), state::add).waitUntilStarted(Duration.ofSeconds(10));

            // When
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name1")));

            // Then
            await().atMost(10, SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).hasSize(1));
        }

        @Test
        void restarts_when_the_driver_says_the_cursor_is_no_longer_open_and_the_model_did_not_close_it() {
            // Given
            MongoCollection<Document> throwingCollection = collectionThatFailsOnce(new IllegalStateException("Cursor com.mongodb.client.internal.MongoChangeStreamCursorImpl@3ab4fcd8 is not longer open"));
            subscriptionModel = new NativeMongoSubscriptionModel(database, throwingCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe(UUID.randomUUID().toString(), state::add).waitUntilStarted(Duration.ofSeconds(10));

            // When
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1")));

            // Then
            await().atMost(10, SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).as("delivered after the change stream was opened again").hasSize(1));
        }
    }

    @Nested
    @DisplayName("Pause/resume")
    class PauseResumeTest {

        @Test
        void resume_continues_from_last_delivered_position_instead_of_replaying_from_the_original_start_at() {
            // Given
            LocalDateTime now = LocalDateTime.now();
            subscriptionModel = new NativeMongoSubscriptionModel(database, realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            // StartAt.now() is the scenario the Spring "supplier" fix targets: reusing a stale position on resume
            // must not replay (or skip) events relative to where the subscription actually left off.
            subscriptionModel.subscribe(subscriptionId, StartAt.now(), state::add).waitUntilStarted(Duration.ofSeconds(10));

            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name1")));
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).hasSize(1));

            // When
            subscriptionModel.pauseSubscription(subscriptionId);
            mongoEventStore.write("1", 1, serialize(new NameWasChanged(UUID.randomUUID().toString(), now.plusSeconds(1), "name", "name2")));
            subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));

            // Then: the event written while paused is delivered exactly once after resume, and the first event is
            // not redelivered.
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).hasSize(2));
            assertThat(state).extracting(CloudEvent::getType).containsExactly(NameDefined.class.getName(), NameWasChanged.class.getName());
        }

        @Test
        void resuming_at_a_given_position_reopens_the_change_stream_there() {
            // Given
            LocalDateTime now = LocalDateTime.now();
            subscriptionModel = new NativeMongoSubscriptionModel(database, realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, StartAt.now(), state::add).waitUntilStarted(Duration.ofSeconds(10));

            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name1")));
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).hasSize(1));
            // Captured so the model can be asked to reopen from here, a position earlier than the one it will have
            // tracked itself by the time it is paused below.
            Checkpoint afterFirstEvent = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(state.get(0));

            mongoEventStore.write("2", 0, serialize(new NameWasChanged(UUID.randomUUID().toString(), now.plusSeconds(1), "name", "name2")));
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).hasSize(2));

            // When
            subscriptionModel.pauseSubscription(subscriptionId);
            mongoEventStore.write("3", 0, serialize(new NameWasChanged(UUID.randomUUID().toString(), now.plusSeconds(2), "name", "name3")));
            subscriptionModel.resumeSubscription(subscriptionId, StartAt.checkpoint(afterFirstEvent)).waitUntilStarted(Duration.ofSeconds(10));

            // Then: the second and third events both arrive again, because the change stream reopened at the
            // explicit position rather than at the position the subscription itself had tracked (which was already
            // past the second event and would have delivered only the third).
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(state).hasSize(4));
            assertThat(state).extracting(CloudEvent::getType)
                    .containsExactly(NameDefined.class.getName(), NameWasChanged.class.getName(), NameWasChanged.class.getName(), NameWasChanged.class.getName());
        }

        @Test
        void a_resume_at_a_given_position_keeps_that_position_when_mongodb_answers_the_request_for_its_operation_time_afterwards() {
            // Given a subscription resumed at a given position while its request for MongoDB's operation time has been
            // answered, but not yet returned
            FirstReplyHeld operationTimeAtSubscribe = firstReplyHeld();
            subscriptionModel = new NativeMongoSubscriptionModel(operationTimeAtSubscribe.wrap(database), realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, handled::add);
            operationTimeAtSubscribe.awaitAnswered();
            NameDefined writtenBeforeResumeAt = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenBeforeResumeAt));
            BsonTimestamp resumeAt = MongoCommons.operationTimeAfter(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND));
            subscriptionModel.pauseSubscription(subscriptionId);
            assertThat(subscriptionModel.resumeSubscription(subscriptionId, StartAt.checkpoint(new MongoOperationTimeCheckpoint(resumeAt))).waitUntilStarted(Duration.ofSeconds(5))).isTrue();

            // When the answer returns, and the subscription is then paused and resumed without a position
            operationTimeAtSubscribe.release();
            await().atMost(FIVE_SECONDS).until(() -> operationTimeAtSubscribe.waiting() == 0);
            await().pollDelay(Duration.ofMillis(500)).atMost(FIVE_SECONDS).until(() -> true);
            subscriptionModel.pauseSubscription(subscriptionId);
            boolean resumed = subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(5));
            NameDefined writtenAfterResume = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name2");
            mongoEventStore.write("2", 0, serialize(writtenAfterResume));

            // Then
            assertThat(resumed).isTrue();
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenAfterResume.eventId()));
        }
    }

    /**
     * Tests ADR 116, "A refused write throws, and it must never be retried": a delivery action throwing
     * {@link CheckpointWriteConditionNotFulfilledException} must not be retried on either retry loop, the
     * subscription it belongs to must stay known and pausable rather than forgotten, and no other subscription on
     * the same model is affected.
     */
    @Nested
    @DisplayName("Checkpoint write refusal (ADR 116)")
    class CheckpointWriteRefusalTest {

        private CheckpointWriteConditionNotFulfilledException refusal(String subscriptionId) {
            return new CheckpointWriteConditionNotFulfilledException(subscriptionId, OptionalLong.of(5), CheckpointWriteCondition.notOlderThan(3));
        }

        /**
         * ADR 116 has the refusal reach "an executor's uncaught handler" once it is logged, on the outer restart
         * loop's dispatcher thread. Awaitility catches uncaught exceptions from every thread by default and
         * rethrows them into the polling {@code await()} call, which would otherwise turn this test's own
         * provoked, expected escape into a spurious failure. A thread factory that recognizes exactly this
         * exception keeps the assertion on the model's behaviour instead of on Awaitility's global safety net.
         */
        private ExecutorService dispatcherTolerantOfTheExpectedRefusalEscape() {
            return Executors.newCachedThreadPool(runnable -> {
                Thread thread = new Thread(runnable);
                thread.setUncaughtExceptionHandler((t, throwable) -> {
                    if (!(throwable instanceof CheckpointWriteConditionNotFulfilledException)) {
                        throw new AssertionError("Unexpected uncaught exception on subscription dispatcher thread " + t, throwable);
                    }
                });
                return thread;
            });
        }

        @Test
        void delivery_action_throwing_the_refusal_is_invoked_exactly_once() {
            // Given
            subscriptionModel = new NativeMongoSubscriptionModel(database, realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcherTolerantOfTheExpectedRefusalEscape(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            String subscriptionId = UUID.randomUUID().toString();
            LocalDateTime now = LocalDateTime.now();
            // A seed event the action must deliver successfully, so the model's tracked change-stream position is a
            // concrete resume token before the target event arrives. Without it, a broken exclusion's restart would
            // resolve "start from now" at restart time and never rediscover the already-past target event, letting
            // this test pass by accident instead of by proving the exclusion holds.
            NameDefined seedEvent = new NameDefined(UUID.randomUUID().toString(), now, "seed", "seed");
            NameDefined targetEvent = new NameDefined(UUID.randomUUID().toString(), now.plusSeconds(1), "target", "target");
            AtomicInteger targetInvocations = new AtomicInteger();
            CopyOnWriteArrayList<CloudEvent> delivered = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe(subscriptionId, event -> {
                if (event.getId().equals(targetEvent.eventId())) {
                    targetInvocations.incrementAndGet();
                    throw refusal(subscriptionId);
                }
                delivered.add(event);
            }).waitUntilStarted(Duration.ofSeconds(10));

            // When
            mongoEventStore.write("1", 0, serialize(seedEvent));
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(delivered).hasSize(1));
            mongoEventStore.write("2", 0, serialize(targetEvent));

            // Then: exactly one invocation, and it stays that way well past what a retry backoff, or an unbounded
            // restart loop reopening the change stream from the same concrete position, would allow.
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(targetInvocations.get()).isEqualTo(1));
            // during(), not pollDelay()+atMost(): the latter only needs one truthy poll and returns as soon as it
            // sees one, so a redelivery landing between polls would go unnoticed. during() re-checks continuously
            // and fails the moment the count moves off 1, which is what "stays that way" actually means.
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(3)).untilAsserted(() -> assertThat(targetInvocations.get()).isEqualTo(1));
        }

        @Test
        void subscription_stays_known_and_pausable_and_a_resume_redelivers_the_refused_event() {
            // Given
            subscriptionModel = new NativeMongoSubscriptionModel(database, realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcherTolerantOfTheExpectedRefusalEscape(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            String subscriptionId = UUID.randomUUID().toString();
            LocalDateTime now = LocalDateTime.now();
            // A seed event the action must deliver successfully, so the model's tracked change-stream position
            // is a concrete resume token before the target event arrives. Without it, the position would still be
            // the unresolved "start from now" it was subscribed with, since a refusal aborts the action before that
            // position is advanced, and a resume would then start from "now" at resume time, after the target event
            // rather than before it.
            NameDefined seedEvent = new NameDefined(UUID.randomUUID().toString(), now, "seed", "seed");
            NameDefined targetEvent = new NameDefined(UUID.randomUUID().toString(), now.plusSeconds(1), "target", "target");
            AtomicInteger targetInvocations = new AtomicInteger();
            CopyOnWriteArrayList<CloudEvent> delivered = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe(subscriptionId, event -> {
                if (event.getId().equals(targetEvent.eventId()) && targetInvocations.getAndIncrement() == 0) {
                    throw refusal(subscriptionId);
                }
                delivered.add(event);
            }).waitUntilStarted(Duration.ofSeconds(10));

            // When
            mongoEventStore.write("1", 0, serialize(seedEvent));
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(delivered).hasSize(1));
            mongoEventStore.write("2", 0, serialize(targetEvent));
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(targetInvocations.get()).isEqualTo(1));

            // Then: the subscription is still known (pause succeeds rather than throwing UnknownSubscriptionException
            // or SubscriptionNotRunningException), and a resume redelivers the event the refusal aborted.
            subscriptionModel.pauseSubscription(subscriptionId);
            assertThat(subscriptionModel.isPaused(subscriptionId)).isTrue();
            subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(10));

            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId).contains(targetEvent.eventId()));
            assertThat(targetInvocations.get()).isEqualTo(2);
        }

        @Test
        void a_refused_write_on_one_subscription_does_not_stop_delivery_on_another() {
            // Given
            subscriptionModel = new NativeMongoSubscriptionModel(database, realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcherTolerantOfTheExpectedRefusalEscape(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(exponentialBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS), 2)));
            String refusedSubscriptionId = UUID.randomUUID().toString();
            String healthySubscriptionId = UUID.randomUUID().toString();
            AtomicInteger refusedInvocations = new AtomicInteger();
            CopyOnWriteArrayList<CloudEvent> healthyState = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe(refusedSubscriptionId, event -> {
                refusedInvocations.incrementAndGet();
                throw refusal(refusedSubscriptionId);
            }).waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.subscribe(healthySubscriptionId, healthyState::add).waitUntilStarted(Duration.ofSeconds(10));

            LocalDateTime now = LocalDateTime.now();

            // When
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name1")));
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> {
                assertThat(refusedInvocations.get()).isEqualTo(1);
                assertThat(healthyState).hasSize(1);
            });
            mongoEventStore.write("2", 0, serialize(new NameDefined(UUID.randomUUID().toString(), now.plusSeconds(1), "name2", "name2")));

            // Then: the healthy subscription keeps delivering, and the refused one still hasn't retried.
            await().atMost(FIVE_SECONDS).with().pollInterval(Duration.of(20, MILLIS)).untilAsserted(() -> assertThat(healthyState).hasSize(2));
            assertThat(refusedInvocations.get()).isEqualTo(1);
        }
    }

    @Nested
    @DisplayName("Pause, cancel and start while a change stream cannot open")
    class WhileAChangeStreamCannotOpenTest {

        private final CopyOnWriteArrayList<Throwable> uncaught = new CopyOnWriteArrayList<>();

        private ExecutorService dispatcherRecordingUncaughtExceptions() {
            return Executors.newCachedThreadPool(this::threadRecordingUncaughtExceptions);
        }

        private Thread threadRecordingUncaughtExceptions(Runnable runnable) {
            Thread thread = new Thread(runnable);
            thread.setUncaughtExceptionHandler((t, throwable) -> uncaught.add(throwable));
            return thread;
        }

        @Test
        void a_subscription_paused_while_waiting_to_restart_stays_paused() throws InterruptedException {
            // Given a one second backoff to pause in
            CountDownLatch failed = new CountDownLatch(1);
            AtomicInteger reopened = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsDuringIterationOnce(failed, reopened), TimeRepresentation.RFC_3339_STRING, dispatcherRecordingUncaughtExceptions(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofSeconds(1))));
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, state::add);
            assertThat(failed.await(10, SECONDS)).isTrue();

            // When
            subscriptionModel.pauseSubscription(subscriptionId);

            // Then
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1")));
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
                assertThat(reopened).hasValue(0);
                assertThat(state).isEmpty();
            });
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
            assertThat(subscriptionModel.isPaused(subscriptionId)).isTrue();
            assertThat(subscriptionModel.isRunning(subscriptionId)).isFalse();
        }

        @Test
        void a_subscription_cancelled_while_waiting_to_restart_stays_cancelled() throws InterruptedException {
            // Given a one second backoff to cancel in
            CountDownLatch failed = new CountDownLatch(1);
            AtomicInteger reopened = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsDuringIterationOnce(failed, reopened), TimeRepresentation.RFC_3339_STRING, dispatcherRecordingUncaughtExceptions(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofSeconds(1))));
            CopyOnWriteArrayList<CloudEvent> state = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, state::add);
            assertThat(failed.await(10, SECONDS)).isTrue();

            // When
            subscriptionModel.cancelSubscription(subscriptionId);

            // Then
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1")));
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
                assertThat(reopened).hasValue(0);
                assertThat(state).isEmpty();
            });
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
            assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
        }

        @Test
        void a_subscribe_while_the_model_is_stopped_and_mongodb_cannot_be_reached_throws_and_the_id_subscribed_again_once_it_can_receives_the_events_written_before_start() {
            // Given
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.stop();
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            Throwable thrown = catchThrowable(() -> subscriptionModel.subscribe(subscriptionId, handled::add));

            // When MongoDB can be reached again, the id is subscribed again, and an event is written, before start()
            unreachable.set(false);
            Throwable thrownBySubscribingAgain = catchThrowable(() -> subscriptionModel.subscribe(subscriptionId, handled::add));
            NameDefined writtenBeforeStart = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenBeforeStart));
            subscriptionModel.start();

            // Then
            assertThat(thrown).as("thrown by the subscribe while MongoDB cannot be reached").isInstanceOf(MongoTimeoutException.class);
            assertThat(thrownBySubscribingAgain).as("thrown by subscribing the id again once MongoDB can be reached").isNull();
            assertThat(refused).as("pings refused, only the subscribe's one attempt").hasValue(1);
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenBeforeStart.eventId()));
        }

        @Test
        void a_subscription_stopped_before_mongodb_answered_the_request_for_its_operation_time_receives_the_events_written_once_mongodb_can_be_reached_again_before_start() {
            // Given a subscription made on a running model while MongoDB can't be reached, and then stopped
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            AtomicInteger answered = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, answered), realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe(UUID.randomUUID().toString(), handled::add);
            await().atMost(FIVE_SECONDS).until(() -> refused.get() > 0);
            subscriptionModel.stop();

            // When MongoDB can be reached again, and an event is written, before start()
            unreachable.set(false);
            waitAtMostFor(FIVE_SECONDS, () -> answered.get() > 0);
            NameDefined writtenBeforeStart = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenBeforeStart));
            subscriptionModel.start();

            // Then
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenBeforeStart.eventId()));
        }

        @Test
        void a_subscription_made_while_the_model_is_stopped_at_a_dynamic_position_whose_attempt_at_the_present_failed_is_refused_by_start_rather_than_started_at_a_later_position() {
            // Given
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcherRecordingUncaughtExceptions(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)).maxAttempts(2)));
            subscriptionModel.stop();
            String subscriptionId = UUID.randomUUID().toString();
            Subscription subscription = subscriptionModel.subscribe(subscriptionId, StartAt.dynamic(StartAt::now), __ -> {
            });
            unreachable.set(false);

            // When
            CompletableFuture<Void> starting = CompletableFuture.runAsync(subscriptionModel::start);

            // Then
            assertThat(starting).failsWithin(Duration.ofSeconds(5)).withThrowableOfType(ExecutionException.class).havingCause().isInstanceOf(UnsupportedStartAtException.class);
            assertThat(catchThrowable(() -> subscription.waitUntilStarted(Duration.ZERO))).isInstanceOf(UnsupportedStartAtException.class);
            assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
            assertThat(refused).as("pings refused, only the subscribe's one attempt").hasValue(1);
        }

        @Test
        void a_subscription_made_while_the_model_is_stopped_at_a_dynamic_position_whose_attempt_at_the_present_failed_opens_when_resumed_at_a_given_position() {
            // Given a subscription whose attempt at the present failed before anything started it
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcherRecordingUncaughtExceptions(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)).maxAttempts(2)));
            subscriptionModel.stop();
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, StartAt.dynamic(StartAt::now), handled::add);
            unreachable.set(false);
            BsonTimestamp resumeAt = MongoCommons.getServerOperationTime(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND));
            NameDefined writtenAfterResumeAt = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenAfterResumeAt));

            // When
            boolean resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.checkpoint(new MongoOperationTimeCheckpoint(resumeAt))).waitUntilStarted(Duration.ofSeconds(5));

            // Then
            assertThat(resumed).isTrue();
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenAfterResumeAt.eventId()));
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
        }

        @Test
        void a_subscription_made_while_the_model_is_stopped_at_a_dynamic_position_whose_attempt_at_the_present_failed_asks_again_when_resumed_at_the_present_after_opening_at_a_given_position() {
            // Given a subscription whose attempt at the present failed before anything started it, resumed at a given
            // position and then paused
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcherRecordingUncaughtExceptions(),
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)).maxAttempts(2)));
            subscriptionModel.stop();
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, StartAt.dynamic(StartAt::now), handled::add);
            unreachable.set(false);
            BsonTimestamp resumeAt = MongoCommons.getServerOperationTime(database.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND));
            assertThat(subscriptionModel.resumeSubscription(subscriptionId, StartAt.checkpoint(new MongoOperationTimeCheckpoint(resumeAt))).waitUntilStarted(Duration.ofSeconds(5))).isTrue();
            subscriptionModel.pauseSubscription(subscriptionId);

            // When
            boolean resumed = subscriptionModel.resumeSubscription(subscriptionId, StartAt.now()).waitUntilStarted(Duration.ofSeconds(5));
            NameDefined writtenAfterResume = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenAfterResume));

            // Then
            assertThat(resumed).isTrue();
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenAfterResume.eventId()));
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
        }

        @Test
        void a_subscription_at_a_dynamic_position_whose_attempt_at_the_present_failed_is_refused_by_start_and_delivers_once_its_id_is_subscribed_again() {
            // Given a subscription that start() refused because its attempt at the present failed
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)).maxAttempts(2)));
            subscriptionModel.stop();
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, StartAt.dynamic(StartAt::now), handled::add);
            unreachable.set(false);
            assertThat(catchThrowable(subscriptionModel::start)).isInstanceOf(UnsupportedStartAtException.class);

            // When
            boolean started = subscriptionModel.subscribe(subscriptionId, handled::add).waitUntilStarted(Duration.ofSeconds(5));
            NameDefined writtenAfterSubscribe = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenAfterSubscribe));

            // Then
            assertThat(started).isTrue();
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenAfterSubscribe.eventId()));
        }

        @Test
        void a_subscription_whose_retry_strategy_gave_up_on_mongodb_while_it_was_paused_is_refused_when_resumed_without_asking_again() {
            // Given a subscription paused while it asks MongoDB for its operation time, whose retry strategy then gives up
            ThreadPoolExecutor dispatcher = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 60, SECONDS, new SynchronousQueue<>(), this::threadRecordingUncaughtExceptions);
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcher,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(200)).maxAttempts(3)));
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, handled::add);
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 1);
            subscriptionModel.pauseSubscription(subscriptionId);
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 3 && dispatcher.getActiveCount() == 0);
            unreachable.set(false);

            // When
            Throwable thrown = catchThrowable(() -> subscriptionModel.resumeSubscription(subscriptionId).waitUntilStarted(Duration.ofSeconds(5)));

            // Then
            assertThat(thrown).isInstanceOf(UnsupportedStartAtException.class);
            assertThat(refused).as("refused requests for the operation time, one for each attempt of the retry strategy").hasValue(3);
            assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
        }

        @Test
        void a_subscribe_while_the_model_is_stopped_whose_attempt_at_the_present_failed_leaves_nothing_for_the_dispatcher_to_ask_again_whatever_the_retry_strategy() {
            // Given
            ThreadPoolExecutor dispatcher = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 60, SECONDS, new SynchronousQueue<>(), this::threadRecordingUncaughtExceptions);
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcher,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(200)).maxAttempts(3)));
            subscriptionModel.stop();
            String subscriptionId = UUID.randomUUID().toString();

            // When
            Throwable thrown = catchThrowable(() -> subscriptionModel.subscribe(subscriptionId, __ -> {
            }));
            Throwable thrownByStart = catchThrowable(subscriptionModel::start);
            waitAtMostFor(Duration.ofSeconds(1), () -> refused.get() > 1);

            // Then
            assertThat(thrown).as("thrown by subscribe").isInstanceOf(MongoTimeoutException.class);
            assertThat(thrownByStart).as("thrown by start").isNull();
            assertThat(refused).as("refused requests for the operation time, only the subscribe's one attempt").hasValue(1);
            assertThat(dispatcher.getTaskCount()).as("tasks handed to the dispatcher").isZero();
            assertThat(subscriptionModel.subscriptionIds()).doesNotContain(subscriptionId);
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
        }

        @Test
        void cancelling_a_subscription_stops_its_outstanding_request_for_the_operation_time() {
            // Given a subscription whose request MongoDB keeps refusing
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            String subscriptionId = UUID.randomUUID().toString();
            subscriptionModel.subscribe(subscriptionId, __ -> {
            });
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 2);

            // When
            subscriptionModel.cancelSubscription(subscriptionId);
            int refusedAtCancel = refused.get();
            waitAtMostFor(Duration.ofSeconds(1), () -> refused.get() > refusedAtCancel + 1);

            // Then no attempt starts after the one under way when it was cancelled
            assertThat(refused.get()).isLessThanOrEqualTo(refusedAtCancel + 1);
        }

        @Test
        void shutdown_stops_an_outstanding_request_for_the_operation_time_instead_of_waiting_for_it() {
            // Given a subscription whose request MongoDB keeps refusing
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.subscribe(UUID.randomUUID().toString(), __ -> {
            });
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 2);

            // When
            long before = System.nanoTime();
            subscriptionModel.shutdown();
            Duration shutdownTook = Duration.ofNanos(System.nanoTime() - before);

            // Then
            assertThat(shutdownTook).isLessThan(Duration.ofSeconds(2));
        }

        @Test
        void a_cancel_that_comes_while_the_retry_strategy_runs_its_listeners_with_no_backoff_stops_the_request_for_the_operation_time_before_it_asks_mongodb_again() throws Exception {
            // Given a request for the operation time whose first attempt fails and whose retry strategy cancels the subscription before it retries
            ExecutorService singleThread = Executors.newSingleThreadExecutor();
            try {
                AtomicInteger requests = new AtomicInteger();
                AtomicReference<NativeMongoSubscriptionModel> model = new AtomicReference<>();
                String subscriptionId = UUID.randomUUID().toString();
                MongoDatabase databaseFailingTheFirstRequest = spy(database);
                doAnswer(invocation -> {
                    if (MongoCommons.CURRENT_OPERATION_TIME_COMMAND.equals(invocation.getArgument(0)) && requests.incrementAndGet() == 1) {
                        throw new MongoSocketReadException("Prematurely reached end of stream", new ServerAddress(), new IOException("connection reset"));
                    }
                    return invocation.callRealMethod();
                }).when(databaseFailingTheFirstRequest).runCommand(any(Bson.class));
                subscriptionModel = new NativeMongoSubscriptionModel(databaseFailingTheFirstRequest, realEventCollection, TimeRepresentation.RFC_3339_STRING, singleThread,
                        NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.retry().backoff(Backoff.none()).onBeforeRetry(error -> model.get().cancelSubscription(subscriptionId))));
                model.set(subscriptionModel);

                // When
                subscriptionModel.subscribe(subscriptionId, __ -> {
                });
                // Runs after the request, which is on the only thread, so a request that follows the cancel has been made by now
                singleThread.submit(() -> {
                }).get(10, SECONDS);

                // Then
                assertThat(requests).hasValue(1);
            } finally {
                singleThread.shutdownNow();
            }
        }

        @Test
        void cancelling_a_subscription_leaves_another_one_on_the_same_fork_join_pool_thread_asking_mongodb_for_its_operation_time() {
            cancellingOneSubscriptionLeavesAnotherOnTheSameThreadAsking(new ForkJoinPool(1, ForkJoinPool.defaultForkJoinWorkerThreadFactory, (thread, throwable) -> uncaught.add(throwable), false));
        }

        // A ThreadPoolExecutor clears a thread's interrupt between tasks, so this passes even when the cancel interrupts
        @Test
        void cancelling_a_subscription_leaves_another_one_on_the_same_thread_pool_executor_thread_asking_mongodb_for_its_operation_time() {
            cancellingOneSubscriptionLeavesAnotherOnTheSameThreadAsking(Executors.newSingleThreadExecutor(this::threadRecordingUncaughtExceptions));
        }

        private void cancellingOneSubscriptionLeavesAnotherOnTheSameThreadAsking(ExecutorService dispatcher) {
            // Given a second subscription waiting for the only dispatcher thread, which the first one asks MongoDB on
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(databaseThatCannotBeReachedWhile(unreachable, refused, new AtomicInteger()), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcher,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.subscribe("cancelled", __ -> {
            });
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 1);
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            Subscription waiting = subscriptionModel.subscribe("waiting", handled::add);

            // When the first is cancelled, and MongoDB refuses the second a few times before it can be reached
            subscriptionModel.cancelSubscription("cancelled");
            int refusedAtCancel = refused.get();
            waitAtMostFor(Duration.ofSeconds(2), () -> refused.get() >= refusedAtCancel + 3);
            unreachable.set(false);
            boolean started = waiting.waitUntilStarted(Duration.ofSeconds(5));
            NameDefined writtenOnceReachable = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenOnceReachable));

            // Then
            assertThat(started).isTrue();
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenOnceReachable.eventId()));
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
        }

        @Test
        void a_subscription_is_known_and_can_be_paused_and_cancelled_before_its_change_stream_opens() {
            // Given
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsWhile(unreachable, refused, () -> new MongoTimeoutException("MongoDB cannot be reached")), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            CopyOnWriteArrayList<CloudEvent> pausedState = new CopyOnWriteArrayList<>();
            CopyOnWriteArrayList<CloudEvent> cancelledState = new CopyOnWriteArrayList<>();
            subscriptionModel.subscribe("paused", pausedState::add);
            subscriptionModel.subscribe("cancelled", cancelledState::add);
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 2);
            boolean runningBeforeItOpened = subscriptionModel.isRunning("paused");

            // When
            Throwable pauseRefusal = catchThrowable(() -> subscriptionModel.pauseSubscription("paused"));
            subscriptionModel.cancelSubscription("cancelled");
            unreachable.set(false);

            // Then
            mongoEventStore.write("1", 0, serialize(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1")));
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(4)).untilAsserted(() -> {
                assertThat(pausedState).isEmpty();
                assertThat(cancelledState).isEmpty();
            });
            assertThat(runningBeforeItOpened).isTrue();
            assertThat(pauseRefusal).isNull();
            assertThat(subscriptionModel.isPaused("paused")).isTrue();
            assertThat(subscriptionModel.subscriptionIds()).containsExactly("paused");
        }

        @Test
        void the_subscription_paused_before_its_change_stream_opened_answers_that_it_started_once_a_resume_opens_it() {
            // Given
            AtomicBoolean unreachable = new AtomicBoolean(true);
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsWhile(unreachable, refused, () -> new MongoTimeoutException("MongoDB cannot be reached")), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            Subscription subscription = subscriptionModel.subscribe("a", __ -> {
            });
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 1);
            subscriptionModel.pauseSubscription("a");
            unreachable.set(false);

            // When
            boolean resumed = subscriptionModel.resumeSubscription("a").waitUntilStarted(Duration.ofSeconds(10));

            // Then
            assertThat(resumed).isTrue();
            assertThat(subscription.waitUntilStarted(Duration.ofSeconds(2))).isTrue();
        }

        // Three windows in which the run a first resume made is paused before it counts as started. R1 is the handle that
        // resume returned, and R2 the handle of a second resume that starts the subscription
        @Test
        @Timeout(60)
        void window_B_the_handle_of_a_resume_whose_run_was_paused_before_its_change_stream_opened_answers_once_a_later_resume_starts_the_subscription() {
            // Given
            AtomicBoolean unreachable = new AtomicBoolean();
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsWhile(unreachable, refused, () -> new MongoTimeoutException("MongoDB cannot be reached")), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            Subscription subscribed = subscriptionModel.subscribe("a", __ -> {
            });
            assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
            subscriptionModel.pauseSubscription("a");
            unreachable.set(true);
            Subscription r1 = subscriptionModel.resumeSubscription("a");
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 2);
            subscriptionModel.pauseSubscription("a");
            unreachable.set(false);

            // When
            Subscription r2 = subscriptionModel.resumeSubscription("a");
            boolean r2Started = r2.waitUntilStarted(Duration.ofSeconds(10));

            // Then
            assertThat(r2Started).isTrue();
            assertR1AnswersOnceR2Started(r1);
        }

        @Test
        @Timeout(60)
        void window_B_the_handle_of_a_resume_whose_run_was_paused_while_its_change_stream_opened_answers_once_a_later_resume_starts_the_subscription() throws InterruptedException {
            // Given
            OpenHeld openHeld = new OpenHeld();
            try {
                subscriptionModel = new NativeMongoSubscriptionModel(database, openHeld.collection(), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                        NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
                Subscription subscribed = subscriptionModel.subscribe("a", __ -> {
                });
                assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
                subscriptionModel.pauseSubscription("a");
                openHeld.armed.set(true);
                Subscription r1 = subscriptionModel.resumeSubscription("a");
                assertThat(openHeld.opened.await(10, TimeUnit.SECONDS)).as("R1's run has opened its change stream on the server and holds before recording it").isTrue();
                subscriptionModel.pauseSubscription("a");
                openHeld.released.countDown();
                Thread.sleep(500);

                // When
                Subscription r2 = subscriptionModel.resumeSubscription("a");
                boolean r2Started = r2.waitUntilStarted(Duration.ofSeconds(10));

                // Then
                assertThat(r2Started).isTrue();
                assertR1AnswersOnceR2Started(r1);
            } finally {
                openHeld.released.countDown();
            }
        }

        @Test
        @Timeout(60)
        void window_A_the_handle_of_a_resume_whose_run_was_paused_after_its_change_stream_opened_and_before_it_started_answers_once_a_later_resume_starts_the_subscription() throws Exception {
            // Given
            OpenHeld openHeld = new OpenHeld();
            ParksAtStarted parksAtStarted = null;
            try {
                subscriptionModel = new NativeMongoSubscriptionModel(database, openHeld.collection(), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                        NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
                Subscription subscribed = subscriptionModel.subscribe("a", __ -> {
                });
                assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
                subscriptionModel.pauseSubscription("a");
                openHeld.armed.set(true);
                Subscription r1 = subscriptionModel.resumeSubscription("a");
                assertThat(openHeld.opened.await(10, TimeUnit.SECONDS)).as("R1's run has opened its change stream on the server").isTrue();
                Object run = runOf("a");
                parksAtStarted = new ParksAtStarted(openHeld.runThread);
                install(run, parksAtStarted);
                openHeld.released.countDown();
                assertThat(parksAtStarted.reached.await(10, TimeUnit.SECONDS)).as("R1's run recorded its cursor and is about to call started()").isTrue();
                Object cursorBeforePause = fieldOf(run, "cursor");
                boolean closedBeforePause = (boolean) fieldOf(run, "intentionallyClosed");
                long startedBeforePause = ((CountDownLatch) fieldOf(run, "startedLatch")).getCount();

                // When R1's run is paused in that window, and a second resume starts the subscription
                subscriptionModel.pauseSubscription("a");
                boolean closedAfterPause = (boolean) fieldOf(run, "intentionallyClosed");
                long startedAfterPause = ((CountDownLatch) fieldOf(run, "startedLatch")).getCount();
                parksAtStarted.release.countDown();
                Thread.sleep(500);
                Subscription r2 = subscriptionModel.resumeSubscription("a");
                boolean r2Started = r2.waitUntilStarted(Duration.ofSeconds(10));

                // Then the pause came after the change stream opened and before started()
                assertThat(parksAtStarted.parkedIn).isEqualTo("started");
                assertThat(cursorBeforePause).isNotNull();
                assertThat(closedBeforePause).isFalse();
                assertThat(closedAfterPause).isTrue();
                assertThat(startedAfterPause).isEqualTo(1);
                assertThat(r2Started).isTrue();
                assertR1AnswersOnceR2Started(r1);
            } finally {
                openHeld.released.countDown();
                if (parksAtStarted != null) {
                    parksAtStarted.release.countDown();
                }
            }
        }

        private static void assertR1AnswersOnceR2Started(Subscription r1) {
            // The untimed wait returns instead of hanging, and the timed wait then answers true
            assertTimeoutPreemptively(Duration.ofSeconds(15), () -> r1.waitUntilStarted());
            boolean r1Started = assertTimeoutPreemptively(Duration.ofSeconds(15), () -> r1.waitUntilStarted(Duration.ofSeconds(10)));
            assertThat(r1Started).isTrue();
        }

        private Object runOf(String subscriptionId) throws Exception {
            Object subscriptions = fieldOf(subscriptionModel, "subscriptions");
            Object held = ((java.util.Map<?, ?>) fieldOf(subscriptions, "held")).get(subscriptionId);
            java.lang.reflect.Method run = held.getClass().getDeclaredMethod("run");
            run.setAccessible(true);
            return run.invoke(held);
        }

        private static Object fieldOf(Object target, String name) throws Exception {
            java.lang.reflect.Field field = target.getClass().getDeclaredField(name);
            field.setAccessible(true);
            return field.get(target);
        }

        private static void install(Object run, ParksAtStarted lock) throws Exception {
            java.lang.reflect.Field lockField = run.getClass().getDeclaredField("lock");
            lockField.setAccessible(true);
            lockField.set(run, lock);
            java.lang.reflect.Field condition = run.getClass().getDeclaredField("stoppedDelivering");
            condition.setAccessible(true);
            condition.set(run, lock.newCondition());
        }

        // Holds the run's second call of lock(), which is started()'s, since opened()'s is its first
        private static final class ParksAtStarted extends java.util.concurrent.locks.ReentrantLock {
            final Thread runThread;
            final AtomicInteger calls = new AtomicInteger();
            final CountDownLatch reached = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            volatile String parkedIn;

            ParksAtStarted(Thread runThread) {
                this.runThread = runThread;
            }

            @Override
            public void lock() {
                if (Thread.currentThread() == runThread && calls.incrementAndGet() == 2) {
                    parkedIn = java.util.Arrays.stream(new Throwable().getStackTrace()).map(StackTraceElement::getMethodName).filter(n -> n.equals("started") || n.equals("opened")).findFirst().orElse("?");
                    reached.countDown();
                    try {
                        release.await(20, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                super.lock();
            }
        }

        // Holds the next change stream open, once armed, after MongoDB has opened it and before the model records its cursor
        private final class OpenHeld {
            final AtomicBoolean armed = new AtomicBoolean();
            final CountDownLatch opened = new CountDownLatch(1);
            final CountDownLatch released = new CountDownLatch(1);
            volatile Thread runThread;

            @SuppressWarnings("unchecked")
            MongoCollection<Document> collection() {
                MongoCollection<Document> collection = mock(MongoCollection.class);
                when(collection.watch(anyList(), eq(Document.class))).thenAnswer(invocation -> {
                    ChangeStreamIterable<Document> iterable = spy(realEventCollection.watch((List<? extends Bson>) invocation.getArgument(0), Document.class));
                    doAnswer(open -> {
                        Object cursor = open.callRealMethod();
                        if (armed.compareAndSet(true, false)) {
                            runThread = Thread.currentThread();
                            opened.countDown();
                            released.await(20, TimeUnit.SECONDS);
                        }
                        return cursor;
                    }).when(iterable).cursor();
                    return iterable;
                });
                return collection;
            }
        }

        @Test
        void start_does_not_hold_up_other_calls_while_a_change_stream_cannot_open() {
            // Given
            AtomicBoolean unreachable = new AtomicBoolean();
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsWhile(unreachable, refused, () -> new MongoTimeoutException("MongoDB cannot be reached")), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.subscribe("a", __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.subscribe("b", __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.stop();
            unreachable.set(true);
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> subscriptionModel.start());
            await().atMost(FIVE_SECONDS).until(() -> refused.get() >= 2);

            try {
                // When
                CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> subscriptionModel.cancelSubscription("b"));

                // Then
                assertThat(cancel).succeedsWithin(Duration.ofSeconds(2));
                assertThat(CompletableFuture.supplyAsync(subscriptionModel::subscriptionIds)).succeedsWithin(Duration.ofSeconds(2)).isEqualTo(Set.of("a"));
                assertThat(start).isNotDone();
            } finally {
                // Lets a start that holds the model's lock return when an assertion above fails, so shutdown() can run
                unreachable.set(false);
            }
            assertThat(start).succeedsWithin(Duration.ofSeconds(10));
        }

        @Test
        void start_throws_the_refusal_when_change_stream_history_is_lost_and_not_configured_to_restart() {
            // Given
            AtomicBoolean historyLost = new AtomicBoolean();
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsWhile(historyLost, refused, NativeMongoSubscriptionModelResilienceTest::changeStreamHistoryLostException), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.subscribe("a", __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.stop();
            historyLost.set(true);

            // When
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> subscriptionModel.start());

            // Then
            assertThat(start).failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class)
                    .satisfies(thrown -> assertRefusedBecauseTheHistoryWasLost(thrown.getCause(), "a"));
            assertThat(subscriptionModel.subscriptionIds()).isEmpty();
        }

        @Test
        void start_returns_when_the_retry_strategy_gives_up_and_the_subscription_stays_running() {
            // Given
            AtomicBoolean unreachable = new AtomicBoolean();
            AtomicInteger refused = new AtomicInteger();
            subscriptionModel = new NativeMongoSubscriptionModel(database, collectionThatFailsWhile(unreachable, refused, () -> new MongoTimeoutException("MongoDB cannot be reached")), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)).maxAttempts(2)));
            subscriptionModel.subscribe("a", __ -> {
            }).waitUntilStarted(Duration.ofSeconds(10));
            subscriptionModel.stop();
            unreachable.set(true);

            // When
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> subscriptionModel.start());

            // Then
            assertThat(start).succeedsWithin(Duration.ofSeconds(10));
            assertThat(refused).hasValue(2);
            assertThat(subscriptionModel.isRunning("a")).isTrue();
        }
    }

    @Nested
    @DisplayName("Subscribing while the model is stopped")
    class SubscribeWhileStoppedTest {

        private NativeMongoSubscriptionModel stoppedModelOver(MongoDatabase database) {
            NativeMongoSubscriptionModel model = new NativeMongoSubscriptionModel(database, realEventCollection, TimeRepresentation.RFC_3339_STRING, subscriptionExecutor,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            model.stop();
            return model;
        }

        @Test
        void subscribe_waits_for_mongodb_to_answer_the_request_for_its_operation_time_and_returns_when_it_has() {
            // Given
            FirstReplyHeld operationTimeAtSubscribe = firstReplyHeld();
            subscriptionModel = stoppedModelOver(operationTimeAtSubscribe.wrap(database));
            String subscriptionId = UUID.randomUUID().toString();

            // When
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> subscriptionModel.subscribe(subscriptionId, __ -> {
            }));
            operationTimeAtSubscribe.awaitAnswered();
            await().pollDelay(Duration.ofMillis(500)).atMost(FIVE_SECONDS).until(() -> true);
            boolean returnedWhileHeld = subscribing.isDone();
            operationTimeAtSubscribe.release();

            // Then
            assertThat(returnedWhileHeld).as("subscribe returned while the answer was held").isFalse();
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(5));
            assertThat(subscriptionModel.isPaused(subscriptionId)).isTrue();
        }

        @Test
        void start_opens_the_change_stream_at_the_operation_time_asked_for_at_subscribe_when_the_answer_arrives_after_start() {
            // Given a subscription whose request for MongoDB's operation time has been answered, but not yet returned
            FirstReplyHeld operationTimeAtSubscribe = firstReplyHeld();
            subscriptionModel = stoppedModelOver(operationTimeAtSubscribe.wrap(database));
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> subscriptionModel.subscribe(UUID.randomUUID().toString(), handled::add));
            operationTimeAtSubscribe.awaitAnswered();
            NameDefined writtenBeforeStart = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenBeforeStart));

            // When start() gets there before the answer
            CompletableFuture<Void> starting = CompletableFuture.runAsync(subscriptionModel::start);
            await().pollDelay(Duration.ofMillis(500)).atMost(FIVE_SECONDS).until(() -> true);
            operationTimeAtSubscribe.release();

            // Then
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(5));
            assertThat(starting).succeedsWithin(Duration.ofSeconds(5));
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenBeforeStart.eventId()));
        }

        @Test
        void start_opens_the_change_stream_of_a_dynamic_position_answering_the_present_at_the_operation_time_asked_for_at_subscribe() {
            // Given a subscription at a dynamic position whose request for MongoDB's operation time has been answered,
            // but not yet returned
            CopyOnWriteArrayList<Throwable> uncaught = new CopyOnWriteArrayList<>();
            ExecutorService dispatcher = Executors.newCachedThreadPool(runnable -> {
                Thread thread = new Thread(runnable);
                thread.setUncaughtExceptionHandler((t, throwable) -> uncaught.add(throwable));
                return thread;
            });
            FirstReplyHeld operationTimeAtSubscribe = firstReplyHeld();
            subscriptionModel = new NativeMongoSubscriptionModel(operationTimeAtSubscribe.wrap(database), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcher,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.stop();
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> subscriptionModel.subscribe(UUID.randomUUID().toString(), StartAt.dynamic(StartAt::now), handled::add));
            operationTimeAtSubscribe.awaitAnswered();
            NameDefined writtenBeforeStart = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenBeforeStart));

            // When start() gets there before the answer
            CompletableFuture<Void> starting = CompletableFuture.runAsync(subscriptionModel::start);
            await().pollDelay(Duration.ofMillis(500)).atMost(FIVE_SECONDS).until(() -> true);
            operationTimeAtSubscribe.release();

            // Then
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenBeforeStart.eventId()));
            assertThat(uncaught).describedAs("errors thrown on the dispatcher thread").isEmpty();
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(5));
            assertThat(starting).succeedsWithin(Duration.ofSeconds(5));
        }

        @Test
        void a_subscription_paused_while_its_change_stream_waits_for_the_operation_time_resumes_at_it() {
            // Given a subscription that start() resumed while its request for MongoDB's operation time is outstanding
            FirstReplyHeld operationTimeAtSubscribe = firstReplyHeld();
            subscriptionModel = stoppedModelOver(operationTimeAtSubscribe.wrap(database));
            CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
            String subscriptionId = UUID.randomUUID().toString();
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> subscriptionModel.subscribe(subscriptionId, handled::add));
            operationTimeAtSubscribe.awaitAnswered();
            NameDefined writtenBeforeStart = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
            mongoEventStore.write("1", 0, serialize(writtenBeforeStart));
            CompletableFuture<Void> starting = CompletableFuture.runAsync(subscriptionModel::start);
            await().atMost(FIVE_SECONDS).until(() -> subscriptionModel.isRunning(subscriptionId));

            // When
            subscriptionModel.pauseSubscription(subscriptionId);
            operationTimeAtSubscribe.release();
            subscriptionModel.resumeSubscription(subscriptionId);

            // Then
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(5));
            assertThat(starting).succeedsWithin(Duration.ofSeconds(5));
            await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(handled).extracting(CloudEvent::getId).containsExactly(writtenBeforeStart.eventId()));
        }

        @Test
        void a_pause_frees_the_dispatcher_thread_of_a_change_stream_waiting_for_the_operation_time() {
            // Given a subscription that start() resumed while its request for MongoDB's operation time is outstanding
            ThreadPoolExecutor dispatcher = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 60, SECONDS, new SynchronousQueue<>());
            FirstReplyHeld operationTimeAtSubscribe = firstReplyHeld();
            subscriptionModel = new NativeMongoSubscriptionModel(operationTimeAtSubscribe.wrap(database), realEventCollection, TimeRepresentation.RFC_3339_STRING, dispatcher,
                    NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100))));
            subscriptionModel.stop();
            String subscriptionId = UUID.randomUUID().toString();
            CompletableFuture<Subscription> subscribing = CompletableFuture.supplyAsync(() -> subscriptionModel.subscribe(subscriptionId, __ -> {
            }));
            operationTimeAtSubscribe.awaitAnswered();
            CompletableFuture.runAsync(subscriptionModel::start);
            await().atMost(FIVE_SECONDS).until(() -> subscriptionModel.isRunning(subscriptionId));

            // When paused, resumed and paused again before the answer arrives
            subscriptionModel.pauseSubscription(subscriptionId);
            subscriptionModel.resumeSubscription(subscriptionId);
            subscriptionModel.pauseSubscription(subscriptionId);

            // Then no dispatcher thread stays busy, since the request is outstanding on the thread that subscribed
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(dispatcher.getActiveCount()).isZero());
        }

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
}
