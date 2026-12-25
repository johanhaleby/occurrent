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

import com.mongodb.MongoCommandException;
import com.mongodb.MongoSocketOpenException;
import com.mongodb.ServerAddress;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;

class NativeMongoSubscriptionModelResumeRefusalTest {
    private static final String ID = "reader";
    private static final Duration START_TIMEOUT = Duration.ofSeconds(5);
    private final List<ChangeStreamDocument<Document>> events = new ArrayList<>();
    private final CountDownLatch firstWorkerClosedItsCursor = new CountDownLatch(1);
    private Runnable onWatch = () -> {};
    private Runnable onOpen = () -> {};
    private Runnable onReadRestartPosition = () -> {};

    @Test
    void a_resume_that_throws_a_catchup_position_refusal_frees_the_id_before_the_existing_handle_throws() {
        try (var executor = Executors.newCachedThreadPool()) {
            NativeMongoSubscriptionModel model = createModel(executor);
            try {
                StartAt livePosition = StartAt.checkpoint(new MongoResumeTokenCheckpoint(token(0)));
                Subscription original = model.subscribe(ID, livePosition, event -> {});
                assertStarted(original);
                model.pauseSubscription(ID);

                StartAt catchupPosition = StartAt.checkpoint(GlobalCheckpoint.of(0));
                Subscription resumed = model.resumeSubscription(ID, StartAt.dynamic(() -> {
                    throw new UnsupportedStartAtException(catchupPosition, "Cannot open a change stream at a catch-up checkpoint");
                }));

                assertRefused(resumed, catchupPosition);
                assertRefused(original, catchupPosition);
                assertStarted(model.subscribe(ID, livePosition, event -> {}));
            } finally {
                model.shutdown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_refused_resume_leaves_the_paused_subscription_at_its_previous_position(boolean dynamic) throws InterruptedException {
        try (var executor = Executors.newCachedThreadPool()) {
            NativeMongoSubscriptionModel model = createModel(executor);
            try {
                var delivered = new LinkedBlockingQueue<String>();
                write("first");
                Subscription original = model.subscribe(ID, StartAt.checkpoint(new MongoResumeTokenCheckpoint(token(0))), event -> delivered.add(event.getId()));
                assertThat(original.waitUntilStarted(START_TIMEOUT)).isTrue();
                assertThat(delivered.poll(5, SECONDS)).isEqualTo("first");
                model.pauseSubscription(ID);
                write("during-pause");

                StartAt invalid = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
                Throwable refusal = catchThrowable(() -> model.resumeSubscription(ID, dynamic ? StartAt.dynamic(() -> invalid) : invalid)
                        .waitUntilStarted(START_TIMEOUT));

                assertThat(refusal).isExactlyInstanceOf(UnsupportedStartAtException.class);
                assertThat(((UnsupportedStartAtException) refusal).startAt()).isSameAs(invalid);
                assertThat(model.isPaused(ID)).as("the subscription after the refused resume").isTrue();
                assertThat(original.waitUntilStarted(Duration.ZERO)).isTrue();
                assertThat(model.resumeSubscription(ID).waitUntilStarted(START_TIMEOUT)).isTrue();
                assertThat(delivered.poll(5, SECONDS)).isEqualTo("during-pause");
            } finally {
                model.shutdown();
            }
        }
    }

    @Test
    void an_inherited_rewind_refused_after_a_failed_history_loss_lookup_keeps_the_subscription_paused() throws InterruptedException {
        var resolvingRewind = new CountDownLatch(1);
        var releaseRewind = new CountDownLatch(1);
        var delivered = new LinkedBlockingQueue<String>();
        var beforeFirstEvent = StartAt.checkpoint(new MongoResumeTokenCheckpoint(token(0)));
        var invalid = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        var rewindPosition = new AtomicReference<StartAt>(beforeFirstEvent);
        var rewindReads = new AtomicInteger();
        StartAt rewind = StartAt.dynamic(() -> {
            if (rewindReads.incrementAndGet() == 1) {
                resolvingRewind.countDown();
                await(releaseRewind, "release of the first rewind");
            }
            return rewindPosition.get();
        });
        try (var executor = Executors.newCachedThreadPool()) {
            NativeMongoSubscriptionModel model = createModel(executor, NativeMongoSubscriptionModelConfig.withConfig()
                    .restartSubscriptionsOnChangeStreamHistoryLost(true).retryStrategy(RetryStrategy.retry().maxAttempts(2)));
            try {
                write("first");
                Subscription original = model.subscribe(ID, beforeFirstEvent, event -> delivered.add(event.getId()));
                assertStarted(original);
                assertThat(delivered.poll(5, SECONDS)).isEqualTo("first");
                model.pauseSubscription(ID);
                await(firstWorkerClosedItsCursor, "first worker recorded its position");
                write("during-pause");

                model.resumeSubscription(ID, rewind);
                await(resolvingRewind, "first rewind supplier entered");
                model.pauseSubscription(ID);
                releaseRewind.countDown();

                var loseHistory = new AtomicBoolean(true);
                onOpen = () -> {
                    if (loseHistory.getAndSet(false)) {
                        var reply = new BsonDocument("code", new BsonInt32(MongoCommons.CHANGE_STREAM_HISTORY_LOST_ERROR_CODE));
                        throw new MongoCommandException(reply, new ServerAddress());
                    }
                };
                onReadRestartPosition = () -> {
                    rewindPosition.set(invalid);
                    throw new MongoSocketOpenException("Cannot read the restart position", new ServerAddress(), new IOException("Connection reset"));
                };

                assertRefused(model.resumeSubscription(ID), invalid);
                assertThat(rewindReads).hasValue(3);
                assertThat(model.isPaused(ID)).as("the subscription after the inherited rewind is refused").isTrue();
                assertThat(original.waitUntilStarted(Duration.ZERO)).isTrue();
                assertStarted(model.resumeSubscription(ID));
                assertThat(delivered.poll(5, SECONDS)).as("first event after the refused rewind").isEqualTo("during-pause");
            } finally {
                releaseRewind.countDown();
                model.shutdown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_refused_resume_keeps_an_action_that_completed_while_the_reposition_was_pending(boolean inheritReposition) throws InterruptedException {
        var actionPaused = new CountDownLatch(1);
        var finishAction = new CountDownLatch(1);
        var resolvingPosition = new Semaphore(0);
        var returnInvalidPosition = new CountDownLatch(1);
        var delivered = new LinkedBlockingQueue<String>();
        StartAt invalid = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        try (var executor = Executors.newCachedThreadPool()) {
            NativeMongoSubscriptionModel model = createModel(executor);
            try {
                write("in-flight");
                model.subscribe(ID, StartAt.checkpoint(new MongoResumeTokenCheckpoint(token(0))), event -> {
                    if (actionPaused.getCount() != 0) {
                        model.pauseSubscription(ID);
                        actionPaused.countDown();
                        await(finishAction, "release of the old action");
                    }
                    delivered.add(event.getId());
                });
                await(actionPaused, "pause from the first action");
                write("during-pause");

                Subscription attempted = model.resumeSubscription(ID, StartAt.dynamic(() -> {
                    resolvingPosition.release();
                    await(returnInvalidPosition, "release of the dynamic position");
                    return invalid;
                }));
                assertThat(resolvingPosition.tryAcquire(5, SECONDS)).as("dynamic position requested").isTrue();
                if (inheritReposition) {
                    model.pauseSubscription(ID);
                    attempted = model.resumeSubscription(ID);
                    assertThat(resolvingPosition.tryAcquire(5, SECONDS)).as("inherited dynamic position requested").isTrue();
                }
                finishAction.countDown();
                assertThat(delivered.poll(5, SECONDS)).isEqualTo("in-flight");
                // The worker closes the cursor in its finally block after recording the read position.
                await(firstWorkerClosedItsCursor, "first worker closed its cursor");
                returnInvalidPosition.countDown();

                Subscription refused = attempted;
                assertThat(catchThrowable(() -> refused.waitUntilStarted(START_TIMEOUT)))
                        .isExactlyInstanceOf(UnsupportedStartAtException.class);
                assertThat(model.isPaused(ID)).isTrue();
                assertThat(model.resumeSubscription(ID).waitUntilStarted(START_TIMEOUT)).isTrue();
                assertThat(delivered.poll(5, SECONDS)).as("first event after the refused resume").isEqualTo("during-pause");
            } finally {
                finishAction.countDown();
                returnInvalidPosition.countDown();
                model.shutdown();
            }
        }
    }

    private enum Reposition {
        DIRECT, INHERITED, SUPERSEDED, AFTER_REFUSAL, FIXED
    }

    private enum ActionReturns {
        BEFORE_REFUSAL, AFTER_REFUSAL, AFTER_PLAIN_RESUME, AFTER_ANOTHER_PLAIN_RESUME, FAILS_AFTER_PLAIN_RESUME
    }

    @ParameterizedTest
    @CsvSource({
            "DIRECT, AFTER_REFUSAL",
            "DIRECT, AFTER_PLAIN_RESUME",
            "DIRECT, AFTER_ANOTHER_PLAIN_RESUME",
            "DIRECT, FAILS_AFTER_PLAIN_RESUME",
            "INHERITED, AFTER_REFUSAL",
            "INHERITED, AFTER_PLAIN_RESUME",
            "SUPERSEDED, BEFORE_REFUSAL",
            "SUPERSEDED, AFTER_REFUSAL",
            "SUPERSEDED, AFTER_PLAIN_RESUME",
            "AFTER_REFUSAL, BEFORE_REFUSAL",
            "AFTER_REFUSAL, AFTER_REFUSAL",
            "AFTER_REFUSAL, AFTER_PLAIN_RESUME",
            "FIXED, AFTER_PLAIN_RESUME"
    })
    void plain_resume_uses_the_last_processed_event_after_a_refusal(Reposition reposition, ActionReturns actionReturns)
            throws InterruptedException {
        var actionPaused = new CountDownLatch(1);
        var finishAction = new CountDownLatch(1);
        var resolvingPosition = new Semaphore(0);
        var returnInvalidPosition = new CountDownLatch(1);
        var delivered = new LinkedBlockingQueue<String>();
        StartAt invalid = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        StartAt pendingPosition = StartAt.dynamic(() -> {
            resolvingPosition.release();
            await(returnInvalidPosition, "release of the pending dynamic position");
            return invalid;
        });
        try (var executor = Executors.newCachedThreadPool()) {
            NativeMongoSubscriptionModel model = createModel(executor);
            try {
                write("in-flight");
                model.subscribe(ID, StartAt.checkpoint(new MongoResumeTokenCheckpoint(token(0))), event -> {
                    if (actionPaused.getCount() != 0) {
                        model.pauseSubscription(ID);
                        actionPaused.countDown();
                        await(finishAction, "release of the old action");
                        if (actionReturns == ActionReturns.FAILS_AFTER_PLAIN_RESUME) {
                            throw new IllegalStateException("The first action failed");
                        }
                    }
                    delivered.add(event.getId());
                });
                await(actionPaused, "pause from the first action");
                write("during-pause");

                Subscription attempted = switch (reposition) {
                    case DIRECT -> model.resumeSubscription(ID, pendingPosition);
                    case INHERITED, SUPERSEDED -> {
                        model.resumeSubscription(ID, pendingPosition);
                        assertThat(resolvingPosition.tryAcquire(5, SECONDS)).as("first dynamic request reached").isTrue();
                        model.pauseSubscription(ID);
                        yield reposition == Reposition.INHERITED ? model.resumeSubscription(ID) : model.resumeSubscription(ID, StartAt.dynamic(() -> pendingPosition));
                    }
                    case AFTER_REFUSAL -> {
                        assertRefused(model.resumeSubscription(ID, StartAt.dynamic(() -> invalid)), invalid);
                        assertThat(model.isPaused(ID)).isTrue();
                        yield model.resumeSubscription(ID, pendingPosition);
                    }
                    case FIXED -> {
                        assertRefusal(catchThrowable(() -> model.resumeSubscription(ID, invalid)), invalid);
                        yield null;
                    }
                };
                if (attempted != null) {
                    assertThat(resolvingPosition.tryAcquire(5, SECONDS)).as("last dynamic request reached").isTrue();
                    if (actionReturns == ActionReturns.BEFORE_REFUSAL) {
                        finishAction.countDown();
                        await(firstWorkerClosedItsCursor, "old worker finished recording its position");
                    }
                    returnInvalidPosition.countDown();
                    assertRefused(attempted, invalid);
                }
                assertThat(model.isPaused(ID)).isTrue();
                if (actionReturns == ActionReturns.AFTER_REFUSAL) {
                    finishAction.countDown();
                    await(firstWorkerClosedItsCursor, "old worker finished recording its position");
                }

                // The handle must answer while the action is blocked, as when an action resumes itself.
                assertStarted(model.resumeSubscription(ID));
                if (actionReturns == ActionReturns.AFTER_ANOTHER_PLAIN_RESUME) {
                    model.pauseSubscription(ID);
                    assertStarted(model.resumeSubscription(ID));
                }
                finishAction.countDown();
                assertThat(delivered.poll(5, SECONDS)).as("completed delivery of the in-flight event").isEqualTo("in-flight");
                assertThat(delivered.poll(5, SECONDS)).as("next event after the refused resume").isEqualTo("during-pause");
            } finally {
                finishAction.countDown();
                returnInvalidPosition.countDown();
                model.shutdown();
            }
        }
    }

    private enum Refusal {
        FIXED, DISTINCT_DYNAMIC, FIXED_BEFORE_OPEN, FIXED_DURING_OPEN, REJECTED_DISPATCH, REJECTED_DISPATCH_RETRY
    }

    @ParameterizedTest
    @EnumSource(Refusal.class)
    void plain_resume_replays_the_pending_rewind_after_a_refusal(Refusal refusal) throws InterruptedException {
        var resolving = new CountDownLatch(1);
        var returnRewind = new CountDownLatch(1);
        var delivered = new LinkedBlockingQueue<String>();
        StartAt rewind = StartAt.checkpoint(new MongoResumeTokenCheckpoint(token(0)));
        var laterCheckpoint = new MongoResumeTokenCheckpoint(token(1));
        StartAt later = StartAt.checkpoint(laterCheckpoint);
        StartAt invalid = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        try (var executor = new RejectingExecutor()) {
            NativeMongoSubscriptionModel model = createModel(executor);
            try {
                write("first");
                assertStarted(model.subscribe(ID, rewind, event -> delivered.add(event.getId())));
                assertThat(delivered.poll(5, SECONDS)).isEqualTo("first");
                model.pauseSubscription(ID);
                await(firstWorkerClosedItsCursor, "first worker recorded its position");
                write("during-pause");

                Subscription pending = model.resumeSubscription(ID, StartAt.dynamic(() -> {
                    resolving.countDown();
                    await(returnRewind, "release of the rewind");
                    return rewind;
                }));
                await(resolving, "rewind supplier entered");
                model.pauseSubscription(ID);

                switch (refusal) {
                    case FIXED -> assertRefusal(catchThrowable(() -> model.resumeSubscription(ID, invalid)), invalid);
                    case DISTINCT_DYNAMIC -> assertRefused(model.resumeSubscription(ID, StartAt.dynamic(() -> invalid)), invalid);
                    case FIXED_BEFORE_OPEN -> {
                        Thread caller = Thread.currentThread();
                        StartAt invalidOnWorker = StartAt.checkpoint(() -> Thread.currentThread() == caller
                                ? laterCheckpoint.asString() : "{\"operationTime\":null}");
                        assertRefused(model.resumeSubscription(ID, invalidOnWorker), invalidOnWorker);
                    }
                    case FIXED_DURING_OPEN -> {
                        var opened = new AtomicBoolean();
                        onWatch = () -> opened.set(true);
                        StartAt invalidOnOpen = StartAt.checkpoint(() -> opened.get()
                                ? "{\"operationTime\":null}" : laterCheckpoint.asString());
                        assertRefused(model.resumeSubscription(ID, invalidOnOpen), invalidOnOpen);
                    }
                    case REJECTED_DISPATCH -> {
                        executor.rejectNextDispatches(1);
                        assertThat(catchThrowable(() -> model.resumeSubscription(ID, later)))
                                .isInstanceOf(RejectedExecutionException.class);
                    }
                    case REJECTED_DISPATCH_RETRY -> {
                        executor.rejectNextDispatches(2);
                        Subscription rejected = model.resumeSubscription(ID, later);
                        assertThat(catchThrowable(() -> rejected.waitUntilStarted(START_TIMEOUT)))
                                .isInstanceOf(RejectedExecutionException.class);
                    }
                }
                executor.acceptDispatches();
                assertThat(model.isPaused(ID)).isTrue();
                assertThat(pending.waitUntilStarted(Duration.ZERO)).isFalse();

                Subscription inherited = model.resumeSubscription(ID);
                returnRewind.countDown();
                assertStarted(inherited);
                assertStarted(pending);
                assertThat(delivered.poll(5, SECONDS)).as("first event requested by the pending rewind").isEqualTo("first");
                assertThat(delivered.poll(5, SECONDS)).as("event written during the pause").isEqualTo("during-pause");
            } finally {
                executor.acceptDispatches();
                returnRewind.countDown();
                model.shutdown();
            }
        }
    }

    @Test
    void plain_resume_finishes_an_inherited_fixed_rewind_that_became_invalid() throws InterruptedException {
        var watching = new CountDownLatch(1);
        var returnFromWatch = new CountDownLatch(1);
        var invalid = new AtomicBoolean();
        var delivered = new LinkedBlockingQueue<String>();
        var rewindCheckpoint = new MongoResumeTokenCheckpoint(token(0));
        StartAt rewind = StartAt.checkpoint(() -> invalid.get() ? "{\"operationTime\":null}" : rewindCheckpoint.asString());
        try (var executor = Executors.newCachedThreadPool()) {
            NativeMongoSubscriptionModel model = createModel(executor);
            try {
                write("first");
                assertStarted(model.subscribe(ID, StartAt.checkpoint(rewindCheckpoint), event -> delivered.add(event.getId())));
                assertThat(delivered.poll(5, SECONDS)).isEqualTo("first");
                model.pauseSubscription(ID);
                await(firstWorkerClosedItsCursor, "first worker recorded its position");
                write("during-pause");

                onWatch = () -> {
                    watching.countDown();
                    await(returnFromWatch, "release of the first rewind attempt");
                };
                Subscription pending = model.resumeSubscription(ID, rewind);
                await(watching, "first rewind opening");
                model.pauseSubscription(ID);
                invalid.set(true);
                onWatch = () -> {};

                assertRefused(model.resumeSubscription(ID), rewind);
                assertThat(model.isPaused(ID)).isTrue();
                returnFromWatch.countDown();
                assertStarted(model.resumeSubscription(ID));
                assertStarted(pending);
                assertThat(delivered.poll(5, SECONDS)).isEqualTo("during-pause");
            } finally {
                returnFromWatch.countDown();
                model.shutdown();
            }
        }
    }

    private static final class RejectingExecutor extends ThreadPoolExecutor {
        private final AtomicInteger rejectionsRemaining = new AtomicInteger(-1);

        private RejectingExecutor() {
            super(0, Integer.MAX_VALUE, 60, SECONDS, new SynchronousQueue<>());
        }

        void rejectNextDispatches(int count) {
            rejectionsRemaining.set(count);
        }

        void acceptDispatches() {
            rejectionsRemaining.set(-1);
        }

        @Override
        public void execute(Runnable task) {
            if (rejectionsRemaining.getAndUpdate(remaining -> remaining > 0 ? remaining - 1 : remaining) > 0) {
                throw new RejectedExecutionException("Test executor rejected the resume");
            }
            super.execute(task);
        }

        @Override
        public boolean isShutdown() {
            return rejectionsRemaining.get() == 0 || super.isShutdown();
        }
    }

    private static void assertStarted(Subscription resumed) {
        assertThatCode(() -> assertThat(resumed.waitUntilStarted(START_TIMEOUT)).isTrue())
                .as("plain resume handle can start")
                .doesNotThrowAnyException();
    }

    private static void assertRefused(Subscription attempted, StartAt invalid) {
        assertRefusal(catchThrowable(() -> attempted.waitUntilStarted(START_TIMEOUT)), invalid);
    }

    private static void assertRefusal(Throwable failure, StartAt invalid) {
        assertThat(failure)
                .isExactlyInstanceOf(UnsupportedStartAtException.class)
                .isInstanceOfSatisfying(UnsupportedStartAtException.class, refusal -> assertThat(refusal.startAt()).isSameAs(invalid));
    }

    private NativeMongoSubscriptionModel createModel(ExecutorService executor) {
        return createModel(executor, NativeMongoSubscriptionModelConfig.withConfig());
    }

    private NativeMongoSubscriptionModel createModel(ExecutorService executor, NativeMongoSubscriptionModelConfig config) {
        MongoCollection<?> collection = proxy(MongoCollection.class, (self, method, args) -> switch (method.getName()) {
            case "watch" -> {
                onWatch.run();
                yield changeStream();
            }
            default -> throw new AssertionError(method);
        });
        MongoDatabase database = proxy(MongoDatabase.class, (self, method, args) -> switch (method.getName()) {
            case "runCommand" -> {
                onReadRestartPosition.run();
                yield new Document("ok", 1);
            }
            default -> throw new AssertionError(method);
        });
        @SuppressWarnings("unchecked")
        MongoCollection<Document> eventCollection = (MongoCollection<Document>) collection;
        return new NativeMongoSubscriptionModel(database, eventCollection, TimeRepresentation.RFC_3339_STRING,
                executor, config);
    }

    private static void await(CountDownLatch latch, String description) {
        try {
            assertThat(latch.await(5, SECONDS)).as(description).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private void write(String id) {
        Document event = new Document("id", id).append("source", "urn:test").append("specversion", "1.0").append("type", "event");
        events.add(new ChangeStreamDocument<>("insert", token(events.size() + 1), null, null, null,
                event, null, null, null, null, null, null, null, null, null));
    }

    private ChangeStreamIterable<?> changeStream() {
        return proxy(ChangeStreamIterable.class, new InvocationHandler() {
            private int startAfter = events.size();

            @Override
            public Object invoke(Object self, java.lang.reflect.Method method, Object[] args) {
                return switch (method.getName()) {
                    case "batchSize", "maxAwaitTime" -> self;
                    case "startAfter" -> {
                        startAfter = ((BsonDocument) args[0]).getInt32("event").getValue();
                        yield self;
                    }
                    case "cursor" -> {
                        onOpen.run();
                        yield cursor(List.copyOf(events.subList(startAfter, events.size())));
                    }
                    default -> throw new AssertionError(method);
                };
            }
        });
    }

    private MongoChangeStreamCursor<?> cursor(List<ChangeStreamDocument<Document>> readableEvents) {
        var documents = readableEvents.iterator();
        CountDownLatch closed = new CountDownLatch(1);
        // The worker that opens a cursor closes it last, after it recorded its position. A pause may close it too, or not
        Thread worker = Thread.currentThread();
        return proxy(MongoChangeStreamCursor.class, (self, method, args) -> switch (method.getName()) {
            case "tryNext" -> {
                if (documents.hasNext()) {
                    yield documents.next();
                }
                closed.await();
                yield null;
            }
            case "getResumeToken" -> null;
            case "close" -> {
                closed.countDown();
                if (Thread.currentThread() == worker) {
                    firstWorkerClosedItsCursor.countDown();
                }
                yield null;
            }
            default -> throw new AssertionError(method);
        });
    }

    private static BsonDocument token(int event) {
        return new BsonDocument("event", new BsonInt32(event));
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
