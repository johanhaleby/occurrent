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

package org.occurrent.subscription.mongodb.spring.blocking;

import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.Document;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.springframework.data.mongodb.core.MongoTemplate;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;

class SpringMongoSubscriptionModelResumeRefusalTest {
    private static final String ID = "reader";
    private static final Duration START_TIMEOUT = Duration.ofSeconds(5);
    private final List<ChangeStreamDocument<Document>> events = new ArrayList<>();
    private final CountDownLatch firstCursorClosed = new CountDownLatch(2);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_refused_resume_leaves_the_paused_subscription_at_its_previous_position(boolean dynamic) throws InterruptedException {
        try (var executor = Executors.newCachedThreadPool()) {
            SpringMongoSubscriptionModel model = createModel(executor);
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
            SpringMongoSubscriptionModel model = createModel(executor);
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
                await(firstCursorClosed, "first cursor closed by the pause and the worker");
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
            SpringMongoSubscriptionModel model = createModel(executor);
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
                        await(firstCursorClosed, "old worker finished recording its position");
                    }
                    returnInvalidPosition.countDown();
                    assertRefused(attempted, invalid);
                }
                assertThat(model.isPaused(ID)).isTrue();
                if (actionReturns == ActionReturns.AFTER_REFUSAL) {
                    finishAction.countDown();
                    await(firstCursorClosed, "old worker finished recording its position");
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

    private SpringMongoSubscriptionModel createModel(ExecutorService executor) {
        MongoCollection<?> collection = proxy(MongoCollection.class, (self, method, args) -> switch (method.getName()) {
            case "watch" -> changeStream();
            default -> throw new AssertionError(method);
        });
        MongoDatabase database = proxy(MongoDatabase.class, (self, method, args) -> switch (method.getName()) {
            case "runCommand" -> new Document("ok", 1);
            case "getCollection" -> collection;
            default -> throw new AssertionError(method);
        });
        MongoClient client = proxy(MongoClient.class, (self, method, args) -> switch (method.getName()) {
            case "getDatabase" -> database;
            default -> throw new AssertionError(method);
        });
        MongoTemplate template = new MongoTemplate(client, "events");
        return new SpringMongoSubscriptionModel(template,
                SpringMongoSubscriptionModelConfig.withConfig("events", TimeRepresentation.RFC_3339_STRING).executor(executor));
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
                    case "cursor" -> cursor(List.copyOf(events.subList(startAfter, events.size())));
                    default -> throw new AssertionError(method);
                };
            }
        });
    }

    private MongoChangeStreamCursor<?> cursor(List<ChangeStreamDocument<Document>> readableEvents) {
        var documents = readableEvents.iterator();
        CountDownLatch closed = new CountDownLatch(1);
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
                firstCursorClosed.countDown();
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
