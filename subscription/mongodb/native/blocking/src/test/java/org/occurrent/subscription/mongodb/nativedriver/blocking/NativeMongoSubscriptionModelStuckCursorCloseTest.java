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

import com.mongodb.ConnectionString;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

/**
 * Closing a change stream cursor waits for the server. A pause, a cancel and a stop of one subscription must not keep a
 * call for another subscription waiting while that close is held, and a close that returns late must leave a run
 * resumed meanwhile alone. A second shutdown does wait for the close of the first.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class NativeMongoSubscriptionModelStuckCursorCloseTest {

    private static final Duration HOW_LONG_A_CALL_MAY_TAKE = Duration.ofSeconds(5);
    private static final Duration HOW_LONG_SETUP_MAY_TAKE = Duration.ofSeconds(10);
    private static final Duration HOW_LONG_A_SHUTDOWN_IS_WATCHED = Duration.ofSeconds(2);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final AtomicBoolean holdTheCloseOfTheNextCursor = new AtomicBoolean();
    private final AtomicBoolean theHeldCloseThrows = new AtomicBoolean();
    // Only the close that this thread makes is held, never the one the run makes of its own cursor on its way out
    private final AtomicReference<Thread> threadWhoseCloseIsHeld = new AtomicReference<>();
    private final CountDownLatch closeEntered = new CountDownLatch(1);
    private final CountDownLatch closeMayReturn = new CountDownLatch(1);
    // One entry for each cursor the model opens, in the order they were opened, set once close() is called on it
    private final List<AtomicBoolean> cursorsClosed = new CopyOnWriteArrayList<>();
    private final List<String> holdsThatTimedOut = new CopyOnWriteArrayList<>();
    private final ExecutorService subscriptionExecutor = Executors.newCachedThreadPool();
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private MongoClient mongoClient;
    private MongoEventStore eventStore;
    private NativeMongoSubscriptionModel model;

    @BeforeEach
    void create_the_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        String databaseName = requireNonNull(connectionString.getDatabase());
        String collectionName = requireNonNull(connectionString.getCollection());
        MongoDatabase database = mongoClient.getDatabase(databaseName);
        eventStore = new MongoEventStore(mongoClient, databaseName, collectionName, new EventStoreConfig(TimeRepresentation.RFC_3339_STRING));
        model = new NativeMongoSubscriptionModel(database, collectionWithACursorWhoseCloseCanBeHeld(database.getCollection(collectionName)),
                TimeRepresentation.RFC_3339_STRING, subscriptionExecutor, NativeMongoSubscriptionModelConfig.withConfig());
    }

    @AfterEach
    void shut_down() {
        closeMayReturn.countDown();
        model.shutdown();
        threads.shutdownNow();
        subscriptionExecutor.shutdownNow();
        mongoClient.close();
        assertThat(holdsThatTimedOut).as("holds of a cursor that ran out of time instead of being let go by the test").isEmpty();
    }

    @Test
    void a_pause_whose_cursor_close_is_held_does_not_keep_calls_for_another_subscription_waiting() throws Exception {
        // Given
        String held = UUID.randomUUID().toString();
        String other = UUID.randomUUID().toString();
        subscribeWithACursorWhoseCloseIsHeld(held);
        Future<?> pause = onTheThreadWhoseCloseIsHeld(() -> model.pauseSubscription(held));
        assertThatTheCloseIsHeld(pause);

        // When
        Future<Set<String>> callsForTheOther = subscribeCancelAndList(other);

        // Then
        assertThat(callsForTheOther).as("subscribe, cancel and subscriptionIds() for another subscription while the pause closes its cursor")
                .succeedsWithin(HOW_LONG_A_CALL_MAY_TAKE)
                .isEqualTo(Set.of(held));
        closeMayReturn.countDown();
        assertThat(pause).as("the pause once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
        assertThat(model.isPaused(held)).as("subscription paused").isTrue();
    }

    @Test
    void a_cancel_whose_cursor_close_is_held_does_not_keep_calls_for_another_subscription_waiting() throws Exception {
        // Given
        String held = UUID.randomUUID().toString();
        String other = UUID.randomUUID().toString();
        subscribeWithACursorWhoseCloseIsHeld(held);
        Future<?> cancel = onTheThreadWhoseCloseIsHeld(() -> model.cancelSubscription(held));
        assertThatTheCloseIsHeld(cancel);

        // When
        Future<Set<String>> callsForTheOther = subscribeCancelAndList(other);

        // Then
        assertThat(callsForTheOther).as("subscribe, cancel and subscriptionIds() for another subscription while the cancel closes its cursor")
                .succeedsWithin(HOW_LONG_A_CALL_MAY_TAKE)
                .isEqualTo(Set.of());
        closeMayReturn.countDown();
        assertThat(cancel).as("the cancel once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
    }

    @Test
    void a_stop_whose_cursor_close_is_held_does_not_keep_calls_for_another_subscription_waiting() throws Exception {
        // Given
        String held = UUID.randomUUID().toString();
        String other = UUID.randomUUID().toString();
        subscribeWithACursorWhoseCloseIsHeld(held);
        Future<?> stop = onTheThreadWhoseCloseIsHeld(() -> model.stop());
        assertThatTheCloseIsHeld(stop);

        // When
        Future<Set<String>> callsForTheOther = subscribeCancelAndList(other);

        // Then
        assertThat(callsForTheOther).as("subscribe, cancel and subscriptionIds() for another subscription while the stop closes a cursor")
                .succeedsWithin(HOW_LONG_A_CALL_MAY_TAKE)
                .isEqualTo(Set.of(held));
        closeMayReturn.countDown();
        assertThat(stop).as("the stop once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
        assertThat(model.isPaused(held)).as("subscription paused by the stop").isTrue();
    }

    @Test
    void a_second_shutdown_does_not_return_while_the_first_still_closes_a_cursor() throws Exception {
        // Given
        subscribeWithACursorWhoseCloseIsHeld(UUID.randomUUID().toString());
        Future<?> firstShutdown = onTheThreadWhoseCloseIsHeld(() -> model.shutdown());
        assertThatTheCloseIsHeld(firstShutdown);
        CountDownLatch secondShutdownCalled = new CountDownLatch(1);
        CountDownLatch secondShutdownReturned = new CountDownLatch(1);

        // When
        Future<?> secondShutdown = threads.submit(() -> {
            secondShutdownCalled.countDown();
            model.shutdown();
            secondShutdownReturned.countDown();
        });

        // Then
        assertThat(secondShutdownCalled.await(HOW_LONG_SETUP_MAY_TAKE.toSeconds(), TimeUnit.SECONDS)).as("second shutdown called").isTrue();
        assertThat(secondShutdownReturned.await(HOW_LONG_A_SHUTDOWN_IS_WATCHED.toSeconds(), TimeUnit.SECONDS))
                .as("second shutdown returned while the close of the first is held").isFalse();
        closeMayReturn.countDown();
        assertThat(firstShutdown).as("the first shutdown once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
        assertThat(secondShutdown).as("the second shutdown once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
    }

    @Test
    void a_pause_and_a_cancel_of_another_subscription_are_answered_while_a_shutdown_still_closes_a_cursor() throws Exception {
        // Given
        String held = UUID.randomUUID().toString();
        String other = UUID.randomUUID().toString();
        subscribeWithACursorWhoseCloseIsHeld(held);
        assertThat(model.subscribe(other, StartAt.now(), __ -> {
        }).waitUntilStarted(HOW_LONG_SETUP_MAY_TAKE)).as("other subscription started").isTrue();
        Future<?> shutdown = onTheThreadWhoseCloseIsHeld(() -> model.shutdown());
        assertThatTheCloseIsHeld(shutdown);

        // When
        Future<?> pause = threads.submit(() -> model.pauseSubscription(other));
        Future<?> cancel = threads.submit(() -> model.cancelSubscription(other));

        // Then
        assertThat(pause).as("pause of another subscription while the shutdown closes a cursor")
                .failsWithin(HOW_LONG_A_CALL_MAY_TAKE)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(IllegalStateException.class);
        assertThat(cancel).as("cancel of another subscription while the shutdown closes a cursor").succeedsWithin(HOW_LONG_A_CALL_MAY_TAKE);
        assertThat(shutdown.isDone()).as("shutdown returned although the close of the cursor is held").isFalse();
        closeMayReturn.countDown();
        assertThat(shutdown).as("the shutdown once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
    }

    @Test
    void a_resume_while_the_pause_still_closes_its_cursor_keeps_delivering_once_that_close_returns() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
        subscribeWithACursorWhoseCloseIsHeld(subscriptionId, delivered::add);
        Future<?> pause = onTheThreadWhoseCloseIsHeld(() -> model.pauseSubscription(subscriptionId));
        assertThatTheCloseIsHeld(pause);

        // When
        Future<Subscription> resume = threads.submit(() -> model.resumeSubscription(subscriptionId));

        // Then
        assertThat(resume).as("resume while the pause closes the cursor of the previous run").succeedsWithin(HOW_LONG_A_CALL_MAY_TAKE);
        assertThat(resume.get().waitUntilStarted(HOW_LONG_SETUP_MAY_TAKE)).as("resumed run started").isTrue();
        closeMayReturn.countDown();
        assertThat(pause).as("the pause once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);

        String eventId = UUID.randomUUID().toString();
        write(eventId);
        await().atMost(HOW_LONG_SETUP_MAY_TAKE).untilAsserted(() -> assertThat(delivered).extracting(CloudEvent::getId).containsExactly(eventId));
        assertThat(model.isRunning(subscriptionId)).as("subscription running").isTrue();
        assertThat(cursorsClosed).as("cursors opened, one by the first run and one by the resumed run").hasSize(2);
        assertThat(cursorsClosed.get(1)).as("cursor of the resumed run closed").isFalse();
    }

    @Test
    void a_pause_whose_cursor_close_throws_still_leaves_the_subscription_paused() {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        theHeldCloseThrows.set(true);
        subscribeWithACursorWhoseCloseIsHeld(subscriptionId);
        threadWhoseCloseIsHeld.set(Thread.currentThread());

        // When
        assertThatCode(() -> model.pauseSubscription(subscriptionId)).doesNotThrowAnyException();

        // Then
        assertThat(closeEntered.getCount()).as("close that throws was called").isZero();
        assertThat(model.isPaused(subscriptionId)).as("subscription paused").isTrue();
    }

    private void subscribeWithACursorWhoseCloseIsHeld(String subscriptionId) {
        subscribeWithACursorWhoseCloseIsHeld(subscriptionId, __ -> {
        });
    }

    private void subscribeWithACursorWhoseCloseIsHeld(String subscriptionId, Consumer<CloudEvent> action) {
        holdTheCloseOfTheNextCursor.set(true);
        Subscription subscription = model.subscribe(subscriptionId, StartAt.now(), action);
        assertThat(subscription.waitUntilStarted(HOW_LONG_SETUP_MAY_TAKE)).as("subscription started").isTrue();
        assertThat(holdTheCloseOfTheNextCursor).as("cursor of the subscription still to be opened").isFalse();
    }

    private Future<?> onTheThreadWhoseCloseIsHeld(Runnable call) {
        return threads.submit(() -> {
            threadWhoseCloseIsHeld.set(Thread.currentThread());
            call.run();
        });
    }

    private void assertThatTheCloseIsHeld(Future<?> call) throws InterruptedException {
        assertThat(closeEntered.await(HOW_LONG_SETUP_MAY_TAKE.toSeconds(), TimeUnit.SECONDS)).as("close of the cursor entered").isTrue();
        assertThat(call.isDone()).as("call returned although the close of the cursor is held").isFalse();
    }

    // Every call takes the monitor of the model, so one that is held by the monitor never returns from here
    private Future<Set<String>> subscribeCancelAndList(String subscriptionId) {
        return threads.submit(() -> {
            model.subscribe(subscriptionId, StartAt.now(), __ -> {
            });
            model.cancelSubscription(subscriptionId);
            return model.subscriptionIds();
        });
    }

    private void write(String eventId) {
        CloudEvent event = CloudEventBuilder.v1()
                .withId(eventId)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("something-happened")
                .withTime(OffsetDateTime.now(ZoneOffset.UTC))
                .build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
    }

    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionWithACursorWhoseCloseCanBeHeld(MongoCollection<Document> collection) {
        return (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
            Object result = invoke(collection, method, args);
            return result instanceof ChangeStreamIterable<?> changeStream ? changeStreamWithACursorWhoseCloseCanBeHeld(changeStream) : result;
        });
    }

    private ChangeStreamIterable<?> changeStreamWithACursorWhoseCloseCanBeHeld(ChangeStreamIterable<?> changeStream) {
        return (ChangeStreamIterable<?>) Proxy.newProxyInstance(ChangeStreamIterable.class.getClassLoader(), new Class<?>[]{ChangeStreamIterable.class}, (proxy, method, args) -> {
            Object result = invoke(changeStream, method, args);
            if (result instanceof MongoChangeStreamCursor<?> cursor) {
                return cursorWhoseCloseCanBeHeld(cursor, holdTheCloseOfTheNextCursor.compareAndSet(true, false));
            }
            return result instanceof ChangeStreamIterable<?> next ? changeStreamWithACursorWhoseCloseCanBeHeld(next) : result;
        });
    }

    private MongoChangeStreamCursor<?> cursorWhoseCloseCanBeHeld(MongoChangeStreamCursor<?> cursor, boolean holdable) {
        AtomicBoolean closed = new AtomicBoolean();
        cursorsClosed.add(closed);
        return (MongoChangeStreamCursor<?>) Proxy.newProxyInstance(MongoChangeStreamCursor.class.getClassLoader(), new Class<?>[]{MongoChangeStreamCursor.class}, (proxy, method, args) -> {
            if (method.getName().equals("close")) {
                closed.set(true);
                if (holdable && Thread.currentThread() == threadWhoseCloseIsHeld.get()) {
                    closeEntered.countDown();
                    if (theHeldCloseThrows.get()) {
                        invoke(cursor, method, args);
                        throw new IllegalStateException("close() of the cursor throws on purpose");
                    }
                    if (!closeMayReturn.await(30, TimeUnit.SECONDS)) {
                        holdsThatTimedOut.add("close()");
                    }
                }
            }
            Object result = invoke(cursor, method, args);
            // The run closes its own cursor once it sees it was closed. Keeping its read from returning until the call under
            // test is inside close() makes that call, not the run, the one whose close is held
            if (holdable && method.getName().equals("tryNext") && threadWhoseCloseIsHeld.get() != null) {
                closeEntered.await(HOW_LONG_SETUP_MAY_TAKE.toSeconds(), TimeUnit.SECONDS);
            }
            return result;
        });
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
