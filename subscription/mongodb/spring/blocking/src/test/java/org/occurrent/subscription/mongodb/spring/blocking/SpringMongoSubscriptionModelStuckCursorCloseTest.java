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

import com.mongodb.ConnectionString;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Closing a change stream cursor waits for the server. A pause and a cancel of one subscription must not keep a call for
 * another subscription waiting while that close is held. A shutdown does wait for the close of an earlier cancel or an
 * earlier shutdown.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoSubscriptionModelStuckCursorCloseTest {

    private static final Duration HOW_LONG_A_CALL_MAY_TAKE = Duration.ofSeconds(5);
    private static final Duration HOW_LONG_SETUP_MAY_TAKE = Duration.ofSeconds(10);
    private static final Duration HOW_LONG_A_SHUTDOWN_IS_WATCHED = Duration.ofSeconds(2);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final AtomicBoolean holdTheCloseOfTheNextCursor = new AtomicBoolean();
    // Only the close that this thread makes is held, never the one the run makes of its own cursor on its way out
    private final AtomicReference<Thread> threadWhoseCloseIsHeld = new AtomicReference<>();
    private final CountDownLatch closeEntered = new CountDownLatch(1);
    private final CountDownLatch closeMayReturn = new CountDownLatch(1);
    private final List<String> holdsThatTimedOut = new CopyOnWriteArrayList<>();
    private final ExecutorService subscriptionExecutor = Executors.newCachedThreadPool();
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private MongoClient mongoClient;
    private SpringMongoSubscriptionModel model;

    @BeforeEach
    void create_the_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        mongoClient = MongoClients.create(connectionString);
        MongoTemplate mongoTemplate = new MongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase())) {
            @Override
            public MongoDatabase getDb() {
                return databaseWithACursorWhoseCloseCanBeHeld(super.getDb());
            }
        };
        model = new SpringMongoSubscriptionModel(mongoTemplate, SpringMongoSubscriptionModelConfig.withConfig("events", TimeRepresentation.RFC_3339_STRING)
                .executor(subscriptionExecutor));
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
    void a_shutdown_does_not_return_while_an_earlier_cancel_still_closes_a_cursor() throws Exception {
        // Given
        String held = UUID.randomUUID().toString();
        subscribeWithACursorWhoseCloseIsHeld(held);
        Future<?> cancel = onTheThreadWhoseCloseIsHeld(() -> model.cancelSubscription(held));
        assertThatTheCloseIsHeld(cancel);
        CountDownLatch shutdownCalled = new CountDownLatch(1);
        CountDownLatch shutdownReturned = new CountDownLatch(1);

        // When
        Future<?> shutdown = threads.submit(() -> {
            shutdownCalled.countDown();
            model.shutdown();
            shutdownReturned.countDown();
        });

        // Then
        assertThat(shutdownCalled.await(HOW_LONG_SETUP_MAY_TAKE.toSeconds(), TimeUnit.SECONDS)).as("shutdown called").isTrue();
        assertThat(shutdownReturned.await(HOW_LONG_A_SHUTDOWN_IS_WATCHED.toSeconds(), TimeUnit.SECONDS))
                .as("shutdown returned while the close of the cancel is held").isFalse();
        Future<Set<String>> idsWhileTheShutdownWaits = threads.submit(() -> model.subscriptionIds());
        assertThat(idsWhileTheShutdownWaits).as("subscriptionIds() while the shutdown waits for the close of the cancel")
                .succeedsWithin(HOW_LONG_A_CALL_MAY_TAKE)
                .isEqualTo(Set.of());
        closeMayReturn.countDown();
        assertThat(shutdown).as("the shutdown once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
        assertThat(cancel).as("the cancel once the close returned").succeedsWithin(HOW_LONG_SETUP_MAY_TAKE);
    }

    private void subscribeWithACursorWhoseCloseIsHeld(String subscriptionId) {
        holdTheCloseOfTheNextCursor.set(true);
        Subscription subscription = model.subscribe(subscriptionId, StartAt.now(), __ -> {
        });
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

    private MongoDatabase databaseWithACursorWhoseCloseCanBeHeld(MongoDatabase database) {
        return (MongoDatabase) Proxy.newProxyInstance(MongoDatabase.class.getClassLoader(), new Class<?>[]{MongoDatabase.class}, (proxy, method, args) -> {
            Object result = invoke(database, method, args);
            return result instanceof MongoCollection<?> collection ? collectionWithACursorWhoseCloseCanBeHeld(collection) : result;
        });
    }

    private MongoCollection<?> collectionWithACursorWhoseCloseCanBeHeld(MongoCollection<?> collection) {
        return (MongoCollection<?>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
            Object result = invoke(collection, method, args);
            return result instanceof ChangeStreamIterable<?> changeStream ? changeStreamWithACursorWhoseCloseCanBeHeld(changeStream) : result;
        });
    }

    private ChangeStreamIterable<?> changeStreamWithACursorWhoseCloseCanBeHeld(ChangeStreamIterable<?> changeStream) {
        return (ChangeStreamIterable<?>) Proxy.newProxyInstance(ChangeStreamIterable.class.getClassLoader(), new Class<?>[]{ChangeStreamIterable.class}, (proxy, method, args) -> {
            Object result = invoke(changeStream, method, args);
            if (result instanceof MongoChangeStreamCursor<?> cursor) {
                return holdTheCloseOfTheNextCursor.compareAndSet(true, false) ? cursorWhoseCloseIsHeld(cursor) : cursor;
            }
            return result instanceof ChangeStreamIterable<?> next ? changeStreamWithACursorWhoseCloseCanBeHeld(next) : result;
        });
    }

    private MongoChangeStreamCursor<?> cursorWhoseCloseIsHeld(MongoChangeStreamCursor<?> cursor) {
        return (MongoChangeStreamCursor<?>) Proxy.newProxyInstance(MongoChangeStreamCursor.class.getClassLoader(), new Class<?>[]{MongoChangeStreamCursor.class}, (proxy, method, args) -> {
            if (method.getName().equals("close") && Thread.currentThread() == threadWhoseCloseIsHeld.get()) {
                closeEntered.countDown();
                if (!closeMayReturn.await(30, TimeUnit.SECONDS)) {
                    holdsThatTimedOut.add("close()");
                }
            }
            Object result = invoke(cursor, method, args);
            // The run closes its own cursor once it sees it was closed. Keeping its read from returning until the call under
            // test is inside close() makes that call, not the run, the one whose close is held
            if (method.getName().equals("tryNext") && threadWhoseCloseIsHeld.get() != null) {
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
