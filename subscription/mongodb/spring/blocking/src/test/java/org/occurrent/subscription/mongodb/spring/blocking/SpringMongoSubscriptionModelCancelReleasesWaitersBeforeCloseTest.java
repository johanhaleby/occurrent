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
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A cancel, or a shutdown of a model that holds the subscription paused, releases the callers of {@code waitUntilStarted()}
 * of a subscription that has not started before it closes the cursor of the read of the present, since that close waits
 * for the server and the callers must not. The read is held in {@code tryNext()} and its close is held until the test lets
 * it return. A shutdown does so for every subscription before it closes any, so a close that stalls, or a
 * {@code cancelSubscription(..)} that throws, doesn't keep the callers of the subscriptions after it.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoSubscriptionModelCancelReleasesWaitersBeforeCloseTest {

    private static final Duration HOW_LONG_A_CALLER_MAY_WAIT = Duration.ofSeconds(5);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final AtomicBoolean holdTheNextReadOfThePresent = new AtomicBoolean();
    private final Semaphore readingThePresent = new Semaphore(0);
    private final CountDownLatch readOfThePresentMayReturn = new CountDownLatch(1);
    private final CountDownLatch closingTheReadOfThePresent = new CountDownLatch(1);
    private final CountDownLatch closeOfTheReadMayReturn = new CountDownLatch(1);
    private final Set<String> idsWhoseCancelThrows = ConcurrentHashMap.newKeySet();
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
            public Document executeCommand(Document command) {
                return MongoCommons.CURRENT_OPERATION_TIME_COMMAND.equals(command) ? new Document("ok", 1.0) : super.executeCommand(command);
            }

            @Override
            public MongoDatabase getDb() {
                return databaseWhoseReadOfThePresentIsHeldWhenToldTo(super.getDb());
            }
        };
        model = new SpringMongoSubscriptionModel(mongoTemplate, SpringMongoSubscriptionModelConfig.withConfig("events", TimeRepresentation.RFC_3339_STRING).executor(subscriptionExecutor)) {
            @Override
            public synchronized void cancelSubscription(String subscriptionId) {
                if (idsWhoseCancelThrows.contains(subscriptionId)) {
                    throw new IllegalStateException("cancelSubscription(" + subscriptionId + ") throws on purpose");
                }
                super.cancelSubscription(subscriptionId);
            }
        };
    }

    @AfterEach
    void shut_down() {
        idsWhoseCancelThrows.clear();
        readOfThePresentMayReturn.countDown();
        closeOfTheReadMayReturn.countDown();
        model.shutdown();
        threads.shutdownNow();
        subscriptionExecutor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void cancelling_a_subscription_that_has_not_started_releases_its_waiting_caller_before_the_close_of_the_read_of_the_present_returns() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscribeWhileTheModelReadsThePresent(subscriptionId);
        Waiter waiter = startWaiting(subscribed);

        // When
        Future<?> cancel = threads.submit(() -> model.cancelSubscription(subscriptionId));

        // Then
        assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(waiter, cancel, "cancelSubscription()");
        closeOfTheReadMayReturn.countDown();
        cancel.get(10, TimeUnit.SECONDS);
    }

    @Test
    void cancelling_a_subscription_that_a_stopped_model_holds_paused_releases_its_waiting_caller_before_the_close_of_the_read_of_the_present_returns() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        model.stop();
        Subscription subscribed = subscribeWhileTheModelReadsThePresent(subscriptionId);
        Waiter waiter = startWaiting(subscribed);

        // When
        Future<?> cancel = threads.submit(() -> model.cancelSubscription(subscriptionId));

        // Then
        assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(waiter, cancel, "cancelSubscription()");
        closeOfTheReadMayReturn.countDown();
        cancel.get(10, TimeUnit.SECONDS);
    }

    @Test
    void shutting_down_a_model_that_holds_a_subscription_paused_releases_its_waiting_caller_before_the_close_of_the_read_of_the_present_returns() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        model.stop();
        Subscription subscribed = subscribeWhileTheModelReadsThePresent(subscriptionId);
        Waiter waiter = startWaiting(subscribed);

        // When
        Future<?> shutdown = threads.submit(model::shutdown);

        // Then
        assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(waiter, shutdown, "shutdown()");
        closeOfTheReadMayReturn.countDown();
        shutdown.get(10, TimeUnit.SECONDS);
    }

    @Test
    void shutting_down_a_model_releases_the_waiting_caller_of_a_paused_subscription_before_the_close_of_the_read_of_a_running_subscription_returns() throws Exception {
        // Given
        subscribeWhileTheModelReadsThePresent(UUID.randomUUID().toString());
        Subscription paused = subscribePaused(UUID.randomUUID().toString());
        Waiter waiter = startWaiting(paused);

        // When
        Future<?> shutdown = threads.submit(model::shutdown);

        // Then
        assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(waiter, shutdown, "shutdown()");
        closeOfTheReadMayReturn.countDown();
        shutdown.get(10, TimeUnit.SECONDS);
    }

    @Test
    void shutting_down_a_model_releases_the_waiting_callers_of_every_subscription_that_has_not_started_before_the_first_close_of_a_read_of_the_present_returns() throws Exception {
        // Given
        Subscription first = subscribeWhileTheModelReadsThePresent(UUID.randomUUID().toString());
        Subscription second = subscribeWhileTheModelReadsThePresent(UUID.randomUUID().toString());
        Waiter firstWaiter = startWaiting(first);
        Waiter secondWaiter = startWaiting(second);

        // When
        Future<?> shutdown = threads.submit(model::shutdown);

        // Then
        assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(firstWaiter, shutdown, "shutdown()");
        assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(secondWaiter, shutdown, "shutdown()");
        closeOfTheReadMayReturn.countDown();
        shutdown.get(10, TimeUnit.SECONDS);
    }

    @Test
    void shutting_down_a_model_releases_the_waiting_caller_of_a_paused_subscription_although_cancelling_a_running_subscription_throws() throws Exception {
        // Given
        String failingSubscriptionId = UUID.randomUUID().toString();
        model.subscribe(failingSubscriptionId, StartAt.now(), cloudEvent -> {
        });
        idsWhoseCancelThrows.add(failingSubscriptionId);
        Waiter waiter = startWaiting(subscribePaused(UUID.randomUUID().toString()));

        // When
        Future<?> shutdown = threads.submit(model::shutdown);

        // Then
        assertThatTheWaiterWasReleased(waiter, "cancelSubscription() of another subscription throws during shutdown()");
        await().atMost(10, TimeUnit.SECONDS).until(shutdown::isDone);
    }

    private Subscription subscribeWhileTheModelReadsThePresent(String subscriptionId) throws InterruptedException {
        holdTheNextReadOfThePresent.set(true);
        Subscription subscribed = model.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
        });
        assertThat(readingThePresent.tryAcquire(10, TimeUnit.SECONDS)).as("model reading the present from the change stream").isTrue();
        return subscribed;
    }

    private Subscription subscribePaused(String subscriptionId) {
        return model.subscribePaused(subscriptionId, null, StartAt.now(), cloudEvent -> {
        });
    }

    private record Waiter(Thread thread, Future<Object> outcome) {
    }

    // Returns once the caller is parked in the untimed waitUntilStarted()
    private Waiter startWaiting(Subscription subscription) {
        AtomicReference<Thread> thread = new AtomicReference<>();
        Future<Object> outcome = threads.submit(() -> {
            thread.set(Thread.currentThread());
            try {
                subscription.waitUntilStarted();
                return "returned without throwing";
            } catch (RuntimeException e) {
                return e;
            }
        });
        // The untimed overload waits for Duration.FOREVER, which parks the thread as timed
        await().atMost(10, TimeUnit.SECONDS).until(() -> thread.get() != null && (thread.get().getState() == Thread.State.WAITING || thread.get().getState() == Thread.State.TIMED_WAITING));
        return new Waiter(thread.get(), outcome);
    }

    private void assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(Waiter waiter, Future<?> closing, String whatCloses) throws InterruptedException {
        assertThat(closingTheReadOfThePresent.await(10, TimeUnit.SECONDS)).as(whatCloses + " reaching the close of the read of the present").isTrue();
        assertThatTheWaiterWasReleased(waiter, "the close of the read of the present is held by " + whatCloses);
        assertThat(closing.isDone()).as(whatCloses + " finished although the close of the read of the present is held, so the test did not hold the close").isFalse();
    }

    private void assertThatTheWaiterWasReleased(Waiter waiter, String whileWhat) {
        Object whatHappened;
        try {
            whatHappened = waiter.outcome().get(HOW_LONG_A_CALLER_MAY_WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            whatHappened = "still waiting in waitUntilStarted() after " + HOW_LONG_A_CALLER_MAY_WAIT.toSeconds() + " seconds, while " + whileWhat;
        } catch (InterruptedException | java.util.concurrent.ExecutionException e) {
            throw new AssertionError(e);
        }
        assertThat(whatHappened).as("what the caller waiting in waitUntilStarted() got while " + whileWhat).isInstanceOf(IllegalStateException.class);
        assertThat(((IllegalStateException) whatHappened).getMessage()).as("message of what the waiting caller got").contains("cancelled before it started");
    }

    private MongoDatabase databaseWhoseReadOfThePresentIsHeldWhenToldTo(MongoDatabase database) {
        return (MongoDatabase) Proxy.newProxyInstance(MongoDatabase.class.getClassLoader(), new Class<?>[]{MongoDatabase.class}, (proxy, method, args) -> {
            Object result = invoke(database, method, args);
            return method.getName().equals("getCollection") && result instanceof MongoCollection ? collectionWhoseReadOfThePresentIsHeldWhenToldTo((MongoCollection<?>) result) : result;
        });
    }

    private MongoCollection<?> collectionWhoseReadOfThePresentIsHeldWhenToldTo(MongoCollection<?> collection) {
        return (MongoCollection<?>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
            Object result = invoke(collection, method, args);
            return method.getName().equals("watch") && result instanceof ChangeStreamIterable ? changeStreamWhoseCursorIsHeldWhenToldTo((ChangeStreamIterable<?>) result) : result;
        });
    }

    private ChangeStreamIterable<?> changeStreamWhoseCursorIsHeldWhenToldTo(ChangeStreamIterable<?> changeStream) {
        return (ChangeStreamIterable<?>) Proxy.newProxyInstance(ChangeStreamIterable.class.getClassLoader(), new Class<?>[]{ChangeStreamIterable.class}, (proxy, method, args) -> {
            Object result = invoke(changeStream, method, args);
            if (method.getName().equals("cursor") && holdTheNextReadOfThePresent.compareAndSet(true, false)) {
                return cursorHeldInReadAndClose((MongoChangeStreamCursor<?>) result);
            }
            return result instanceof ChangeStreamIterable ? changeStreamWhoseCursorIsHeldWhenToldTo((ChangeStreamIterable<?>) result) : result;
        });
    }

    private MongoChangeStreamCursor<?> cursorHeldInReadAndClose(MongoChangeStreamCursor<?> cursor) {
        return (MongoChangeStreamCursor<?>) Proxy.newProxyInstance(MongoChangeStreamCursor.class.getClassLoader(), new Class<?>[]{MongoChangeStreamCursor.class}, (proxy, method, args) -> {
            if (method.getName().equals("tryNext")) {
                readingThePresent.release();
                readOfThePresentMayReturn.await(30, TimeUnit.SECONDS);
            } else if (method.getName().equals("close")) {
                closingTheReadOfThePresent.countDown();
                closeOfTheReadMayReturn.await(30, TimeUnit.SECONDS);
            }
            return invoke(cursor, method, args);
        });
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
