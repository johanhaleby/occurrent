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
import org.awaitility.core.ConditionTimeoutException;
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
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A cancel, or a shutdown of a model that holds the subscription paused, releases the callers of {@code waitUntilStarted()}
 * of a subscription that has not started before it closes the cursor of the read of the present, since that close waits
 * for the server and the callers must not. The read is held in {@code tryNext()} and its close is held until the test lets
 * it return. A subscription that a {@code stop()} paused while its read of the present was in flight is held paused with
 * that read still open, since only a cancel closes it. A shutdown does so for every subscription before it closes any, so a close that stalls, or a
 * {@code cancelSubscription(..)} that throws, doesn't keep the callers of the subscriptions after it. A shutdown whose
 * {@code cancelSubscription(..)} throws still closes every run, cancels the question of a paused subscription for the
 * present, shuts the executor down and forgets every subscription, and then throws the failures.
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
    private volatile RuntimeException failureEveryCancelThrows;
    // One entry for each read of the present that is held, in the order they were opened, set once its cursor is closed
    private final List<AtomicBoolean> readsOfThePresentThatWereClosed = new CopyOnWriteArrayList<>();
    private final List<String> holdsThatTimedOut = new CopyOnWriteArrayList<>();
    private final AtomicInteger questionsForThePresent = new AtomicInteger();
    private final CountDownLatch theBusyThreadIsBusy = new CountDownLatch(1);
    private final CountDownLatch theBusyThreadMayReturn = new CountDownLatch(1);
    private final ExecutorService subscriptionExecutor = Executors.newCachedThreadPool();
    private final ThreadPoolExecutor twoThreads = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    private final ExecutorService threads = Executors.newCachedThreadPool();
    private MongoClient mongoClient;
    private MongoTemplate mongoTemplate;
    private SpringMongoSubscriptionModel model;

    @BeforeEach
    void create_the_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        mongoClient = MongoClients.create(connectionString);
        mongoTemplate = new MongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase())) {
            @Override
            public Document executeCommand(Document command) {
                if (MongoCommons.CURRENT_OPERATION_TIME_COMMAND.equals(command)) {
                    questionsForThePresent.incrementAndGet();
                    return new Document("ok", 1.0);
                }
                return super.executeCommand(command);
            }

            @Override
            public MongoDatabase getDb() {
                return databaseWhoseReadOfThePresentIsHeldWhenToldTo(super.getDb());
            }
        };
        model = modelRunningOn(subscriptionExecutor);
    }

    // The executor of a model that is given none is its own, and the model shuts it down
    private SpringMongoSubscriptionModel modelRunningOn(Executor executor) {
        SpringMongoSubscriptionModelConfig config = SpringMongoSubscriptionModelConfig.withConfig("events", TimeRepresentation.RFC_3339_STRING);
        return new SpringMongoSubscriptionModel(mongoTemplate, executor == null ? config : config.executor(executor)) {
            @Override
            public synchronized void cancelSubscription(String subscriptionId) {
                if (idsWhoseCancelThrows.contains(subscriptionId)) {
                    if (failureEveryCancelThrows != null) {
                        throw failureEveryCancelThrows;
                    }
                    throw new IllegalStateException(cancelThrowsOnPurpose(subscriptionId));
                }
                super.cancelSubscription(subscriptionId);
            }
        };
    }

    private static String cancelThrowsOnPurpose(String subscriptionId) {
        return "cancelSubscription(" + subscriptionId + ") throws on purpose";
    }

    @AfterEach
    void shut_down() {
        idsWhoseCancelThrows.clear();
        readOfThePresentMayReturn.countDown();
        closeOfTheReadMayReturn.countDown();
        theBusyThreadMayReturn.countDown();
        model.shutdown();
        threads.shutdownNow();
        subscriptionExecutor.shutdownNow();
        twoThreads.shutdownNow();
        mongoClient.close();
        assertThat(holdsThatTimedOut).as("holds of the read of the present that ran out of time instead of being let go by the test").isEmpty();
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
    void cancelling_a_subscription_that_a_stop_paused_while_it_reads_the_present_releases_its_waiting_caller_before_the_close_of_the_read_of_the_present_returns() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscribeWhileTheModelReadsThePresent(subscriptionId);
        Waiter waiter = startWaiting(subscribed);
        model.stop();
        assertThatStopPausedTheSubscriptionWithoutClosingItsRead(subscriptionId);

        // When
        Future<?> cancel = threads.submit(() -> model.cancelSubscription(subscriptionId));

        // Then
        assertThatTheWaiterWasReleasedWhileTheCloseIsHeld(waiter, cancel, "cancelSubscription()");
        closeOfTheReadMayReturn.countDown();
        cancel.get(10, TimeUnit.SECONDS);
    }

    @Test
    void shutting_down_a_model_that_holds_a_subscription_a_stop_paused_while_it_reads_the_present_releases_its_waiting_caller_before_the_close_of_the_read_of_the_present_returns() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscribeWhileTheModelReadsThePresent(subscriptionId);
        Waiter waiter = startWaiting(subscribed);
        model.stop();
        assertThatStopPausedTheSubscriptionWithoutClosingItsRead(subscriptionId);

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

    @Test
    void shutting_down_a_model_throws_the_failure_of_a_cancel_that_throws_with_the_failure_of_the_other_added_as_suppressed() throws Exception {
        // When
        ShutdownWhoseCancelsThrow shutdown = shutDownWhileCancellingEachOfTwoRunningSubscriptionsThrows();

        // Then
        assertThat(shutdown.thrown()).as("what shutdown() threw although cancelSubscription(..) threw for each of two running subscriptions").isInstanceOf(IllegalStateException.class);
        List<String> messages = Stream.concat(Stream.of(shutdown.thrown()), Stream.of(shutdown.thrown().getSuppressed())).map(Throwable::getMessage).toList();
        assertThat(messages).as("messages of what shutdown() threw, the first failure and the other one added as suppressed")
                .containsExactlyInAnyOrder(cancelThrowsOnPurpose(shutdown.subscriptionIds().get(0)), cancelThrowsOnPurpose(shutdown.subscriptionIds().get(1)));
    }

    @Test
    void shutting_down_a_model_throws_that_failure_and_forgets_every_subscription_when_cancelling_each_of_two_running_subscriptions_throws_the_same_failure() throws Exception {
        // Given
        RuntimeException sharedFailure = new IllegalStateException("cancelSubscription(..) throws the same failure on purpose");
        failureEveryCancelThrows = sharedFailure;

        // When
        ShutdownWhoseCancelsThrow shutdown = shutDownWhileCancellingEachOfTwoRunningSubscriptionsThrows();

        // Then
        assertThat(shutdown.thrown()).as("what shutdown() threw although cancelSubscription(..) threw the same failure for each of two running subscriptions").isSameAs(sharedFailure);
        assertThat(model.subscriptionIds()).as("subscriptions the model holds after shutdown() although cancelSubscription(..) threw the same failure for each").isEmpty();
    }

    @Test
    void shutting_down_a_model_closes_the_read_of_the_present_of_every_running_subscription_although_cancelling_each_throws() throws Exception {
        // When
        ShutdownWhoseCancelsThrow shutdown = shutDownWhileCancellingEachOfTwoRunningSubscriptionsThrows();

        // Then
        assertThat(shutdown.readsClosedByTheShutdown()).as("whether shutdown() closed each of the two reads of the present although cancelSubscription(..) threw for each").containsExactly(true, true);
    }

    @Test
    void shutting_down_a_model_that_makes_its_own_executor_shuts_the_executor_down_although_cancelling_a_running_subscription_throws() throws Exception {
        // Given
        model = modelRunningOn(null);

        // When
        shutDownWhileCancellingEachOfTwoRunningSubscriptionsThrows();

        // Then
        assertThat(SpringMongoSubscriptionModel.isShutDown(model.executor)).as("executor the model made, shut down by shutdown() although cancelSubscription(..) threw").isTrue();
    }

    @Test
    void shutting_down_a_model_forgets_every_subscription_although_cancelling_each_of_two_running_subscriptions_throws() throws Exception {
        // When
        shutDownWhileCancellingEachOfTwoRunningSubscriptionsThrows();

        // Then
        assertThat(model.subscriptionIds()).as("subscriptions the model holds after shutdown() although cancelSubscription(..) threw for each").isEmpty();
    }

    @Test
    void shutting_down_a_model_never_asks_for_the_present_of_a_paused_subscription_whose_question_waits_for_an_executor_thread_although_cancelling_a_running_subscription_throws() throws Exception {
        // Given
        model = modelRunningOn(twoThreads);
        String failingSubscriptionId = UUID.randomUUID().toString();
        subscribeWhileTheModelReadsThePresent(failingSubscriptionId);
        idsWhoseCancelThrows.add(failingSubscriptionId);
        occupyTheOtherThreadOfTheExecutor();
        subscribePaused(UUID.randomUUID().toString());
        closeOfTheReadMayReturn.countDown();

        // When
        Future<?> shutdown = threads.submit(model::shutdown);
        await().atMost(10, TimeUnit.SECONDS).until(() -> shutdown.isDone() || readsOfThePresentThatWereClosed.get(0).get());
        int questionsAskedWhileNoThreadIsFree = questionsForThePresent.get();
        readOfThePresentMayReturn.countDown();
        theBusyThreadMayReturn.countDown();
        // The two tasks that finish are the one that held the other thread and the question of the paused subscription
        await().atMost(10, TimeUnit.SECONDS).until(() -> twoThreads.getCompletedTaskCount() >= 2);

        // Then
        assertThat(questionsForThePresent.get()).as("questions for the present asked once a thread was free, after shutdown() although cancelSubscription(..) threw").isEqualTo(questionsAskedWhileNoThreadIsFree);
    }

    private record ShutdownWhoseCancelsThrow(List<String> subscriptionIds, List<Boolean> readsClosedByTheShutdown, Throwable thrown) {
    }

    // The cancel of both throws, so what happens doesn't depend on which of the two the model cancels first. The reads
    // are let go once shutdown() has closed them, so the shutdown doesn't wait for a thread that is held in a read.
    // Whether they were closed is read within the time the shutdown waits for a thread held in a read, since it then
    // interrupts the thread and the run closes its own read, and that isn't what is tested.
    private ShutdownWhoseCancelsThrow shutDownWhileCancellingEachOfTwoRunningSubscriptionsThrows() throws Exception {
        List<String> subscriptionIds = List.of(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        for (String subscriptionId : subscriptionIds) {
            subscribeWhileTheModelReadsThePresent(subscriptionId);
            idsWhoseCancelThrows.add(subscriptionId);
        }
        closeOfTheReadMayReturn.countDown();

        Future<?> shutdown = threads.submit(model::shutdown);
        try {
            await().atMost(3, TimeUnit.SECONDS).until(() -> readsOfThePresentThatWereClosed.stream().allMatch(AtomicBoolean::get));
        } catch (ConditionTimeoutException readsAreNotClosed) {
            // Reported by what the test asserts about the reads
        }
        List<Boolean> readsClosedByTheShutdown = readsOfThePresentThatWereClosed.stream().map(AtomicBoolean::get).toList();
        readOfThePresentMayReturn.countDown();

        try {
            shutdown.get(10, TimeUnit.SECONDS);
            return new ShutdownWhoseCancelsThrow(subscriptionIds, readsClosedByTheShutdown, null);
        } catch (ExecutionException e) {
            return new ShutdownWhoseCancelsThrow(subscriptionIds, readsClosedByTheShutdown, e.getCause());
        }
    }

    // The subscription that reads the present holds one thread of the two, and this task the other
    private void occupyTheOtherThreadOfTheExecutor() throws InterruptedException {
        twoThreads.execute(() -> {
            theBusyThreadIsBusy.countDown();
            try {
                theBusyThreadMayReturn.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(theBusyThreadIsBusy.await(10, TimeUnit.SECONDS)).as("task holding the other thread of the executor").isTrue();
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
        try {
            // Ends at once when what closes is done without having reached the close, rather than after the wait
            await().atMost(10, TimeUnit.SECONDS).until(() -> closingTheReadOfThePresent.getCount() == 0 || closing.isDone());
        } catch (ConditionTimeoutException neitherReachedTheCloseNorDone) {
            // Reported by the assertion below
        }
        assertThat(closingTheReadOfThePresent.getCount()).as(whatCloses + " reaching the close of the read of the present, done: " + closing.isDone()).isZero();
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

    // Without this a stop() that left the subscription running lets the test pass through the running path
    private void assertThatStopPausedTheSubscriptionWithoutClosingItsRead(String subscriptionId) {
        assertThat(model.isPaused(subscriptionId)).as("subscription paused by stop()").isTrue();
        assertThat(closingTheReadOfThePresent.getCount()).as("close of the read of the present entered by stop()").isEqualTo(1);
    }

    private MongoChangeStreamCursor<?> cursorHeldInReadAndClose(MongoChangeStreamCursor<?> cursor) {
        AtomicBoolean closed = new AtomicBoolean();
        readsOfThePresentThatWereClosed.add(closed);
        return (MongoChangeStreamCursor<?>) Proxy.newProxyInstance(MongoChangeStreamCursor.class.getClassLoader(), new Class<?>[]{MongoChangeStreamCursor.class}, (proxy, method, args) -> {
            if (method.getName().equals("tryNext")) {
                readingThePresent.release();
                recordIfTheHoldTimedOut("tryNext()", readOfThePresentMayReturn.await(30, TimeUnit.SECONDS));
            } else if (method.getName().equals("close")) {
                closed.set(true);
                closingTheReadOfThePresent.countDown();
                recordIfTheHoldTimedOut("close()", closeOfTheReadMayReturn.await(30, TimeUnit.SECONDS));
            }
            return invoke(cursor, method, args);
        });
    }

    // A hold that ends by its time running out was never let go by the test, and returning as if it had been would hide that
    private void recordIfTheHoldTimedOut(String heldCall, boolean letGoByTheTest) {
        if (!letGoByTheTest) {
            holdsThatTimedOut.add(heldCall);
        }
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }
}
