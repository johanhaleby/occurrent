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
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A shutdown() cancels every subscription while it holds the model's monitor, and a cancel takes the subscription out
 * before it closes it, so a second shutdown() that waits for the first finds nothing left to cancel and closes no change
 * stream a second time.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class NativeMongoSubscriptionModelConcurrentShutdownTest {

    private static final String SHUTDOWN_THREAD = "the-test-shuts-down-";
    private static final Duration STARTS_WITHIN = Duration.ofSeconds(10);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    // For each change stream cursor that a shutdown() closed, how many times a shutdown() closed it
    private final Map<Object, Integer> closesByAShutdown = Collections.synchronizedMap(new IdentityHashMap<>());
    private final AtomicBoolean holdTheNextCloseByAShutdown = new AtomicBoolean();
    private final CountDownLatch aCloseByAShutdownIsHeld = new CountDownLatch(1);
    private final CountDownLatch theCloseMayGoOn = new CountDownLatch(1);
    private final ExecutorService subscriptionExecutor = Executors.newCachedThreadPool();
    private MongoClient mongoClient;
    private NativeMongoSubscriptionModel model;

    @BeforeEach
    void create_the_model() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("concurrentshutdown"));
        mongoClient = MongoClients.create(connectionString);
        MongoDatabase database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        MongoCollection<Document> events = database.getCollection("events-" + UUID.randomUUID());
        model = new NativeMongoSubscriptionModel(database, collectionWhoseChangeStreamClosesAreCounted(events), TimeRepresentation.RFC_3339_STRING, subscriptionExecutor, RetryStrategy.none());
    }

    @AfterEach
    void shut_down() {
        theCloseMayGoOn.countDown();
        model.shutdown();
        subscriptionExecutor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void two_concurrent_shutdowns_close_the_change_stream_of_each_subscription_once() throws InterruptedException {
        // Given two running subscriptions, and a close of a change stream by a shutdown that is held until the test lets it go
        assertThat(model.subscribe("first", StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).as("the first subscription started").isTrue();
        assertThat(model.subscribe("second", StartAt.now(), __ -> {
        }).waitUntilStarted(STARTS_WITHIN)).as("the second subscription started").isTrue();
        holdTheNextCloseByAShutdown.set(true);

        // When a shutdown starts, and a second one starts while the first is held in a close
        CompletableFuture<Void> firstShutdown = new CompletableFuture<>();
        startAShutdownOnAThreadOfItsOwn(1, firstShutdown);
        assertThat(aCloseByAShutdownIsHeld.await(10, TimeUnit.SECONDS)).as("the first shutdown closed a change stream within 10 seconds").isTrue();
        CompletableFuture<Void> secondShutdown = new CompletableFuture<>();
        Thread second = startAShutdownOnAThreadOfItsOwn(2, secondShutdown);
        await().atMost(Duration.ofSeconds(10)).until(() -> second.getState() == Thread.State.BLOCKED || second.getState() == Thread.State.WAITING || secondShutdown.isDone());
        theCloseMayGoOn.countDown();

        // Then both return, and each change stream a shutdown closed was closed by one of them, once
        assertThat(firstShutdown).as("the first shutdown()").succeedsWithin(STARTS_WITHIN);
        assertThat(secondShutdown).as("the second shutdown()").succeedsWithin(STARTS_WITHIN);
        assertThat(closesByAShutdown).as("for each change stream a shutdown closed, how many times a shutdown closed it").hasSizeGreaterThanOrEqualTo(2).allSatisfy((cursor, closes) -> assertThat(closes).isOne());
    }

    private Thread startAShutdownOnAThreadOfItsOwn(int which, CompletableFuture<Void> done) {
        Thread thread = new Thread(() -> {
            try {
                model.shutdown();
                done.complete(null);
            } catch (Throwable t) {
                done.completeExceptionally(t);
            }
        }, SHUTDOWN_THREAD + which);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionWhoseChangeStreamClosesAreCounted(MongoCollection<Document> collection) {
        return (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
            Object result = invoke(collection, method, args);
            return result instanceof ChangeStreamIterable<?> changeStream ? changeStreamWhoseClosesAreCounted(changeStream) : result;
        });
    }

    private ChangeStreamIterable<?> changeStreamWhoseClosesAreCounted(ChangeStreamIterable<?> changeStream) {
        return (ChangeStreamIterable<?>) Proxy.newProxyInstance(ChangeStreamIterable.class.getClassLoader(), new Class<?>[]{ChangeStreamIterable.class}, (proxy, method, args) -> {
            Object result = invoke(changeStream, method, args);
            if (result instanceof MongoChangeStreamCursor<?> cursor) {
                return cursorWhoseClosesAreCounted(cursor);
            }
            return result instanceof ChangeStreamIterable<?> next ? changeStreamWhoseClosesAreCounted(next) : result;
        });
    }

    private MongoChangeStreamCursor<?> cursorWhoseClosesAreCounted(MongoChangeStreamCursor<?> cursor) {
        return (MongoChangeStreamCursor<?>) Proxy.newProxyInstance(MongoChangeStreamCursor.class.getClassLoader(), new Class<?>[]{MongoChangeStreamCursor.class}, (proxy, method, args) -> {
            if (method.getName().equals("close") && Thread.currentThread().getName().startsWith(SHUTDOWN_THREAD)) {
                closesByAShutdown.merge(proxy, 1, Integer::sum);
                if (holdTheNextCloseByAShutdown.compareAndSet(true, false)) {
                    aCloseByAShutdownIsHeld.countDown();
                    theCloseMayGoOn.await(30, TimeUnit.SECONDS);
                }
            }
            return invoke(cursor, method, args);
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
