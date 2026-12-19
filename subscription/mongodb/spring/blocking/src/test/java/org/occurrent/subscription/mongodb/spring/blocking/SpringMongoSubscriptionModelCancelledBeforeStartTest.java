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
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every caller of {@code waitUntilStarted()} returns once the subscription it waits on is cancelled, or the model shut
 * down, before the subscription started. It throws an {@code IllegalStateException}. A handle of a subscription that
 * had started keeps answering true.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoSubscriptionModelCancelledBeforeStartTest {

    private static final Duration HOW_LONG_A_CALLER_MAY_WAIT = Duration.ofSeconds(5);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final CountDownLatch presentIsAnswered = new CountDownLatch(1);
    private final AtomicBoolean holdTheNextPresent = new AtomicBoolean();
    private final CountDownLatch askedWhereThePresentIs = new CountDownLatch(1);
    private final CountDownLatch cursorIsOpened =new CountDownLatch(1);
    private final CountDownLatch openingTheCursor = new CountDownLatch(1);
    private final AtomicBoolean holdTheNextCursor = new AtomicBoolean();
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
                if (holdTheNextPresent.compareAndSet(true, false)) {
                    askedWhereThePresentIs.countDown();
                    try {
                        presentIsAnswered.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.executeCommand(command);
            }

            @Override
            public MongoDatabase getDb() {
                return databaseWhoseCursorsOpenWhenToldTo(super.getDb());
            }
        };
        model = new SpringMongoSubscriptionModel(mongoTemplate, SpringMongoSubscriptionModelConfig.withConfig("events", TimeRepresentation.RFC_3339_STRING).executor(subscriptionExecutor));
    }

    @AfterEach
    void shut_down() {
        presentIsAnswered.countDown();
        cursorIsOpened.countDown();
        model.shutdown();
        threads.shutdownNow();
        subscriptionExecutor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void a_subscription_and_its_resume_both_stop_waiting_when_the_subscription_is_cancelled_while_the_resumed_run_waits_for_the_present() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscribeOnAStoppedModelWhileTheModelIsAskedWhereThePresentIs(subscriptionId);
        Subscription resumed = model.resumeSubscription(subscriptionId);

        // When
        model.cancelSubscription(subscriptionId);

        // Then
        assertThatWaitingEndsWithIllegalStateException(subscribed, "the handle subscribe returned");
        assertThatWaitingEndsWithIllegalStateException(resumed, "the handle resume returned");
    }

    @Test
    void a_subscription_that_was_never_resumed_stops_waiting_when_it_is_cancelled() {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        model.stop();
        Subscription subscribed = model.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
        });

        // When
        model.cancelSubscription(subscriptionId);

        // Then
        assertThatWaitingEndsWithIllegalStateException(subscribed, "the handle subscribe returned");
    }

    @Test
    void a_started_subscription_keeps_answering_true_and_the_resume_of_its_cancelled_pause_stops_waiting() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = model.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
        });
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("subscription started").isTrue();
        model.pauseSubscription(subscriptionId);
        holdTheNextCursor.set(true);
        Subscription resumed = model.resumeSubscription(subscriptionId);
        assertThat(openingTheCursor.await(10, TimeUnit.SECONDS)).as("resumed run opening its change stream").isTrue();

        // When
        model.cancelSubscription(subscriptionId);

        // Then
        assertThat(subscribed.waitUntilStarted(HOW_LONG_A_CALLER_MAY_WAIT)).as("the handle subscribe returned, of a subscription that had started").isTrue();
        assertThatWaitingEndsWithIllegalStateException(resumed, "the handle resume returned");
    }

    @Test
    void a_subscription_and_its_resume_both_stop_waiting_when_the_model_shuts_down_while_the_resumed_run_waits_for_the_present() throws Exception {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        Subscription subscribed = subscribeOnAStoppedModelWhileTheModelIsAskedWhereThePresentIs(subscriptionId);
        Subscription resumed = model.resumeSubscription(subscriptionId);

        // When
        Future<?> shutdown = threads.submit(model::shutdown);

        // Then
        assertThatWaitingEndsWithIllegalStateException(subscribed, "the handle subscribe returned");
        assertThatWaitingEndsWithIllegalStateException(resumed, "the handle resume returned");
        presentIsAnswered.countDown();
        shutdown.get(10, TimeUnit.SECONDS);
    }

    private Subscription subscribeOnAStoppedModelWhileTheModelIsAskedWhereThePresentIs(String subscriptionId) throws InterruptedException {
        model.stop();
        holdTheNextPresent.set(true);
        Subscription subscribed = model.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
        });
        assertThat(askedWhereThePresentIs.await(10, TimeUnit.SECONDS)).as("model asking MongoDB where the present is").isTrue();
        return subscribed;
    }

    private void assertThatWaitingEndsWithIllegalStateException(Subscription subscription, String which) {
        Future<Object> waiting = threads.submit(() -> {
            try {
                subscription.waitUntilStarted();
                return "returned without throwing";
            } catch (RuntimeException e) {
                return e;
            }
        });
        Object whatHappened;
        try {
            whatHappened = waiting.get(HOW_LONG_A_CALLER_MAY_WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            waiting.cancel(true);
            whatHappened = "still waiting after " + HOW_LONG_A_CALLER_MAY_WAIT.toSeconds() + " seconds";
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        assertThat(whatHappened).as("what waitUntilStarted() did on " + which).isInstanceOf(IllegalStateException.class);
        assertThat(((IllegalStateException) whatHappened).getMessage()).as("message of " + which).contains("cancelled before it started");
    }

    private MongoDatabase databaseWhoseCursorsOpenWhenToldTo(MongoDatabase database) {
        return (MongoDatabase) Proxy.newProxyInstance(MongoDatabase.class.getClassLoader(), new Class<?>[]{MongoDatabase.class}, (proxy, method, args) -> {
            Object result = invoke(database, method, args);
            return method.getName().equals("getCollection") && result instanceof MongoCollection ? collectionWhoseCursorOpensWhenToldTo((MongoCollection<?>) result) : result;
        });
    }

    private MongoCollection<?> collectionWhoseCursorOpensWhenToldTo(MongoCollection<?> collection) {
        return (MongoCollection<?>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, (proxy, method, args) -> {
            Object result = invoke(collection, method, args);
            return method.getName().equals("watch") && result instanceof ChangeStreamIterable ? changeStreamWhoseCursorOpensWhenToldTo((ChangeStreamIterable<?>) result) : result;
        });
    }

    private ChangeStreamIterable<?> changeStreamWhoseCursorOpensWhenToldTo(ChangeStreamIterable<?> changeStream) {
        return (ChangeStreamIterable<?>) Proxy.newProxyInstance(ChangeStreamIterable.class.getClassLoader(), new Class<?>[]{ChangeStreamIterable.class}, (proxy, method, args) -> {
            if (method.getName().equals("cursor") && holdTheNextCursor.compareAndSet(true, false)) {
                openingTheCursor.countDown();
                cursorIsOpened.await(30, TimeUnit.SECONDS);
            }
            Object result = invoke(changeStream, method, args);
            return result instanceof ChangeStreamIterable ? changeStreamWhoseCursorOpensWhenToldTo((ChangeStreamIterable<?>) result) : result;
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
