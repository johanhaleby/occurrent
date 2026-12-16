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

package org.occurrent.subscription.blocking.durable.catchup;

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
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A catch-up {@code start(true)} over a {@link NativeMongoSubscriptionModel} throws a start the native model refused
 * after the resume of a subscription had returned its handle, as the native model's own {@code start(true)} does. The
 * server here gives no position at the present, which the native model finds only as the resumed change stream opens.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupStartThrowsAStartTheNativeModelRefusedMongoTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final AtomicBoolean noPositionAtThePresent = new AtomicBoolean();
    private final AtomicInteger readsOfThePresent = new AtomicInteger();
    private MongoClient mongoClient;
    private ExecutorService executor;
    private NativeMongoSubscriptionModel liveDelegate;
    private StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        String databaseName = requireNonNull(connectionString.getDatabase());
        String collectionName = requireNonNull(connectionString.getCollection());
        MongoDatabase database = mongoClient.getDatabase(databaseName);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        MongoEventStore eventStore = new MongoEventStore(mongoClient, databaseName, collectionName, eventStoreConfig);
        executor = Executors.newCachedThreadPool();
        liveDelegate = new NativeMongoSubscriptionModel(databaseWithoutOperationTimeWhileFlagged(database), collectionWithoutAPositionAtThePresentWhileFlagged(database.getCollection(collectionName)),
                TimeRepresentation.RFC_3339_STRING, executor, RetryStrategy.fixed(Duration.ofMillis(100)));
        catchup = new StreamCatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void shutdown() {
        if (catchup != null) {
            catchup.shutdown();
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        if (mongoClient != null) {
            mongoClient.close();
        }
    }

    @Test
    void a_start_true_throws_the_refusal_of_a_subscription_at_the_present_that_mongodb_gives_no_position_for_once_the_resume_has_returned() {
        // Given a stopped model, a server that gives no position at the present, and a subscription at the present made
        // through the model, which the native model holds paused and refuses only once the change stream of a resume
        // of it opens, after that resume has returned its handle
        noPositionAtThePresent.set(true);
        catchup.stop();
        String subscriptionId = UUID.randomUUID().toString();
        catchup.subscribe(subscriptionId, StartAt.now(), event -> {
        });
        assertThat(liveDelegate.isPaused(subscriptionId)).as("whether the native model holds the subscription paused before the start").isTrue();

        // When
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> catchup.start(true));

        // Then
        assertThat(start).as("the start(true) that resumes the subscription").failsWithin(Duration.ofSeconds(20))
                .withThrowableOfType(ExecutionException.class)
                .satisfies(thrown -> assertThat(thrown.getCause()).as("what start(true) threw")
                        .isInstanceOf(UnsupportedStartAtException.class)
                        .hasMessageContaining("MongoDB gave neither an operation time nor a change stream position")
                        .hasMessageContaining(subscriptionId));
        assertThat(readsOfThePresent.get()).as("the reads of the change stream that record the present").isPositive();
    }

    // Answers the question for the operation time without one while the flag is set, as a server that doesn't send it
    private MongoDatabase databaseWithoutOperationTimeWhileFlagged(MongoDatabase database) {
        return proxy(MongoDatabase.class, database, (method, args) ->
                method.getName().equals("runCommand") && noPositionAtThePresent.get() && args != null && List.of(args).contains(MongoCommons.CURRENT_OPERATION_TIME_COMMAND)
                        ? new Document("ok", 1.0) : null);
    }

    // Answers the read of the present, the change stream with an empty pipeline, with no event and no resume token while
    // the flag is set. Every other change stream is the real one
    @SuppressWarnings("unchecked")
    private MongoCollection<Document> collectionWithoutAPositionAtThePresentWhileFlagged(MongoCollection<Document> collection) {
        return proxy(MongoCollection.class, collection, (method, args) -> {
            if (method.getName().equals("watch") && noPositionAtThePresent.get() && args != null && args.length > 0 && args[0] instanceof List<?> pipeline && pipeline.isEmpty()) {
                readsOfThePresent.incrementAndGet();
                return emptyReadOfThePresent();
            }
            return null;
        });
    }

    // An iterable whose every configuring call answers itself, and whose cursor reads no event and no resume token
    private ChangeStreamIterable<?> emptyReadOfThePresent() {
        MongoChangeStreamCursor<?> cursor = (MongoChangeStreamCursor<?>) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{MongoChangeStreamCursor.class},
                (self, method, args) -> switch (method.getName()) {
                    case "hasNext" -> false;
                    case "hashCode" -> System.identityHashCode(self);
                    case "equals" -> self == args[0];
                    case "toString" -> "an empty read of the present";
                    default -> null;
                });
        return (ChangeStreamIterable<?>) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ChangeStreamIterable.class},
                (self, method, args) -> {
                    if (method.getName().equals("cursor")) {
                        return cursor;
                    }
                    if (method.getReturnType().isInstance(self)) {
                        return self;
                    }
                    return switch (method.getName()) {
                        case "hashCode" -> System.identityHashCode(self);
                        case "equals" -> self == args[0];
                        case "toString" -> "an empty read of the present";
                        default -> throw new UnsupportedOperationException(method.getName());
                    };
                });
    }

    // The answer of onCall replaces the delegate's call when it isn't null
    @SuppressWarnings("unchecked")
    private <T> T proxy(Class<T> type, T delegate, CallBeforeTheDelegate onCall) {
        InvocationHandler handler = (ignored, method, args) -> {
            Object answer = onCall.call(method, args);
            if (answer != null) {
                return answer;
            }
            try {
                return method.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        };
        return (T) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{type}, handler);
    }

    @FunctionalInterface
    private interface CallBeforeTheDelegate {
        Object call(Method method, Object[] args);
    }
}
