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
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.internal.OperationTimeLiveStart;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A subscription at a resume token MongoDB accepts as the stream opens and refuses with 280 once it reads an event,
 * since the token belongs to another collection, reopens at the time inside the token. When the history is lost at
 * that time before a document is read, which a fail point does to the {@code aggregate} of the reopen, the loss is
 * reported from the resume token the subscription opened at, since that is the position its owner handed it.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class SpringMongoSubscriptionModelResumeTokenRefusedHistoryLossTest {

    private static final String SUBSCRIPTION_ID = "refused-then-lost";
    private static final int CHANGE_STREAM_HISTORY_LOST = 286;
    private static final int CHANGE_STREAM_RESUME_TOKEN_NOT_FOUND = 280;
    private static final int TRANSIENT_ERROR = 2;

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private MongoClient mongoClient;
    private CommandLog commands;
    private MongoDatabase database;
    private String eventCollection;
    private SpringMongoSubscriptionModel subscriptionModel;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("resumetokenrefusedhistorylost"));
        commands = new CommandLog();
        mongoClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new SpringMongoSubscriptionModel(new MongoTemplate(mongoClient, database.getName()), SpringMongoSubscriptionModelConfig.withConfig(eventCollection, TimeRepresentation.RFC_3339_STRING)
                .restartSubscriptionsOnChangeStreamHistoryLost(false).retryStrategy(RetryStrategy.fixed(Duration.ofMillis(50))));
        eventStore = new SpringMongoEventStore(new MongoTemplate(mongoClient, database.getName()), new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, database.getName())))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build());
    }

    @AfterEach
    void shut_down() {
        FailPoint.off(mongoClient);
        subscriptionModel.shutdown();
        mongoClient.close();
    }

    @Test
    void a_history_loss_listener_is_asked_with_the_resume_token_the_subscription_opened_at_when_the_history_is_lost_at_the_time_inside_the_token_the_server_cannot_find() {
        // Given a listener that takes a subscription over, and a started subscription at a token of another collection
        List<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener(takingOver(asked));
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(ofAnotherCollection), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        FailPoint.failing(mongoClient, "aggregate", FailPoint.times(1), CHANGE_STREAM_HISTORY_LOST);

        // When an event is written, so the server refuses the token, and the history is lost at the time inside it
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event("refused")));

        // Then the listener is asked with the resume token, and takes the subscription over
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(asked).containsExactly(SUBSCRIPTION_ID + "@" + ofAnotherCollection.asString()));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(subscriptionModel.isPaused(SUBSCRIPTION_ID)).isTrue());
        // And the history was lost at the reopen that began at the time inside the token, not at one that sent the refused token again
        assertThat(commands.refusals()).containsSubsequence("getMore error " + CHANGE_STREAM_RESUME_TOKEN_NOT_FOUND, "aggregate error " + CHANGE_STREAM_HISTORY_LOST);
        assertReopenedAtTheTimeInsideTheRefusedToken(commands.changeStreamsOpened(), ofAnotherCollection);
    }

    @Test
    void the_refusal_names_the_resume_token_the_subscription_opened_at_when_the_history_is_lost_at_the_time_inside_the_token_the_server_cannot_find_and_restarts_are_off() {
        // Given a started subscription at a token of another collection, with no history loss listener
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(ofAnotherCollection), __ -> {
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        FailPoint.failing(mongoClient, "aggregate", FailPoint.times(1), CHANGE_STREAM_HISTORY_LOST);

        // When an event is written, so the server refuses the token, and the history is lost at the time inside it
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event("refused")));

        // Then the subscription is refused from the resume token
        AtomicReference<Throwable> refusal = new AtomicReference<>();
        await().atMost(Duration.ofSeconds(10)).until(() -> {
            refusal.set(catchThrowable(() -> subscription.waitUntilStarted(Duration.ofMillis(200))));
            return refusal.get() != null;
        });
        assertThat(refusal.get()).isInstanceOfSatisfying(UnsupportedStartAtException.class, refused -> assertAll(
                () -> assertThat(refused.startAt()).as("the position refused").isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class,
                        position -> assertThat(position.checkpoint.asString()).isEqualTo(ofAnotherCollection.asString())),
                () -> assertThat(refused).as("the refusal").hasMessageContaining("from " + ofAnotherCollection.asString())));
        // And the history was lost at the reopen that began at the time inside the token, not at one that sent the refused token again
        assertThat(commands.refusals()).containsSubsequence("getMore error " + CHANGE_STREAM_RESUME_TOKEN_NOT_FOUND, "aggregate error " + CHANGE_STREAM_HISTORY_LOST);
        assertReopenedAtTheTimeInsideTheRefusedToken(commands.changeStreamsOpened(), ofAnotherCollection);
    }

    @Test
    void a_history_loss_listener_is_asked_with_the_resume_token_the_subscription_opened_at_when_the_history_is_lost_after_a_pause_and_a_resume_at_a_dynamic_position_before_it_read_a_document_after_the_server_could_not_find_the_token() {
        // Given a listener that takes a subscription over, and a started subscription at a token of another collection
        List<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener(takingOver(asked));
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(ofAnotherCollection), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        // An error that is neither 280 nor 286, so every reopen fails before it reads anything, and each opens at the time inside the token again
        FailPoint.failing(mongoClient, "aggregate", FailPoint.ALWAYS_ON, TRANSIENT_ERROR);

        // When an event is written so the server cannot find the token, and the subscription is paused after a reopen at the time inside it failed
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event("refused")));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(commands.refusals()).containsSubsequence("getMore error " + CHANGE_STREAM_RESUME_TOKEN_NOT_FOUND, "aggregate error " + TRANSIENT_ERROR));
        List<BsonDocument> openedBeforeThePause = commands.changeStreamsOpened();
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        assertReopenedAtTheTimeInsideTheRefusedToken(openedBeforeThePause, ofAnotherCollection);
        // The history stays lost for every reopen from now on, since the paused run can still send a reopen it began before the pause
        FailPoint.failing(mongoClient, "aggregate", FailPoint.ALWAYS_ON, CHANGE_STREAM_HISTORY_LOST);
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(7))));

        // Then the listener is asked with the resume token the subscription opened at, and takes the subscription over
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(asked).containsExactly(SUBSCRIPTION_ID + "@" + ofAnotherCollection.asString()));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(subscriptionModel.isPaused(SUBSCRIPTION_ID)).isTrue());
    }

    @Test
    void a_history_loss_listener_is_asked_with_the_checkpoint_a_resume_gave_when_the_history_is_lost_after_a_resume_at_a_string_holding_the_time_inside_a_refused_resume_token() {
        // Given a listener that takes a subscription over, and a started subscription at a token of another collection
        List<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener(takingOver(asked));
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        // A checkpoint that is not a MongoOperationTimeCheckpoint and holds the time inside the token
        Checkpoint timeAsString = new StringBasedCheckpoint(OperationTimeLiveStart.format(requireNonNull(MongoCommons.clusterTimeOf(ofAnotherCollection))));
        assertThat(timeAsString).isNotInstanceOf(MongoOperationTimeCheckpoint.class);
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(ofAnotherCollection), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        // An error that is neither 280 nor 286, so every reopen fails before it reads anything, and each opens at the time inside the token again
        FailPoint.failing(mongoClient, "aggregate", FailPoint.ALWAYS_ON, TRANSIENT_ERROR);

        // When an event is written so the server cannot find the token, and the subscription is paused after a reopen at the time inside it failed
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event("refused")));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(commands.refusals()).containsSubsequence("getMore error " + CHANGE_STREAM_RESUME_TOKEN_NOT_FOUND, "aggregate error " + TRANSIENT_ERROR));
        List<BsonDocument> openedBeforeThePause = commands.changeStreamsOpened();
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        assertReopenedAtTheTimeInsideTheRefusedToken(openedBeforeThePause, ofAnotherCollection);
        // The history stays lost for every reopen from now on, since the paused run can still send a reopen it began before the pause
        FailPoint.failing(mongoClient, "aggregate", FailPoint.ALWAYS_ON, CHANGE_STREAM_HISTORY_LOST);
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.checkpoint(timeAsString));

        // Then the listener is asked with the checkpoint the resume opened at, not the token, since a resume at a position of its own opens at that position
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(asked).containsExactly(SUBSCRIPTION_ID + "@" + timeAsString.asString()));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(subscriptionModel.isPaused(SUBSCRIPTION_ID)).isTrue());
    }

    @Test
    void a_pause_returns_while_a_resume_at_a_checkpoint_that_waits_on_a_lock_reads_it_after_mongodb_refused_the_resume_token() {
        pauseWhileAResumeComparesAPositionThatWaitsOnALock(checkpoint -> StartAt.checkpoint(checkpoint));
    }

    @Test
    void a_pause_returns_while_a_resume_at_a_dynamic_position_that_answers_a_checkpoint_that_waits_on_a_lock_reads_it_after_mongodb_refused_the_resume_token() {
        pauseWhileAResumeComparesAPositionThatWaitsOnALock(checkpoint -> StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)));
    }

    private void pauseWhileAResumeComparesAPositionThatWaitsOnALock(Function<Checkpoint, StartAt> resumeAt) {
        // Given a started subscription at a token of another collection, and a checkpoint that holds the time inside the token
        // and, like application code that waits on a lock, waits on a latch the test holds when a thread that holds the run lock asks it for its string
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        CountDownLatch theLockTheApplicationWaitsOn = new CountDownLatch(1);
        CheckpointThatWaitsOnALock timeThatWaits = new CheckpointThatWaitsOnALock(OperationTimeLiveStart.format(requireNonNull(MongoCommons.clusterTimeOf(ofAnotherCollection))), theLockTheApplicationWaitsOn);
        assertThat(timeThatWaits).isNotInstanceOf(MongoOperationTimeCheckpoint.class);
        assertThat(subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(ofAnotherCollection), __ -> {
        }).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        // An error that is neither 280 nor 286, so the reopens fail before they read anything, and each opens at the time inside the token again
        FailPoint.failing(mongoClient, "aggregate", FailPoint.ALWAYS_ON, TRANSIENT_ERROR);
        // The server cannot find the token, so the model records it as refused, and a pause keeps that record
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event("refused")));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(commands.refusals()).contains("getMore error " + CHANGE_STREAM_RESUME_TOKEN_NOT_FOUND, "aggregate error " + TRANSIENT_ERROR));
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        FailPoint.off(mongoClient);
        timeThatWaits.waitOnTheLockFromNowOn();
        try {
            // When the subscription is resumed at the position, and is paused again while the reopen reads it
            Subscription resumed = subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, resumeAt.apply(timeThatWaits));
            CompletableFuture<Boolean> reopened = CompletableFuture.supplyAsync(() -> resumed.waitUntilStarted(Duration.ofSeconds(10)));
            // Until the checkpoint is asked for its string by the thread that holds the run lock, or the reopen is over without it
            await().atMost(Duration.ofSeconds(15)).until(() -> timeThatWaits.askedWhileTheRunLockWasHeld() || reopened.isDone());
            CompletableFuture<Void> paused = CompletableFuture.runAsync(() -> subscriptionModel.pauseSubscription(SUBSCRIPTION_ID));

            // Then the pause returns, and no thread that holds the run lock asked the checkpoint for its string
            assertAll(
                    () -> assertThat(paused).as("the pause returns while the resume's reopen reads the checkpoint").succeedsWithin(Duration.ofSeconds(5)),
                    () -> assertThat(timeThatWaits.askedWhileTheRunLockWasHeld()).as("the checkpoint was asked for its string by a thread that holds the run lock").isFalse());
        } finally {
            theLockTheApplicationWaitsOn.countDown();
        }
    }

    // Application code that waits on a lock when a thread that holds the run lock of a subscription asks it for its string
    private static final class CheckpointThatWaitsOnALock implements Checkpoint {
        private final String time;
        private final CountDownLatch theLockItWaitsOn;
        private volatile boolean waitingOnTheLock;
        private volatile boolean askedWhileTheRunLockWasHeld;

        CheckpointThatWaitsOnALock(String time, CountDownLatch theLockItWaitsOn) {
            this.time = time;
            this.theLockItWaitsOn = theLockItWaitsOn;
        }

        void waitOnTheLockFromNowOn() {
            waitingOnTheLock = true;
        }

        boolean askedWhileTheRunLockWasHeld() {
            return askedWhileTheRunLockWasHeld;
        }

        @Override
        public String asString() {
            if (waitingOnTheLock && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getClassName().endsWith("$InternalSubscription") && frame.getMethodName().equals("opened")))) {
                askedWhileTheRunLockWasHeld = true;
                try {
                    theLockItWaitsOn.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return time;
        }
    }

    // The first stream the subscription opened sent the token. Each one it opened after that, which the server refused, started at the time inside the token and sent no token.
    private static void assertReopenedAtTheTimeInsideTheRefusedToken(List<BsonDocument> changeStreamsOpened, Checkpoint refusedToken) {
        BsonTimestamp timeInsideTheToken = requireNonNull(MongoCommons.clusterTimeOf(refusedToken));
        int openedAtTheToken = -1;
        for (int i = 0; i < changeStreamsOpened.size() && openedAtTheToken < 0; i++) {
            if (changeStreamsOpened.get(i).containsKey("startAfter")) {
                openedAtTheToken = i;
            }
        }
        assertThat(openedAtTheToken).as("the stream that opened at the token").isGreaterThanOrEqualTo(0);
        List<BsonDocument> reopened = changeStreamsOpened.subList(openedAtTheToken + 1, changeStreamsOpened.size());
        assertThat(reopened).as("the streams opened after the token was refused").isNotEmpty().allSatisfy(stage -> assertAll(
                () -> assertThat(stage).as("startAfter").doesNotContainKey("startAfter"),
                () -> assertThat(stage).as("resumeAfter").doesNotContainKey("resumeAfter"),
                () -> assertThat(stage).as("startAtOperationTime").containsEntry("startAtOperationTime", timeInsideTheToken)));
    }

    private static HistoryLossListener takingOver(List<String> asked) {
        return new HistoryLossListener() {
            @Override
            public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
                asked.add(subscriptionId + "@" + lostFrom.asString());
                return HistoryLossHandling.takeOver(() -> {
                });
            }

            @Override
            public void restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, BooleanSupplier stillCurrent) {
            }
        };
    }

    // A token of a document inserted into another collection, read before any fail point is set
    private Checkpoint tokenOfAnotherCollection() {
        String other = "other-" + UUID.randomUUID();
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> raw = database.getCollection(other).watch().cursor()) {
            database.getCollection(other).insertOne(new Document("marker", 1));
            AtomicReference<ChangeStreamDocument<Document>> inserted = new AtomicReference<>();
            await().atMost(Duration.ofSeconds(20)).until(() -> {
                inserted.compareAndSet(null, raw.tryNext());
                return inserted.get() != null;
            });
            return new MongoResumeTokenCheckpoint(requireNonNull(inserted.get().getResumeToken()));
        }
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("Something")
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }
}
