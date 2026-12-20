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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.time.temporal.ChronoUnit.MILLIS;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Error 286 (ChangeStreamHistoryLost) means the history of a change stream is lost only when the cursor of that change
 * stream raised it. One a quiet-position listener threw says nothing about the history of the subscription, so with
 * {@code restartSubscriptionsOnChangeStreamHistoryLost} on, the subscription reopens at the position it had instead of
 * at the present, which would skip the events MongoDB still holds.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorMongoSubscriptionModelHistoryLostOriginTest {

    private static final String SUBSCRIPTION_ID = "origin-of-286";
    private static final int CHANGE_STREAM_HISTORY_LOST = 286;

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private String databaseName;
    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private CommandLog commands;
    private ReactorMongoSubscriptionModel subscriptionModel;
    private ReactorMongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("originof286"));
        databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        String eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, databaseName), eventCollection, TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS)).restartSubscriptionsOnChangeStreamHistoryLost(true));
        EventStoreConfig config = new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        eventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(mongoClient, databaseName), config);
    }

    @AfterEach
    void shut_down() {
        subscriptionModel.shutdown();
        subscriberClient.close();
        mongoClient.close();
    }

    @Test
    void error_286_thrown_by_a_quiet_position_listener_is_not_taken_for_the_history_of_the_subscription_being_lost_so_the_retry_reopens_after_the_checkpoint_and_delivers_the_event_written_after_it() {
        // Given a checkpoint of a delivered event, and an event written after it while the subscription is cancelled
        List<String> delivered = new CopyOnWriteArrayList<>();
        Checkpoint captured = deliverTheFirstEventAndCaptureItsCheckpoint(delivered);
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        write(event("b"));
        awaitThatTheServerClockHasPassedTheSecondOfTheLastWrite();
        AtomicBoolean listenerThrew = new AtomicBoolean();
        subscriptionModel.addQuietPositionListener(subscriptionId -> listenerThrew.compareAndSet(false, true) ? Mono.error(changeStreamHistoryLost()) : Mono.empty());
        int openedBefore = commands.changeStreamsOpened().size();

        // When the subscription restarts from the checkpoint and its listener throws 286 once
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(captured), cloudEvent -> {
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        await().atMost(Duration.ofSeconds(10)).untilTrue(listenerThrew);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(delivered).as("the events delivered after the listener threw" + observations(delivered, openedBefore)).contains("b"));
        letARetryLoopShowItself();

        // Then the event written after the checkpoint is delivered once, and the subscription never reopened at the present
        assertThat(delivered).as("the events delivered, the one of the checkpoint among them if the subscription reopened at its time" + observations(delivered, openedBefore)).containsExactly("a", "b");
        List<CommandLog.Sent> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        BsonDocument resumeToken = ((MongoResumeTokenCheckpoint) captured).resumeToken;
        assertThat(opened).as("the change streams opened by the restart" + observations(delivered, openedBefore)).isNotEmpty()
                .allSatisfy(sent -> assertThat(sent.changeStreamStage()).containsEntry("startAfter", resumeToken).doesNotContainKey("startAtOperationTime"));
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
    }

    private Checkpoint deliverTheFirstEventAndCaptureItsCheckpoint(List<String> delivered) {
        AtomicReference<Checkpoint> stored = new AtomicReference<>();
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.subscriptionModelDefault(), cloudEvent -> {
            stored.compareAndSet(null, CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent));
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        write(event("a"));
        await().atMost(Duration.ofSeconds(10)).until(() -> stored.get() != null);
        assertThat(stored.get()).as("the checkpoint stored for the first event").isInstanceOf(MongoResumeTokenCheckpoint.class);
        return stored.get();
    }

    // The model takes the present from the clock of the server, which counts whole seconds, so a restart at the present that begins in the second of the last write would still include it
    private void awaitThatTheServerClockHasPassedTheSecondOfTheLastWrite() {
        long secondOfTheWrite = serverClockSecond();
        await().atMost(Duration.ofSeconds(10)).until(() -> serverClockSecond() > secondOfTheWrite);
    }

    private long serverClockSecond() {
        Document hello = Mono.from(mongoClient.getDatabase("admin").runCommand(new Document("hello", 1))).block(Duration.ofSeconds(10));
        return requireNonNull(hello).getDate("localTime").getTime() / 1000;
    }

    // Gives a retry loop time to show itself
    private static void letARetryLoopShowItself() {
        await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);
    }

    private String observations(List<String> delivered, int openedBefore) {
        return "\nevents delivered: " + delivered
                + "\nstages opened since: " + commands.changeStreamsOpened().subList(Math.min(openedBefore, commands.changeStreamsOpened().size()), commands.changeStreamsOpened().size()).stream().map(opened -> opened.changeStreamStage().toJson()).toList();
    }

    private void write(CloudEvent event) {
        eventStore.write("stream-" + UUID.randomUUID(), Flux.just(event)).block(Duration.ofSeconds(10));
    }

    private static MongoCommandException changeStreamHistoryLost() {
        BsonDocument response = new BsonDocument("ok", new BsonInt32(0))
                .append("code", new BsonInt32(CHANGE_STREAM_HISTORY_LOST))
                .append("errmsg", new BsonString("ChangeStreamHistoryLost thrown by a listener, not by the change stream"));
        return new MongoCommandException(response, new ServerAddress());
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("Something")
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }
}
