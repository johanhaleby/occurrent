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
import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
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
class SpringMongoSubscriptionModelHistoryLostOriginTest {

    private static final String SUBSCRIPTION_ID = "origin-of-286";
    private static final int CHANGE_STREAM_HISTORY_LOST = 286;

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private CommandLog commands;
    private SpringMongoSubscriptionModel subscriptionModel;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("originof286"));
        mongoClient = MongoClients.create(connectionString);
        MongoDatabase database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        String eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new SpringMongoSubscriptionModel(new MongoTemplate(subscriberClient, database.getName()),
                SpringMongoSubscriptionModelConfig.withConfig(eventCollection, TimeRepresentation.RFC_3339_STRING)
                        .restartSubscriptionsOnChangeStreamHistoryLost(true).retryStrategy(RetryStrategy.fixed(Duration.ofMillis(50))));
        EventStoreConfig config = new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, database.getName())))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        eventStore = new SpringMongoEventStore(new MongoTemplate(mongoClient, database.getName()), config);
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
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
        write(event("b"));
        AtomicBoolean listenerThrew = new AtomicBoolean();
        subscriptionModel.addQuietPositionListener(subscriptionId -> {
            if (listenerThrew.compareAndSet(false, true)) {
                throw changeStreamHistoryLost();
            }
            return null;
        });
        int openedBefore = commands.changeStreamsOpened().size();

        // When the subscription restarts from the checkpoint and its listener throws 286 once
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(captured), cloudEvent -> delivered.add(cloudEvent.getId()));
        await().atMost(Duration.ofSeconds(10)).untilTrue(listenerThrew);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(delivered).as("the events delivered after the listener threw" + observations(delivered, openedBefore)).contains("b"));
        letARetryLoopShowItself();

        // Then the event written after the checkpoint is delivered once, and the subscription never reopened at the present
        assertThat(delivered).as("the events delivered, the one of the checkpoint among them if the subscription reopened at its time" + observations(delivered, openedBefore)).containsExactly("a", "b");
        List<BsonDocument> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        BsonDocument resumeToken = ((MongoResumeTokenCheckpoint) captured).resumeToken;
        assertThat(opened).as("the change streams opened by the restart" + observations(delivered, openedBefore)).isNotEmpty()
                .allSatisfy(stage -> assertThat(stage).containsEntry("startAfter", resumeToken).doesNotContainKey("startAtOperationTime"));
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
    }

    @Test
    void a_resume_token_checkpoint_with_a_null_resume_token_is_refused_by_the_subscribe_call_without_opening_a_change_stream() {
        assertThatAFixedCheckpointWithoutAPayloadIsRefusedByTheSubscribeCall(new MongoResumeTokenCheckpoint(null));
    }

    @Test
    void an_operation_time_checkpoint_with_a_null_operation_time_is_refused_by_the_subscribe_call_without_opening_a_change_stream() {
        assertThatAFixedCheckpointWithoutAPayloadIsRefusedByTheSubscribeCall(new MongoOperationTimeCheckpoint(null));
    }

    @Test
    void a_resume_token_checkpoint_with_a_null_resume_token_that_is_resolved_later_ends_the_start_with_a_refusal_the_waiter_gets_and_is_asked_once() {
        assertThatADynamicCheckpointWithoutAPayloadEndsTheStartWithARefusalTheWaiterGets(new MongoResumeTokenCheckpoint(null));
    }

    @Test
    void an_operation_time_checkpoint_with_a_null_operation_time_that_is_resolved_later_ends_the_start_with_a_refusal_the_waiter_gets_and_is_asked_once() {
        assertThatADynamicCheckpointWithoutAPayloadEndsTheStartWithARefusalTheWaiterGets(new MongoOperationTimeCheckpoint(null));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_checkpoint_string_with_a_null_operation_time_is_refused_without_opening_a_change_stream(boolean dynamic) {
        StartAt answered = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        AtomicInteger asked = new AtomicInteger();
        StartAt startAt = dynamic ? StartAt.dynamic(ctx -> {
            asked.incrementAndGet();
            return answered;
        }) : answered;

        Throwable refusal = catchThrowable(() -> {
            Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, startAt, event -> {});
            if (dynamic) {
                subscription.waitUntilStarted(Duration.ofSeconds(30));
            }
        });

        assertThat(commands.changeStreamsOpened()).as("change streams opened").isEmpty();
        assertThat(refusal).isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(((UnsupportedStartAtException) refusal).startAt()).isSameAs(answered);
        assertThat(asked).hasValue(dynamic ? 1 : 0);
    }

    @Test
    void a_refused_dynamic_resume_keeps_the_paused_position_and_delivers_the_event_written_during_the_pause() {
        List<String> delivered = new CopyOnWriteArrayList<>();
        deliverTheFirstEventAndCaptureItsCheckpoint(delivered);
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        write(event("b"));
        int openedBefore = commands.changeStreamsOpened().size();
        StartAt invalid = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));

        Subscription attempted = subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.dynamic(() -> invalid));
        Throwable refusal = catchThrowable(() -> attempted.waitUntilStarted(Duration.ofSeconds(10)));

        assertThat(refusal).isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(((UnsupportedStartAtException) refusal).startAt()).isSameAs(invalid);
        assertThat(subscriptionModel.isPaused(SUBSCRIPTION_ID)).as("the subscription after the refused resume").isTrue();
        assertThat(commands.changeStreamsOpened()).hasSize(openedBefore);
        assertThat(subscriptionModel.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(delivered).containsExactly("a", "b"));
    }

    private void assertThatAFixedCheckpointWithoutAPayloadIsRefusedByTheSubscribeCall(Checkpoint nullPayloadCheckpoint) {
        // Given an event written before the subscription starts, which only a position can reach
        List<String> delivered = new CopyOnWriteArrayList<>();
        write(event("a"));
        int openedBefore = commands.changeStreamsOpened().size();
        StartAt startAt = StartAt.checkpoint(nullPayloadCheckpoint);

        // When the subscription starts from a checkpoint that has a null payload, and another event is written
        Throwable thrownByStart = catchThrowable(() -> subscriptionModel.subscribe(SUBSCRIPTION_ID, startAt, cloudEvent -> delivered.add(cloudEvent.getId())));
        write(event("b"));
        letTheStartSettle();

        // Then the call is refused with the checkpoint, no change stream was opened, nothing was delivered and the id is not known
        assertThat(thrownByStart).as("thrown by subscribe" + observations(delivered, openedBefore)).isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(((UnsupportedStartAtException) thrownByStart).startAt()).isSameAs(startAt);
        assertThat(commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size())).as("the change streams opened" + observations(delivered, openedBefore)).isEmpty();
        assertThat(delivered).as("the events delivered" + observations(delivered, openedBefore)).isEmpty();
        assertThat(subscriptionModel.subscriptionIds()).as("the subscriptions known").doesNotContain(SUBSCRIPTION_ID);
        assertThat(subscriptionModel.isRunning(SUBSCRIPTION_ID)).as("running").isFalse();
    }

    private void assertThatADynamicCheckpointWithoutAPayloadEndsTheStartWithARefusalTheWaiterGets(Checkpoint nullPayloadCheckpoint) {
        // Given an event written before the subscription starts, which only a position can reach
        List<String> delivered = new CopyOnWriteArrayList<>();
        write(event("a"));
        int openedBefore = commands.changeStreamsOpened().size();
        StartAt answered = StartAt.checkpoint(nullPayloadCheckpoint);
        AtomicInteger asked = new AtomicInteger();

        // When the subscription starts from a position that is resolved later, and answers a checkpoint that has a null payload
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.dynamic(ctx -> {
            asked.incrementAndGet();
            return answered;
        }), cloudEvent -> delivered.add(cloudEvent.getId()));
        Throwable thrownToTheWaiter = catchThrowable(() -> subscription.waitUntilStarted(Duration.ofSeconds(30)));
        write(event("b"));
        letTheStartSettle();

        // Then the waiter gets the refusal, no change stream was opened, the start was not repeated and the subscription is gone
        assertThat(thrownToTheWaiter).as("thrown to the waiter" + observations(delivered, openedBefore)).isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(((UnsupportedStartAtException) thrownToTheWaiter).startAt()).isSameAs(answered);
        assertThat(commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size())).as("the change streams opened" + observations(delivered, openedBefore)).isEmpty();
        assertThat(delivered).as("the events delivered" + observations(delivered, openedBefore)).isEmpty();
        assertThat(asked).as("times the position was asked").hasValue(1);
        assertThat(subscriptionModel.isRunning(SUBSCRIPTION_ID)).as("running").isFalse();
        assertThat(subscriptionModel.subscriptionIds()).as("the subscriptions known").doesNotContain(SUBSCRIPTION_ID);
    }

    // Gives a start that is refused time to show a retry of it, which the 50 ms retry strategy would make several of
    private static void letTheStartSettle() {
        await().pollDelay(Duration.ofMillis(750)).atMost(Duration.ofSeconds(5)).until(() -> true);
    }

    private Checkpoint deliverTheFirstEventAndCaptureItsCheckpoint(List<String> delivered) {
        AtomicReference<Checkpoint> stored = new AtomicReference<>();
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.subscriptionModelDefault(), cloudEvent -> {
            stored.compareAndSet(null, CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent));
            delivered.add(cloudEvent.getId());
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        write(event("a"));
        await().atMost(Duration.ofSeconds(10)).until(() -> stored.get() != null);
        assertThat(stored.get()).as("the checkpoint stored for the first event").isInstanceOf(MongoResumeTokenCheckpoint.class);
        return stored.get();
    }

    // Gives a retry loop time to show itself
    private static void letARetryLoopShowItself() {
        await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);
    }

    private String observations(List<String> delivered, int openedBefore) {
        return "\nevents delivered: " + delivered
                + "\nchange streams opened since: " + commands.changeStreamsOpened().subList(Math.min(openedBefore, commands.changeStreamsOpened().size()), commands.changeStreamsOpened().size())
                + "\ncommands the server failed: " + commands.refusals();
    }

    private void write(CloudEvent event) {
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event));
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
