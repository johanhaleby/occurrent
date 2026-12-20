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
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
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
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
class NativeMongoSubscriptionModelHistoryLostOriginTest {

    private static final String SUBSCRIPTION_ID = "origin-of-286";
    private static final int CHANGE_STREAM_HISTORY_LOST = 286;

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private MongoClient mongoClient;
    private CommandLog commands;
    private ExecutorService executor;
    private NativeMongoSubscriptionModel subscriptionModel;
    private MongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("originof286"));
        commands = new CommandLog();
        mongoClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        MongoDatabase database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        executor = Executors.newCachedThreadPool();
        String eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new NativeMongoSubscriptionModel(database, eventCollection, TimeRepresentation.RFC_3339_STRING, executor,
                NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(true).retryStrategy(RetryStrategy.fixed(Duration.ofMillis(50))));
        eventStore = new MongoEventStore(mongoClient, database, database.getCollection(eventCollection), new EventStoreConfig(TimeRepresentation.RFC_3339_STRING));
    }

    @AfterEach
    void shut_down() {
        FailPoint.off(mongoClient);
        subscriptionModel.shutdown();
        executor.shutdownNow();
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
    void error_286_thrown_by_a_custom_checkpoint_while_the_start_position_is_decoded_is_not_taken_for_the_history_of_the_subscription_being_lost_so_the_retry_reopens_after_the_checkpoint_and_delivers_the_event_written_after_it() {
        // Given the checkpoint of a delivered event, wrapped in a custom checkpoint, and an event written after it
        List<String> delivered = new CopyOnWriteArrayList<>();
        MongoResumeTokenCheckpoint captured = (MongoResumeTokenCheckpoint) deliverTheFirstEventAndCaptureItsCheckpoint(delivered);
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
        write(event("b"));
        delivered.clear();
        ThrowsOnDecode custom = new ThrowsOnDecode(captured);
        int openedBefore = commands.changeStreamsOpened().size();

        // When the subscription starts from it and its asString throws 286 once, while the start position is decoded
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(custom), cloudEvent -> delivered.add(cloudEvent.getId()));
        await().atMost(Duration.ofSeconds(10)).until(() -> custom.threw.get());
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(delivered).as("the events delivered after the checkpoint threw" + observations(delivered, openedBefore)).contains("b"));
        letARetryLoopShowItself();

        // Then the event written after the checkpoint is delivered once, and the subscription never reopened at the present
        assertThat(delivered).as("the events delivered after the checkpoint threw" + observations(delivered, openedBefore)).containsExactly("b");
        List<BsonDocument> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        assertThat(opened).as("the change streams opened by the restart" + observations(delivered, openedBefore)).isNotEmpty()
                .allSatisfy(stage -> assertThat(stage).containsEntry("startAfter", captured.resumeToken).doesNotContainKey("startAtOperationTime"));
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

    @Test
    void error_286_raised_by_the_cursor_of_the_change_stream_of_the_subscription_reopens_it_at_the_present() {
        // Given a subscription that has delivered an event, so its position is the resume token of that event
        List<String> delivered = new CopyOnWriteArrayList<>();
        Checkpoint captured = deliverTheFirstEventAndCaptureItsCheckpoint(delivered);
        int openedBefore = commands.changeStreamsOpened().size();

        // When the cursor of its change stream raises 286
        FailPoint.failing(mongoClient, "getMore", FailPoint.times(1), CHANGE_STREAM_HISTORY_LOST);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(commands.changeStreamsOpened()).as("the change streams opened after the cursor failed" + observations(delivered, openedBefore)).hasSizeGreaterThan(openedBefore));
        write(event("b"));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(delivered).as("the events delivered after the cursor failed" + observations(delivered, openedBefore)).contains("b"));

        // Then the subscription reopened at the present, not after the resume token it had
        assertThat(commands.refusals()).as("the commands the server failed").contains("getMore error " + CHANGE_STREAM_HISTORY_LOST);
        BsonDocument resumeToken = ((MongoResumeTokenCheckpoint) captured).resumeToken;
        BsonDocument reopened = commands.changeStreamsOpened().get(openedBefore);
        assertThat(reopened).as("the change stream opened after the cursor failed" + observations(delivered, openedBefore)).doesNotContainKey("startAfter").doesNotContainValue(resumeToken);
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

    // A checkpoint of the caller's own, not a MongoResumeTokenCheckpoint, so the subscription model decodes it through
    // asString. It throws 286 once, on the call made while the start position is applied to the change stream, and
    // answers the calls made before it, such as the one that asks whether it opens at the present.
    private static final class ThrowsOnDecode implements Checkpoint {
        final AtomicBoolean threw = new AtomicBoolean();
        private final String asString;

        ThrowsOnDecode(MongoResumeTokenCheckpoint wrapped) {
            this.asString = wrapped.asString();
        }

        @Override
        public String asString() {
            List<String> methods = StackWalker.getInstance().walk(frames -> frames.map(StackWalker.StackFrame::getMethodName).toList());
            boolean opening = methods.contains("applyStartPosition") && !methods.contains("checkStartPosition");
            if (opening && threw.compareAndSet(false, true)) {
                throw changeStreamHistoryLost();
            }
            return asString;
        }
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
