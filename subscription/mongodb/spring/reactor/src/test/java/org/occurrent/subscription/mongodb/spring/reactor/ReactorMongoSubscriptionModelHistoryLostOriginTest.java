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
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.condition.Condition;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.filter.Filter;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.mongodb.MongoFilterSpecification.MongoBsonFilterSpecification;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.core.convert.converter.Converter;
import org.springframework.data.core.TypeInformation;
import org.springframework.data.convert.WritingConverter;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoCustomConversions;
import org.springframework.data.mongodb.core.convert.NoOpDbRefResolver;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.time.temporal.ChronoUnit.MILLIS;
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
    private String eventCollection;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("originof286"));
        databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = subscriptionModelOver(new ReactiveMongoTemplate(subscriberClient, databaseName));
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

    @Test
    void error_286_thrown_by_a_custom_checkpoint_while_the_start_position_is_decoded_is_not_taken_for_the_history_of_the_subscription_being_lost_so_the_retry_reopens_after_the_checkpoint_and_delivers_the_event_written_after_it() {
        // Given the checkpoint of a delivered event, wrapped in a custom checkpoint, and an event written after it
        List<String> delivered = new CopyOnWriteArrayList<>();
        MongoResumeTokenCheckpoint captured = (MongoResumeTokenCheckpoint) deliverTheFirstEventAndCaptureItsCheckpoint(delivered);
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        write(event("b"));
        awaitThatTheServerClockHasPassedTheSecondOfTheLastWrite();
        delivered.clear();
        ThrowsOnDecode custom = new ThrowsOnDecode(captured);
        int openedBefore = commands.changeStreamsOpened().size();

        // When the subscription starts from it and its asString throws 286 once, while the start position is decoded
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(custom), cloudEvent -> {
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        await().atMost(Duration.ofSeconds(10)).until(() -> custom.threw.get());
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(delivered).as("the events delivered after the checkpoint threw" + observations(delivered, openedBefore)).contains("b"));
        letARetryLoopShowItself();

        // Then the event written after the checkpoint is delivered once, and the subscription never reopened at the present
        assertThat(delivered).as("the events delivered after the checkpoint threw" + observations(delivered, openedBefore)).containsExactly("b");
        List<CommandLog.Sent> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        assertThat(opened).as("the change streams opened by the restart" + observations(delivered, openedBefore)).isNotEmpty()
                .allSatisfy(sent -> assertThat(sent.changeStreamStage()).containsEntry("startAfter", captured.resumeToken).doesNotContainKey("startAtOperationTime"));
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
    }

    @Test
    void error_286_thrown_by_a_bson_stage_of_the_filter_while_the_driver_cursor_is_reopened_is_not_taken_for_the_history_of_the_subscription_being_lost_so_the_retry_reopens_after_the_checkpoint_and_delivers_the_event_written_after_it() {
        // Given a subscription that reads through the driver's cursor
        HistoryLostOnce historyLost = new HistoryLostOnce();
        SubscriptionFilter filter = MongoBsonFilterSpecification.filter(new ThrowingBsonStage(historyLost, Aggregates.match(Filters.eq("fullDocument.type", "Something"))));

        // When / Then
        assertThatError286FromTheFilterDoesNotSkipTheEventBehindTheCheckpoint(filter, historyLost);
    }

    @Test
    void error_286_thrown_by_the_mapping_of_a_filter_value_while_springs_change_stream_is_reopened_is_not_taken_for_the_history_of_the_subscription_being_lost_so_the_retry_reopens_after_the_checkpoint_and_delivers_the_event_written_after_it() {
        // Given a subscription that reads through Spring's change stream, since the driver's cursor can't be read, with a converter of a filter value that throws 286 once when armed
        HistoryLostOnce historyLost = new HistoryLostOnce();
        useTheChangeStreamOfSpringWithAConverterOf(historyLost);
        SubscriptionFilter filter = StreamSubscriptionFilter.filter(Filter.data("k", Condition.eq(new Key("v"))));

        // When / Then
        assertThatError286FromTheFilterDoesNotSkipTheEventBehindTheCheckpoint(filter, historyLost);
    }

    // The subscription is paused while its action is still handling b, and the filter throws 286 once when the resume builds it again. The resume must reopen after a, so b is delivered.
    private void assertThatError286FromTheFilterDoesNotSkipTheEventBehindTheCheckpoint(SubscriptionFilter filter, HistoryLostOnce historyLost) {
        // Given a subscription that delivered a and moved its checkpoint, and an event b written after it that its action is still handling when the subscription is paused
        List<String> delivered = new CopyOnWriteArrayList<>();
        AtomicBoolean handlingB = new AtomicBoolean();
        AtomicInteger openedBeforeTheResume = new AtomicInteger(-1);
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, filter, StartAt.subscriptionModelDefault(), cloudEvent -> {
            if (cloudEvent.getId().equals("b") && handlingB.compareAndSet(false, true)) {
                return Mono.never();
            }
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        write(event("a"));
        await().atMost(Duration.ofSeconds(10)).until(() -> delivered.contains("a"));
        write(event("b"));
        await().atMost(Duration.ofSeconds(10)).until(handlingB::get);
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        awaitThatTheServerClockHasPassedTheSecondOfTheLastWrite();
        openedBeforeTheResume.set(commands.changeStreamsOpened().size());
        historyLost.arm();

        // When the subscription is resumed and the filter throws 286 once as it is built again
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID);
        await().atMost(Duration.ofSeconds(10)).until(historyLost::hasThrown);
        letARetryLoopShowItself();

        // Then b is delivered, and no change stream was opened at the present
        int openedBefore = openedBeforeTheResume.get();
        assertThat(delivered).as("the events delivered" + observations(delivered, openedBefore)).containsExactly("a", "b");
        List<CommandLog.Sent> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        assertThat(opened).as("the change streams opened by the retry" + observations(delivered, openedBefore)).isNotEmpty()
                .allSatisfy(sent -> assertThat(sent.changeStreamStage()).containsKey("startAfter").doesNotContainKey("startAtOperationTime"));
    }

    // The first subscription finds out that the driver's cursor can't be read, and the model reads through Spring's changeStream from then on
    private void useTheChangeStreamOfSpringWithAConverterOf(HistoryLostOnce historyLost) {
        subscriptionModel.shutdown();
        subscriptionModel = subscriptionModelOver(new ReactiveMongoTemplate(new SimpleReactiveMongoDatabaseFactory(subscriberClient, databaseName), new ThrowingMongoConverter(historyLost)) {
            @Override
            public Mono<MongoCollection<Document>> getCollection(String collectionName) {
                return super.getCollection(collectionName).map(ReactorMongoSubscriptionModelHistoryLostOriginTest::collectionWithoutBatchCursors);
            }
        });
        Subscription first = subscriptionModel.subscribe("first-to-fall-back", null, StartAt.now(), event -> Mono.empty());
        assertThat(first.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(subscriptionModel.readsQuietPositions()).as("reads quiet positions").isFalse());
        subscriptionModel.cancelSubscription("first-to-fall-back").block(Duration.ofSeconds(10));
    }

    private ReactorMongoSubscriptionModel subscriptionModelOver(ReactiveMongoTemplate template) {
        return new ReactorMongoSubscriptionModel(template, eventCollection, TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS)).restartSubscriptionsOnChangeStreamHistoryLost(true));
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

    @Test
    void a_resume_token_checkpoint_with_a_null_resume_token_is_refused_by_the_named_subscribe_call_without_opening_a_change_stream() {
        assertThatANamedSubscribeAtAFixedCheckpointWithoutAPayloadIsRefused(new MongoResumeTokenCheckpoint(null));
    }

    @Test
    void an_operation_time_checkpoint_with_a_null_operation_time_is_refused_by_the_named_subscribe_call_without_opening_a_change_stream() {
        assertThatANamedSubscribeAtAFixedCheckpointWithoutAPayloadIsRefused(new MongoOperationTimeCheckpoint(null));
    }

    @Test
    void a_resume_token_checkpoint_with_a_null_resume_token_that_is_resolved_later_ends_the_named_start_with_a_refusal_the_waiter_gets_and_is_asked_once() {
        assertThatANamedSubscribeAtADynamicCheckpointWithoutAPayloadEndsWithARefusalTheWaiterGets(new MongoResumeTokenCheckpoint(null));
    }

    @Test
    void an_operation_time_checkpoint_with_a_null_operation_time_that_is_resolved_later_ends_the_named_start_with_a_refusal_the_waiter_gets_and_is_asked_once() {
        assertThatANamedSubscribeAtADynamicCheckpointWithoutAPayloadEndsWithARefusalTheWaiterGets(new MongoOperationTimeCheckpoint(null));
    }

    @Test
    void a_resume_token_checkpoint_with_a_null_resume_token_makes_the_unnamed_flux_fail_with_a_refusal_without_opening_a_change_stream() {
        assertThatAnUnnamedFluxAtACheckpointWithoutAPayloadFailsWithARefusal(new MongoResumeTokenCheckpoint(null), false);
    }

    @Test
    void an_operation_time_checkpoint_with_a_null_operation_time_makes_the_unnamed_flux_fail_with_a_refusal_without_opening_a_change_stream() {
        assertThatAnUnnamedFluxAtACheckpointWithoutAPayloadFailsWithARefusal(new MongoOperationTimeCheckpoint(null), false);
    }

    @Test
    void a_resume_token_checkpoint_with_a_null_resume_token_that_is_resolved_later_makes_the_unnamed_flux_fail_with_a_refusal_and_is_asked_once() {
        assertThatAnUnnamedFluxAtACheckpointWithoutAPayloadFailsWithARefusal(new MongoResumeTokenCheckpoint(null), true);
    }

    @Test
    void an_operation_time_checkpoint_with_a_null_operation_time_that_is_resolved_later_makes_the_unnamed_flux_fail_with_a_refusal_and_is_asked_once() {
        assertThatAnUnnamedFluxAtACheckpointWithoutAPayloadFailsWithARefusal(new MongoOperationTimeCheckpoint(null), true);
    }

    private void assertThatANamedSubscribeAtAFixedCheckpointWithoutAPayloadIsRefused(Checkpoint nullPayloadCheckpoint) {
        // Given an event written before the subscription starts, which only a position can reach
        List<String> delivered = new CopyOnWriteArrayList<>();
        write(event("a"));
        awaitThatTheServerClockHasPassedTheSecondOfTheLastWrite();
        int openedBefore = commands.changeStreamsOpened().size();
        StartAt startAt = StartAt.checkpoint(nullPayloadCheckpoint);

        // When the subscription starts from a checkpoint that has a null payload, and another event is written
        Throwable thrownByStart = catchThrowable(() -> subscriptionModel.subscribe(SUBSCRIPTION_ID, startAt, cloudEvent -> {
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        }));
        write(event("b"));
        letTheStartSettle();

        // Then the call is refused with the checkpoint, no change stream was opened, nothing was delivered and the id is not registered
        assertThat(thrownByStart).as("thrown by subscribe" + observations(delivered, openedBefore)).isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(((UnsupportedStartAtException) thrownByStart).startAt()).isSameAs(startAt);
        assertThat(commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size())).as("the change streams opened" + observations(delivered, openedBefore)).isEmpty();
        assertThat(delivered).as("the events delivered" + observations(delivered, openedBefore)).isEmpty();
        assertThat(subscriptionModel.isRunning(SUBSCRIPTION_ID)).as("running").isFalse();
        assertThat(subscriptionModel.isPaused(SUBSCRIPTION_ID)).as("paused").isFalse();
    }

    private void assertThatANamedSubscribeAtADynamicCheckpointWithoutAPayloadEndsWithARefusalTheWaiterGets(Checkpoint nullPayloadCheckpoint) {
        // Given an event written before the subscription starts, which only a position can reach
        List<String> delivered = new CopyOnWriteArrayList<>();
        write(event("a"));
        awaitThatTheServerClockHasPassedTheSecondOfTheLastWrite();
        int openedBefore = commands.changeStreamsOpened().size();
        StartAt answered = StartAt.checkpoint(nullPayloadCheckpoint);
        AtomicInteger asked = new AtomicInteger();

        // When the subscription starts from a position that is resolved later, and answers a checkpoint that has a null payload
        Subscription started = subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.dynamic(ctx -> {
            asked.incrementAndGet();
            return answered;
        }), cloudEvent -> {
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        StepVerifier.create(started.waitUntilStarted())
                .expectErrorSatisfies(throwable -> assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class)
                        .satisfies(unsupported -> assertThat(((UnsupportedStartAtException) unsupported).startAt()).isSameAs(answered)))
                .verify(Duration.ofSeconds(30));
        write(event("b"));
        letTheStartSettle();

        // Then no change stream was opened, the start was not repeated and the subscription is gone
        assertThat(commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size())).as("the change streams opened" + observations(delivered, openedBefore)).isEmpty();
        assertThat(delivered).as("the events delivered" + observations(delivered, openedBefore)).isEmpty();
        assertThat(asked).as("times the position was asked").hasValue(1);
        assertThat(subscriptionModel.isRunning(SUBSCRIPTION_ID)).as("running").isFalse();
        assertThat(subscriptionModel.isPaused(SUBSCRIPTION_ID)).as("paused").isFalse();
    }

    private void assertThatAnUnnamedFluxAtACheckpointWithoutAPayloadFailsWithARefusal(Checkpoint nullPayloadCheckpoint, boolean resolvedLater) {
        // Given an event written before the subscription starts, which only a position can reach
        write(event("a"));
        awaitThatTheServerClockHasPassedTheSecondOfTheLastWrite();
        int openedBefore = commands.changeStreamsOpened().size();
        StartAt answered = StartAt.checkpoint(nullPayloadCheckpoint);
        AtomicInteger asked = new AtomicInteger();
        StartAt startAt = resolvedLater ? StartAt.dynamic(ctx -> {
            asked.incrementAndGet();
            return answered;
        }) : answered;

        // When the flux is subscribed to
        AtomicReference<Flux<CloudEvent>> flux = new AtomicReference<>();
        Throwable thrownByTheCall = catchThrowable(() -> flux.set(subscriptionModel.subscribe(startAt)));

        // Then the flux fails with the checkpoint before it delivers anything, and no change stream was opened
        assertThat(thrownByTheCall).as("thrown by the call").isNull();
        StepVerifier.create(flux.get())
                .expectErrorSatisfies(throwable -> assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class)
                        .satisfies(unsupported -> assertThat(((UnsupportedStartAtException) unsupported).startAt()).isSameAs(answered)))
                .verify(Duration.ofSeconds(30));
        letTheStartSettle();
        assertThat(commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size())).as("the change streams opened" + observations(List.of(), openedBefore)).isEmpty();
        if (resolvedLater) {
            assertThat(asked).as("times the position was asked").hasValue(1);
        }
    }

    // Gives a start that is refused time to show a retry of it
    private static void letTheStartSettle() {
        await().pollDelay(Duration.ofMillis(750)).atMost(Duration.ofSeconds(5)).until(() -> true);
    }

    private String observations(List<String> delivered, int openedBefore) {
        return "\nevents delivered: " + delivered
                + "\nstages opened since: " + commands.changeStreamsOpened().subList(Math.min(openedBefore, commands.changeStreamsOpened().size()), commands.changeStreamsOpened().size()).stream().map(opened -> opened.changeStreamStage().toJson()).toList();
    }

    private void write(CloudEvent event) {
        eventStore.write("stream-" + UUID.randomUUID(), Flux.just(event)).block(Duration.ofSeconds(10));
    }

    // A checkpoint of the caller's own, not a MongoResumeTokenCheckpoint, so the subscription model decodes it through
    // asString. It throws 286 once, on the call made while the start position is applied to the change stream, and
    // answers the calls made before it.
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
                .withDataContentType("application/json").withData("{\"k\":\"v\"}".getBytes(StandardCharsets.UTF_8)).build();
    }

    @SuppressWarnings("unchecked")
    private static MongoCollection<Document> collectionWithoutBatchCursors(MongoCollection<Document> collection) {
        return (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(), new Class<?>[]{MongoCollection.class}, delegatingTo(collection));
    }

    private static InvocationHandler delegatingTo(Object delegate) {
        return (proxy, method, args) -> {
            Object result;
            try {
                result = method.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            if (result instanceof ChangeStreamPublisher<?> changeStream) {
                return Proxy.newProxyInstance(ChangeStreamPublisher.class.getClassLoader(), new Class<?>[]{ChangeStreamPublisher.class}, delegatingTo(changeStream));
            }
            return result;
        };
    }

    /**
     * Throws 286 the first time something calls it after it is armed, so the calls that validate the filter when the subscription
     * is created pass.
     */
    private static final class HistoryLostOnce {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicBoolean thrown = new AtomicBoolean();

        void arm() {
            armed.set(true);
        }

        boolean hasThrown() {
            return thrown.get();
        }

        void throwIfArmed() {
            if (armed.get() && thrown.compareAndSet(false, true)) {
                throw changeStreamHistoryLost();
            }
        }
    }

    // A stage of the caller's that turns into the stage it wraps
    private record ThrowingBsonStage(HistoryLostOnce historyLost, Bson stage) implements Bson {
        @Override
        public <TDocument> BsonDocument toBsonDocument(Class<TDocument> documentClass, CodecRegistry codecRegistry) {
            historyLost.throwIfArmed();
            return stage.toBsonDocument(documentClass, codecRegistry);
        }
    }

    private record Key(String value) {
    }

    @WritingConverter
    private static final class KeyConverter implements Converter<Key, String> {
        @Override
        public String convert(Key key) {
            return key.value();
        }
    }

    // A converter of the caller's that maps the values of a filter. It throws what it throws as it is, since Spring's conversion service would wrap what a Converter throws.
    private static final class ThrowingMongoConverter extends MappingMongoConverter {
        private final HistoryLostOnce historyLost;

        ThrowingMongoConverter(HistoryLostOnce historyLost) {
            super(NoOpDbRefResolver.INSTANCE, new MongoMappingContext());
            this.historyLost = historyLost;
            setCustomConversions(MongoCustomConversions.create(adapter -> adapter.registerConverter(new KeyConverter())));
            afterPropertiesSet();
        }

        @Override
        public Object convertToMongoType(Object obj, TypeInformation<?> typeInformation) {
            historyLost.throwIfArmed();
            return super.convertToMongoType(obj, typeInformation);
        }
    }
}
