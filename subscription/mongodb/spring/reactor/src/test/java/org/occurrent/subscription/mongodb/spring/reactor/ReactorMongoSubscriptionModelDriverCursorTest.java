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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.mongodb.internal.OperationTimeLiveStart;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.reactor.HistoryLostException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ChangeStreamEvent;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.transaction.ReactiveTransactionManager;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static java.time.ZoneOffset.UTC;
import static java.time.temporal.ChronoUnit.MILLIS;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.filter.Filter.type;
import static org.occurrent.functional.CheckedFunction.unchecked;
import static org.occurrent.time.TimeConversion.toLocalDateTime;

/**
 * How a subscription with an id behaves when it reads through the change stream cursor of the MongoDB driver, and what it
 * falls back to when it can't. The subscription model reads with a client of its own, so the tests can see the commands
 * it sends and break them with a fail point.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoSubscriptionModelDriverCursorTest {

    private static final String SUBSCRIBER_APPLICATION_NAME = "driver-cursor-subscriber";
    private static final SubscriptionFilter NAME_DEFINED_ONLY = AgnosticSubscriptionFilter.filter(type(NameDefined.class.getName()));
    private static final String QUIET_POSITIONS_NOT_READ_WARNING = "can't read the resume token";
    private static final String REFUSAL_WARNING = "MongoDB refused to resume";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final ListAppender<ILoggingEvent> modelLog = new ListAppender<>();
    // The client that writes the events, which the fail points never touch
    private MongoClient mongoClient;
    // The client the subscription model reads with, and the only one the fail points break
    private MongoClient subscriberClient;
    private String databaseName;
    private String eventCollection;
    private CommandLog commands;
    private ReactorMongoEventStore mongoEventStore;
    private ReactorMongoSubscriptionModel subscriptionModel;

    @BeforeAll
    static void installDriverCursorFaults() {
        DriverCursorFaults.install();
    }

    @AfterAll
    static void uninstallDriverCursorFaults() {
        DriverCursorFaults.uninstall();
    }

    @BeforeEach
    void createClients() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactivedrivercursor");
        databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        // A collection of its own for every test, since a subscription started at the present can also receive what
        // was written up to 16 seconds before it, which would otherwise include the previous test's events
        eventCollection = "events-" + UUID.randomUUID();
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString)
                .applicationName(SUBSCRIBER_APPLICATION_NAME).addCommandListener(commands).build());
        ReactiveTransactionManager transactionManager = new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName));
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection).transactionConfig(transactionManager).timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        mongoEventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(mongoClient, databaseName), eventStoreConfig);
        subscriptionModel = modelOver(new ReactiveMongoTemplate(subscriberClient, databaseName), configuration());
        Logger logger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        logger.setLevel(Level.INFO);
        modelLog.list = new CopyOnWriteArrayList<>();
        modelLog.start();
        logger.addAppender(modelLog);
    }

    @AfterEach
    void shutdown() {
        ((Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class)).detachAppender(modelLog);
        modelLog.stop();
        subscriptionModel.shutdown();
        FailPoint.off(mongoClient);
        DriverCursorFaults.reset();
        subscriberClient.close();
        mongoClient.close();
    }

    @Test
    void a_subscription_whose_change_stream_history_is_lost_starts_again_at_the_present_when_the_model_is_configured_to_restart_it() {
        // Given
        subscriptionModel.shutdown();
        subscriptionModel = modelOver(new ReactiveMongoTemplate(subscriberClient, databaseName), configuration().restartSubscriptionsOnChangeStreamHistoryLost(true));
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        waitUntilStarted(subscriptionModel.subscribe("history-lost", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        NameDefined first = nameDefined();
        write(first);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(first.eventId()));

        // When
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 286));

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(commands.changeStreamsOpened()).hasSize(2));
        CommandLog.Sent restarted = commands.changeStreamsOpened().getLast();
        assertThat(restarted.changeStreamStage().containsKey("startAfter")).as("the restarted change stream opens after the last event it read").isFalse();
        assertThat(restarted.changeStreamStage().containsKey("startAtOperationTime")).as("the restarted change stream opens at the present").isTrue();
        NameDefined second = nameDefined();
        write(second);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(first.eventId(), second.eventId()));
    }

    @Test
    void a_subscription_whose_change_stream_history_is_lost_ends_when_the_model_is_not_configured_to_restart_it() {
        // Given
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        waitUntilStarted(subscriptionModel.subscribe("history-lost", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        NameDefined first = nameDefined();
        write(first);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(first.eventId()));

        // When
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 286));

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isRunning("history-lost")).as("subscription running").isFalse());
        write(nameDefined());
        await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
            assertThat(commands.changeStreamsOpened()).as("change streams opened").hasSize(1);
            assertThat(delivered).as("events delivered").containsExactly(first.eventId());
        });
    }

    @Test
    void a_quiet_position_handler_that_keeps_refusing_the_checkpoint_write_makes_the_model_read_again_from_the_quiet_position() {
        // Given
        CopyOnWriteArrayList<Checkpoint> handedOver = new CopyOnWriteArrayList<>();
        subscriptionModel.addQuietPositionListener(subscriptionId -> Mono.just(quietPosition -> {
            handedOver.add(quietPosition);
            return refusedCheckpointWrite(subscriptionId);
        }));
        waitUntilStarted(subscriptionModel.subscribe("refused", NAME_DEFINED_ONLY, StartAt.now(), __ -> Mono.empty()));

        // When
        write(nameWasChanged());

        // Then
        await().atMost(30, SECONDS).untilAsserted(() -> {
            assertThat(handedOver).as("quiet positions handed over").hasSizeGreaterThan(1);
            assertThat(commands.changeStreamsOpened()).as("change streams opened").hasSizeGreaterThan(1);
        });
        assertThat(CommandLog.changeStreamField(commands.changeStreamsOpened().get(1), "startAfter")).as("position the second change stream opens after").isEqualTo(resumeTokenOf(handedOver.getFirst()));
    }

    @Test
    void a_quiet_position_handler_that_refuses_the_checkpoint_write_once_is_retried_and_the_subscription_keeps_delivering_events() {
        // Given
        AtomicInteger handedOver = new AtomicInteger();
        subscriptionModel.addQuietPositionListener(subscriptionId -> Mono.just(quietPosition -> handedOver.incrementAndGet() == 1 ? refusedCheckpointWrite(subscriptionId) : Mono.empty()));
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        waitUntilStarted(subscriptionModel.subscribe("refused-once", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        write(nameWasChanged());
        await().atMost(30, SECONDS).until(() -> handedOver.get() > 0);

        // When
        NameDefined matched = nameDefined();
        write(matched);

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).as("events delivered").containsExactly(matched.eventId()));
        assertThat(commands.changeStreamsOpened()).as("change streams opened").hasSizeGreaterThan(1);
    }

    @Test
    void a_quiet_position_handler_that_refuses_the_checkpoint_write_leaves_the_subscription_running() {
        // Given
        AtomicInteger handedOver = refusingCheckpointWrites();
        subscriptionModel.subscribe("refused", NAME_DEFINED_ONLY, StartAt.now(), __ -> Mono.empty());
        write(nameWasChanged());

        // When
        await().atMost(30, SECONDS).until(() -> handedOver.get() > 0);

        // Then
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(subscriptionModel.isRunning("refused")).as("subscription running").isTrue());
    }

    @Test
    void a_subscription_whose_quiet_position_handler_refuses_the_checkpoint_write_can_be_paused() {
        // Given
        AtomicInteger handedOver = refusingCheckpointWrites();
        subscriptionModel.subscribe("refused", NAME_DEFINED_ONLY, StartAt.now(), __ -> Mono.empty());
        write(nameWasChanged());
        await().atMost(30, SECONDS).until(() -> handedOver.get() > 0);

        // When
        assertThatCode(() -> subscriptionModel.pauseSubscription("refused")).doesNotThrowAnyException();

        // Then
        assertThat(subscriptionModel.isPaused("refused")).as("subscription paused").isTrue();
    }

    @Test
    void a_model_that_cannot_read_the_cursor_of_the_driver_delivers_events_through_the_change_stream_of_spring() {
        // Given
        subscriptionModel.shutdown();
        subscriptionModel = modelOver(templateWithoutBatchCursors(), configuration());
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        Subscription subscription = subscriptionModel.subscribe("fallback", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId())));
        waitUntilStarted(subscription);

        // When
        NameDefined matched = nameDefined();
        write(matched);

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(matched.eventId()));
        assertThat(subscriptionModel.readsQuietPositions()).as("reads quiet positions").isFalse();
    }

    @Test
    void a_dynamic_position_answering_a_catchup_position_is_refused_when_the_model_reads_through_the_change_stream_of_spring() {
        // Given a model that has fallen back to the change stream of Spring, and a dynamic position answering a global checkpoint
        useTheChangeStreamOfSpring();
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        GlobalCheckpoint answered = GlobalCheckpoint.of(0);

        // When it subscribes
        Subscription subscription = subscriptionModel.subscribe("refused", StartAt.dynamic(ctx -> StartAt.checkpoint(answered)), event -> Mono.fromRunnable(() -> delivered.add(event.getId())));

        // Then the subscription stops with the refusal and delivers nothing
        StepVerifier.create(subscription.waitUntilStarted())
                .expectErrorSatisfies(throwable -> assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class)
                        .hasMessageContaining("\"" + answered.asString() + "\""))
                .verify(Duration.ofSeconds(10));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isRunning("refused")).isFalse());
        assertThat(delivered).isEmpty();
    }

    @Test
    void a_catchup_position_answered_after_a_first_answer_the_server_rejects_is_refused_when_the_model_reads_through_the_change_stream_of_spring() throws InterruptedException {
        // Given a model that has fallen back to the change stream of Spring, and a dynamic position whose first answer is a resume token the server rejects
        useTheChangeStreamOfSpring();
        AtomicInteger answers = new AtomicInteger();
        CountDownLatch askedAgain = new CountDownLatch(1);
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        GlobalCheckpoint catchup = GlobalCheckpoint.of(0);
        StartAt startAt = StartAt.dynamic(ctx -> {
            if (answers.incrementAndGet() == 1) {
                return StartAt.checkpoint(new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("not-a-token"))));
            }
            askedAgain.countDown();
            return StartAt.checkpoint(catchup);
        });

        // When it subscribes, so the retry asks the position again, and the answer is a catch-up's
        subscriptionModel.subscribe("not-accepted", startAt, event -> Mono.fromRunnable(() -> delivered.add(event.getId())));
        assertThat(askedAgain.await(10, SECONDS)).as("the position was asked again").isTrue();

        // Then the server never accepted the first answer, so the second is refused instead of opening at the present, and nothing is replayed
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isRunning("not-accepted")).isFalse());
        write(nameDefined());
        assertThat(delivered).isEmpty();
    }

    @Test
    void a_resume_before_the_change_stream_of_spring_read_a_document_opens_where_the_dynamic_position_first_answered() {
        // Given a model that has fallen back to the change stream of Spring, and a dynamic position that answers a live checkpoint first and a global checkpoint after
        useTheChangeStreamOfSpring();
        Checkpoint live = liveCheckpoint();
        AtomicInteger answers = new AtomicInteger();
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        StartAt startAt = StartAt.dynamic(ctx -> answers.incrementAndGet() == 1 ? StartAt.checkpoint(live) : StartAt.checkpoint(GlobalCheckpoint.of(0)));
        waitUntilStarted(subscriptionModel.subscribe("resumed-before-a-read", startAt, event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));

        // When it is paused before it reads a document, an event is written, and it is resumed
        subscriptionModel.pauseSubscription("resumed-before-a-read");
        NameDefined written = nameDefined();
        write(written);
        Subscription resumed = subscriptionModel.resumeSubscription("resumed-before-a-read");

        // Then it opens at the live checkpoint without asking the position again, so it isn't refused and delivers the event
        waitUntilStarted(resumed);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(written.eventId()));
        assertThat(answers).hasValue(1);
    }

    @Test
    void a_dynamic_position_that_answers_a_token_the_server_cannot_find_again_reopens_at_the_time_inside_it_when_the_model_reads_through_the_change_stream_of_spring() {
        // Given a model that has fallen back to the change stream of Spring, and a dynamic position that always answers a
        // token of another collection, which the server accepts as the stream opens and can't find once it reads an event
        useTheChangeStreamOfSpring();
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        AtomicInteger answers = new AtomicInteger();
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        StartAt startAt = StartAt.dynamic(ctx -> {
            answers.incrementAndGet();
            return StartAt.checkpoint(ofAnotherCollection);
        });

        // When it subscribes and an event is written
        waitUntilStarted(subscriptionModel.subscribe("not-found", startAt, event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        NameDefined written = nameDefined();
        write(written);

        // Then the reopen asks the position again, and opens at the time inside the token it answers again, so the event written after it is delivered
        await().atMost(15, SECONDS).untilAsserted(() -> assertThat(delivered).as("events delivered after reopening at the time inside the token").containsExactly(written.eventId()));
        assertThat(answers).as("times the dynamic position was asked, by the opening that was refused and by the reopen").hasValue(2);
        assertThat(subscriptionModel.isRunning("not-found")).isTrue();
    }

    @Test
    void a_first_answer_the_server_cannot_find_after_a_pause_opened_the_change_stream_of_spring_at_it_again_has_the_reopen_ask_the_dynamic_position_again() {
        // Given a model that has fallen back to the change stream of Spring, and a dynamic position whose first answer is a
        // token of another collection, which the server accepts as the stream opens and can't find once it reads an event
        useTheChangeStreamOfSpring();
        Checkpoint live = liveCheckpoint();
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        AtomicInteger answers = new AtomicInteger();
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        StartAt startAt = StartAt.dynamic(ctx -> answers.incrementAndGet() == 1 ? StartAt.checkpoint(ofAnotherCollection) : StartAt.checkpoint(live));
        waitUntilStarted(subscriptionModel.subscribe("not-found-after-a-pause", startAt, event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));

        // When it is paused and resumed before it reads a document, so the stream opens at the token of the other collection again, and an event is written
        subscriptionModel.pauseSubscription("not-found-after-a-pause");
        waitUntilStarted(subscriptionModel.resumeSubscription("not-found-after-a-pause"));
        NameDefined written = nameDefined();
        write(written);

        // Then the reopen once the server can't find the token asks the position again and opens at the live checkpoint it answers, so the event is delivered
        await().atMost(15, SECONDS).untilAsserted(() -> assertThat(delivered).as("events delivered after reopening where the position answered").containsExactly(written.eventId()));
        assertThat(answers).as("times the dynamic position was asked, by the first opening and by the reopen").hasValue(2);
        assertThat(subscriptionModel.isRunning("not-found-after-a-pause")).isTrue();
    }

    @Test
    void a_run_that_was_paused_while_its_dynamic_position_answered_leaves_the_resumed_run_to_ask_it_again_once_the_server_cannot_find_its_answer() throws InterruptedException {
        // Given a model that has fallen back to the change stream of Spring
        useTheChangeStreamOfSpring();

        // When it is paused and resumed while the first answer waits, so the resumed run opens at the token of the other
        // collection, and the first answer is let go on the run the pause closed
        PausedWhileItAnswered paused = pauseWhileTheFirstAnswerWaits(() -> {
        });

        // Then the resumed run's reopen once the server can't find the token asks the position again, and the event is
        // delivered with the position asked by the paused run, the resumed run and its reopen
        assertThat(paused.delivered()).as("events delivered after reopening where the position answered").containsExactly(paused.written().eventId());
        assertThat(paused.answers()).as("times the dynamic position was asked").hasValue(3);
    }

    @Test
    void a_run_a_pause_closed_before_its_change_stream_failed_leaves_the_resumed_run_to_ask_its_dynamic_position_again_once_the_server_cannot_find_its_answer() throws InterruptedException {
        // Given a run a pause closes while its dynamic position answers, whose change stream then fails with code 280 as
        // it opens, before the subscribe that started the run has returned
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        useTheChangeStreamOfSpring(nextChangeStream);

        // When the resumed run has opened at a token the server can't find once it reads an event
        Flux<ChangeStreamEvent<Document>> failing = Flux.error(mongoCommandException(280, "cannot open"));
        PausedWhileItAnswered paused = pauseWhileTheFirstAnswerWaits(() -> nextChangeStream.set(failing));
        assertThat(nextChangeStream).as("the paused run opened its change stream").hasNullValue();

        // Then the failure of the paused run doesn't move the resumed run's position, so the resumed run's reopen once the
        // server can't find the token asks the position again, and the event is delivered
        assertThat(paused.delivered()).as("events delivered after reopening where the position answered").containsExactly(paused.written().eventId());
        assertThat(paused.answers()).as("times the dynamic position was asked, by the paused run, the resumed run and its reopen").hasValue(3);
    }

    @Test
    void a_run_a_pause_closed_before_its_change_stream_read_a_document_leaves_the_resumed_run_to_ask_its_dynamic_position_again_once_the_server_cannot_find_its_answer() throws InterruptedException {
        // Given a run a pause closes while its dynamic position answers, whose change stream then reads a document as it
        // opens, before the subscribe that started the run has returned
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        useTheChangeStreamOfSpring(nextChangeStream);
        BsonDocument drop = new BsonDocument("_id", resumeTokenOf(tokenOfAnotherCollection())).append("operationType", new BsonString("drop"));
        ChangeStreamDocument<Document> dropped = ChangeStreamDocument.createCodec(Document.class, MongoClientSettings.getDefaultCodecRegistry())
                .decode(new BsonDocumentReader(drop), DecoderContext.builder().build());
        ChangeStreamEvent<Document> read = new ChangeStreamEvent<>(dropped, Document.class, new ReactiveMongoTemplate(mongoClient, databaseName).getConverter());

        // When the resumed run has opened at a token the server can't find once it reads an event
        PausedWhileItAnswered paused = pauseWhileTheFirstAnswerWaits(() -> nextChangeStream.set(Flux.concat(Flux.just(read), Flux.never())));
        assertThat(nextChangeStream).as("the paused run opened its change stream").hasNullValue();

        // Then the document the paused run read doesn't move the resumed run's position, so the resumed run's reopen once
        // the server can't find the token asks the position again, and the event is delivered
        assertThat(paused.delivered()).as("events delivered after reopening where the position answered").containsExactly(paused.written().eventId());
        assertThat(paused.answers()).as("times the dynamic position was asked, by the paused run, the resumed run and its reopen").hasValue(3);
    }

    @Test
    void the_flux_opened_again_before_it_read_a_document_opens_where_its_dynamic_position_first_answered() {
        // Given a dynamic position that answers a live checkpoint first and a global checkpoint after, and a first read of the change stream that fails
        Checkpoint live = liveCheckpoint();
        AtomicInteger answers = new AtomicInteger();
        StartAt startAt = StartAt.dynamic(ctx -> answers.incrementAndGet() == 1 ? StartAt.checkpoint(live) : StartAt.checkpoint(GlobalCheckpoint.of(0)));
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 2));
        NameDefined written = nameDefined();

        // When the flux is subscribed to, and an event is written once the first read has failed
        StepVerifier.create(subscriptionModel.subscribe(startAt))
                .then(() -> {
                    await().atMost(10, SECONDS).until(() -> !commands.failed("getMore").isEmpty());
                    write(written);
                })

                // Then it opens again at the live checkpoint, so it isn't refused and delivers the event
                .expectNextMatches(cloudEvent -> cloudEvent.getId().equals(written.eventId()))
                .thenCancel()
                .verify(Duration.ofSeconds(15));
        // And the position wasn't asked again
        assertThat(answers).hasValue(1);
    }

    @Test
    void the_flux_asks_its_dynamic_position_again_when_the_server_cannot_read_the_first_answer() {
        // Given a dynamic position whose first answer is a token the server can't read, and a live checkpoint after
        Checkpoint live = liveCheckpoint();
        AtomicInteger answers = new AtomicInteger();
        StartAt startAt = StartAt.dynamic(ctx -> answers.incrementAndGet() == 1
                ? StartAt.checkpoint(new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("not-a-token"))))
                : StartAt.checkpoint(live));
        NameDefined written = nameDefined();

        // When the flux is subscribed to, and an event is written once the position has been asked again
        StepVerifier.create(subscriptionModel.subscribe(startAt))
                .then(() -> {
                    await().atMost(10, SECONDS).until(() -> answers.get() >= 2);
                    write(written);
                })

                // Then the second answer opens the stream and the event is delivered
                .expectNextMatches(cloudEvent -> cloudEvent.getId().equals(written.eventId()))
                .thenCancel()
                .verify(Duration.ofSeconds(15));
    }

    @Test
    void the_flux_reopens_at_the_time_inside_a_token_the_server_cannot_find_that_its_dynamic_position_answers_again_after_a_failed_read_opened_it_again() {
        // Given a dynamic position that always answers a token of another collection, which the server accepts as the stream opens and can't find once it reads an event, and a first read of the change stream that fails
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        AtomicInteger answers = new AtomicInteger();
        StartAt startAt = StartAt.dynamic(ctx -> {
            answers.incrementAndGet();
            return StartAt.checkpoint(ofAnotherCollection);
        });
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 2));
        NameDefined written = nameDefined();

        // When the flux is subscribed to, and an event is written once the first read has failed and the flux has opened again
        StepVerifier.create(subscriptionModel.subscribe(startAt))
                .then(() -> {
                    await().atMost(10, SECONDS).until(() -> !commands.failed("getMore").isEmpty());
                    write(written);
                })

                // Then the flux asks the position again once the server can't find the token, and opens at the time inside the token it answers again, so the event written after it is delivered
                .expectNextMatches(cloudEvent -> cloudEvent.getId().equals(written.eventId()))
                .thenCancel()
                .verify(Duration.ofSeconds(15));
        // And the reopen after the failed read didn't ask the position, the one after the refusal did
        assertThat(answers).as("times the dynamic position was asked").hasValue(2);
    }

    @Test
    void the_flux_failing_on_history_loss_names_where_its_dynamic_position_opened_when_the_history_is_lost_after_a_failed_read_opened_it_again() {
        // Given a dynamic position answering a live checkpoint, and a first read of the change stream that fails
        Checkpoint live = liveCheckpoint();
        StartAt startAt = StartAt.dynamic(ctx -> StartAt.checkpoint(live));
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 2));

        // When the flux is subscribed to, and the server has lost the history once the first read has failed and the flux has opened again
        StepVerifier.create(subscriptionModel.subscribeFailingOnHistoryLoss(null, startAt))
                .then(() -> {
                    await().atMost(10, SECONDS).until(() -> !commands.failed("getMore").isEmpty());
                    FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 286));
                })

                // Then the flux fails with the position its dynamic answer opened at
                .expectErrorSatisfies(error -> assertThat(error).isInstanceOfSatisfying(HistoryLostException.class, lost -> assertThat(lost.lostFrom()).isEqualTo(live)))
                .verify(Duration.ofSeconds(15));
    }

    @Test
    void the_flux_failing_if_its_start_is_lost_names_its_resume_token_when_the_history_is_lost_at_the_time_inside_the_token_the_server_cannot_find() {
        // Given a model configured to restart on history loss, whose change stream answers 280 for the resume token it opens
        // at and then 286 at the time inside the token, before a document is read
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        subscriptionModel.shutdown();
        subscriptionModel = modelOver(templateWithoutBatchCursors(nextChangeStream), configuration().restartSubscriptionsOnChangeStreamHistoryLost(true));
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        Flux<ChangeStreamEvent<Document>> historyLost = Flux.error(mongoCommandException(286, "history lost"));
        nextChangeStream.set(Flux.defer(() -> {
            nextChangeStream.set(historyLost);
            return Flux.error(mongoCommandException(280, "cannot find the resume token"));
        }));

        // When it subscribes to a flux that fails if its start is lost
        Throwable failure = catchThrowable(() -> subscriptionModel.subscribeFailingIfStartLost(null, StartAt.checkpoint(ofAnotherCollection)).blockLast(Duration.ofSeconds(10)));

        // Then it fails with the resume token it was subscribed at, rather than restarting at the present
        assertThat(nextChangeStream).as("the change stream reopened at the time inside the token, and lost its history").hasNullValue();
        assertThat(failure).as("the error of the flux, a HistoryLostException naming the resume token it was subscribed at, and not a timeout from a flux that restarted at the present")
                .isInstanceOfSatisfying(HistoryLostException.class, lost -> assertThat(lost.lostFrom()).as("where the history was lost from").isEqualTo(ofAnotherCollection));
    }

    @Test
    void the_flux_failing_on_history_loss_names_its_resume_token_when_the_history_is_lost_at_the_time_inside_the_token_the_server_cannot_find() {
        // Given a change stream that answers 280 for the resume token it opens at and then 286 at the time inside the
        // token, before a document is read
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        subscriptionModel.shutdown();
        subscriptionModel = modelOver(templateWithoutBatchCursors(nextChangeStream), configuration());
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        Flux<ChangeStreamEvent<Document>> historyLost = Flux.error(mongoCommandException(286, "history lost"));
        nextChangeStream.set(Flux.defer(() -> {
            nextChangeStream.set(historyLost);
            return Flux.error(mongoCommandException(280, "cannot find the resume token"));
        }));

        // When it subscribes to a flux that fails on history loss
        Throwable failure = catchThrowable(() -> subscriptionModel.subscribeFailingOnHistoryLoss(null, StartAt.checkpoint(ofAnotherCollection)).blockLast(Duration.ofSeconds(10)));

        // Then it fails with the resume token it was subscribed at, which a catch-up compares with the live start it handed over
        assertThat(nextChangeStream).as("the change stream reopened at the time inside the token, and lost its history").hasNullValue();
        assertThat(failure).as("the error of the flux")
                .isInstanceOfSatisfying(HistoryLostException.class, lost -> assertThat(lost.lostFrom()).as("where the history was lost from").isEqualTo(ofAnotherCollection));
    }

    @Test
    void a_named_subscription_reading_through_springs_change_stream_asks_its_history_loss_listener_with_its_resume_token_when_the_history_is_lost_at_the_time_inside_the_token_the_server_cannot_find() {
        // Given a model that has fallen back to the change stream of Spring, a listener that takes a subscription over,
        // and a change stream that answers 280 for the resume token it opens at and then 286 at the time inside the token
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        useTheChangeStreamOfSpring(nextChangeStream);
        CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener((subscriptionId, lostFrom) -> {
            asked.add(subscriptionId + "@" + lostFrom.asString());
            return HistoryLossHandling.takeOver(() -> {
            });
        });
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        Flux<ChangeStreamEvent<Document>> historyLost = Flux.error(mongoCommandException(286, "history lost"));
        nextChangeStream.set(Flux.defer(() -> {
            nextChangeStream.set(historyLost);
            return Flux.error(mongoCommandException(280, "cannot find the resume token"));
        }));

        // When it subscribes at the resume token
        subscriptionModel.subscribe("history-lost-at-the-time-of-a-refused-token", StartAt.checkpoint(ofAnotherCollection), event -> Mono.empty());

        // Then the listener is asked with the resume token, and takes the subscription over
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(asked).containsExactly("history-lost-at-the-time-of-a-refused-token@" + ofAnotherCollection.asString()));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isPaused("history-lost-at-the-time-of-a-refused-token")).isTrue());
    }

    @Test
    void a_named_subscription_reading_through_the_driver_cursor_asks_its_history_loss_listener_with_its_resume_token_when_the_history_is_lost_at_the_time_inside_the_token_the_server_cannot_find() {
        // Given a listener that takes a subscription over, and a subscription at a token of another collection, which
        // the server accepts as the stream opens and can't find once it reads an event
        CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener((subscriptionId, lostFrom) -> {
            asked.add(subscriptionId + "@" + lostFrom.asString());
            return HistoryLossHandling.takeOver(() -> {
            });
        });
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        waitUntilStarted(subscriptionModel.subscribe("history-lost-at-the-time-of-a-refused-token", StartAt.checkpoint(ofAnotherCollection), event -> Mono.empty()));
        // Started says only that the change stream was subscribed to, so the fail point waits for the server to accept the token
        await().atMost(10, SECONDS).until(() -> commands.changeStreamsOpened().stream().anyMatch(opened -> opened.reply() != null));
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", 286));

        // When an event is written, so the server refuses the token, and the history is lost at the time inside it
        write(nameDefined());

        // Then the listener is asked with the resume token, and takes the subscription over
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(asked).containsExactly("history-lost-at-the-time-of-a-refused-token@" + ofAnotherCollection.asString()));
        assertThat(commands.failed("aggregate")).as("the reopen at the time inside the token the server answered with 286").singleElement()
                .satisfies(reopen -> assertThat(CommandLog.changeStreamField(reopen, "startAtOperationTime")).as("the time the reopen asked for").isNotNull());
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isPaused("history-lost-at-the-time-of-a-refused-token")).isTrue());
    }

    @Test
    void a_named_subscription_asks_its_history_loss_listener_with_its_resume_token_when_the_history_is_lost_after_a_pause_and_a_resume_at_a_dynamic_position_before_it_read_a_document_after_the_server_could_not_find_the_token() {
        // Given a listener that takes a subscription over, and a started subscription at a token of another collection
        String subscriptionId = "history-lost-after-the-fall-back-and-a-pause";
        CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener((id, lostFrom) -> {
            asked.add(id + "@" + lostFrom.asString());
            return HistoryLossHandling.takeOver(() -> {
            });
        });
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        waitUntilStarted(subscriptionModel.subscribe(subscriptionId, StartAt.checkpoint(ofAnotherCollection), event -> Mono.empty()));
        // Started says only that the change stream was subscribed to, so the fail point waits for the server to accept the token
        await().atMost(10, SECONDS).until(() -> commands.changeStreamsOpened().stream().anyMatch(opened -> opened.reply() != null));
        // An error that is neither 280 nor 286, so every reopen fails before it reads anything, and each opens at the time inside the token again
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", "alwaysOn", new Document("errorCode", 2));

        // When an event is written so the server cannot find the token, and the subscription is paused after a reopen at the time inside it failed
        write(nameDefined());
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(commands.failed("aggregate")).as("reopens at the time inside the token the server failed").isNotEmpty()
                .allSatisfy(reopen -> assertThat(CommandLog.changeStreamField(reopen, "startAtOperationTime")).isNotNull()));
        subscriptionModel.pauseSubscription(subscriptionId);
        // The history is lost at the next reopen, which is the one of the resume
        // Not failNext, since an aggregate the paused run already sent can reach the server after this and use up the one failure
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", "alwaysOn", new Document("errorCode", 286));
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(7))));

        // Then the listener is asked with the resume token the subscription opened at, and takes the subscription over
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(asked).containsExactly(subscriptionId + "@" + ofAnotherCollection.asString()));
        FailPoint.off(mongoClient);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isPaused(subscriptionId)).isTrue());
    }

    @Test
    void a_named_subscription_asks_its_history_loss_listener_with_the_checkpoint_a_resume_gave_when_the_history_is_lost_after_a_resume_at_a_string_holding_the_time_inside_a_refused_resume_token() {
        // Given a listener that takes a subscription over, and a started subscription at a token of another collection
        String subscriptionId = "history-lost-after-the-fall-back-and-a-resume-at-a-time-string";
        CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener((id, lostFrom) -> {
            asked.add(id + "@" + lostFrom.asString());
            return HistoryLossHandling.takeOver(() -> {
            });
        });
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        // A checkpoint that is not a MongoOperationTimeCheckpoint and holds the time inside the token
        Checkpoint timeAsString = new StringBasedCheckpoint(OperationTimeLiveStart.format(requireNonNull(MongoCommons.clusterTimeOf(ofAnotherCollection))));
        assertThat(timeAsString).isNotInstanceOf(MongoOperationTimeCheckpoint.class);
        waitUntilStarted(subscriptionModel.subscribe(subscriptionId, StartAt.checkpoint(ofAnotherCollection), event -> Mono.empty()));
        // Started says only that the change stream was subscribed to, so the fail point waits for the server to accept the token
        await().atMost(10, SECONDS).until(() -> commands.changeStreamsOpened().stream().anyMatch(opened -> opened.reply() != null));
        // An error that is neither 280 nor 286, so every reopen fails before it reads anything, and each opens at the time inside the token again
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", "alwaysOn", new Document("errorCode", 2));

        // When an event is written so the server cannot find the token, and the subscription is paused after a reopen at the time inside it failed
        write(nameDefined());
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(commands.failed("aggregate")).as("reopens at the time inside the token the server failed").isNotEmpty()
                .allSatisfy(reopen -> assertThat(CommandLog.changeStreamField(reopen, "startAtOperationTime")).isNotNull()));
        subscriptionModel.pauseSubscription(subscriptionId);
        // The history is lost at the next reopen, which is the one of the resume
        // Not failNext, since an aggregate the paused run already sent can reach the server after this and use up the one failure
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", "alwaysOn", new Document("errorCode", 286));
        subscriptionModel.resumeSubscription(subscriptionId, StartAt.checkpoint(timeAsString));

        // Then the listener is asked with the checkpoint the resume opened at, not the token, since a resume at a position of its own opens at that position
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(asked).containsExactly(subscriptionId + "@" + timeAsString.asString()));
        FailPoint.off(mongoClient);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isPaused(subscriptionId)).isTrue());
    }

    @Test
    void a_pause_returns_while_a_resume_at_a_checkpoint_that_waits_on_a_lock_reads_it_after_mongodb_refused_the_resume_token() {
        pauseWhileAResumeComparesAPositionThatWaitsOnALock("paused-while-a-resume-compares-a-checkpoint-that-waits", checkpoint -> StartAt.checkpoint(checkpoint));
    }

    @Test
    void a_pause_returns_while_a_resume_at_a_dynamic_position_that_answers_a_checkpoint_that_waits_on_a_lock_reads_it_after_mongodb_refused_the_resume_token() {
        pauseWhileAResumeComparesAPositionThatWaitsOnALock("paused-while-a-resume-compares-a-dynamic-position-that-waits", checkpoint -> StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)));
    }

    @Test
    void a_pause_returns_while_a_resume_of_a_subscription_that_reads_through_springs_change_stream_at_a_dynamic_position_that_answers_a_checkpoint_that_waits_on_a_lock_reads_it_after_mongodb_refused_the_resume_token() {
        useTheChangeStreamOfSpring();
        pauseWhileAResumeComparesAPositionThatWaitsOnALock("paused-while-a-resume-through-springs-change-stream-compares-a-dynamic-position-that-waits", checkpoint -> StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)));
    }

    private void pauseWhileAResumeComparesAPositionThatWaitsOnALock(String subscriptionId, Function<Checkpoint, StartAt> resumeAt) {
        // Given a started subscription at a token of another collection, and a checkpoint that holds the time inside the token
        // and, like application code that waits on a lock, waits on a latch the test holds when a thread that holds the run lock asks it for its string
        AtomicInteger received = new AtomicInteger();
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        CountDownLatch theLockTheApplicationWaitsOn = new CountDownLatch(1);
        CheckpointThatWaitsOnALock timeThatWaits = new CheckpointThatWaitsOnALock(OperationTimeLiveStart.format(requireNonNull(MongoCommons.clusterTimeOf(ofAnotherCollection))), theLockTheApplicationWaitsOn);
        assertThat(timeThatWaits).isNotInstanceOf(MongoOperationTimeCheckpoint.class);
        waitUntilStarted(subscriptionModel.subscribe(subscriptionId, StartAt.checkpoint(ofAnotherCollection), event -> {
            received.incrementAndGet();
            return Mono.empty();
        }));
        // Started says only that the change stream was subscribed to, so the fail point waits for the server to accept the token
        await().atMost(10, SECONDS).until(() -> commands.changeStreamsOpened().stream().anyMatch(opened -> opened.reply() != null));
        // An error that is neither 280 nor 286, so the reopens fail before they read anything, and each opens at the time inside the token again
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", "alwaysOn", new Document("errorCode", 2));
        // The server cannot find the token, so the model records it as refused, and a pause keeps that record
        write(nameDefined());
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(commands.failed("aggregate")).as("reopens at the time inside the token the server failed").isNotEmpty()
                .allSatisfy(reopen -> assertThat(CommandLog.changeStreamField(reopen, "startAtOperationTime")).isNotNull()));
        subscriptionModel.pauseSubscription(subscriptionId);
        FailPoint.off(mongoClient);
        timeThatWaits.waitOnTheLockFromNowOn();
        try {
            // When the subscription is resumed at the position, and is paused again while the reopen reads it
            int receivedBeforeTheResume = received.get();
            // Asynchronous, so the test thread never blocks in a resume that asks the checkpoint for its string under the lock
            CompletableFuture<Subscription> resumed = CompletableFuture.supplyAsync(() -> subscriptionModel.resumeSubscription(subscriptionId, resumeAt.apply(timeThatWaits)));
            // Started says only that the change stream was subscribed to, and the reopen compares when the cursor has arrived. The event written before
            // the pause is delivered again once it has, so the pause waits for the checkpoint to be asked for its string by the thread that holds the run lock, or for that event
            await().atMost(15, SECONDS).until(() -> timeThatWaits.askedWhileTheRunLockWasHeld() || received.get() > receivedBeforeTheResume);
            CompletableFuture<Void> paused = CompletableFuture.runAsync(() -> subscriptionModel.pauseSubscription(subscriptionId));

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
            if (waitingOnTheLock && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> (frame.getClassName().endsWith("$InternalSubscription") && frame.getMethodName().equals("changeStreamOpened")) || (frame.getClassName().endsWith("$Run") && frame.getMethodName().equals("whileOpen"))))) {
                askedWhileTheRunLockWasHeld = true;
                try {
                    theLockItWaitsOn.await(30, SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return time;
        }
    }

    @Test
    void a_pause_after_the_server_cannot_find_the_first_answer_of_a_dynamic_position_leaves_the_resumed_run_to_ask_it_again_and_open_no_later_than_the_refused_token() throws InterruptedException {
        // Given a model that has fallen back to the change stream of Spring, an event written after the time of a token of
        // another collection, and a dynamic position that answers that token first and a position after the event when asked again
        useTheChangeStreamOfSpring();
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        NameDefined written = nameDefined();
        write(written);
        // A write after the event, so the live checkpoint is later than the event's cluster time and not equal to it
        tokenOfAnotherCollection();
        Checkpoint afterTheEvent = liveCheckpoint();
        AtomicInteger answers = new AtomicInteger();
        StartAt startAt = StartAt.dynamic(ctx -> answers.incrementAndGet() == 1 ? StartAt.checkpoint(ofAnotherCollection) : StartAt.checkpoint(afterTheEvent));
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch refusalLogged = new CountDownLatch(1);
        CountDownLatch letTheRefusalGo = new CountDownLatch(1);
        Logger logger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        Appender<ILoggingEvent> holdingTheRefusal = holdingTheFirst(REFUSAL_WARNING, refusalLogged, letTheRefusalGo);
        logger.addAppender(holdingTheRefusal);
        try {
            subscriptionModel.subscribe("paused-at-the-fall-back", startAt, event -> Mono.fromRunnable(() -> delivered.add(event.getId())));
            assertThat(refusalLogged.await(15, SECONDS)).as("the model logged that MongoDB refused the token").isTrue();

            // When it is paused while the model logs the refusal, and resumed once the log has been let go
            subscriptionModel.pauseSubscription("paused-at-the-fall-back");
            letTheRefusalGo.countDown();
            waitUntilStarted(subscriptionModel.resumeSubscription("paused-at-the-fall-back"));
        } finally {
            letTheRefusalGo.countDown();
            logger.detachAppender(holdingTheRefusal);
        }
        NameDefined later = nameDefined();
        write(later);

        // Then the resumed run asks the position again, and since its answer is after the refused token it opens at the time inside the token, so the first event is delivered too
        await().atMost(15, SECONDS).until(() -> delivered.contains(later.eventId()));
        assertThat(delivered).as("events delivered by the resumed run, which opens at the time inside the refused token when the position answers a later one").containsExactly(written.eventId(), later.eventId());
        assertThat(answers).as("times the dynamic position was asked, by the run the pause closed and by the resumed run").hasValue(2);
    }

    @Test
    void a_dynamic_position_answering_a_later_position_the_second_time_still_delivers_the_event_when_the_server_refuses_the_first_answer_before_the_cursor_exists() {
        // Given an event written after the time of a token of another collection, and a dynamic position that answers that token first
        // and a position well after the event when asked again
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        NameDefined written = nameDefined();
        write(written);
        BsonTimestamp wellAfterTheEvent = new BsonTimestamp(MongoCommons.clusterTimeOf(ofAnotherCollection).getTime() + 3600, 0);
        AtomicInteger answers = new AtomicInteger();
        StartAt startAt = StartAt.dynamic(ctx -> StartAt.checkpoint(answers.incrementAndGet() == 1 ? ofAnotherCollection : new MongoOperationTimeCheckpoint(wellAfterTheEvent)));
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();

        // When the server refuses the first aggregate with 280, so the refusal comes before the driver has a cursor
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", 280));
        subscriptionModel.subscribe("refused-before-the-cursor-exists", startAt, event -> Mono.fromRunnable(() -> delivered.add(event.getId())));

        // Then the retry opens no later than the time inside the refused token, so the event is delivered
        await().atMost(15, SECONDS).until(() -> delivered.contains(written.eventId()));
        assertThat(delivered).as("events delivered after the server refused the token before a cursor existed").containsExactly(written.eventId());
        assertThat(answers.get()).as("times the dynamic position was asked, by the refused opening and by the retry").isGreaterThanOrEqualTo(2);
    }

    @Test
    void a_dynamic_position_answering_a_later_position_the_second_time_still_delivers_the_event_when_the_server_refuses_the_first_answer_on_a_getmore_of_the_cursor() {
        // Given an event written after the time of a token of another collection, and a dynamic position that answers that token first
        // and a position well after the event when asked again
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        NameDefined written = nameDefined();
        write(written);
        BsonTimestamp wellAfterTheEvent = new BsonTimestamp(MongoCommons.clusterTimeOf(ofAnotherCollection).getTime() + 3600, 0);
        AtomicInteger answers = new AtomicInteger();
        StartAt startAt = StartAt.dynamic(ctx -> StartAt.checkpoint(answers.incrementAndGet() == 1 ? ofAnotherCollection : new MongoOperationTimeCheckpoint(wellAfterTheEvent)));
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();

        // When the server refuses the first getMore with 280, after the cursor has opened
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 280));
        subscriptionModel.subscribe("refused-after-the-cursor-opened", startAt, event -> Mono.fromRunnable(() -> delivered.add(event.getId())));

        // Then the retry opens no later than the time inside the refused token, so the event is delivered
        await().atMost(15, SECONDS).until(() -> delivered.contains(written.eventId()));
        assertThat(delivered).as("events delivered after the server refused the token on a getMore").containsExactly(written.eventId());
    }

    @Test
    void a_named_subscription_asks_its_history_loss_listener_where_its_dynamic_position_opened_when_the_history_is_lost_after_a_pause_opened_it_again() {
        // Given a model that has fallen back to the change stream of Spring, a listener that takes a subscription over, and a dynamic position answering a live checkpoint
        useTheChangeStreamOfSpring();
        Checkpoint live = liveCheckpoint();
        CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();
        subscriptionModel.addHistoryLossListener((subscriptionId, lostFrom) -> {
            asked.add(subscriptionId + "@" + lostFrom.asString());
            return HistoryLossHandling.takeOver(() -> {
            });
        });
        StartAt startAt = StartAt.dynamic(ctx -> StartAt.checkpoint(live));
        waitUntilStarted(subscriptionModel.subscribe("history-lost-after-a-pause", startAt, event -> Mono.empty()));

        // When it is paused and resumed before it reads a document, and the server has lost the history
        subscriptionModel.pauseSubscription("history-lost-after-a-pause");
        waitUntilStarted(subscriptionModel.resumeSubscription("history-lost-after-a-pause"));
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", 286));

        // Then the listener is asked with the live checkpoint the resumed run opened at, and takes the subscription over
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(asked).containsExactly("history-lost-after-a-pause@" + live.asString()));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isPaused("history-lost-after-a-pause")).isTrue());
    }

    @Test
    void a_dynamic_position_answering_a_catchup_position_is_refused_when_the_model_falls_back_to_the_change_stream_of_spring_while_it_subscribes() {
        // Given a model whose driver cursor turns out unreadable on the first subscription, and a dynamic position that answers the present first and a global checkpoint when it is asked again
        subscriptionModel.shutdown();
        subscriptionModel = modelOver(templateWithoutBatchCursors(), configuration());
        AtomicInteger asked = new AtomicInteger();
        GlobalCheckpoint answered = GlobalCheckpoint.of(0);
        StartAt startAt = StartAt.dynamic(ctx -> asked.incrementAndGet() == 1 ? StartAt.now() : StartAt.checkpoint(answered));

        // When it subscribes
        Subscription subscription = subscriptionModel.subscribe("refused-after-falling-back", startAt, event -> Mono.empty());

        // Then the subscription stops with the refusal, after the handle has answered that it started, since the driver's cursor was asked to open before the position was asked again
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.isRunning("refused-after-falling-back")).isFalse());
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block()).as("subscription started").isTrue();
        assertThat(asked).as("times the position was asked").hasValue(2);
        assertThat(modelLog.list).filteredOn(event -> event.getLevel() == Level.ERROR && event.getThrowableProxy() != null)
                .extracting(event -> event.getThrowableProxy().getClassName())
                .as("exceptions logged as errors").containsOnly(UnsupportedStartAtException.class.getName());
        assertThat(subscriptionModel.readsQuietPositions()).as("reads quiet positions").isFalse();
    }

    @Test
    void a_model_that_cannot_read_the_cursor_of_the_driver_warns_once_however_many_subscriptions_fall_back() {
        // Given
        subscriptionModel.shutdown();
        subscriptionModel = modelOver(templateWithoutBatchCursors(), configuration());
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        waitUntilStarted(subscriptionModel.subscribe("fallback-1", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        waitUntilStarted(subscriptionModel.subscribe("fallback-2", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));

        // When
        write(nameDefined());
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).hasSize(2));

        // Then
        assertThat(modelLog.list).filteredOn(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().contains(QUIET_POSITIONS_NOT_READ_WARNING)).as("warnings that the resume token can't be read").hasSize(1);
    }

    @Test
    void a_model_whose_token_reads_start_failing_after_the_cursor_opened_warns_once_and_delivers_events_through_the_change_stream_of_spring() {
        // Given
        DriverCursorFaults.recordCursors = true;
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        waitUntilStarted(subscriptionModel.subscribe("token-reads-fail", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        await().atMost(10, SECONDS).until(() -> !DriverCursorFaults.cursors.isEmpty());

        // When
        DriverCursorFaults.failTokenReads = true;

        // Then
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(tokenReadWarnings()).as("warnings that the resume token can't be read").hasSize(1));
        assertThat(subscriptionModel.readsQuietPositions()).as("reads quiet positions").isFalse();
        NameDefined matched = nameDefined();
        write(matched);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(matched.eventId()));
        assertThat(tokenReadWarnings()).as("warnings that the resume token can't be read").hasSize(1);
    }

    @Test
    void a_model_whose_driver_cursor_is_opening_the_change_stream_again_keeps_reading_quiet_positions() throws ReflectiveOperationException {
        // Given
        DriverCursorFaults.recordCursors = true;
        CopyOnWriteArrayList<Checkpoint> quietPositions = new CopyOnWriteArrayList<>();
        // Asked once before every wait of a second for a batch, so once per look at the token
        AtomicInteger looks = new AtomicInteger();
        subscriptionModel.addQuietPositionListener(subscriptionId -> {
            looks.incrementAndGet();
            return Mono.just(quietPosition -> Mono.fromRunnable(() -> quietPositions.add(quietPosition)));
        });
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        waitUntilStarted(subscriptionModel.subscribe("opening-again", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        write(nameWasChanged());
        await().atMost(30, SECONDS).until(() -> !quietPositions.isEmpty());
        // The driver empties this reference while it opens the change stream again, and puts a cursor back when it has
        Object driverCursor = DriverCursorFaults.cursors.getFirst();
        Field cursorOfChangeStream = driverCursor.getClass().getDeclaredField("wrapped");
        cursorOfChangeStream.setAccessible(true);
        @SuppressWarnings("unchecked")
        AtomicReference<Object> reference = (AtomicReference<Object>) cursorOfChangeStream.get(driverCursor);
        Object commandCursor = reference.get();
        int looksBeforeTheWindow = looks.get();

        // When
        reference.set(null);
        // Four looks, so at least three token reads find the reference empty, or until the model stops reading quiet positions
        await().atMost(30, SECONDS).until(() -> looks.get() - looksBeforeTheWindow >= 4 || !subscriptionModel.readsQuietPositions());
        reference.set(commandCursor);

        // Then
        assertThat(tokenReadWarnings()).as("warnings that the resume token can't be read").isEmpty();
        assertThat(subscriptionModel.readsQuietPositions()).as("reads quiet positions").isTrue();
        assertThat(looks.get() - looksBeforeTheWindow).as("looks at the token while the cursor was empty").isGreaterThanOrEqualTo(3);
        int quietPositionsBeforeTheNextEvent = quietPositions.size();
        write(nameWasChanged());
        await().atMost(30, SECONDS).untilAsserted(() -> assertThat(quietPositions).as("quiet positions reported after the window").hasSizeGreaterThan(quietPositionsBeforeTheNextEvent));
        NameDefined matched = nameDefined();
        write(matched);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(matched.eventId()));
    }

    @Test
    void a_pause_from_the_thread_holding_the_lock_the_token_of_a_checkpoint_of_the_callers_waits_on_returns_when_the_server_cannot_find_the_token_on_the_driver_cursor() throws Exception {
        // Given a subscription at a checkpoint of the caller's whose token, of another collection, the server accepts as
        // the stream opens and can't find once it reads an event, and whose token, if the model reads it while it handles that
        // refusal, waits on a lock
        TokenReadUnderAnApplicationLock checkpoint = new TokenReadUnderAnApplicationLock(tokenOfAnotherCollection());
        waitUntilStarted(subscriptionModel.subscribe("under-an-application-lock", StartAt.checkpoint(checkpoint), event -> Mono.empty()));
        ExecutorService application = Executors.newSingleThreadExecutor();
        try {
            Future<?> pausing = checkpoint.lockedWhile(application, () -> subscriptionModel.pauseSubscription("under-an-application-lock"));

            // When an event is written, so the server can't find the token, and the thread holding the lock pauses the
            // subscription once the model handles that refusal, while a token read of the model would wait on it
            write(nameDefined());

            // Then the pause returns, the model recorded the refused token, and every token read that waited on the lock finished
            checkpoint.assertTheCallAndTheReadsFinish(pausing, "the pause");
        } finally {
            checkpoint.letGoUnless(application);
        }
    }

    @Test
    void a_cancel_from_the_thread_holding_the_lock_the_token_of_a_checkpoint_of_the_callers_waits_on_returns_when_the_server_cannot_find_the_token_on_the_driver_cursor() throws Exception {
        // Given a subscription at a checkpoint of the caller's whose token, of another collection, the server accepts as
        // the stream opens and can't find once it reads an event, and whose token, if the model reads it while it handles that
        // refusal, waits on a lock
        TokenReadUnderAnApplicationLock checkpoint = new TokenReadUnderAnApplicationLock(tokenOfAnotherCollection());
        waitUntilStarted(subscriptionModel.subscribe("under-an-application-lock", StartAt.checkpoint(checkpoint), event -> Mono.empty()));
        ExecutorService application = Executors.newSingleThreadExecutor();
        try {
            Future<?> cancelling = checkpoint.lockedWhile(application, () -> subscriptionModel.cancelSubscription("under-an-application-lock").block(Duration.ofSeconds(10)));

            // When an event is written, so the server can't find the token, and the thread holding the lock cancels the
            // subscription once the model handles that refusal, while a token read of the model would wait on it
            write(nameDefined());

            // Then the cancel returns, the model recorded the refused token, and every token read that waited on the lock finished
            checkpoint.assertTheCallAndTheReadsFinish(cancelling, "the cancel");
        } finally {
            checkpoint.letGoUnless(application);
        }
    }

    @Test
    void a_pause_from_the_thread_holding_the_lock_the_token_of_a_checkpoint_of_the_callers_waits_on_returns_when_the_server_cannot_find_the_token_on_springs_change_stream() throws Exception {
        // Given a model that has fallen back to the change stream of Spring, whose next change stream answers 280 for its
        // resume token, and a checkpoint of the caller's whose token, if the model reads it while it handles that refusal,
        // waits on a lock
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        useTheChangeStreamOfSpring(nextChangeStream);
        TokenReadUnderAnApplicationLock checkpoint = new TokenReadUnderAnApplicationLock(tokenOfAnotherCollection());
        nextChangeStream.set(refusedOnAnotherThread());
        ExecutorService application = Executors.newSingleThreadExecutor();
        try {
            Future<?> pausing = checkpoint.lockedWhile(application, () -> subscriptionModel.pauseSubscription("under-an-application-lock"));

            // When it subscribes at the checkpoint, and the thread holding the lock pauses the subscription once the model
            // handles the refusal, while a token read of the model would wait on it
            subscriptionModel.subscribe("under-an-application-lock", StartAt.checkpoint(checkpoint), event -> Mono.empty());

            // Then the pause returns, the model recorded the refused token, and every token read that waited on the lock finished
            checkpoint.assertTheCallAndTheReadsFinish(pausing, "the pause");
        } finally {
            checkpoint.letGoUnless(application);
        }
    }

    @Test
    void a_cancel_from_the_thread_holding_the_lock_the_token_of_a_checkpoint_of_the_callers_waits_on_returns_when_the_server_cannot_find_the_token_on_springs_change_stream() throws Exception {
        // Given a model that has fallen back to the change stream of Spring, whose next change stream answers 280 for its
        // resume token, and a checkpoint of the caller's whose token, if the model reads it while it handles that refusal,
        // waits on a lock
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        useTheChangeStreamOfSpring(nextChangeStream);
        TokenReadUnderAnApplicationLock checkpoint = new TokenReadUnderAnApplicationLock(tokenOfAnotherCollection());
        nextChangeStream.set(refusedOnAnotherThread());
        ExecutorService application = Executors.newSingleThreadExecutor();
        try {
            Future<?> cancelling = checkpoint.lockedWhile(application, () -> subscriptionModel.cancelSubscription("under-an-application-lock").block(Duration.ofSeconds(10)));

            // When it subscribes at the checkpoint, and the thread holding the lock cancels the subscription once the model
            // handles the refusal, while a token read of the model would wait on it
            subscriptionModel.subscribe("under-an-application-lock", StartAt.checkpoint(checkpoint), event -> Mono.empty());

            // Then the cancel returns, the model recorded the refused token, and every token read that waited on the lock finished
            checkpoint.assertTheCallAndTheReadsFinish(cancelling, "the cancel");
        } finally {
            checkpoint.letGoUnless(application);
        }
    }

    // A 280 that arrives on a thread of its own, so the token read that waits on the lock never blocks the subscribing test thread
    private static Flux<ChangeStreamEvent<Document>> refusedOnAnotherThread() {
        return Mono.delay(Duration.ofMillis(20)).thenMany(Flux.error(mongoCommandException(280, "cannot find the resume token")));
    }

    @Test
    void a_pause_from_the_thread_holding_the_lock_an_error_that_wraps_a_280_waits_on_returns_when_the_model_handles_that_error_on_springs_change_stream() throws Exception {
        pauseOrCancelFromTheThreadHoldingTheLockAnErrorWaitsOn("the pause", "pause-while-an-error-waits", id -> subscriptionModel.pauseSubscription(id));
    }

    @Test
    void a_cancel_from_the_thread_holding_the_lock_an_error_that_wraps_a_280_waits_on_returns_when_the_model_handles_that_error_on_springs_change_stream() throws Exception {
        pauseOrCancelFromTheThreadHoldingTheLockAnErrorWaitsOn("the cancel", "cancel-while-an-error-waits", id -> subscriptionModel.cancelSubscription(id).block(Duration.ofSeconds(10)));
    }

    private void pauseOrCancelFromTheThreadHoldingTheLockAnErrorWaitsOn(String description, String subscriptionId, Consumer<String> lifecycleCall) throws Exception {
        // Given a model that reads through the change stream of Spring, whose next change stream fails with an error of
        // the application's that wraps a 280 and whose cause, message and string wait on a lock while the model holds a
        // monitor of its own
        AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream = new AtomicReference<>();
        useTheChangeStreamOfSpring(nextChangeStream);
        ErrorReadUnderAnApplicationLock error = new ErrorReadUnderAnApplicationLock(mongoCommandException(280, "cannot find the resume token"));
        nextChangeStream.set(Mono.delay(Duration.ofMillis(20)).thenMany(Flux.error(error)));
        ExecutorService application = Executors.newSingleThreadExecutor();
        try {
            Future<?> call = error.lockedWhile(application, () -> lifecycleCall.accept(subscriptionId));

            // When it subscribes at a token, and the thread holding the lock pauses or cancels the subscription once the
            // model handles the error or reads it under a monitor of its own
            subscriptionModel.subscribe(subscriptionId, StartAt.checkpoint(tokenOfAnotherCollection()), event -> Mono.empty());

            // Then the call returns, and the model never read the error under a monitor of its own
            Throwable callFailure = catchThrowable(() -> call.get(5, SECONDS));
            assertAll(
                    () -> assertThat(callFailure).as(description + " from the thread holding the lock, which a model reading the error under the monitor the call needs never lets return").isNull(),
                    () -> assertThat(error.readsUnderAMonitorOfTheModel).as("reads of the error while the model held a monitor of its own").hasValue(0));
        } finally {
            error.letGoUnless(application);
        }
    }

    /**
     * An error of the application's that wraps a MongoDB error. Reading its cause, message or string while the model
     * holds a monitor of its own waits on an application lock, which another thread may hold while it pauses or cancels
     * the subscription. Every other read returns at once. The thread holding the lock runs its pause or cancel once the
     * model reads the error under a monitor of its own, or once it logs that MongoDB refused the resume token.
     */
    private static final class ErrorReadUnderAnApplicationLock extends RuntimeException {
        private final RuntimeException wrapped;
        private final transient Semaphore applicationLock = new Semaphore(1);
        private final transient CountDownLatch handled = new CountDownLatch(1);
        private final AtomicInteger readsUnderAMonitorOfTheModel = new AtomicInteger();
        private final transient AtomicReference<Future<?>> call = new AtomicReference<>();
        private final transient Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        private final transient AppenderBase<ILoggingEvent> fallbackWarning = new AppenderBase<>() {
            @Override
            protected void append(ILoggingEvent entry) {
                // Only counts down, so the lifecycle call runs on the application thread and never on the logging one
                if (entry.getLevel() == Level.WARN && entry.getFormattedMessage().startsWith(REFUSAL_WARNING)) {
                    handled.countDown();
                }
            }
        };

        ErrorReadUnderAnApplicationLock(RuntimeException wrapped) {
            super(null, null, false, false);
            this.wrapped = wrapped;
            fallbackWarning.start();
            modelLogger.addAppender(fallbackWarning);
        }

        @Override
        public Throwable getCause() {
            waitUnlessOffTheMonitorsOfTheModel();
            return wrapped;
        }

        @Override
        public String getMessage() {
            waitUnlessOffTheMonitorsOfTheModel();
            return "an error of the application's";
        }

        @Override
        public String toString() {
            waitUnlessOffTheMonitorsOfTheModel();
            return ErrorReadUnderAnApplicationLock.class.getSimpleName();
        }

        private void waitUnlessOffTheMonitorsOfTheModel() {
            if (!heldByTheModel()) {
                return;
            }
            readsUnderAMonitorOfTheModel.incrementAndGet();
            handled.countDown();
            try {
                // Bounded, so a deadlocked run frees itself before the test times out
                if (applicationLock.tryAcquire(30, SECONDS)) {
                    applicationLock.release();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // Whether this thread holds the monitor of the model or of an object nested in it, whichever method took it
        private static boolean heldByTheModel() {
            ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(new long[]{Thread.currentThread().threadId()}, true, false)[0];
            return info != null && Arrays.stream(info.getLockedMonitors()).anyMatch(monitor -> monitor.getClassName().startsWith(ReactorMongoSubscriptionModel.class.getName()));
        }

        // The application thread takes the lock, runs lifecycleCall once the model handles the error, and lets the lock go after lifecycleCall returns
        Future<?> lockedWhile(ExecutorService application, Runnable lifecycleCall) throws InterruptedException {
            CountDownLatch taken = new CountDownLatch(1);
            Future<?> submitted = application.submit(() -> {
                applicationLock.acquireUninterruptibly();
                taken.countDown();
                try {
                    if (!handled.await(15, SECONDS)) {
                        throw new AssertionError("The model never handled the error");
                    }
                    lifecycleCall.run();
                } finally {
                    applicationLock.release();
                }
                return null;
            });
            call.set(submitted);
            assertThat(taken.await(10, SECONDS)).as("the application thread took the lock").isTrue();
            return submitted;
        }

        // Lets a read still waiting go, so a failing run does not leave a thread blocked
        void letGoUnless(ExecutorService application) {
            modelLogger.detachAppender(fallbackWarning);
            fallbackWarning.stop();
            Future<?> submitted = call.get();
            if (submitted == null || !submitted.isDone()) {
                applicationLock.release();
            }
            application.shutdownNow();
        }
    }

    /**
     * A checkpoint of the caller's, not one of the model's own, holding a resume token. Reading its token while the
     * model handles a 280 for it waits on an application lock, which another thread may hold while it pauses or
     * cancels the subscription. Every other read returns at once. The thread holding the lock runs its pause or
     * cancel once the model handles the 280, which it shows by reading the token or by logging that MongoDB refused it.
     */
    private static final class TokenReadUnderAnApplicationLock implements Checkpoint {
        private final String asString;
        private final Semaphore applicationLock = new Semaphore(1);
        private final CountDownLatch refusalHandled = new CountDownLatch(1);
        private final CountDownLatch refusalLogged = new CountDownLatch(1);
        private final AtomicInteger readsThatWaited = new AtomicInteger();
        private final AtomicInteger readsThatFinished = new AtomicInteger();
        private final AtomicReference<Future<?>> call = new AtomicReference<>();
        private final Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        private final AppenderBase<ILoggingEvent> refusalWarning = new AppenderBase<>() {
            @Override
            protected void append(ILoggingEvent entry) {
                // Only counts down, so the lifecycle call runs on the application thread and never on the logging one
                if (entry.getLevel() == Level.WARN && entry.getFormattedMessage().startsWith(REFUSAL_WARNING)) {
                    refusalLogged.countDown();
                    refusalHandled.countDown();
                }
            }
        };

        TokenReadUnderAnApplicationLock(Checkpoint token) {
            this.asString = token.asString();
            refusalWarning.start();
            modelLogger.addAppender(refusalWarning);
        }

        @Override
        public String asString() {
            if (readWhileTheRefusalIsHandled()) {
                readsThatWaited.incrementAndGet();
                refusalHandled.countDown();
                try {
                    // Bounded, so a deadlocked run frees itself before the test times out
                    if (applicationLock.tryAcquire(30, SECONDS)) {
                        applicationLock.release();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                readsThatFinished.incrementAndGet();
            }
            return asString;
        }

        // The frames that handle a refusal of the token, so a read of the token moved into either is caught. The token read when the stream opens is outside both
        private static boolean readWhileTheRefusalIsHandled() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                    frame.getClassName().equals(MongoCommons.class.getName()) && frame.getMethodName().equals("refusedResumeToken")
                            || frame.getClassName().equals(ReactorMongoSubscriptionModel.class.getName() + "$Opening") && frame.getMethodName().equals("refusedResumeTokenOrItself")));
        }

        // The application thread takes the lock, runs lifecycleCall once the model handles the 280, and lets the lock go after lifecycleCall returns
        Future<?> lockedWhile(ExecutorService application, Runnable lifecycleCall) throws InterruptedException {
            CountDownLatch taken = new CountDownLatch(1);
            Future<?> submitted = application.submit(() -> {
                applicationLock.acquireUninterruptibly();
                taken.countDown();
                try {
                    if (!refusalHandled.await(15, SECONDS)) {
                        throw new AssertionError("The model never handled a resume token the server cannot find");
                    }
                    lifecycleCall.run();
                } finally {
                    applicationLock.release();
                }
                return null;
            });
            call.set(submitted);
            assertThat(taken.await(10, SECONDS)).as("the application thread took the lock").isTrue();
            return submitted;
        }

        void assertTheCallAndTheReadsFinish(Future<?> lifecycleCall, String description) throws InterruptedException {
            Throwable callFailure = catchThrowable(() -> lifecycleCall.get(5, SECONDS));
            boolean warned = refusalLogged.await(5, SECONDS);
            // A read off the lock finishes only once the application thread lets the lock go
            Throwable readsFailure = catchThrowable(() -> await().atMost(5, SECONDS).until(() -> readsThatFinished.get() == readsThatWaited.get()));
            assertAll(
                    () -> assertThat(callFailure).as(description + " from the thread holding the lock, which a model holding its own lock while it reads the token never lets return").isNull(),
                    () -> assertThat(warned).as("the model recorded the refused token, as the warning that MongoDB refused to resume says").isTrue(),
                    () -> assertThat(readsFailure).as("token reads that finished, of " + readsThatWaited.get() + " that waited on the lock, " + readsThatFinished.get() + " did").isNull());
        }

        // Lets a token read still waiting go, so a failing run does not leave a thread blocked
        void letGoUnless(ExecutorService application) {
            modelLogger.detachAppender(refusalWarning);
            refusalWarning.stop();
            Future<?> submitted = call.get();
            if (submitted == null || !submitted.isDone()) {
                applicationLock.release();
            }
            application.shutdownNow();
        }
    }

    private List<ILoggingEvent> tokenReadWarnings() {
        return modelLog.list.stream().filter(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().contains(QUIET_POSITIONS_NOT_READ_WARNING)).toList();
    }

    // A quiet position handler that is called once per position the model finds, and refuses to write it
    private AtomicInteger refusingCheckpointWrites() {
        AtomicInteger handedOver = new AtomicInteger();
        subscriptionModel.addQuietPositionListener(subscriptionId -> Mono.just(quietPosition -> {
            handedOver.incrementAndGet();
            return refusedCheckpointWrite(subscriptionId);
        }));
        return handedOver;
    }

    private static Mono<Void> refusedCheckpointWrite(String subscriptionId) {
        return Mono.error(new CheckpointWriteConditionNotFulfilledException(subscriptionId, OptionalLong.empty(), CheckpointWriteCondition.any()));
    }

    private static BsonDocument resumeTokenOf(Checkpoint checkpoint) {
        return ((MongoResumeTokenCheckpoint) checkpoint).resumeToken;
    }

    private static MongoCommandException mongoCommandException(int code, String message) {
        return new MongoCommandException(new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(code)).append("errmsg", new BsonString(message)), new ServerAddress());
    }

    // Holds the thread that logs the first warning starting with prefix until letGo, so a test can act while the model is there
    private static Appender<ILoggingEvent> holdingTheFirst(String prefix, CountDownLatch logged, CountDownLatch letGo) {
        AtomicBoolean held = new AtomicBoolean();
        AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {
            @Override
            protected void append(ILoggingEvent event) {
                if (event.getLevel() == Level.WARN && event.getFormattedMessage().startsWith(prefix) && held.compareAndSet(false, true)) {
                    logged.countDown();
                    try {
                        // Bounded, so a test that fails before it lets go doesn't leave the reading thread blocked
                        letGo.await(30, SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        };
        appender.start();
        return appender;
    }

    private static ReactorMongoSubscriptionModelConfig configuration() {
        return ReactorMongoSubscriptionModelConfig.withConfig().backoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS));
    }

    private ReactorMongoSubscriptionModel modelOver(ReactiveMongoTemplate template, ReactorMongoSubscriptionModelConfig config) {
        return new ReactorMongoSubscriptionModel(template, eventCollection, TimeRepresentation.RFC_3339_STRING, config);
    }

    // The model opens its change stream on the collection this template hands out, and a publisher that
    // isn't the driver's own has no cursor to read the resume token from
    private ReactiveMongoTemplate templateWithoutBatchCursors() {
        return templateWithoutBatchCursors(new AtomicReference<>());
    }

    private ReactiveMongoTemplate templateWithoutBatchCursors(AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream) {
        return new ReactiveMongoTemplate(subscriberClient, databaseName) {
            @Override
            public Mono<MongoCollection<Document>> getCollection(String collectionName) {
                return super.getCollection(collectionName).map(ReactorMongoSubscriptionModelDriverCursorTest::collectionWithoutBatchCursors);
            }

            @Override
            @SuppressWarnings("unchecked")
            public <T> Flux<ChangeStreamEvent<T>> changeStream(String database, String collectionName, ChangeStreamOptions options, Class<T> targetType) {
                Flux<ChangeStreamEvent<Document>> instead = nextChangeStream.getAndSet(null);
                return instead == null ? super.changeStream(database, collectionName, options, targetType) : (Flux<ChangeStreamEvent<T>>) (Flux<?>) instead;
            }
        };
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

    private Checkpoint liveCheckpoint() {
        return requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
    }

    // A token of a document inserted into another collection
    private Checkpoint tokenOfAnotherCollection() {
        MongoCollection<Document> other = mongoClient.getDatabase(databaseName).getCollection("other-" + UUID.randomUUID());
        BsonTimestamp before = requireNonNull(Mono.from(mongoClient.getDatabase(databaseName).runCommand(new Document("ping", 1))).block()).get("operationTime", BsonTimestamp.class);
        Mono.from(other.insertOne(new Document("marker", 1))).block();
        ChangeStreamDocument<Document> inserted = requireNonNull(Flux.from(other.watch().startAtOperationTime(before)).blockFirst(Duration.ofSeconds(10)));
        return new MongoResumeTokenCheckpoint(requireNonNull(inserted.getResumeToken()));
    }

    // The first subscription finds out that the driver's cursor can't be read, and the model reads through Spring's changeStream from then on
    private void useTheChangeStreamOfSpring() {
        useTheChangeStreamOfSpring(new AtomicReference<>());
    }

    // The next change stream the model opens is the one nextChangeStream holds when it holds one
    private void useTheChangeStreamOfSpring(AtomicReference<Flux<ChangeStreamEvent<Document>>> nextChangeStream) {
        subscriptionModel.shutdown();
        subscriptionModel = modelOver(templateWithoutBatchCursors(nextChangeStream), configuration());
        waitUntilStarted(subscriptionModel.subscribe("first-to-fall-back", NAME_DEFINED_ONLY, StartAt.now(), event -> Mono.empty()));
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(subscriptionModel.readsQuietPositions()).as("reads quiet positions").isFalse());
        // Cancelled so its change stream can't take a getMore failure meant for the subscription under test
        subscriptionModel.cancelSubscription("first-to-fall-back").block(Duration.ofSeconds(10));
        assertThat(subscriptionModel.isRunning("first-to-fall-back")).as("first-to-fall-back is running").isFalse();
    }

    private record PausedWhileItAnswered(AtomicInteger answers, List<String> delivered, NameDefined written) {
    }

    // Subscribes at a dynamic position whose first answer waits until the subscription has been paused and resumed and is
    // then a live checkpoint, whose second answer, the resumed run's, is a token of another collection, which the server
    // accepts as the stream opens and can't find once it reads an event, and whose answers after that are the live
    // checkpoint. beforeTheFirstAnswerIsLetGo runs after the resume, and an event is written once the subscribe that
    // started the run the pause closed has returned
    private PausedWhileItAnswered pauseWhileTheFirstAnswerWaits(Runnable beforeTheFirstAnswerIsLetGo) throws InterruptedException {
        Checkpoint live = liveCheckpoint();
        Checkpoint ofAnotherCollection = tokenOfAnotherCollection();
        AtomicInteger answers = new AtomicInteger();
        CountDownLatch firstAnswerAsked = new CountDownLatch(1);
        CountDownLatch letFirstAnswerGo = new CountDownLatch(1);
        StartAt startAt = StartAt.dynamic(ctx -> {
            int answer = answers.incrementAndGet();
            if (answer == 1) {
                firstAnswerAsked.countDown();
                try {
                    // Bounded, so a failure before the test lets it go doesn't leave the subscriber thread blocked
                    letFirstAnswerGo.await(30, SECONDS);
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
            return answer == 2 ? StartAt.checkpoint(ofAnotherCollection) : StartAt.checkpoint(live);
        });
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch eventDelivered = new CountDownLatch(1);
        AtomicReference<Throwable> subscribeFailure = new AtomicReference<>();
        Thread subscriber = new Thread(() -> subscriptionModel.subscribe("paused-while-it-answered", startAt, event -> Mono.fromRunnable(() -> {
            delivered.add(event.getId());
            eventDelivered.countDown();
        })));
        subscriber.setUncaughtExceptionHandler((thread, throwable) -> subscribeFailure.set(throwable));
        subscriber.start();
        assertThat(firstAnswerAsked.await(10, SECONDS)).isTrue();
        subscriptionModel.pauseSubscription("paused-while-it-answered");
        waitUntilStarted(subscriptionModel.resumeSubscription("paused-while-it-answered"));
        beforeTheFirstAnswerIsLetGo.run();
        letFirstAnswerGo.countDown();
        subscriber.join(SECONDS.toMillis(10));
        assertThat(subscriber.isAlive()).isFalse();
        assertThat(subscribeFailure).hasNullValue();
        NameDefined written = nameDefined();
        write(written);
        // The wait doesn't fail on its own, so the assertions of the test say what went wrong
        eventDelivered.await(15, SECONDS);
        return new PausedWhileItAnswered(answers, delivered, written);
    }

    private static void waitUntilStarted(Subscription subscription) {
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block()).as("subscription %s started", subscription.id()).isTrue();
    }

    private NameDefined nameDefined() {
        return new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
    }

    private NameWasChanged nameWasChanged() {
        return new NameWasChanged(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name2");
    }

    private void write(DomainEvent event) {
        mongoEventStore.write(UUID.randomUUID().toString(), 0, serialize(event)).block();
    }

    private Flux<CloudEvent> serialize(DomainEvent e) {
        return Flux.just(CloudEventBuilder.v1()
                .withId(e.eventId())
                .withSource(URI.create("http://name"))
                .withType(e.getClass().getName())
                .withTime(toLocalDateTime(e.timestamp()).atOffset(UTC))
                .withSubject(e.name())
                .withDataContentType("application/json")
                .withData(unchecked(objectMapper::writeValueAsBytes).apply(e))
                .build());
    }
}
