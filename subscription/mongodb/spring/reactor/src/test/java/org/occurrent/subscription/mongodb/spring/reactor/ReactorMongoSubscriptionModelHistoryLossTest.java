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
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.HistoryLostException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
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
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;
import reactor.test.StepVerifier;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.time.ZoneOffset.UTC;
import static java.time.temporal.ChronoUnit.MILLIS;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.functional.CheckedFunction.unchecked;
import static org.occurrent.time.TimeConversion.toLocalDateTime;

/**
 * MongoDB answers error 286 when the oplog no longer reaches back to the position a subscription opens at.
 * A fail point makes the subscription model client answer it once.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoSubscriptionModelHistoryLossTest {

    private static final String SUBSCRIBER_APPLICATION_NAME = "history-loss-subscriber";
    private static final int HISTORY_LOST = 286;
    private static final int FAILED_TO_PARSE = 9;
    private static final int UNKNOWN_ERROR = 8;
    private static final int CHANGE_STREAM_FATAL_ERROR = 280;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final ObjectMapper objectMapper = new ObjectMapper();
    // Writes the events and is never failed
    private MongoClient mongoClient;
    // Used by the subscription model and the only client the fail point fails
    private MongoClient subscriberClient;
    private String databaseName;
    private String eventCollection;
    private CommandLog commands;
    private ReactorMongoEventStore mongoEventStore;
    private ReactorMongoSubscriptionModel subscriptionModel;
    private final Disposable.Composite unnamedSubscriptions = Disposables.composite();
    private final HistoryLossOnCue loss = new HistoryLossOnCue();
    private final CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();
    private final ListAppender<ILoggingEvent> modelLog = new ListAppender<>();
    private Checkpoint start;
    private Level originalLogLevel;

    @BeforeEach
    void createClients() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactivehistoryloss");
        databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        eventCollection = "events-" + UUID.randomUUID();
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString)
                .applicationName(SUBSCRIBER_APPLICATION_NAME).addCommandListener(commands).build());
        ReactiveTransactionManager transactionManager = new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName));
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection).transactionConfig(transactionManager).timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        mongoEventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(mongoClient, databaseName), eventStoreConfig);
        Logger logger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        originalLogLevel = logger.getLevel();
        logger.setLevel(Level.INFO);
        modelLog.list = new CopyOnWriteArrayList<>();
        modelLog.start();
        logger.addAppender(modelLog);
    }

    @AfterEach
    void shutdown() {
        Logger logger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        logger.detachAppender(modelLog);
        logger.setLevel(originalLogLevel);
        modelLog.stop();
        // shutdown() leaves an unnamed Flux subscription running, and one that outlives its test retries forever
        unnamedSubscriptions.dispose();
        if (subscriptionModel != null) {
            subscriptionModel.shutdown();
        }
        FailPoint.off(mongoClient);
        subscriberClient.close();
        mongoClient.close();
    }

    @Test
    void a_named_subscription_whose_history_is_lost_when_the_model_does_not_restart_it_logs_what_to_do_when_instances_compete() {
        subscriptionModel = modelOver(false);
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        subscriptionModel.subscribe("sub", null, StartAt.now(), event -> Mono.empty());

        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(modelLog.list).as("what the model logged about the lost history")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("will not restart subscription"))
                .singleElement().satisfies(event -> assertThat(event.getFormattedMessage()).contains("subscription sub")
                        .contains("Consider removing its checkpoint from the durable storage when one stores it, or use a catch-up subscription to get up to speed if needed. ")
                        .doesNotContain("Consider removing the subscription from the durable storage")
                        .contains(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT).doesNotContain(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)));
    }

    @Test
    void an_unnamed_subscription_whose_history_is_lost_when_the_model_does_not_restart_it_logs_nothing_about_instances_that_compete() {
        subscriptionModel = modelOver(false);
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        unnamedSubscriptions.add(subscriptionModel.subscribe(null, StartAt.now()).subscribe(event -> {
        }, error -> {
        }));

        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(modelLog.list).as("what the model logged about the lost history")
                .filteredOn(event -> event.getLevel() == Level.ERROR && event.getFormattedMessage().contains("will not restart subscription"))
                .singleElement().satisfies(event -> assertThat(event.getFormattedMessage()).contains("the subscription").doesNotContain("stop every instance")
                        .contains("will not restart subscription! Consider using a catch-up subscription to get up to speed if needed.")
                        .doesNotContain("durable storage").doesNotContain("checkpoint")));
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_fails_with_the_start_when_the_model_restarts_lost_subscriptions() {
        verifiesTheFluxFailsWithTheStart(true);
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_fails_with_the_start_when_the_model_ends_lost_subscriptions() {
        verifiesTheFluxFailsWithTheStart(false);
    }

    private void verifiesTheFluxFailsWithTheStart(boolean restartLostSubscriptions) {
        subscriptionModel = modelOver(restartLostSubscriptions);
        Checkpoint start = subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10));
        NameDefined written = nameDefined();
        write(written);

        StepVerifier.create(subscriptionModel.subscribeFailingIfStartLost(null, StartAt.checkpoint(start)).map(CloudEvent::getId).take(1))
                .expectNext(written.eventId())
                .expectComplete()
                .verify(Duration.ofSeconds(10));

        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));
        // Bounded, since a model that restarts the Flux from the present never ends it
        StepVerifier.create(subscriptionModel.subscribeFailingIfStartLost(null, StartAt.checkpoint(start)).take(Duration.ofSeconds(3)))
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class,
                        lost -> assertThat(lost.lostFrom().asString()).isEqualTo(requireNonNull(start).asString())))
                .verify(Duration.ofSeconds(15));
    }

    @Test
    void a_flux_that_fails_on_history_loss_fails_with_the_start_when_the_oplog_lost_it_and_never_opens_a_second_change_stream_when_the_model_restarts_lost_subscriptions() {
        verifiesTheFluxThatFailsOnHistoryLossFailsWithTheStart(true);
    }

    @Test
    void a_flux_that_fails_on_history_loss_fails_with_the_start_when_the_oplog_lost_it_and_never_opens_a_second_change_stream_when_the_model_ends_lost_subscriptions() {
        verifiesTheFluxThatFailsOnHistoryLossFailsWithTheStart(false);
    }

    private void verifiesTheFluxThatFailsOnHistoryLossFailsWithTheStart(boolean restartLostSubscriptions) {
        subscriptionModel = modelOver(restartLostSubscriptions);
        Checkpoint start = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        NameDefined written = nameDefined();
        write(written);
        StepVerifier.create(subscriptionModel.subscribeFailingOnHistoryLoss(null, StartAt.checkpoint(start)).map(CloudEvent::getId).take(1))
                .expectNext(written.eventId())
                .expectComplete()
                .verify(Duration.ofSeconds(10));
        int openedBefore = commands.changeStreamsOpened().size();
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        StepVerifier.create(subscriptionModel.subscribeFailingOnHistoryLoss(null, StartAt.checkpoint(start)))
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class,
                        lost -> assertThat(lost.lostFrom().asString()).isEqualTo(start.asString())))
                .verify(Duration.ofSeconds(15));

        assertThat(commands.changeStreamsOpened()).as("change streams opened by the Flux that lost its start").hasSize(openedBefore + 1);
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_fails_with_the_checkpoint_a_dynamic_start_answered_and_never_opens_a_second_change_stream_when_the_model_restarts_lost_subscriptions() {
        subscriptionModel = modelOver(true);
        Checkpoint start = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        int openedBefore = commands.changeStreamsOpened().size();
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        // Bounded, since a model that restarts the Flux from the present never ends it
        StepVerifier.create(subscriptionModel.subscribeFailingIfStartLost(null, StartAt.dynamic(() -> StartAt.checkpoint(start))).take(Duration.ofSeconds(3)))
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class, lost -> {
                    assertThat(lost.lostFrom().asString()).isEqualTo(start.asString());
                    assertThat(lost).hasRootCauseInstanceOf(com.mongodb.MongoCommandException.class);
                }))
                .verify(Duration.ofSeconds(15));

        assertThat(commands.changeStreamsOpened()).as("change streams opened by the Flux that lost its start").hasSize(openedBefore + 1);
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_fails_with_the_checkpoint_a_dynamic_start_answered_after_it_first_answered_now() {
        subscriptionModel = modelOver(true);
        Checkpoint start = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        AtomicInteger supplierCalls = new AtomicInteger();
        // FailedToParse makes the model give the dynamic start back, so the retry asks the supplier again
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", FAILED_TO_PARSE));
        StartAt startAt = StartAt.dynamic(() -> {
            if (supplierCalls.incrementAndGet() == 1) {
                return StartAt.now();
            }
            failNextAggregateFromAnyThread(HISTORY_LOST);
            return StartAt.checkpoint(start);
        });

        StepVerifier.create(subscriptionModel.subscribeFailingIfStartLost(null, startAt).take(Duration.ofSeconds(3)))
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class,
                        lost -> assertThat(lost.lostFrom().asString()).isEqualTo(start.asString())))
                .verify(Duration.ofSeconds(15));

        assertAll(
                () -> assertThat(commands.changeStreamsOpened()).as("change streams opened by the Flux that lost its start").hasSize(2),
                () -> assertThat(supplierCalls).as("calls to the supplier").hasValue(2)
        );
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_is_restarted_when_a_dynamic_start_answered_now_and_the_history_is_lost_as_it_reopens_at_the_recorded_present() {
        AtomicInteger supplierCalls = new AtomicInteger();

        verifiesTheRestartWhenTheHistoryIsLostAsItReopensAtTheRecordedPresent(StartAt.dynamic(() -> {
            supplierCalls.incrementAndGet();
            return StartAt.now();
        }));

        assertThat(supplierCalls).as("calls to the supplier").hasValue(1);
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_is_restarted_when_it_started_at_now_and_the_history_is_lost_as_it_reopens_at_the_recorded_present() {
        verifiesTheRestartWhenTheHistoryIsLostAsItReopensAtTheRecordedPresent(StartAt.now());
    }

    private void verifiesTheRestartWhenTheHistoryIsLostAsItReopensAtTheRecordedPresent(StartAt startAt) {
        subscriptionModel = modelOver(true);
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<Throwable> failures = new CopyOnWriteArrayList<>();
        // Armed as the first opening fails, so it is the retry that loses its history
        commands.whenNextFails("aggregate", () -> failNextAggregateFromAnyThread(HISTORY_LOST));
        // An error the driver doesn't retry by itself and that leaves the recorded position in place
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", UNKNOWN_ERROR));

        unnamedSubscriptions.add(subscriptionModel.subscribeFailingIfStartLost(null, startAt).subscribe(event -> delivered.add(event.getId()), failures::add));

        await().atMost(10, SECONDS).until(() -> commands.changeStreamsOpened().size() >= 3 || !failures.isEmpty());
        assertThat(failures).isEmpty();
        // Written until one arrives, since the restarted change stream may not have opened on the server yet
        await().atMost(10, SECONDS).untilAsserted(() -> {
            write(nameDefined());
            assertThat(delivered).as("delivered by the restarted change stream").isNotEmpty();
        });
        assertAll(
                () -> assertThat(failures).isEmpty(),
                () -> assertThat(commands.changeStreamsOpened()).as("change streams opened, the first one, the retry and the restarted one").hasSize(3),
                () -> assertThat(commands.changeStreamsOpened().get(1).failure()).as("what the retry failed with")
                        .isInstanceOfSatisfying(MongoCommandException.class, failure -> assertThat(failure.getErrorCode()).isEqualTo(HISTORY_LOST)),
                () -> assertThat(modelLog.list).extracting(ILoggingEvent::getFormattedMessage).as("the restart from the present")
                        .anyMatch(message -> message.contains("will restart subscription from current time"))
        );
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_fails_with_the_earlier_checkpoint_a_dynamic_start_answered_after_its_resume_token_was_refused() {
        subscriptionModel = modelOver(true);
        Checkpoint earlier = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        BsonDocument refusedToken = resumeTokenOfAnotherCollectionLaterThan(((MongoOperationTimeCheckpoint) earlier).operationTime);
        AtomicInteger supplierCalls = new AtomicInteger();
        // Forced, since the server accepts a token of another collection until a later event exists
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", CHANGE_STREAM_FATAL_ERROR));
        StartAt startAt = StartAt.dynamic(() -> {
            if (supplierCalls.incrementAndGet() == 1) {
                return StartAt.checkpoint(new MongoResumeTokenCheckpoint(refusedToken));
            }
            failNextAggregateFromAnyThread(HISTORY_LOST);
            return StartAt.checkpoint(earlier);
        });

        StepVerifier.create(subscriptionModel.subscribeFailingIfStartLost(null, startAt).take(Duration.ofSeconds(3)))
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class,
                        lost -> assertThat(lost.lostFrom().asString()).isEqualTo(earlier.asString())))
                .verify(Duration.ofSeconds(15));

        assertAll(
                () -> assertThat(commands.changeStreamsOpened()).as("change streams opened by the Flux that lost its start").hasSize(2),
                () -> assertThat(supplierCalls).as("calls to the supplier").hasValue(2)
        );
    }

    @Test
    void a_flux_that_fails_if_its_start_is_lost_is_restarted_when_a_dynamic_start_answered_now_and_the_model_restarts_lost_subscriptions() {
        subscriptionModel = modelOver(true);
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<Throwable> failures = new CopyOnWriteArrayList<>();
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        unnamedSubscriptions.add(subscriptionModel.subscribeFailingIfStartLost(null, StartAt.dynamic(() -> StartAt.now())).subscribe(event -> delivered.add(event.getId()), failures::add));

        await().atMost(10, SECONDS).until(() -> commands.changeStreamsOpened().size() == 2);
        // Written until one arrives, since the restarted change stream may not have opened on the server yet
        await().atMost(10, SECONDS).untilAsserted(() -> {
            write(nameDefined());
            assertThat(delivered).as("delivered by the restarted change stream").isNotEmpty();
        });
        assertThat(failures).isEmpty();
        assertThat(commands.changeStreamsOpened()).as("change streams opened, the lost one and the restarted one").hasSize(2);
    }

    @Test
    void a_flux_that_fails_on_history_loss_fails_when_the_oplog_loses_the_history_after_it_read_and_does_not_start_again_from_the_present_when_the_model_restarts_lost_subscriptions() {
        verifiesTheFluxThatFailsOnHistoryLossFailsAfterReading(true);
    }

    @Test
    void a_flux_that_fails_on_history_loss_fails_when_the_oplog_loses_the_history_after_it_read_and_does_not_start_again_from_the_present_when_the_model_ends_lost_subscriptions() {
        verifiesTheFluxThatFailsOnHistoryLossFailsAfterReading(false);
    }

    private void verifiesTheFluxThatFailsOnHistoryLossFailsAfterReading(boolean restartLostSubscriptions) {
        subscriptionModel = modelOver(restartLostSubscriptions);
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<Throwable> failures = new CopyOnWriteArrayList<>();
        unnamedSubscriptions.add(subscriptionModel.subscribeFailingOnHistoryLoss(null, StartAt.now()).subscribe(event -> delivered.add(event.getId()), failures::add));
        await().atMost(10, SECONDS).until(() -> commands.changeStreamsOpened().size() == 1);
        NameDefined first = nameDefined();
        write(first);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(first.eventId()));

        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", HISTORY_LOST));

        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(failures).hasSize(1));
        NameDefined afterTheLoss = nameDefined();
        write(afterTheLoss);
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(6)).untilAsserted(() -> {
            assertThat(failures.getFirst()).isInstanceOfSatisfying(HistoryLostException.class, lost -> assertThat(lost.lostFrom().asString()).as("position it had read to").isNotBlank());
            assertThat(commands.changeStreamsOpened()).as("change streams opened, so none from the present").hasSize(1);
            assertThat(delivered).as("delivered").containsExactly(first.eventId());
        });
    }

    @Test
    void a_flux_that_fails_on_history_loss_and_lost_its_history_before_it_read_anything_from_now_fails_with_the_position_it_opened_at() {
        subscriptionModel = modelOver(true);
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        StepVerifier.create(subscriptionModel.subscribeFailingOnHistoryLoss(null, StartAt.now()))
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class, lost -> {
                    CommandLog.Sent opened = commands.changeStreamsOpened().getFirst();
                    assertThat(BsonDocument.parse(lost.lostFrom().asString()).getTimestamp("operationTime"))
                            .as("the operation time of the lost position, and the one the change stream opened at")
                            .isEqualTo(opened.changeStreamStage().getTimestamp("startAtOperationTime"));
                }))
                .verify(Duration.ofSeconds(15));

        assertThat(commands.changeStreamsOpened()).as("change streams opened").hasSize(1);
    }

    @Test
    void a_paused_subscription_resumed_at_a_position_continues_from_there_and_not_from_the_position_it_had_read_to() {
        subscriptionModel = modelOver(false);
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        waitUntilStarted(subscriptionModel.subscribe("sub", null, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId()))));
        NameDefined first = nameDefined();
        write(first);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).containsExactly(first.eventId()));
        subscriptionModel.pauseSubscription("sub");
        NameDefined skipped = nameDefined();
        write(skipped);
        Checkpoint afterSkipped = subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10));
        NameDefined resumed = nameDefined();
        write(resumed);

        subscriptionModel.resumeSubscription("sub", StartAt.checkpoint(afterSkipped));

        await().atMost(10, SECONDS).until(() -> delivered.contains(resumed.eventId()));
        assertThat(delivered).as("the event written while it was paused and before the position it resumed at is not delivered").containsExactly(first.eventId(), resumed.eventId());
        assertThat(subscriptionModel.isRunning("sub")).isTrue();
        assertThat(subscriptionModel.isPaused("sub")).isFalse();
    }

    @Test
    void a_listener_that_takes_a_subscription_over_when_its_start_is_lost_has_it_paused_and_its_task_run_instead_of_the_model_restarting_it() {
        verifiesTheListenerTakesTheSubscriptionOverWhenTheHistoryFromItsStartIsLost(StartAt::checkpoint);
    }

    @Test
    void a_listener_is_asked_about_the_position_a_dynamic_start_answered_when_the_history_from_it_is_lost() {
        verifiesTheListenerTakesTheSubscriptionOverWhenTheHistoryFromItsStartIsLost(start -> StartAt.dynamic(() -> StartAt.checkpoint(start)));
    }

    private void verifiesTheListenerTakesTheSubscriptionOverWhenTheHistoryFromItsStartIsLost(Function<Checkpoint, StartAt> startAtFrom) {
        subscriptionModel = modelOver(true);
        Checkpoint start = subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10));
        write(nameDefined());
        CopyOnWriteArrayList<String> asked = new CopyOnWriteArrayList<>();
        AtomicBoolean pausedWhenTheTaskRan = new AtomicBoolean();
        AtomicBoolean taskRan = new AtomicBoolean();
        subscriptionModel.addHistoryLossListener((subscriptionId, lostFrom) -> {
            asked.add(subscriptionId + "@" + lostFrom.asString());
            return HistoryLossHandling.takeOver(() -> {
                pausedWhenTheTaskRan.set(subscriptionModel.isPaused("sub"));
                taskRan.set(true);
            });
        });
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        subscriptionModel.subscribe("sub", null, startAtFrom.apply(requireNonNull(start)), event -> Mono.empty());

        // A model that restarts the subscription opens a second change stream instead
        await().atMost(10, SECONDS).until(() -> taskRan.get() || commands.changeStreamsOpened().size() > 1);
        assertThat(taskRan).as("the task of the listener ran").isTrue();
        assertThat(asked).containsExactly("sub@" + requireNonNull(start).asString());
        assertThat(pausedWhenTheTaskRan).as("paused when the task ran").isTrue();
        assertThat(subscriptionModel.isPaused("sub")).isTrue();
        assertThat(subscriptionModel.isRunning("sub")).isFalse();
        assertThat(commands.changeStreamsOpened()).as("the subscription is not read again").hasSize(1);
    }

    @Test
    void a_history_loss_reported_by_a_run_that_was_cancelled_meanwhile_does_not_reach_the_listeners_of_the_subscription_made_in_its_place() throws InterruptedException {
        // Given a change stream that reports its history lost, to a model that has not asked the listeners yet
        Thread reporter = subscribedWhoseHistoryLossIsReportedAndHeld();

        // When the subscription is cancelled and made again
        subscriptionModel.cancelSubscription("sub").block(Duration.ofSeconds(5));
        subscriptionModel.subscribe("sub", null, StartAt.checkpoint(start), event -> Mono.empty());
        loss.release();
        reporter.join(10_000);

        // Then
        assertAll(
                () -> assertThat(asked).as("positions the listener was asked about").isEmpty(),
                () -> assertThat(reporter.isAlive()).as("the thread that reported the loss is still running").isFalse(),
                () -> assertThat(loss.checkedOn.get()).as("the thread the model read the error code on").isSameAs(reporter),
                () -> assertThat(subscriptionModel.isRunning("sub")).as("the subscription made in its place runs").isTrue()
        );
    }

    @Test
    void a_history_loss_reported_by_the_run_that_is_current_reaches_the_listeners() throws InterruptedException {
        // Given a change stream that reports its history lost, to a model that has not asked the listeners yet
        Thread reporter = subscribedWhoseHistoryLossIsReportedAndHeld();

        // When nothing happens to the subscription meanwhile
        loss.release();
        reporter.join(10_000);

        // Then
        assertAll(
                () -> assertThat(asked).as("positions the listener was asked about").containsExactly("sub@" + start.asString()),
                () -> assertThat(reporter.isAlive()).as("the thread that reported the loss is still running").isFalse(),
                () -> assertThat(loss.checkedOn.get()).as("the thread the model read the error code on").isSameAs(reporter)
        );
    }

    // The returned thread reports the loss, and the model is held on it at its read of the error code, before the listeners
    private Thread subscribedWhoseHistoryLossIsReportedAndHeld() throws InterruptedException {
        TemplateWhoseNextOpenLosesItsHistory template = new TemplateWhoseNextOpenLosesItsHistory(subscriberClient, databaseName);
        subscriptionModel = modelOver(template, false);
        start = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        subscriptionModel.addHistoryLossListener((subscriptionId, lostFrom) -> {
            asked.add(subscriptionId + "@" + lostFrom.asString());
            return HistoryLossHandling.leaveToSubscriptionModel();
        });
        template.nextOpenIs(loss.opens());
        subscriptionModel.subscribe("sub", null, StartAt.checkpoint(start), event -> Mono.empty());
        assertThat(loss.opened.await(10, SECONDS)).as("the change stream was opened").isTrue();
        Thread reporter = loss.reportedOnAThreadOfItsOwn();
        assertThat(loss.checkingErrorCode.await(10, SECONDS)).as("the model reads the error code").isTrue();
        return reporter;
    }

    @Test
    void a_named_subscription_that_loses_its_history_after_it_started_fails_a_later_wait_with_the_position_it_lost() {
        subscriptionModel = modelOver(false);
        Checkpoint checkpoint = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        // Only the getMore fails, so the change stream has opened and the subscription has started before the loss
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "getMore", new Document("errorCode", HISTORY_LOST));

        Subscription subscription = subscriptionModel.subscribe("sub", null, StartAt.checkpoint(checkpoint), event -> Mono.empty());
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(modelLog.list).as("what the model logged about the lost history")
                .anyMatch(event -> event.getFormattedMessage().contains("will not restart subscription")));
        assertThat(commands.changeStreamsOpened()).as("change streams opened").hasSize(1);

        // Retried since the failure is logged a moment before the subscription ends
        await().atMost(10, SECONDS).untilAsserted(() -> StepVerifier.create(subscription.waitUntilStarted())
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class, lost -> {
                    assertThat(lost.lostFrom().asString()).as("lost position").isEqualTo(checkpoint.asString());
                    assertThat(lost).rootCause().isInstanceOfSatisfying(MongoCommandException.class,
                            cause -> assertThat(cause.getErrorCode()).isEqualTo(HISTORY_LOST));
                }))
                .verify(Duration.ofSeconds(2)));
    }

    @Test
    void a_flux_from_a_checkpoint_the_history_no_longer_reaches_back_to_fails_with_that_checkpoint_when_the_model_ends_lost_subscriptions() {
        subscriptionModel = modelOver(false);
        Checkpoint checkpoint = requireNonNull(subscriptionModel.globalCheckpoint().block(Duration.ofSeconds(10)));
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        StepVerifier.create(subscriptionModel.subscribe((SubscriptionFilter) null, StartAt.checkpoint(checkpoint)))
                .expectErrorSatisfies(throwable -> assertThat(throwable).isInstanceOfSatisfying(HistoryLostException.class, lost -> {
                    assertThat(lost.lostFrom().asString()).as("lost position").isEqualTo(checkpoint.asString());
                    assertThat(lost).rootCause().isInstanceOfSatisfying(MongoCommandException.class,
                            cause -> assertThat(cause.getErrorCode()).isEqualTo(HISTORY_LOST));
                }))
                .verify(Duration.ofSeconds(15));
    }

    @Test
    void a_history_loss_reported_late_by_a_run_that_was_paused_leaves_the_resumed_subscription_alone() throws InterruptedException {
        TemplateWhoseNextOpenLosesItsHistory template = new TemplateWhoseNextOpenLosesItsHistory(subscriberClient, databaseName);
        subscriptionModel = modelOver(template, false);
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        template.nextOpenIs(loss.opens());
        subscriptionModel.subscribe("sub",null, StartAt.now(), event -> Mono.fromRunnable(() -> delivered.add(event.getId())));
        assertThat(loss.opened.await(10, SECONDS)).as("the change stream was opened").isTrue();
        Thread reporter = loss.reportedOnAThreadOfItsOwn();
        assertThat(loss.checkingErrorCode.await(10, SECONDS)).as("the model reads the error code").isTrue();

        subscriptionModel.pauseSubscription("sub");
        Subscription resumed = subscriptionModel.resumeSubscription("sub");
        waitUntilStarted(resumed);
        loss.release();
        reporter.join(SECONDS.toMillis(10));
        assertThat(reporter.isAlive()).as("the late loss is still being handled").isFalse();

        NameDefined event = nameDefined();
        write(event);
        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(delivered).as("delivered").containsExactly(event.eventId()));
        StepVerifier.create(resumed.waitUntilStarted()).expectComplete().verify(Duration.ofSeconds(5));
        assertThat(subscriptionModel.isRunning("sub")).as("running").isTrue();
    }

    @Test
    void a_subscription_restarted_after_its_history_is_lost_warns_that_events_are_skipped() {
        subscriptionModel = modelOver(true);
        FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", HISTORY_LOST));

        subscriptionModel.subscribe("sub", null, StartAt.now(), event -> Mono.empty());

        await().atMost(10, SECONDS).untilAsserted(() -> assertThat(modelLog.list).as("what the model logged about the restart")
                .filteredOn(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().contains("will restart subscription from current time"))
                .singleElement().satisfies(event -> assertThat(event.getFormattedMessage())
                        .contains("The events from the lost position up to the restart are skipped.")));
    }

    private ReactorMongoSubscriptionModel modelOver(boolean restartLostSubscriptions) {
        return modelOver(new ReactiveMongoTemplate(subscriberClient, databaseName), restartLostSubscriptions);
    }

    private ReactorMongoSubscriptionModel modelOver(ReactiveMongoTemplate template, boolean restartLostSubscriptions) {
        return new ReactorMongoSubscriptionModel(template, eventCollection, TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS)).restartSubscriptionsOnChangeStreamHistoryLost(restartLostSubscriptions));
    }

    // A dynamic start can run on a retry thread where Reactor refuses to block, and a command listener on a driver thread
    private void failNextAggregateFromAnyThread(int errorCode) {
        CompletableFuture.runAsync(() -> FailPoint.failNext(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("errorCode", errorCode)))
                .orTimeout(10, SECONDS)
                .join();
    }

    // The second of two changes, so its cluster time is strictly later than the given time
    private BsonDocument resumeTokenOfAnotherCollectionLaterThan(BsonTimestamp time) {
        MongoCollection<Document> otherCollection = mongoClient.getDatabase(databaseName).getCollection("other-" + UUID.randomUUID());
        Mono.from(otherCollection.insertOne(new Document("change", 1))).block(Duration.ofSeconds(10));
        Mono.from(otherCollection.insertOne(new Document("change", 2))).block(Duration.ofSeconds(10));
        List<ChangeStreamDocument<Document>> changes = Flux.from(otherCollection.watch().startAtOperationTime(time)).take(2).collectList().block(Duration.ofSeconds(10));
        return requireNonNull(changes).get(1).getResumeToken();
    }

    private static void waitUntilStarted(Subscription subscription) {
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block()).as("subscription %s started", subscription.id()).isTrue();
    }

    private NameDefined nameDefined() {
        return new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1");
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

    private static final class TemplateWhoseNextOpenLosesItsHistory extends ReactiveMongoTemplate {
        private final AtomicReference<Mono<Void>> nextOpen = new AtomicReference<>();

        TemplateWhoseNextOpenLosesItsHistory(MongoClient client, String databaseName) {
            super(client, databaseName);
        }

        void nextOpenIs(Mono<Void> failing) {
            nextOpen.set(failing);
        }

        @Override
        public Mono<MongoCollection<Document>> getCollection(String collectionName) {
            Mono<Void> failing = nextOpen.getAndSet(null);
            return failing == null ? super.getCollection(collectionName) : failing.then(Mono.<MongoCollection<Document>>empty());
        }

        @Override
        public <T> Flux<ChangeStreamEvent<T>> changeStream(String database, String collectionName, ChangeStreamOptions options, Class<T> targetType) {
            Mono<Void> failing = nextOpen.getAndSet(null);
            return failing == null ? super.changeStream(database, collectionName, options, targetType) : failing.thenMany(Flux.<ChangeStreamEvent<T>>empty());
        }
    }

    private static final class HistoryLossOnCue {
        final CountDownLatch opened = new CountDownLatch(1);
        final CountDownLatch checkingErrorCode = new CountDownLatch(1);
        final AtomicReference<Thread> checkedOn = new AtomicReference<>();
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicReference<MonoSink<Void>> opening = new AtomicReference<>();
        private final MongoCommandException historyLost = new MongoCommandException(new BsonDocument("ok", new BsonInt32(0))
                .append("errmsg", new BsonString("the resume point may no longer be in the oplog"))
                .append("code", new BsonInt32(HISTORY_LOST))
                .append("codeName", new BsonString("ChangeStreamHistoryLost")), new ServerAddress()) {
            @Override
            public int getErrorCode() {
                checkedOn.compareAndSet(null, Thread.currentThread());
                checkingErrorCode.countDown();
                awaitRelease();
                return super.getErrorCode();
            }
        };

        Mono<Void> opens() {
            return Mono.create(sink -> {
                opening.set(sink);
                opened.countDown();
            });
        }

        Thread reportedOnAThreadOfItsOwn() {
            Thread reporter = new Thread(() -> opening.get().error(historyLost), "history-loss-reporter");
            reporter.setDaemon(true);
            reporter.start();
            return reporter;
        }

        void release() {
            released.countDown();
        }

        private void awaitRelease() {
            try {
                if (!released.await(10, SECONDS)) {
                    throw new AssertionError("The error code was not released within 10 seconds");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while the error code was held", e);
            }
        }
    }
}
