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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModelConfig;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A catch-up that is cancelled while the replay thread waits out a MongoDB outage inside the retry of canResumeFrom
 * stops that retry, and the warnings it logged for each failed attempt stop. The cancel doesn't wait for an attempt
 * already running, which logs its warning if it then fails. The outage is a {@code failCommand} fail point that closes
 * the connection of every {@code aggregate} the live model sends.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupCancelDuringOutageMongoTest {

    private static final String SUBSCRIPTION_APP = "catchup-cancel-during-outage-subscription";
    private static final String SUBSCRIPTION_ID = "subscription";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final ModelLog modelLogged = new ModelLog();
    private final AtomicInteger aggregatesStarted = new AtomicInteger();
    private final ListAppender<ILoggingEvent> catchupLogged = new ListAppender<>();
    private final CountDownLatch attemptHeld = new CountDownLatch(1);
    private final CountDownLatch releaseHeldAttempt = new CountDownLatch(1);
    // Which aggregate of the live model to hold, none when zero
    private int aggregateToHold;
    private volatile boolean heldAttemptReleasedByTheTest;
    private MongoClient client;
    private MongoClient subscriptionClient;
    private ExecutorService executor;
    private NativeMongoSubscriptionModel liveModel;
    private DurableSubscriptionModel durable;
    private CatchupSubscriptionModel catchup;

    @AfterEach
    void shutdown() {
        if (client != null) {
            failPointOff();
        }
        if (catchup != null) {
            catchup.shutdown();
        }
        if (durable != null) {
            durable.shutdown();
        }
        if (liveModel != null) {
            liveModel.shutdown();
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        ((Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class)).detachAppender(modelLogged);
        ((Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class)).detachAppender(catchupLogged);
        if (subscriptionClient != null) {
            subscriptionClient.close();
        }
        if (client != null) {
            client.close();
        }
    }

    @Test
    void a_cancel_during_the_outage_ends_the_retry_of_canResumeFrom_and_the_warnings_stop() throws InterruptedException {
        aCancelDuringTheOutageEndsTheRetryAndTheWarningsStop(false);
    }

    @Test
    void a_cancel_during_the_outage_ends_the_retry_when_the_live_model_is_a_subclass_that_overrides_only_the_one_argument_canResumeFrom_and_calls_super() throws InterruptedException {
        aCancelDuringTheOutageEndsTheRetryAndTheWarningsStop(true);
    }

    @Test
    void an_attempt_running_at_the_cancel_logs_its_failure_and_no_further_attempt_is_made() throws InterruptedException {
        // Given a retry of canResumeFrom whose second attempt is held right before its aggregate is sent
        aggregateToHold = 2;
        Subscription subscription = subscribeDuringAnOutage(false, closeConnectionOfAggregates());
        int attemptsWhenTheCancelReturned;
        int aggregatesWhenTheCancelReturned;
        try {
            assertThat(attemptHeld.await(30, TimeUnit.SECONDS)).as("second attempt held").isTrue();

            // When
            catchup.cancelSubscription(SUBSCRIPTION_ID);
            attemptsWhenTheCancelReturned = attemptsLogged();
            aggregatesWhenTheCancelReturned = aggregatesStarted.get();
        } finally {
            releaseHeldAttempt.countDown();
        }

        // Then the replay ends once the running attempt fails, and nothing is asked after it
        boolean started = subscription.waitUntilStarted(Duration.ofSeconds(10));
        assertThatTheReplayThreadEnds();
        assertThat(heldAttemptReleasedByTheTest).as("attempt held until the test released it").isTrue();
        assertThat(attemptsLogged()).as("failed attempts logged once the replay ended").isEqualTo(attemptsWhenTheCancelReturned + 1);
        assertThat(aggregatesStarted).as("aggregates sent once the replay ended").hasValue(aggregatesWhenTheCancelReturned);
        assertThat(started).as("started").isFalse();
        assertThat(catchupLogged.list).as("lines logged at ERROR by the catch-up").noneMatch(event -> event.getLevel().isGreaterOrEqual(Level.ERROR));
    }

    private void aCancelDuringTheOutageEndsTheRetryAndTheWarningsStop(boolean liveModelOverridesCanResumeFrom) throws InterruptedException {
        // Given a catch-up whose replay has delivered its history and now asks whether the live start still holds
        Subscription subscription = subscribeDuringAnOutage(liveModelOverridesCanResumeFrom, closeConnectionOfAggregates());
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(attemptsLogged()).as("failed attempts logged while the outage lasts").isGreaterThanOrEqualTo(3));

        // When
        catchup.cancelSubscription(SUBSCRIPTION_ID);
        int attemptsWhenTheCancelReturned = attemptsLogged();

        // Then the replay ends, and only an attempt running at the cancel can be logged after the cancel returned
        boolean started = subscription.waitUntilStarted(Duration.ofSeconds(10));
        assertThatTheReplayThreadEnds();
        int attemptsWhenTheReplayEnded = attemptsLogged();
        await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).pollInterval(Duration.ofMillis(50))
                .untilAsserted(() -> assertThat(attemptsLogged()).as("failed attempts logged after the replay ended").isEqualTo(attemptsWhenTheReplayEnded));
        assertThat(attemptsWhenTheReplayEnded).as("failed attempts logged once the replay ended").isBetween(attemptsWhenTheCancelReturned, attemptsWhenTheCancelReturned + 1);
        assertThat(started).as("started").isFalse();
        assertThat(catchupLogged.list).as("lines logged at ERROR by the catch-up").noneMatch(event -> event.getLevel().isGreaterOrEqual(Level.ERROR));
    }

    // waitUntilStarted can answer false while the replay thread still runs, so the count is final only once the thread ends
    private void assertThatTheReplayThreadEnds() throws InterruptedException {
        Thread replayThread = requireNonNull(modelLogged.threadOfTheLastFailedAttempt, "no failed attempt was logged");
        assertThat(replayThread.getName()).isEqualTo("occurrent-catchup-" + SUBSCRIPTION_ID);
        assertThat(replayThread.join(Duration.ofSeconds(30))).as("replay thread ended").isTrue();
    }

    private Subscription subscribeDuringAnOutage(boolean liveModelOverridesCanResumeFrom, Document failure) {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        client = MongoClients.create(connectionString);
        // No driver retry of reads, so each attempt sends one aggregate
        subscriptionClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).applicationName(SUBSCRIPTION_APP)
                .retryReads(false)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if (event.getCommandName().equals("aggregate") && aggregatesStarted.incrementAndGet() == aggregateToHold) {
                            holdUntilTheTestReleases();
                        }
                    }
                }).build());
        String database = requireNonNull(connectionString.getDatabase());
        SpringMongoEventStore eventStore = new SpringMongoEventStore(new MongoTemplate(client, database), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(client, database)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM).withStreamPosition().build());
        CloudEventConverter<DomainEvent> converter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        eventStore.write(UUID.randomUUID().toString(), WriteCondition.anyStreamVersion(),
                converter.toCloudEvents(List.of(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "event1"))));
        executor = Executors.newCachedThreadPool();
        NativeMongoSubscriptionModelConfig config = NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)));
        liveModel = liveModelOverridesCanResumeFrom
                ? new NativeMongoSubscriptionModel(subscriptionClient.getDatabase(database), "events", TimeRepresentation.RFC_3339_STRING, executor, config) {
                    @Override
                    public boolean canResumeFrom(Checkpoint checkpoint) {
                        return super.canResumeFrom(checkpoint);
                    }
                }
                : new NativeMongoSubscriptionModel(subscriptionClient.getDatabase(database), "events", TimeRepresentation.RFC_3339_STRING, executor, config);
        durable = new DurableSubscriptionModel(liveModel, new InMemoryCheckpointStorage());
        catchup = new CatchupSubscriptionModel(durable, eventStore, new CatchupSubscriptionModelConfig(100));
        captureLogs();
        client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn").append("data", failure));
        return catchup.subscribe(SUBSCRIPTION_ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), __ -> {
        });
    }

    // Ignores interrupts so only the test or the deadline opens the gate, and restores the flag afterwards
    private void holdUntilTheTestReleases() {
        attemptHeld.countDown();
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        boolean interrupted = false;
        while (true) {
            try {
                heldAttemptReleasedByTheTest = releaseHeldAttempt.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void captureLogs() {
        Logger modelLog = (Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class);
        modelLogged.list = new CopyOnWriteArrayList<>();
        modelLogged.start();
        modelLog.addAppender(modelLogged);
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        catchupLogged.list = new CopyOnWriteArrayList<>();
        catchupLogged.start();
        catchupLog.addAppender(catchupLogged);
    }

    private int attemptsLogged() {
        return (int) modelLogged.list.stream()
                .filter(CatchupCancelDuringOutageMongoTest::isFailedAttempt)
                .count();
    }

    private static Document closeConnectionOfAggregates() {
        return new Document("failCommands", List.of("aggregate")).append("closeConnection", true).append("appName", SUBSCRIPTION_APP);
    }

    private void failPointOff() {
        client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
    }

    private static final class ModelLog extends ListAppender<ILoggingEvent> {
        private volatile @Nullable Thread threadOfTheLastFailedAttempt;

        @Override
        protected void append(ILoggingEvent event) {
            // Set before the event is listed, so a counted attempt always has its thread
            if (isFailedAttempt(event)) {
                threadOfTheLastFailedAttempt = Thread.currentThread();
            }
            super.append(event);
        }
    }

    private static boolean isFailedAttempt(ILoggingEvent event) {
        return event.getLevel() == Level.WARN && event.getFormattedMessage().contains("can resume");
    }
}
