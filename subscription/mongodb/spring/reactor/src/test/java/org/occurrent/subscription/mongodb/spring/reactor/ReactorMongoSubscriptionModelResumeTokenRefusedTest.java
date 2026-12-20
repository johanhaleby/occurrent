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
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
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
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.CatchupTimeCheckpoint;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A subscription restarted from a stored resume token that MongoDB cannot find, since the token's event no longer passes
 * the filter or since the token belongs to another collection, answers error 280. The model must reopen at the cluster
 * time inside the token instead of asking for the same token for ever.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorMongoSubscriptionModelResumeTokenRefusedTest {

    private static final String SUBSCRIPTION_ID = "X";
    private static final SubscriptionFilter SOMETHING_ONLY = StreamSubscriptionFilter.filter(Filter.type("Something"));
    private static final SubscriptionFilter OTHER_ONLY = StreamSubscriptionFilter.filter(Filter.type("Other"));

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ListAppender<ILoggingEvent> modelLog = new ListAppender<>();
    private ConnectionString connectionString;
    private String databaseName;
    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private CommandLog rawCommands;
    private CommandLog commands;
    private String eventCollection;
    private ReactorMongoSubscriptionModel subscriptionModel;
    private ReactorMongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("resumetokenrefused"));
        databaseName = requireNonNull(connectionString.getDatabase());
        rawCommands = new CommandLog();
        mongoClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(rawCommands).build());
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = modelOn(eventCollection);
        eventStore = eventStoreOn(eventCollection);
        Logger logger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        logger.setLevel(Level.INFO);
        modelLog.list = new CopyOnWriteArrayList<>();
        modelLog.start();
        logger.addAppender(modelLog);
    }

    @AfterEach
    void shut_down() {
        ((Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class)).detachAppender(modelLog);
        modelLog.stop();
        subscriptionModel.shutdown();
        subscriberClient.close();
        mongoClient.close();
    }

    @Test
    void reading_the_model_log_while_another_thread_logs_does_not_throw() throws InterruptedException {
        // Given
        Logger logger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        AtomicBoolean writing = new AtomicBoolean(true);
        CountDownLatch writerStarted = new CountDownLatch(1);
        Thread writer = new Thread(() -> {
            while (writing.get()) {
                logger.info("written by another thread");
                writerStarted.countDown();
            }
        });
        writer.setDaemon(true);
        writer.start();

        // When
        Throwable thrown;
        try {
            assertThat(writerStarted.await(10, TimeUnit.SECONDS)).as("the writer has started").isTrue();
            thrown = catchThrowable(() -> {
                for (int read = 0; read < 500; read++) {
                    modelLog.list.stream().filter(entry -> entry.getLevel() == Level.INFO).count();
                }
            });
        } finally {
            writing.set(false);
            writer.join(10_000);
        }

        // Then
        assertThat(thrown).as("reading the model log while another thread logs to it").isNull();
    }

    @Test
    void a_restart_with_a_filter_that_excludes_the_event_of_the_stored_resume_token_delivers_what_the_new_filter_selects_without_a_retry_loop() {
        // Given
        Checkpoint captured = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        write(eventStore, event("b", "Other"));
        write(eventStore, event("c", "Something"));
        Restart restart = new Restart();

        // When
        restart.begin(OTHER_ONLY, captured);
        restart.awaitDelivered("b");
        restart.letARetryLoopShowItself();

        // Then
        assertThat(restart.delivered).as("the events delivered by the restart" + restart.observations()).containsExactly("b");
        assertThat(restart.changeStreamsOpened()).as("the change streams opened by the restart, the refused one and the reopen at the time" + restart.observations()).hasSizeLessThanOrEqualTo(2);
        List<String> warnings = restart.warnings();
        assertThat(warnings).as("exactly one warning, which names the subscription and the token" + restart.observations()).hasSize(1);
        assertThat(warnings.get(0)).contains(SUBSCRIPTION_ID).contains(tokenData(captured)).contains("280");
    }

    @Test
    void a_pause_and_plain_resume_while_the_refusal_is_handled_delivers_the_event_written_after_the_refused_token_that_a_later_checkpoint_would_skip() {
        // Given
        MongoResumeTokenCheckpoint refusedToken = (MongoResumeTokenCheckpoint) deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        Checkpoint later;
        try (RawChanges raw = new RawChanges(eventCollection)) {
            write(eventStore, event("b", "Other"));
            write(eventStore, event("m", "Other"));
            later = new MongoOperationTimeCheckpoint(raw.awaitChanges(2).get(1).getClusterTime());
        }
        int openedBefore = commands.changeStreamsOpened().size();
        AtomicBoolean pausedAndResumed = new AtomicBoolean();
        AtomicReference<String> pausedWhile = new AtomicReference<>("never");
        AtomicReference<Throwable> pauseAndResumeFailure = new AtomicReference<>();
        // Another thread pauses and resumes, and the thread that handles the refusal waits for it
        Runnable pauseAndResumeOnce = () -> {
            if (pausedAndResumed.compareAndSet(false, true)) {
                pauseAndResumeFailure.set(catchThrowable(() -> CompletableFuture.runAsync(() -> {
                    subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
                    subscriptionModel.resumeSubscription(SUBSCRIPTION_ID);
                }).get(20, TimeUnit.SECONDS)));
            }
        };
        Checkpoint customCheckpointOfTheRefusedToken = () -> {
            // A read of the token once the change stream was sent is the one the refusal's handling makes
            if (commands.changeStreamsOpened().size() > openedBefore && !pausedAndResumed.get()) {
                pausedWhile.set("the token was read after the change stream was sent");
                pauseAndResumeOnce.run();
            }
            return new Document("resumeToken", refusedToken.resumeToken).toJson();
        };
        String fallbackWarning = MongoCommons.resumeTokenRefusedFallbackMessage(SUBSCRIPTION_ID, refusedToken.resumeToken, MongoCommons.clusterTimeOf(refusedToken.resumeToken));
        ListAppender<ILoggingEvent> pausesOnTheFallbackWarning = new ListAppender<>() {
            @Override
            protected void append(ILoggingEvent entry) {
                super.append(entry);
                if (entry.getLevel() == Level.WARN && fallbackWarning.equals(entry.getFormattedMessage()) && !pausedAndResumed.get()) {
                    pausedWhile.set("the fallback warning was logged");
                    pauseAndResumeOnce.run();
                }
            }
        };
        pausesOnTheFallbackWarning.start();
        Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        modelLogger.addAppender(pausesOnTheFallbackWarning);
        List<String> delivered = new CopyOnWriteArrayList<>();

        // When
        try {
            subscriptionModel.subscribe(SUBSCRIPTION_ID, OTHER_ONLY, StartAt.dynamic(context -> StartAt.checkpoint(pausedAndResumed.get() ? later : customCheckpointOfTheRefusedToken)), cloudEvent -> {
                delivered.add(cloudEvent.getId());
                return Mono.empty();
            });
            try {
                await().atMost(Duration.ofSeconds(15)).until(() -> delivered.contains("m"));
            } catch (RuntimeException ignored) {
                // Observed below
            }
        } finally {
            modelLogger.detachAppender(pausesOnTheFallbackWarning);
            pausesOnTheFallbackWarning.stop();
        }

        // Then
        List<CommandLog.Sent> openedAtTheRefusedToken = commands.changeStreamsOpened().stream().skip(openedBefore).filter(opened -> opened.changeStreamStage().toJson().contains(tokenData(refusedToken))).toList();
        String observations = "\nevents delivered: " + delivered + "\nchange streams opened at the refused token: " + openedAtTheRefusedToken.size() + "\npaused and resumed: " + pausedAndResumed + " when " + pausedWhile + "\npause and resume failure: " + pauseAndResumeFailure.get()
                + "\nmodel log (WARN and above): " + logLines(Level.WARN);
        assertThat(pausedAndResumed).as("the subscription was paused and resumed around the refusal" + observations).isTrue();
        assertThat(pauseAndResumeFailure.get()).as("the pause and resume" + observations).isNull();
        assertThat(delivered).as("the event written after the refused token and before the later checkpoint is delivered, and the one at the later checkpoint" + observations).containsExactly("b", "m");
        assertThat(openedAtTheRefusedToken).as("the change streams opened at the refused token, which the resume doesn't ask MongoDB for again" + observations).hasSize(1);
    }

    @Test
    void a_resume_token_of_another_collection_reopens_at_its_time_and_delivers_the_events_written_at_or_after_it_without_a_retry_loop() {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        ReactorMongoEventStore otherStore = eventStoreOn(otherCollection);
        write(eventStore, event("before", "Something"));
        Checkpoint tokenOfTheOtherCollection;
        try (RawChanges raw = new RawChanges(otherCollection)) {
            write(otherStore, event("other", "Something"));
            tokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(raw.awaitChanges(1).get(0).getResumeToken());
        }
        write(eventStore, event("after", "Something"));
        Restart restart = new Restart();

        // When
        restart.begin(null, tokenOfTheOtherCollection);
        restart.awaitDelivered("after");
        assertThat(restart.delivered).as("the first event written after the token, delivered by the restart" + restart.observations()).contains("after");
        write(eventStore, event("later", "Something"));
        restart.awaitDelivered("after", "later");
        restart.letARetryLoopShowItself();

        // Then
        assertThat(restart.delivered).as("the events delivered by the restart" + restart.observations()).containsExactly("after", "later");
        assertThat(restart.changeStreamsOpened()).as("the change streams opened by the restart" + restart.observations()).hasSizeLessThanOrEqualTo(2);
    }

    @Test
    void a_dynamic_start_that_answers_a_later_time_after_a_resume_token_of_another_collection_is_refused_still_delivers_the_event_that_provoked_the_refusal() {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        ReactorMongoEventStore otherStore = eventStoreOn(otherCollection);
        MongoResumeTokenCheckpoint tokenOfTheOtherCollection;
        try (RawChanges raw = new RawChanges(otherCollection)) {
            write(otherStore, event("other", "Something"));
            tokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(raw.awaitChanges(1).get(0).getResumeToken());
        }
        BsonTimestamp wellAfterTheEvent = new BsonTimestamp(MongoCommons.clusterTimeOf(tokenOfTheOtherCollection.resumeToken).getTime() + 3600, 0);
        useTheChangeStreamOfSpring();
        AtomicInteger supplierCalls = new AtomicInteger();
        List<String> delivered = new CopyOnWriteArrayList<>();
        int openedBefore = commands.changeStreamsOpened().size();

        // When
        subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.dynamic(context -> StartAt.checkpoint(supplierCalls.incrementAndGet() == 1 ? tokenOfTheOtherCollection : new MongoOperationTimeCheckpoint(wellAfterTheEvent))), cloudEvent -> {
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        await().atMost(Duration.ofSeconds(20)).until(() -> commands.changeStreamsOpened().size() > openedBefore && commands.changeStreamsOpened().get(openedBefore).reply() != null);
        write(eventStore, event("matching", "Something"));
        try {
            await().atMost(Duration.ofSeconds(15)).until(() -> delivered.contains("matching"));
        } catch (RuntimeException ignored) {
            // Observed below
        }

        // Then
        assertThat(delivered).as("the event written while the stream was open on the refused token, which the retry must reopen at the time inside the token rather than at what the supplier answers next"
                + "\nsupplier calls: " + supplierCalls.get() + "\nmodel log (WARN and above): " + logLines(Level.WARN)).containsExactly("matching");
    }

    @Test
    void a_dynamic_start_that_answers_now_after_a_resume_token_of_another_collection_is_refused_still_delivers_the_event_that_provoked_the_refusal() throws InterruptedException {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        ReactorMongoEventStore otherStore = eventStoreOn(otherCollection);
        MongoResumeTokenCheckpoint tokenOfTheOtherCollection;
        try (RawChanges raw = new RawChanges(otherCollection)) {
            write(otherStore, event("other", "Something"));
            tokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(raw.awaitChanges(1).get(0).getResumeToken());
        }
        write(eventStore, event("matching", "Something"));
        // The present of the subscription is then a later second than the event, so a retry that opens there skips it
        Thread.sleep(1_100);
        useTheChangeStreamOfSpring();
        AtomicInteger supplierCalls = new AtomicInteger();
        List<String> delivered = new CopyOnWriteArrayList<>();

        // When
        subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.dynamic(context -> supplierCalls.incrementAndGet() == 1 ? StartAt.checkpoint(tokenOfTheOtherCollection) : StartAt.now()), cloudEvent -> {
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        try {
            await().atMost(Duration.ofSeconds(15)).until(() -> delivered.contains("matching"));
        } catch (RuntimeException ignored) {
            // Observed below
        }

        // Then
        assertThat(delivered).as("the event written after the refused token and before the subscription, which the retry must reopen at the time inside the token rather than at now"
                + "\nsupplier calls: " + supplierCalls.get() + "\nmodel log (WARN and above): " + logLines(Level.WARN)).containsExactly("matching");
    }

    @Test
    void an_explicit_resume_with_a_dynamic_start_that_answers_now_after_a_pause_that_followed_a_refused_resume_token_delivers_only_what_is_written_after_the_resume() throws InterruptedException {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        ReactorMongoEventStore otherStore = eventStoreOn(otherCollection);
        MongoResumeTokenCheckpoint tokenOfTheOtherCollection;
        try (RawChanges raw = new RawChanges(otherCollection)) {
            write(otherStore, event("other", "Something"));
            tokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(raw.awaitChanges(1).get(0).getResumeToken());
        }
        write(eventStore, event("preResume", "Something"));
        useTheChangeStreamOfSpring();
        AtomicInteger supplierCalls = new AtomicInteger();
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch refusalLogged = new CountDownLatch(1);
        CountDownLatch letTheRefusalGo = new CountDownLatch(1);
        AtomicBoolean held = new AtomicBoolean();
        // Holds the thread that logs the refusal, so the subscription is paused before it has read a document
        ListAppender<ILoggingEvent> holdingTheRefusal = new ListAppender<>() {
            @Override
            protected void append(ILoggingEvent entry) {
                if (entry.getLevel() == Level.WARN && entry.getFormattedMessage().startsWith("MongoDB refused to resume") && held.compareAndSet(false, true)) {
                    refusalLogged.countDown();
                    try {
                        letTheRefusalGo.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        };
        holdingTheRefusal.start();
        Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        modelLogger.addAppender(holdingTheRefusal);
        try {
            subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.dynamic(context -> supplierCalls.incrementAndGet() == 1 ? StartAt.checkpoint(tokenOfTheOtherCollection) : StartAt.now()), cloudEvent -> {
                delivered.add(cloudEvent.getId());
                return Mono.empty();
            });
            assertThat(refusalLogged.await(20, TimeUnit.SECONDS)).as("the model logged that MongoDB refused the token").isTrue();
            subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        } finally {
            letTheRefusalGo.countDown();
            modelLogger.detachAppender(holdingTheRefusal);
            holdingTheRefusal.stop();
        }
        // The present of the resume is then a later second than the event, so a run that opens at the refused time replays it
        Thread.sleep(1_100);

        // When
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.dynamic(context -> StartAt.now())).waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15));
        write(eventStore, event("postResume", "Something"));
        try {
            await().atMost(Duration.ofSeconds(15)).until(() -> delivered.contains("postResume"));
        } catch (RuntimeException ignored) {
            // Observed below
        }

        // Then
        assertThat(delivered).as("the events delivered after the resume, which opens at the present of the resume rather than at the time inside the refused token"
                + "\nsupplier calls: " + supplierCalls.get() + "\nmodel log (WARN and above): " + logLines(Level.WARN)).containsExactly("postResume");
    }

    @Test
    void an_explicit_resume_with_a_dynamic_start_that_answers_a_catch_up_position_after_a_pause_that_followed_a_refused_resume_token_still_delivers_the_event_written_after_the_refused_token() throws InterruptedException {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        ReactorMongoEventStore otherStore = eventStoreOn(otherCollection);
        MongoResumeTokenCheckpoint tokenOfTheOtherCollection;
        try (RawChanges raw = new RawChanges(otherCollection)) {
            write(otherStore, event("other", "Something"));
            tokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(raw.awaitChanges(1).get(0).getResumeToken());
        }
        BsonTimestamp wellAfterTheEvent = new BsonTimestamp(MongoCommons.clusterTimeOf(tokenOfTheOtherCollection.resumeToken).getTime() + 3600, 0);
        write(eventStore, event("betweenTheRefusedTokenAndTheLaterPosition", "Something"));
        useTheChangeStreamOfSpring();
        AtomicInteger supplierCalls = new AtomicInteger();
        List<String> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch refusalLogged = new CountDownLatch(1);
        CountDownLatch letTheRefusalGo = new CountDownLatch(1);
        AtomicBoolean held = new AtomicBoolean();
        // Holds the thread that logs the refusal, so the subscription is paused before it has read a document
        ListAppender<ILoggingEvent> holdingTheRefusal = new ListAppender<>() {
            @Override
            protected void append(ILoggingEvent entry) {
                if (entry.getLevel() == Level.WARN && entry.getFormattedMessage().startsWith("MongoDB refused to resume") && held.compareAndSet(false, true)) {
                    refusalLogged.countDown();
                    try {
                        letTheRefusalGo.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        };
        holdingTheRefusal.start();
        Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        modelLogger.addAppender(holdingTheRefusal);
        try {
            subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.dynamic(context -> StartAt.checkpoint(supplierCalls.incrementAndGet() == 1 ? tokenOfTheOtherCollection : new MongoOperationTimeCheckpoint(wellAfterTheEvent))), cloudEvent -> {
                delivered.add(cloudEvent.getId());
                return Mono.empty();
            });
            assertThat(refusalLogged.await(20, TimeUnit.SECONDS)).as("the model logged that MongoDB refused the token").isTrue();
            subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        } finally {
            letTheRefusalGo.countDown();
            modelLogger.detachAppender(holdingTheRefusal);
            holdingTheRefusal.stop();
        }
        StartAt catchUpPosition = StartAt.checkpoint(CatchupTimeCheckpoint.of("2026-01-01T00:00:00Z", GlobalCheckpoint.of(7), "2026-01-01T00:00:00Z"));

        // When
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, StartAt.dynamic(context -> catchUpPosition)).waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15));
        try {
            await().atMost(Duration.ofSeconds(15)).until(() -> delivered.contains("betweenTheRefusedTokenAndTheLaterPosition"));
        } catch (RuntimeException ignored) {
            // Observed below
        }

        // Then
        assertThat(delivered).as("the event written after the refused token and before the later position the paused subscription falls back to, which the resume must still reach since it replaced no position"
                + "\nsupplier calls: " + supplierCalls.get() + "\nmodel log (WARN and above): " + logLines(Level.WARN)).containsExactly("betweenTheRefusedTokenAndTheLaterPosition");
    }

    @Test
    void a_dynamic_start_of_an_ended_resume_that_answers_while_a_later_resume_handles_a_refused_resume_token_does_not_make_that_resume_skip_the_event_written_after_the_token() throws InterruptedException {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        ReactorMongoEventStore otherStore = eventStoreOn(otherCollection);
        MongoResumeTokenCheckpoint tokenOfTheOtherCollection;
        MongoResumeTokenCheckpoint laterTokenOfTheOtherCollection;
        try (RawChanges raw = new RawChanges(otherCollection)) {
            write(otherStore, event("other", "Something"));
            write(otherStore, event("laterOther", "Something"));
            List<ChangeStreamDocument<Document>> changes = raw.awaitChanges(2);
            tokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(changes.get(0).getResumeToken());
            laterTokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(changes.get(1).getResumeToken());
        }
        StartAt wellAfterTheEvent = StartAt.checkpoint(new MongoOperationTimeCheckpoint(new BsonTimestamp(MongoCommons.clusterTimeOf(laterTokenOfTheOtherCollection.resumeToken).getTime() + 3600, 0)));
        write(eventStore, event("behindTheRefusedToken", "Something"));
        useTheChangeStreamOfSpring();
        List<String> delivered = new CopyOnWriteArrayList<>();
        AtomicInteger refusals = new AtomicInteger();
        CountDownLatch firstRefusalLogged = new CountDownLatch(1);
        CountDownLatch letTheFirstRefusalGo = new CountDownLatch(1);
        CountDownLatch secondRefusalLogged = new CountDownLatch(1);
        CountDownLatch letTheSecondRefusalGo = new CountDownLatch(1);
        // Holds the thread that logs a refusal, so the subscription is paused, or the other run is still answering, before the retry asks again
        ListAppender<ILoggingEvent> holdingTheRefusals = new ListAppender<>() {
            @Override
            protected void append(ILoggingEvent entry) {
                if (entry.getLevel() == Level.WARN && entry.getFormattedMessage().startsWith("MongoDB refused to resume")) {
                    int refusal = refusals.incrementAndGet();
                    if (refusal <= 2) {
                        (refusal == 1 ? firstRefusalLogged : secondRefusalLogged).countDown();
                        try {
                            (refusal == 1 ? letTheFirstRefusalGo : letTheSecondRefusalGo).await(30, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            }
        };
        CountDownLatch supplierEntered = new CountDownLatch(1);
        CountDownLatch letTheSupplierAnswer = new CountDownLatch(1);
        AtomicBoolean supplierAnswered = new AtomicBoolean();
        StartAt resumeAtThatEnds = StartAt.dynamic(context -> {
            supplierEntered.countDown();
            try {
                letTheSupplierAnswer.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            supplierAnswered.set(true);
            return wellAfterTheEvent;
        });
        // Answers a token MongoDB refuses until it has refused it, and a position well after the event from then on
        StartAt resumeAtThatIsRefused = StartAt.dynamic(context -> refusals.get() < 2 ? StartAt.checkpoint(laterTokenOfTheOtherCollection) : wellAfterTheEvent);
        holdingTheRefusals.start();
        Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        modelLogger.addAppender(holdingTheRefusals);
        try {
            subscriptionModel.subscribe(SUBSCRIPTION_ID, StartAt.dynamic(context -> StartAt.checkpoint(tokenOfTheOtherCollection)), cloudEvent -> {
                delivered.add(cloudEvent.getId());
                return Mono.empty();
            });
            assertThat(firstRefusalLogged.await(20, TimeUnit.SECONDS)).as("the model logged that MongoDB refused the token").isTrue();
            subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
            letTheFirstRefusalGo.countDown();

            // When
            // The run of this resume is still answering its position when the pause ends it
            CompletableFuture<Subscription> endedResume = CompletableFuture.supplyAsync(() -> subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, resumeAtThatEnds));
            assertThat(supplierEntered.await(20, TimeUnit.SECONDS)).as("the dynamic start of the resume was asked").isTrue();
            subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
            subscriptionModel.resumeSubscription(SUBSCRIPTION_ID, resumeAtThatIsRefused);
            assertThat(secondRefusalLogged.await(20, TimeUnit.SECONDS)).as("the model logged that MongoDB refused the later token").isTrue();
            letTheSupplierAnswer.countDown();
            await().atMost(Duration.ofSeconds(10)).untilTrue(supplierAnswered);
            // The answer of the run that ended gets the time to reach whatever it can still change
            Thread.sleep(500);
            endedResume.cancel(true);
        } finally {
            letTheFirstRefusalGo.countDown();
            letTheSecondRefusalGo.countDown();
            letTheSupplierAnswer.countDown();
        }
        try {
            await().atMost(Duration.ofSeconds(15)).until(() -> delivered.contains("behindTheRefusedToken"));
        } catch (RuntimeException ignored) {
            // Observed below
        } finally {
            modelLogger.detachAppender(holdingTheRefusals);
            holdingTheRefusals.stop();
        }

        // Then
        assertThat(delivered).as("the event written after the refused token, which the resume that was refused again reopens at the time of the token to reach"
                + "\nrefusals: " + refusals.get() + "\nmodel log (WARN and above): " + logLines(Level.WARN)).containsExactly("behindTheRefusedToken");
    }

    @Test
    void a_dynamic_start_that_answers_the_resume_token_of_a_later_change_of_the_transaction_of_the_refused_resume_token_still_delivers_the_earlier_change_of_that_transaction() {
        // Given
        List<ChangeStreamDocument<Document>> changesOfOneTransaction;
        try (RawChanges raw = new RawChanges(eventCollection)) {
            eventStore.write("stream-" + UUID.randomUUID(), Flux.just(event("refused", "Something"), event("first", "Other"), event("second", "Other"))).block(Duration.ofSeconds(10));
            changesOfOneTransaction = raw.awaitChanges(3);
        }
        BsonDocument refusedToken = changesOfOneTransaction.get(0).getResumeToken();
        BsonDocument tokenOfTheSecondChange = changesOfOneTransaction.get(1).getResumeToken();
        assertThat(changesOfOneTransaction.stream().map(ChangeStreamDocument::getClusterTime).distinct().toList()).as("the changes of one transaction share one cluster time").hasSize(1);
        assertThat(tokenOfTheSecondChange).as("the token answered after the refusal is not the refused one").isNotEqualTo(refusedToken);
        useTheChangeStreamOfSpring();
        AtomicInteger supplierCalls = new AtomicInteger();
        List<String> delivered = new CopyOnWriteArrayList<>();

        // When
        subscriptionModel.subscribe(SUBSCRIPTION_ID, OTHER_ONLY, StartAt.dynamic(context -> StartAt.checkpoint(new MongoResumeTokenCheckpoint(supplierCalls.incrementAndGet() == 1 ? refusedToken : tokenOfTheSecondChange))), cloudEvent -> {
            delivered.add(cloudEvent.getId());
            return Mono.empty();
        });
        try {
            await().atMost(Duration.ofSeconds(15)).until(() -> delivered.contains("second"));
        } catch (RuntimeException ignored) {
            // Observed below
        }

        // Then
        assertThat(delivered).as("the changes of the transaction that the filter selects, which share the cluster time of the refused token, so the retry must reopen at that time rather than after the token that the supplier answers next"
                + "\nsupplier calls: " + supplierCalls.get() + "\nmodel log (WARN and above): " + logLines(Level.WARN)).containsExactly("first", "second");
    }

    @Test
    void the_events_written_at_exactly_the_time_of_a_refused_resume_token_are_delivered() {
        // Given
        List<ChangeStreamDocument<Document>> sameWrite;
        Checkpoint firstOfTheWrite;
        try (RawChanges raw = new RawChanges(eventCollection)) {
            firstOfTheWrite = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore,
                    List.of(event("first", "Something"), event("second", "Other"), event("third", "Other")));
            sameWrite = raw.awaitChanges(3);
        }
        assertThat(sameWrite.stream().map(ChangeStreamDocument::getClusterTime).distinct().toList())
                .as("the events of one write share a cluster time, the precondition of this test").hasSize(1);
        assertThat(sameWrite.stream().map(ChangeStreamDocument::getResumeToken).distinct().toList()).as("and have a resume token each").hasSize(3);
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        Restart restart = new Restart();

        // When
        restart.begin(OTHER_ONLY, firstOfTheWrite);
        restart.awaitDelivered("second", "third");
        restart.letARetryLoopShowItself();

        // Then
        assertThat(restart.delivered).as("the other events of the write the token belongs to" + restart.observations()).containsExactly("second", "third");
    }

    @Test
    void a_position_the_stream_advanced_from_does_not_fall_back_so_a_later_resume_continues_after_the_last_event_read() {
        // Given
        Checkpoint captured = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        write(eventStore, event("b", "Other"));
        write(eventStore, event("c", "Something"));
        Restart restart = new Restart();
        restart.begin(OTHER_ONLY, captured);
        restart.awaitDelivered("b");
        assertThat(restart.delivered).as("the event the new filter selects, delivered by the restart" + restart.observations()).containsExactly("b");
        write(eventStore, event("x", "Other"));
        restart.awaitDelivered("b", "x");

        // When
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        write(eventStore, event("y", "Other"));
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15));
        restart.awaitDelivered("b", "x", "y");
        restart.letARetryLoopShowItself();

        // Then
        assertThat(restart.delivered).as("the events delivered, none of them twice" + restart.observations()).containsExactly("b", "x", "y");
        assertThat(restart.warnings()).as("the one warning of the fallback" + restart.observations()).hasSize(1);
    }

    @Test
    void error_280_from_a_quiet_position_listener_is_not_taken_for_mongodb_refusing_the_resume_token_so_the_retry_reopens_after_the_token_and_delivers_nothing_twice() {
        // Given
        Checkpoint captured = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        AtomicBoolean listenerFailed = new AtomicBoolean();
        subscriptionModel.addQuietPositionListener(subscriptionId -> listenerFailed.compareAndSet(false, true) ? Mono.error(changeStreamFatalError()) : Mono.empty());
        Restart restart = new Restart();

        // When
        restart.begin(SOMETHING_ONLY, captured);
        await().atMost(Duration.ofSeconds(10)).untilTrue(listenerFailed);
        write(eventStore, event("b", "Something"));
        restart.awaitDelivered("b");
        restart.letARetryLoopShowItself();

        // Then
        assertThat(restart.delivered).as("the events delivered by the restart, the one handled before it among them if it reopened at the time of the token" + restart.observations()).containsExactly("b");
        List<CommandLog.Sent> opened = restart.changeStreamsOpened();
        assertThat(opened).as("the change streams opened by the restart, the first one and the retry" + restart.observations()).hasSize(2);
        BsonDocument resumeToken = ((MongoResumeTokenCheckpoint) captured).resumeToken;
        assertThat(opened).as("each opened after the resume token of the event handled before the restart, never at an operation time" + restart.observations())
                .allSatisfy(sent -> assertThat(sent.changeStreamStage()).containsEntry("startAfter", resumeToken).doesNotContainKey("startAtOperationTime"));
    }

    @Test
    void an_unreadable_resume_token_that_mongodb_refuses_stops_the_subscription_with_an_unsupported_start_position_and_the_change_stream_is_not_opened_again() {
        // Given a token from the server with its cluster time set to zero seconds, which the server answers 280 for and no time can be read from
        Checkpoint real = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        BsonDocument unreadable = new BsonDocument("_data", new BsonString("82" + "0000000000000000" + tokenData(real).substring(18)));
        int openedBefore = commands.changeStreamsOpened().size();

        // When
        Subscription restarted = subscriptionModel.subscribe(SUBSCRIPTION_ID, SOMETHING_ONLY, StartAt.checkpoint(new MongoResumeTokenCheckpoint(unreadable)), cloudEvent -> Mono.empty());
        Throwable startFailure = catchThrowable(() -> restarted.waitUntilStarted().block(Duration.ofSeconds(10)));
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> !subscriptionModel.subscriptionIds().contains(SUBSCRIPTION_ID));
        } catch (RuntimeException ignored) {
            // Observed by the assertions
        }
        await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);

        // Then
        List<CommandLog.Sent> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        String observations = "\nwaitUntilStarted ended with: " + startFailure + "\nchange streams opened by the restart: " + opened.size()
                + "\ngetMores the server refused: " + commands.failed("getMore").stream().map(sent -> sent.failure().toString()).toList()
                + "\nmodel log (WARN and above): " + logLines(Level.WARN);
        assertThat(subscriptionModel.subscriptionIds()).as("the subscription has ended and its id is free to subscribe with again" + observations).doesNotContain(SUBSCRIPTION_ID);
        assertThat(opened).as("the change streams opened by the restart, which is the one the server refused" + observations).hasSize(1);
        List<ILoggingEvent> errors = modelLog.list.stream().filter(entry -> entry.getLevel() == Level.ERROR && namesTheSubscription(entry)).toList();
        assertThat(errors).as("the errors logged" + observations).hasSize(2);
        assertThat(errors.get(0).getFormattedMessage()).as("the error that says the model stops at a start position it can't open" + observations)
                .contains(SUBSCRIPTION_ID).contains("at its start position, will not restart subscription");
        assertThat(((ThrowableProxy) errors.get(0).getThrowableProxy()).getThrowable()).as("the refusal logged when the subscription stops after error 280" + observations)
                .isInstanceOfSatisfying(UnsupportedStartAtException.class, refusal -> assertUnreadableTokenRefusal(refusal, SUBSCRIPTION_ID, unreadable));
        assertThat(errors.get(1).getFormattedMessage()).as("the error that ends the subscription" + observations).contains(SUBSCRIPTION_ID).contains("terminated with an unrecoverable error");
        assertThat(((ThrowableProxy) errors.get(1).getThrowableProxy()).getThrowable()).as("the error the subscription fails with, the refusal logged before it" + observations)
                .isSameAs(((ThrowableProxy) errors.get(0).getThrowableProxy()).getThrowable());
    }

    @Test
    void an_unnamed_subscription_at_an_unreadable_resume_token_that_mongodb_refuses_fails_with_an_unsupported_start_position() {
        // Given a token from the server with its cluster time set to zero seconds, which the server answers 280 for and no time can be read from
        Checkpoint real = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        BsonDocument unreadable = new BsonDocument("_data", new BsonString("82" + "0000000000000000" + tokenData(real).substring(18)));

        // When
        Throwable failure = catchThrowable(() -> subscriptionModel.subscribe(SOMETHING_ONLY, StartAt.checkpoint(new MongoResumeTokenCheckpoint(unreadable))).blockLast(Duration.ofSeconds(15)));

        // Then
        assertThat(failure).as("the error the flux fails with, the start position the server refused, caused by the 280, and not a timeout or the 280 itself\nmodel log (WARN and above): " + logLines(Level.WARN))
                .isInstanceOfSatisfying(UnsupportedStartAtException.class, refusal -> assertUnreadableTokenRefusal(refusal, null, unreadable));
    }

    private static void assertUnreadableTokenRefusal(UnsupportedStartAtException refusal, String subscriptionId, BsonDocument unreadable) {
        assertThat(refusal.getMessage()).as("the message of the refusal").isEqualTo(MongoCommons.unreadableResumeTokenRefusedMessage(subscriptionId, unreadable));
        assertThat(refusal.getMessage()).as("the message of the refusal names a start position MongoDB can open").contains("MongoOperationTimeCheckpoint");
        assertThat(refusal.startAt()).as("the start position refused").isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class,
                refused -> assertThat(refused.checkpoint).isEqualTo(new MongoResumeTokenCheckpoint(unreadable)));
        assertThat(MongoCommons.isChangeStreamResumeTokenNotFound(requireNonNull(refusal.getCause(), "the cause of the refusal"))).as("the cause of the refusal is the 280 of the server: " + refusal.getCause()).isTrue();
    }

    @Test
    void canResumeFrom_answers_true_for_a_resume_token_of_another_collection_whose_time_the_oplog_reaches() {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        Checkpoint tokenOfTheOtherCollection;
        try (RawChanges raw = new RawChanges(otherCollection)) {
            write(eventStoreOn(otherCollection), event("other", "Something"));
            tokenOfTheOtherCollection = new MongoResumeTokenCheckpoint(raw.awaitChanges(1).get(0).getResumeToken());
        }
        write(eventStore, event("after", "Something"));
        write(eventStore, event("later", "Something"));

        // When
        AtomicReference<Boolean> answer = new AtomicReference<>();
        Throwable thrown = catchThrowable(() -> answer.set(subscriptionModel.canResumeFrom(tokenOfTheOtherCollection).block(Duration.ofSeconds(20))));

        // Then
        assertThat(thrown).as("what canResumeFrom failed with, with the commands the server failed " + commands.failed("aggregate")).isNull();
        assertThat(answer.get()).as("the answer of canResumeFrom").isTrue();
    }

    // The first event a subscription delivers gives a position the tests restart from, and the subscription is left running
    private Checkpoint deliverAndCaptureTheCheckpointOfTheFirstEvent(SubscriptionFilter filter, ReactorMongoEventStore store, List<CloudEvent> events) {
        AtomicReference<Checkpoint> stored = new AtomicReference<>();
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, filter, StartAt.subscriptionModelDefault(), cloudEvent -> {
            stored.compareAndSet(null, CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent));
            return Mono.empty();
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        store.write("stream-" + UUID.randomUUID(), Flux.fromIterable(events)).block(Duration.ofSeconds(10));
        await().atMost(Duration.ofSeconds(10)).until(() -> stored.get() != null);
        Checkpoint captured = stored.get();
        assertThat(captured).as("the checkpoint stored for the first event").isInstanceOf(MongoResumeTokenCheckpoint.class).isNotInstanceOf(MongoOperationTimeCheckpoint.class);
        return captured;
    }

    private static String tokenData(Checkpoint checkpoint) {
        return ((MongoResumeTokenCheckpoint) checkpoint).resumeToken.getString("_data").getValue();
    }

    // The first subscription finds out that the driver's cursor can't be read, and the model reads through Spring's changeStream from then on
    private void useTheChangeStreamOfSpring() {
        subscriptionModel.shutdown();
        subscriptionModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, databaseName) {
            @Override
            public Mono<MongoCollection<Document>> getCollection(String collectionName) {
                return super.getCollection(collectionName).map(ReactorMongoSubscriptionModelResumeTokenRefusedTest::collectionWithoutBatchCursors);
            }
        }, eventCollection, TimeRepresentation.RFC_3339_STRING);
        Subscription first = subscriptionModel.subscribe("first-to-fall-back", null, StartAt.now(), event -> Mono.empty());
        assertThat(first.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(subscriptionModel.readsQuietPositions()).as("reads quiet positions").isFalse());
        subscriptionModel.cancelSubscription("first-to-fall-back").block(Duration.ofSeconds(10));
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

    private ReactorMongoSubscriptionModel modelOn(String collection) {
        return new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, databaseName), collection, TimeRepresentation.RFC_3339_STRING);
    }

    private ReactorMongoEventStore eventStoreOn(String collection) {
        EventStoreConfig config = new EventStoreConfig.Builder().eventStoreCollectionName(collection)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        return new ReactorMongoEventStore(new ReactiveMongoTemplate(mongoClient, databaseName), config);
    }

    private static void write(ReactorMongoEventStore store, CloudEvent event) {
        store.write("stream-" + UUID.randomUUID(), Flux.just(event)).block(Duration.ofSeconds(10));
    }

    // The model's logger is static, so a model another test class left retrying logs here too. Every line the model
    // logs for a subscription with an id names it, the lines of its retries included
    private static boolean namesTheSubscription(ILoggingEvent entry) {
        return SUBSCRIPTION_NAMED.matcher(entry.getFormattedMessage()).find();
    }

    private static final Pattern SUBSCRIPTION_NAMED = Pattern.compile("\\b[Ss]ubscription " + Pattern.quote(SUBSCRIPTION_ID) + "\\b");

    private List<String> logLines(Level atLeast) {
        return modelLog.list.stream().filter(entry -> entry.getLevel().isGreaterOrEqual(atLeast))
                .map(entry -> entry.getLevel() + " " + entry.getFormattedMessage() + (entry.getThrowableProxy() == null ? "" : " [" + entry.getThrowableProxy().getClassName() + ": " + entry.getThrowableProxy().getMessage() + "]")).toList();
    }

    private static MongoCommandException changeStreamFatalError() {
        BsonDocument response = new BsonDocument("ok", new BsonInt32(0))
                .append("code", new BsonInt32(280))
                .append("errmsg", new BsonString("ChangeStreamFatalError thrown by a listener, not by the change stream"));
        return new MongoCommandException(response, new ServerAddress());
    }

    private static CloudEvent event(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType(type)
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }

    /**
     * Reads the change stream of a collection with the driver, opened before the caller writes, so a test can see the
     * cluster time and the resume token of what was written.
     */
    private final class RawChanges implements AutoCloseable {
        private final List<ChangeStreamDocument<Document>> changes = new CopyOnWriteArrayList<>();
        private final Disposable reading;

        RawChanges(String collection) {
            int openedBefore = rawCommands.changeStreamsOpened().size();
            MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(collection);
            reading = Flux.from(events.watch()).subscribe(changes::add);
            // The server has answered the aggregate once the stream is positioned, so a write after this is seen by it
            await().atMost(Duration.ofSeconds(20)).until(() -> rawCommands.changeStreamsOpened().size() > openedBefore && rawCommands.changeStreamsOpened().get(openedBefore).reply() != null);
        }

        List<ChangeStreamDocument<Document>> awaitChanges(int count) {
            await().atMost(Duration.ofSeconds(20)).until(() -> changes.size() >= count);
            return List.copyOf(changes);
        }

        @Override
        public void close() {
            reading.dispose();
        }
    }

    /**
     * Subscribes {@link #SUBSCRIPTION_ID} from a stored checkpoint and records what happens, so an assertion that fails
     * can say what was delivered, how many change streams were opened and what the model logged.
     */
    private final class Restart {
        private final List<String> delivered = new CopyOnWriteArrayList<>();
        private final int openedBefore = commands.changeStreamsOpened().size();
        private final int logBefore = modelLog.list.size();
        private String startFailure = "none";
        private boolean started;

        void begin(SubscriptionFilter filter, Checkpoint from) {
            Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, filter, StartAt.checkpoint(from), cloudEvent -> {
                delivered.add(cloudEvent.getId());
                return Mono.empty();
            });
            try {
                started = Boolean.TRUE.equals(subscription.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15)));
            } catch (RuntimeException e) {
                startFailure = e.toString();
            }
        }

        void awaitDelivered(String... ids) {
            try {
                await().atMost(Duration.ofSeconds(10)).until(() -> delivered.containsAll(List.of(ids)));
            } catch (RuntimeException ignored) {
                // Observed by the assertions
            }
        }

        // Gives a retry loop time to show itself
        void letARetryLoopShowItself() {
            await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);
        }

        List<CommandLog.Sent> changeStreamsOpened() {
            return commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        }

        List<String> warnings() {
            return modelLog.list.stream().skip(logBefore).filter(entry -> entry.getLevel().isGreaterOrEqual(Level.WARN) && namesTheSubscription(entry))
                    .map(entry -> entry.getLevel() + " " + entry.getFormattedMessage()).toList();
        }

        String observations() {
            return "\nrestart started within 10s: " + started + " (failure: " + startFailure + ")"
                    + "\nevents delivered by the restart: " + delivered
                    + "\nchange streams opened by the restart: " + changeStreamsOpened().size()
                    + "\nchange streams the server refused: " + changeStreamsOpened().stream().filter(opened -> opened.failure() != null).map(opened -> opened.failure().toString()).toList()
                    + "\ngetMores the server refused: " + commands.failed("getMore").stream().map(sent -> sent.failure().toString()).toList()
                    + "\nstages opened: " + changeStreamsOpened().stream().map(opened -> opened.changeStreamStage().toJson()).toList()
                    + "\nmodel log (WARN and above): " + logLines(Level.WARN);
        }
    }
}
