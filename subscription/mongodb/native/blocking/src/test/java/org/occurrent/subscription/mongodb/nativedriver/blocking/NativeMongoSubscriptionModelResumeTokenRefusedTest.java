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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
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
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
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
class NativeMongoSubscriptionModelResumeTokenRefusedTest {

    private static final String SUBSCRIPTION_ID = "X";
    private static final SubscriptionFilter SOMETHING_ONLY = StreamSubscriptionFilter.filter(Filter.type("Something"));
    private static final SubscriptionFilter OTHER_ONLY = StreamSubscriptionFilter.filter(Filter.type("Other"));

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ListAppender<ILoggingEvent> modelLog = new ListAppender<>();
    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private MongoDatabase database;
    private CommandLog commands;
    private ExecutorService executor;
    private String eventCollection;
    private NativeMongoSubscriptionModel subscriptionModel;
    private MongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("resumetokenrefused"));
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        executor = Executors.newCachedThreadPool();
        eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = modelOn(eventCollection);
        eventStore = eventStoreOn(eventCollection);
        Logger logger = (Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class);
        logger.setLevel(Level.INFO);
        modelLog.start();
        logger.addAppender(modelLog);
    }

    @AfterEach
    void shut_down() {
        ((Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class)).detachAppender(modelLog);
        modelLog.stop();
        subscriptionModel.shutdown();
        executor.shutdownNow();
        subscriberClient.close();
        mongoClient.close();
    }

    @Test
    void a_restart_with_a_filter_that_excludes_the_event_of_the_stored_resume_token_delivers_what_the_new_filter_selects_without_a_retry_loop() {
        // Given
        Checkpoint captured = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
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
    void a_retry_strategy_that_never_retries_does_not_stop_the_subscription_reopening_at_the_time_of_a_refused_resume_token() {
        // Given
        Checkpoint captured = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
        write(eventStore, event("b", "Other"));
        write(eventStore, event("c", "Something"));
        List<String> delivered = new CopyOnWriteArrayList<>();
        NativeMongoSubscriptionModel neverRetries = new NativeMongoSubscriptionModel(subscriberClient.getDatabase(database.getName()), eventCollection, TimeRepresentation.RFC_3339_STRING, executor, RetryStrategy.none());

        // When
        try {
            neverRetries.subscribe(SUBSCRIPTION_ID, OTHER_ONLY, StartAt.checkpoint(captured), cloudEvent -> delivered.add(cloudEvent.getId()));
            try {
                await().atMost(Duration.ofSeconds(10)).until(() -> delivered.contains("b"));
            } catch (RuntimeException ignored) {
                // Observed below
            }

            // Then
            assertThat(delivered).as("the events delivered by the subscription" + "\nmodel log (WARN and above): " + logLines(Level.WARN)).containsExactly("b");
        } finally {
            neverRetries.shutdown();
        }
    }

    @Test
    void a_resume_token_of_another_collection_reopens_at_its_time_and_delivers_the_events_written_at_or_after_it_without_a_retry_loop() {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        MongoEventStore otherStore = eventStoreOn(otherCollection);
        write(eventStore, event("before", "Something"));
        Checkpoint tokenOfTheOtherCollection = resumeTokenOfTheFirstEventWrittenTo(otherCollection, otherStore, event("other", "Something"));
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
    void the_events_written_at_exactly_the_time_of_a_refused_resume_token_are_delivered() {
        // Given
        MongoCollection<Document> events = database.getCollection(eventCollection);
        List<ChangeStreamDocument<Document>> sameWrite;
        Checkpoint firstOfTheWrite;
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> raw = events.watch().cursor()) {
            firstOfTheWrite = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore,
                    List.of(event("first", "Something"), event("second", "Other"), event("third", "Other")));
            sameWrite = read(raw, 3);
        }
        assertThat(sameWrite.stream().map(ChangeStreamDocument::getClusterTime).distinct().toList())
                .as("the events of one write share a cluster time, the precondition of this test").hasSize(1);
        assertThat(sameWrite.stream().map(ChangeStreamDocument::getResumeToken).distinct().toList()).as("and have a resume token each").hasSize(3);
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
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
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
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
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted(Duration.ofSeconds(10));
        restart.awaitDelivered("b", "x", "y");
        restart.letARetryLoopShowItself();

        // Then
        assertThat(restart.delivered).as("the events delivered, none of them twice" + restart.observations()).containsExactly("b", "x", "y");
        assertThat(restart.warnings()).as("the one warning of the fallback" + restart.observations()).hasSize(1);
    }

    @Test
    void error_280_thrown_by_a_quiet_position_listener_is_not_taken_for_mongodb_refusing_the_resume_token_so_the_retry_reopens_after_the_token_and_delivers_nothing_twice() {
        // Given
        Checkpoint captured = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
        AtomicBoolean listenerThrew = new AtomicBoolean();
        subscriptionModel.addQuietPositionListener(subscriptionId -> {
            if (listenerThrew.compareAndSet(false, true)) {
                throw changeStreamFatalError();
            }
            return null;
        });
        Restart restart = new Restart();

        // When
        restart.begin(SOMETHING_ONLY, captured);
        await().atMost(Duration.ofSeconds(10)).untilTrue(listenerThrew);
        write(eventStore, event("b", "Something"));
        restart.awaitDelivered("b");
        restart.letARetryLoopShowItself();

        // Then
        assertThat(restart.delivered).as("the events delivered by the restart, the one handled before it among them if it reopened at the time of the token" + restart.observations()).containsExactly("b");
        List<BsonDocument> opened = restart.changeStreamsOpened();
        assertThat(opened).as("the change streams opened by the restart, the first one and the retry" + restart.observations()).hasSize(2);
        BsonDocument resumeToken = ((MongoResumeTokenCheckpoint) captured).resumeToken;
        assertThat(opened).as("each opened after the resume token of the event handled before the restart, never at an operation time" + restart.observations())
                .allSatisfy(stage -> assertThat(stage).containsEntry("startAfter", resumeToken).doesNotContainKey("startAtOperationTime"));
    }

    @Test
    void an_unreadable_resume_token_that_mongodb_refuses_stops_the_subscription_with_an_error_and_the_change_stream_is_not_opened_again() {
        // Given a token from the server with its cluster time set to zero seconds, which the server answers 280 for and no time can be read from
        Checkpoint real = deliverAndCaptureTheCheckpointOfTheFirstEvent(SOMETHING_ONLY, eventStore, List.of(event("a", "Something")));
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
        BsonDocument unreadable = new BsonDocument("_data", new BsonString("82" + "0000000000000000" + tokenData(real).substring(18)));
        int openedBefore = commands.changeStreamsOpened().size();

        // When
        Subscription restarted = subscriptionModel.subscribe(SUBSCRIPTION_ID, SOMETHING_ONLY, StartAt.checkpoint(new MongoResumeTokenCheckpoint(unreadable)), cloudEvent -> {
        });
        Throwable startFailure = catchThrowable(() -> restarted.waitUntilStarted(Duration.ofSeconds(10)));
        await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);

        // Then
        List<BsonDocument> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        String observations = "\nstart failure: " + startFailure + "\nchange streams opened by the restart: " + opened.size() + "\ncommands the server failed: " + commands.refusals()
                + "\nmodel log (WARN and above): " + logLines(Level.WARN);
        assertThat(startFailure).as("the failure waitUntilStarted throws" + observations).isInstanceOf(UnsupportedStartAtException.class);
        assertThat(startFailure).hasMessageContaining(SUBSCRIPTION_ID).hasMessageContaining(unreadable.getString("_data").getValue()).hasMessageContaining("280").hasMessageContaining("MongoOperationTimeCheckpoint")
                .hasMessageContaining("before the first missing event");
        assertThat(startFailure).as("the refusal of the server" + observations).rootCause().isInstanceOfSatisfying(MongoCommandException.class, e -> assertThat(e.getErrorCode()).isEqualTo(280));
        assertThat(opened).as("the change streams opened by the restart, which is the one the server refused" + observations).hasSize(1);
        List<ILoggingEvent> errors = modelLog.list.stream().filter(entry -> entry.getLevel() == Level.ERROR).toList();
        assertThat(errors).as("the errors logged" + observations).hasSize(1);
        assertThat(errors.get(0).getFormattedMessage() + " " + errors.get(0).getThrowableProxy().getMessage()).contains(SUBSCRIPTION_ID).contains("280").contains(unreadable.getString("_data").getValue());
        assertThat(subscriptionModel.subscriptionIds()).as("the id is free to subscribe with again" + observations).doesNotContain(SUBSCRIPTION_ID);
    }

    @Test
    void the_cluster_time_in_a_resume_token_equals_the_cluster_time_of_its_change_stream_document() {
        // Given
        MongoCollection<Document> events = database.getCollection("decoder-" + UUID.randomUUID());
        events.insertOne(new Document("n", 0));
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> raw = events.watch().cursor()) {
            events.insertOne(new Document("n", 1));
            ChangeStreamDocument<Document> inserted = read(raw, 1).get(0);

            // When
            BsonTimestamp decoded = clusterTimeOf(inserted.getResumeToken());

            // Then
            assertThat(decoded).isEqualTo(inserted.getClusterTime());
        }
    }

    @Test
    void the_cluster_time_in_a_resume_token_equals_the_cluster_time_of_each_event_written_inside_a_transaction() {
        // Given
        MongoCollection<Document> events = database.getCollection("decoder-" + UUID.randomUUID());
        events.insertOne(new Document("n", 0));
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> raw = events.watch().cursor(); ClientSession session = mongoClient.startSession()) {
            session.withTransaction(() -> {
                events.insertOne(session, new Document("n", 1));
                events.insertOne(session, new Document("n", 2));
                return null;
            });

            // When
            List<ChangeStreamDocument<Document>> inTheTransaction = read(raw, 2);

            // Then
            assertThat(inTheTransaction).hasSize(2).allSatisfy(change -> assertThat(clusterTimeOf(change.getResumeToken())).isEqualTo(change.getClusterTime()));
        }
    }

    @Test
    void the_post_batch_resume_token_of_an_empty_batch_has_a_cluster_time_that_is_not_before_the_last_event_read() {
        // Given
        MongoCollection<Document> events = database.getCollection("decoder-" + UUID.randomUUID());
        events.insertOne(new Document("n", 0));
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> raw = events.watch().cursor()) {
            events.insertOne(new Document("n", 1));
            ChangeStreamDocument<Document> inserted = read(raw, 1).get(0);

            // When
            AtomicReference<BsonDocument> postBatchResumeToken = new AtomicReference<>();
            await().atMost(Duration.ofSeconds(10)).until(() -> {
                if (raw.tryNext() == null) {
                    postBatchResumeToken.set(raw.getResumeToken());
                    return true;
                }
                return false;
            });

            // Then
            BsonTimestamp decoded = clusterTimeOf(requireNonNull(postBatchResumeToken.get()));
            assertThat(decoded).as("the cluster time of the post batch resume token " + postBatchResumeToken.get()).isNotNull();
            assertThat(decoded).isGreaterThanOrEqualTo(inserted.getClusterTime());
        }
    }

    @Test
    void canResumeFrom_answers_true_for_a_resume_token_of_another_collection_whose_time_the_oplog_reaches() {
        // Given
        String otherCollection = "other-" + UUID.randomUUID();
        Checkpoint tokenOfTheOtherCollection = resumeTokenOfTheFirstEventWrittenTo(otherCollection, eventStoreOn(otherCollection), event("other", "Something"));
        write(eventStore, event("after", "Something"));
        write(eventStore, event("later", "Something"));

        // When
        AtomicReference<Boolean> answer = new AtomicReference<>();
        Throwable thrown = catchThrowable(() -> answer.set(subscriptionModel.canResumeFrom(tokenOfTheOtherCollection)));

        // Then
        assertThat(thrown).as("what canResumeFrom threw, with the commands the server failed " + commands.refusals()).isNull();
        assertThat(answer.get()).as("the answer of canResumeFrom").isTrue();
    }

    // The time of the first event a subscription delivers is a position every other test restarts from, and the subscription is left running
    private Checkpoint deliverAndCaptureTheCheckpointOfTheFirstEvent(SubscriptionFilter filter, MongoEventStore store, List<CloudEvent> events) {
        AtomicReference<Checkpoint> stored = new AtomicReference<>();
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, filter, StartAt.subscriptionModelDefault(),
                cloudEvent -> stored.compareAndSet(null, CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent)));
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        store.write("stream-" + UUID.randomUUID(), events);
        await().atMost(Duration.ofSeconds(10)).until(() -> stored.get() != null);
        Checkpoint captured = stored.get();
        assertThat(captured).as("the checkpoint stored for the first event").isInstanceOf(MongoResumeTokenCheckpoint.class).isNotInstanceOf(MongoOperationTimeCheckpoint.class);
        return captured;
    }

    private Checkpoint resumeTokenOfTheFirstEventWrittenTo(String collection, MongoEventStore store, CloudEvent event) {
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> raw = database.getCollection(collection).watch().cursor()) {
            write(store, event);
            return new MongoResumeTokenCheckpoint(read(raw, 1).get(0).getResumeToken());
        }
    }

    private static List<ChangeStreamDocument<Document>> read(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor, int count) {
        List<ChangeStreamDocument<Document>> read = new ArrayList<>();
        await().atMost(Duration.ofSeconds(20)).until(() -> {
            ChangeStreamDocument<Document> next = cursor.tryNext();
            if (next != null) {
                read.add(next);
            }
            return read.size() == count;
        });
        return read;
    }

    // Looked up when called, so the rest of this class compiles against a MongoCommons without the method
    private static BsonTimestamp clusterTimeOf(BsonDocument resumeToken) {
        try {
            return (BsonTimestamp) MongoCommons.class.getMethod("clusterTimeOf", BsonDocument.class).invoke(null, resumeToken);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String tokenData(Checkpoint checkpoint) {
        return ((MongoResumeTokenCheckpoint) checkpoint).resumeToken.getString("_data").getValue();
    }

    private NativeMongoSubscriptionModel modelOn(String collection) {
        return new NativeMongoSubscriptionModel(subscriberClient.getDatabase(database.getName()), collection, TimeRepresentation.RFC_3339_STRING, executor);
    }

    private MongoEventStore eventStoreOn(String collection) {
        return new MongoEventStore(mongoClient, database, database.getCollection(collection), new EventStoreConfig(TimeRepresentation.RFC_3339_STRING));
    }

    private static void write(MongoEventStore store, CloudEvent event) {
        store.write("stream-" + UUID.randomUUID(), List.of(event));
    }

    private List<String> logLines(Level atLeast) {
        return modelLog.list.stream().filter(entry -> entry.getLevel().isGreaterOrEqual(atLeast))
                .map(entry -> entry.getLevel() + " " + entry.getFormattedMessage() + (entry.getThrowableProxy() == null ? "" : " [" + entry.getThrowableProxy().getClassName() + ": " + entry.getThrowableProxy().getMessage() + "]")).toList();
    }

    private static MongoCommandException changeStreamFatalError() {
        BsonDocument response = new BsonDocument("ok", new BsonInt32(0))
                .append("code", new BsonInt32(MongoCommons.CHANGE_STREAM_FATAL_ERROR_CODE))
                .append("errmsg", new BsonString("ChangeStreamFatalError thrown by a listener, not by the change stream"));
        return new MongoCommandException(response, new ServerAddress());
    }

    private static CloudEvent event(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType(type)
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }

    /**
     * Subscribes {@link #SUBSCRIPTION_ID} from a stored checkpoint and records what happens, so an assertion that fails
     * can say what was delivered, how many change streams were opened and what the model logged.
     */
    private final class Restart {
        private final List<String> delivered = new CopyOnWriteArrayList<>();
        private final int openedBefore = commands.changeStreamsOpened().size();
        private final List<ILoggingEvent> warningsBefore = List.copyOf(modelLog.list);
        private String startFailure = "none";
        private boolean started;

        void begin(SubscriptionFilter filter, Checkpoint from) {
            Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, filter, StartAt.checkpoint(from), cloudEvent -> delivered.add(cloudEvent.getId()));
            try {
                started = subscription.waitUntilStarted(Duration.ofSeconds(10));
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

        List<BsonDocument> changeStreamsOpened() {
            return commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        }

        List<String> warnings() {
            return modelLog.list.stream().skip(warningsBefore.size()).filter(entry -> entry.getLevel().isGreaterOrEqual(Level.WARN))
                    .map(entry -> entry.getLevel() + " " + entry.getFormattedMessage()).toList();
        }

        String observations() {
            return "\nrestart started within 10s: " + started + " (failure: " + startFailure + ")"
                    + "\nevents delivered by the restart: " + delivered
                    + "\nchange streams opened by the restart: " + changeStreamsOpened().size()
                    + "\ncommands the server failed: " + commands.refusals()
                    + "\nstages opened: " + changeStreamsOpened()
                    + "\nmodel log (WARN and above): " + logLines(Level.WARN);
        }
    }
}
