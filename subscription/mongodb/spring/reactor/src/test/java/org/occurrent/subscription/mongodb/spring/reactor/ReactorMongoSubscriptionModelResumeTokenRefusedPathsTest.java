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
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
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
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The ways a reactor subscription can be handed a resume token that MongoDB refuses with error 280, other than a named
 * subscription that reads through the driver's cursor with a fixed start position, namely a subscription without an id, a
 * named one that reads through Spring's changeStream, and a start position that is a function.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class ReactorMongoSubscriptionModelResumeTokenRefusedPathsTest {

    private static final String SUBSCRIPTION_ID = "X";
    private static final SubscriptionFilter SOMETHING_ONLY = StreamSubscriptionFilter.filter(Filter.type("Something"));
    private static final SubscriptionFilter OTHER_ONLY = StreamSubscriptionFilter.filter(Filter.type("Other"));

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ListAppender<ILoggingEvent> modelLog = new ListAppender<>();
    private String databaseName;
    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private CommandLog commands;
    private ReactorMongoSubscriptionModel subscriptionModel;
    private ReactorMongoEventStore eventStore;
    private String eventCollection;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("resumetokenrefusedpaths"));
        databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, databaseName), eventCollection, TimeRepresentation.RFC_3339_STRING);
        EventStoreConfig config = new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        eventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(mongoClient, databaseName), config);
        Logger logger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
        logger.setLevel(Level.INFO);
        modelLog.start();
        logger.addAppender(modelLog);
    }

    private List<ILoggingEvent> modelLogSnapshot() {
        synchronized (modelLog) {
            return new ArrayList<>(modelLog.list);
        }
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
    void an_unnamed_subscription_restarted_at_a_resume_token_its_filter_no_longer_matches_delivers_what_the_filter_selects_without_a_retry_loop() {
        // Given
        Checkpoint captured = refusedTokenWithBAndCWritten();
        Observed observed = new Observed();

        // When
        observed.read(subscriptionModel.subscribe(OTHER_ONLY, StartAt.checkpoint(captured)));

        // Then
        observed.assertDeliveredBWithoutALoop();
    }

    @Test
    void an_unnamed_subscription_failing_on_history_loss_restarted_at_a_resume_token_its_filter_no_longer_matches_delivers_what_the_filter_selects_without_a_retry_loop() {
        // Given
        Checkpoint captured = refusedTokenWithBAndCWritten();
        Observed observed = new Observed();

        // When
        observed.read(subscriptionModel.subscribeFailingOnHistoryLoss(OTHER_ONLY, StartAt.checkpoint(captured)));

        // Then
        observed.assertDeliveredBWithoutALoop();
    }

    @Test
    void a_named_subscription_that_reads_through_springs_change_stream_restarted_at_a_resume_token_its_filter_no_longer_matches_delivers_what_the_filter_selects_without_a_retry_loop() {
        // Given
        Checkpoint captured = refusedTokenWithBAndCWritten();
        useTheChangeStreamOfSpring();
        Observed observed = new Observed();

        // When
        observed.subscribeNamed(StartAt.checkpoint(captured));

        // Then
        observed.assertDeliveredBWithoutALoop();
    }

    @Test
    void a_named_subscription_whose_start_position_is_a_function_that_gives_a_refused_resume_token_delivers_what_the_filter_selects_without_a_retry_loop() {
        // Given
        Checkpoint captured = refusedTokenWithBAndCWritten();
        AtomicInteger calls = new AtomicInteger();
        Observed observed = new Observed();

        // When
        observed.subscribeNamed(StartAt.dynamic(context -> {
            calls.incrementAndGet();
            return StartAt.checkpoint(captured);
        }));

        // Then
        observed.assertDeliveredBWithoutALoop(() -> "\nstart position function called: " + calls + " times");
        assertThat(calls.get()).as("the start position function is not asked again after the fallback" + observed.observations(() -> "\nstart position function called: " + calls + " times")).isLessThanOrEqualTo(2);
    }

    @Test
    void a_named_subscription_that_reads_through_springs_change_stream_whose_start_position_is_a_function_that_gives_a_refused_resume_token_delivers_what_the_filter_selects_without_a_retry_loop() {
        // Given
        Checkpoint captured = refusedTokenWithBAndCWritten();
        useTheChangeStreamOfSpring();
        AtomicInteger calls = new AtomicInteger();
        Observed observed = new Observed();

        // When
        observed.subscribeNamed(StartAt.dynamic(context -> {
            calls.incrementAndGet();
            return StartAt.checkpoint(captured);
        }));

        // Then
        observed.assertDeliveredBWithoutALoop(() -> "\nstart position function called: " + calls + " times");
        assertThat(calls.get()).as("the start position function is not asked again after the fallback" + observed.observations(() -> "\nstart position function called: " + calls + " times")).isLessThanOrEqualTo(2);
    }

    // The token of a, which the filter of the restart does not match, with b that it matches and c that it does not written after it
    private Checkpoint refusedTokenWithBAndCWritten() {
        AtomicReference<Checkpoint> stored = new AtomicReference<>();
        Subscription subscription = subscriptionModel.subscribe(SUBSCRIPTION_ID, SOMETHING_ONLY, StartAt.subscriptionModelDefault(), cloudEvent -> {
            stored.compareAndSet(null, CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent));
            return Mono.empty();
        });
        assertThat(subscription.waitUntilStarted(Duration.ofSeconds(10)).block(Duration.ofSeconds(15))).isTrue();
        write(event("a", "Something"));
        await().atMost(Duration.ofSeconds(10)).until(() -> stored.get() != null);
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID).block(Duration.ofSeconds(10));
        write(event("b", "Other"));
        write(event("c", "Something"));
        assertThat(stored.get()).isInstanceOf(MongoResumeTokenCheckpoint.class);
        return stored.get();
    }

    // The first subscription finds out that the driver's cursor can't be read, and the model reads through Spring's changeStream from then on
    private void useTheChangeStreamOfSpring() {
        subscriptionModel.shutdown();
        subscriptionModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, databaseName) {
            @Override
            public Mono<MongoCollection<Document>> getCollection(String collectionName) {
                return super.getCollection(collectionName).map(ReactorMongoSubscriptionModelResumeTokenRefusedPathsTest::collectionWithoutBatchCursors);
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

    private void write(CloudEvent event) {
        eventStore.write("stream-" + UUID.randomUUID(), Flux.just(event)).block(Duration.ofSeconds(10));
    }

    private static CloudEvent event(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType(type)
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }

    /**
     * What a restart delivers and how many change streams it opens, with the observations an assertion that fails prints.
     */
    private final class Observed {
        private final List<String> delivered = new CopyOnWriteArrayList<>();
        private final int openedBefore = commands.changeStreamsOpened().size();
        private final int logBefore = modelLogSnapshot().size();
        private Disposable reading;

        void read(Flux<CloudEvent> events) {
            reading = events.subscribe(cloudEvent -> delivered.add(cloudEvent.getId()), error -> delivered.add("failed: " + error));
        }

        void subscribeNamed(StartAt startAt) {
            Supplier<Subscription> subscribe = () -> subscriptionModel.subscribe(SUBSCRIPTION_ID, OTHER_ONLY, startAt, cloudEvent -> {
                delivered.add(cloudEvent.getId());
                return Mono.empty();
            });
            subscribe.get();
        }

        void assertDeliveredBWithoutALoop() {
            assertDeliveredBWithoutALoop(() -> "");
        }

        void assertDeliveredBWithoutALoop(Supplier<String> extra) {
            try {
                await().atMost(Duration.ofSeconds(10)).until(() -> delivered.contains("b"));
            } catch (RuntimeException ignored) {
                // Observed by the assertions
            }
            assertThat(delivered).as("the events delivered" + observations(extra)).containsExactly("b");
            // Gives a retry loop time to show itself
            await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);
            assertThat(changeStreamsOpened()).as("the change streams opened, the refused one and the reopen at the time" + observations(extra)).hasSizeLessThanOrEqualTo(2);
            if (reading != null) {
                reading.dispose();
            }
        }

        List<CommandLog.Sent> changeStreamsOpened() {
            return commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        }

        String observations(Supplier<String> extra) {
            return "\nevents delivered: " + delivered
                    + "\nchange streams opened: " + changeStreamsOpened().size()
                    + "\ngetMores the server refused: " + commands.failed("getMore").stream().map(sent -> sent.failure().toString()).toList()
                    + "\nmodel log (WARN and above): " + modelLogSnapshot().stream().skip(logBefore).filter(entry -> entry.getLevel().isGreaterOrEqual(Level.WARN))
                    .map(entry -> entry.getLevel() + " " + entry.getFormattedMessage()).toList()
                    + extra.get();
        }
    }
}
