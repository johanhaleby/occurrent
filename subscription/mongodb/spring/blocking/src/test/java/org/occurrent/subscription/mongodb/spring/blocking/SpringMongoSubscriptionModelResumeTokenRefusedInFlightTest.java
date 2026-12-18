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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A pause and a resume while the reply of MongoDB refusing a resume token with error 280 is on its way to the run that
 * sent the token, held there by a {@link RefusalHold}.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class SpringMongoSubscriptionModelResumeTokenRefusedInFlightTest {

    private static final String SUBSCRIPTION_ID = "in-flight";
    private static final SubscriptionFilter OTHER_ONLY = StreamSubscriptionFilter.filter(Filter.type("Other"));
    private static final Duration HELD_WITHIN = Duration.ofSeconds(15);

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ListAppender<ILoggingEvent> modelLog = new ListAppender<>();
    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private MongoDatabase database;
    private String eventCollection;
    private RefusalHold hold;
    private SpringMongoSubscriptionModel subscriptionModel;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void create_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("resumetokenrefusedinflight"));
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        eventCollection = "events-" + UUID.randomUUID();
        eventStore = new SpringMongoEventStore(new MongoTemplate(mongoClient, database.getName()), new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, database.getName())))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build());
        Logger logger = (Logger) LoggerFactory.getLogger(SpringMongoSubscriptionModel.class);
        logger.setLevel(Level.DEBUG);
        modelLog.start();
        logger.addAppender(modelLog);
    }

    @AfterEach
    void shut_down() {
        ((Logger) LoggerFactory.getLogger(SpringMongoSubscriptionModel.class)).detachAppender(modelLog);
        modelLog.stop();
        if (hold != null) {
            hold.letEveryRefusalGo();
        }
        if (subscriptionModel != null) {
            subscriptionModel.shutdown();
        }
        if (subscriberClient != null) {
            subscriberClient.close();
        }
        mongoClient.close();
    }

    @Test
    void a_resume_of_a_run_whose_refusal_is_in_flight_reopens_at_the_time_inside_the_token_after_the_old_run_recorded_it_with_a_retry_strategy_that_never_retries() throws InterruptedException {
        // Given a token of an event the filter excludes, so MongoDB refuses it as the change stream opens, and an event the filter selects after it
        Checkpoint refused = tokenOf(event("a", "Something"));
        write(event("b", "Other"));
        hold = new RefusalHold(2);
        subscriptionModel = modelHeldBy(hold, RetryStrategy.none());
        List<String> delivered = new CopyOnWriteArrayList<>();
        subscriptionModel.subscribe(SUBSCRIPTION_ID, OTHER_ONLY, StartAt.checkpoint(refused), cloudEvent -> delivered.add(cloudEvent.getId()));
        CountDownLatch firstRefusal = requireNonNull(hold.nextHeld(HELD_WITHIN), "the first opening was refused");

        // When it is paused and resumed while that refusal is in flight, so the resumed run also opens at the token, and
        // the first run's refusal is handled before the resumed run's
        subscriptionModel.pauseSubscription(SUBSCRIPTION_ID);
        subscriptionModel.resumeSubscription(SUBSCRIPTION_ID);
        CountDownLatch resumedRefusal = requireNonNull(hold.nextHeld(HELD_WITHIN), "the resumed run opened at the same token and was refused");
        firstRefusal.countDown();
        await().atMost(HELD_WITHIN).until(() -> refusalWarnings(refused) == 1);
        resumedRefusal.countDown();
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> delivered.contains("b"));
        } catch (RuntimeException ignored) {
            // Observed below
        }

        // Then the resumed run reopens at the time inside the token without asking the retry strategy, and delivers the event
        assertThat(delivered).as("the events delivered by the resumed run" + observations()).containsExactly("b");
    }

    private SpringMongoSubscriptionModel modelHeldBy(RefusalHold refusalHold, RetryStrategy retryStrategy) {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("resumetokenrefusedinflight"));
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(refusalHold).build());
        return new SpringMongoSubscriptionModel(new MongoTemplate(subscriberClient, database.getName()), eventCollection, TimeRepresentation.RFC_3339_STRING, retryStrategy);
    }

    private long refusalWarnings(Checkpoint refused) {
        BsonDocument token = ((MongoResumeTokenCheckpoint) refused).resumeToken;
        String warning = MongoCommons.resumeTokenRefusedFallbackMessage(SUBSCRIPTION_ID, token, requireNonNull(MongoCommons.clusterTimeOf(token)));
        return modelLog.list.stream().filter(entry -> entry.getLevel() == Level.WARN && warning.equals(entry.getFormattedMessage())).count();
    }

    private String observations() {
        return "\nmodel log (WARN and above): " + modelLog.list.stream().filter(entry -> entry.getLevel().isGreaterOrEqual(Level.WARN))
                .map(entry -> entry.getLevel() + " " + entry.getFormattedMessage() + (entry.getThrowableProxy() == null ? "" : " [" + entry.getThrowableProxy().getClassName() + ": " + entry.getThrowableProxy().getMessage() + "]")).toList();
    }

    // The resume token of event, read from a change stream of the event collection
    private Checkpoint tokenOf(CloudEvent event) {
        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> raw = database.getCollection(eventCollection).watch().cursor()) {
            write(event);
            return new MongoResumeTokenCheckpoint(requireNonNull(read(raw, 1).get(0).getResumeToken()));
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

    private void write(CloudEvent event) {
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event));
    }

    private static CloudEvent event(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType(type)
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }
}
