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
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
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
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A start position that is a function, as a durable subscription gives, and that answers a resume token MongoDB
 * refuses with error 280 every time it is asked.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class SpringMongoSubscriptionModelResumeTokenRefusedDynamicTest {

    private static final String SUBSCRIPTION_ID = "X";
    private static final SubscriptionFilter SOMETHING_ONLY = StreamSubscriptionFilter.filter(Filter.type("Something"));
    private static final SubscriptionFilter OTHER_ONLY = StreamSubscriptionFilter.filter(Filter.type("Other"));

    @Container
    private static final ReplicaSetReadyMongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final ListAppender<ILoggingEvent> modelLog = new ListAppender<>();
    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private CommandLog commands;
    private SpringMongoSubscriptionModel subscriptionModel;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void create_the_subscription_model_and_the_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("resumetokenrefuseddynamic"));
        mongoClient = MongoClients.create(connectionString);
        MongoDatabase database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        String eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new SpringMongoSubscriptionModel(new MongoTemplate(subscriberClient, database.getName()), eventCollection, TimeRepresentation.RFC_3339_STRING);
        eventStore = new SpringMongoEventStore(new MongoTemplate(mongoClient, database.getName()), new EventStoreConfig.Builder().eventStoreCollectionName(eventCollection)
                .transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, database.getName())))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING).build());
        Logger logger = (Logger) LoggerFactory.getLogger(SpringMongoSubscriptionModel.class);
        logger.setLevel(Level.INFO);
        modelLog.start();
        logger.addAppender(modelLog);
    }

    @AfterEach
    void shut_down() {
        ((Logger) LoggerFactory.getLogger(SpringMongoSubscriptionModel.class)).detachAppender(modelLog);
        modelLog.stop();
        subscriptionModel.shutdown();
        subscriberClient.close();
        mongoClient.close();
    }

    @Test
    void a_start_position_that_is_a_function_giving_a_refused_resume_token_delivers_what_the_filter_selects_without_a_retry_loop_and_is_not_asked_again() {
        // Given
        AtomicReference<Checkpoint> stored = new AtomicReference<>();
        Subscription first = subscriptionModel.subscribe(SUBSCRIPTION_ID, SOMETHING_ONLY, StartAt.subscriptionModelDefault(),
                cloudEvent -> stored.compareAndSet(null, CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent)));
        assertThat(first.waitUntilStarted(Duration.ofSeconds(10))).isTrue();
        write(event("a", "Something"));
        await().atMost(Duration.ofSeconds(10)).until(() -> stored.get() != null);
        subscriptionModel.cancelSubscription(SUBSCRIPTION_ID);
        write(event("b", "Other"));
        write(event("c", "Something"));
        Checkpoint captured = stored.get();
        assertThat(captured).isInstanceOf(MongoResumeTokenCheckpoint.class);
        int openedBefore = commands.changeStreamsOpened().size();
        int logBefore = modelLog.list.size();
        AtomicInteger calls = new AtomicInteger();
        List<String> delivered = new CopyOnWriteArrayList<>();

        // When
        subscriptionModel.subscribe(SUBSCRIPTION_ID, OTHER_ONLY, StartAt.dynamic(context -> {
            calls.incrementAndGet();
            return StartAt.checkpoint(captured);
        }), cloudEvent -> delivered.add(cloudEvent.getId()));
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> delivered.contains("b"));
        } catch (RuntimeException ignored) {
            // Observed below
        }
        // Gives a retry loop time to show itself
        await().pollDelay(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).until(() -> true);

        // Then
        List<?> opened = commands.changeStreamsOpened().subList(openedBefore, commands.changeStreamsOpened().size());
        String observations = "\nevents delivered: " + delivered + "\nchange streams opened: " + opened.size() + "\nstart position function called: " + calls + " times"
                + "\ncommands the server failed: " + commands.refusals()
                + "\nmodel log (WARN and above): " + modelLog.list.stream().skip(logBefore).filter(entry -> entry.getLevel().isGreaterOrEqual(Level.WARN)).map(entry -> entry.getLevel() + " " + entry.getFormattedMessage()).toList();
        assertThat(delivered).as("the events delivered" + observations).containsExactly("b");
        assertThat(opened).as("the change streams opened, the refused one and the reopen at the time" + observations).hasSizeLessThanOrEqualTo(2);
        assertThat(calls.get()).as("the start position function is not asked again after the fallback" + observations).isLessThanOrEqualTo(2);
    }

    private void write(CloudEvent event) {
        eventStore.write("stream-" + UUID.randomUUID(), List.of(event));
    }

    private static CloudEvent event(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType(type)
                .withDataContentType("application/json").withData("{}".getBytes(StandardCharsets.UTF_8)).build();
    }
}
