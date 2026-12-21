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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModelConfig;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A blocking catch-up model over the real {@link NativeMongoSubscriptionModel} whose live subscription was stopped
 * with the model. {@code start(true)} resumes that subscription in the live model, so it returns once the live change
 * stream has opened.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupStartResumesLiveSubscriptionMongoTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final int OPEN_BLOCKED_FOR_MS = 3_000;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final List<CloudEvent> received = new CopyOnWriteArrayList<>();
    private final String subscriptionId = UUID.randomUUID().toString();

    private MongoClient mongoClient;
    private MongoEventStore eventStore;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private ExecutorService dispatcher;
    private StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        String databaseName = requireNonNull(connectionString.getDatabase());
        String collectionName = requireNonNull(connectionString.getCollection());
        mongoClient = MongoClients.create(connectionString);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        eventStore = new MongoEventStore(mongoClient, databaseName, collectionName, eventStoreConfig);
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), SOURCE).idMapper(DomainEvent::eventId).build();
        dispatcher = Executors.newCachedThreadPool();
        MongoDatabase database = mongoClient.getDatabase(databaseName);
        NativeMongoSubscriptionModel liveModel = new NativeMongoSubscriptionModel(database, collectionName, TimeRepresentation.RFC_3339_STRING, dispatcher,
                NativeMongoSubscriptionModelConfig.withConfig().restartSubscriptionsOnChangeStreamHistoryLost(false));
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void shutdown() {
        if (mongoClient != null) {
            mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
        }
        if (catchup != null) {
            catchup.shutdown();
        }
        if (dispatcher != null) {
            dispatcher.shutdownNow();
        }
        if (mongoClient != null) {
            mongoClient.close();
        }
    }

    @Test
    void start_of_a_stopped_live_subscription_returns_only_once_its_change_stream_has_opened_when_the_server_is_slow_to_open_it() {
        // Given a live subscription that was stopped with the model, whose next change stream opens slowly
        catchup.subscribe(subscriptionId, StartAt.now(), received::add).waitUntilStarted();
        catchup.stop();
        blockTheNextChangeStreamOpenFor(OPEN_BLOCKED_FOR_MS);

        // When
        long startedAt = System.nanoTime();
        catchup.start(true);
        Duration startTook = Duration.ofNanos(System.nanoTime() - startedAt);

        // Then
        append("afterStart");
        await("the event written after start returned is delivered").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(received).extracting(this::nameOf).containsExactly("afterStart"));
        assertThat(startTook).as("how long start(true) took while the server held the change stream open for %d ms", OPEN_BLOCKED_FOR_MS)
                .isGreaterThanOrEqualTo(Duration.ofMillis(OPEN_BLOCKED_FOR_MS - 500));
    }

    private void blockTheNextChangeStreamOpenFor(int millis) {
        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("aggregate")).append("blockConnection", true).append("blockTimeMS", millis)));
    }

    private String nameOf(CloudEvent cloudEvent) {
        return ((NameDefined) cloudEventConverter.toDomainEvent(cloudEvent)).name();
    }

    private void append(String name) {
        DomainEvent event = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.of(2026, 1, 1, 0, 0), "name", name);
        eventStore.write(UUID.randomUUID().toString(), cloudEventConverter.toCloudEvents(List.of(event)));
    }
}
