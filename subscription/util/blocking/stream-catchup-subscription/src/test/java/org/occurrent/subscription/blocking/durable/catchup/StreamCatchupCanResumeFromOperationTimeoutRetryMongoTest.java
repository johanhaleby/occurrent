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
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.cloudevents.CloudEvent;
import org.bson.BsonDocument;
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
import org.occurrent.retry.RetryStrategy;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * With {@code timeoutMS} set on the subscription client, the driver throws a {@code MongoOperationTimeoutException}
 * for a call that runs out of time, and for every server selection timeout. The subscription model retries that
 * failure, as 0.34.0 did, where every {@code MongoTimeoutException} counted as transient, this subclass included. A
 * catch-up whose probe of the live start times out once still goes live.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupCanResumeFromOperationTimeoutRetryMongoTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final Duration TIMEOUT_MS = Duration.ofSeconds(1);
    private static final int BLOCK_TIME_MS = 4_000;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final Set<Integer> probeRequests = ConcurrentHashMap.newKeySet();
    private final AtomicInteger probesThatTimedOut = new AtomicInteger();

    private MongoClient eventStoreClient;
    private MongoClient subscriptionClient;
    private MongoEventStore eventStore;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private ExecutorService dispatcher;
    private StreamCatchupSubscriptionModel catchup;
    private String appName;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        String databaseName = requireNonNull(connectionString.getDatabase());
        String collectionName = requireNonNull(connectionString.getCollection());
        appName = "can-resume-" + UUID.randomUUID().toString().substring(0, 8);
        eventStoreClient = MongoClients.create(connectionString);
        subscriptionClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).applicationName(appName)
                .timeout(TIMEOUT_MS.toMillis(), MILLISECONDS)
                .addCommandListener(new CommandListener() {
                    @Override
                    public void commandStarted(CommandStartedEvent event) {
                        if (isTheProbe(event.getCommand())) {
                            probeRequests.add(event.getRequestId());
                        }
                    }

                    @Override
                    public void commandFailed(CommandFailedEvent event) {
                        if (probeRequests.contains(event.getRequestId()) && event.getThrowable() instanceof MongoOperationTimeoutException) {
                            probesThatTimedOut.incrementAndGet();
                        }
                    }
                }).build());
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        eventStore = new MongoEventStore(eventStoreClient, databaseName, collectionName, eventStoreConfig);
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), SOURCE).idMapper(DomainEvent::eventId).build();
        dispatcher = Executors.newCachedThreadPool();
        MongoDatabase database = subscriptionClient.getDatabase(databaseName);
        NativeMongoSubscriptionModel liveDelegate = new NativeMongoSubscriptionModel(database, collectionName, TimeRepresentation.RFC_3339_STRING, dispatcher,
                NativeMongoSubscriptionModelConfig.withConfig().retryStrategy(RetryStrategy.fixed(Duration.ofMillis(100)).maxAttempts(5)));
        catchup = new StreamCatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void shutdown() {
        if (catchup != null) {
            catchup.shutdown();
        }
        if (dispatcher != null) {
            dispatcher.shutdownNow();
        }
        if (eventStoreClient != null) {
            eventStoreClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            eventStoreClient.close();
        }
        if (subscriptionClient != null) {
            subscriptionClient.close();
        }
    }

    @Test
    void a_catchup_whose_canResumeFrom_probe_times_out_once_with_an_operation_timeout_retries_the_probe_goes_live_and_receives_what_is_written_after() {
        // Given a history and a probe of the live start that the server holds past the timeoutMS of the subscription client, once
        append(nameDefined("history1", 0));
        append(nameDefined("history2", 1));
        holdTheNextAggregateOf(appName);
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        // When the subscription catches up
        catchup.subscribe("subscription", StartAtTime.beginningOfTime(), event -> received.add(nameOf(event)));

        // Then the probe failed with an operation timeout at least once
        await("the probe of the live start timed out").atMost(30, SECONDS).untilAsserted(() -> assertThat(probesThatTimedOut).hasValueGreaterThanOrEqualTo(1));
        // And the subscription still goes live, since an operation timeout of the probe is transient and the probe was asked again
        await("the subscription goes live").atMost(30, SECONDS).untilAsserted(() -> assertThat(catchup.isRunning("subscription")).isTrue());
        append(nameDefined("afterLive", 2));
        await("the live subscription receives what was written after it went live").atMost(30, SECONDS)
                .untilAsserted(() -> assertThat(received).contains("afterLive"));
        assertThat(received).as("what the subscription received").containsExactly("history1", "history2", "afterLive");
    }

    // The probe is the aggregate that opens a change stream at the live start, which is where canResumeFrom asks MongoDB
    private static boolean isTheProbe(BsonDocument command) {
        if (!command.containsKey("aggregate") || !command.containsKey("pipeline")) {
            return false;
        }
        return command.getArray("pipeline").stream()
                .anyMatch(stage -> stage.isDocument() && stage.asDocument().containsKey("$changeStream")
                        && stage.asDocument().getDocument("$changeStream").containsKey("startAtOperationTime"));
    }

    // Holds only the first aggregate of the client with this appName, so every later attempt is answered at once
    private void holdTheNextAggregateOf(String appName) {
        eventStoreClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("aggregate")).append("blockConnection", true)
                        .append("blockTimeMS", BLOCK_TIME_MS).append("appName", appName)));
    }

    private String nameOf(CloudEvent cloudEvent) {
        return ((NameDefined) cloudEventConverter.toDomainEvent(cloudEvent)).name();
    }

    private static NameDefined nameDefined(String name, int secondsAfterStart) {
        return new NameDefined(UUID.randomUUID().toString(), LocalDateTime.of(2026, 1, 1, 0, 0, secondsAfterStart), "name", name);
    }

    private void append(DomainEvent event) {
        eventStore.write(UUID.randomUUID().toString(), cloudEventConverter.toCloudEvents(List.of(event)));
    }
}
