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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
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
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.transaction.ReactiveTransactionManager;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.time.ZoneOffset.UTC;
import static java.time.temporal.ChronoUnit.MILLIS;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.functional.CheckedFunction.unchecked;
import static org.occurrent.time.TimeConversion.toLocalDateTime;

/**
 * A fail point lets the {@code aggregate} that opens a subscription's change stream through and fails or blocks every
 * {@code aggregate} after it, which are the probes of {@code canResumeFrom}.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoSubscriptionModelResumeProbeTimeoutTest {

    private static final String SUBSCRIBER_APPLICATION_NAME = "resume-probe-timeout-subscriber";
    private static final Duration BOUND = Duration.ofSeconds(30);
    // ExceededTimeLimit is transient, and unlike a not primary error the driver does not mark the server unknown for it
    private static final int EXCEEDED_TIME_LIMIT = 262;
    // The longest a start waits for the probe
    private static final Duration RESUME_PROBE_TIMEOUT = Duration.ofSeconds(5);
    // Longer than the start waits, so the reply arrives after the start has stopped waiting
    private static final Duration BLOCK_TIME = Duration.ofSeconds(8);

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final ObjectMapper objectMapper = new ObjectMapper();
    // The client that writes the events, which the fail point never touches
    private MongoClient mongoClient;
    private MongoClient subscriberClient;
    private CommandLog commands;
    private String databaseName;
    private ReactorMongoEventStore mongoEventStore;
    private ReactorMongoSubscriptionModel subscriptionModel;

    @BeforeEach
    void createSubscriptionModel() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".resumeprobetimeout");
        databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        commands = new CommandLog();
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString)
                .applicationName(SUBSCRIBER_APPLICATION_NAME).addCommandListener(commands).build());
        subscriptionModel = subscriptionModelWithBackoff(Duration.of(20, MILLIS), Duration.of(200, MILLIS));
        ReactiveTransactionManager transactionManager = new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName));
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder().eventStoreCollectionName("events").transactionConfig(transactionManager).timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        mongoEventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(mongoClient, databaseName), eventStoreConfig);
    }

    @AfterEach
    void shutdown() {
        subscriptionModel.shutdown();
        FailPoint.off(mongoClient);
        subscriberClient.close();
        mongoClient.close();
    }

    @Test
    void a_subscription_resumed_from_a_past_position_starts_and_reads_while_the_probe_of_canResumeFrom_keeps_failing_transiently() {
        // Given
        Checkpoint past = requireNonNull(subscriptionModel.globalCheckpoint().block(BOUND));
        NameDefined writtenBeforeSubscribing = nameDefined();
        write(writtenBeforeSubscribing);
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("skip", 1), new Document("errorCode", EXCEEDED_TIME_LIMIT));
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = subscriptionModel.subscribe("resumed", StartAt.checkpoint(past), event -> Mono.fromRunnable(() -> delivered.add(event.getId())));

        // Then
        assertThat(subscription.waitUntilStarted(BOUND).block()).as("subscription started within %s", BOUND).isTrue();
        NameDefined writtenAfterStarting = nameDefined();
        write(writtenAfterStarting);
        await().atMost(BOUND).untilAsserted(() -> assertThat(delivered).as("events delivered").containsExactly(writtenBeforeSubscribing.eventId(), writtenAfterStarting.eventId()));
        assertAll(
                () -> assertThat(commands.canResumeFromProbes()).as("probes sent").isNotEmpty()
                        .allSatisfy(probe -> assertThat(probe.reply()).as("reply to a probe").isNull()),
                () -> assertThat(commands.failed("aggregate")).as("aggregates the server failed").isNotEmpty()
                        .allMatch(CommandLog.Sent::isCanResumeFromProbe),
                () -> assertThat(commands.changeStreamsOpened()).as("change streams opened").singleElement()
                        .satisfies(opened -> assertThat(opened.failure()).as("failure of the change stream").isNull()));
    }

    @Test
    void the_cursor_of_a_probe_answering_after_the_start_has_stopped_waiting_is_closed() {
        // Given
        Checkpoint past = requireNonNull(subscriptionModel.globalCheckpoint().block(BOUND));
        Document block = new Document("blockConnection", true).append("blockTimeMS", (int) BLOCK_TIME.toMillis());
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("skip", 1), block);

        // When
        Subscription subscription = subscriptionModel.subscribe("resumed", StartAt.checkpoint(past), event -> Mono.empty());

        // Then
        Duration startBound = RESUME_PROBE_TIMEOUT.plusSeconds(2);
        assertThat(subscription.waitUntilStarted(startBound).block()).as("subscription started within %s", startBound).isTrue();
        CommandLog.Sent probe = commands.canResumeFromProbes().getFirst();
        assertThat(probe.reply()).as("reply to the probe when the subscription started").isNull();
        await().atMost(BOUND).untilAsserted(() -> assertThat(probe.reply()).as("late reply to the probe").isNotNull());
        long cursorId = probe.cursorId();
        assertThat(cursorId).as("cursor id of the probe").isNotZero();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(killedCursorIds()).as("cursors closed with killCursors").contains(cursorId));
    }

    @Test
    void no_new_probe_attempt_starts_after_the_start_has_stopped_waiting() {
        // Given
        // Equal bounds leave no room for jitter, so attempts are due at 0, 3 and 6 seconds
        Duration backoff = Duration.ofSeconds(3);
        subscriptionModel.shutdown();
        subscriptionModel = subscriptionModelWithBackoff(backoff, backoff);
        Checkpoint past = requireNonNull(subscriptionModel.globalCheckpoint().block(BOUND));
        FailPoint.failing(mongoClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", new Document("skip", 1), new Document("errorCode", EXCEEDED_TIME_LIMIT));

        // When
        Subscription subscription = subscriptionModel.subscribe("resumed", StartAt.checkpoint(past), event -> Mono.empty());

        // Then
        assertThat(subscription.waitUntilStarted(BOUND).block()).as("subscription started within %s", BOUND).isTrue();
        Duration pastTheRetryAfterTheDeadline = backoff.plusSeconds(1);
        await().pollDelay(pastTheRetryAfterTheDeadline).atMost(pastTheRetryAfterTheDeadline.plusSeconds(2)).until(() -> true);
        List<CommandLog.Sent> probes = commands.canResumeFromProbes();
        long firstStarted = probes.getFirst().startedNanos();
        assertThat(probes).as("probes sent").hasSizeGreaterThan(1)
                .allSatisfy(probe -> assertThat(Duration.ofNanos(probe.startedNanos() - firstStarted))
                        .as("time from the first probe to this one").isLessThan(RESUME_PROBE_TIMEOUT));
        await().during(backoff.plusSeconds(1)).atMost(backoff.plusSeconds(3))
                .untilAsserted(() -> assertThat(commands.canResumeFromProbes()).as("probes sent").hasSameSizeAs(probes));
    }

    private ReactorMongoSubscriptionModel subscriptionModelWithBackoff(Duration minBackoff, Duration maxBackoff) {
        return new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, databaseName), "events", TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(minBackoff, maxBackoff));
    }

    private List<Long> killedCursorIds() {
        return commands.named("killCursors").stream()
                .flatMap(command -> command.command().getArray("cursors").stream())
                .map(cursorId -> cursorId.asNumber().longValue())
                .toList();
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
}
