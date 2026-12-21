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

package org.occurrent.subscription.blocking.competingconsumers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CatchupTimeCheckpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.CheckpointWriteVersionSource;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.TimeBasedCheckpoint;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoLeaseCompetingConsumerStrategy;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoSubscriptionModel;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.time.ZoneOffset.UTC;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.functional.CheckedFunction.unchecked;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.time.TimeConversion.toLocalDateTime;

/**
 * #1253 over a real MongoDB. A resume at a position through the catch-up model of the stack the Spring Boot starter
 * builds below the competing consumer, a catch-up model over a durable model over the MongoDB model with one checkpoint
 * storage shared by the two, stores the position before the MongoDB model resumes there. The position is stored before
 * any event arrives after the resume, and a restart that follows resumes from it. A competing consumer model over that
 * stack, as the starter builds it, is not found for a resume at a position (#1251), and still pauses and resumes a
 * subscription through its own resume with the lease kept right.
 */
@Testcontainers
@DisplayName("CatchupOverDurableOverMongoResumeAtPositionStores")
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupOverDurableOverMongoResumeAtPositionStoresTest {

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private SpringMongoEventStore eventStore;
    private MongoTemplate mongoTemplate;
    private String streamId;
    private String subscriptionId;
    private SpringMongoCheckpointStorage checkpointStorage;
    private SpringMongoSubscriptionModel mongoModel;
    private CatchupSubscriptionModel catchup;
    private CompetingConsumerSubscriptionModel competing;
    private final List<CloudEvent> delivered = new CopyOnWriteArrayList<>();

    @BeforeEach
    void create_the_stack() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        mongoTemplate = new MongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        MongoTransactionManager mongoTransactionManager = new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase())));
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder().eventStoreCollectionName(connectionString.getCollection()).transactionConfig(mongoTransactionManager).timeRepresentation(TimeRepresentation.RFC_3339_STRING).build();
        eventStore = new SpringMongoEventStore(mongoTemplate, eventStoreConfig);
        streamId = UUID.randomUUID().toString();
        subscriptionId = UUID.randomUUID().toString();
        checkpointStorage = new SpringMongoCheckpointStorage(mongoTemplate, "checkpoints-" + UUID.randomUUID());
        mongoModel = springModel();
        catchup = catchupOver(mongoModel);
    }

    @AfterEach
    void shutdown() {
        try {
            if (competing != null) {
                competing.shutdown();
            } else {
                catchup.shutdown();
            }
        } finally {
            mongoClient.close();
        }
    }

    @Test
    @Timeout(60)
    void a_resume_at_a_position_stores_it_before_any_event_arrives_and_delivery_continues_from_it() {
        // Given a running subscription that has delivered e1, paused, with two events written while it was paused
        catchup.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted();
        eventStore.write(streamId, serialize(new NameDefined("e1", LocalDateTime.of(2026, 1, 1, 0, 0), "name", "seed")));
        await("e1 is delivered").atMost(5, SECONDS).untilAsserted(() -> assertThat(ids()).containsExactly("e1"));
        Checkpoint storedBeforeTheResume = awaitE1sCheckpointStored();
        catchup.pauseSubscription(subscriptionId);
        eventStore.write(streamId, serialize(new NameWasChanged("while-paused-1", LocalDateTime.of(2026, 1, 1, 0, 0, 1), "name", "one")));
        eventStore.write(streamId, serialize(new NameWasChanged("while-paused-2", LocalDateTime.of(2026, 1, 1, 0, 0, 2), "name", "two")));
        Checkpoint position = requireNonNull(mongoModel.globalCheckpoint());

        // When the subscription is resumed at a position past both, through the lookup on the catch-up model
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(position));

        // Then the position is stored before any new event, and a new event is delivered without the two written while paused
        assertAll(
                () -> assertThat(checkpointStorage.read(subscriptionId)).as("stored at the resume").isEqualTo(position),
                () -> assertThat(position).as("a position other than the one stored before").isNotEqualTo(storedBeforeTheResume)
        );
        eventStore.write(streamId, serialize(new NameWasChanged("e4", LocalDateTime.of(2026, 1, 1, 0, 0, 3), "name", "after")));
        await("e4 is delivered").atMost(5, SECONDS).untilAsserted(() -> assertThat(ids()).contains("e4"));
        assertThat(ids()).as("delivered").containsExactly("e1", "e4");
    }

    @Test
    @Timeout(60)
    void a_restart_after_a_resume_at_a_position_continues_from_that_position() {
        // Given a subscription resumed at a position past two events written while it was paused
        catchup.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted();
        eventStore.write(streamId, serialize(new NameDefined("e1", LocalDateTime.of(2026, 1, 1, 0, 0), "name", "seed")));
        await("e1 is delivered").atMost(5, SECONDS).untilAsserted(() -> assertThat(ids()).containsExactly("e1"));
        awaitE1sCheckpointStored();
        catchup.pauseSubscription(subscriptionId);
        eventStore.write(streamId, serialize(new NameWasChanged("while-paused-1", LocalDateTime.of(2026, 1, 1, 0, 0, 1), "name", "one")));
        eventStore.write(streamId, serialize(new NameWasChanged("while-paused-2", LocalDateTime.of(2026, 1, 1, 0, 0, 2), "name", "two")));
        Checkpoint position = requireNonNull(mongoModel.globalCheckpoint());
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(position));

        // When the application restarts before another event, and an event is written while it is down
        catchup.shutdown();
        eventStore.write(streamId, serialize(new NameWasChanged("while-down", LocalDateTime.of(2026, 1, 1, 0, 0, 3), "name", "down")));
        List<CloudEvent> deliveredAfterTheRestart = new CopyOnWriteArrayList<>();
        catchup = catchupOver(springModel());
        catchup.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), deliveredAfterTheRestart::add).waitUntilStarted();

        // Then it resumes from the position, so the event written while it was down is delivered and the two written while paused are not
        await("the event written while down is delivered").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(deliveredAfterTheRestart).extracting(CloudEvent::getId).contains("while-down"));
        assertThat(deliveredAfterTheRestart).extracting(CloudEvent::getId).as("delivered after the restart").containsExactly("while-down");
    }

    @Test
    @Timeout(60)
    void a_restart_with_the_default_start_starts_after_a_resume_at_a_global_position_over_a_stored_catch_up_position() {
        // Given a paused subscription with a catch-up position stored for it, which has a live start
        Checkpoint storedBefore = pausedWithACatchupPositionStored();

        // When it is resumed at a global position above the beginning, which the MongoDB model beneath can't continue from
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(5)));

        // Then what is stored is still a position a restart starts from, and a restart with the default start starts
        assertThat(checkpointStorage.read(subscriptionId)).as("stored position").isEqualTo(storedBefore);
        assertARestartWithTheDefaultStartStarts();
    }

    @Test
    @Timeout(60)
    void a_restart_with_the_default_start_starts_after_a_resume_at_a_time_over_a_stored_catch_up_position() {
        // Given a paused subscription with a catch-up position stored for it, which has a live start
        pausedWithACatchupPositionStored();
        Checkpoint resumedAt = TimeBasedCheckpoint.from(OffsetDateTime.of(2026, 1, 1, 0, 0, 1, 0, UTC));

        // When it is resumed at a time after the beginning of time
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(resumedAt));

        // Then what is stored is that time with the live start, which a restart starts from, and a restart with the default start starts
        Checkpoint stored = requireNonNull(checkpointStorage.read(subscriptionId));
        assertThat(CatchupCheckpoints.isMarkedTime(stored)).as("stored position is a marked time").isTrue();
        CatchupCheckpoints.Time storedTime = (CatchupCheckpoints.Time) CatchupCheckpoints.parse(stored);
        assertAll(
                () -> assertThat(storedTime.time()).as("stored time").isEqualTo(((CatchupCheckpoints.Time) CatchupCheckpoints.parse(resumedAt)).time()),
                () -> assertThat(storedTime.liveFrom()).as("live start stored with the time").isNotNull()
        );
        assertARestartWithTheDefaultStartStarts();
    }

    @Test
    @Timeout(60)
    void a_resume_at_a_global_position_above_the_beginning_stores_nothing_over_a_stored_resume_token() {
        // Given a paused subscription with a resume token stored for it, as another instance stores after it delivers an event
        Checkpoint token = pausedWithAResumeTokenStored();

        // When it is resumed at a global position above the beginning
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(5)));

        // Then the resume token is still what is stored
        assertThat(checkpointStorage.read(subscriptionId)).as("over a resume token the catch-up replaces nothing, and the MongoDB model doesn't restart at a global position").isEqualTo(token);
    }

    @Test
    @Timeout(60)
    void a_resume_at_global_position_0_stores_nothing_over_a_stored_resume_token() {
        // Given a paused subscription with a resume token stored for it, as another instance stores after it delivers an event
        Checkpoint token = pausedWithAResumeTokenStored();

        // When it is resumed at global position 0, the beginning
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)));

        // Then the resume token is still what is stored
        assertThat(checkpointStorage.read(subscriptionId)).as("over a resume token the catch-up replaces nothing, and a position at the beginning is not stored in its place").isEqualTo(token);
    }

    @Test
    @Timeout(60)
    void a_resume_at_a_time_after_the_beginning_stores_nothing_over_a_stored_resume_token() {
        // Given a paused subscription with a resume token stored for it, as another instance stores after it delivers an event
        Checkpoint token = pausedWithAResumeTokenStored();

        // When it is resumed at a time after the beginning of time
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(TimeBasedCheckpoint.from(OffsetDateTime.of(2026, 1, 1, 0, 0, 1, 0, UTC))));

        // Then the resume token is still what is stored
        assertThat(checkpointStorage.read(subscriptionId)).as("over a resume token the catch-up replaces nothing, and the MongoDB model doesn't restart at a time").isEqualTo(token);
    }

    @Test
    @Timeout(60)
    void a_resume_at_a_catch_up_time_checkpoint_stores_nothing_over_a_stored_resume_token() {
        // Given a paused subscription with a resume token stored for it, as another instance stores after it delivers an event
        Checkpoint token = pausedWithAResumeTokenStored();
        Checkpoint catchupTime = CatchupTimeCheckpoint.of("2026-01-01T00:00:01Z", new StringBasedCheckpoint("a live start"), TimeBasedCheckpoint.beginningOfTime().asString());

        // When it is resumed at a catch-up time checkpoint
        RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(catchupTime));

        // Then the resume token is still what is stored
        assertThat(checkpointStorage.read(subscriptionId)).as("over a resume token the catch-up replaces nothing, and the MongoDB model doesn't restart at a catch-up position").isEqualTo(token);
    }

    @Test
    @Timeout(60)
    void a_resume_at_a_resume_token_that_another_lease_holder_has_written_over_is_refused_and_leaves_the_newer_checkpoint_stored_and_the_subscription_paused() {
        // Given a subscription that has delivered e1 with write version 1 and is paused, and a newer checkpoint stored by another instance with a newer lease
        catchup.shutdown();
        mongoModel = springModel();
        catchup = catchupOver(mongoModel, id -> OptionalLong.of(1));
        catchup.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted();
        eventStore.write(streamId, serialize(new NameDefined("e1", LocalDateTime.of(2026, 1, 1, 0, 0), "name", "seed")));
        await("e1 is delivered").atMost(5, SECONDS).untilAsserted(() -> assertThat(ids()).containsExactly("e1"));
        Checkpoint storedByThisInstance = awaitE1sCheckpointStored();
        catchup.pauseSubscription(subscriptionId);
        eventStore.write(streamId, serialize(new NameWasChanged("while-paused", LocalDateTime.of(2026, 1, 1, 0, 0, 1), "name", "one")));
        Checkpoint newer = requireNonNull(mongoModel.globalCheckpoint());
        checkpointStorage.save(subscriptionId, newer, CheckpointWriteCondition.notOlderThan(5));

        // When it is resumed at the resume token this instance stored
        Throwable thrown = catchThrowable(() -> RepositionableSubscriptions.findIn(catchup).orElseThrow().resumeSubscription(subscriptionId, StartAt.checkpoint(storedByThisInstance)));

        // Then the write is refused, the newer checkpoint is still stored, and the subscription is still paused
        assertAll(
                () -> assertThat(thrown).as("thrown by the resume").isExactlyInstanceOf(CheckpointWriteConditionNotFulfilledException.class),
                () -> assertThat(newer).as("a token other than the one this instance stored").isNotEqualTo(storedByThisInstance),
                () -> assertThat(checkpointStorage.read(subscriptionId)).as("stored after the refused resume").isEqualTo(newer),
                () -> assertThat(catchup.isPaused(subscriptionId)).as("paused after the refused resume").isTrue()
        );
    }

    @Test
    @Timeout(60)
    void a_competing_consumer_model_over_the_stack_finds_no_model_to_resume_a_subscription_at_a_position() {
        // Given a competing consumer model over the catch-up model, with a subscription paused through it
        competing = competingOver(catchup);
        competing.subscribe("node", subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted();
        competing.pauseSubscription(subscriptionId);

        // When the model that resumes at a position is looked up on the competing consumer model
        Optional<RepositionableSubscriptions> found = RepositionableSubscriptions.findIn(competing);

        // Then nothing is found, while the catch-up model beneath it can resume at a position
        assertAll(
                () -> assertThat(found).as("the repositionable model found").isEmpty(),
                () -> assertThat(RepositionableSubscriptions.findIn(catchup)).as("the repositionable model found on the catch-up model").isPresent()
        );
    }

    @Test
    @Timeout(60)
    void a_subscription_paused_through_the_competing_consumer_model_resumes_through_it_with_its_lease_and_continues_from_the_stored_checkpoint() {
        // Given a subscription that has delivered e1 through the competing consumer model, paused through it, with an event written while it was paused
        competing = competingOver(catchup);
        competing.subscribe("node", subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted();
        eventStore.write(streamId, serialize(new NameDefined("e1", LocalDateTime.of(2026, 1, 1, 0, 0), "name", "seed")));
        await("e1 is delivered").atMost(5, SECONDS).untilAsserted(() -> assertThat(ids()).containsExactly("e1"));
        awaitE1sCheckpointStored();
        competing.pauseSubscription(subscriptionId);
        eventStore.write(streamId, serialize(new NameWasChanged("while-paused", LocalDateTime.of(2026, 1, 1, 0, 0, 1), "name", "one")));
        boolean pausedBeforeTheResume = competing.isPaused(subscriptionId);

        // When it is resumed through the competing consumer model
        competing.resumeSubscription(subscriptionId);

        // Then the competing consumer model runs it again and it delivers the event written while it was paused, and one written after the resume
        eventStore.write(streamId, serialize(new NameWasChanged("after", LocalDateTime.of(2026, 1, 1, 0, 0, 2), "name", "two")));
        await("the events written while paused and after the resume are delivered").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(ids()).containsExactly("e1", "while-paused", "after"));
        assertAll(
                () -> assertThat(pausedBeforeTheResume).as("paused through the competing consumer model before the resume").isTrue(),
                () -> assertThat(competing.isRunning(subscriptionId)).as("running in the competing consumer model after the resume").isTrue(),
                () -> assertThat(competing.isPaused(subscriptionId)).as("paused in the competing consumer model after the resume").isFalse()
        );
    }

    // A paused subscription with a catch-up position stored for it that has a live start, as one a replay stores for a
    // subscription it takes over from the live model. The three events are written before the live start, so a resume
    // that stores nothing has nothing to deliver that could overwrite the position.
    private Checkpoint pausedWithACatchupPositionStored() {
        eventStore.write(streamId, serialize(new NameDefined("e1", LocalDateTime.of(2026, 1, 1, 0, 0), "name", "seed")));
        eventStore.write(streamId, serialize(new NameWasChanged("e2", LocalDateTime.of(2026, 1, 1, 0, 0, 1), "name", "one")));
        eventStore.write(streamId, serialize(new NameWasChanged("e3", LocalDateTime.of(2026, 1, 1, 0, 0, 2), "name", "two")));
        catchup.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted();
        catchup.pauseSubscription(subscriptionId);
        Checkpoint liveStart = requireNonNull(mongoModel.globalCheckpoint());
        Checkpoint stored = new StringBasedCheckpoint(CatchupCheckpoints.format(1, 0, 3, liveStart));
        checkpointStorage.save(subscriptionId, stored, CheckpointWriteCondition.any());
        return stored;
    }

    // A running subscription that has delivered an event, whose resume token is stored for it, and then paused
    private Checkpoint pausedWithAResumeTokenStored() {
        catchup.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted();
        eventStore.write(streamId, serialize(new NameDefined("e1", LocalDateTime.of(2026, 1, 1, 0, 0), "name", "seed")));
        await("e1 is delivered").atMost(5, SECONDS).untilAsserted(() -> assertThat(ids()).containsExactly("e1"));
        Checkpoint token = awaitE1sCheckpointStored();
        catchup.pauseSubscription(subscriptionId);
        return token;
    }

    // Waits for the value e1's delivery stores, never for a checkpoint to exist, as the live start is stored before e1 arrives
    private Checkpoint awaitE1sCheckpointStored() {
        CloudEvent e1 = delivered.stream().filter(e -> e.getId().equals("e1")).findFirst().orElseThrow();
        Checkpoint e1sCheckpoint = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(e1);
        await("e1's checkpoint is stored").atMost(5, SECONDS).until(() -> e1sCheckpoint.equals(checkpointStorage.read(subscriptionId)));
        return e1sCheckpoint;
    }

    // A new stack over the same storage, as a restart makes, which starts the subscription
    private void assertARestartWithTheDefaultStartStarts() {
        catchup.shutdown();
        catchup = catchupOver(springModel());
        boolean started = catchup.subscribe(subscriptionId, null, StartAt.subscriptionModelDefault(), delivered::add).waitUntilStarted(Duration.ofSeconds(10));
        assertThat(started).as("the restart started").isTrue();
    }

    private List<String> ids() {
        return delivered.stream().map(CloudEvent::getId).toList();
    }

    // The catch-up model over the durable model over the MongoDB model, the three sharing one checkpoint storage, as the Spring Boot starter builds them
    private CatchupSubscriptionModel catchupOver(SpringMongoSubscriptionModel mongo) {
        return catchupOver(mongo, new DurableSubscriptionModel(mongo, checkpointStorage));
    }

    private CatchupSubscriptionModel catchupOver(SpringMongoSubscriptionModel mongo, CheckpointWriteVersionSource writeVersionSource) {
        return catchupOver(mongo, new DurableSubscriptionModel(mongo, checkpointStorage, writeVersionSource));
    }

    private CatchupSubscriptionModel catchupOver(SpringMongoSubscriptionModel mongo, DurableSubscriptionModel durable) {
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(useCheckpointStorage(checkpointStorage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1000));
        return new CatchupSubscriptionModel(durable, eventStore, config);
    }

    // As the starter builds it, a competing consumer model on top of the stack, with a lease strategy of its own over the same database
    private CompetingConsumerSubscriptionModel competingOver(CatchupSubscriptionModel catchupModel) {
        SpringMongoLeaseCompetingConsumerStrategy strategy = new SpringMongoLeaseCompetingConsumerStrategy.Builder(mongoTemplate).collectionName("competing-consumer-locks-" + UUID.randomUUID()).build();
        return new CompetingConsumerSubscriptionModel(catchupModel, strategy);
    }

    private SpringMongoSubscriptionModel springModel() {
        return new SpringMongoSubscriptionModel(mongoTemplate, requireNonNull(new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events").getCollection()), TimeRepresentation.RFC_3339_STRING);
    }

    private static List<CloudEvent> serialize(DomainEvent e) {
        return List.of(CloudEventBuilder.v1()
                .withId(e.eventId())
                .withSource(URI.create("http://name"))
                .withType(e.getClass().getName())
                .withTime(toLocalDateTime(e.timestamp()).atOffset(UTC))
                .withSubject(e.name())
                .withDataContentType("application/json")
                .withData(unchecked(OBJECT_MAPPER::writeValueAsBytes).apply(e))
                .build());
    }

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
}
