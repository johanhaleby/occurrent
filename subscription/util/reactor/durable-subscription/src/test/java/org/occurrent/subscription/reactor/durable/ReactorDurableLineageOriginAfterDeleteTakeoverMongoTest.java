/*
 *
 *  Copyright 2026 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.subscription.reactor.durable;

import ch.qos.logback.classic.Level;
import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.internal.NewerCheckpointRefusal;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModelConfig;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.filter.Filter.type;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A cancel deletes the checkpoint of a subscription id, and a subscribe of the id that takes the delete over writes the
 * checkpoint the delete read back. When the delete applied before that write reaches the store, the write is over
 * nothing, and must still give the stored checkpoint the {@code lineageOrigin} it had. Without it another node, whose
 * start position is earlier than where the lineage began, resolves its first checkpoint against a resume token that
 * says nothing about where it began, keeps it, and skips the events between its start and the lineage.
 * <p>
 * The node H cancels and subscribes again while the delete is under way, and the node B is registered while stopped, at
 * a position before H's lineage began, and started once H's write is stored. The write back goes at the version after
 * the one the delete read and the start position of the new subscription at the version after that, so holding the
 * saves of one of the two versions decides which of them stores the checkpoint over nothing.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReactorDurableLineageOriginAfterDeleteTakeoverMongoTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String DATABASE = "reactorlineageoriginafterdeletetakeover";
    private static final String SUBSCRIPTION_ID = "sub";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static MongoClient mongoClient;
    private static String databaseName;

    private ReactiveMongoTemplate reactiveMongoTemplate;
    private String eventCollectionName;
    private String checkpointCollectionName;
    private ReactorMongoEventStore eventStore;
    private HoldingStorage holdingStorage;
    private ReactorDurableSubscriptionModel nodeH;
    private ReactorDurableSubscriptionModel nodeB;
    private final List<CloudEvent> deliveredToB = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(DATABASE));
        mongoClient = MongoClients.create(connectionString);
        databaseName = requireNonNull(connectionString.getDatabase());
    }

    @AfterAll
    static void disconnect() {
        mongoClient.close();
    }

    @BeforeEach
    void create_the_nodes() {
        eventCollectionName = "events-" + UUID.randomUUID();
        checkpointCollectionName = "checkpoints-" + UUID.randomUUID();
        reactiveMongoTemplate = new ReactiveMongoTemplate(mongoClient, databaseName);
        eventStore = eventStore();
        holdingStorage = new HoldingStorage(new ReactorCheckpointStorage(reactiveMongoTemplate, checkpointCollectionName));
        nodeH = new ReactorDurableSubscriptionModel(new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING), holdingStorage);
        nodeB = new ReactorDurableSubscriptionModel(new FeedOnly(new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING)),
                new ReactorCheckpointStorage(reactiveMongoTemplate, checkpointCollectionName));
    }

    @AfterEach
    void release_what_is_held_and_shut_down() {
        holdingStorage.release();
        nodeH.shutdown();
        nodeB.shutdown();
    }

    @Test
    void a_checkpoint_written_back_over_nothing_by_a_subscribe_that_took_a_cancels_delete_over_keeps_the_lineage_origin_so_a_node_that_started_earlier_does_not_skip_events() {
        // Given
        Lineage lineage = aLineageWhoseNodeCancelsAndSubscribesAgainWhileTheDeleteIsUnderWay();

        // When
        holdingStorage.holdSavesAt(lineage.versionTheDeleteRead + 2);
        nodeH.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(new CopyOnWriteArrayList<>()));
        Document stored = awaitStoredDocument(lineage.resumeToken);
        assertThat(((Number) stored.get("version")).longValue()).as("the version stored with the write back in %s", stored).isEqualTo(lineage.versionTheDeleteRead + 1);
        List<String> seenByB = nodeBStartsAndSeesTheEventsAfterItsStart();

        // Then
        assertSoftly(softly -> {
            softly.assertThat(stored.get(MongoCommons.LINEAGE_ORIGIN)).as("the lineage origin stored with the write back in %s", stored).isEqualTo(lineage.origin);
            softly.assertThat(seenByB).as("the events node B received, whose start is earlier than the lineage").contains("e1", "e2", "e3");
        });
    }

    @Test
    void a_start_position_written_over_nothing_by_a_subscribe_that_took_a_cancels_delete_over_keeps_the_lineage_origin_so_a_node_that_started_earlier_does_not_skip_events() {
        // Given
        Lineage lineage = aLineageWhoseNodeCancelsAndSubscribesAgainWhileTheDeleteIsUnderWay();

        // When
        holdingStorage.holdSavesAt(lineage.versionTheDeleteRead + 1);
        nodeH.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(new CopyOnWriteArrayList<>()));
        Document stored = awaitStoredDocument(lineage.resumeToken);
        assertThat(((Number) stored.get("version")).longValue()).as("the version stored with the start position in %s", stored).isEqualTo(lineage.versionTheDeleteRead + 2);
        List<String> seenByB = nodeBStartsAndSeesTheEventsAfterItsStart();

        // Then
        assertSoftly(softly -> {
            softly.assertThat(stored.get(MongoCommons.LINEAGE_ORIGIN)).as("the lineage origin stored with the start position in %s", stored).isEqualTo(lineage.origin);
            softly.assertThat(seenByB).as("the events node B received, whose start is earlier than the lineage").contains("e1", "e2", "e3");
        });
    }

    @Nested
    class When_another_writer_stores_a_newer_checkpoint_after_a_subscribe_took_a_cancels_delete_over {

        // Far longer than the backoffs of the Mongo model, see mongoModelWithShortBackoffs
        private static final Duration MANY_BACKOFFS = Duration.ofSeconds(2);
        private static final Duration QUIET_POSITION_IS_REPORTED_WITHIN = Duration.ofSeconds(30);
        private static final SubscriptionFilter MATCHING_ONLY = AgnosticSubscriptionFilter.filter(type("Matching"));

        private @Nullable ReactorDurableSubscriptionModel node;

        @AfterEach
        void release_what_is_held_and_shut_the_node_down() {
            holdingStorage.release();
            if (node != null) {
                node.shutdown();
            }
        }

        @Test
        void the_action_is_not_called_again_for_the_event_whose_checkpoint_save_was_refused() {
            // Given
            AtomicInteger callsForE2 = new AtomicInteger();
            CountDownLatch called = new CountDownLatch(1);
            Sinks.Empty<Void> released = Sinks.empty();
            ReactorDurableSubscriptionModel model = node = eventSavingNode();
            takeOverADeleteOfTheId(model, null, event -> !event.getId().equals("e2") ? Mono.empty() : Mono.defer(() -> {
                callsForE2.incrementAndGet();
                called.countDown();
                return released.asMono();
            }));
            eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> called.getCount() == 0);
            int refusedByTheTakeover = holdingStorage.refusedSaves();
            storeANewerVersionThanTheSubscribeWrote();

            // When
            released.tryEmitEmpty();
            await().atMost(TIMEOUT).until(() -> holdingStorage.refusedSaves() > refusedByTheTakeover);
            await().pollDelay(MANY_BACKOFFS).atMost(MANY_BACKOFFS.plusSeconds(1)).until(() -> true);

            // Then
            assertThat(callsForE2).as("calls of the action for the event whose checkpoint save was refused").hasValue(1);
        }

        @Test
        void the_subscription_stops_running_once_its_checkpoint_save_was_refused() {
            // Given
            ReactorDurableSubscriptionModel model = node = eventSavingNode();
            takeOverADeleteOfTheId(model, null, recording(new CopyOnWriteArrayList<>()));
            storeANewerVersionThanTheSubscribeWrote();

            // When
            eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> holdingStorage.refusedSaves() > 0);

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(model.isRunning(SUBSCRIPTION_ID)).as("whether the subscription whose checkpoint save was refused runs").isFalse());
        }

        @Test
        void an_active_subscription_whose_checkpoint_save_is_refused_receives_no_more_events_and_the_end_of_its_delivery_is_logged() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel model = node = eventSavingNode();
                takeOverADeleteOfTheId(model, null, recording(delivered));
                storeANewerVersionThanTheSubscribeWrote();
                Object newerVersion = storedDocument().get(MongoCommons.WRITE_VERSION);

                // When
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
                await().atMost(TIMEOUT).until(() -> holdingStorage.refusedSaves() > 0 && !model.isRunning(SUBSCRIPTION_ID));
                eventStore.write("stream-e3", Flux.just(event("e3"))).block(TIMEOUT);
                await().pollDelay(MANY_BACKOFFS).atMost(MANY_BACKOFFS.plusSeconds(1)).until(() -> true);

                // Then
                String ended = "Delivery of subscription " + SUBSCRIPTION_ID + " ends, since its checkpoint save was refused";
                assertSoftly(softly -> {
                    softly.assertThat(delivered).as("the events the action received").extracting(CloudEvent::getId).containsExactly("e2");
                    softly.assertThat(logged.at(Level.ERROR)).as("the errors the model logged").containsExactly(ended);
                    softly.assertThat(logged.thrownWith(ended)).as("the refusal logged with the end of the delivery")
                            .satisfiesExactly(refusal -> assertThat(refusal).hasMessageContaining(SUBSCRIPTION_ID).hasMessageContaining("stored version was " + newerVersion));
                });
            }
        }

        @Test
        void a_subscribe_of_the_id_once_the_refused_subscription_ended_is_accepted_and_its_checkpoint_advances() {
            // Given
            ReactorDurableSubscriptionModel model = node = eventSavingNode();
            takeOverADeleteOfTheId(model, null, recording(new CopyOnWriteArrayList<>()));
            storeANewerVersionThanTheSubscribeWrote();
            eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> holdingStorage.refusedSaves() > 0 && !model.isRunning(SUBSCRIPTION_ID));
            holdingStorage.release();
            List<CloudEvent> deliveredAgain = new CopyOnWriteArrayList<>();

            // When
            Throwable thrown = catchThrowable(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredAgain)).waitUntilStarted().block(TIMEOUT));

            // Then
            assertThat(thrown).as("what the subscribe of the id threw").isNull();
            eventStore.write("stream-e3", Flux.just(event("e3"))).block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> deliveredAgain.stream().anyMatch(event -> event.getId().equals("e3")));
            Checkpoint positionOfE3 = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(deliveredAgain.stream().filter(event -> event.getId().equals("e3")).findFirst().orElseThrow());
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(storedDocument())).as("the checkpoint stored once e3 was delivered").isEqualTo(positionOfE3));
        }

        @Test
        void a_refused_quiet_position_save_ends_the_subscription_with_no_event_delivered_and_no_save_made_again() {
            // Given
            List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
            ReactorDurableSubscriptionModel model = node = quietPositionSavingNode();
            takeOverADeleteOfTheId(model, MATCHING_ONLY, recording(delivered));
            int refusedByTheTakeover = holdingStorage.refusedSaves();
            storeANewerVersionThanTheSubscribeWrote();

            // When
            eventStore.write("stream-other", Flux.just(eventOfType("other", "Other"))).block(TIMEOUT);
            await().atMost(QUIET_POSITION_IS_REPORTED_WITHIN).until(() -> holdingStorage.refusedSaves() > refusedByTheTakeover);

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(model.isRunning(SUBSCRIPTION_ID)).as("whether the subscription whose quiet position save was refused runs").isFalse());
            await().pollDelay(MANY_BACKOFFS).atMost(MANY_BACKOFFS.plusSeconds(1)).until(() -> true);
            assertAll(
                    () -> assertThat(holdingStorage.refusedSaves() - refusedByTheTakeover).as("refused saves of the subscription").isEqualTo(1),
                    () -> assertThat(holdingStorage.savesSinceTheLastRefusal()).as("saves made after the refusal").isZero(),
                    () -> assertThat(delivered).as("events delivered to the action").isEmpty());
        }

        @Test
        void an_action_that_throws_a_checkpoint_write_refusal_itself_is_called_again_until_it_succeeds() {
            // Given
            AtomicInteger callsForE2 = new AtomicInteger();
            List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
            ReactorDurableSubscriptionModel model = node = eventSavingNode();
            takeOverADeleteOfTheId(model, null, event -> !event.getId().equals("e2") ? Mono.empty() : Mono.defer(() -> callsForE2.incrementAndGet() < 3
                    ? Mono.error(new CheckpointWriteConditionNotFulfilledException(SUBSCRIPTION_ID, OptionalLong.of(Long.MAX_VALUE), holdingStorage.lastNotOlderThan()))
                    : Mono.fromRunnable(() -> delivered.add(event))));

            // When
            eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);

            // Then
            await().atMost(TIMEOUT).until(() -> !delivered.isEmpty());
            Checkpoint positionOfE2 = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(delivered.getFirst());
            await().atMost(TIMEOUT).untilAsserted(() -> assertAll(
                    () -> assertThat(callsForE2).as("calls of the action for e2").hasValue(3),
                    () -> assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(storedDocument())).as("the checkpoint stored once e2 was delivered").isEqualTo(positionOfE2)));
        }

        @Test
        void a_subscription_paused_while_its_refused_checkpoint_save_is_in_flight_does_not_run_again_without_calling_its_action() {
            // Given
            List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
            ReactorDurableSubscriptionModel model = node = eventSavingNode();
            takeOverADeleteOfTheId(model, null, recording(delivered));
            int refusedByTheTakeover = holdingStorage.refusedSaves();
            holdingStorage.holdTheNextConditionalSave();
            eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> holdingStorage.conditionalSaveHeld());
            storeANewerVersionThanTheSubscribeWrote();
            model.pauseSubscription(SUBSCRIPTION_ID);
            holdingStorage.releaseTheHeldSave();
            await().atMost(TIMEOUT).until(() -> holdingStorage.refusedSaves() > refusedByTheTakeover);
            await().pollDelay(MANY_BACKOFFS).atMost(MANY_BACKOFFS.plusSeconds(1)).until(() -> true);

            // When
            Throwable thrownByResume = catchThrowable(() -> model.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted().block(TIMEOUT));
            boolean runningAfterResume = model.isRunning(SUBSCRIPTION_ID);
            eventStore.write("stream-e3", Flux.just(event("e3"))).block(TIMEOUT);
            await().pollDelay(MANY_BACKOFFS).atMost(MANY_BACKOFFS.plusSeconds(1)).until(() -> true);

            // Then
            assertAll(
                    () -> assertThat(runningAfterResume).as("whether the refused subscription runs after a resume that threw %s", thrownByResume).isFalse(),
                    () -> assertThat(delivered).extracting(CloudEvent::getId).as("events delivered to the action of the refused subscription").containsExactly("e2"));
            holdingStorage.release();
            List<CloudEvent> deliveredAgain = new CopyOnWriteArrayList<>();
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredAgain)).waitUntilStarted().block(TIMEOUT);
            eventStore.write("stream-e4", Flux.just(event("e4"))).block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> deliveredAgain.stream().anyMatch(event -> event.getId().equals("e4")));
        }

        @Test
        void a_replacement_subscribed_while_the_refused_checkpoint_save_of_a_paused_subscription_is_in_flight_keeps_receiving_events() {
            // Given
            ReactorDurableSubscriptionModel model = node = eventSavingNode();
            takeOverADeleteOfTheId(model, null, recording(new CopyOnWriteArrayList<>()));
            holdingStorage.holdTheNextConditionalSave();
            eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> holdingStorage.conditionalSaveHeld());
            model.pauseSubscription(SUBSCRIPTION_ID);
            model.cancelSubscription(SUBSCRIPTION_ID);
            List<CloudEvent> deliveredToReplacement = new CopyOnWriteArrayList<>();
            var replacement = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredToReplacement));

            // When
            holdingStorage.refuseTheHeldSave();
            await().atMost(TIMEOUT).until(holdingStorage::heldSaveRefused);
            replacement.waitUntilStarted().block(TIMEOUT);
            await().pollDelay(MANY_BACKOFFS).atMost(MANY_BACKOFFS.plusSeconds(1)).until(() -> true);
            eventStore.write("stream-e3", Flux.just(event("e3"))).block(TIMEOUT);

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(deliveredToReplacement).extracting(CloudEvent::getId).as("events delivered to the replacement").contains("e3"));
            assertThat(model.isRunning(SUBSCRIPTION_ID)).as("whether the replacement runs").isTrue();
        }

        // Cancels a subscription of the id with its delete held once it applied, then subscribes the id again with the
        // action, which takes the delete over, and waits for what that subscribe writes. That includes the delete's write back,
        // which the storage may have refused, so refusedSaves() can be above zero once this returns
        private void takeOverADeleteOfTheId(ReactorDurableSubscriptionModel model, @Nullable SubscriptionFilter filter, Function<CloudEvent, Mono<Void>> action) {
            model.subscribe(SUBSCRIPTION_ID, filter, StartAt.subscriptionModelDefault(), recording(new CopyOnWriteArrayList<>())).waitUntilStarted().block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> findStoredDocument() != null);
            holdingStorage.holdTheNextDeleteAfterItApplied();
            model.cancelSubscription(SUBSCRIPTION_ID);
            assertThat(holdingStorage.deleteApplied()).as("the delete of the cancelled subscription applied").isTrue();
            model.subscribe(SUBSCRIPTION_ID, filter, StartAt.subscriptionModelDefault(), action).waitUntilStarted().block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> findStoredDocument() != null && holdingStorage.noSaveInFlight());
        }

        // As another node that took the id over would, past every version the subscribe saves under
        private void storeANewerVersionThanTheSubscribeWrote() {
            long newer = ((Number) storedDocument().get(MongoCommons.WRITE_VERSION)).longValue() + 1_000;
            Mono.from(mongoClient.getDatabase(databaseName).getCollection(checkpointCollectionName)
                    .updateOne(new Document("_id", SUBSCRIPTION_ID), new Document("$set", new Document(MongoCommons.WRITE_VERSION, newer)))).block(TIMEOUT);
        }

        private ReactorDurableSubscriptionModel eventSavingNode() {
            return new ReactorDurableSubscriptionModel(mongoModelWithShortBackoffs(), holdingStorage, new ReactorDurableSubscriptionModelConfig(1).neverSaveQuietPosition());
        }

        private ReactorDurableSubscriptionModel quietPositionSavingNode() {
            return new ReactorDurableSubscriptionModel(mongoModelWithShortBackoffs(), holdingStorage, new ReactorDurableSubscriptionModelConfig(1).saveQuietPositionEvery(Duration.ofMillis(200)));
        }

        private ReactorMongoSubscriptionModel mongoModelWithShortBackoffs() {
            return new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING,
                    new ReactorMongoSubscriptionModelConfig().backoff(Duration.ofMillis(50), Duration.ofMillis(100)));
        }
    }

    @Nested
    class When_another_node_moves_the_stored_checkpoint_earlier_while_a_node_runs_the_id {

        // Far longer than the backoffs of the Mongo model, see mongoModelWithShortBackoffs
        private static final Duration MANY_BACKOFFS = Duration.ofSeconds(2);
        private static final Duration QUIET_POSITION_IS_REPORTED_WITHIN = Duration.ofSeconds(30);
        private static final SubscriptionFilter MATCHING_ONLY = AgnosticSubscriptionFilter.filter(type("Matching"));
        // The earlier node then saves nothing of its own, so the stored checkpoint stays as its resolution wrote it
        private static final SubscriptionFilter NOTHING_WRITTEN = AgnosticSubscriptionFilter.filter(type("NeverWritten"));
        private static final String WRITE_BACK_TRIED_AGAIN = "Could not write back the stored checkpoint of subscription " + SUBSCRIPTION_ID;
        private static final String STARTS_AGAIN ="Checkpoint save of subscription " + SUBSCRIPTION_ID + " was refused, since another node moved its checkpoint to an earlier position. "
                + "The subscription starts again from the checkpoint stored now, and the events after it are delivered again.";

        private final List<ReactorDurableSubscriptionModel> nodes = new CopyOnWriteArrayList<>();

        @AfterEach
        void shut_the_nodes_down() {
            nodes.forEach(ReactorDurableSubscriptionModel::shutdown);
        }

        @Test
        void the_running_node_whose_event_save_is_refused_starts_again_from_the_earlier_checkpoint_and_delivers_the_events_after_it_again() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

                // When
                eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);
                awaitTheRefusals(1);
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e1", "e1", "e2");
                awaitTheStoredCheckpointOf(delivered.getLast());
                assertTheSubscriptionStartedAgainAndRuns(logged, runningNode, 1);
            }
        }

        @Test
        void the_running_node_whose_quiet_position_save_is_refused_starts_again_from_the_earlier_checkpoint_and_saves_past_it() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(new ReactorDurableSubscriptionModelConfig(1).saveQuietPositionEvery(Duration.ofMillis(200)), MATCHING_ONLY,
                        recording(delivered));
                Checkpoint movedTo = theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

                // When
                eventStore.write("stream-other", Flux.just(eventOfType("other", "Other"))).block(TIMEOUT);
                await().atMost(QUIET_POSITION_IS_REPORTED_WITHIN).until(() -> holdingStorage.savesRefusedForTheirGeneration() >= 1);
                eventStore.write("stream-e1", Flux.just(eventOfType("e1", "Matching"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e1");
                // Quiet saves can move the checkpoint past e1 at any moment, so this asserts the move off the earlier checkpoint
                await().atMost(QUIET_POSITION_IS_REPORTED_WITHIN).untilAsserted(() -> assertThat(storedCheckpoint())
                        .as("the checkpoint stored once the subscription started again").isNotEqualTo(movedTo));
                assertTheSubscriptionStartedAgainAndRuns(logged, runningNode, 1);
            }
        }

        @Test
        void the_running_node_whose_event_save_is_refused_after_it_stored_a_resume_token_starts_again_from_the_earlier_checkpoint() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(delivered));
                eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedDocument().get("resumeToken")).as("the resume token stored after e1").isNotNull());
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

                // When
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e1", "e2", "e1", "e2");
                awaitTheStoredCheckpointOf(delivered.getLast());
                assertTheSubscriptionStartedAgainAndRuns(logged, runningNode, 1);
            }
        }

        @Test
        void a_node_driving_the_feed_itself_whose_event_save_is_refused_starts_again_from_the_earlier_checkpoint() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = running(new ReactorDurableSubscriptionModel(new FeedOnly(mongoModelWithShortBackoffs()), holdingStorage, eventSavingConfig()),
                        null, recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

                // When
                eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);
                awaitTheRefusals(1);
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e1", "e1", "e2");
                awaitTheStoredCheckpointOf(delivered.getLast());
                assertTheSubscriptionStartedAgainAndRuns(logged, runningNode, 1);
            }
        }

        @Test
        void a_subscription_cancelled_while_it_reads_the_checkpoint_to_start_again_from_does_not_start_again() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorMongoSubscriptionModel wrapped = mongoModelWithShortBackoffs();
                ReactorDurableSubscriptionModel runningNode = running(new ReactorDurableSubscriptionModel(wrapped, holdingStorage, eventSavingConfig()), null, recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);
                theReadToStartAgainFromIsHeldAfterTheRefusalOf("e1");

                // When
                runningNode.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
                boolean readCancelledBeforeItAnswered = holdingStorage.heldReadCancelled();
                holdingStorage.releaseTheHeldRead();
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
                letManyBackoffsPass();

                // Then
                assertSoftly(softly -> {
                    softly.assertThat(readCancelledBeforeItAnswered).as("whether the cancel cancelled the read before it answered").isTrue();
                    softly.assertThat(delivered).as("the events the action of the cancelled subscription received").extracting(CloudEvent::getId).containsExactly("e1");
                    softly.assertThat(runningNode.isRunning(SUBSCRIPTION_ID)).as("whether the running node runs the id").isFalse();
                    softly.assertThat(wrapped.isRunning(SUBSCRIPTION_ID)).as("whether the wrapped model of the running node runs the id").isFalse();
                    softly.assertThat(logged.at(Level.ERROR)).as("the errors the model logged").isEmpty();
                });
            }
        }

        @Test
        void a_shutdown_during_a_read_of_the_checkpoint_to_start_again_from_ends_the_read_without_cancelling_in_the_wrapped_model() {
            // Given
            ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
            List<String> cancelledInTheWrappedModel = new CopyOnWriteArrayList<>();
            CheckpointAwareSubscriptionModel wrapped = recordingCancellations(mongoModelWithShortBackoffs(), cancelledInTheWrappedModel);
            ReactorDurableSubscriptionModel runningNode = running(new ReactorDurableSubscriptionModel(wrapped, holdingStorage, eventSavingConfig()), null, recording(new CopyOnWriteArrayList<>()));
            theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);
            theReadToStartAgainFromIsHeldAfterTheRefusalOf("e1");
            Checkpoint storedBeforeTheShutdown = holdingStorage.read(SUBSCRIPTION_ID).block(TIMEOUT);

            // When
            runningNode.shutdown();

            // Then
            assertSoftly(softly -> {
                softly.assertThat(holdingStorage.heldReadCancelled()).as("whether the shutdown cancelled the read that never answers").isTrue();
                softly.assertThat(cancelledInTheWrappedModel).as("the subscriptions the shutdown cancelled in the wrapped model").isEmpty();
                softly.assertThat(holdingStorage.read(SUBSCRIPTION_ID).block(TIMEOUT)).as("the checkpoint stored after the shutdown").isNotNull().isEqualTo(storedBeforeTheShutdown);
            });
        }

        @Test
        void a_replacement_subscribed_while_the_refused_subscription_reads_the_checkpoint_to_start_again_from_keeps_receiving_events() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);
                theReadToStartAgainFromIsHeldAfterTheRefusalOf("e1");

                // When
                runningNode.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
                List<CloudEvent> deliveredToTheReplacement = new CopyOnWriteArrayList<>();
                runningNode.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredToTheReplacement)).waitUntilStarted().block(TIMEOUT);
                holdingStorage.releaseTheHeldRead();
                letManyBackoffsPass();
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);

                // Then
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(deliveredToTheReplacement).as("the events the replacement received").extracting(CloudEvent::getId).endsWith("e2"));
                letManyBackoffsPass();
                assertSoftly(softly -> {
                    // Where the replacement starts is up to its own subscribe, so the test only checks that it gets e2 once
                    softly.assertThat(deliveredToTheReplacement).as("the events the replacement received").extracting(CloudEvent::getId).endsWith("e2").doesNotHaveDuplicates();
                    softly.assertThat(delivered).as("the events the action of the cancelled subscription received").extracting(CloudEvent::getId).containsExactly("e1");
                    softly.assertThat(runningNode.isRunning(SUBSCRIPTION_ID)).as("whether the running node runs the id").isTrue();
                    softly.assertThat(logged.at(Level.ERROR)).as("the errors the model logged").isEmpty();
                });
            }
        }

        @Test
        void a_subscription_paused_while_it_reads_the_checkpoint_to_start_again_from_starts_again_paused_and_delivers_from_the_earlier_checkpoint_once_resumed() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);
                theReadToStartAgainFromIsHeldAfterTheRefusalOf("e1");

                // When
                Throwable thrownByThePause = catchThrowable(() -> runningNode.pauseSubscription(SUBSCRIPTION_ID));
                holdingStorage.releaseTheHeldRead();
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
                letManyBackoffsPass();
                List<String> deliveredWhilePaused = delivered.stream().map(CloudEvent::getId).toList();
                Throwable thrownByTheResume = catchThrowable(() -> runningNode.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted().block(TIMEOUT));

                // Then
                assertAll(
                        () -> assertThat(thrownByThePause).as("what the pause threw").isNull(),
                        () -> assertThat(deliveredWhilePaused).as("the events the action received while the subscription was paused").containsExactly("e1"),
                        () -> assertThat(thrownByTheResume).as("what the resume threw").isNull());
                awaitTheDeliveredEvents(delivered, "e1", "e1", "e2");
                awaitTheStoredCheckpointOf(delivered.getLast());
                assertTheSubscriptionStartedAgainAndRuns(logged, runningNode, 1);
            }
        }

        @Test
        void a_subscription_whose_checkpoint_another_node_moves_earlier_again_before_it_started_again_starts_again_from_the_later_move() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel firstToRegister = anEarlierNodeRegisteredWhileStopped();
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);
                theReadToStartAgainFromIsHeldAfterTheRefusalOf("e1");

                // When
                theEarlierNodeMovesTheStoredCheckpointEarlier(firstToRegister);
                holdingStorage.releaseTheHeldRead();
                awaitTheRefusals(2);
                eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e1", "e1", "e1", "e2");
                awaitTheStoredCheckpointOf(delivered.getLast());
                assertTheSubscriptionStartedAgainAndRuns(logged, runningNode, 2);
            }
        }

        @Test
        void the_running_node_keeps_saving_its_checkpoint_when_another_node_starts_the_id_from_a_later_position() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(delivered));
                Document pinned = storedDocument();
                ReactorDurableSubscriptionModel laterNode = aNodeRegisteredWhileStopped();
                laterNode.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted().block(TIMEOUT);
                assertThat(MongoCommons.extractGeneration(storedDocument())).as("the generation once the later node started").isEqualTo(MongoCommons.extractGeneration(pinned));

                // When
                eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);

                // Then
                await().atMost(TIMEOUT).until(() -> !delivered.isEmpty());
                Checkpoint positionOfE1 = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(delivered.getFirst());
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(storedDocument()))
                        .as("the checkpoint stored once e1 was delivered").isEqualTo(positionOfE1));
                assertSoftly(softly -> {
                    softly.assertThat(holdingStorage.savesRefusedForTheirGeneration()).as("saves of the running node refused for their generation").isZero();
                    softly.assertThat(runningNode.isRunning(SUBSCRIPTION_ID)).as("whether the running node runs the id").isTrue();
                    softly.assertThat(logged.at(Level.ERROR)).as("the errors the model logged").isEmpty();
                });
            }
        }

        @Test
        void a_node_driving_the_feed_itself_started_at_an_explicit_position_whose_first_save_comes_after_another_node_moved_the_checkpoint_earlier_starts_again_from_the_earlier_checkpoint() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel explicitNode = aNodeStartedAtTheStoredCheckpoint(new FeedOnly(mongoModelWithShortBackoffs()), recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

                // When
                eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e1", "e1");
                awaitTheStoredCheckpointOf(delivered.getLast());
                assertTheSubscriptionStartedAgainAndRuns(logged, explicitNode, 1);
            }
        }

        @Test
        void a_node_started_at_an_explicit_position_whose_first_save_comes_after_another_node_moved_the_checkpoint_earlier_starts_again_from_the_earlier_checkpoint() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                ReactorDurableSubscriptionModel explicitNode = aNodeStartedAtTheStoredCheckpoint(mongoModelWithShortBackoffs(), recording(delivered));
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

                // When
                eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e1", "e1");
                awaitTheStoredCheckpointOf(delivered.getLast());
                assertTheSubscriptionStartedAgainAndRuns(logged, explicitNode, 1);
            }
        }

        // Another node pins the checkpoint first and never saves again, and this one starts at what it pinned
        private ReactorDurableSubscriptionModel aNodeStartedAtTheStoredCheckpoint(CheckpointAwareSubscriptionModel wrapped, Function<CloudEvent, Mono<Void>> action) {
            aNodeRunningTheId(eventSavingConfig(), NOTHING_WRITTEN, recording(new CopyOnWriteArrayList<>()));
            ReactorDurableSubscriptionModel node = keep(new ReactorDurableSubscriptionModel(wrapped, holdingStorage, eventSavingConfig()));
            node.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(storedCheckpoint()), action).waitUntilStarted().block(TIMEOUT);
            return node;
        }

        @Test
        void a_cancels_delete_that_reaches_the_store_after_another_node_moved_the_checkpoint_earlier_keeps_the_earlier_checkpoint() {
            // Given
            ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
            ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(new CopyOnWriteArrayList<>()));
            theDeleteOfACancelIsHeldAfterItsRead(runningNode);
            Checkpoint movedTo = theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

            // When
            holdingStorage.releaseTheHeldDelete();
            boolean deleteEnded = holdingStorage.heldDeleteEnded();
            @Nullable Document stored = findStoredDocument();

            // Then
            assertThat(deleteEnded).as("whether the held delete ended").isTrue();
            assertThat(stored).as("the stored document once the held delete ended").isNotNull();
            assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(requireNonNull(stored))).as("the checkpoint stored once the held delete ended, in %s", stored).isEqualTo(movedTo);
        }

        @Test
        void a_node_driving_the_feed_itself_started_at_an_explicit_position_starts_and_delivers_without_saving_while_the_read_of_the_checkpoint_generation_does_not_complete() {
            assertANodeStartedAtAnExplicitPositionStartsAndDeliversWithoutSavingWhileNoReadCompletes(new FeedOnly(mongoModelWithShortBackoffs()));
        }

        @Test
        void a_node_started_at_an_explicit_position_starts_and_delivers_without_saving_while_the_read_of_the_checkpoint_generation_does_not_complete() {
            assertANodeStartedAtAnExplicitPositionStartsAndDeliversWithoutSavingWhileNoReadCompletes(mongoModelWithShortBackoffs());
        }

        private void assertANodeStartedAtAnExplicitPositionStartsAndDeliversWithoutSavingWhileNoReadCompletes(CheckpointAwareSubscriptionModel wrapped) {
            // Given
            ReactorDurableSubscriptionModel node = keep(new ReactorDurableSubscriptionModel(wrapped, holdingStorage, eventSavingConfig()));
            Checkpoint explicitPosition = requireNonNull(wrapped.globalCheckpointAsOfNow().block(TIMEOUT));
            List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
            holdingStorage.holdEveryReadUntilReleased();

            // When
            Subscription subscription = node.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(explicitPosition), recording(delivered));

            // Then
            assertThatCode(() -> subscription.waitUntilStarted().block(TIMEOUT)).as("the start while no read of the checkpoint completes").doesNotThrowAnyException();
            assertThat(holdingStorage.readHeld()).as("whether the read of the checkpoint generation is held").isTrue();
            eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);
            awaitTheDeliveredEvents(delivered, "e1");
            letManyBackoffsPass();
            assertSoftly(softly -> {
                softly.assertThat(holdingStorage.saves()).as("checkpoint saves that reached storage").isZero();
                softly.assertThat(findStoredDocument()).as("the stored document").isNull();
            });
        }

        @Test
        void a_cancels_delete_retried_after_another_node_moved_the_checkpoint_earlier_keeps_the_earlier_checkpoint() {
            // Given
            ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
            ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(new CopyOnWriteArrayList<>()));
            theDeleteOfACancelIsHeldAfterItsRead(runningNode);
            Checkpoint movedTo = theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);

            // When
            holdingStorage.failTheHeldDelete();
            boolean retriedDeleteEnded = holdingStorage.retriedDeleteEnded();
            @Nullable Document stored = findStoredDocument();

            // Then
            assertThat(retriedDeleteEnded).as("whether the retry of the failed delete ended").isTrue();
            assertThat(stored).as("the stored document once the retried delete ended").isNotNull();
            assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(requireNonNull(stored))).as("the checkpoint stored once the retried delete ended, in %s", stored).isEqualTo(movedTo);
        }

        @Test
        void a_subscribe_that_takes_over_a_cancels_delete_held_while_another_node_moved_the_checkpoint_earlier_starts_from_the_earlier_checkpoint() {
            try (LoggedByTheModel logged = new LoggedByTheModel()) {
                // Given
                ReactorDurableSubscriptionModel earlierNode = anEarlierNodeRegisteredWhileStopped();
                // Between the start of the earlier node and the start of the running node, so only a start from the earlier checkpoint delivers it
                eventStore.write("stream-e0", Flux.just(event("e0"))).block(TIMEOUT);
                ReactorDurableSubscriptionModel runningNode = aNodeRunningTheId(eventSavingConfig(), null, recording(new CopyOnWriteArrayList<>()));
                theDeleteOfACancelIsHeldAfterItsRead(runningNode);
                theEarlierNodeMovesTheStoredCheckpointEarlier(earlierNode);
                // The write back reaches the store before the subscribe reads where to start from
                holdingStorage.holdTheNextReadUntilTheNextSaveEnded();

                // When
                List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
                runningNode.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(delivered)).waitUntilStarted().block(TIMEOUT);
                eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);

                // Then
                awaitTheDeliveredEvents(delivered, "e0", "e1");
                awaitTheStoredCheckpointOf(delivered.getLast());
                // A refused write back is never tried again, which a retry due by now would show
                letManyBackoffsPass();
                assertSoftly(softly -> {
                    softly.assertThat(runningNode.isRunning(SUBSCRIPTION_ID)).as("whether the running node runs the id").isTrue();
                    softly.assertThat(logged.at(Level.ERROR)).as("the errors the model logged").isEmpty();
                    softly.assertThat(logged.at(Level.WARN)).as("the warnings the model logged")
                            .filteredOn(warning -> warning.startsWith(WRITE_BACK_TRIED_AGAIN)).isEmpty();
                });
            }
        }

        // The try of the delete has read the checkpoint and its generation, and its delete has not reached the store
        private void theDeleteOfACancelIsHeldAfterItsRead(ReactorDurableSubscriptionModel node) {
            holdingStorage.holdTheNextDeleteBeforeItReachesTheStore();
            node.cancelSubscription(SUBSCRIPTION_ID);
            assertThat(holdingStorage.deleteHeld()).as("whether the delete of the cancelled subscription is held before it reached the store").isTrue();
        }

        // Registered while stopped, so its position at registration is read now, and the running node started after it
        // begins in a later second, see awaitANewerSecondThanTheOneNodeBWasRegisteredIn
        private ReactorDurableSubscriptionModel anEarlierNodeRegisteredWhileStopped() {
            ReactorDurableSubscriptionModel earlierNode = aNodeRegisteredWhileStopped();
            awaitANewerSecondThanTheOneNodeBWasRegisteredIn();
            return earlierNode;
        }

        private ReactorDurableSubscriptionModel aNodeRegisteredWhileStopped() {
            ReactorDurableSubscriptionModel registered = keep(new ReactorDurableSubscriptionModel(new FeedOnly(mongoModelWithShortBackoffs()),
                    new ReactorCheckpointStorage(reactiveMongoTemplate, checkpointCollectionName), new ReactorDurableSubscriptionModelConfig(1).neverSaveQuietPosition()));
            registered.stop();
            registered.subscribe(SUBSCRIPTION_ID, NOTHING_WRITTEN, StartAt.subscriptionModelDefault(), recording(new CopyOnWriteArrayList<>()));
            return registered;
        }

        private ReactorDurableSubscriptionModel aNodeRunningTheId(ReactorDurableSubscriptionModelConfig config, @Nullable SubscriptionFilter filter, Function<CloudEvent, Mono<Void>> action) {
            return running(new ReactorDurableSubscriptionModel(mongoModelWithShortBackoffs(), holdingStorage, config), filter, action);
        }

        private ReactorDurableSubscriptionModel running(ReactorDurableSubscriptionModel node, @Nullable SubscriptionFilter filter, Function<CloudEvent, Mono<Void>> action) {
            keep(node).subscribe(SUBSCRIPTION_ID, filter, StartAt.subscriptionModelDefault(), action).waitUntilStarted().block(TIMEOUT);
            await().atMost(TIMEOUT).until(() -> findStoredDocument() != null && holdingStorage.noSaveInFlight());
            return node;
        }

        // The earlier node's start resolves its position at registration against the stored checkpoint, whose lineage
        // began later, so it writes its own position over it
        private Checkpoint theEarlierNodeMovesTheStoredCheckpointEarlier(ReactorDurableSubscriptionModel earlierNode) {
            Document before = storedDocument();
            BsonTimestamp originBefore = (BsonTimestamp) requireNonNull(before.get(MongoCommons.LINEAGE_ORIGIN), "the lineage origin of the stored checkpoint");
            earlierNode.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted().block(TIMEOUT);
            Document after = storedDocument();
            Checkpoint movedTo = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(after);
            assertAll(
                    () -> assertThat(movedTo).as("the checkpoint the earlier node stored over %s", before).isInstanceOfSatisfying(MongoOperationTimeCheckpoint.class,
                            operationTime -> assertThat(operationTime.operationTime).isLessThan(originBefore)),
                    () -> assertThat(MongoCommons.extractGeneration(after)).as("the generation the earlier node stored over %s", before).isGreaterThan(MongoCommons.extractGeneration(before)));
            return movedTo;
        }

        // The answer of the read is held, so what happens before it is released happens before the subscription starts again
        private void theReadToStartAgainFromIsHeldAfterTheRefusalOf(String eventId) {
            holdingStorage.holdTheAnswerOfTheNextRead();
            eventStore.write("stream-" + eventId, Flux.just(event(eventId))).block(TIMEOUT);
            assertAll(
                    () -> assertThat(holdingStorage.readHeld()).as("whether the read of the checkpoint to start again from is held").isTrue(),
                    () -> assertThat(holdingStorage.savesRefusedForTheirGeneration()).as("saves of the running node refused for their generation").isEqualTo(1));
        }

        private void awaitTheRefusals(int refusals) {
            await().atMost(TIMEOUT).until(() -> holdingStorage.savesRefusedForTheirGeneration() >= refusals);
        }

        private void awaitTheDeliveredEvents(List<CloudEvent> delivered, String... eventIds) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(delivered).as("the events the action received").extracting(CloudEvent::getId).containsExactly(eventIds));
        }

        private void awaitTheStoredCheckpointOf(CloudEvent event) {
            Checkpoint position = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(event);
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedCheckpoint()).as("the checkpoint stored once %s was delivered", event.getId()).isEqualTo(position));
        }

        private Checkpoint storedCheckpoint() {
            return MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(storedDocument());
        }

        private void letManyBackoffsPass() {
            await().pollDelay(MANY_BACKOFFS).atMost(MANY_BACKOFFS.plusSeconds(1)).until(() -> true);
        }

        private void assertTheSubscriptionStartedAgainAndRuns(LoggedByTheModel logged, ReactorDurableSubscriptionModel runningNode, int refusals) {
            assertSoftly(softly -> {
                softly.assertThat(holdingStorage.savesRefusedForTheirGeneration()).as("saves of the running node refused for their generation").isEqualTo(refusals);
                softly.assertThat(runningNode.isRunning(SUBSCRIPTION_ID)).as("whether the running node runs the id").isTrue();
                softly.assertThat(logged.at(Level.ERROR)).as("the errors the model logged").isEmpty();
                softly.assertThat(logged.at(Level.WARN)).as("the warnings the model logged").filteredOn(STARTS_AGAIN::equals).hasSize(refusals);
                softly.assertThat(logged.thrownWith(STARTS_AGAIN)).as("the refusals logged with the start again").hasSize(refusals)
                        .allSatisfy(refusal -> assertThat(refusal).isInstanceOf(NewerCheckpointRefusal.class).hasMessageContaining(SUBSCRIPTION_ID)
                                .hasMessageContaining("another node moved its checkpoint to an earlier position"));
            });
        }

        private ReactorDurableSubscriptionModelConfig eventSavingConfig() {
            return new ReactorDurableSubscriptionModelConfig(1).neverSaveQuietPosition();
        }

        private ReactorDurableSubscriptionModel keep(ReactorDurableSubscriptionModel node) {
            nodes.add(node);
            return node;
        }

        private ReactorMongoSubscriptionModel mongoModelWithShortBackoffs() {
            return new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING,
                    new ReactorMongoSubscriptionModelConfig().backoff(Duration.ofMillis(50), Duration.ofMillis(100)));
        }
    }

    // Node B is registered while stopped, which reads its start position, then e1 is written, and only then does node H
    // start the id, so its first stored checkpoint is an operation time after e1. H delivers e2 and stores a resume
    // token. H then cancels, and the delete of its checkpoint applies but does not end until the test lets it.
    private Lineage aLineageWhoseNodeCancelsAndSubscribesAgainWhileTheDeleteIsUnderWay() {
        nodeB.stop();
        nodeB.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredToB));
        eventStore.write("stream-e1", Flux.just(event("e1"))).block(TIMEOUT);
        awaitANewerSecondThanTheOneNodeBWasRegisteredIn();

        List<CloudEvent> deliveredToH = new CopyOnWriteArrayList<>();
        nodeH.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recording(deliveredToH)).waitUntilStarted().block(TIMEOUT);
        BsonTimestamp origin = (BsonTimestamp) requireNonNull(storedDocument().get(MongoCommons.LINEAGE_ORIGIN), "the lineage origin of the first stored checkpoint");
        eventStore.write("stream-e2", Flux.just(event("e2"))).block(TIMEOUT);
        await().atMost(TIMEOUT).until(() -> deliveredToH.stream().anyMatch(event -> event.getId().equals("e2")));
        Checkpoint resumeToken = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(deliveredToH.stream().filter(event -> event.getId().equals("e2")).findFirst().orElseThrow());
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedDocument().get("resumeToken")).as("the resume token stored after e2").isNotNull());
        assertThat(storedDocument().get(MongoCommons.LINEAGE_ORIGIN)).as("the lineage origin carried to the resume token").isEqualTo(origin);

        holdingStorage.holdTheNextDeleteAfterItApplied();
        nodeH.cancelSubscription(SUBSCRIPTION_ID);
        assertThat(holdingStorage.deleteApplied()).as("the delete of the cancelled subscription applied").isTrue();
        assertThat(findStoredDocument()).as("the stored document once the delete applied").isNull();
        return new Lineage(origin, resumeToken, holdingStorage.versionTheDeleteRead());
    }

    // The position of the feed is an operation time to the second, and a lineage that began in the same second as B's
    // start position is not later than it, so B would rightly keep the stored checkpoint
    private void awaitANewerSecondThanTheOneNodeBWasRegisteredIn() {
        ReactorMongoSubscriptionModel feed = new ReactorMongoSubscriptionModel(reactiveMongoTemplate, eventCollectionName, TimeRepresentation.RFC_3339_STRING);
        BsonTimestamp registeredIn = operationTimeOf(feed);
        await().pollInterval(Duration.ofMillis(100)).atMost(TIMEOUT).until(() -> operationTimeOf(feed).getTime() > registeredIn.getTime());
    }

    private static BsonTimestamp operationTimeOf(ReactorMongoSubscriptionModel feed) {
        return ((org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint) requireNonNull(feed.globalCheckpointAsOfNow().block(TIMEOUT))).operationTime;
    }

    // Starts B once H's write is stored, then writes e3 after B's start. B's position at registration is before e1,
    // so it starts from there unless the stored checkpoint says it began later.
    private List<String> nodeBStartsAndSeesTheEventsAfterItsStart() {
        nodeB.resumeSubscription(SUBSCRIPTION_ID).waitUntilStarted().block(TIMEOUT);
        eventStore.write("stream-e3", Flux.just(event("e3"))).block(TIMEOUT);
        await().atMost(TIMEOUT).until(() -> deliveredToB.stream().anyMatch(event -> event.getId().equals("e3")));
        return deliveredToB.stream().map(CloudEvent::getId).toList();
    }

    private record Lineage(BsonTimestamp origin, Checkpoint resumeToken, long versionTheDeleteRead) {
    }

    private Document awaitStoredDocument(Checkpoint expected) {
        await().atMost(TIMEOUT).until(() -> findStoredDocument() != null);
        Document stored = requireNonNull(findStoredDocument());
        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(stored)).as("the checkpoint stored in %s", stored).isEqualTo(expected);
        return stored;
    }

    private static Function<CloudEvent, Mono<Void>> recording(List<CloudEvent> delivered) {
        return event -> Mono.fromRunnable(() -> delivered.add(event));
    }

    private Document storedDocument() {
        return requireNonNull(findStoredDocument());
    }

    private @Nullable Document findStoredDocument() {
        return Mono.from(mongoClient.getDatabase(databaseName).getCollection(checkpointCollectionName).find(new Document("_id", SUBSCRIPTION_ID)).first()).block(TIMEOUT);
    }

    private ReactorMongoEventStore eventStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollectionName)
                .transactionConfig(new org.springframework.data.mongodb.ReactiveMongoTransactionManager(new org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        return new ReactorMongoEventStore(reactiveMongoTemplate, config);
    }

    private static CloudEvent event(String id) {
        return eventOfType(id, "test-event-" + id);
    }

    private static CloudEvent eventOfType(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType(type).withTime(OffsetDateTime.now()).build();
    }

    // A proxy over every interface of the model, so the durable model treats it as it treats the model itself
    private static CheckpointAwareSubscriptionModel recordingCancellations(ReactorMongoSubscriptionModel model, List<String> cancelled) {
        return (CheckpointAwareSubscriptionModel) Proxy.newProxyInstance(model.getClass().getClassLoader(), model.getClass().getInterfaces(), (proxy, method, arguments) -> {
            if (method.getName().equals("cancelSubscription")) {
                cancelled.add((String) arguments[0]);
            }
            try {
                return method.invoke(model, arguments);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    // Hides that the model is a SubscriptionModel, so the durable model drives the feed itself and can keep a
    // subscription registered while stopped with the position of the feed at its registration
    private static final class FeedOnly implements CheckpointAwareSubscriptionModel {
        private final ReactorMongoSubscriptionModel model;

        private FeedOnly(ReactorMongoSubscriptionModel model) {
            this.model = model;
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return model.subscribe(filter, startAt);
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return model.globalCheckpoint();
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return model.globalCheckpointAsOfNow();
        }
    }

    // The real storage, except that the next conditional delete is held once it applied, which is after the model has
    // read the version in its condition and before the delete answers, or held before it reaches the store, that a save
    // of a given version is held, and that the answer of the next read can be held, or the next read until the next
    // save ended
    private static final class HoldingStorage implements CheckpointStorage {
        private final CheckpointStorage storage;
        private final CountDownLatch deleteApplied = new CountDownLatch(1);
        private final AtomicBoolean holdTheNextDeleteBeforeTheStore = new AtomicBoolean();
        private final CountDownLatch deleteHeld = new CountDownLatch(1);
        private final Sinks.Empty<Void> heldDeleteReleased = Sinks.empty();
        private final CountDownLatch heldDeleteEnded = new CountDownLatch(1);
        private final AtomicBoolean holdTheNextReadUntilTheNextSave = new AtomicBoolean();
        private final AtomicBoolean theNextSaveReleasesTheHeldRead = new AtomicBoolean();
        private final Sinks.Empty<Void> theNextSaveEnded = Sinks.empty();
        private final CountDownLatch heldSaveRefused = new CountDownLatch(1);        private final AtomicLong versionTheDeleteRead = new AtomicLong(-1);
        private final Sinks.Empty<Void> released = Sinks.empty();
        private volatile boolean holdTheNextDelete;
        private volatile long heldSaveVersion = -1;
        private volatile boolean holdTheNextSave;
        private final CountDownLatch saveHeld = new CountDownLatch(1);
        private final Sinks.Empty<Void> heldSaveReleased = Sinks.empty();
        private final AtomicBoolean holdTheNextRead = new AtomicBoolean();
        private final CountDownLatch readHeld = new CountDownLatch(1);
        private final Sinks.Empty<Void> heldReadReleased = Sinks.empty();
        private final CountDownLatch heldReadCancelled = new CountDownLatch(1);
        private final AtomicInteger refusedSaves = new AtomicInteger();
        private final AtomicInteger savesSinceTheLastRefusal = new AtomicInteger();
        private final AtomicInteger savesRefusedForTheirGeneration = new AtomicInteger();
        private final AtomicInteger savesInFlight = new AtomicInteger();
        private final AtomicInteger saves = new AtomicInteger();
        private volatile boolean holdEveryRead;
        private volatile boolean heldDeleteFailed;
        private final CountDownLatch retriedDeleteEnded = new CountDownLatch(1);
        private final AtomicReference<CheckpointWriteCondition> lastNotOlderThan = new AtomicReference<>(CheckpointWriteCondition.notOlderThan(0));

        private HoldingStorage(CheckpointStorage storage) {
            this.storage = storage;
        }

        private void holdTheNextDeleteAfterItApplied() {
            holdTheNextDelete = true;
        }

        private void holdTheNextDeleteBeforeItReachesTheStore() {
            holdTheNextDeleteBeforeTheStore.set(true);
        }

        private boolean deleteHeld() {
            return awaited(deleteHeld);
        }

        private void releaseTheHeldDelete() {
            heldDeleteReleased.tryEmitEmpty();
        }

        private boolean heldDeleteEnded() {
            return awaited(heldDeleteEnded);
        }

        // The held delete never reaches the store, and the model tries the delete again
        private void failTheHeldDelete() {
            heldDeleteFailed = true;
            heldDeleteReleased.tryEmitError(new IllegalStateException("The delete did not reach the store"));
        }

        private boolean retriedDeleteEnded() {
            return awaited(retriedDeleteEnded);
        }

        private void holdEveryReadUntilReleased() {
            holdEveryRead = true;
        }

        private int saves() {
            return saves.get();
        }

        // Whatever the next save does is in the store before the next read reads it
        private void holdTheNextReadUntilTheNextSaveEnded() {
            theNextSaveReleasesTheHeldRead.set(true);
            holdTheNextReadUntilTheNextSave.set(true);
        }

        // The refusal refuseTheHeldSave injected, which the refused saves of a takeover's write back do not count towards
        private boolean heldSaveRefused() {
            return heldSaveRefused.getCount() == 0;
        }

        private static boolean awaited(CountDownLatch latch) {
            try {
                return latch.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        private void holdSavesAt(long version) {
            heldSaveVersion = version;
        }

        private void holdTheNextConditionalSave() {
            holdTheNextSave = true;
        }

        private boolean conditionalSaveHeld() {
            return saveHeld.getCount() == 0;
        }

        private void releaseTheHeldSave() {
            heldSaveReleased.tryEmitEmpty();
        }

        // Refuses the held save alone, a newer version in the stored document would outrank a later subscribe too
        private void refuseTheHeldSave() {
            heldSaveReleased.tryEmitError(new CheckpointWriteConditionNotFulfilledException(SUBSCRIPTION_ID, OptionalLong.of(Long.MAX_VALUE), lastNotOlderThan()));
        }

        private boolean deleteApplied() {
            try {
                return deleteApplied.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        private long versionTheDeleteRead() {
            return versionTheDeleteRead.get();
        }

        // The read answers once it has read, so a write made while it is held is not in the answer
        private void holdTheAnswerOfTheNextRead() {
            holdTheNextRead.set(true);
        }

        private boolean readHeld() {
            try {
                return readHeld.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        private void releaseTheHeldRead() {
            heldReadReleased.tryEmitEmpty();
        }

        private boolean heldReadCancelled() {
            try {
                return heldReadCancelled.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        private void release() {
            released.tryEmitEmpty();
            releaseTheHeldSave();
            releaseTheHeldRead();
            releaseTheHeldDelete();
            theNextSaveEnded.tryEmitEmpty();
        }

        @Override
        public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
            if (holdTheNextDeleteBeforeTheStore.compareAndSet(true, false)) {
                return heldDeleteReleased.asMono()
                        .then(Mono.defer(() -> storage.delete(subscriptionId, condition)))
                        .doOnSubscribe(__ -> deleteHeld.countDown())
                        .doFinally(__ -> heldDeleteEnded.countDown());
            }
            if (heldDeleteFailed) {
                return storage.delete(subscriptionId, condition).doFinally(__ -> retriedDeleteEnded.countDown());
            }
            if (!holdTheNextDelete || !(condition instanceof CheckpointWriteCondition.NotOlderThan notOlderThan)) {
                return storage.delete(subscriptionId, condition);
            }
            holdTheNextDelete = false;
            versionTheDeleteRead.set(notOlderThan.writeVersion());
            return storage.delete(subscriptionId, condition)
                    .then(Mono.fromRunnable(deleteApplied::countDown))
                    .then(released.asMono());
        }

        private int refusedSaves() {
            return refusedSaves.get();
        }

        private int savesSinceTheLastRefusal() {
            return savesSinceTheLastRefusal.get();
        }

        private int savesRefusedForTheirGeneration() {
            return savesRefusedForTheirGeneration.get();
        }

        private boolean noSaveInFlight() {
            return savesInFlight.get() == 0;
        }

        private CheckpointWriteCondition lastNotOlderThan() {
            return lastNotOlderThan.get();
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            saves.incrementAndGet();
            savesSinceTheLastRefusal.incrementAndGet();
            if (condition instanceof CheckpointWriteCondition.NotOlderThan) {
                lastNotOlderThan.set(condition);
            }
            Mono<Checkpoint> save = condition instanceof CheckpointWriteCondition.NotOlderThan notOlderThan && notOlderThan.writeVersion() == heldSaveVersion
                    ? released.asMono().then(Mono.defer(() -> storage.save(subscriptionId, checkpoint, condition)))
                    : storage.save(subscriptionId, checkpoint, condition);
            if (holdTheNextSave && condition instanceof CheckpointWriteCondition.NotOlderThan) {
                holdTheNextSave = false;
                save = heldSaveReleased.asMono()
                        .doOnError(CheckpointWriteConditionNotFulfilledException.class, __ -> heldSaveRefused.countDown())
                        .then(Mono.defer(() -> storage.save(subscriptionId, checkpoint, condition)))
                        .doOnSubscribe(__ -> saveHeld.countDown());
            }
            if (theNextSaveReleasesTheHeldRead.compareAndSet(true, false)) {
                save = save.doFinally(__ -> theNextSaveEnded.tryEmitEmpty());
            }
            return save.doOnSubscribe(__ -> savesInFlight.incrementAndGet())
                    .doOnError(CheckpointWriteConditionNotFulfilledException.class, __ -> {
                        refusedSaves.incrementAndGet();
                        savesSinceTheLastRefusal.set(0);
                    })
                    .doOnError(NewerCheckpointRefusal.class, __ -> savesRefusedForTheirGeneration.incrementAndGet())
                    .doFinally(__ -> savesInFlight.decrementAndGet());
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            if (holdEveryRead) {
                return released.asMono()
                        .then(Mono.defer(() -> storage.read(subscriptionId)))
                        .doOnSubscribe(__ -> readHeld.countDown());
            }
            if (holdTheNextReadUntilTheNextSave.compareAndSet(true, false)) {
                return theNextSaveEnded.asMono().then(Mono.defer(() -> storage.read(subscriptionId)));
            }
            if (!holdTheNextRead.compareAndSet(true, false)) {
                return storage.read(subscriptionId);
            }
            return storage.read(subscriptionId)
                    .doOnSuccess(__ -> readHeld.countDown())
                    .delayUntil(__ -> heldReadReleased.asMono())
                    .doOnCancel(heldReadCancelled::countDown);
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return storage.evaluatesWriteConditions();
        }

        @Override
        public boolean evaluatesWriteConditionsFor(String subscriptionId) {
            return storage.evaluatesWriteConditionsFor(subscriptionId);
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return storage.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return storage.delete(subscriptionId);
        }

        @Override
        public boolean evaluatesDeleteConditions() {
            return storage.evaluatesDeleteConditions();
        }

        @Override
        public Mono<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
            return storage.resolveFirstCheckpointRace(subscriptionId, candidate);
        }
    }
}
