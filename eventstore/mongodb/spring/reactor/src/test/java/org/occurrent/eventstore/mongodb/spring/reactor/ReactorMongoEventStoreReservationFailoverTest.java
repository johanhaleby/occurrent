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

package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testsupport.mongodb.LaggingSecondaryReplicaSet;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Updates.set;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.POSITION;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbCriteria.tags;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEvent;

/**
 * Each test gets its own replica set because it stops replication. The client uses write concern 1.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreReservationFailoverTest {

    private static final String DATABASE = "failover";
    private static final String COLLECTION = "events";
    private static final String WRITER = "reservation-writer";

    private LaggingSecondaryReplicaSet replicaSet;
    private MongoClient client;
    private ReactorMongoEventStore store;

    @BeforeEach
    void start_a_replica_set_and_a_store_at_write_concern_1() {
        replicaSet = LaggingSecondaryReplicaSet.startForFailover();
        client = MongoClients.create(replicaSet.clientSettings().writeConcern(WriteConcern.W1).applicationName(WRITER).build());
        store = openStore();
    }

    private ReactorMongoEventStore openStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(COLLECTION)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(client, DATABASE)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build();
        return new ReactorMongoEventStore(new ReactiveMongoTemplate(client, DATABASE), config);
    }

    @AfterEach
    void stop_the_replica_set() {
        client.close();
        replicaSet.close();
    }

    @Test
    @Timeout(240)
    void an_append_whose_reservation_is_in_flight_when_the_primary_steps_down_is_found_by_a_read_of_its_criteria() {
        // Given
        DcbCriteria criteria = tags(tag("order:1"));
        store.append(List.of(taggedEvent("Seed", "seed:1"))).block();
        replicaSet.stopReplicatingToSecondaries();
        replicaSet.holdNextFindOnInitialPrimary(WRITER, Duration.ofSeconds(3));
        long counterBefore = counterOnTheInitialPrimary();
        CloudEvent event = taggedEvent("OrderPlaced", "order:1");

        // When
        CompletableFuture<DcbAppendResult> append = store.append(List.of(event)).toFuture();
        awaitCounterAbove(counterBefore);
        replicaSet.stepDownInitialPrimary();
        replicaSet.resumeReplicatingToSecondaries();
        append.orTimeout(120, TimeUnit.SECONDS).join();

        // Then
        assertThat(store.read(criteria).block().events()).extracting(CloudEvent::getId).containsExactly(event.getId());
    }

    @Test
    @Timeout(240)
    void startup_rejects_a_counter_raise_that_has_not_reached_a_majority() {
        assertStartupRejectsPendingCounterChange(1L, 100L);
    }

    @Test
    @Timeout(240)
    void startup_rejects_a_counter_reset_that_has_not_reached_a_majority() {
        assertStartupRejectsPendingCounterChange(100L, 1L);
    }

    @ParameterizedTest(name = "Delete all positioned events: {0}")
    @ValueSource(booleans = {false, true})
    @Timeout(240)
    void startup_rejects_a_primary_only_counter_reset_after_deleting_the_highest_positioned_event(boolean deleteAllEvents) {
        try (var direct = replicaSet.directClient(LaggingSecondaryReplicaSet.INITIAL_PRIMARY)) {
            var database = direct.getDatabase(DATABASE);
            var events = database.getCollection(COLLECTION);
            var counter = database.getCollection(DcbMarkerModel.positionCollectionName(COLLECTION));
            var counterId = eq("_id", DcbMarkerModel.POSITION_DOCUMENT_ID);
            CloudEvent first = taggedEvent("First", "seed:1");
            CloudEvent hundredth = taggedEvent("Hundredth", "seed:2");
            assertThat(store.append(List.of(first)).block().lastSequencePosition()).isEqualTo(1L);
            counter.withWriteConcern(WriteConcern.MAJORITY).updateOne(counterId, set(POSITION, 99L));
            assertThat(store.append(List.of(hundredth)).block().lastSequencePosition()).isEqualTo(100L);
            store.deleteEvent(hundredth.getId(), hundredth.getSource()).block();
            if (deleteAllEvents) {
                store.deleteEvent(first.getId(), first.getSource()).block();
            }

            replicaSet.stopReplicatingToSecondaries();
            long resetPosition = deleteAllEvents ? 0L : 1L;
            counter.withWriteConcern(WriteConcern.W1).updateOne(counterId, set(POSITION, resetPosition));

            List<Long> remainingPositions = deleteAllEvents ? List.of() : List.of(1L);
            for (ReadConcern concern : List.of(ReadConcern.MAJORITY, ReadConcern.LOCAL)) {
                assertThat(events.withReadConcern(concern).find())
                        .extracting(event -> ((Number) event.get(POSITION)).longValue())
                        .containsExactlyElementsOf(remainingPositions);
            }
            assertThat(counter.withReadConcern(ReadConcern.MAJORITY).find(counterId).first().getLong(POSITION))
                    .isEqualTo(100L);
            assertThat(counter.withReadConcern(ReadConcern.LOCAL).find(counterId).first().getLong(POSITION))
                    .isEqualTo(resetPosition);
            assertThatThrownBy(this::openStore)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("below the counter read at majority (100)");
        }
    }

    private void assertStartupRejectsPendingCounterChange(long majorityPosition, long primaryPosition) {
        try (var direct = replicaSet.directClient(LaggingSecondaryReplicaSet.INITIAL_PRIMARY)) {
            var database = direct.getDatabase(DATABASE);
            var counter = database.getCollection(DcbMarkerModel.positionCollectionName(COLLECTION));
            var counterId = eq("_id", DcbMarkerModel.POSITION_DOCUMENT_ID);
            store.append(List.of(taggedEvent("First", "seed:1"))).block();
            counter.withWriteConcern(WriteConcern.MAJORITY).updateOne(counterId, set(POSITION, 99L));
            store.append(List.of(taggedEvent("Hundredth", "seed:2"))).block();
            counter.withWriteConcern(WriteConcern.MAJORITY).updateOne(counterId, set(POSITION, majorityPosition));

            replicaSet.stopReplicatingToSecondaries();
            counter.withWriteConcern(WriteConcern.W1).updateOne(counterId, set(POSITION, primaryPosition));

            assertThat(database.getCollection(COLLECTION).withReadConcern(ReadConcern.MAJORITY).find())
                    .extracting(event -> ((Number) event.get(POSITION)).longValue())
                    .containsExactlyInAnyOrder(1L, 100L);
            assertThat(counter.withReadConcern(ReadConcern.MAJORITY).find(counterId).first().getLong(POSITION))
                    .isEqualTo(majorityPosition);
            assertThat(counter.withReadConcern(ReadConcern.LOCAL).find(counterId).first().getLong(POSITION))
                    .isEqualTo(primaryPosition);
            assertThatThrownBy(this::openStore)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("below the highest position");
        }
    }

    private long counterOnTheInitialPrimary() {
        try (var direct = replicaSet.directClient(LaggingSecondaryReplicaSet.INITIAL_PRIMARY)) {
            Document counter = direct.getDatabase(DATABASE).getCollection(COLLECTION + "_position").find(new Document("_id", "dcb")).first();
            return counter == null ? 0 : ((Number) counter.get("position")).longValue();
        }
    }

    private void awaitCounterAbove(long counterBefore) {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (counterOnTheInitialPrimary() <= counterBefore) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("The append had not reserved its position on the initial primary after 60 seconds");
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for the reservation", e);
            }
        }
    }
}
