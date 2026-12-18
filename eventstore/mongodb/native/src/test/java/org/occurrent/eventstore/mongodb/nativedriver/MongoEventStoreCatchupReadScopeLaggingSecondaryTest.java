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


package org.occurrent.eventstore.mongodb.nativedriver;

import com.mongodb.ReadPreference;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testsupport.mongodb.LaggingSecondaryReplicaSet;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;
import static org.occurrent.testsupport.mongodb.LaggingSecondaryReplicaSet.LAGGING_MEMBER;
import static org.occurrent.tck.ConformanceEvents.event;
import static org.occurrent.tck.ConformanceEvents.idsOf;

@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreCatchupReadScopeLaggingSecondaryTest {

    private static final String DATABASE = "lagging";
    private static final String COLLECTION = "events";

    private static LaggingSecondaryReplicaSet replicaSet;
    private static MongoClient writerClient;
    private static MongoClient laggingClient;
    private static MongoEventStore writer;
    private static MongoEventStore laggingReader;

    @BeforeAll
    static void start_a_replica_set_with_a_secondary_that_applies_writes_late() {
        replicaSet = LaggingSecondaryReplicaSet.start();
        writerClient = MongoClients.create(replicaSet.clientSettings().build());
        laggingClient = MongoClients.create(replicaSet.laggingReaderSettings().build());
        EventStoreConfig config = new EventStoreConfig.Builder().timeRepresentation(TimeRepresentation.RFC_3339_STRING).eventStoreCapabilities(STREAM).build();
        writer = new MongoEventStore(writerClient, DATABASE, COLLECTION, config);
        laggingReader = new MongoEventStore(laggingClient, DATABASE, COLLECTION, config);
    }

    @AfterAll
    static void stop_the_replica_set() {
        laggingClient.close();
        writerClient.close();
        replicaSet.close();
    }

    @Test
    @Timeout(120)
    void a_scope_replays_everything_written_before_it_opened_when_it_reads_from_a_secondary_that_is_behind() {
        replicaSet.stopApplyingWrites();
        writer.write("stream", List.of(event("first", "Happened"), event("second", "Happened"), event("third", "Happened")));
        assertThat(idsOf(laggingReader.read("stream").events())).as("events the lagging secondary has applied when the scope opens").isEmpty();

        resumeApplyingWritesInThreeSeconds();

        try (CatchupReadScope scope = laggingReader.openCatchupReadScope(null)) {
            try (Stream<CloudEvent> events = scope.readInPositionOrder(Filter.all(), PositionRange.upToPosition(scope.currentPosition()))) {
                assertThat(idsOf(events)).containsExactly("first", "second", "third");
            }
        }
    }

    @Test
    @Timeout(120)
    void the_decision_read_includes_an_event_whose_marker_is_ahead_of_the_configured_secondary() {
        MongoDatabase database = writerClient.getDatabase(DATABASE);
        String collection = "dcb_events";
        String type = "Deposited";
        String boundary = "account:a1";
        EventStoreConfig config = new EventStoreConfig.Builder().timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(DCB).build();
        MongoEventStore primary = new MongoEventStore(writerClient, DATABASE, collection, config);
        MongoEventStore reader = new MongoEventStore(writerClient, database,
                database.getCollection(collection).withReadPreference(ReadPreference.secondary(LAGGING_MEMBER)), config);

        replicaSet.stopApplyingWrites();
        try {
            primary.append(List.of(taggedEventWithId("matching", type, boundary)));

            assertThat(reader.read(DcbCriteria.type(type).tags(tag(boundary))).events())
                    .extracting(CloudEvent::getId).containsExactly("matching");
        } finally {
            replicaSet.resumeApplyingWrites();
        }
    }

    private static void resumeApplyingWritesInThreeSeconds() {
        CompletableFuture.runAsync(replicaSet::resumeApplyingWrites, CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS));
    }
}
