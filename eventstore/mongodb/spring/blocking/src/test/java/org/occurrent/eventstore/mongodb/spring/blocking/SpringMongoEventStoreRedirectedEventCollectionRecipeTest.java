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
package org.occurrent.eventstore.mongodb.spring.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoNamespace;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.RenameCollectionOptions;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.DuplicateCloudEventException;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * The collections as a 0.34.0 {@code prepareCollection} that redirected only the event collection left them, and the
 * recipe of "What to do" in doc/migration/upgrading-to-0.35.0.md that repairs it. The event collection {@code orders}
 * is renamed to {@code orders_v2} while {@code orders_position} and {@code orders_dcb_checkpoints} stay under the old
 * name.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreRedirectedEventCollectionRecipeTest {

    private static final String OLD_NAME = "orders";
    private static final String NEW_NAME = "orders_v2";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private MongoDatabaseFactory databaseFactory;
    private MongoDatabase database;

    @BeforeEach
    void create_a_client_and_leave_three_positioned_events_in_the_redirected_collection_with_the_counter_under_the_old_name() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        database = client.getDatabase(connectionString.getDatabase());
        databaseFactory = new SimpleMongoClientDatabaseFactory(client, database.getName());
        for (String eventCollection : List.of(OLD_NAME, NEW_NAME)) {
            database.getCollection(eventCollection).drop();
            database.getCollection(DcbMarkerModel.positionCollectionName(eventCollection)).drop();
            database.getCollection(DcbMarkerModel.checkpointCollectionName(eventCollection)).drop();
        }

        newStore(OLD_NAME, false).append(List.of(
                taggedEventWithId("e1", DEPOSITED, ACCOUNT), taggedEventWithId("e2", DEPOSITED, ACCOUNT), taggedEventWithId("e3", DEPOSITED, ACCOUNT)));
        database.getCollection(OLD_NAME).renameCollection(new MongoNamespace(database.getName(), NEW_NAME));
        assertThat(counterOf(OLD_NAME)).as("Counter under the old name before any store started under the new one").isEqualTo(3L);
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void a_store_over_the_redirected_collection_refuses_to_start_under_require_repaired_events_since_the_counter_stayed_under_the_old_name() {
        assertThatThrownBy(() -> newStore(NEW_NAME, true))
                .as("Construction over the redirected event collection with the counter under the old name")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require repaired events");
    }

    @Test
    void a_store_over_the_redirected_collection_without_require_repaired_events_starts_at_position_zero_and_reserves_a_position_a_stored_event_already_has() {
        SpringMongoEventStore store = newStore(NEW_NAME, false);

        assertThat(store.currentPosition()).as("Current position of a store that started under the new name").isZero();
        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT))))
                .as("Append of a store that reserves position 1 over events that hold positions 1 to 3")
                .isInstanceOf(DuplicateCloudEventException.class)
                .hasMessageContaining("position_1");
        assertThat(database.getCollection(NEW_NAME).countDocuments()).as("Events stored under the new name after the refused append").isEqualTo(3L);
    }

    @Test
    void the_recipe_of_the_upgrade_guide_gives_a_store_over_the_redirected_collection_its_history_its_position_and_the_next_free_position() {
        newStore(NEW_NAME, false);

        database.getCollection(DcbMarkerModel.positionCollectionName(OLD_NAME))
                .renameCollection(new MongoNamespace(database.getName(), DcbMarkerModel.positionCollectionName(NEW_NAME)), new RenameCollectionOptions().dropTarget(true));
        database.getCollection(DcbMarkerModel.checkpointCollectionName(OLD_NAME))
                .renameCollection(new MongoNamespace(database.getName(), DcbMarkerModel.checkpointCollectionName(NEW_NAME)), new RenameCollectionOptions().dropTarget(true));
        SpringMongoEventStore store = newStore(NEW_NAME, true);

        assertThat(store.read(DcbCriteria.all()).events()).as("Events a DCB read returns after the recipe").extracting(CloudEvent::getId).containsExactly("e1", "e2", "e3");
        assertThat(store.currentPosition()).as("Current position after the recipe").isEqualTo(3L);
        store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)));
        assertThat(positionOf(NEW_NAME, "e4")).as("Position of the event appended after the recipe").isEqualTo(4L);
    }

    private SpringMongoEventStore newStore(String eventCollection, boolean requireRepairedEvents) {
        return new SpringMongoEventStore(new MongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollection)
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .requireRepairedEvents(requireRepairedEvents)
                .build());
    }

    private long counterOf(String eventCollection) {
        Document counter = database.getCollection(DcbMarkerModel.positionCollectionName(eventCollection)).find(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID)).first();
        return counter == null ? 0 : ((Number) counter.get(DcbMarkerModel.COUNTER_POSITION)).longValue();
    }

    private long positionOf(String eventCollection, String id) {
        return ((Number) database.getCollection(eventCollection).find(new Document("id", id)).first().get("position")).longValue();
    }
}
