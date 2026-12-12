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
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.internal.DcbCatchupReadScope;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A catch-up read scope takes the database from the template's database factory once, when it opens, and its live
 * start, head and every read run on it. Here the factory routes every call after the scope opened to a second database
 * that holds other events, in more positions than the first one.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbCatchupScopeDatabaseTest {

    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private SwitchableDatabaseFactory databaseFactory;
    private SpringMongoEventStore store;
    private String databaseA;
    private String databaseB;

    @BeforeEach
    void seed_two_databases_and_create_the_event_store_on_a_factory_that_routes_between_them() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        databaseA = connectionString.getDatabase();
        databaseB = new ConnectionString(mongoDBContainer.getReplicaSetUrl("routed-b")).getDatabase();
        client = MongoClients.create(connectionString);
        client.getDatabase(databaseB).drop();
        append(databaseA, "in-a-1", "in-a-2");
        append(databaseB, "in-b-1", "in-b-2", "in-b-3");
        databaseFactory = new SwitchableDatabaseFactory(client, databaseA);
        store = storeOn(databaseFactory);
    }

    @AfterEach
    void drop_the_second_database_and_close_the_client() {
        client.getDatabase(databaseB).drop();
        client.close();
    }

    @Test
    void reports_the_head_of_the_database_the_scope_opened_on_when_the_factory_routes_every_later_call_to_another_database() {
        try (CatchupReadScope scope = store.openCatchupReadScope(null)) {
            databaseFactory.routeTo(databaseB);

            assertThat(scope.currentPosition()).as("Head of the database the scope opened on, which has two positions and the other has three").isEqualTo(2);
        }
    }

    @Test
    void reads_in_position_order_from_the_database_the_scope_opened_on_when_the_factory_routes_every_later_call_to_another_database() {
        try (CatchupReadScope scope = store.openCatchupReadScope(null)) {
            databaseFactory.routeTo(databaseB);

            List<String> ids = idsOf(scope.readInPositionOrder(Filter.all(), PositionRange.upToPosition(2)));

            assertThat(ids).as("Ids of the first two positions the scope reads in position order").containsExactly("in-a-1", "in-a-2");
        }
    }

    @Test
    void queries_the_database_the_scope_opened_on_when_the_factory_routes_every_later_call_to_another_database() {
        try (CatchupReadScope scope = store.openCatchupReadScope(null)) {
            databaseFactory.routeTo(databaseB);

            List<String> ids = idsOf(scope.query(Filter.all(), 0, 0, SortBy.natural(SortBy.SortDirection.ASCENDING)));

            assertThat(ids).as("Ids of every event the scope queries").containsExactly("in-a-1", "in-a-2");
        }
    }

    @Test
    void reads_a_position_range_of_the_database_the_scope_opened_on_when_the_factory_routes_every_later_call_to_another_database() {
        try (DcbCatchupReadScope scope = store.openDcbCatchupReadScope(null)) {
            databaseFactory.routeTo(databaseB);

            List<String> ids = idsOf(scope.read(BOUNDARY, DcbReadOptions.upToPosition(2)).events().stream());

            assertThat(ids).as("Ids of the first two positions the scope reads for the boundary").containsExactly("in-a-1", "in-a-2");
        }
    }

    private void append(String database, String... ids) {
        SpringMongoEventStore seeding = storeOn(new SimpleMongoClientDatabaseFactory(client, database));
        for (String id : ids) {
            seeding.append(List.of(taggedEventWithId(id, DEPOSITED, ACCOUNT)));
        }
    }

    private static SpringMongoEventStore storeOn(SimpleMongoClientDatabaseFactory factory) {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(factory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        return new SpringMongoEventStore(new MongoTemplate(factory), config);
    }

    private static List<String> idsOf(Stream<CloudEvent> events) {
        try (events) {
            return events.map(CloudEvent::getId).toList();
        }
    }

    private static final class SwitchableDatabaseFactory extends SimpleMongoClientDatabaseFactory {
        private volatile String route;

        SwitchableDatabaseFactory(MongoClient client, String route) {
            super(client, route);
            this.route = route;
        }

        void routeTo(String database) {
            this.route = database;
        }

        @Override
        public MongoDatabase getMongoDatabase() {
            return getMongoDatabase(route);
        }
    }
}
