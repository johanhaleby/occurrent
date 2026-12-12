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

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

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
class ReactorMongoEventStoreDcbCatchupScopeDatabaseTest {

    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private SwitchableDatabaseFactory databaseFactory;
    private ReactorMongoEventStore store;
    private String databaseA;
    private String databaseB;

    @BeforeEach
    void seed_two_databases_and_create_the_event_store_on_a_factory_that_routes_between_them() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        databaseA = connectionString.getDatabase();
        databaseB = new ConnectionString(mongoDBContainer.getReplicaSetUrl("routed-b")).getDatabase();
        client = MongoClients.create(connectionString);
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        append(databaseA, "in-a-1", "in-a-2");
        append(databaseB, "in-b-1", "in-b-2", "in-b-3");
        databaseFactory = new SwitchableDatabaseFactory(client, databaseA);
        store = storeOn(databaseFactory);
    }

    @AfterEach
    void drop_the_second_database_and_close_the_client() {
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        client.close();
    }

    @Test
    void reports_the_head_of_the_database_the_scope_opened_on_when_the_factory_routes_every_later_call_to_another_database() {
        CatchupReadScope scope = store.openCatchupReadScope(null).block(TIMEOUT);
        try {
            databaseFactory.routeTo(databaseB);

            assertThat(scope.currentPosition().block(TIMEOUT)).as("Head of the database the scope opened on, which has two positions and the other has three").isEqualTo(2);
        } finally {
            scope.close().block(TIMEOUT);
        }
    }

    @Test
    void reads_in_position_order_from_the_database_the_scope_opened_on_when_the_factory_routes_every_later_call_to_another_database() {
        CatchupReadScope scope = store.openCatchupReadScope(null).block(TIMEOUT);
        try {
            databaseFactory.routeTo(databaseB);

            List<String> ids = scope.readInPositionOrder(Filter.all(), PositionRange.upToPosition(2)).map(CloudEvent::getId).collectList().block(TIMEOUT);

            assertThat(ids).as("Ids of the first two positions the scope reads in position order").containsExactly("in-a-1", "in-a-2");
        } finally {
            scope.close().block(TIMEOUT);
        }
    }

    @Test
    void reads_a_position_range_of_the_database_the_scope_opened_on_when_the_factory_routes_every_later_call_to_another_database() {
        DcbCatchupReadScope scope = store.openDcbCatchupReadScope(null).block(TIMEOUT);
        try {
            databaseFactory.routeTo(databaseB);

            List<String> ids = scope.read(BOUNDARY, DcbReadOptions.upToPosition(2)).block(TIMEOUT).events().stream().map(CloudEvent::getId).toList();

            assertThat(ids).as("Ids of the first two positions the scope reads for the boundary").containsExactly("in-a-1", "in-a-2");
        } finally {
            scope.close().block(TIMEOUT);
        }
    }

    private void append(String database, String... ids) {
        ReactorMongoEventStore seeding = storeOn(new SimpleReactiveMongoDatabaseFactory(client, database));
        for (String id : ids) {
            seeding.append(List.of(taggedEventWithId(id, DEPOSITED, ACCOUNT))).block(TIMEOUT);
        }
    }

    private static ReactorMongoEventStore storeOn(SimpleReactiveMongoDatabaseFactory factory) {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new ReactiveMongoTransactionManager(factory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        return new ReactorMongoEventStore(new ReactiveMongoTemplate(factory), config);
    }

    private static final class SwitchableDatabaseFactory extends SimpleReactiveMongoDatabaseFactory {
        private volatile String route;

        SwitchableDatabaseFactory(MongoClient client, String route) {
            super(client, route);
            this.route = route;
        }

        void routeTo(String database) {
            this.route = database;
        }

        @Override
        public Mono<MongoDatabase> getMongoDatabase() {
            return Mono.defer(() -> getMongoDatabase(route));
        }
    }
}
