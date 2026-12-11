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

import com.mongodb.ClientSessionOptions;
import com.mongodb.ConnectionString;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.dao.support.PersistenceExceptionTranslator;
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
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB token names the client its read ran through, which is the originator of the session the read's commands ran in.
 * An append compares it with the originator of its own session. Here one database factory object stays the same and
 * routes the call after the read's to a second client over the same database and collection names.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbTokenClientRoutingTest {

    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient clientA;
    private MongoClient clientB;
    private ClientRoutingDatabaseFactory databaseFactory;
    private SpringMongoEventStore store;
    private String database;

    @BeforeEach
    void create_the_event_store_on_a_factory_that_routes_to_one_of_two_clients_over_the_same_database() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        clientA = MongoClients.create(connectionString);
        clientB = MongoClients.create(connectionString);
        databaseFactory = new ClientRoutingDatabaseFactory(new SimpleMongoClientDatabaseFactory(clientA, database), new SimpleMongoClientDatabaseFactory(clientB, database));
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        store = new SpringMongoEventStore(new MongoTemplate(databaseFactory), config);
    }

    @AfterEach
    void close_both_clients() {
        clientA.close();
        clientB.close();
    }

    @Test
    void refuses_an_append_with_the_token_of_a_read_through_one_client_when_the_same_factory_routes_the_append_through_another_client_and_reserves_no_position_and_writes_nothing() {
        databaseFactory.routeToA();
        DcbConsistencyToken token = store.read(BOUNDARY).consistencyToken();
        long counterBefore = counter();
        databaseFactory.routeToB();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("refused", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)))
                .as("The token names the client of the session its read ran in, and the append ran in a session of another client")
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("wasn't returned by a read on this event store");

        assertThat(clientA.getDatabase(database).getCollection("events").countDocuments()).as("A refused append writes no event").isZero();
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void accepts_an_append_with_the_token_of_a_read_through_a_client_when_the_factory_routes_the_append_through_the_same_client() {
        databaseFactory.routeToB();
        DcbConsistencyToken token = store.read(BOUNDARY).consistencyToken();

        store.append(List.of(taggedEventWithId("accepted", DEPOSITED, ACCOUNT)), failIfEventsMatch(token));

        assertThat(clientA.getDatabase(database).getCollection("events").countDocuments()).as("Events a token of the same client let an append write").isEqualTo(1);
    }

    private long counter() {
        return store.read(DcbCriteria.all()).lastSequencePosition();
    }

    private static final class ClientRoutingDatabaseFactory implements MongoDatabaseFactory {
        private final MongoDatabaseFactory a;
        private final MongoDatabaseFactory b;
        private volatile MongoDatabaseFactory route;

        ClientRoutingDatabaseFactory(MongoDatabaseFactory a, MongoDatabaseFactory b) {
            this.a = a;
            this.b = b;
            this.route = a;
        }

        void routeToA() {
            route = a;
        }

        void routeToB() {
            route = b;
        }

        @Override
        public MongoDatabase getMongoDatabase() {
            return route.getMongoDatabase();
        }

        @Override
        public MongoDatabase getMongoDatabase(String dbName) {
            return route.getMongoDatabase(dbName);
        }

        @Override
        public PersistenceExceptionTranslator getExceptionTranslator() {
            return route.getExceptionTranslator();
        }

        @Override
        public ClientSession getSession(ClientSessionOptions options) {
            return route.getSession(options);
        }

        @Override
        public MongoDatabaseFactory withSession(ClientSession session) {
            return route.withSession(session);
        }

        @Override
        public boolean isTransactionActive() {
            return route.isTransactionActive();
        }
    }
}
