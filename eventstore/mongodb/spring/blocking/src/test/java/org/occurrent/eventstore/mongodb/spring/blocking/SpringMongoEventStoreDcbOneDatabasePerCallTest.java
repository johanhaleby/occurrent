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
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB read, and a DCB append, take the database from the template's database factory once and run every command on
 * it. The token names the database of its read, so an append that took another database than the read is refused before it writes anything.
 * Here the factory routes the call after the read's to a second database.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbOneDatabasePerCallTest {

    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private RoutingDatabaseFactory databaseFactory;
    private SpringMongoEventStore store;
    private String databaseB;

    @BeforeEach
    void create_the_event_store_on_a_factory_that_routes_to_a_second_database_once_armed() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        databaseB = new ConnectionString(mongoDBContainer.getReplicaSetUrl("routed-b")).getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        client.getDatabase(databaseB).drop();
        databaseFactory = new RoutingDatabaseFactory(client, connectionString.getDatabase(), databaseB);
        MongoTransactionManager transactionManager = new MongoTransactionManager(databaseFactory);
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        store = new SpringMongoEventStore(new MongoTemplate(databaseFactory), config);
    }

    @AfterEach
    void drop_the_second_database_and_close_the_client() {
        client.getDatabase(databaseB).drop();
        client.close();
    }

    @Test
    void refuses_an_append_with_the_token_of_a_read_when_the_factory_routes_the_append_to_another_database_than_the_read_and_writes_nothing_there() {
        databaseFactory.arm();
        DcbConsistencyToken token = store.read(BOUNDARY).consistencyToken();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("deposited", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)))
                .as("The token names the database of the read and the append took another")
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("wasn't returned by a read on this event store");

        assertThat(documentsIn(databaseB)).as("Documents of every collection in the second database, such as events, markers and the position counter").isZero();
        assertThat(client.getDatabase(databaseFactory.nameOfFirstDatabase()).getCollection("events").countDocuments()).as("Events in the first database").isZero();
    }

    @Test
    void reads_the_events_of_the_first_database_when_the_factory_routes_every_later_call_to_a_second_database() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT)));
        databaseFactory.arm();

        List<String> ids = store.read(BOUNDARY).events().stream().map(event -> event.getId()).toList();

        assertThat(ids).as("Ids a read returns when only its first database resolution is the first database").containsExactly("seed");
    }

    private long documentsIn(String database) {
        MongoDatabase db = client.getDatabase(database);
        long documents = 0;
        for (String collection : db.listCollectionNames()) {
            documents += db.getCollection(collection).countDocuments();
        }
        return documents;
    }

    private static final class RoutingDatabaseFactory extends SimpleMongoClientDatabaseFactory {
        private final String first;
        private final String second;
        private final AtomicInteger callsWhenArmed = new AtomicInteger(-1);

        RoutingDatabaseFactory(MongoClient client, String first, String second) {
            super(client, first);
            this.first = first;
            this.second = second;
        }

        void arm() {
            callsWhenArmed.set(0);
        }

        String nameOfFirstDatabase() {
            return first;
        }

        @Override
        public MongoDatabase getMongoDatabase() {
            int call = callsWhenArmed.get() < 0 ? 0 : callsWhenArmed.getAndIncrement();
            return getMongoDatabase(call == 0 ? first : second);
        }
    }
}
