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
import com.mongodb.MongoClientSettings;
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
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB read takes the database from the template's database factory when it is subscribed to, not when it is built.
 * Here the factory picks its route when it is asked for the database, as one that returns the database of the route at
 * hand does, so a read built under one route and subscribed to under another one has to read the second one.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbReadResolvesDatabaseOnSubscriptionTest {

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
    private EagerRoutingDatabaseFactory databaseFactory;
    private ReactorMongoEventStore store;
    private String databaseA;
    private String databaseB;

    @BeforeEach
    void create_the_event_store_on_a_factory_that_picks_its_route_when_asked_and_seed_each_route() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        databaseA = connectionString.getDatabase();
        databaseB = new ConnectionString(mongoDBContainer.getReplicaSetUrl("routed-b")).getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        databaseFactory = new EagerRoutingDatabaseFactory(client, databaseA);
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        store = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), config);
        databaseFactory.routeTo(databaseA);
        store.append(List.of(taggedEventWithId("in-a", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        databaseFactory.routeTo(databaseB);
        store.append(List.of(taggedEventWithId("in-b", DEPOSITED, ACCOUNT))).block(TIMEOUT);
    }

    @AfterEach
    void drop_the_second_database_and_close_the_client() {
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        client.close();
    }

    @Test
    void reads_the_events_of_the_route_in_force_when_the_read_is_subscribed_to_and_again_of_the_route_in_force_when_the_same_read_is_subscribed_to_once_more() {
        databaseFactory.routeTo(databaseA);
        Mono<DcbEventStream> read = store.read(BOUNDARY);

        databaseFactory.routeTo(databaseB);
        List<String> subscribedToUnderTheSecondRoute = idsOf(read.block(TIMEOUT));
        databaseFactory.routeTo(databaseA);
        List<String> subscribedToUnderTheFirstRoute = idsOf(read.block(TIMEOUT));

        assertThat(subscribedToUnderTheSecondRoute).as("Ids of a read built under the first route and subscribed to under the second").containsExactly("in-b");
        assertThat(subscribedToUnderTheFirstRoute).as("Ids of the same read subscribed to again under the first route").containsExactly("in-a");
    }

    @Test
    void accepts_an_append_under_the_route_the_read_was_subscribed_to_under_with_the_token_of_that_read_when_the_read_was_built_under_another_route() {
        databaseFactory.routeTo(databaseA);
        Mono<DcbEventStream> read = store.read(BOUNDARY);
        databaseFactory.routeTo(databaseB);
        DcbConsistencyToken token = read.block(TIMEOUT).consistencyToken();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("deposited", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))
                .as("An append under the second route with the token of a read that was subscribed to under it")
                .doesNotThrowAnyException();

        assertThat(documentsIn(databaseB, "events")).as("Events in the second database, the one before and the one appended").isEqualTo(2);
        assertThat(documentsIn(databaseA, "events")).as("Events in the first database").isEqualTo(1);
    }

    private static List<String> idsOf(DcbEventStream stream) {
        return stream.events().stream().map(CloudEvent::getId).toList();
    }

    private long documentsIn(String database, String collection) {
        return Mono.from(client.getDatabase(database).getCollection(collection).countDocuments()).block(TIMEOUT);
    }

    private static final class EagerRoutingDatabaseFactory extends SimpleReactiveMongoDatabaseFactory {
        private final MongoClient client;
        private volatile String route;

        EagerRoutingDatabaseFactory(MongoClient client, String route) {
            super(client, route);
            this.client = client;
            this.route = route;
        }

        void routeTo(String database) {
            this.route = database;
        }

        @Override
        public Mono<MongoDatabase> getMongoDatabase() {
            return Mono.just(client.getDatabase(route));
        }
    }
}
