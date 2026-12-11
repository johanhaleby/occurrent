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
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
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
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB read, and a DCB append, take the database from the template's database factory once. Here the factory hands
 * out the database to the first lookup after it was armed and errors on every lookup after that, so neither the read
 * nor the append may ask the factory for the database a second time.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbSecondDatabaseLookupTest {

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
    private OneLookupDatabaseFactory databaseFactory;
    private ReactorMongoEventStore store;
    private String database;

    @BeforeEach
    void create_the_event_store_on_a_factory_that_fails_every_lookup_after_the_first_once_armed() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(connectionString);
        databaseFactory = new OneLookupDatabaseFactory(client, database);
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
        store = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), config);
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT))).block(TIMEOUT);
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void reads_the_events_of_a_boundary_outside_a_transaction_when_the_factory_fails_every_lookup_of_the_database_after_the_first() {
        databaseFactory.arm();

        AtomicReference<List<CloudEvent>> events = new AtomicReference<>();
        assertThatCode(() -> events.set(store.read(BOUNDARY).block(TIMEOUT).events()))
                .as("A read that looks the database up once")
                .doesNotThrowAnyException();

        assertThat(events.get()).extracting(CloudEvent::getId).as("Ids a read returns when it looks the database up once").containsExactly("seed");
    }

    @Test
    void appends_unconditionally_when_the_factory_fails_every_lookup_of_the_database_after_the_first() {
        databaseFactory.arm();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("appended", DEPOSITED, ACCOUNT))).block(TIMEOUT))
                .as("An unconditional append that looks the database up once")
                .doesNotThrowAnyException();

        assertThat(eventIds()).as("Ids of the events in the store after an unconditional append that looks the database up once").containsExactlyInAnyOrder("seed", "appended");
    }

    @Test
    void appends_with_the_token_of_a_read_when_the_factory_fails_every_lookup_of_the_database_after_the_first() {
        databaseFactory.arm();
        AtomicReference<DcbConsistencyToken> token = new AtomicReference<>();
        assertThatCode(() -> token.set(store.read(BOUNDARY).block(TIMEOUT).consistencyToken()))
                .as("A read that looks the database up once")
                .doesNotThrowAnyException();
        databaseFactory.arm();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("appended", DEPOSITED, ACCOUNT)), failIfEventsMatch(token.get())).block(TIMEOUT))
                .as("A conditional append that looks the database up once")
                .doesNotThrowAnyException();

        assertThat(eventIds()).as("Ids of the events in the store after a conditional append that looks the database up once").containsExactlyInAnyOrder("seed", "appended");
    }

    private List<String> eventIds() {
        return Flux.from(client.getDatabase(database).getCollection("events").find()).map(document -> document.getString("id")).collectList().block(TIMEOUT);
    }

    private static final class OneLookupDatabaseFactory extends SimpleReactiveMongoDatabaseFactory {
        private final AtomicInteger lookupsWhenArmed = new AtomicInteger(-1);

        OneLookupDatabaseFactory(MongoClient client, String database) {
            super(client, database);
        }

        void arm() {
            lookupsWhenArmed.set(0);
        }

        @Override
        public Mono<MongoDatabase> getMongoDatabase() {
            return Mono.defer(() -> {
                int lookup = lookupsWhenArmed.get() < 0 ? 0 : lookupsWhenArmed.getAndIncrement();
                return lookup > 0 ? Mono.error(new IllegalStateException("second lookup")) : super.getMongoDatabase();
            });
        }
    }
}
