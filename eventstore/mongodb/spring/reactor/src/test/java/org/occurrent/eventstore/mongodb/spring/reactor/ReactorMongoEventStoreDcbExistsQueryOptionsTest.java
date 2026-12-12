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
import com.mongodb.client.model.Indexes;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.reactivestreams.Publisher;
import org.springframework.data.geo.Point;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.core.query.Criteria;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB exists on the reactor store runs the query options function of the store as a find, so a predicate that only a
 * find accepts, such as {@code $nearSphere} on a geo indexed field, can be part of it. A count refuses such a predicate.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbExistsQueryOptionsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";
    private static final String LOCATION = "location";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void a_dcb_exists_answers_true_when_the_query_options_add_a_near_sphere_predicate_on_a_geo_indexed_field_of_a_stored_event() {
        AtomicBoolean nearThePoint = new AtomicBoolean();
        ReactorMongoEventStore store = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .queryOptions(query -> nearThePoint.get() ? query.addCriteria(Criteria.where(LOCATION).nearSphere(new Point(0, 0))) : query)
                .build());
        store.append(List.of(taggedEventWithId("e1", "Deposited", "account:a1"))).block(TIMEOUT);
        block(client.getDatabase(database).getCollection(EVENTS).updateMany(new Document(), new Document("$set", new Document(LOCATION, new Document("type", "Point").append("coordinates", List.of(0.0, 0.0))))));
        block(client.getDatabase(database).getCollection(EVENTS).createIndex(Indexes.geo2dsphere(LOCATION)));

        nearThePoint.set(true);

        AtomicReference<Boolean> exists = new AtomicReference<>();
        Throwable failure = catchThrowable(() -> exists.set(store.exists(DcbCriteria.all(), DcbReadOptions.fromBeginning()).block(TIMEOUT)));

        assertThat(failure).as("Error raised by exists, when the query options require an event to be near a point").isNull();
        assertThat(exists.get()).as("Whether an event matches, when the query options require it to be near a point").isTrue();
    }

    private static <T> T block(Publisher<T> publisher) {
        return Mono.from(publisher).block(TIMEOUT);
    }
}
