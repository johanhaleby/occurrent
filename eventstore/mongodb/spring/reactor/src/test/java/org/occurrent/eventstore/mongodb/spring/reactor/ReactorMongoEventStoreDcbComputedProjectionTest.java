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
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoExpression;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB read applies the store's query options to the query of its events, and a projection those options add with a
 * computed field reaches the server as the expression it holds, the way a find through the template sends it.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbComputedProjectionTest {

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
    private ReactorMongoEventStore store;

    @BeforeEach
    void create_an_event_store_whose_query_options_project_a_computed_field_and_seed_an_event_through_one_that_does_not() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        SimpleReactiveMongoDatabaseFactory databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, connectionString.getDatabase());
        ReactiveMongoTemplate template = new ReactiveMongoTemplate(databaseFactory);
        EventStoreConfig plain = config(new ReactiveMongoTransactionManager(databaseFactory)).build();
        new ReactorMongoEventStore(template, plain).append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        store = new ReactorMongoEventStore(template, config(new ReactiveMongoTransactionManager(databaseFactory))
                .queryOptions(query -> {
                    // The projection keeps every field of the stored event the read maps back to a CloudEvent
                    query.fields().include("specversion", "id", "source", "type", "time", "subject", "datacontenttype", "data", "streamid", "streamversion", "position", "dcbtags")
                            .project(MongoExpression.create("{ '$toUpper': '$type' }")).as("uppertype");
                    return query;
                }).build());
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void reads_the_events_with_the_value_of_a_computed_projection_field_when_the_query_options_of_the_store_project_it() {
        AtomicReference<List<CloudEvent>> events = new AtomicReference<>();

        assertThatCode(() -> events.set(store.read(BOUNDARY).block(TIMEOUT).events()))
                .as("A DCB read whose query options project a computed field")
                .doesNotThrowAnyException();

        assertThat(events.get()).extracting(CloudEvent::getId).as("Ids a read returns").containsExactly("seed");
        assertThat(events.get()).extracting(event -> event.getExtension("uppertype")).as("Value of the computed field, evaluated by the server").containsExactly("DEPOSITED");
    }

    private static EventStoreConfig.Builder config(ReactiveMongoTransactionManager transactionManager) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB);
    }
}
