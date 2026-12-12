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
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A token names the database and the event collection the store is configured with, so a template whose
 * {@code prepareCollection} moves a collection of a DCB read or append to another database is refused, rather than
 * read or written under a token that names the first one.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbPreparedNamespaceTest {

    private static final String EVENTS = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Set<String> ALL_THREE = Set.of(EVENTS, DcbMarkerModel.positionCollectionName(EVENTS), DcbMarkerModel.checkpointCollectionName(EVENTS));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private String databaseA;
    private String databaseB;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private ReactorMongoEventStore store;
    private ReactorMongoEventStore storeOfTheFirstDatabase;
    private RedirectingTemplate template;

    @BeforeEach
    void create_an_event_store_on_a_template_that_can_redirect_collections_to_a_second_database_of_the_same_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        databaseA = connectionString.getDatabase();
        databaseB = new ConnectionString(mongoDBContainer.getReplicaSetUrl("prepared-b")).getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, databaseA);
        template = new RedirectingTemplate(databaseFactory, client.getDatabase(databaseB));
        store = new ReactorMongoEventStore(template, config(databaseFactory));
        storeOfTheFirstDatabase = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), config(databaseFactory));
    }

    @AfterEach
    void drop_the_second_database_and_close_the_client() {
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        client.close();
    }

    @Test
    void refuses_a_dcb_read_when_the_template_redirects_only_the_event_collection_to_another_database() {
        appendToTheSecondDatabase("in-b");
        template.redirect(Set.of(EVENTS));

        assertThatThrownBy(() -> store.read(BOUNDARY).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");
    }

    @Test
    void refuses_a_conditional_dcb_append_and_writes_no_event_when_the_template_redirects_only_the_event_collection_to_another_database() {
        DcbConsistencyToken token = storeOfTheFirstDatabase.read(BOUNDARY).block(TIMEOUT).consistencyToken();
        template.redirect(Set.of(EVENTS));

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertNoEventIsHeldByEitherDatabase();
    }

    @Test
    void refuses_an_unconditional_dcb_append_and_writes_no_event_when_the_template_redirects_only_the_event_collection_to_another_database() {
        template.redirect(Set.of(EVENTS));

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertNoEventIsHeldByEitherDatabase();
    }

    @Test
    void refuses_a_dcb_read_when_the_template_redirects_the_events_the_position_counter_and_the_markers_to_another_database() {
        appendToTheSecondDatabase("in-b");
        template.redirect(ALL_THREE);

        assertThatThrownBy(() -> store.read(BOUNDARY).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");
    }

    @Test
    void refuses_a_conditional_dcb_append_and_writes_nothing_when_the_template_redirects_the_events_the_position_counter_and_the_markers_to_another_database() {
        DcbConsistencyToken token = storeOfTheFirstDatabase.read(BOUNDARY).block(TIMEOUT).consistencyToken();
        template.redirect(ALL_THREE);

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertNoEventIsHeldByEitherDatabase();
        assertThat(documentsHeldBy(client.getDatabase(databaseB))).as("Documents in the second database").isZero();
    }

    @Test
    void refuses_an_unconditional_dcb_append_and_writes_nothing_when_the_template_redirects_the_events_the_position_counter_and_the_markers_to_another_database() {
        template.redirect(ALL_THREE);

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertNoEventIsHeldByEitherDatabase();
        assertThat(documentsHeldBy(client.getDatabase(databaseB))).as("Documents in the second database").isZero();
    }

    @Test
    void leaves_the_head_and_the_position_counter_as_they_were_when_an_append_is_refused_because_the_template_redirects_only_the_event_collection_to_another_database() {
        assertARefusedAppendLeavesTheHeadAndTheCounterAsTheyWere(EVENTS);
    }

    @Test
    void leaves_the_head_and_the_position_counter_as_they_were_when_an_append_is_refused_because_the_template_redirects_only_the_markers_to_another_database() {
        assertARefusedAppendLeavesTheHeadAndTheCounterAsTheyWere(DcbMarkerModel.checkpointCollectionName(EVENTS));
    }

    @Test
    void refuses_to_confirm_an_append_when_the_template_has_started_to_redirect_the_event_collection_to_another_database() {
        DcbAppendResult appended = store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        assertThat(store.isConfirmed(appended).block(TIMEOUT)).as("The control of the check below: the append is confirmed before the template redirects the event collection").isTrue();
        template.redirect(Set.of(EVENTS));

        StepVerifier.create(store.isConfirmed(appended))
                .as("Confirmation of an append over a template that moves the event collection to another database")
                .expectErrorSatisfies(error -> assertThat(error).isInstanceOf(IllegalStateException.class).hasMessageContaining(".prepareCollection returns"))
                .verify(TIMEOUT);
    }

    private void assertARefusedAppendLeavesTheHeadAndTheCounterAsTheyWere(String redirectedCollection) {
        storeOfTheFirstDatabase.append(List.of(taggedEventWithId("first", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        long headBefore = store.currentPosition().block(TIMEOUT);
        Document counterBefore = positionCounter();
        template.redirect(Set.of(redirectedCollection));

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertThat(store.currentPosition().block(TIMEOUT)).as("The reported head after the refused append").isEqualTo(headBefore);
        assertThat(positionCounter()).as("The position counter document after the refused append").isEqualTo(counterBefore);
    }

    private Document positionCounter() {
        return Mono.from(client.getDatabase(databaseA).getCollection(DcbMarkerModel.positionCollectionName(EVENTS)).find().first()).block(TIMEOUT);
    }

    private void assertNoEventIsHeldByEitherDatabase() {
        assertThat(Mono.from(client.getDatabase(databaseA).getCollection(EVENTS).countDocuments()).block(TIMEOUT)).as("Events in the first database").isZero();
        assertThat(Mono.from(client.getDatabase(databaseB).getCollection(EVENTS).countDocuments()).block(TIMEOUT)).as("Events in the second database").isZero();
    }

    private static long documentsHeldBy(MongoDatabase database) {
        List<String> names = Flux.from(database.listCollectionNames()).collectList().block(TIMEOUT);
        long documents = 0;
        for (String name : names) {
            documents += Mono.from(database.getCollection(name).countDocuments()).block(TIMEOUT);
        }
        return documents;
    }

    private void appendToTheSecondDatabase(String id) {
        ReactiveMongoDatabaseFactory second = new SimpleReactiveMongoDatabaseFactory(client, databaseB);
        new ReactorMongoEventStore(new ReactiveMongoTemplate(second), config(second)).append(List.of(taggedEventWithId(id, DEPOSITED, ACCOUNT))).block(TIMEOUT);
    }

    private static EventStoreConfig config(ReactiveMongoDatabaseFactory factory) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(factory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static final class RedirectingTemplate extends ReactiveMongoTemplate {
        private final MongoDatabase target;
        private volatile Set<String> redirected = Set.of();

        RedirectingTemplate(ReactiveMongoDatabaseFactory databaseFactory, MongoDatabase target) {
            super(databaseFactory);
            this.target = target;
        }

        void redirect(Set<String> collectionNames) {
            this.redirected = collectionNames;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            String name = collection.getNamespace().getCollectionName();
            return redirected.contains(name) ? target.getCollection(name) : super.prepareCollection(collection);
        }
    }
}
