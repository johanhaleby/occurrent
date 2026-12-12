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
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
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
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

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
class SpringMongoEventStoreDcbPreparedNamespaceTest {

    private static final String EVENTS = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));
    private static final Set<String> ALL_THREE = Set.of(EVENTS, DcbMarkerModel.positionCollectionName(EVENTS), DcbMarkerModel.checkpointCollectionName(EVENTS));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private String databaseA;
    private String databaseB;
    private MongoDatabaseFactory databaseFactory;
    private SpringMongoEventStore store;
    private SpringMongoEventStore storeOfTheFirstDatabase;
    private RedirectingTemplate template;

    @BeforeEach
    void create_an_event_store_on_a_template_that_can_redirect_collections_to_a_second_database_of_the_same_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        databaseA = connectionString.getDatabase();
        databaseB = new ConnectionString(mongoDBContainer.getReplicaSetUrl("prepared-b")).getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        client.getDatabase(databaseB).drop();
        databaseFactory = new SimpleMongoClientDatabaseFactory(client, databaseA);
        template = new RedirectingTemplate(databaseFactory, client.getDatabase(databaseB));
        store = new SpringMongoEventStore(template, config(databaseFactory));
        storeOfTheFirstDatabase = new SpringMongoEventStore(new MongoTemplate(databaseFactory), config(databaseFactory));
    }

    @AfterEach
    void drop_the_second_database_and_close_the_client() {
        client.getDatabase(databaseB).drop();
        client.close();
    }

    @Test
    void refuses_a_dcb_read_when_the_template_redirects_only_the_event_collection_to_another_database() {
        appendToTheSecondDatabase("in-b");
        template.redirect(Set.of(EVENTS));

        assertThatThrownBy(() -> store.read(BOUNDARY).events())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");
    }

    @Test
    void refuses_a_conditional_dcb_append_and_writes_no_event_when_the_template_redirects_only_the_event_collection_to_another_database() {
        DcbConsistencyToken token = storeOfTheFirstDatabase.read(BOUNDARY).consistencyToken();
        template.redirect(Set.of(EVENTS));

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertNoEventIsHeldByEitherDatabase();
    }

    @Test
    void refuses_an_unconditional_dcb_append_and_writes_no_event_when_the_template_redirects_only_the_event_collection_to_another_database() {
        template.redirect(Set.of(EVENTS));

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertNoEventIsHeldByEitherDatabase();
    }

    @Test
    void refuses_a_dcb_read_when_the_template_redirects_the_events_the_position_counter_and_the_markers_to_another_database() {
        appendToTheSecondDatabase("in-b");
        template.redirect(ALL_THREE);

        assertThatThrownBy(() -> store.read(BOUNDARY).events())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");
    }

    @Test
    void refuses_a_conditional_dcb_append_and_writes_nothing_when_the_template_redirects_the_events_the_position_counter_and_the_markers_to_another_database() {
        DcbConsistencyToken token = storeOfTheFirstDatabase.read(BOUNDARY).consistencyToken();
        template.redirect(ALL_THREE);

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertNoEventIsHeldByEitherDatabase();
        assertThat(documentsHeldBy(client.getDatabase(databaseB))).as("Documents in the second database").isZero();
    }

    @Test
    void refuses_an_unconditional_dcb_append_and_writes_nothing_when_the_template_redirects_the_events_the_position_counter_and_the_markers_to_another_database() {
        template.redirect(ALL_THREE);

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))))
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
        DcbAppendResult appended = store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)));
        assertThat(store.isConfirmed(appended)).as("The control of the check below: the append is confirmed before the template redirects the event collection").isTrue();
        template.redirect(Set.of(EVENTS));

        assertThatThrownBy(() -> store.isConfirmed(appended))
                .as("Confirmation of an append over a template that moves the event collection to another database")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");
    }

    private void assertARefusedAppendLeavesTheHeadAndTheCounterAsTheyWere(String redirectedCollection) {
        storeOfTheFirstDatabase.append(List.of(taggedEventWithId("first", DEPOSITED, ACCOUNT)));
        long headBefore = store.currentPosition();
        Document counterBefore = positionCounter();
        template.redirect(Set.of(redirectedCollection));

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(".prepareCollection returns");

        assertThat(store.currentPosition()).as("The reported head after the refused append").isEqualTo(headBefore);
        assertThat(positionCounter()).as("The position counter document after the refused append").isEqualTo(counterBefore);
    }

    private Document positionCounter() {
        return client.getDatabase(databaseA).getCollection(DcbMarkerModel.positionCollectionName(EVENTS)).find().first();
    }

    private void assertNoEventIsHeldByEitherDatabase() {
        assertThat(client.getDatabase(databaseA).getCollection(EVENTS).countDocuments()).as("Events in the first database").isZero();
        assertThat(client.getDatabase(databaseB).getCollection(EVENTS).countDocuments()).as("Events in the second database").isZero();
    }

    private static long documentsHeldBy(MongoDatabase database) {
        long documents = 0;
        for (String name : database.listCollectionNames()) {
            documents += database.getCollection(name).countDocuments();
        }
        return documents;
    }

    private void appendToTheSecondDatabase(String id) {
        MongoDatabaseFactory second = new SimpleMongoClientDatabaseFactory(client, databaseB);
        new SpringMongoEventStore(new MongoTemplate(second), config(second)).append(List.of(taggedEventWithId(id, DEPOSITED, ACCOUNT)));
    }

    private static EventStoreConfig config(MongoDatabaseFactory factory) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new MongoTransactionManager(factory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static final class RedirectingTemplate extends MongoTemplate {
        private final MongoDatabase target;
        private volatile Set<String> redirected = Set.of();

        RedirectingTemplate(MongoDatabaseFactory databaseFactory, MongoDatabase target) {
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
