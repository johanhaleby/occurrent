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

package org.occurrent.eventstore.mongodb.nativedriver;

import com.mongodb.ConnectionString;
import com.mongodb.ClientSessionOptions;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.DuplicateCloudEventException;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.tck.ConformanceEvents.event;
import static org.occurrent.tck.ConformanceEvents.idsOf;

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreWriteInBoundSessionTest {

    private static final String COLLECTION = "events";
    private static final String STREAM_ID = "bound-session-stream";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private String databaseName;
    private MongoEventStore eventStore;

    @BeforeEach
    void create_event_store_with_one_event_already_stored() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".boundsession");
        mongoClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseName = requireNonNull(connectionString.getDatabase());
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        eventStore = new MongoEventStore(mongoClient, databaseName, COLLECTION, config);
        eventStore.write(STREAM_ID, List.of(event("stored", "Happened")));
    }

    @AfterEach
    void close_mongo_client() {
        mongoClient.close();
    }

    @Test
    void a_write_in_a_bound_session_with_no_transaction_throws_DuplicateCloudEventException_when_the_third_event_duplicates_a_stored_event() {
        Throwable thrown = inBoundSessionWithNoTransaction(session ->
                catchThrowable(() -> eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("stored", "Happened")))));

        assertThat(thrown).as("what the write threw").isExactlyInstanceOf(DuplicateCloudEventException.class);
    }

    @Test
    void a_write_in_a_bound_session_with_no_transaction_stores_none_of_its_events_when_the_third_event_duplicates_a_stored_event() {
        inBoundSessionWithNoTransaction(session ->
                catchThrowable(() -> eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("stored", "Happened")))));

        assertThat(idsOf(eventStore.read(STREAM_ID).events())).as("events in the stream after the failed write").containsExactly("stored");
        assertThat(eventsInCollection()).as("events in the collection after the failed write").isEqualTo(1);
    }

    @Test
    void a_write_in_a_bound_session_with_no_transaction_stores_none_of_its_events_when_the_third_event_duplicates_the_first_event_of_the_batch() {
        Throwable thrown = inBoundSessionWithNoTransaction(session ->
                catchThrowable(() -> eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("new-1", "Happened")))));

        assertThat(thrown).as("what the write threw").isExactlyInstanceOf(DuplicateCloudEventException.class);
        assertThat(idsOf(eventStore.read(STREAM_ID).events())).as("events in the stream after the failed write").containsExactly("stored");
        assertThat(eventsInCollection()).as("events in the collection after the failed write").isEqualTo(1);
    }

    @Test
    void a_failed_write_in_a_bound_session_with_no_transaction_leaves_the_session_with_no_active_transaction() {
        boolean transactionActive = inBoundSessionWithNoTransaction(session -> {
            catchThrowable(() -> eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("stored", "Happened"))));
            return session.hasActiveTransaction();
        });

        assertThat(transactionActive).as("session has an active transaction after the failed write").isFalse();
    }

    @Test
    void a_successful_write_in_a_bound_session_with_no_transaction_leaves_the_session_with_no_active_transaction() {
        boolean transactionActive = inBoundSessionWithNoTransaction(session -> {
            eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("new-3", "Happened")));
            return session.hasActiveTransaction();
        });

        assertThat(transactionActive).as("session has an active transaction after the write returned").isFalse();
    }

    @Test
    void a_successful_write_in_a_bound_session_with_no_transaction_is_committed_when_it_returns() {
        inBoundSessionWithNoTransaction(session ->
                eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("new-3", "Happened"))));

        assertThat(idsOf(eventStore.read(STREAM_ID).events())).as("events a read with no session bound sees").containsExactly("stored", "new-1", "new-2", "new-3");
        assertThat(eventsInCollection()).as("events in the collection a read with no session bound counts").isEqualTo(4);
    }

    @Test
    void a_write_in_a_bound_session_with_an_active_transaction_leaves_the_transaction_active_and_uncommitted() {
        boolean transactionActive;
        long eventsOutsideTheTransaction;
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction();
            ClientSessionHolder.set(session);
            try {
                eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("new-3", "Happened")));
                transactionActive = session.hasActiveTransaction();
                eventsOutsideTheTransaction = eventsInCollection();
            } finally {
                ClientSessionHolder.remove();
                if (session.hasActiveTransaction()) {
                    session.abortTransaction();
                }
            }
        }

        assertThat(transactionActive).as("session has an active transaction after the write").isTrue();
        assertThat(eventsOutsideTheTransaction).as("events in the collection that a read outside the transaction counts before it ends").isEqualTo(1);
    }

    @Test
    void a_write_in_a_bound_session_with_an_active_transaction_stores_none_of_its_events_when_the_transaction_is_aborted() {
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction();
            ClientSessionHolder.set(session);
            try {
                eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("new-3", "Happened")));
            } finally {
                ClientSessionHolder.remove();
                session.abortTransaction();
            }
        }

        assertThat(idsOf(eventStore.read(STREAM_ID).events())).as("events in the stream after the transaction was aborted").containsExactly("stored");
        assertThat(eventsInCollection()).as("events in the collection after the transaction was aborted").isEqualTo(1);
    }

    @Test
    void a_write_in_a_bound_session_with_an_active_transaction_stores_its_events_when_the_transaction_is_committed() {
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction();
            ClientSessionHolder.set(session);
            try {
                eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"), event("new-3", "Happened")));
            } finally {
                ClientSessionHolder.remove();
            }
            session.commitTransaction();
        }

        assertThat(idsOf(eventStore.read(STREAM_ID).events())).as("events in the stream after the transaction was committed").containsExactly("stored", "new-1", "new-2", "new-3");
    }

    @Test
    void a_write_in_a_bound_session_with_no_transaction_and_a_secondary_preferred_default_transaction_read_preference_stores_its_events() {
        ClientSessionOptions secondaryPreferredByDefault = ClientSessionOptions.builder()
                .defaultTransactionOptions(TransactionOptions.builder().readPreference(ReadPreference.secondaryPreferred()).build())
                .build();

        try (ClientSession session = mongoClient.startSession(secondaryPreferredByDefault)) {
            ClientSessionHolder.set(session);
            try {
                assertThatCode(() -> eventStore.write(STREAM_ID, List.of(event("new-1", "Happened"), event("new-2", "Happened"))))
                        .as("the write in a session whose default transaction read preference is secondaryPreferred")
                        .doesNotThrowAnyException();
            } finally {
                ClientSessionHolder.remove();
            }
        }

        assertThat(idsOf(eventStore.read(STREAM_ID).events())).as("events a read with no session bound sees").containsExactly("stored", "new-1", "new-2");
    }

    private <T> T inBoundSessionWithNoTransaction(Function<ClientSession, T> body) {
        try (ClientSession session = mongoClient.startSession()) {
            assertThat(session.hasActiveTransaction()).as("session has an active transaction before the write").isFalse();
            ClientSessionHolder.set(session);
            try {
                return body.apply(session);
            } finally {
                ClientSessionHolder.remove();
            }
        }
    }

    private long eventsInCollection() {
        return mongoClient.getDatabase(databaseName).getCollection(COLLECTION).countDocuments();
    }
}
