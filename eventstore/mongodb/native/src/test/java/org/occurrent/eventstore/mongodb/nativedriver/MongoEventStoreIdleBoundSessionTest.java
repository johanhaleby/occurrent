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
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.DuplicateCloudEventException;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A write or DCB append in a session bound with {@link ClientSessionHolder} that has no active transaction
 * stores all of its events or none of them. A bound session with an active transaction is the caller's to commit or abort.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreIdleBoundSessionTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String EVENTS = "events";
    private static final String STREAM_ID = "stream";
    private static final String ACCOUNT = "account:a1";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private MongoDatabase database;
    private MongoEventStore eventStore;

    @BeforeEach
    void create_mongo_native_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".idleboundsession");
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        eventStore = new MongoEventStore(mongoClient, database.getName(), EVENTS, new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build());
    }

    @AfterEach
    void unbind_and_close() {
        ClientSessionHolder.remove();
        mongoClient.close();
    }

    @Test
    void a_write_that_fails_on_its_second_event_in_an_idle_bound_session_stores_none_of_its_events() {
        eventStore.write(STREAM_ID, List.of(event("original")));

        try (ClientSession session = mongoClient.startSession()) {
            ClientSessionHolder.set(session);
            try {
                assertThatThrownBy(() -> eventStore.write(STREAM_ID, List.of(event("new"), event("original"))))
                        .as("the write of a new event followed by a duplicate of a stored event")
                        .isInstanceOf(DuplicateCloudEventException.class);
            } finally {
                ClientSessionHolder.remove();
            }
        }

        var stream = eventStore.read(STREAM_ID);
        assertThat(stream.version()).as("the version of the stream after the failed write").isEqualTo(1L);
        assertThat(stream.events().map(CloudEvent::getId).toList()).as("the ids of the events in the stream after the failed write").containsExactly("original");
    }

    @Test
    void a_dcb_append_that_fails_on_its_event_insert_in_an_idle_bound_session_leaves_the_markers_unchanged() {
        eventStore.append(List.of(taggedEvent("original", ACCOUNT)));
        List<Document> markersBefore = documentsIn(DcbMarkerModel.checkpointCollectionName(EVENTS));
        long eventsBefore = database.getCollection(EVENTS).countDocuments();
        assertThat(markersBefore).as("the marker documents after the first append").isNotEmpty();

        try (ClientSession session = mongoClient.startSession()) {
            ClientSessionHolder.set(session);
            try {
                assertThatThrownBy(() -> eventStore.append(List.of(taggedEvent("original", ACCOUNT))))
                        .as("the append of a duplicate of a stored event")
                        .isInstanceOf(DuplicateCloudEventException.class);
            } finally {
                ClientSessionHolder.remove();
            }
        }

        assertThat(documentsIn(DcbMarkerModel.checkpointCollectionName(EVENTS))).as("the marker documents after the failed append").isEqualTo(markersBefore);
        assertThat(database.getCollection(EVENTS).countDocuments()).as("the number of stored events after the failed append").isEqualTo(eventsBefore);
    }

    @Test
    void a_write_in_a_bound_session_with_an_active_transaction_is_rolled_back_when_the_caller_aborts() {
        try (ClientSession session = mongoClient.startSession()) {
            session.startTransaction();
            ClientSessionHolder.set(session);
            try {
                eventStore.write(STREAM_ID, List.of(event("in-transaction")));
            } finally {
                ClientSessionHolder.remove();
                session.abortTransaction();
            }
        }

        var stream = eventStore.read(STREAM_ID);
        assertThat(stream.version()).as("the version of the stream after the caller aborted").isZero();
        assertThat(stream.events().toList()).as("the events in the stream after the caller aborted").isEmpty();
    }

    private List<Document> documentsIn(String collection) {
        return database.getCollection(collection).find().sort(new Document("_id", 1)).into(new ArrayList<>());
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(SOURCE)
                .withType("Deposited")
                .withTime(OffsetDateTime.now())
                .withData("{}".getBytes(UTF_8))
                .build();
    }

    private static CloudEvent taggedEvent(String id, String... tags) {
        return DcbCloudEvents.withTags(event(id), Arrays.stream(tags).map(Tag::parse).toList());
    }
}
