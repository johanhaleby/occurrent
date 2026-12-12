/*
 *
 *  Copyright 2026 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 */

package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.ClientSessionOptions;
import com.mongodb.ConnectionString;
import com.mongodb.MongoException;
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.Tag;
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

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;

/**
 * A DCB read of the reactor store that cannot start a session reads without one, and the token it hands out is
 * refused by every conditional append.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbSessionlessReadTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String EVENTS = "events";
    private static final String ACCOUNT_A = "account:a1";
    private static final DcbCriteria BOUNDARY_A = DcbCriteria.tags(Tag.parse(ACCOUNT_A));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private String databaseName;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".sessionlessread");
        mongoClient = MongoClients.create(connectionString);
        databaseName = requireNonNull(connectionString.getDatabase());
    }

    @AfterEach
    void close_mongo_client() {
        mongoClient.close();
    }

    @Test
    void refuses_every_conditional_append_with_the_token_of_a_read_that_ran_without_a_session() {
        AtomicBoolean failing = new AtomicBoolean();
        SimpleReactiveMongoDatabaseFactory injecting = new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName) {
            @Override
            public Mono<ClientSession> getSession(ClientSessionOptions options) {
                return failing.get() ? Mono.error(new MongoException("injected failure to start a session")) : super.getSession(options);
            }
        };
        ReactorMongoEventStore store = new ReactorMongoEventStore(new ReactiveMongoTemplate(injecting), new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(injecting))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build());
        store.append(List.of(taggedEvent("seeded"))).block();
        failing.set(true);

        DcbEventStream read = store.read(BOUNDARY_A).block();
        DcbConsistencyToken token = read.consistencyToken();
        failing.set(false);
        long positionBefore = store.read(DcbCriteria.all()).block().lastSequencePosition();

        assertThat(read.events()).as("events of the read without a session").extracting(CloudEvent::getId).containsExactly("seeded");
        assertThatThrownBy(() -> store.append(List.of(taggedEvent("refused")), failIfEventsMatch(token)).block())
                .as("conditional append with the token of a read without a session, after sessions start again")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("couldn't start a session");
        DcbEventStream afterwards = store.read(DcbCriteria.all()).block();
        assertThat(afterwards.events()).as("events after the refused append").extracting(CloudEvent::getId).containsExactly("seeded");
        assertThat(afterwards.lastSequencePosition()).as("position counter after the refused append").isEqualTo(positionBefore);
    }

    @Test
    void reads_without_a_session_when_the_factory_throws_instead_of_returning_a_failed_publisher_and_refuses_every_conditional_append_with_the_token() {
        AtomicBoolean throwing = new AtomicBoolean();
        SimpleReactiveMongoDatabaseFactory injecting = new SimpleReactiveMongoDatabaseFactory(mongoClient, databaseName) {
            @Override
            public Mono<ClientSession> getSession(ClientSessionOptions options) {
                if (throwing.get()) {
                    throw new IllegalStateException("injected synchronous failure to start a session");
                }
                return super.getSession(options);
            }
        };
        ReactorMongoEventStore store = new ReactorMongoEventStore(new ReactiveMongoTemplate(injecting), new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(injecting))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build());
        store.append(List.of(taggedEvent("seeded"))).block();
        throwing.set(true);

        AtomicReference<DcbEventStream> readWhileThrowing = new AtomicReference<>();
        assertThatCode(() -> readWhileThrowing.set(store.read(BOUNDARY_A).block()))
                .as("read when the factory throws on a session instead of returning a failed publisher")
                .doesNotThrowAnyException();
        DcbEventStream read = readWhileThrowing.get();
        DcbConsistencyToken token = read.consistencyToken();
        throwing.set(false);
        long positionBefore = store.read(DcbCriteria.all()).block().lastSequencePosition();

        assertThat(read.events()).as("events of the read when the factory throws on a session").extracting(CloudEvent::getId).containsExactly("seeded");
        assertThatThrownBy(() -> store.append(List.of(taggedEvent("refused")), failIfEventsMatch(token)).block())
                .as("conditional append with the token of a read whose session the factory failed to start by throwing, after sessions start again")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("couldn't start a session");
        DcbEventStream afterwards = store.read(DcbCriteria.all()).block();
        assertThat(afterwards.events()).as("events after the refused append").extracting(CloudEvent::getId).containsExactly("seeded");
        assertThat(afterwards.lastSequencePosition()).as("position counter after the refused append").isEqualTo(positionBefore);
    }

    private static CloudEvent taggedEvent(String id) {
        return DcbCloudEvents.withTags(CloudEventBuilder.v1()
                .withId(id)
                .withSource(SOURCE)
                .withType("Deposited")
                .withTime(OffsetDateTime.now())
                .withData("{}".getBytes(UTF_8))
                .build(), List.of(Tag.parse(ACCOUNT_A)));
    }
}
