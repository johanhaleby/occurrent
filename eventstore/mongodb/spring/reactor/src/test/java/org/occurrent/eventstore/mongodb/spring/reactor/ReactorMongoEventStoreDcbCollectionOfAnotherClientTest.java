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

import com.mongodb.ClientSessionOptions;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.SessionSynchronization;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * The driver refuses a command whose session comes from another client than its collection. A template whose
 * {@code prepareCollection} answers with a collection of a second client, in the same database and under the same name,
 * passes the check of the namespace. The store refuses it where the driver does and sends nothing through the second client.
 * A read that can't start a session is refused too.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbCollectionOfAnotherClientTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final TransactionOptions SNAPSHOT_AND_MAJORITY = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build();

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final Queue<String> commandsOfTheOtherClient = new ConcurrentLinkedQueue<>();
    private MongoClient client;
    private MongoClient otherClient;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client_and_a_second_client_to_the_same_deployment_that_records_the_commands_it_starts() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        CommandListener recorder = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                commandsOfTheOtherClient.add(event.getCommandName());
            }
        };
        otherClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(recorder).build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
    }

    @AfterEach
    void close_both_clients() {
        otherClient.close();
        client.close();
    }

    @Test
    void refuses_an_append_when_the_template_answers_the_event_collection_with_one_of_another_client_and_sends_that_client_no_command() {
        OtherClientTemplate template = new OtherClientTemplate(databaseFactory, otherClient.getDatabase(database));
        ReactorMongoEventStore store = new ReactorMongoEventStore(template, config(new ReactiveMongoTransactionManager(databaseFactory)));
        template.answerWithTheOtherClient(Set.of(EVENTS));
        commandsOfTheOtherClient.clear();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("another MongoClient");

        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void refuses_an_append_when_the_template_answers_the_marker_collection_with_one_of_another_client_and_sends_that_client_no_command() {
        OtherClientTemplate template = new OtherClientTemplate(databaseFactory, otherClient.getDatabase(database));
        ReactorMongoEventStore store = new ReactorMongoEventStore(template, config(new ReactiveMongoTransactionManager(databaseFactory)));
        template.answerWithTheOtherClient(Set.of(DcbMarkerModel.checkpointCollectionName(EVENTS)));
        commandsOfTheOtherClient.clear();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("another MongoClient");

        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void refuses_a_read_when_no_session_can_start_and_the_template_answers_the_collections_with_ones_of_another_client_and_sends_that_client_no_command() {
        SessionFailingFactory failingFactory = new SessionFailingFactory(client, database);
        OtherClientTemplate template = new OtherClientTemplate(failingFactory, otherClient.getDatabase(database));
        ReactorMongoEventStore store = new ReactorMongoEventStore(template, config(new ReactiveMongoTransactionManager(failingFactory)));
        store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        failingFactory.failSessions();
        template.answerWithTheOtherClient(Set.of(EVENTS, DcbMarkerModel.checkpointCollectionName(EVENTS), DcbMarkerModel.positionCollectionName(EVENTS)));
        commandsOfTheOtherClient.clear();

        assertThatThrownBy(() -> store.read(DcbCriteria.all()).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no session could start");

        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void refuses_the_head_read_of_a_position_ordered_read_in_a_transaction_when_the_template_answers_the_position_counter_with_one_of_another_client_and_sends_that_client_no_command() {
        try (ClientSession session = databaseFactory.getSession(ClientSessionOptions.builder().build()).block(TIMEOUT)) {
            ReactiveMongoDatabaseFactory boundToSession = databaseFactory.withSession(session);
            OtherClientTemplate template = new OtherClientTemplate(boundToSession, otherClient.getDatabase(database));
            ReactorMongoEventStore storeOnBoundTemplate = new ReactorMongoEventStore(template, config(new ReactiveMongoTransactionManager(boundToSession, SNAPSHOT_AND_MAJORITY)));
            template.setSessionSynchronization(SessionSynchronization.NEVER);
            session.startTransaction(SNAPSHOT_AND_MAJORITY);
            try {
                template.answerWithTheOtherClient(Set.of(DcbMarkerModel.positionCollectionName(EVENTS)));
                commandsOfTheOtherClient.clear();

                assertThatThrownBy(() -> storeOnBoundTemplate.readInPositionOrder(Filter.all(), PositionRange.fromBeginning()).collectList().block(TIMEOUT))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("another MongoClient");

                assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
            } finally {
                Mono.from(session.abortTransaction()).block(TIMEOUT);
            }
        }
    }

    @Test
    void does_not_confirm_an_append_when_the_template_answers_the_event_collection_with_one_of_another_client_and_sends_that_client_no_command() {
        OtherClientTemplate template = new OtherClientTemplate(databaseFactory, otherClient.getDatabase(database));
        ReactorMongoEventStore store = new ReactorMongoEventStore(template, config(new ReactiveMongoTransactionManager(databaseFactory)));
        DcbAppendResult appended = store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        assertThat(store.isConfirmed(appended).block(TIMEOUT)).as("The control of the check below: the append is confirmed before the template answers with the other client").isTrue();
        template.answerWithTheOtherClient(Set.of(EVENTS));
        commandsOfTheOtherClient.clear();

        Boolean confirmed = store.isConfirmed(appended).block(TIMEOUT);

        assertThat(confirmed).as("The append can't be read through a collection of another client, so it counts as unconfirmed").isFalse();
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void reads_without_a_session_through_a_class_proxy_of_a_plain_template_when_no_session_can_start() {
        SessionFailingFactory failingFactory = new SessionFailingFactory(client, database);
        ReactiveMongoTemplate proxied = classProxyOf(new ReactiveMongoTemplate(failingFactory));
        ReactorMongoEventStore store = new ReactorMongoEventStore(proxied, config(new ReactiveMongoTransactionManager(failingFactory)));
        store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        failingFactory.failSessions();

        assertThatCode(() -> store.read(DcbCriteria.all()).block(TIMEOUT))
                .as("A read through a class proxy of a plain template when no session can start")
                .doesNotThrowAnyException();
        List<String> ids = store.read(DcbCriteria.all()).block(TIMEOUT).events().stream().map(CloudEvent::getId).toList();

        assertThat(ids).containsExactly("x");
    }

    @Test
    void refuses_a_read_through_a_class_proxy_of_an_overriding_template_when_no_session_can_start() {
        SessionFailingFactory failingFactory = new SessionFailingFactory(client, database);
        ReactiveMongoTemplate proxied = classProxyOf(new OtherClientTemplate(failingFactory, otherClient.getDatabase(database)));
        ReactorMongoEventStore store = new ReactorMongoEventStore(proxied, config(new ReactiveMongoTransactionManager(failingFactory)));
        store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))).block(TIMEOUT);
        failingFactory.failSessions();

        assertThatThrownBy(() -> store.read(DcbCriteria.all()).block(TIMEOUT))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no session could start");
    }

    private static ReactiveMongoTemplate classProxyOf(ReactiveMongoTemplate target) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        return (ReactiveMongoTemplate) factory.getProxy();
    }

    private static EventStoreConfig config(ReactiveMongoTransactionManager transactionManager) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static class OtherClientTemplate extends ReactiveMongoTemplate {
        private final MongoDatabase sameDatabaseOfTheOtherClient;
        private volatile Set<String> answeredWithTheOtherClient = Set.of();

        OtherClientTemplate(ReactiveMongoDatabaseFactory databaseFactory, MongoDatabase sameDatabaseOfTheOtherClient) {
            super(databaseFactory);
            this.sameDatabaseOfTheOtherClient = sameDatabaseOfTheOtherClient;
        }

        void answerWithTheOtherClient(Set<String> collectionNames) {
            this.answeredWithTheOtherClient = collectionNames;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            String name = collection.getNamespace().getCollectionName();
            return answeredWithTheOtherClient.contains(name) ? sameDatabaseOfTheOtherClient.getCollection(name) : super.prepareCollection(collection);
        }
    }

    private static final class SessionFailingFactory extends SimpleReactiveMongoDatabaseFactory {
        private final AtomicBoolean failing = new AtomicBoolean();

        SessionFailingFactory(MongoClient client, String database) {
            super(client, database);
        }

        void failSessions() {
            failing.set(true);
        }

        @Override
        public Mono<ClientSession> getSession(ClientSessionOptions options) {
            return Mono.defer(() -> failing.get() ? Mono.error(new IllegalStateException("No session can start")) : super.getSession(options));
        }
    }
}
