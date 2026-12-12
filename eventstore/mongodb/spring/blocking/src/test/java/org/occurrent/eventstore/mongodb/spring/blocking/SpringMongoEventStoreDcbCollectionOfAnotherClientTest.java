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

import com.mongodb.ClientSessionOptions;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.cloudevents.CloudEvent;
import org.aopalliance.intercept.MethodInterceptor;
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
import org.springframework.aop.support.NameMatchMethodPointcutAdvisor;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.SessionSynchronization;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * The store takes its collections from its own database and copies on only the settings of what the template's
 * {@code prepareCollection} answers. A template that answers with a collection of a second client, in the same database
 * and under the same name, therefore moves no read, append or confirmation to the second client, which receives no command.
 * That holds for a read that can't start a session too. A factory that gives one append a session of another client than
 * its database is not followed either. The driver refuses the command and the store surfaces the refusal.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbCollectionOfAnotherClientTest {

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
    private MongoDatabaseFactory databaseFactory;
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
        databaseFactory = new SimpleMongoClientDatabaseFactory(client, database);
    }

    @AfterEach
    void close_both_clients() {
        otherClient.close();
        client.close();
    }

    @Test
    void runs_an_append_on_the_stores_client_when_the_template_answers_the_event_collection_with_one_of_another_client_and_sends_that_client_no_command() {
        OtherClientTemplate template = new OtherClientTemplate(databaseFactory, otherClient.getDatabase(database));
        SpringMongoEventStore store = new SpringMongoEventStore(template, config(new MongoTransactionManager(databaseFactory)));
        template.answerWithTheOtherClient(Set.of(EVENTS));
        commandsOfTheOtherClient.clear();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)))).as("Refusal of the append").doesNotThrowAnyException();

        assertThat(idsReadThroughTheStoresClient()).as("Events read back through the store's client").containsExactly("x");
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void runs_an_append_on_the_stores_client_when_the_template_answers_the_marker_collection_with_one_of_another_client_and_sends_that_client_no_command() {
        OtherClientTemplate template = new OtherClientTemplate(databaseFactory, otherClient.getDatabase(database));
        SpringMongoEventStore store = new SpringMongoEventStore(template, config(new MongoTransactionManager(databaseFactory)));
        template.answerWithTheOtherClient(Set.of(DcbMarkerModel.checkpointCollectionName(EVENTS)));
        commandsOfTheOtherClient.clear();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)))).as("Refusal of the append").doesNotThrowAnyException();

        assertThat(idsReadThroughTheStoresClient()).as("Events read back through the store's client").containsExactly("x");
        assertThat(client.getDatabase(database).getCollection(DcbMarkerModel.checkpointCollectionName(EVENTS)).countDocuments())
                .as("Markers the append wrote through the store's client").isPositive();
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void reads_from_the_stores_client_when_no_session_can_start_and_the_template_answers_the_collections_with_ones_of_another_client_and_sends_that_client_no_command() {
        SessionFailingFactory failingFactory = new SessionFailingFactory(client, database);
        OtherClientTemplate template = new OtherClientTemplate(failingFactory, otherClient.getDatabase(database));
        SpringMongoEventStore store = new SpringMongoEventStore(template, config(new MongoTransactionManager(failingFactory)));
        store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)));
        failingFactory.failSessions();
        template.answerWithTheOtherClient(Set.of(EVENTS, DcbMarkerModel.checkpointCollectionName(EVENTS), DcbMarkerModel.positionCollectionName(EVENTS)));
        commandsOfTheOtherClient.clear();

        assertThatCode(() -> store.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId).toList()).as("Refusal of the read").doesNotThrowAnyException();
        List<String> ids = store.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId).toList();

        assertThat(ids).containsExactly("x");
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void reads_the_head_of_a_position_ordered_read_in_a_transaction_from_the_stores_client_when_the_template_answers_the_position_counter_with_one_of_another_client_and_sends_that_client_no_command() {
        newStore(databaseFactory).append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)));
        try (ClientSession session = client.startSession()) {
            MongoDatabaseFactory boundToSession = databaseFactory.withSession(session);
            OtherClientTemplate template = new OtherClientTemplate(boundToSession, otherClient.getDatabase(database));
            SpringMongoEventStore storeOnBoundTemplate = new SpringMongoEventStore(template, config(new MongoTransactionManager(boundToSession, SNAPSHOT_AND_MAJORITY)));
            template.setSessionSynchronization(SessionSynchronization.NEVER);
            session.startTransaction(SNAPSHOT_AND_MAJORITY);
            try {
                template.answerWithTheOtherClient(Set.of(DcbMarkerModel.positionCollectionName(EVENTS)));
                commandsOfTheOtherClient.clear();

                assertThatCode(() -> {
                    try (Stream<CloudEvent> events = storeOnBoundTemplate.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
                        events.toList();
                    }
                }).as("Refusal of the read").doesNotThrowAnyException();
                List<String> ids;
                try (Stream<CloudEvent> events = storeOnBoundTemplate.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
                    ids = events.map(CloudEvent::getId).toList();
                }

                assertThat(ids).containsExactly("x");
                assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
            } finally {
                session.abortTransaction();
            }
        }
    }

    @Test
    void confirms_an_append_through_the_stores_client_when_the_template_answers_the_event_collection_with_one_of_another_client_and_sends_that_client_no_command() {
        OtherClientTemplate template = new OtherClientTemplate(databaseFactory, otherClient.getDatabase(database));
        SpringMongoEventStore store = new SpringMongoEventStore(template, config(new MongoTransactionManager(databaseFactory)));
        DcbAppendResult appended = store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)));
        assertThat(store.isConfirmed(appended)).as("The control of the check below: the append is confirmed before the template answers with the other client").isTrue();
        template.answerWithTheOtherClient(Set.of(EVENTS));
        commandsOfTheOtherClient.clear();

        boolean confirmed = store.isConfirmed(appended);

        assertThat(confirmed).as("The append is read through the store's own collection, so a hook that answers with the other client's changes nothing").isTrue();
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void reads_without_a_session_through_a_class_proxy_of_a_plain_template_when_no_session_can_start() {
        SessionFailingFactory failingFactory = new SessionFailingFactory(client, database);
        MongoTemplate proxied = classProxyOf(new MongoTemplate(failingFactory));
        SpringMongoEventStore store = new SpringMongoEventStore(proxied, config(new MongoTransactionManager(failingFactory)));
        store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)));
        failingFactory.failSessions();

        assertThatCode(() -> store.read(DcbCriteria.all()))
                .as("A read through a class proxy of a plain template when no session can start")
                .doesNotThrowAnyException();
        List<String> ids = store.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId).toList();

        assertThat(ids).containsExactly("x");
    }

    @Test
    void reads_from_the_stores_client_through_a_class_proxy_of_an_overriding_template_when_no_session_can_start_and_sends_the_second_client_no_command() {
        SessionFailingFactory failingFactory = new SessionFailingFactory(client, database);
        OtherClientTemplate target = new OtherClientTemplate(failingFactory, otherClient.getDatabase(database));
        MongoTemplate proxied = classProxyOf(target);
        SpringMongoEventStore store = new SpringMongoEventStore(proxied, config(new MongoTransactionManager(failingFactory)));
        store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)));
        failingFactory.failSessions();
        target.answerWithTheOtherClient(Set.of(EVENTS, DcbMarkerModel.checkpointCollectionName(EVENTS), DcbMarkerModel.positionCollectionName(EVENTS)));
        commandsOfTheOtherClient.clear();

        assertThatCode(() -> store.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId).toList()).as("Refusal of the read").doesNotThrowAnyException();
        List<String> ids = store.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId).toList();

        assertThat(ids).containsExactly("x");
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void reads_from_the_stores_client_through_a_class_proxy_of_a_plain_template_whose_advice_answers_the_collections_with_ones_of_another_client_when_no_session_can_start() {
        SessionFailingFactory failingFactory = new SessionFailingFactory(client, database);
        AtomicBoolean answeringWithTheOtherClient = new AtomicBoolean();
        AtomicInteger answered = new AtomicInteger();
        MongoTemplate proxied = classProxyOf(new MongoTemplate(failingFactory), prepareCollectionAnswering(answeringWithTheOtherClient, answered));
        SpringMongoEventStore store = new SpringMongoEventStore(proxied, config(new MongoTransactionManager(failingFactory)));
        store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT)));
        failingFactory.failSessions();
        answeringWithTheOtherClient.set(true);
        commandsOfTheOtherClient.clear();

        List<String> ids = store.read(DcbCriteria.all()).events().stream().map(CloudEvent::getId).toList();

        assertThat(ids).containsExactly("x");
        assertThat(answered).as("The control: collections the advice answered with ones of the second client").hasPositiveValue();
        assertThat(commandsOfTheOtherClient).as("Commands started by the second client").isEmpty();
    }

    @Test
    void refuses_an_append_whose_transaction_gets_a_session_of_another_client_than_its_database_and_stores_nothing_through_the_second_client() {
        SessionsSplitAcrossClientsFactory splitFactory = new SessionsSplitAcrossClientsFactory(client, otherClient, database);
        OtherClientTemplate template = new OtherClientTemplate(splitFactory, otherClient.getDatabase(database));
        SpringMongoEventStore store = new SpringMongoEventStore(template, config(new MongoTransactionManager(splitFactory)));
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT)));
        template.answerWithTheOtherClient(Set.of(EVENTS, DcbMarkerModel.checkpointCollectionName(EVENTS)));
        splitFactory.giveTheTransactionASessionOfTheOtherClient();
        commandsOfTheOtherClient.clear();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("x", DEPOSITED, ACCOUNT))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("gives one DCB command a session of another MongoClient than its database");

        assertThat(commandsOfTheOtherClient).as("Writes started by the second client").doesNotContain("insert", "update", "findAndModify");
        assertThat(idsReadThroughTheStoresClient()).as("Events stored").containsExactly("seed");
    }

    private List<String> idsReadThroughTheStoresClient() {
        return newStore(databaseFactory).read(DcbCriteria.all()).events().stream().map(CloudEvent::getId).toList();
    }

    private static SpringMongoEventStore newStore(MongoDatabaseFactory factory) {
        return new SpringMongoEventStore(new MongoTemplate(factory), config(new MongoTransactionManager(factory)));
    }

    private MethodInterceptor prepareCollectionAnswering(AtomicBoolean answeringWithTheOtherClient, AtomicInteger answered) {
        return invocation -> {
            Object prepared = invocation.proceed();
            if (!answeringWithTheOtherClient.get()) {
                return prepared;
            }
            answered.incrementAndGet();
            String name = ((MongoCollection<?>) prepared).getNamespace().getCollectionName();
            return otherClient.getDatabase(database).getCollection(name);
        };
    }

    private static MongoTemplate classProxyOf(MongoTemplate target) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        return (MongoTemplate) factory.getProxy();
    }

    private static MongoTemplate classProxyOf(MongoTemplate target, MethodInterceptor onPrepareCollection) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        NameMatchMethodPointcutAdvisor advisor = new NameMatchMethodPointcutAdvisor(onPrepareCollection);
        advisor.setMappedName("prepareCollection");
        factory.addAdvisor(advisor);
        return (MongoTemplate) factory.getProxy();
    }

    private static EventStoreConfig config(MongoTransactionManager transactionManager) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static class OtherClientTemplate extends MongoTemplate {
        private final MongoDatabase sameDatabaseOfTheOtherClient;
        private volatile Set<String> answeredWithTheOtherClient = Set.of();

        OtherClientTemplate(MongoDatabaseFactory databaseFactory, MongoDatabase sameDatabaseOfTheOtherClient) {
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

    private static final class SessionFailingFactory extends SimpleMongoClientDatabaseFactory {
        private final AtomicBoolean failing = new AtomicBoolean();

        SessionFailingFactory(MongoClient client, String database) {
            super(client, database);
        }

        void failSessions() {
            failing.set(true);
        }

        @Override
        public ClientSession getSession(ClientSessionOptions options) {
            if (failing.get()) {
                throw new IllegalStateException("No session can start");
            }
            return super.getSession(options);
        }
    }

    private static final class SessionsSplitAcrossClientsFactory extends SimpleMongoClientDatabaseFactory {
        private final MongoClient otherClient;
        private final AtomicInteger sessionsRequested = new AtomicInteger();
        private volatile boolean splitting;

        SessionsSplitAcrossClientsFactory(MongoClient client, MongoClient otherClient, String database) {
            super(client, database);
            this.otherClient = otherClient;
        }

        void giveTheTransactionASessionOfTheOtherClient() {
            sessionsRequested.set(0);
            splitting = true;
        }

        @Override
        public ClientSession getSession(ClientSessionOptions options) {
            // The first session an append requests is for its position reservation, the second is for its transaction
            if (splitting && sessionsRequested.incrementAndGet() > 1) {
                return otherClient.startSession(options);
            }
            return super.getSession(options);
        }
    }
}
