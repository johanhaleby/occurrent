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
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEvent;

/**
 * Through a mongos, a conditional append whose markers can't settle the condition queries its events in a snapshot transaction of
 * the store's own, on a session it takes from the database factory (ADR 175). The driver refuses a session of another client than
 * the collections', and that refusal has to reach the caller, rather than count as the append's condition failing.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbSnapshotSessionOfAnotherClientTest {

    private static final String TICKET_SOLD = "TicketSold";
    private static final String CONCERT_RENAMED = "ConcertRenamed";
    private static final String CONCERT_K1 = "concert:k1";
    private static final DcbCriteria TICKETS_OF_K1 = DcbCriteria.type(TICKET_SOLD).tags(tag(CONCERT_K1));

    @Container
    private static final MongoDBContainer mongos =
            new MongoDBContainer(ReplicaSetReadyMongoDBContainer.withDefaultVersion().getDockerImageName())
                    .withSharding()
                    .withEnv("GLIBC_TUNABLES", "glibc.pthread.rseq=1");

    private MongoClient client;
    private MongoClient otherClient;
    private SessionsOfAnotherClientFactory databaseFactory;
    private SpringMongoEventStore store;

    @BeforeEach
    void create_a_store_through_a_mongos_whose_factory_can_answer_with_a_session_of_a_second_client() {
        String database = "snapshot_session_" + UUID.randomUUID().toString().replace("-", "");
        ConnectionString connectionString = new ConnectionString(mongos.getConnectionString());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        otherClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new SessionsOfAnotherClientFactory(client, otherClient, database);
        store = new SpringMongoEventStore(new MongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build());
    }

    @AfterEach
    void close_both_clients() {
        otherClient.close();
        client.close();
    }

    @Test
    void takes_exactly_one_session_inside_the_transaction_of_a_conditional_append_that_the_markers_cant_settle_which_is_the_one_of_the_snapshot() {
        DcbConsistencyToken token = store.read(TICKETS_OF_K1).consistencyToken();
        store.append(List.of(taggedEvent(CONCERT_RENAMED, CONCERT_K1)));

        assertThatCode(() -> store.append(List.of(taggedEvent(TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(token))).doesNotThrowAnyException();

        assertThat(databaseFactory.sessionsRequestedInATransaction()).as("The control of the refusal below: the snapshot is the only session the append requests while its transaction is active").isEqualTo(1);
    }

    @Test
    void surfaces_a_session_of_another_client_for_the_snapshot_of_a_conditional_append_as_a_refusal_not_as_a_failed_condition() {
        DcbConsistencyToken token = store.read(TICKETS_OF_K1).consistencyToken();
        store.append(List.of(taggedEvent(CONCERT_RENAMED, CONCERT_K1)));
        // The reservation and the transaction of the append take their sessions before the transaction is active, so the first
        // session requested while it is active is the snapshot's, which is where the factory starts answering with the other client
        databaseFactory.answerWithTheOtherClientInATransaction();

        assertThatThrownBy(() -> store.append(List.of(taggedEvent(TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(token)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("another MongoClient");
    }

    private static final class SessionsOfAnotherClientFactory extends SimpleMongoClientDatabaseFactory {
        private final MongoClient otherClient;
        private final AtomicInteger sessionsRequestedInATransaction = new AtomicInteger();
        private volatile boolean answeringWithTheOtherClient;

        SessionsOfAnotherClientFactory(MongoClient client, MongoClient otherClient, String database) {
            super(client, database);
            this.otherClient = otherClient;
        }

        void answerWithTheOtherClientInATransaction() {
            this.answeringWithTheOtherClient = true;
        }

        int sessionsRequestedInATransaction() {
            return sessionsRequestedInATransaction.get();
        }

        @Override
        public ClientSession getSession(ClientSessionOptions options) {
            if (TransactionSynchronizationManager.isActualTransactionActive()) {
                sessionsRequestedInATransaction.incrementAndGet();
                if (answeringWithTheOtherClient) {
                    return otherClient.startSession(options);
                }
            }
            return super.getSession(options);
        }
    }
}
