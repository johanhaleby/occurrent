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
import com.mongodb.reactivestreams.client.ClientSession;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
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
class ReactorMongoEventStoreDcbSnapshotSessionOfAnotherClientTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String TICKET_SOLD = "TicketSold";
    private static final String CONCERT_RENAMED = "ConcertRenamed";

    @Container
    private static final MongoDBContainer mongos =
            new MongoDBContainer(ReplicaSetReadyMongoDBContainer.withDefaultVersion().getDockerImageName())
                    .withSharding()
                    .withEnv("GLIBC_TUNABLES", "glibc.pthread.rseq=1");

    private MongoClient client;
    private MongoClient otherClient;
    private CountingFactory databaseFactory;
    private ReactorMongoEventStore store;

    @BeforeEach
    void create_a_store_through_a_mongos_whose_factory_can_answer_with_a_session_of_a_second_client() {
        String database = "snapshot_session_" + UUID.randomUUID().toString().replace("-", "");
        ConnectionString connectionString = new ConnectionString(mongos.getConnectionString());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        otherClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        databaseFactory = new CountingFactory(client, otherClient, database);
        store = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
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
    void surfaces_a_session_of_another_client_for_the_snapshot_of_a_conditional_append_as_a_refusal_not_as_a_failed_condition() {
        // The reservation, the transaction and the snapshot of the append each take a session from the factory, in that order, and the
        // snapshot is the last one. A reactive append has no thread state to tell the snapshot's request by, so the number of requests
        // an append of this shape makes is counted from one that passes, and the next one is answered with the other client's session
        // on its last request
        int requestsOfAnAppendThroughTheSnapshot = requestsOfAConditionalAppendThroughTheSnapshotOf("concert:k1", false);

        assertThat(requestsOfAnAppendThroughTheSnapshot).as("The control: the append requests a session for its reservation, its transaction and its snapshot").isEqualTo(3);
        assertThatThrownBy(() -> requestsOfAConditionalAppendThroughTheSnapshotOf("concert:k2", true))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("another MongoClient");
    }

    private int requestsOfAConditionalAppendThroughTheSnapshotOf(String concert, boolean lastRequestToTheOtherClient) {
        DcbCriteria tickets = DcbCriteria.type(TICKET_SOLD).tags(tag(concert));
        DcbConsistencyToken token = store.read(tickets).block(TIMEOUT).consistencyToken();
        store.append(List.of(taggedEvent(CONCERT_RENAMED, concert))).block(TIMEOUT);
        int before = databaseFactory.requested();
        if (lastRequestToTheOtherClient) {
            databaseFactory.answerWithTheOtherClientAtRequest(before + 3);
        }
        store.append(List.of(taggedEvent(TICKET_SOLD, concert)), failIfEventsMatch(token)).block(TIMEOUT);
        return databaseFactory.requested() - before;
    }

    private static final class CountingFactory extends SimpleReactiveMongoDatabaseFactory {
        private final MongoClient otherClient;
        private final AtomicInteger requested = new AtomicInteger();
        private volatile int requestAnsweredWithTheOtherClient = -1;

        CountingFactory(MongoClient client, MongoClient otherClient, String database) {
            super(client, database);
            this.otherClient = otherClient;
        }

        int requested() {
            return requested.get();
        }

        void answerWithTheOtherClientAtRequest(int number) {
            this.requestAnsweredWithTheOtherClient = number;
        }

        @Override
        public Mono<ClientSession> getSession(ClientSessionOptions options) {
            if (requested.incrementAndGet() == requestAnsweredWithTheOtherClient) {
                return Mono.from(otherClient.startSession(options));
            }
            return super.getSession(options);
        }
    }
}
