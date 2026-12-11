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
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.bson.BsonDocument;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.dcb.DcbAppendConditionNotFulfilledException;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.SessionSynchronization;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.junit.jupiter.Container;
import reactor.core.publisher.Mono;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * The position that a refused conditional append reports is read in the append's own transaction, also when the store's own template is set not to join a transaction
 * (SessionSynchronization.NEVER), which would otherwise read through a connection checkout of its own.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreRefusedAppendPositionReadTest {

    private static final String TICKET_SOLD = "TicketSold";
    private static final String CONCERT_K1 = "concert:k1";
    private static final DcbCriteria TICKETS_OF_K1 = DcbCriteria.type(TICKET_SOLD).tags(tag(CONCERT_K1));
    private static final String EVENTS = "events";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @Test
    void reads_the_position_counter_inside_the_transaction_of_a_refused_conditional_append() {
        List<BsonDocument> recorded = new CopyOnWriteArrayList<>();
        CommandListener recorder = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                recorded.add(event.getCommand().clone());
            }
        };
        MongoClientSettings settings = MongoClientSettings.builder().applyConnectionString(new ConnectionString(mongoDBContainer.getReplicaSetUrl())).addCommandListener(recorder).build();
        List<BsonDocument> commands;
        try (MongoClient client = MongoClients.create(settings)) {
            SimpleReactiveMongoDatabaseFactory factory = new SimpleReactiveMongoDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            ReactiveMongoTemplate template = new ReactiveMongoTemplate(factory);
            ReactorMongoEventStore store = new ReactorMongoEventStore(template, new EventStoreConfig.Builder()
                    .eventStoreCollectionName(EVENTS)
                    .transactionConfig(new ReactiveMongoTransactionManager(factory))
                    .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                    .eventStoreCapabilities(STREAM, DCB)
                    .build());
            template.setSessionSynchronization(SessionSynchronization.NEVER);
            store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1))).block();
            recorded.clear();

            assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1)).block())
                    .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
            commands = new ArrayList<>(recorded);
        }

        String positions = DcbMarkerModel.positionCollectionName(EVENTS);
        List<BsonDocument> positionReads = commands.stream().filter(command -> "find".equals(command.getFirstKey()) && positions.equals(command.getString("find").getValue())).toList();
        assertThat(positionReads).as("the finds of the position collection issued by the refused append").isNotEmpty();
        assertThat(positionReads).as("the finds of the position collection of the refused append, each of which must run in the append's transaction").allSatisfy(find -> assertThat(find.containsKey("txnNumber")).isTrue());
    }

    @Test
    void refused_conditional_append_in_a_joined_transaction_reports_a_position_at_or_above_the_transactions_own_earlier_append() {
        record Outcome(long earlierAppend, Throwable refusal) {
        }
        try (MongoClient client = MongoClients.create(mongoDBContainer.getReplicaSetUrl())) {
            SimpleReactiveMongoDatabaseFactory factory = new SimpleReactiveMongoDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(factory, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build());
            ReactorMongoEventStore store = new ReactorMongoEventStore(new ReactiveMongoTemplate(factory), new EventStoreConfig.Builder()
                    .eventStoreCollectionName(EVENTS)
                    .transactionConfig(transactionManager)
                    .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                    .eventStoreCapabilities(STREAM, DCB)
                    .build());

            Outcome outcome = TransactionalOperator.create(transactionManager).execute(status -> {
                status.setRollbackOnly();
                // A read first pins the transaction snapshot, since the first append reserves its position outside the transaction
                return store.exists(TICKETS_OF_K1)
                        .then(store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1))))
                        .flatMap(earlier -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1))
                                .map(appended -> new Outcome(earlier.lastSequencePosition(), null))
                                .onErrorResume(refusal -> Mono.just(new Outcome(earlier.lastSequencePosition(), refusal))));
            }).single().block();

            assertThat(outcome.refusal()).isInstanceOf(DcbAppendConditionNotFulfilledException.class);
            assertThat(((DcbAppendConditionNotFulfilledException) outcome.refusal()).currentPosition()).isGreaterThanOrEqualTo(outcome.earlierAppend());
        }
    }
}
