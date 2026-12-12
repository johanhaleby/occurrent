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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A refused conditional append reports the append's own last reserved position, and reads no position counter to do so, also when the store's own template is set not
 * to join a transaction (SessionSynchronization.NEVER), where a read would check out a connection of its own.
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
    void refused_conditional_append_reports_the_position_it_reserved_for_its_own_last_event() {
        try (MongoClient client = MongoClients.create(mongoDBContainer.getReplicaSetUrl())) {
            SimpleReactiveMongoDatabaseFactory factory = new SimpleReactiveMongoDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            ReactorMongoEventStore store = eventStore(factory, new ReactiveMongoTransactionManager(factory));
            store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1))).block();

            Throwable refusal = catchThrowable(() -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1), taggedEventWithId("sold-once-more", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1)).block());
            long positionAfterTheRefusedAppend = store.append(List.of(taggedEventWithId("sold-after", TICKET_SOLD, "concert:k2"))).block().lastSequencePosition() - 1;

            assertThat(refusal).isInstanceOf(DcbAppendConditionNotFulfilledException.class);
            assertThat(((DcbAppendConditionNotFulfilledException) refusal).currentPosition()).isEqualTo(positionAfterTheRefusedAppend);
        }
    }

    @Test
    void refused_conditional_append_reads_no_position_counter_also_when_the_template_does_not_join_a_transaction() {
        List<BsonDocument> recorded = new CopyOnWriteArrayList<>();
        try (MongoClient client = MongoClients.create(recordingSettings(recorded))) {
            SimpleReactiveMongoDatabaseFactory factory = new SimpleReactiveMongoDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            ReactiveMongoTemplate template = new ReactiveMongoTemplate(factory);
            ReactorMongoEventStore store = new ReactorMongoEventStore(template, config(new ReactiveMongoTransactionManager(factory)));
            template.setSessionSynchronization(SessionSynchronization.NEVER);
            store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1))).block();
            recorded.clear();

            assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1)).block())
                    .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
        }

        assertThat(commandsOn(recorded, "findAndModify")).as("the append reached its position reservation").isNotEmpty();
        assertThat(commandsOn(recorded, "find")).as("the finds of the position collection issued by the refused append").isEmpty();
    }

    @Test
    void refused_conditional_append_in_a_joined_transaction_reports_the_position_it_reserved_for_its_own_last_event_and_reads_no_position_counter() {
        record Outcome(Throwable refusal, List<BsonDocument> duringTheRefusedAppend) {
        }
        List<BsonDocument> recorded = new CopyOnWriteArrayList<>();
        try (MongoClient client = MongoClients.create(recordingSettings(recorded))) {
            SimpleReactiveMongoDatabaseFactory factory = new SimpleReactiveMongoDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(factory, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build());
            ReactorMongoEventStore store = eventStore(factory, transactionManager);

            Outcome outcome = TransactionalOperator.create(transactionManager).execute(status -> {
                status.setRollbackOnly();
                // A read first pins the transaction snapshot, since the first append reserves its position outside the transaction
                return store.exists(TICKETS_OF_K1)
                        .then(store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1))))
                        .doOnSuccess(earlier -> recorded.clear())
                        .then(Mono.defer(() -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1), taggedEventWithId("sold-once-more", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1))
                                .map(appended -> new Outcome(null, new ArrayList<>(recorded)))
                                .onErrorResume(refusal -> Mono.just(new Outcome(refusal, new ArrayList<>(recorded))))));
            }).single().block();
            long positionAfterTheRefusedAppend = store.append(List.of(taggedEventWithId("sold-after", TICKET_SOLD, "concert:k2"))).block().lastSequencePosition() - 1;

            assertThat(outcome.refusal()).isInstanceOf(DcbAppendConditionNotFulfilledException.class);
            assertThat(((DcbAppendConditionNotFulfilledException) outcome.refusal()).currentPosition()).isEqualTo(positionAfterTheRefusedAppend);
            assertThat(commandsOn(outcome.duringTheRefusedAppend(), "findAndModify")).as("the append reached its position reservation").isNotEmpty();
            assertThat(commandsOn(outcome.duringTheRefusedAppend(), "find")).as("the finds of the position collection issued by the refused append").isEmpty();
        }
    }

    private static ReactorMongoEventStore eventStore(SimpleReactiveMongoDatabaseFactory factory, ReactiveMongoTransactionManager transactionManager) {
        return new ReactorMongoEventStore(new ReactiveMongoTemplate(factory), config(transactionManager));
    }

    private static EventStoreConfig config(ReactiveMongoTransactionManager transactionManager) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build();
    }

    private static MongoClientSettings recordingSettings(List<BsonDocument> recorded) {
        CommandListener recorder = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                recorded.add(event.getCommand().clone());
            }
        };
        return MongoClientSettings.builder().applyConnectionString(new ConnectionString(mongoDBContainer.getReplicaSetUrl())).addCommandListener(recorder).build();
    }

    private static List<BsonDocument> commandsOn(List<BsonDocument> recorded, String commandName) {
        String positions = DcbMarkerModel.positionCollectionName(EVENTS);
        return recorded.stream().filter(command -> commandName.equals(command.getFirstKey()) && positions.equals(command.getString(commandName).getValue())).toList();
    }
}
