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
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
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
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.SessionSynchronization;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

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
class SpringMongoEventStoreRefusedAppendPositionReadTest {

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
            SimpleMongoClientDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            SpringMongoEventStore store = eventStore(factory, new MongoTransactionManager(factory));
            store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1)));

            Throwable refusal = catchThrowable(() -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1), taggedEventWithId("sold-once-more", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1)));
            long positionAfterTheRefusedAppend = store.append(List.of(taggedEventWithId("sold-after", TICKET_SOLD, "concert:k2"))).lastSequencePosition() - 1;

            assertThat(refusal).isInstanceOf(DcbAppendConditionNotFulfilledException.class);
            assertThat(((DcbAppendConditionNotFulfilledException) refusal).currentPosition()).isEqualTo(positionAfterTheRefusedAppend);
        }
    }

    @Test
    void refused_conditional_append_reads_no_position_counter_also_when_the_template_does_not_join_a_transaction() {
        List<BsonDocument> recorded = new CopyOnWriteArrayList<>();
        try (MongoClient client = MongoClients.create(recordingSettings(recorded))) {
            SimpleMongoClientDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            MongoTemplate template = new MongoTemplate(factory);
            SpringMongoEventStore store = new SpringMongoEventStore(template, config(new MongoTransactionManager(factory)));
            template.setSessionSynchronization(SessionSynchronization.NEVER);
            store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1)));
            recorded.clear();

            assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1)))
                    .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
        }

        assertThat(commandsOn(recorded, "findAndModify")).as("the append reached its position reservation").isNotEmpty();
        assertThat(commandsOn(recorded, "find")).as("the finds of the position collection issued by the refused append").isEmpty();
    }

    @Test
    void refused_conditional_append_in_a_joined_transaction_reports_the_position_it_reserved_for_its_own_last_event_and_reads_no_position_counter() {
        List<BsonDocument> recorded = new CopyOnWriteArrayList<>();
        try (MongoClient client = MongoClients.create(recordingSettings(recorded))) {
            SimpleMongoClientDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, "dcb-" + UUID.randomUUID());
            MongoTransactionManager transactionManager = new MongoTransactionManager(factory, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build());
            SpringMongoEventStore store = eventStore(factory, transactionManager);
            AtomicReference<Throwable> refusal = new AtomicReference<>();
            AtomicReference<List<BsonDocument>> duringTheRefusedAppend = new AtomicReference<>();

            new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                // A read first pins the transaction snapshot, since the first append reserves its position outside the transaction
                store.exists(TICKETS_OF_K1);
                store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1)));
                recorded.clear();

                refusal.set(catchThrowable(() -> store.append(List.of(taggedEventWithId("sold-again", TICKET_SOLD, CONCERT_K1), taggedEventWithId("sold-once-more", TICKET_SOLD, CONCERT_K1)), failIfEventsMatch(TICKETS_OF_K1))));
                duringTheRefusedAppend.set(new ArrayList<>(recorded));
                status.setRollbackOnly();
            });
            long positionAfterTheRefusedAppend = store.append(List.of(taggedEventWithId("sold-after", TICKET_SOLD, "concert:k2"))).lastSequencePosition() - 1;

            assertThat(refusal.get()).isInstanceOf(DcbAppendConditionNotFulfilledException.class);
            assertThat(((DcbAppendConditionNotFulfilledException) refusal.get()).currentPosition()).isEqualTo(positionAfterTheRefusedAppend);
            assertThat(commandsOn(duringTheRefusedAppend.get(), "findAndModify")).as("the append reached its position reservation").isNotEmpty();
            assertThat(commandsOn(duringTheRefusedAppend.get(), "find")).as("the finds of the position collection issued by the refused append").isEmpty();
        }
    }

    private static SpringMongoEventStore eventStore(SimpleMongoClientDatabaseFactory factory, MongoTransactionManager transactionManager) {
        return new SpringMongoEventStore(new MongoTemplate(factory), config(transactionManager));
    }

    private static EventStoreConfig config(MongoTransactionManager transactionManager) {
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
