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
import com.mongodb.MongoClientSettings;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import io.cloudevents.CloudEvent;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * What a DCB read sees of the writes made through a session that is bound without a transaction.
 * The store reads in a snapshot transaction of its own, which has to start after the bound session's last write.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreDcbReadAfterSessionWriteTest {

    private static final String TICKET_SOLD = "TicketSold";
    private static final String CONCERT_K1 = "concert:k1";
    private static final DcbCriteria TICKETS_OF_K1 = DcbCriteria.type(TICKET_SOLD).tags(tag(CONCERT_K1));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @Test
    void a_dcb_read_in_a_session_bound_without_a_transaction_starts_its_snapshot_after_that_sessions_writes() {
        List<BsonDocument> recorded = new CopyOnWriteArrayList<>();
        CommandListener recorder = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                recorded.add(event.getCommand().clone());
            }
        };
        MongoClientSettings settings = MongoClientSettings.builder().applyConnectionString(new ConnectionString(mongoDBContainer.getReplicaSetUrl())).addCommandListener(recorder).build();
        BsonTimestamp operationTimeAfterAppend;
        List<BsonDocument> commandsOfRead;
        List<String> readIds;
        try (MongoClient client = MongoClients.create(settings);
             ClientSession session = client.startSession()) {
            MongoEventStore store = new MongoEventStore(client, "dcb-" + UUID.randomUUID(), "events", new EventStoreConfig.Builder()
                    .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                    .eventStoreCapabilities(STREAM, DCB)
                    .build());
            ClientSessionHolder.set(session);
            try {
                store.append(List.of(taggedEventWithId("sold", TICKET_SOLD, CONCERT_K1)));
                operationTimeAfterAppend = session.getOperationTime();
                recorded.clear();

                readIds = store.read(TICKETS_OF_K1).events().stream().map(CloudEvent::getId).toList();
                commandsOfRead = new ArrayList<>(recorded);
            } finally {
                ClientSessionHolder.remove();
            }
        }

        assertThat(operationTimeAfterAppend).as("the operation time of the bound session after its append").isNotNull();
        BsonDocument snapshotStart = commandsOfRead.stream().filter(command -> command.containsKey("startTransaction")).findFirst().orElseThrow();
        assertThat(snapshotStart.containsKey("maxTimeMS")).as("the snapshot transaction of the read is bounded by the store's transaction timeout").isTrue();
        assertThat(snapshotStart.get("maxTimeMS").asNumber().longValue()).as("the maxTimeMS of the first command of the snapshot transaction of the read").isPositive();
        BsonDocument readConcern = snapshotStart.getDocument("readConcern");
        assertThat(readConcern.getString("level").getValue()).as("the read concern level of the first command of the snapshot transaction of the read").isEqualTo("snapshot");
        assertThat(readConcern.containsKey("afterClusterTime")).as("the snapshot transaction of the read is causally after a point in time").isTrue();
        assertThat(readConcern.getTimestamp("afterClusterTime"))
                .as("the afterClusterTime of the snapshot transaction of the read, which must not precede the bound session's append")
                .isGreaterThanOrEqualTo(operationTimeAfterAppend);
        assertThat(readIds).as("the ids of the events the read returned").containsExactly("sold");
    }
}
