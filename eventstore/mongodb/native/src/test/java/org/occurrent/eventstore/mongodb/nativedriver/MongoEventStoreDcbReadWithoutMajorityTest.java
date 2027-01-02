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

import com.mongodb.MongoException;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbMarkerVersions;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.DcbSnapshotInvalidException;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testsupport.mongodb.LaggingSecondaryReplicaSet;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * How long a DCB read in a transaction of the store's own waits when no majority can acknowledge its commit. Replication
 * to both secondaries has stopped and the primary has a write they don't have.
 */
@Timeout(value = 120, threadMode = ThreadMode.SEPARATE_THREAD)
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreDcbReadWithoutMajorityTest {

    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(1);
    private static final Duration WELL_BELOW_ANY_OTHER_LIMIT = Duration.ofSeconds(8);
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag("account:a1"));

    private static LaggingSecondaryReplicaSet replicaSet;
    private static MongoClient client;
    private static MongoEventStore store;
    private static DcbMarkerVersions saved;

    @BeforeAll
    static void stop_replication_and_write_to_the_primary_only() {
        replicaSet = LaggingSecondaryReplicaSet.start();
        client = MongoClients.create(replicaSet.clientSettings().build());
        store = new MongoEventStore(client, "withoutmajority", "events", new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .markerVersionsCommitTimeout(COMMIT_TIMEOUT)
                .build());
        store.append(List.of(taggedEventWithId("before", "Deposited", "account:a1")));
        saved = store.read(BOUNDARY, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        replicaSet.stopReplicatingToSecondaries();
        writeToThePrimaryOnly(null);
    }

    @AfterAll
    static void stop_the_replica_set() {
        if (client != null) {
            client.close();
        }
        if (replicaSet != null) {
            replicaSet.close();
        }
    }

    @Test
    void a_read_fails_when_its_commit_is_not_acknowledged_within_the_commit_timeout() {
        long started = System.nanoTime();

        Throwable failure = catchThrowable(() -> store.read(BOUNDARY));

        assertThat(failure).isInstanceOf(MongoException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isBetween(COMMIT_TIMEOUT.minusMillis(100), WELL_BELOW_ANY_OTHER_LIMIT);
    }

    @Test
    void a_read_with_versions_fails_when_neither_of_its_two_commits_is_acknowledged_within_the_commit_timeout() {
        long started = System.nanoTime();

        Throwable failure = catchThrowable(() -> store.read(BOUNDARY, DcbReadOptions.fromBeginning().withVersions()));

        assertThat(failure).isInstanceOf(MongoException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isBetween(COMMIT_TIMEOUT.multipliedBy(2).minusMillis(100), WELL_BELOW_ANY_OTHER_LIMIT);
    }

    @Test
    void the_client_still_knows_the_primary_after_a_commit_that_was_not_acknowledged() {
        assertThat(catchThrowable(() -> store.read(BOUNDARY))).isInstanceOf(MongoException.class);

        assertThat(client.getClusterDescription().hasWritableServer()).isTrue();
    }

    @Test
    void a_read_after_versions_is_refused_when_its_commit_is_not_acknowledged_within_the_commit_timeout() {
        long started = System.nanoTime();

        Throwable failure = catchThrowable(() -> store.read(BOUNDARY, DcbReadOptions.afterVersions(saved)));

        assertThat(failure).isInstanceOf(DcbSnapshotInvalidException.class);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isBetween(COMMIT_TIMEOUT.minusMillis(100), WELL_BELOW_ANY_OTHER_LIMIT);
    }

    @Test
    void a_read_that_starts_after_the_writes_of_a_bound_session_without_a_transaction_fails_within_the_commit_timeout_too() {
        try (ClientSession session = client.startSession()) {
            writeToThePrimaryOnly(session);
            ClientSessionHolder.set(session);
            try {
                long started = System.nanoTime();

                Throwable failure = catchThrowable(() -> store.read(BOUNDARY));

                assertThat(failure).isInstanceOf(MongoException.class);
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isBetween(COMMIT_TIMEOUT.minusMillis(100), WELL_BELOW_ANY_OTHER_LIMIT);
            } finally {
                ClientSessionHolder.remove();
            }
        }
    }

    private static void writeToThePrimaryOnly(ClientSession session) {
        var collection = client.getDatabase("withoutmajority").getCollection("other").withWriteConcern(WriteConcern.W1);
        if (session == null) {
            collection.insertOne(new Document());
        } else {
            collection.insertOne(session, new Document());
        }
    }
}
