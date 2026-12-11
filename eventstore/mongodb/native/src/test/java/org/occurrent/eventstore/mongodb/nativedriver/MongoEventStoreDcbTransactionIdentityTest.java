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
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandSucceededEvent;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.tck.ConformanceEvents;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * Which transaction a consistency token from a read in a caller's transaction can be used in on the native store. The read
 * reads the markers, the counter and the events in the transaction of the session bound to the thread, so the token holds
 * what that transaction saw, and it can only be used in that same transaction. An append in any other transaction, or with
 * no transaction, is refused before it reserves a position, and so is a token that no read on this store returned.
 * <p>
 * Also what the read sees in the transaction, which is its own events above the position counter it read.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreDcbTransactionIdentityTest {

    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT_A = "account:a1";
    private static final String ACCOUNT_B = "account:b1";
    private static final DcbCriteria BOUNDARY_A = DcbCriteria.tags(tag(ACCOUNT_A));
    private static final DcbCriteria BOUNDARY_B = DcbCriteria.tags(tag(ACCOUNT_B));
    private static final int TIMEOUT_SECONDS = 30;
    private static final TransactionOptions SNAPSHOT_AND_MAJORITY = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build();

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final AtomicReference<Runnable> afterTheEventsOfARead = new AtomicReference<>();
    private final AtomicReference<Runnable> afterThePositionsAreReserved = new AtomicReference<>();
    private final Map<Integer, String> collectionOfFind = new ConcurrentHashMap<>();
    private MongoClient client;
    private MongoEventStore store;
    private MongoEventStore storeOnAnotherCollection;

    @BeforeEach
    void create_the_event_stores() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(afterTheEventsOfARead()).build());
        store = new MongoEventStore(client, connectionString.getDatabase(), "events", config());
        storeOnAnotherCollection = new MongoEventStore(client, connectionString.getDatabase(), "other-events", config());
    }

    @AfterEach
    void close_the_client() {
        ClientSessionHolder.remove();
        client.close();
    }

    @Test
    void appends_with_the_token_of_a_read_in_the_same_transaction() {
        try (ClientSession session = client.startSession()) {
            committing(session, () -> {
                DcbConsistencyToken token = store.read(BOUNDARY_A).consistencyToken();

                assertThatCode(() -> store.append(List.of(taggedEventWithId("deposited", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token)))
                        .as("The token holds what this transaction saw, so the append in the same transaction can use it")
                        .doesNotThrowAnyException();
            });
        }

        assertThat(idsOf(store.read(BOUNDARY_A).events())).as("The transaction committed its append").containsExactly("deposited");
    }

    @Test
    void refuses_the_token_of_a_read_in_a_transaction_that_committed_when_no_transaction_is_bound_and_appends_nothing() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbConsistencyToken> token = new AtomicReference<>();
        try (ClientSession session = client.startSession()) {
            committing(session, () -> token.set(store.read(BOUNDARY_A).consistencyToken()));
        }
        long eventsBefore = store.count(DcbCriteria.all());
        long counterBefore = counter();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("late", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token.get())))
                .as("The token holds what a transaction saw that has ended, so an append outside any transaction can't use it")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("read in a caller's transaction");

        assertThat(store.count(DcbCriteria.all())).as("A refused append stores nothing").isEqualTo(eventsBefore);
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void refuses_the_token_of_a_read_in_a_transaction_in_the_next_transaction_of_the_same_session_and_appends_nothing() {
        AtomicReference<DcbConsistencyToken> token = new AtomicReference<>();
        try (ClientSession session = client.startSession()) {
            committing(session, () -> token.set(store.read(BOUNDARY_A).consistencyToken()));
            long eventsBefore = store.count(DcbCriteria.all());
            long counterBefore = counter();

            aborting(session, () -> assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("next", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token.get())))
                    .as("The session is the same, but the transaction that read isn't the one that appends")
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("another"));

            assertThat(store.count(DcbCriteria.all())).as("A refused append stores nothing").isEqualTo(eventsBefore);
            assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
        }
    }

    @Test
    void refuses_a_token_made_with_of_although_it_holds_the_markers_a_read_returned_and_appends_nothing() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        DcbConsistencyToken read = store.read(BOUNDARY_A).consistencyToken();
        DcbConsistencyToken made = DcbConsistencyToken.of(read.criteria(), read.version(), read.markers());
        assertThat(made.markers()).as("The control of the refusal below: the token holds markers").isNotEmpty();
        long eventsBefore = store.count(DcbCriteria.all());
        long counterBefore = counter();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("made", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(made)))
                .as("The store can't tell where a token made with of() was read, so it refuses it however much it holds")
                .isExactlyInstanceOf(IllegalArgumentException.class);

        assertThat(store.count(DcbCriteria.all())).as("A refused append stores nothing").isEqualTo(eventsBefore);
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void refuses_a_token_made_with_of_and_no_markers_and_appends_nothing() {
        long counterBefore = counter();
        DcbConsistencyToken noMarkers = DcbConsistencyToken.of(DcbCriteria.all(), 0, Map.of());

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("made", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(noMarkers)))
                .as("A token with no markers is as unknown to the store as any other made with of()")
                .isExactlyInstanceOf(IllegalArgumentException.class);

        assertThat(store.count(DcbCriteria.all())).as("A refused append stores nothing").isZero();
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void refuses_a_token_read_from_a_store_on_another_event_collection_and_appends_nothing() {
        long counterBefore = counter();
        DcbConsistencyToken fromAnotherCollection = storeOnAnotherCollection.read(BOUNDARY_A).consistencyToken();

        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("other", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(fromAnotherCollection)))
                .as("The markers of the other collection say nothing about the events of this one")
                .isExactlyInstanceOf(IllegalArgumentException.class);

        assertThat(store.count(DcbCriteria.all())).as("A refused append stores nothing").isZero();
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void reads_its_own_events_above_the_position_counter_it_read_in_the_transaction() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));

        try (ClientSession session = client.startSession()) {
            aborting(session, () -> {
                // The first read starts the snapshot of the transaction, so the counter it reads is the one from before the append reserves positions
                store.read(BOUNDARY_A);
                store.append(List.of(taggedEventWithId("own1", DEPOSITED, ACCOUNT_A), taggedEventWithId("own2", DEPOSITED, ACCOUNT_A)));

                assertThat(idsOf(store.read(BOUNDARY_A).events())).as("The transaction reads the event it appended before the read")
                        .containsExactly("seed", "own1", "own2");
            });
        }
    }

    @Test
    void reads_its_own_events_between_explicit_positions_in_the_transaction() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        long seedPosition = store.read(BOUNDARY_A).highestEventPosition();

        try (ClientSession session = client.startSession()) {
            aborting(session, () -> {
                // The first read starts the snapshot of the transaction, so the counter it reads is the one from before the append reserves positions
                store.read(BOUNDARY_A);
                store.append(List.of(taggedEventWithId("own1", DEPOSITED, ACCOUNT_A), taggedEventWithId("own2", DEPOSITED, ACCOUNT_A)));

                assertThat(idsOf(store.read(BOUNDARY_A, DcbReadOptions.afterPosition(seedPosition)).events())).as("After the position of the seed event")
                        .containsExactly("own1", "own2");
                assertThat(idsOf(store.read(BOUNDARY_A, DcbReadOptions.between(seedPosition, seedPosition + 1_000)).events())).as("Between two explicit positions")
                        .containsExactly("own1", "own2");
            });
        }
    }

    @Test
    void reads_its_own_events_page_by_page_in_the_transaction() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));

        try (ClientSession session = client.startSession()) {
            aborting(session, () -> {
                // The first read starts the snapshot of the transaction, so the counter it reads is the one from before the append reserves positions
                store.read(BOUNDARY_A);
                store.append(List.of(taggedEventWithId("own1", DEPOSITED, ACCOUNT_A), taggedEventWithId("own2", DEPOSITED, ACCOUNT_A), taggedEventWithId("own3", DEPOSITED, ACCOUNT_A)));

                assertThat(idsOf(store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().skip(1).limit(2)).events())).as("The second and third event, with skip and limit")
                        .containsExactly("own1", "own2");
                assertThat(idsOf(store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().skip(3).limit(2)).events())).as("The last page, which holds an event above the counter")
                        .containsExactly("own3");
                assertThat(idsOf(store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().backwards().limit(1)).events())).as("The last event, read backwards")
                        .containsExactly("own3");
            });
        }
    }

    @Test
    void finds_and_counts_its_own_events_in_the_transaction() {
        try (ClientSession session = client.startSession()) {
            aborting(session, () -> {
                assertThat(store.exists(BOUNDARY_B)).as("Before the append").isFalse();
                assertThat(store.count(BOUNDARY_B)).as("Before the append").isZero();

                store.append(List.of(taggedEventWithId("own1", DEPOSITED, ACCOUNT_B), taggedEventWithId("own2", DEPOSITED, ACCOUNT_B)));

                assertThat(store.exists(BOUNDARY_B)).as("exists reads the events the transaction appended").isTrue();
                assertThat(store.count(BOUNDARY_B)).as("count reads the events the transaction appended").isEqualTo(2);
            });
        }
    }

    @Test
    void refuses_an_append_in_a_transaction_after_a_matching_event_committed_outside_it_since_its_read_and_stores_none_of_its_events() throws Exception {
        CountDownLatch transactionRead = new CountDownLatch(1);
        CountDownLatch outsideCommitted = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try {
            Future<?> outside = executor.submit(() -> {
                assertThat(transactionRead.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("The transaction read").isTrue();
                store.append(List.of(taggedEventWithId("outside", DEPOSITED, ACCOUNT_A)));
                outsideCommitted.countDown();
                return null;
            });
            try (ClientSession session = client.startSession()) {
                aborting(session, () -> {
                    DcbConsistencyToken token = store.read(BOUNDARY_A).consistencyToken();
                    transactionRead.countDown();
                    awaitLatch(outsideCommitted);

                    failure.set(catchThrowable(() -> store.append(List.of(taggedEventWithId("inside", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token))));
                });
            }
            outside.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        assertThat(failure.get())
                .as("A matching event committed after the transaction read, so the append in the caller's transaction conflicts with it, "
                        + "and the store leaves the transient error to the caller's transaction, which retries it")
                .isInstanceOfSatisfying(MongoException.class, e -> assertThat(e.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)).as("the error is labelled transient").isTrue());
        assertThat(idsOf(store.read(DcbCriteria.all()).events())).as("Only the event committed outside the transaction is stored").containsExactly("outside");
    }

    @Test
    void refuses_an_append_when_the_transaction_of_the_bound_session_is_replaced_while_it_reserves_positions_and_stores_nothing() {
        try (ClientSession session = client.startSession()) {
            long eventsBefore = store.count(DcbCriteria.all());

            aborting(session, () -> {
                DcbConsistencyToken token = store.read(BOUNDARY_A).consistencyToken();
                afterThePositionsAreReserved.set(() -> {
                    session.abortTransaction();
                    session.startTransaction(SNAPSHOT_AND_MAJORITY);
                });

                assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("replaced", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token)))
                        .as("The token was read in the transaction the session had before the reservation, and the append would write in the one it has after it")
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("another");
            });

            assertThat(store.count(DcbCriteria.all())).as("A refused append stores nothing").isEqualTo(eventsBefore);
        }
    }

    @Test
    void refuses_a_read_when_the_transaction_of_the_bound_session_is_replaced_while_the_read_runs() {
        try (ClientSession session = client.startSession()) {
            aborting(session, () -> {
                afterTheEventsOfARead.set(() -> {
                    session.abortTransaction();
                    session.startTransaction(SNAPSHOT_AND_MAJORITY);
                });

                assertThatThrownBy(() -> store.read(BOUNDARY_A))
                        .as("The markers, the counter and the events must come from one transaction, or the token holds what none of them saw")
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("ended or changed during the DCB read");
            });
        }
    }

    @Test
    void refuses_a_read_in_a_transaction_with_the_default_transaction_options_and_stores_nothing() {
        AtomicReference<Throwable> read = new AtomicReference<>();
        AtomicReference<Throwable> exists = new AtomicReference<>();
        AtomicReference<Throwable> count = new AtomicReference<>();

        try (ClientSession session = client.startSession()) {
            session.startTransaction();
            ClientSessionHolder.set(session);
            try {
                read.set(catchThrowable(() -> store.read(BOUNDARY_A)));
                exists.set(catchThrowable(() -> store.exists(BOUNDARY_A)));
                count.set(catchThrowable(() -> store.count(BOUNDARY_A)));
            } finally {
                ClientSessionHolder.remove();
                session.abortTransaction();
            }
        }

        String options = "Start the transaction with TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build()";
        assertThat(read.get()).as("Without read concern snapshot the markers, the counter and the events are not read at one point in time")
                .isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot").hasMessageEndingWith(options);
        assertThat(exists.get()).as("exists reads in the same transaction as read does").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot");
        assertThat(count.get()).as("count reads in the same transaction as read does").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot");
        assertThat(store.count(DcbCriteria.all())).as("The refused reads stored nothing").isZero();
    }

    @Test
    void refuses_a_read_with_a_session_bound_that_has_no_active_transaction() {
        try (ClientSession session = client.startSession()) {
            ClientSessionHolder.set(session);
            try {
                assertThatThrownBy(() -> store.read(BOUNDARY_A)).as("read").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("active transaction");
                assertThatThrownBy(() -> store.exists(BOUNDARY_A)).as("exists").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("active transaction");
                assertThatThrownBy(() -> store.count(BOUNDARY_A)).as("count").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("active transaction");
            } finally {
                ClientSessionHolder.remove();
            }
        }
    }

    @Test
    void reads_again_after_an_aborted_transaction_and_appends_with_the_token_of_the_new_read_but_refuses_the_one_of_the_aborted() {
        AtomicReference<DcbConsistencyToken> abortedToken = new AtomicReference<>();
        try (ClientSession session = client.startSession()) {
            aborting(session, () -> {
                abortedToken.set(store.read(BOUNDARY_A).consistencyToken());
                store.append(List.of(taggedEventWithId("aborted", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(abortedToken.get()));
            });
            assertThat(store.count(DcbCriteria.all())).as("The aborted transaction stored nothing").isZero();

            committing(session, () -> {
                DcbConsistencyToken newToken = store.read(BOUNDARY_A).consistencyToken();

                assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("reused", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(abortedToken.get())))
                        .as("The token of the aborted transaction holds what that transaction saw, and the new one is another transaction of the same session")
                        .isExactlyInstanceOf(IllegalStateException.class);
                assertThatCode(() -> store.append(List.of(taggedEventWithId("again", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(newToken)))
                        .as("The token of the new read is the one of this transaction")
                        .doesNotThrowAnyException();
            });
        }

        assertThat(idsOf(store.read(DcbCriteria.all()).events())).containsExactly("again");
    }

    // Runs the action once, when the find on the event collection succeeds, which is after the read has the events it returns
    private CommandListener afterTheEventsOfARead() {
        return new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                if (event.getCommandName().equals("find") && "events".equals(event.getCommand().getString("find").getValue())) {
                    collectionOfFind.put(event.getRequestId(), "events");
                }
            }

            @Override
            public void commandSucceeded(CommandSucceededEvent event) {
                if (event.getCommandName().equals("findAndModify")) {
                    Runnable action = afterThePositionsAreReserved.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                }
                if (collectionOfFind.remove(event.getRequestId()) != null) {
                    Runnable action = afterTheEventsOfARead.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                }
            }
        };
    }

    @Test
    void refuses_an_unconditional_dcb_append_in_a_bound_session_with_no_active_transaction_and_stores_nothing() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        Map<String, ?> markersBefore = store.read(BOUNDARY_A).consistencyToken().markers();
        long eventsBefore = store.count(DcbCriteria.all());
        long counterBefore = counter();

        try (ClientSession session = client.startSession()) {
            ClientSessionHolder.set(session);
            try {
                assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("no-transaction", DEPOSITED, ACCOUNT_A))))
                        .as("Without a transaction in the bound session each insert and marker increment would commit alone")
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("needs the session to have an active transaction");
            } finally {
                ClientSessionHolder.remove();
            }
        }

        assertThat(store.count(DcbCriteria.all())).as("A refused append stores no event").isEqualTo(eventsBefore);
        assertThat(store.read(BOUNDARY_A).consistencyToken().markers()).as("A refused append increments no marker").isEqualTo(markersBefore);
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void refuses_a_conditional_dcb_append_in_a_bound_session_with_no_active_transaction_and_stores_nothing() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        DcbConsistencyToken token = store.read(BOUNDARY_A).consistencyToken();
        long eventsBefore = store.count(DcbCriteria.all());
        long counterBefore = counter();

        try (ClientSession session = client.startSession()) {
            ClientSessionHolder.set(session);
            try {
                assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("no-transaction", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token)))
                        .as("A token read outside a transaction is usable in any append, so it is the session without a transaction that is refused")
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("needs the session to have an active transaction");
            } finally {
                ClientSessionHolder.remove();
            }
        }

        assertThat(store.count(DcbCriteria.all())).as("A refused append stores no event").isEqualTo(eventsBefore);
        assertThat(store.read(BOUNDARY_A).consistencyToken().markers()).as("A refused append increments no marker").isEqualTo(token.markers());
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void refuses_a_stream_write_in_a_bound_session_with_no_active_transaction_and_stores_nothing() {
        long counterBefore = counter();

        try (ClientSession session = client.startSession()) {
            ClientSessionHolder.set(session);
            try {
                assertThatThrownBy(() -> store.write("stream", List.of(ConformanceEvents.event("no-transaction", DEPOSITED))))
                        .as("Without a transaction in the bound session each insert would commit alone")
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("needs the session to have an active transaction");
            } finally {
                ClientSessionHolder.remove();
            }
        }

        assertThat(store.count(DcbCriteria.all())).as("A refused write stores no event").isZero();
        assertThat(store.exists("stream")).as("A refused write creates no stream").isFalse();
        assertThat(counter()).as("A refused write reserves no position").isEqualTo(counterBefore);
    }

    @Test
    void writes_a_stream_in_the_bound_session_with_an_active_transaction_and_stores_it_when_the_transaction_commits() {
        try (ClientSession session = client.startSession()) {
            committing(session, () -> store.write("stream", List.of(ConformanceEvents.event("in-transaction", DEPOSITED))));
        }

        assertThat(store.read("stream").events().map(CloudEvent::getId).toList()).as("The transaction committed its write").containsExactly("in-transaction");
    }

    private void committing(ClientSession session, Runnable body) {
        inTransaction(session, true, body);
    }

    private void aborting(ClientSession session, Runnable body) {
        inTransaction(session, false, body);
    }

    private static void inTransaction(ClientSession session, boolean commit, Runnable body) {
        session.startTransaction(SNAPSHOT_AND_MAJORITY);
        ClientSessionHolder.set(session);
        boolean completed = false;
        try {
            body.run();
            completed = true;
        } finally {
            ClientSessionHolder.remove();
            if (session.hasActiveTransaction()) {
                if (commit && completed) {
                    session.commitTransaction();
                } else {
                    session.abortTransaction();
                }
            }
        }
    }

    private long counter() {
        return store.read(DcbCriteria.all()).lastSequencePosition();
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("The other thread committed in time").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static List<String> idsOf(List<CloudEvent> events) {
        return events.stream().map(CloudEvent::getId).toList();
    }

    private static EventStoreConfig config() {
        return new EventStoreConfig.Builder().timeRepresentation(TimeRepresentation.RFC_3339_STRING).eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB).build();
    }
}
