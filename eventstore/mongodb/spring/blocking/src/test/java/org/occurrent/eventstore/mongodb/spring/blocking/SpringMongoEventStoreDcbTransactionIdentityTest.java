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
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandSucceededEvent;
import com.mongodb.client.MongoCollection;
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
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbTokenProvenance;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.tck.ConformanceEvents;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.mapping.callback.EntityCallbacks;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.SessionSynchronization;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.mapping.event.AbstractMongoEventListener;
import org.springframework.data.mongodb.core.mapping.event.BeforeSaveCallback;
import org.springframework.data.mongodb.core.mapping.event.BeforeSaveEvent;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * Which transaction a consistency token from a read in a caller's Spring transaction can be used in on the Spring blocking
 * store. The read reads the markers, the counter and the events in the session of the transaction bound for the store's
 * database, so the token holds what that transaction saw, and it can only be used in that same transaction. An append in
 * any other transaction, or with no transaction, is refused before it reserves a position, and so is a token that no read
 * on this store returned.
 * <p>
 * Also what the read sees in the transaction, which is its own events above the position counter it read.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbTransactionIdentityTest {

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

    private MongoClient client;
    private SimpleMongoClientDatabaseFactory databaseFactory;
    private final AtomicReference<Runnable> afterThePositionsAreReserved = new AtomicReference<>();
    private TransactionTemplate callersTransaction;
    private SpringMongoEventStore store;
    private SpringMongoEventStore storeOnAnotherCollection;

    @BeforeEach
    void create_the_event_stores() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(new CommandListener() {
            @Override
            public void commandSucceeded(CommandSucceededEvent event) {
                if (event.getCommandName().equals("findAndModify")) {
                    Runnable action = afterThePositionsAreReserved.getAndSet(null);
                    if (action != null) {
                        action.run();
                    }
                }
            }
        }).build());
        databaseFactory = new SimpleMongoClientDatabaseFactory(client, connectionString.getDatabase());
        MongoTransactionManager transactionManager = new MongoTransactionManager(databaseFactory, SNAPSHOT_AND_MAJORITY);
        callersTransaction = new TransactionTemplate(transactionManager);
        store = new SpringMongoEventStore(new MongoTemplate(databaseFactory), config("events", transactionManager));
        storeOnAnotherCollection = new SpringMongoEventStore(new MongoTemplate(databaseFactory), config("other-events", transactionManager));
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void appends_with_the_token_of_a_read_in_the_same_transaction() {
        committing(() -> {
            DcbConsistencyToken token = store.read(BOUNDARY_A).consistencyToken();

            assertThatCode(() -> store.append(List.of(taggedEventWithId("deposited", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token)))
                    .as("The token holds what this transaction saw, so the append in the same transaction can use it")
                    .doesNotThrowAnyException();
        });

        assertThat(idsOf(store.read(BOUNDARY_A).events())).as("The transaction committed its append").containsExactly("deposited");
    }

    @Test
    void refuses_the_token_of_a_read_in_a_transaction_that_committed_when_no_transaction_is_bound_and_appends_nothing() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbConsistencyToken> token = new AtomicReference<>();
        committing(() -> token.set(store.read(BOUNDARY_A).consistencyToken()));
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
    void refuses_the_token_of_a_read_in_a_transaction_in_a_second_transaction_and_appends_nothing() {
        AtomicReference<DcbConsistencyToken> token = new AtomicReference<>();
        committing(() -> token.set(store.read(BOUNDARY_A).consistencyToken()));
        long eventsBefore = store.count(DcbCriteria.all());
        long counterBefore = counter();

        aborting(() -> assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("next", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token.get())))
                .as("The transaction that read has ended, and the one that appends is another")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("another"));

        assertThat(store.count(DcbCriteria.all())).as("A refused append stores nothing").isEqualTo(eventsBefore);
        assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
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
    void refuses_a_token_read_on_one_database_in_an_append_after_a_routing_factory_switched_to_another_and_appends_nothing() {
        RoutingDatabaseFactory routing = routingFactoryOnDatabase("routing-a");
        SpringMongoEventStore routedStore = routedStoreOn(routing);
        DcbConsistencyToken readOnA = routedStore.read(BOUNDARY_A).consistencyToken();
        routing.routeTo("routing-b");
        assertThat(routedStore.read(BOUNDARY_A).consistencyToken().markers())
                .as("The control of the refusal below: neither database holds a marker for the boundary, so the markers of the token say the same on both")
                .isEqualTo(readOnA.markers());

        assertThatThrownBy(() -> routedStore.append(List.of(taggedEventWithId("switched", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(readOnA)))
                .as("The token was read on the database the factory resolved then, and the append runs on the one it resolves now")
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("wasn't returned by a read on this event store");

        assertThat(eventsIn("routing-b")).as("A refused append stores nothing on the database it was refused on").isZero();
        assertThat(eventsIn("routing-a")).as("Nor on the database the token was read on").isZero();
    }

    @Test
    void appends_with_the_token_of_a_read_on_the_database_a_routing_factory_resolves_when_it_resolved_database_a() {
        RoutingDatabaseFactory routing = routingFactoryOnDatabase("routing-a");
        SpringMongoEventStore routedStore = routedStoreOn(routing);
        DcbConsistencyToken readOnA = routedStore.read(BOUNDARY_A).consistencyToken();

        assertThatCode(() -> routedStore.append(List.of(taggedEventWithId("on-a", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(readOnA)))
                .as("The token was read on the database the factory still resolves")
                .doesNotThrowAnyException();

        assertThat(eventsIn("routing-a")).as("The append stored its event on database A").isEqualTo(1);
        assertThat(eventsIn("routing-b")).as("And none on database B").isZero();
    }

    @Test
    void appends_with_the_token_of_a_read_on_the_database_a_routing_factory_resolves_after_it_switched_to_database_b() {
        RoutingDatabaseFactory routing = routingFactoryOnDatabase("routing-a");
        SpringMongoEventStore routedStore = routedStoreOn(routing);
        routing.routeTo("routing-b");
        DcbConsistencyToken readOnB = routedStore.read(BOUNDARY_A).consistencyToken();

        assertThatCode(() -> routedStore.append(List.of(taggedEventWithId("on-b", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(readOnB)))
                .as("The refusal of a token from the other database is not a one-way effect of the switch: this token was read on the database the factory resolves now")
                .doesNotThrowAnyException();

        assertThat(eventsIn("routing-b")).as("The append stored its event on database B").isEqualTo(1);
        assertThat(eventsIn("routing-a")).as("And none on database A").isZero();
    }

    @Test
    void reads_its_own_events_above_the_position_counter_it_read_in_the_transaction() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));

        aborting(() -> {
            // The first read starts the snapshot of the transaction, so the counter it reads is the one from before the append reserves positions
            store.read(BOUNDARY_A);
            store.append(List.of(taggedEventWithId("own1", DEPOSITED, ACCOUNT_A), taggedEventWithId("own2", DEPOSITED, ACCOUNT_A)));

            assertThat(idsOf(store.read(BOUNDARY_A).events())).as("The transaction reads the event it appended before the read")
                    .containsExactly("seed", "own1", "own2");
        });
    }

    @Test
    void reads_its_own_events_between_explicit_positions_in_the_transaction() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        long seedPosition = store.read(BOUNDARY_A).highestEventPosition();

        aborting(() -> {
            // The first read starts the snapshot of the transaction, so the counter it reads is the one from before the append reserves positions
            store.read(BOUNDARY_A);
            store.append(List.of(taggedEventWithId("own1", DEPOSITED, ACCOUNT_A), taggedEventWithId("own2", DEPOSITED, ACCOUNT_A)));

            assertThat(idsOf(store.read(BOUNDARY_A, DcbReadOptions.afterPosition(seedPosition)).events())).as("After the position of the seed event")
                    .containsExactly("own1", "own2");
            assertThat(idsOf(store.read(BOUNDARY_A, DcbReadOptions.between(seedPosition, seedPosition + 1_000)).events())).as("Between two explicit positions")
                    .containsExactly("own1", "own2");
        });
    }

    @Test
    void reads_its_own_events_page_by_page_in_the_transaction() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));

        aborting(() -> {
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

    @Test
    void finds_and_counts_its_own_events_in_the_transaction() {
        aborting(() -> {
            assertThat(store.exists(BOUNDARY_B)).as("Before the append").isFalse();
            assertThat(store.count(BOUNDARY_B)).as("Before the append").isZero();

            store.append(List.of(taggedEventWithId("own1", DEPOSITED, ACCOUNT_B), taggedEventWithId("own2", DEPOSITED, ACCOUNT_B)));

            assertThat(store.exists(BOUNDARY_B)).as("exists reads the events the transaction appended").isTrue();
            assertThat(store.count(BOUNDARY_B)).as("count reads the events the transaction appended").isEqualTo(2);
        });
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
            aborting(() -> {
                DcbConsistencyToken token = store.read(BOUNDARY_A).consistencyToken();
                transactionRead.countDown();
                awaitLatch(outsideCommitted);

                failure.set(catchThrowable(() -> store.append(List.of(taggedEventWithId("inside", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token))));
            });
            outside.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }

        assertThat(failure.get())
                .as("A matching event committed after the transaction read, so the append in the caller's transaction conflicts with it, "
                        + "and the store leaves the transient error to the caller's transaction, which retries it")
                .isNotNull();
        assertThat(causeChainOf(failure.get())).as("the conflict is labelled transient, as MongoDB labels a write conflict in a transaction")
                .anySatisfy(cause -> assertThat(cause).isInstanceOfSatisfying(MongoException.class,
                        e -> assertThat(e.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)).isTrue()));
        assertThat(idsOf(store.read(DcbCriteria.all()).events())).as("Only the event committed outside the transaction is stored").containsExactly("outside");
    }

    @Test
    void refuses_an_append_when_the_transaction_of_the_bound_session_is_replaced_while_it_reserves_positions_and_stores_nothing() {
        long eventsBefore = store.count(DcbCriteria.all());

        aborting(() -> {
            DcbConsistencyToken token = store.read(BOUNDARY_A).consistencyToken();
            ClientSession session = (ClientSession) DcbTokenProvenance.sessionOfSpringResourceHolder(TransactionSynchronizationManager.getResource(databaseFactory));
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

    @Test
    void refuses_a_read_in_a_transaction_with_the_default_transaction_options_and_stores_nothing() {
        AtomicReference<Throwable> read = new AtomicReference<>();
        AtomicReference<Throwable> exists = new AtomicReference<>();
        AtomicReference<Throwable> count = new AtomicReference<>();

        new TransactionTemplate(new MongoTransactionManager(databaseFactory)).executeWithoutResult(status -> {
            read.set(catchThrowable(() -> store.read(BOUNDARY_A)));
            exists.set(catchThrowable(() -> store.exists(BOUNDARY_A)));
            count.set(catchThrowable(() -> store.count(BOUNDARY_A)));
            status.setRollbackOnly();
        });

        String options = "Start the transaction with TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build()";
        assertThat(read.get()).as("Without read concern snapshot the markers, the counter and the events are not read at one point in time")
                .isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot").hasMessageEndingWith(options);
        assertThat(exists.get()).as("exists reads in the same transaction as read does").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot");
        assertThat(count.get()).as("count reads in the same transaction as read does").isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("read concern snapshot");
        assertThat(store.count(DcbCriteria.all())).as("The refused reads stored nothing").isZero();
    }

    @Test
    void reads_again_after_an_aborted_transaction_and_appends_with_the_token_of_the_new_read_but_refuses_the_one_of_the_aborted() {
        AtomicReference<DcbConsistencyToken> abortedToken = new AtomicReference<>();
        aborting(() -> {
            abortedToken.set(store.read(BOUNDARY_A).consistencyToken());
            store.append(List.of(taggedEventWithId("aborted", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(abortedToken.get()));
        });
        assertThat(store.count(DcbCriteria.all())).as("The aborted transaction stored nothing").isZero();

        committing(() -> {
            DcbConsistencyToken newToken = store.read(BOUNDARY_A).consistencyToken();

            assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("reused", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(abortedToken.get())))
                    .as("The token of the aborted transaction holds what that transaction saw, and the new one is another transaction")
                    .isExactlyInstanceOf(IllegalStateException.class);
            assertThatCode(() -> store.append(List.of(taggedEventWithId("again", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(newToken)))
                    .as("The token of the new read is the one of this transaction")
                    .doesNotThrowAnyException();
        });

        assertThat(idsOf(store.read(DcbCriteria.all()).events())).containsExactly("again");
    }

    @Test
    void a_conditional_append_and_a_read_run_in_the_callers_transaction_and_roll_back_with_it_when_the_template_is_set_to_session_synchronization_never_after_the_store_is_created() {
        MongoTemplate template = new MongoTemplate(databaseFactory);
        SpringMongoEventStore storeOnNeverTemplate = new SpringMongoEventStore(template, config("events", new MongoTransactionManager(databaseFactory, SNAPSHOT_AND_MAJORITY)));
        template.setSessionSynchronization(SessionSynchronization.NEVER);
        AtomicReference<List<String>> readInTheTransaction = new AtomicReference<>();

        aborting(() -> {
            DcbConsistencyToken token = storeOnNeverTemplate.read(BOUNDARY_A).consistencyToken();
            storeOnNeverTemplate.append(List.of(taggedEventWithId("never", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token));
            readInTheTransaction.set(idsOf(storeOnNeverTemplate.read(BOUNDARY_A).events()));
        });

        assertThat(readInTheTransaction.get()).as("The read ran in the transaction, so it sees the event the append wrote in it").containsExactly("never");
        assertThat(store.count(DcbCriteria.all())).as("The append ran in the caller's transaction too, so the rollback removed its event").isZero();
    }

    @Test
    void a_conditional_append_rolls_back_with_the_callers_transaction_and_leaves_the_markers_when_the_template_is_a_class_proxy_set_to_session_synchronization_never_after_the_store_is_created() {
        MongoTemplate target = new MongoTemplate(databaseFactory);
        ProxyFactory proxyFactory = new ProxyFactory(target);
        proxyFactory.setProxyTargetClass(true);
        MongoTemplate proxy = (MongoTemplate) proxyFactory.getProxy();
        SpringMongoEventStore storeOnProxy = new SpringMongoEventStore(proxy, config("events", new MongoTransactionManager(databaseFactory, SNAPSHOT_AND_MAJORITY)));
        target.setSessionSynchronization(SessionSynchronization.NEVER);
        Map<String, ?> markersBefore = store.read(BOUNDARY_A).consistencyToken().markers();

        aborting(() -> {
            DcbConsistencyToken token = storeOnProxy.read(BOUNDARY_A).consistencyToken();
            storeOnProxy.append(List.of(taggedEventWithId("proxied", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token));
        });

        assertThat(store.count(DcbCriteria.all())).as("The append ran in the caller's transaction whatever the proxy says, so the rollback removed its event").isZero();
        assertThat(store.read(BOUNDARY_A).consistencyToken().markers()).as("The marker increments rolled back too").isEqualTo(markersBefore);
    }

    @Test
    void refuses_a_token_that_a_read_through_another_client_over_the_same_database_and_collection_returned_and_reserves_no_position_and_writes_nothing() {
        try (MongoClient otherClient = MongoClients.create(new ConnectionString(mongoDBContainer.getReplicaSetUrl()))) {
            SimpleMongoClientDatabaseFactory otherFactory = new SimpleMongoClientDatabaseFactory(otherClient, databaseFactory.getMongoDatabase().getName());
            SpringMongoEventStore storeOnOtherClient = new SpringMongoEventStore(new MongoTemplate(otherFactory), config("events", new MongoTransactionManager(otherFactory, SNAPSHOT_AND_MAJORITY)));
            DcbConsistencyToken tokenOfOtherClient = storeOnOtherClient.read(BOUNDARY_A).consistencyToken();
            long counterBefore = counter();

            assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("refused", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(tokenOfOtherClient)))
                    .as("A client object stands in for the deployment, so a token read through another one isn't the store's")
                    .isExactlyInstanceOf(IllegalArgumentException.class).hasMessageContaining("wasn't returned by a read on this event store");

            assertThat(store.count(DcbCriteria.all())).as("A refused append writes nothing").isZero();
            assertThat(counter()).as("A refused append reserves no position").isEqualTo(counterBefore);
        }
    }

    @Test
    void accepts_a_token_that_a_read_on_another_store_instance_through_the_same_database_factory_returned() {
        SpringMongoEventStore otherInstance = new SpringMongoEventStore(new MongoTemplate(databaseFactory), config("events", new MongoTransactionManager(databaseFactory, SNAPSHOT_AND_MAJORITY)));
        DcbConsistencyToken tokenOfOtherInstance = otherInstance.read(BOUNDARY_A).consistencyToken();

        assertThatCode(() -> store.append(List.of(taggedEventWithId("accepted", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(tokenOfOtherInstance)))
                .as("The same database factory and the same collection is the same client")
                .doesNotThrowAnyException();

        assertThat(idsOf(store.read(DcbCriteria.all()).events())).containsExactly("accepted");
    }

    @Test
    void a_before_save_callback_registered_on_the_stores_template_does_not_run_for_a_dcb_append_that_stores_its_events_with_the_driver() {
        SpringMongoEventStore storeOnCallbackTemplate = storeOn(templateWith(new FieldAddingCallback()));

        storeOnCallbackTemplate.append(List.of(taggedEventWithId("unconditional", DEPOSITED, ACCOUNT_A)));
        DcbConsistencyToken token = storeOnCallbackTemplate.read(BOUNDARY_B).consistencyToken();
        storeOnCallbackTemplate.append(List.of(taggedEventWithId("conditional", DEPOSITED, ACCOUNT_B)), failIfEventsMatch(token));

        assertThat(eventsCollection().countDocuments()).as("Both appends stored their event").isEqualTo(2);
        assertThat(storedEvent("unconditional").containsKey(FieldAddingCallback.FIELD)).as("An unconditional DCB append runs no entity callback").isFalse();
        assertThat(storedEvent("conditional").containsKey(FieldAddingCallback.FIELD)).as("A conditional DCB append runs no entity callback").isFalse();
    }

    @Test
    void a_before_save_callback_registered_on_the_stores_template_still_runs_for_a_stream_write() {
        SpringMongoEventStore storeOnCallbackTemplate = storeOn(templateWith(new FieldAddingCallback()));

        storeOnCallbackTemplate.write("stream", List.of(ConformanceEvents.event("written", DEPOSITED)));

        assertThat(storedEvent("written").get(FieldAddingCallback.FIELD)).as("The callback is wired and matches the document type, so the stream write runs it").isEqualTo(FieldAddingCallback.VALUE);
    }

    @Test
    void a_mapping_event_listener_on_the_stores_template_does_not_see_a_dcb_append_but_sees_a_stream_write() {
        SpringMongoEventStore storeOnListenerTemplate = storeOn(templateWithListener(new FieldAddingListener()));

        storeOnListenerTemplate.write("stream", List.of(ConformanceEvents.event("written", DEPOSITED)));
        storeOnListenerTemplate.append(List.of(taggedEventWithId("unconditional", DEPOSITED, ACCOUNT_A)));
        DcbConsistencyToken token = storeOnListenerTemplate.read(BOUNDARY_B).consistencyToken();
        storeOnListenerTemplate.append(List.of(taggedEventWithId("conditional", DEPOSITED, ACCOUNT_B)), failIfEventsMatch(token));

        assertThat(storedEvent("written").get(FieldAddingListener.FIELD)).as("The listener sees the stream write, so it is wired and matches the document type").isEqualTo(FieldAddingListener.VALUE);
        assertThat(storedEvent("unconditional").containsKey(FieldAddingListener.FIELD)).as("An unconditional DCB append publishes no mapping event").isFalse();
        assertThat(storedEvent("conditional").containsKey(FieldAddingListener.FIELD)).as("A conditional DCB append publishes no mapping event").isFalse();
    }

    @Test
    void a_dcb_command_in_a_transaction_manager_session_rolls_back_with_it_when_the_stores_template_is_bound_to_another_session_set_to_session_synchronization_never() {
        try (ClientSession sessionA = databaseFactory.getSession(ClientSessionOptions.builder().build())) {
            MongoDatabaseFactory boundToA = databaseFactory.withSession(sessionA);
            MongoTemplate templateBoundToA = new MongoTemplate(boundToA);
            SpringMongoEventStore storeOnBoundTemplate = new SpringMongoEventStore(templateBoundToA, config("events", new MongoTransactionManager(boundToA, SNAPSHOT_AND_MAJORITY)));
            templateBoundToA.setSessionSynchronization(SessionSynchronization.NEVER);
            TransactionTemplate transactionInSessionB = new TransactionTemplate(new MongoTransactionManager(boundToA, SNAPSHOT_AND_MAJORITY));
            Map<String, ?> markersBefore = store.read(BOUNDARY_A).consistencyToken().markers();

            transactionInSessionB.executeWithoutResult(status -> {
                status.setRollbackOnly();
                DcbConsistencyToken token = storeOnBoundTemplate.read(BOUNDARY_A).consistencyToken();
                storeOnBoundTemplate.append(List.of(taggedEventWithId("conditional", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token));
                storeOnBoundTemplate.append(List.of(taggedEventWithId("unconditional", DEPOSITED, ACCOUNT_B)));
            });

            assertThat(store.count(DcbCriteria.all())).as("The commands ran in the transaction's session, not in the one the template is bound to, so the rollback removed both events").isZero();
            assertThat(store.read(BOUNDARY_A).consistencyToken().markers()).as("The marker increments rolled back too").isEqualTo(markersBefore);
        }
    }

    @Test
    void a_read_through_a_template_on_a_factory_bound_to_a_session_with_a_transaction_in_force_is_refused_when_no_spring_transaction_is_bound() {
        try (ClientSession session = client.startSession()) {
            SpringMongoEventStore storeOnBoundTemplate = storeOnTemplateBoundTo(session);
            session.startTransaction(SNAPSHOT_AND_MAJORITY);
            try {
                assertThatThrownBy(() -> storeOnBoundTemplate.read(BOUNDARY_A))
                        .as("The factory reports a transaction but no Spring transaction holds its session, so the read can't tell which transaction it reads in")
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("reports a transaction in force");
            } finally {
                session.abortTransaction();
            }
        }
    }

    @Test
    void an_exists_through_a_template_set_to_session_synchronization_never_on_a_factory_bound_to_a_session_with_a_transaction_in_force_is_refused_when_no_spring_transaction_is_bound() {
        try (ClientSession session = client.startSession()) {
            SpringMongoEventStore storeOnNeverTemplate = storeOnNeverTemplateBoundTo(session);
            session.startTransaction();
            try {
                assertThatThrownBy(() -> storeOnNeverTemplate.exists(BOUNDARY_A))
                        .as("The factory reports a transaction but no Spring transaction holds its session, so the check can't tell which transaction it reads in")
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("reports a transaction in force");
            } finally {
                session.abortTransaction();
            }
        }
    }

    @Test
    void a_count_through_a_template_set_to_session_synchronization_never_on_a_factory_bound_to_a_session_with_a_transaction_in_force_is_refused_when_no_spring_transaction_is_bound() {
        try (ClientSession session = client.startSession()) {
            SpringMongoEventStore storeOnNeverTemplate = storeOnNeverTemplateBoundTo(session);
            session.startTransaction();
            try {
                assertThatThrownBy(() -> storeOnNeverTemplate.count(BOUNDARY_A))
                        .as("The factory reports a transaction but no Spring transaction holds its session, so the count can't tell which transaction it reads in")
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("reports a transaction in force");
            } finally {
                session.abortTransaction();
            }
        }
    }

    @Test
    void a_read_through_a_template_on_a_factory_bound_to_a_session_with_no_transaction_in_force_reads_and_stamps_a_token_for_use_outside_a_transaction() {
        store.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT_A)));
        try (ClientSession session = client.startSession()) {
            SpringMongoEventStore storeOnBoundTemplate = storeOnTemplateBoundTo(session);

            DcbConsistencyToken token = storeOnBoundTemplate.read(BOUNDARY_A).consistencyToken();

            assertThatCode(() -> storeOnBoundTemplate.append(List.of(taggedEventWithId("conditional", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(token)))
                    .as("With no transaction in force the read is outside a transaction, so the token can be used with no transaction")
                    .doesNotThrowAnyException();
        }
        assertThat(idsOf(store.read(BOUNDARY_A).events())).containsExactly("seed", "conditional");
    }

    @Test
    void keeps_the_position_counter_at_the_positions_it_reserved_when_the_caller_aborts_the_transaction_of_the_session_a_template_from_with_session_is_bound_to() {
        try (ClientSession session = client.startSession()) {
            SpringMongoEventStore storeOnBoundTemplate = storeOnTemplateBoundTo(session);
            session.startTransaction(SNAPSHOT_AND_MAJORITY);
            DcbAppendResult first;
            try {
                first = storeOnBoundTemplate.append(List.of(taggedEventWithId("first", DEPOSITED, ACCOUNT_A)));
            } finally {
                session.abortTransaction();
            }

            assertThat(storeOnBoundTemplate.currentPosition()).as("The events are committed, so the counter must not be rolled back below their positions").isGreaterThanOrEqualTo(first.lastSequencePosition());

            DcbAppendResult second = storeOnBoundTemplate.append(List.of(taggedEventWithId("second", DEPOSITED, ACCOUNT_A)));
            assertThat(second.firstSequencePosition()).as("The next append gets positions after the committed ones").isGreaterThan(first.lastSequencePosition());
            assertThat(idsOf(store.read(BOUNDARY_A).events())).containsExactly("first", "second");
        }
    }

    @Test
    void confirms_an_append_from_the_committed_state_when_the_transaction_of_the_session_a_template_from_with_session_is_bound_to_has_deleted_its_events() {
        try (ClientSession session = client.startSession()) {
            SpringMongoEventStore storeOnBoundTemplate = storeOnTemplateBoundTo(session);
            DcbAppendResult appended = storeOnBoundTemplate.append(List.of(taggedEventWithId("committed", DEPOSITED, ACCOUNT_A)));
            assertThat(storeOnBoundTemplate.isConfirmed(appended)).as("The control of the check below: the events are confirmed before the transaction deletes them").isTrue();
            session.startTransaction(SNAPSHOT_AND_MAJORITY);
            try {
                client.getDatabase(databaseFactory.getMongoDatabase().getName()).getCollection("events").deleteMany(session, new Document());

                assertThat(storeOnBoundTemplate.isConfirmed(appended)).as("The events are still committed, only the caller's transaction has deleted them").isTrue();
            } finally {
                session.abortTransaction();
            }
        }
    }

    @Test
    void reads_in_position_order_the_events_written_in_the_transaction_after_its_snapshot_when_the_template_from_with_session_is_set_to_session_synchronization_never() {
        try (ClientSession session = client.startSession()) {
            MongoDatabaseFactory boundToSession = databaseFactory.withSession(session);
            MongoTemplate template = new MongoTemplate(boundToSession);
            SpringMongoEventStore storeOnBoundTemplate = new SpringMongoEventStore(template, config("events", new MongoTransactionManager(boundToSession, SNAPSHOT_AND_MAJORITY)));
            template.setSessionSynchronization(SessionSynchronization.NEVER);
            session.startTransaction(SNAPSHOT_AND_MAJORITY);
            try {
                storeOnBoundTemplate.write("stream-a", List.of(ConformanceEvents.event("first", DEPOSITED)));
                storeOnBoundTemplate.write("stream-b", List.of(ConformanceEvents.event("second", DEPOSITED)));

                List<String> read;
                try (Stream<CloudEvent> events = storeOnBoundTemplate.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
                    read = idsOf(events.toList());
                }

                assertThat(read).as("The read is in the transaction, so it sees the events both writes stored in it").containsExactly("first", "second");
            } finally {
                session.abortTransaction();
            }
        }
    }

    private SpringMongoEventStore storeOnNeverTemplateBoundTo(ClientSession session) {
        MongoDatabaseFactory boundToSession = databaseFactory.withSession(session);
        MongoTemplate template = new MongoTemplate(boundToSession);
        SpringMongoEventStore storeOnBoundTemplate = new SpringMongoEventStore(template, config("events", new MongoTransactionManager(boundToSession, SNAPSHOT_AND_MAJORITY)));
        template.setSessionSynchronization(SessionSynchronization.NEVER);
        return storeOnBoundTemplate;
    }

    // Built before the session starts its transaction, as a template from withSession is in a caller that opens the transaction later
    private SpringMongoEventStore storeOnTemplateBoundTo(ClientSession session) {
        MongoDatabaseFactory boundToSession = databaseFactory.withSession(session);
        return new SpringMongoEventStore(new MongoTemplate(boundToSession), config("events", new MongoTransactionManager(boundToSession, SNAPSHOT_AND_MAJORITY)));
    }

    private RoutingDatabaseFactory routingFactoryOnDatabase(String database) {
        client.getDatabase("routing-a").drop();
        client.getDatabase("routing-b").drop();
        return new RoutingDatabaseFactory(client, database);
    }

    private SpringMongoEventStore routedStoreOn(RoutingDatabaseFactory routing) {
        return new SpringMongoEventStore(new MongoTemplate(routing), config("events", new MongoTransactionManager(routing, SNAPSHOT_AND_MAJORITY)));
    }

    private long eventsIn(String database) {
        return client.getDatabase(database).getCollection("events").countDocuments();
    }

    private static final class RoutingDatabaseFactory extends SimpleMongoClientDatabaseFactory {
        private volatile String database;

        RoutingDatabaseFactory(MongoClient client, String database) {
            super(client, database);
            this.database = database;
        }

        void routeTo(String database) {
            this.database = database;
        }

        @Override
        public com.mongodb.client.MongoDatabase getMongoDatabase() {
            return getMongoDatabase(database);
        }
    }

    private void committing(Runnable body) {
        callersTransaction.executeWithoutResult(status -> body.run());
    }

    private void aborting(Runnable body) {
        callersTransaction.executeWithoutResult(status -> {
            status.setRollbackOnly();
            body.run();
        });
    }

    private MongoTemplate templateWith(BeforeSaveCallback<Document> callback) {
        MongoTemplate template = new MongoTemplate(databaseFactory);
        template.setEntityCallbacks(EntityCallbacks.create(callback));
        return template;
    }

    private MongoTemplate templateWithListener(FieldAddingListener listener) {
        MongoTemplate template = new MongoTemplate(databaseFactory);
        GenericApplicationContext context = new GenericApplicationContext();
        context.addApplicationListener(listener);
        context.refresh();
        template.setApplicationContext(context);
        return template;
    }

    private SpringMongoEventStore storeOn(MongoTemplate template) {
        return new SpringMongoEventStore(template, config("events", new MongoTransactionManager(databaseFactory, SNAPSHOT_AND_MAJORITY)));
    }

    private MongoCollection<Document> eventsCollection() {
        return databaseFactory.getMongoDatabase().getCollection("events");
    }

    private Document storedEvent(String id) {
        return requireNonNull(eventsCollection().find(new Document("id", id)).first());
    }

    private static final class FieldAddingCallback implements BeforeSaveCallback<Document> {
        static final String FIELD = "addedByCallback";
        static final String VALUE = "yes";

        @Override
        public Document onBeforeSave(Document entity, Document document, String collection) {
            document.put(FIELD, VALUE);
            return entity;
        }
    }

    private static final class FieldAddingListener extends AbstractMongoEventListener<Document> {
        static final String FIELD = "addedByListener";
        static final String VALUE = "yes";

        @Override
        public void onBeforeSave(BeforeSaveEvent<Document> event) {
            event.getDocument().put(FIELD, VALUE);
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

    private static List<Throwable> causeChainOf(Throwable failure) {
        List<Throwable> chain = new ArrayList<>();
        for (Throwable t = failure; t != null && !chain.contains(t); t = t.getCause()) {
            chain.add(t);
        }
        return chain;
    }

    private static List<String> idsOf(List<CloudEvent> events) {
        return events.stream().map(CloudEvent::getId).toList();
    }

    private static EventStoreConfig config(String collection, MongoTransactionManager transactionManager) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(collection)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }
}
