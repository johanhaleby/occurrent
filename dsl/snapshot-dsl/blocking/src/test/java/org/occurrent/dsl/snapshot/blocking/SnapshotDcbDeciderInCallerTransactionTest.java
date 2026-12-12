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


package org.occurrent.dsl.snapshot.blocking;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.application.service.blocking.TransactionExecutor;
import org.occurrent.application.service.blocking.dcb.GenericDcbApplicationService;
import org.occurrent.application.service.spring.SpringTransactionExecutor;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.dsl.dcb.DcbDecider;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.dsl.snapshot.DcbSnapshotKeys;
import org.occurrent.dsl.snapshot.Snapshot;
import org.occurrent.dsl.snapshot.SnapshotOptions;
import org.occurrent.dsl.snapshot.SnapshotPolicy;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbMarkerVersions;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.synchronous.blocking.SynchronousSubscriptionModel;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.DefaultTransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A snapshot decider with a synchronous subscription, run in a transaction the caller owns and in a caller's scope that
 * has transaction synchronization but no transaction. Over a MongoDB event store the service refuses such a command
 * before it reads unless its executor opens the transaction the append runs in.
 */
@Testcontainers
@DisplayName("SnapshotDcbDeciderApplicationService in a caller's transaction over SpringMongoEventStore")
@DisplayNameGeneration(ReplaceUnderscores.class)
class SnapshotDcbDeciderInCallerTransactionTest {

    private static final String ACCOUNT = "acct";

    private static final String SIDE_EFFECTS = "side_effects";

    private static final String EXECUTOR_MUST_OPEN = "needs its transaction executor to open the transaction the append runs in";

    // enableTestCommands lets the server accept configureFailPoint. withCommand replaces the whole command line, so the
    // replica set name ReplicaSetReadyMongoDBContainer configures is repeated.
    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private MongoTransactionManager transactionManager;
    private MongoTemplate mongoTemplate;
    private CloudEventConverter<DomainEvent> converter;
    private SpringMongoEventStore eventStore;
    private SnapshotStore<List<String>> snapshots;
    private SynchronousSubscriptionModel subscriptions;
    private List<CloudEvent> seenBySubscription;
    private GenericDcbApplicationService<DomainEvent> applicationService;
    private SnapshotDcbDeciderApplicationService<DomainEvent> service;
    private SnapshotDcbDecider<Add, List<String>, DomainEvent> decider;

    @BeforeEach
    void wire_a_snapshot_decider_with_a_synchronous_subscription() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".snapshotdecidertx");
        mongoClient = MongoClients.create(connectionString);
        SimpleMongoClientDatabaseFactory databaseFactory = new SimpleMongoClientDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase()));
        transactionManager = new MongoTransactionManager(databaseFactory, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build());
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .transactionConfig(transactionManager)
                .build();
        mongoTemplate = new MongoTemplate(databaseFactory);
        eventStore = new SpringMongoEventStore(mongoTemplate, config);
        converter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        subscriptions = new SynchronousSubscriptionModel();
        seenBySubscription = new CopyOnWriteArrayList<>();
        subscriptions.subscribe("names", seenBySubscription::add);
        snapshots = SnapshotStore.inMemory();
        applicationService = applicationServiceWith(new SpringTransactionExecutor(transactionManager));
        service = new SnapshotDcbDeciderApplicationService<>(applicationService);
        decider = snapshotDeciderOver(names());
    }

    @AfterEach
    void switch_off_fail_point_and_close_client() {
        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
        mongoClient.close();
    }

    @Test
    void the_callers_transaction_commits_when_it_catches_the_refusal_of_a_snapshot_decider_whose_executor_joined_it() {
        saveASnapshotThatDisagreesWithTheStore();
        Snapshot<List<String>> before = snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).orElseThrow();
        AtomicReference<List<String>> state = new AtomicReference<>();
        AtomicReference<Throwable> caught = new AtomicReference<>();

        Throwable thrown = catchThrowable(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            caught.set(catchThrowable(() -> state.set(service.executeAndReturnState(new Add("second"), decider))));
            appendSeed();
        }));

        assertAll(
                () -> assertThat(caught.get()).as("what the caller caught, since the executor joined a transaction it didn't open").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(thrown).as("what the caller's commit threw").isNull(),
                () -> assertThat(state.get()).as("the state returned").isNull(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored after the commit, the seed and the caller's own write").hasSize(2),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty(),
                () -> assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria()))).as("the snapshot after the refusal").contains(before)
        );
    }

    @Test
    void a_snapshot_deciders_command_in_a_callers_transaction_the_executor_joins_is_refused_before_it_reads() {
        saveASnapshotThatDisagreesWithTheStore();
        Snapshot<List<String>> before = snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).orElseThrow();

        Throwable thrown = catchThrowable(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> service.execute(new Add("second"), decider)));

        assertAll(
                () -> assertThat(thrown).as("what the caller got, since the executor joined a transaction it didn't open").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(1),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty(),
                () -> assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria()))).as("the snapshot after the refusal").contains(before)
        );
    }

    @Test
    void a_transaction_the_executor_owns_saves_a_snapshot_at_marker_versions_and_the_next_execute_resumes_from_it() {
        appendSeed();
        service.execute(new Add("first"), decider);

        assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria()))).as("the snapshot saved by the first execute").isPresent();
        Snapshot<List<String>> saved = snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).orElseThrow();
        snapshots.save(DcbSnapshotKeys.canonicalKey(criteria()), Snapshot.atMarkerVersions(List.of("snapshot-only"), saved.markerVersions().orElseThrow(), saved.highestFoldedPosition(), 1));

        List<String> state = service.executeAndReturnState(new Add("second"), decider);

        assertAll(
                () -> assertThat(state).as("the state, resumed from the snapshot so only the tail was read").containsExactly("snapshot-only", "second"),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(3),
                () -> assertThat(seenBySubscription).as("events the subscription saw").hasSize(2),
                () -> assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).orElseThrow().state()).as("the snapshot saved by the second execute").containsExactly("snapshot-only", "second")
        );
    }

    @Test
    void a_callers_own_transaction_saves_no_snapshot_since_the_command_is_refused_before_it_reads() {
        appendSeed();

        Throwable thrown = catchThrowable(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> service.execute(new Add("first"), decider)));

        assertAll(
                () -> assertThat(thrown).as("what the caller got, since the executor joined a transaction it didn't open").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(1),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty(),
                () -> assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria()))).as("the snapshot saved").isEmpty()
        );
    }

    @ParameterizedTest(name = "propagation behavior {0}")
    @ValueSource(ints = {TransactionDefinition.PROPAGATION_REQUIRED, TransactionDefinition.PROPAGATION_NOT_SUPPORTED})
    void a_command_in_the_callers_transaction_is_refused_before_it_reads_when_the_executor_joins_or_suspends_that_transaction(int propagationBehavior) {
        GenericDcbApplicationService<DomainEvent> service = applicationServiceOnPropagation(propagationBehavior);
        List<Integer> eventsSeen = new CopyOnWriteArrayList<>();

        Throwable thrown = catchThrowable(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> service.execute(criteria(), appendingAndRecordingWhatItSees("first", eventsSeen))));

        assertAll(
                () -> assertThat(thrown).as("what the caller got, since the executor opened no transaction").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(eventsSeen).as("events each decision saw, none since no decision ran").isEmpty(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").isEmpty(),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty()
        );
    }

    @Test
    void a_second_command_in_the_callers_transaction_sees_the_first_ones_event_when_the_executor_opens_a_transaction_of_its_own() {
        GenericDcbApplicationService<DomainEvent> service = applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        List<Integer> eventsSeen = new CopyOnWriteArrayList<>();

        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            service.execute(criteria(), appendingAndRecordingWhatItSees("first", eventsSeen));
            service.execute(criteria(), appendingAndRecordingWhatItSees("second", eventsSeen));
        });

        assertAll(
                () -> assertThat(eventsSeen).as("events each decision saw").containsExactly(0, 1),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored after the commit").hasSize(2)
        );
    }

    @Test
    void a_command_in_the_callers_transaction_sees_what_another_writer_committed_when_the_executor_opens_a_transaction_of_its_own() {
        GenericDcbApplicationService<DomainEvent> service = applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        List<Integer> eventsSeen = new CopyOnWriteArrayList<>();

        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            // A read of something else starts the caller's snapshot, and the other writer commits after it
            eventStore.read(DcbCriteria.tags(Tag.of("name", "unrelated")));
            CompletableFuture.runAsync(this::appendSeed).join();
            service.execute(criteria(), appendingAndRecordingWhatItSees("mine", eventsSeen));
        });

        assertAll(
                () -> assertThat(eventsSeen).as("events the decision saw").containsExactly(1),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored after the commit").hasSize(2)
        );
    }

    @Test
    void a_snapshot_deciders_second_command_folds_the_first_ones_event_when_the_executor_opens_a_transaction_of_its_own() {
        SnapshotDcbDeciderApplicationService<DomainEvent> service = new SnapshotDcbDeciderApplicationService<>(applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_REQUIRES_NEW));
        AtomicReference<List<String>> state = new AtomicReference<>();

        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            service.execute(new Add("first"), decider);
            state.set(service.executeAndReturnState(new Add("second"), decider));
        });

        assertThat(state.get()).as("the state after the second command").containsExactly("first", "second");
    }

    @ParameterizedTest(name = "caller {0}")
    @ValueSource(strings = {"PROPAGATION_NOT_SUPPORTED", "PROPAGATION_SUPPORTS"})
    void a_snapshot_deciders_command_in_a_callers_scope_without_a_transaction_stores_its_event_when_the_executor_opens_a_transaction(String callerScope) {
        appendSeed();
        TransactionTemplate caller = new TransactionTemplate(transactionManager, new DefaultTransactionDefinition(propagation(callerScope)));
        SnapshotDcbDeciderApplicationService<DomainEvent> service = new SnapshotDcbDeciderApplicationService<>(applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_REQUIRES_NEW));

        Throwable thrown = catchThrowable(() -> caller.executeWithoutResult(status -> service.execute(new Add("first"), decider)));

        assertAll(
                () -> assertThat(thrown).as("what execute threw").isNull(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(2),
                () -> assertThat(seenBySubscription).as("events the subscription saw").hasSize(1)
        );
    }

    @ParameterizedTest(name = "caller {0}, executor {1}")
    @MethodSource("callerScopesWithoutATransactionAndExecutorPropagationsThatOpenNone")
    void a_snapshot_deciders_command_in_a_callers_scope_without_a_transaction_is_refused_before_it_reads_on_an_executor_that_opens_no_transaction(String callerScope, String executorPropagation) {
        appendSeed();
        TransactionTemplate caller = new TransactionTemplate(transactionManager, new DefaultTransactionDefinition(propagation(callerScope)));
        SnapshotDcbDeciderApplicationService<DomainEvent> service = new SnapshotDcbDeciderApplicationService<>(applicationServiceOnPropagation(propagation(executorPropagation)));

        Throwable thrown = catchThrowable(() -> caller.executeWithoutResult(status -> service.execute(new Add("first"), decider)));

        assertAll(
                () -> assertThat(thrown).as("what execute threw, since the executor opened no transaction").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(1),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty(),
                () -> assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria()))).as("the snapshot saved").isEmpty()
        );
    }

    @ParameterizedTest(name = "caller {0}")
    @ValueSource(strings = {"PROPAGATION_NOT_SUPPORTED", "PROPAGATION_SUPPORTS"})
    void an_execute_with_no_snapshot_in_a_callers_scope_without_a_transaction_stores_its_event_when_the_executor_opens_a_transaction(String callerScope) {
        appendSeed();
        TransactionTemplate caller = new TransactionTemplate(transactionManager, new DefaultTransactionDefinition(propagation(callerScope)));
        GenericDcbApplicationService<DomainEvent> service = applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_REQUIRES_NEW);

        Throwable thrown = catchThrowable(() -> caller.executeWithoutResult(status -> service.execute(criteria(), events -> List.of(nameWasChanged("first")))));

        assertAll(
                () -> assertThat(thrown).as("what execute threw").isNull(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(2),
                () -> assertThat(seenBySubscription).as("events the subscription saw").hasSize(1)
        );
    }

    @ParameterizedTest(name = "caller {0}, executor {1}")
    @MethodSource("callerScopesWithoutATransactionAndExecutorPropagationsThatOpenNone")
    void an_execute_with_no_snapshot_in_a_callers_scope_without_a_transaction_is_refused_before_it_reads_on_an_executor_that_opens_no_transaction(String callerScope, String executorPropagation) {
        appendSeed();
        TransactionTemplate caller = new TransactionTemplate(transactionManager, new DefaultTransactionDefinition(propagation(callerScope)));
        GenericDcbApplicationService<DomainEvent> service = applicationServiceOnPropagation(propagation(executorPropagation));
        List<Integer> eventsSeen = new CopyOnWriteArrayList<>();

        Throwable thrown = catchThrowable(() -> caller.executeWithoutResult(status -> service.execute(criteria(), appendingAndRecordingWhatItSees("first", eventsSeen))));

        assertAll(
                () -> assertThat(thrown).as("what execute threw, since the executor opened no transaction").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(eventsSeen).as("events the decision saw, none since it never ran").isEmpty(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(1),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty()
        );
    }

    @Test
    void a_snapshot_decider_with_a_saved_snapshot_is_refused_before_it_reads_in_a_callers_scope_without_a_transaction_on_an_executor_that_opens_no_transaction() {
        saveASnapshotThatDisagreesWithTheStore();
        Snapshot<List<String>> before = snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria())).orElseThrow();
        SnapshotDcbDeciderApplicationService<DomainEvent> supporting = new SnapshotDcbDeciderApplicationService<>(applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_SUPPORTS));
        AtomicReference<List<String>> state = new AtomicReference<>();

        Throwable thrown = catchThrowable(() -> callerScopeWithoutATransaction().executeWithoutResult(status -> state.set(supporting.executeAndReturnState(new Add("second"), decider))));

        assertAll(
                () -> assertThat(thrown).as("what the scope threw, since the executor opened no transaction").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(state.get()).as("the state returned").isNull(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(1),
                () -> assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria()))).as("the snapshot after the refusal").contains(before)
        );
    }

    @Test
    void a_plain_command_in_a_callers_scope_without_a_transaction_is_refused_before_a_snapshot_decider_can_fold_its_event() {
        appendSeed();
        GenericDcbApplicationService<DomainEvent> plain = applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_SUPPORTS);
        SnapshotDcbDeciderApplicationService<DomainEvent> supporting = new SnapshotDcbDeciderApplicationService<>(plain);
        List<Integer> eventsSeen = new CopyOnWriteArrayList<>();
        AtomicReference<List<String>> state = new AtomicReference<>();

        Throwable thrown = catchThrowable(() -> callerScopeWithoutATransaction().executeWithoutResult(status -> {
            plain.execute(criteria(), appendingAndRecordingWhatItSees("plain", eventsSeen));
            state.set(supporting.executeAndReturnState(new Add("second"), decider));
        }));

        assertAll(
                () -> assertThat(thrown).as("what the scope threw, since the executor opened no transaction").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(eventsSeen).as("events the plain decision saw, none since it never ran").isEmpty(),
                () -> assertThat(state.get()).as("the snapshot decider's state, never reached").isNull(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(1)
        );
    }

    private TransactionTemplate callerScopeWithoutATransaction() {
        return new TransactionTemplate(transactionManager, new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_SUPPORTS));
    }

    private static Stream<Arguments> callerScopesWithoutATransactionAndExecutorPropagationsThatOpenNone() {
        return Stream.of("PROPAGATION_NOT_SUPPORTED", "PROPAGATION_SUPPORTS").flatMap(callerScope ->
                Stream.of("PROPAGATION_NOT_SUPPORTED", "PROPAGATION_SUPPORTS", "PROPAGATION_NEVER").map(executorPropagation -> Arguments.of(callerScope, executorPropagation)));
    }

    private static int propagation(String name) {
        return switch (name) {
            case "PROPAGATION_NOT_SUPPORTED" -> TransactionDefinition.PROPAGATION_NOT_SUPPORTED;
            case "PROPAGATION_SUPPORTS" -> TransactionDefinition.PROPAGATION_SUPPORTS;
            case "PROPAGATION_NEVER" -> TransactionDefinition.PROPAGATION_NEVER;
            default -> throw new IllegalArgumentException(name);
        };
    }

    @Test
    void a_write_the_domain_function_makes_to_another_collection_is_rolled_back_when_it_then_throws() {
        appendSeed();
        IllegalStateException failure = new IllegalStateException("from the domain function");
        AtomicBoolean written = new AtomicBoolean();
        SnapshotDcbDecider<Add, List<String>, DomainEvent> writingThenFailing = snapshotDeciderOver(new Decider<>() {
            @Override
            public List<String> initialState() {
                return List.of();
            }

            @NonNull
            @Override
            public List<DomainEvent> decide(@NonNull Add command, List<String> state) {
                mongoTemplate.insert(new Document("_id", "written by the domain function"), SIDE_EFFECTS);
                written.set(true);
                throw failure;
            }

            @Override
            public List<String> evolve(List<String> state, @NonNull DomainEvent event) {
                return state;
            }
        });

        Throwable thrown = catchThrowable(() -> service.execute(new Add("first"), writingThenFailing));

        assertAll(
                () -> assertThat(thrown).as("what execute threw").isSameAs(failure),
                () -> assertThat(written).as("the domain function wrote before it threw").isTrue(),
                () -> assertThat(mongoTemplate.getCollection(SIDE_EFFECTS).countDocuments()).as("documents the domain function left in the other collection").isZero()
        );
    }

    @Test
    void a_transient_failure_of_the_first_read_is_retried_by_the_executor_and_the_command_succeeds() {
        appendSeed();
        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", new Document("times", 1))
                .append("data", new Document("failCommands", List.of("find", "aggregate"))
                        .append("errorCode", 112)
                        .append("errorLabels", List.of("TransientTransactionError"))));

        Throwable thrown = catchThrowable(() -> service.execute(new Add("first"), decider));

        assertAll(
                () -> assertThat(thrown).as("what execute threw").isNull(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(2),
                () -> assertThat(seenBySubscription).as("events the subscription saw").hasSize(1),
                () -> assertThat(snapshots.findLatest(DcbSnapshotKeys.canonicalKey(criteria()))).as("the snapshot saved, which needs the retried read to report versions").isPresent()
        );
    }

    @Test
    void a_command_with_a_synchronous_handler_is_refused_before_it_reads_on_an_executor_that_opens_no_transaction() {
        appendSeed();
        List<CloudEvent> seenByAnotherHandler = new CopyOnWriteArrayList<>();
        subscriptions.subscribe("failing", event -> {
            seenByAnotherHandler.add(event);
            throw new IllegalStateException("from the handler");
        });
        SnapshotDcbDeciderApplicationService<DomainEvent> notSupportingTransactions = new SnapshotDcbDeciderApplicationService<>(applicationServiceOnPropagation(TransactionDefinition.PROPAGATION_NOT_SUPPORTED));

        Throwable thrown = catchThrowable(() -> notSupportingTransactions.execute(new Add("first"), decider));

        assertAll(
                () -> assertThat(thrown).as("what execute threw, since a handler that throws couldn't roll back an append outside a transaction").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored").hasSize(1),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty(),
                () -> assertThat(seenByAnotherHandler).as("events the failing handler saw").isEmpty()
        );
    }

    @Test
    void the_callers_transaction_commits_when_it_catches_the_refusal_of_an_executor_that_joined_it() {
        AtomicReference<Throwable> caught = new AtomicReference<>();
        List<Integer> eventsSeen = new CopyOnWriteArrayList<>();

        Throwable thrown = catchThrowable(() -> new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            caught.set(catchThrowable(() -> applicationService.execute(criteria(), appendingAndRecordingWhatItSees("first", eventsSeen))));
            appendSeed();
        }));

        assertAll(
                () -> assertThat(caught.get()).as("what the caller caught, since the executor joined a transaction it didn't open").isInstanceOf(IllegalStateException.class).hasMessageContaining(EXECUTOR_MUST_OPEN),
                () -> assertThat(thrown).as("what the caller's commit threw").isNull(),
                () -> assertThat(eventsSeen).as("events the decision saw, none since it never ran").isEmpty(),
                () -> assertThat(eventStore.read(criteria()).events()).as("events stored after the commit, only the caller's own write").hasSize(1),
                () -> assertThat(seenBySubscription).as("events the subscription saw").isEmpty()
        );
    }

    private Function<List<DomainEvent>, List<DomainEvent>> appendingAndRecordingWhatItSees(String name, List<Integer> eventsSeen) {
        return events -> {
            eventsSeen.add(events.size());
            return List.of(nameWasChanged(name));
        };
    }

    private SnapshotDcbDecider<Add, List<String>, DomainEvent> snapshotDeciderOver(Decider<Add, List<String>, DomainEvent> decider) {
        return SnapshotDcbDecider.from(DcbDecider.from(decider, command -> criteria(), event -> Set.of(tag())), snapshots, SnapshotOptions.of(1, SnapshotPolicy.always()));
    }

    private GenericDcbApplicationService<DomainEvent> applicationServiceOnPropagation(int propagationBehavior) {
        return applicationServiceWith(new SpringTransactionExecutor(new TransactionTemplate(transactionManager, new DefaultTransactionDefinition(propagationBehavior))));
    }

    private GenericDcbApplicationService<DomainEvent> applicationServiceWith(TransactionExecutor transactionExecutor) {
        return GenericDcbApplicationService.builder(eventStore, converter)
                .tagGenerator((DomainEvent event) -> Set.of(tag()))
                .synchronousSubscriptions(subscriptions)
                .transactionExecutor(transactionExecutor)
                .build();
    }

    /**
     * The snapshot holds a state the store doesn't, so a read that resumed from it would show up in the state.
     */
    private void saveASnapshotThatDisagreesWithTheStore() {
        long position = appendSeed();
        DcbMarkerVersions versions = eventStore.read(criteria(), DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        snapshots.save(DcbSnapshotKeys.canonicalKey(criteria()), Snapshot.atMarkerVersions(List.of("snapshot-only"), versions, position, 1));
    }

    private long appendSeed() {
        return eventStore.append(new ArrayList<>(converter.toCloudEvents(List.of(nameWasChanged("seed"))).stream().map(ce -> DcbCloudEvents.withTags(ce, List.of(tag()))).toList())).lastSequencePosition();
    }

    private static NameWasChanged nameWasChanged(String name) {
        return new NameWasChanged(UUID.randomUUID().toString(), LocalDateTime.now(), "name", name);
    }

    private static DcbCriteria criteria() {
        return DcbCriteria.tags(tag());
    }

    private static Tag tag() {
        return Tag.of("name", ACCOUNT);
    }

    private record Add(String name) {
    }

    private static Decider<Add, List<String>, DomainEvent> names() {
        return new Decider<>() {
            @Override
            public List<String> initialState() {
                return List.of();
            }

            @NonNull
            @Override
            public List<DomainEvent> decide(@NonNull Add command, List<String> state) {
                return List.of(nameWasChanged(command.name()));
            }

            @Override
            public List<String> evolve(List<String> state, @NonNull DomainEvent event) {
                List<String> next = new ArrayList<>(state);
                next.add(event.name());
                return next;
            }
        };
    }
}
