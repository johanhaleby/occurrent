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
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.UpdateOptions;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendConditionNotFulfilledException;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.WriteConditionNotFulfilledException;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbMarkerVersions;
import org.occurrent.eventstore.api.dcb.DcbMarkerVersions.MarkerVersion;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.DcbSnapshotInvalidException;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.api.dcb.internal.DcbMarkerVersionsSupport;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.tck.ConcurrentRendezvous;
import org.occurrent.tck.ConcurrentRendezvous.Outcome;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.SessionSynchronization;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static com.mongodb.client.model.Filters.eq;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel.CHECKPOINT_EPOCH;
import static org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel.CHECKPOINT_STAMPED;
import static org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel.CHECKPOINT_VERSION;
import static org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel.EVENT_MARKER_VERSIONS;

/**
 * What the Spring blocking store writes to make marker versions work, how it behaves when its settings or its own
 * snapshot transaction change what it can report, and what it reports inside a Spring transaction the caller owns.
 * What a caller sees of marker versions on every store is asserted by
 * {@link org.occurrent.tck.eventstore.blocking.DcbMarkerVersionsConformance}.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreDcbMarkerVersionsTest {

    private static final TransactionOptions SNAPSHOT_AND_MAJORITY = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build();
    private static final URI SOURCE = URI.create("urn:test");
    private static final String EVENTS = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT_A = "account:a1";
    private static final String ACCOUNT_B = "account:b1";
    private static final String KEY_A = "tag:" + ACCOUNT_A;
    private static final String KEY_B = "tag:" + ACCOUNT_B;
    private static final String KEY_DEPOSITED = DcbMarkerVersionsSupport.stripeKey(DEPOSITED, 0);
    private static final String KEY_D = DcbMarkerVersionsSupport.stripeKey("D", 0);
    private static final DcbCriteria BOUNDARY_A = DcbCriteria.tags(Tag.parse(ACCOUNT_A));
    private static final DcbCriteria BOUNDARY_B = DcbCriteria.tags(Tag.parse(ACCOUNT_B));

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private MongoDatabase database;
    private SimpleMongoClientDatabaseFactory databaseFactory;
    private MongoTransactionManager transactionManager;
    private TransactionTemplate callerTransactions;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void create_spring_blocking_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".markerversions");
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(requireNonNull(connectionString.getDatabase()));
        // A session Spring binds to a scope without a transaction starts its transaction at the session's defaults, and a
        // DCB read in it needs read concern snapshot
        databaseFactory = new SimpleMongoClientDatabaseFactory(mongoClient, database.getName()) {
            @Override
            public ClientSession getSession(ClientSessionOptions options) {
                return super.getSession(ClientSessionOptions.builder(options).defaultTransactionOptions(SNAPSHOT_AND_MAJORITY).build());
            }
        };
        transactionManager = new MongoTransactionManager(databaseFactory, SNAPSHOT_AND_MAJORITY);
        callerTransactions = new TransactionTemplate(transactionManager);
        eventStore = storeOver(config -> {
        });
    }

    @AfterEach
    void close_mongo_client() {
        mongoClient.close();
    }

    @Test
    void an_append_gives_every_marker_it_touches_an_epoch_and_a_stamped_count_equal_to_its_version() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        eventStore.append(List.of(taggedEvent("b", DEPOSITED, ACCOUNT_A)));

        for (String key : List.of(KEY_A, KEY_DEPOSITED)) {
            Document marker = marker(key);
            assertThat(marker.get(CHECKPOINT_EPOCH)).as("epoch of %s", key).isInstanceOf(ObjectId.class);
            assertThat(marker.get(CHECKPOINT_VERSION)).as("version of %s", key).isEqualTo(2L);
            assertThat(marker.get(CHECKPOINT_STAMPED)).as("stamped count of %s", key).isEqualTo(2L);
        }
    }

    @Test
    void a_conditional_append_raises_the_stamped_count_of_the_markers_of_its_criteria_with_their_versions() {
        for (int i = 0; i < 2; i++) {
            eventStore.append(List.of(taggedEvent(UUID.randomUUID().toString(), DEPOSITED, ACCOUNT_A)),
                    failIfEventsMatch(BOUNDARY_B, eventStore.read(BOUNDARY_B).consistencyToken()));
        }

        Document queryOnlyMarker = marker(KEY_B);
        assertThat(queryOnlyMarker.get(CHECKPOINT_VERSION))
                .as("the criteria of a conditional append are incremented although its events do not carry the tag")
                .isEqualTo(2L);
        assertThat(queryOnlyMarker.get(CHECKPOINT_STAMPED)).isEqualTo(2L);
        assertThat(queryOnlyMarker.get(CHECKPOINT_EPOCH)).isInstanceOf(ObjectId.class);
        assertThat(marker(KEY_A).get(CHECKPOINT_STAMPED)).isEqualTo(marker(KEY_A).get(CHECKPOINT_VERSION)).isEqualTo(2L);
    }

    @Test
    void an_event_records_the_key_epoch_and_version_of_each_of_its_own_markers() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A, ACCOUNT_B)));

        assertThat(markerVersionsOf("a")).containsExactlyInAnyOrder(
                new Recorded(KEY_A, epochOf(KEY_A), 1),
                new Recorded(KEY_B, epochOf(KEY_B), 1),
                new Recorded(KEY_DEPOSITED, epochOf(KEY_DEPOSITED), 1));
    }

    @Test
    void an_event_records_the_versions_its_own_append_gave_its_markers() {
        eventStore.append(List.of(taggedEvent("first", DEPOSITED, ACCOUNT_A)));
        eventStore.append(List.of(taggedEvent("second", DEPOSITED, ACCOUNT_A)));

        assertThat(markerVersionsOf("first")).contains(new Recorded(KEY_A, epochOf(KEY_A), 1));
        assertThat(markerVersionsOf("second")).contains(new Recorded(KEY_A, epochOf(KEY_A), 2));
    }

    @Test
    void an_event_does_not_record_the_markers_that_only_the_criteria_of_its_condition_incremented() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(BOUNDARY_B, eventStore.read(BOUNDARY_B).consistencyToken()));

        assertThat(markerVersionsOf("a")).extracting(Recorded::key).containsExactlyInAnyOrder(KEY_A, KEY_DEPOSITED);
    }

    @Test
    void creates_an_index_over_the_marker_versions_of_an_event_when_dcb_is_enabled() {
        assertThat(indexKeysOf(database.getCollection(EVENTS))).contains(new Document("mv.k", 1).append("mv.e", 1).append("mv.v", 1));
    }

    @Test
    void creates_no_index_over_the_marker_versions_of_an_event_when_dcb_is_not_enabled() {
        String databaseWithoutDcb = "withoutdcb" + UUID.randomUUID().toString().replace("-", "");
        try {
            new SpringMongoEventStore(new MongoTemplate(mongoClient, databaseWithoutDcb), new EventStoreConfig.Builder().eventStoreCollectionName(EVENTS).transactionConfig(new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, databaseWithoutDcb))).timeRepresentation(TimeRepresentation.RFC_3339_STRING).eventStoreCapabilities(STREAM).build());

            assertThat(indexKeysOf(mongoClient.getDatabase(databaseWithoutDcb).getCollection(EVENTS)))
                    .as("the store has created its indexes, or this proves nothing")
                    .contains(new Document("id", 1).append("source", 1))
                    .doesNotContain(new Document("mv.k", 1).append("mv.e", 1).append("mv.v", 1));
        } finally {
            mongoClient.getDatabase(databaseWithoutDcb).drop();
        }
    }

    @Test
    void gives_a_marker_written_before_marker_versions_an_epoch_on_its_next_increment_and_reports_its_earlier_increments_as_unstamped() {
        markers().insertOne(new Document("_id", DcbMarkerModel.markerId(KEY_A)).append(CHECKPOINT_VERSION, 5L).append("lastPosition", 3L));

        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));

        MarkerVersion reported = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow().get(KEY_A).orElseThrow();
        assertThat(marker(KEY_A).get(CHECKPOINT_EPOCH)).isInstanceOf(ObjectId.class);
        assertThat(reported.version()).isEqualTo(6);
        assertThat(reported.unstamped()).as("the five increments of the older writer carry no marker versions").isEqualTo(5);
        assertThat(markerVersionsOf("a")).contains(new Recorded(KEY_A, epochOf(KEY_A), 6));
    }

    @Test
    void keeps_the_epoch_the_upgrade_gave_a_marker_through_its_later_increments() {
        markers().insertOne(new Document("_id", DcbMarkerModel.markerId(KEY_A)).append(CHECKPOINT_VERSION, 5L));
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        Object epochAfterTheUpgrade = marker(KEY_A).get(CHECKPOINT_EPOCH);

        eventStore.append(List.of(taggedEvent("b", DEPOSITED, ACCOUNT_A)));

        assertThat(marker(KEY_A).get(CHECKPOINT_EPOCH)).isEqualTo(epochAfterTheUpgrade);
        assertThat(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow().get(KEY_A).orElseThrow().unstamped()).isEqualTo(5);
    }

    @Test
    void refuses_a_read_after_versions_when_a_writer_that_wrote_no_marker_versions_incremented_the_marker_after_they_were_saved() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        DcbMarkerVersions saved = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        assertThat(eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved)).events())
                .as("the saved versions are resumable until the older writer has incremented, or this proves nothing")
                .isEmpty();

        markers().updateOne(eq("_id", DcbMarkerModel.markerId(KEY_A)), new Document("$inc", new Document(CHECKPOINT_VERSION, 1L)));

        assertThatThrownBy(() -> eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved)))
                .isInstanceOf(DcbSnapshotInvalidException.class)
                .hasMessageContaining(KEY_A)
                .hasMessageContaining("writer that wrote no marker versions");
    }

    @Test
    void keeps_the_marker_versions_of_an_event_when_it_is_updated() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        List<Document> before = rawEvent("a").getList(EVENT_MARKER_VERSIONS, Document.class);

        eventStore.updateEvent("a", SOURCE, original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        assertThat(rawEvent("a").getString("subject")).isEqualTo("rewritten");
        assertThat(rawEvent("a").getList(EVENT_MARKER_VERSIONS, Document.class)).isEqualTo(before);
    }

    @Test
    void keeps_the_marker_versions_of_an_updated_event_whatever_their_bson_type() {
        List<Object> values = Arrays.asList("written by an older version", 7, 7L, 1.5d, true, new Document("k", "tag:x"), List.of(1, 2), null);
        for (Object value : values) {
            String id = UUID.randomUUID().toString();
            eventStore.append(List.of(taggedEvent(id, DEPOSITED, ACCOUNT_A)));
            events().updateOne(eq("id", id), new Document("$set", new Document(EVENT_MARKER_VERSIONS, value)));

            eventStore.updateEvent(id, SOURCE, original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

            Document after = rawEvent(id);
            assertThat(after.getString("subject")).as("the update was applied for %s", value).isEqualTo("rewritten");
            assertThat(after.containsKey(EVENT_MARKER_VERSIONS)).as("mv is kept for %s", value).isTrue();
            assertThat(after.get(EVENT_MARKER_VERSIONS)).as("mv is kept as it was for %s", value).isEqualTo(value);
        }
    }

    @Test
    void reports_no_marker_versions_and_refuses_a_read_after_versions_when_resuming_from_marker_versions_is_turned_off() {
        SpringMongoEventStore resuming = eventStore;
        SpringMongoEventStore notResuming = storeOver(config -> config.resumeFromMarkerVersions(false));
        DcbAppendResult appended = notResuming.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(BOUNDARY_A, notResuming.read(BOUNDARY_A).consistencyToken()));
        DcbMarkerVersions saved = resuming.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();

        DcbEventStream read = notResuming.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions());

        assertThat(appended.markerVersions()).as("the append result").isEmpty();
        assertThat(read.markerVersions()).as("the read").isEmpty();
        assertThat(read.events()).as("the read still returns the events").hasSize(1);
        assertThat(catchThrowable(() -> notResuming.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved))))
                .isInstanceOf(DcbSnapshotInvalidException.class);
        assertThat(resuming.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved)).events())
                .as("the same versions are accepted by a store that resumes, or the refusal proves nothing")
                .isEmpty();
    }

    @Test
    void writes_the_stamped_count_the_epoch_and_the_marker_versions_of_its_events_when_resuming_from_marker_versions_is_turned_off() {
        SpringMongoEventStore notResuming = storeOver(config -> config.resumeFromMarkerVersions(false));

        notResuming.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));

        assertThat(marker(KEY_A).get(CHECKPOINT_EPOCH)).isInstanceOf(ObjectId.class);
        assertThat(marker(KEY_A).get(CHECKPOINT_STAMPED)).isEqualTo(1L);
        assertThat(markerVersionsOf("a")).contains(new Recorded(KEY_A, epochOf(KEY_A), 1));
    }

    @Test
    void reports_the_events_of_a_read_that_asks_for_versions_but_no_versions_when_it_cannot_start_a_session() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        AtomicBoolean failing = new AtomicBoolean();
        SpringMongoEventStore store = storeWhoseSessionsFailToStartWhen(failing);
        assertThat(store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions()).as("reported while sessions start").isPresent();
        failing.set(true);

        DcbEventStream read = store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions());

        assertThat(read.markerVersions()).isEmpty();
        assertThat(read.events()).extracting(CloudEvent::getId).containsExactly("a");
    }

    @Test
    void refuses_a_read_after_versions_when_it_cannot_start_a_session() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        DcbMarkerVersions saved = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        AtomicBoolean failing = new AtomicBoolean();
        SpringMongoEventStore store = storeWhoseSessionsFailToStartWhen(failing);
        failing.set(true);

        assertThat(catchThrowable(() -> store.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved))))
                .isInstanceOf(DcbSnapshotInvalidException.class)
                .hasRootCauseMessage("injected failure to start a session");
    }

    @Test
    void reports_the_events_of_a_read_that_asks_for_versions_but_no_versions_when_the_commit_of_its_snapshot_fails() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        AtomicBoolean failing = new AtomicBoolean();
        SpringMongoEventStore store = storeWhoseSessionsFailToCommitWhen(failing);
        assertThat(store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions()).as("reported while commits succeed").isPresent();
        failing.set(true);

        DcbEventStream read = store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions());

        assertThat(read.markerVersions()).isEmpty();
        assertThat(read.events()).extracting(CloudEvent::getId).containsExactly("a");
    }

    @Test
    void refuses_a_read_after_versions_when_the_commit_of_its_snapshot_fails() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        DcbMarkerVersions saved = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        AtomicBoolean failing = new AtomicBoolean();
        SpringMongoEventStore store = storeWhoseSessionsFailToCommitWhen(failing);
        failing.set(true);

        assertThat(catchThrowable(() -> store.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved))))
                .isInstanceOf(DcbSnapshotInvalidException.class)
                .hasRootCauseMessage("injected failure to commit");
    }

    @Test
    void reports_the_events_of_a_read_inside_a_transaction_the_caller_owns_but_no_marker_versions() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));

        inCallerTransaction(() -> {
            DcbEventStream read = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions());

            assertThat(read.events()).extracting(CloudEvent::getId).containsExactly("before");
            assertThat(read.markerVersions()).isEmpty();
        });
        assertThat(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions())
                .as("the same read outside the transaction reports versions, or the empty map proves nothing")
                .isPresent();
    }

    @Test
    void refuses_a_read_after_versions_inside_a_transaction_the_caller_owns() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        DcbMarkerVersions saved = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();

        inCallerTransaction(() -> assertThat(catchThrowable(() -> eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved))))
                .isInstanceOf(DcbSnapshotInvalidException.class));
        assertThat(eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved)).events())
                .as("the same read outside the transaction is accepted, or the refusal proves nothing")
                .isEmpty();
    }

    @Test
    void reports_no_marker_versions_for_a_read_after_an_append_in_a_transaction_the_caller_owns_that_has_not_committed() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        DcbMarkerVersions saved = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();

        inCallerTransaction(() -> {
            eventStore.read(BOUNDARY_A);
            eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A)));

            DcbEventStream read = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions());

            assertThat(read.events()).extracting(CloudEvent::getId).containsExactly("before", "own");
            assertThat(read.markerVersions()).as("versions that cover an increment of the transaction would be handed out again if it aborts").isEmpty();
            assertThat(catchThrowable(() -> eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved)))).isInstanceOf(DcbSnapshotInvalidException.class);
        });
    }

    @Test
    void reads_in_position_order_the_transactions_own_append_inside_a_transaction_the_caller_owns() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));

        inCallerTransaction(() -> {
            eventStore.read(BOUNDARY_A);
            eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A)));

            List<String> replayed = eventStore.readInPositionOrder(Filter.all(), PositionRange.fromBeginning()).map(CloudEvent::getId).toList();

            assertThat(replayed).containsExactly("before", "own");
        });
    }

    @Test
    void reports_the_marker_versions_of_an_append_inside_a_transaction_the_caller_owns() {
        inCallerTransaction(() -> {
            DcbAppendResult result = eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(BOUNDARY_A, eventStore.read(BOUNDARY_A).consistencyToken()));

            assertThat(result.markerVersions().orElseThrow().keys()).containsExactly(KEY_A);
        });
    }

    @Test
    void does_not_confirm_an_append_made_in_a_transaction_the_caller_owns_until_it_commits() {
        DcbAppendResult[] result = new DcbAppendResult[1];
        callerTransactions.executeWithoutResult(status -> {
            result[0] = eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A)));

            assertThat(eventStore.isConfirmed(result[0])).as("while the transaction is open").isFalse();
        });

        assertThat(eventStore.isConfirmed(result[0])).as("after the transaction committed").isTrue();
    }

    @Test
    void does_not_confirm_an_append_made_in_a_transaction_the_caller_owns_that_aborts() {
        DcbAppendResult[] result = new DcbAppendResult[1];

        inCallerTransaction(() -> result[0] = eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A))));

        assertThat(eventStore.isConfirmed(result[0])).isFalse();
    }

    @Test
    void reports_marker_versions_for_a_read_that_is_the_first_operation_of_a_transaction_the_caller_opened_and_resumes_from_them_later() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> read = new AtomicReference<>();

        inCallerTransaction(() -> read.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().asFirstOperationOfTransaction())));

        assertThat(read.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(read.get().markerVersions()).as("the versions of a read that is the first operation of the transaction").isPresent();
        eventStore.append(List.of(taggedEvent("later", DEPOSITED, ACCOUNT_A)));
        assertThat(eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(read.get().markerVersions().orElseThrow())).events())
                .extracting(CloudEvent::getId).containsExactly("later");
    }

    @Test
    void counts_the_uncommitted_append_of_the_transaction_for_a_read_that_says_it_is_the_first_operation_of_it_although_an_append_came_first() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));

        inCallerTransaction(() -> {
            eventStore.read(BOUNDARY_A);
            eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A)));

            DcbEventStream read = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().asFirstOperationOfTransaction());

            assertThat(read.markerVersions()).as("the store reports versions from the transaction the caller opened").isPresent();
            assertThat(read.markerVersions().orElseThrow().get(KEY_A).orElseThrow().version()).as("the read runs in the transaction and not on a session of its own, so it counts the increment of the append").isEqualTo(2);
        });
    }

    @Test
    void reports_marker_versions_for_a_read_that_confirms_an_append_before_saving_in_a_scope_without_a_transaction_binds_nothing_and_keeps_an_append_in_the_scope_when_the_scope_throws() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> read = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();

        assertThat(catchThrowable(() -> inScopeWithoutTransaction(() -> {
            read.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving()));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
            eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A)));
            throw new IllegalStateException("scope fails after the append");
        }))).hasMessage("scope fails after the append");

        assertThat(read.get().markerVersions()).as("versions of the read").isPresent();
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
        assertThat(eventStore.read(BOUNDARY_A).events()).as("the append ran in the store's own transaction, which the failing scope doesn't undo").extracting(CloudEvent::getId).containsExactly("before", "own");
    }

    @Test
    void reports_marker_versions_for_a_read_without_the_confirmation_in_a_scope_without_a_transaction_and_commits_an_append_in_the_scope_on_its_own() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> read = new AtomicReference<>();

        assertThat(catchThrowable(() -> inScopeWithoutTransaction(() -> {
            read.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()));
            eventStore.append(List.of(taggedEvent("own", DEPOSITED, ACCOUNT_A)));
            throw new IllegalStateException("scope fails after the append");
        }))).hasMessage("scope fails after the append");

        assertThat(read.get().markerVersions()).isPresent();
        assertThat(eventStore.read(BOUNDARY_A).events()).extracting(CloudEvent::getId).containsExactly("before", "own");
    }

    @Test
    void reads_through_a_session_bound_in_a_scope_without_a_transaction_and_reports_no_marker_versions_so_a_second_append_sees_the_first() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> second = new AtomicReference<>();
        DcbReadOptions confirming = DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving();

        inScopeWithoutTransaction(() -> {
            bindASessionThroughAPlainTemplateCommand();
            DcbEventStream first = eventStore.read(BOUNDARY_A, confirming);
            eventStore.append(List.of(taggedEvent("first", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(BOUNDARY_A, first.consistencyToken()));
            second.set(eventStore.read(BOUNDARY_A, confirming));
            eventStore.append(List.of(taggedEvent("second", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(BOUNDARY_A, second.get().consistencyToken()));
        });

        assertThat(second.get().markerVersions()).as("versions of a read in a session whose writes may still abort").isEmpty();
        assertThat(eventStore.read(BOUNDARY_A).events()).extracting(CloudEvent::getId).containsExactly("before", "first", "second");
    }

    @Test
    void reads_a_versioned_read_without_the_confirmation_mark_through_a_session_already_bound_and_reports_no_marker_versions() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withoutMark = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            bindASessionThroughAPlainTemplateCommand();
            eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving());
            eventStore.append(List.of(taggedEvent("in scope", DEPOSITED, ACCOUNT_A)));
            withoutMark.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()));
        });

        assertThat(withoutMark.get().markerVersions()).as("versions of a read in a session whose writes may still abort").isEmpty();
        assertThat(withoutMark.get().events()).as("a read through the bound session sees its append").extracting(CloudEvent::getId).containsExactly("before", "in scope");
    }

    @Test
    void appends_conditioned_on_a_versioned_read_without_the_confirmation_mark_in_a_session_already_bound_after_an_append_in_that_session() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));

        inScopeWithoutTransaction(() -> {
            bindASessionThroughAPlainTemplateCommand();
            eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving());
            eventStore.append(List.of(taggedEvent("in scope", DEPOSITED, ACCOUNT_A)));
            DcbEventStream read = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions());
            eventStore.append(List.of(taggedEvent("after read", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(BOUNDARY_A, read.consistencyToken()));
        });

        assertThat(eventStore.read(BOUNDARY_A).events()).extracting(CloudEvent::getId).containsExactly("before", "in scope", "after read");
    }

    @Test
    void reports_marker_versions_for_a_read_without_the_confirmation_mark_in_a_session_bound_to_the_synchronization_that_the_store_has_not_written_in() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withoutMark = new AtomicReference<>();
        AtomicReference<Object> boundSession = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            bindASessionThroughAPlainTemplateCommand();
            boundSession.set(TransactionSynchronizationManager.getResource(databaseFactory));
            withoutMark.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()));
        });

        assertThat(boundSession.get()).as("session bound for the store's database factory by the template command, or this proves nothing about a bound session").isNotNull();
        assertThat(withoutMark.get().markerVersions()).as("versions of a read in a session the store never wrote in").isNotEmpty();
        assertThat(withoutMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
    }

    @Test
    void refuses_a_read_after_versions_in_a_session_bound_to_the_synchronization_that_the_store_wrote_in() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        DcbMarkerVersions saved = eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        AtomicReference<Throwable> thrown = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            bindASessionThroughAPlainTemplateCommand();
            eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving());
            eventStore.append(List.of(taggedEvent("in scope", DEPOSITED, ACCOUNT_A)));
            thrown.set(catchThrowable(() -> eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved))));
        });

        assertThat(thrown.get()).as("what the read after versions threw in the session the store wrote in").isInstanceOf(DcbSnapshotInvalidException.class)
                .hasMessageContaining("that the event store wrote in");
        assertThat(eventStore.read(BOUNDARY_A, DcbReadOptions.afterVersions(saved)).events())
                .as("the same read outside the scope is accepted, or the refusal proves nothing")
                .extracting(CloudEvent::getId).containsExactly("in scope");
    }

    @Test
    void reports_no_marker_versions_for_a_read_with_the_confirmation_mark_in_a_session_bound_to_the_synchronization_that_the_store_has_not_written_in() {
        // Passes with or without the record of the store's writes, since a read with the mark gets no versions in any bound session
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withMark = new AtomicReference<>();
        AtomicReference<Object> boundSession = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            bindASessionThroughAPlainTemplateCommand();
            boundSession.set(TransactionSynchronizationManager.getResource(databaseFactory));
            withMark.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving()));
        });

        assertThat(boundSession.get()).as("session bound for the store's database factory by the template command, or this proves nothing about a bound session").isNotNull();
        assertThat(withMark.get().markerVersions()).as("versions of a read with the mark in a bound session").isEmpty();
        assertThat(withMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
    }

    @Test
    void reports_no_marker_versions_for_a_read_without_the_confirmation_mark_in_a_session_bound_to_the_synchronization_after_the_store_deleted_through_the_template() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A), taggedEvent("unrelated", DEPOSITED, ACCOUNT_B)));
        AtomicReference<DcbEventStream> withoutMark = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            eventStore.delete(Filter.id("unrelated"));
            withoutMark.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()));
        });

        assertThat(withoutMark.get().markerVersions()).as("versions of a read in a session the store deleted in").isEmpty();
        assertThat(withoutMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(eventStore.read(BOUNDARY_B).events()).as("the delete went through").isEmpty();
    }

    @Test
    void reads_a_versioned_read_without_the_confirmation_mark_without_binding_a_session_to_the_synchronization() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withoutMark = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            withoutMark.set(eventStore.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
        });

        assertThat(withoutMark.get().markerVersions()).isNotEmpty();
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
    }

    @Test
    void reads_a_versioned_read_without_the_confirmation_mark_without_binding_a_session_to_the_synchronization_when_the_commit_of_its_snapshot_fails() {
        // A read without versions is a full read the caller applies from the initial state, so the fallback loses nothing. Binding no session
        // keeps a later append in the scope in a transaction of the store's own, which the store retries and which commits on its
        // own, rather than in a session transaction the scope commits or drops.
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicBoolean failing = new AtomicBoolean(true);
        SpringMongoEventStore store = storeWhoseSessionsFailToCommitWhen(failing);
        AtomicReference<DcbEventStream> withoutMark = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            withoutMark.set(store.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
            failing.set(false);
        });

        assertThat(withoutMark.get().markerVersions()).as("the snapshot failed to commit, or this proves nothing about the fallback").isEmpty();
        assertThat(withoutMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
    }

    @Test
    void reads_a_versioned_read_without_the_confirmation_mark_without_binding_a_session_to_the_synchronization_when_resuming_from_marker_versions_is_turned_off() {
        // A read without versions is a full read the caller applies from the initial state, so the fallback loses nothing. Binding no session
        // keeps a later append in the scope in a transaction of the store's own, which the store retries and which commits on its
        // own, rather than in a session transaction the scope commits or drops.
        SpringMongoEventStore notResuming = storeOver(config -> config.resumeFromMarkerVersions(false));
        notResuming.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withoutMark = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            withoutMark.set(notResuming.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions()));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
        });

        assertThat(withoutMark.get().markerVersions()).isEmpty();
        assertThat(withoutMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
    }

    @Test
    void reads_a_versioned_read_without_the_confirmation_mark_without_binding_a_session_to_the_synchronization_for_match_all_criteria() {
        // A read without versions is a full read the caller applies from the initial state, so the fallback loses nothing. Binding no session
        // keeps a later append in the scope in a transaction of the store's own, which the store retries and which commits on its
        // own, rather than in a session transaction the scope commits or drops.
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withoutMark = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            withoutMark.set(eventStore.read(DcbCriteria.all(), DcbReadOptions.fromBeginning().withVersions()));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
        });

        assertThat(withoutMark.get().markerVersions()).isEmpty();
        assertThat(withoutMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
    }

    @Test
    void keeps_an_append_after_a_versioned_read_without_the_confirmation_mark_when_the_scope_without_a_transaction_then_throws() {
        // A read without versions is a full read the caller applies from the initial state, so the fallback loses nothing. Binding no session
        // keeps a later append in the scope in a transaction of the store's own, which the store retries and which commits on its
        // own, rather than in a session transaction the scope commits or drops.
        SpringMongoEventStore notResuming = storeOver(config -> config.resumeFromMarkerVersions(false));

        Throwable thrown = catchThrowable(() -> inScopeWithoutTransaction(() -> {
            notResuming.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions());
            notResuming.append(List.of(taggedEvent("in scope", DEPOSITED, ACCOUNT_A)));
            throw new IllegalStateException("scope fails");
        }));

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessage("scope fails");
        assertThat(notResuming.read(BOUNDARY_A).events()).as("the append ran in the store's own transaction").extracting(CloudEvent::getId).containsExactly("in scope");
    }

    @Test
    void reads_a_versioned_read_with_the_confirmation_mark_without_binding_a_session_to_the_synchronization_when_resuming_from_marker_versions_is_turned_off() {
        SpringMongoEventStore notResuming = storeOver(config -> config.resumeFromMarkerVersions(false));
        notResuming.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withMark = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            withMark.set(notResuming.read(BOUNDARY_A, DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving()));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
        });

        assertThat(withMark.get().markerVersions()).isEmpty();
        assertThat(withMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
    }

    @Test
    void reads_a_versioned_read_with_the_confirmation_mark_without_binding_a_session_to_the_synchronization_for_match_all_criteria() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> withMark = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            withMark.set(eventStore.read(DcbCriteria.all(), DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving()));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
        });

        assertThat(withMark.get().markerVersions()).isEmpty();
        assertThat(withMark.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
    }

    @Test
    void runs_a_read_without_versions_exists_and_count_without_binding_a_session_to_the_synchronization() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        AtomicReference<DcbEventStream> read = new AtomicReference<>();
        AtomicReference<Set<Object>> boundAfterRead = new AtomicReference<>();
        AtomicBoolean exists = new AtomicBoolean();
        AtomicReference<Set<Object>> boundAfterExists = new AtomicReference<>();
        AtomicLong count = new AtomicLong();
        AtomicReference<Set<Object>> boundAfterCount = new AtomicReference<>();

        inScopeWithoutTransaction(() -> {
            read.set(eventStore.read(BOUNDARY_A));
            boundAfterRead.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
            exists.set(eventStore.exists(BOUNDARY_A));
            boundAfterExists.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
            count.set(eventStore.count(BOUNDARY_A));
            boundAfterCount.set(Set.copyOf(TransactionSynchronizationManager.getResourceMap().keySet()));
        });

        assertThat(read.get().events()).extracting(CloudEvent::getId).containsExactly("before");
        assertThat(boundAfterRead.get()).as("resources bound to the synchronization after the read").isEmpty();
        assertThat(exists.get()).as("exists").isTrue();
        assertThat(boundAfterExists.get()).as("resources bound to the synchronization after exists").isEmpty();
        assertThat(count.get()).as("count").isEqualTo(1);
        assertThat(boundAfterCount.get()).as("resources bound to the synchronization after count").isEmpty();
    }

    @Test
    void fails_an_append_that_conflicts_in_a_session_bound_in_a_scope_without_a_transaction_at_once_instead_of_retrying_until_the_deadline() {
        eventStore.append(List.of(taggedEvent("before", DEPOSITED, ACCOUNT_A)));
        DcbReadOptions confirming = DcbReadOptions.fromBeginning().withVersions().confirmingAppendBeforeSaving();
        long startedAt = System.nanoTime();

        Throwable thrown = catchThrowable(() -> inScopeWithoutTransaction(() -> {
            bindASessionThroughAPlainTemplateCommand();
            DcbEventStream read = eventStore.read(BOUNDARY_A, confirming);
            CompletableFuture.runAsync(() -> eventStore.append(List.of(taggedEvent("concurrent", DEPOSITED, ACCOUNT_A)))).join();
            eventStore.append(List.of(taggedEvent("in scope", DEPOSITED, ACCOUNT_A)), failIfEventsMatch(BOUNDARY_A, read.consistencyToken()));
        }));

        assertThat(thrown).as("the append in the bound session conflicts with the concurrent one").isNotNull();
        assertThat(Stream.iterate(thrown, Objects::nonNull, Throwable::getCause)).as("a transient conflict, not a condition failure, in the cause chain")
                .anySatisfy(cause -> assertThat(cause).isInstanceOfSatisfying(MongoException.class, e -> assertThat(e.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)).isTrue()));
        assertThat(Duration.ofNanos(System.nanoTime() - startedAt)).as("a retry in an aborted transaction runs until its deadline").isLessThan(Duration.ofSeconds(30));
        assertThat(eventStore.read(BOUNDARY_A).events()).extracting(CloudEvent::getId).containsExactly("before", "concurrent");
    }

    @Test
    void fails_a_stream_write_that_conflicts_in_a_session_bound_in_a_scope_without_a_transaction_at_once_instead_of_retrying_it_in_that_session() {
        String streamId = UUID.randomUUID().toString();
        eventStore.write(streamId, List.of(streamEvent("before")));

        Throwable thrown = catchThrowable(() -> inScopeWithoutTransaction(() -> {
            eventStore.read(streamId).events().toList();
            CompletableFuture.runAsync(() -> eventStore.write(streamId, List.of(streamEvent("concurrent")))).join();
            eventStore.write(streamId, WriteCondition.anyStreamVersion(), List.of(streamEvent("in scope")));
        }));

        assertThat(thrown).as("the write in the bound session conflicts with the concurrent one, and a retry in that session fails on another error").isInstanceOf(WriteConditionNotFulfilledException.class);
        assertThat(eventStore.read(streamId).events()).extracting(CloudEvent::getId).containsExactly("before", "concurrent");
    }

    @Test
    void adds_no_marker_versions_extension_to_the_events_a_stream_read_and_a_query_return() {
        eventStore.append(List.of(taggedEvent("a", DEPOSITED, ACCOUNT_A)));
        Document stored = rawEvent("a");
        assertThat(stored.containsKey(EVENT_MARKER_VERSIONS)).as("the stored event has marker versions, or this proves nothing").isTrue();

        List<CloudEvent> queried = eventStore.query(Filter.all()).toList();

        assertThat(queried).hasSize(1);
        assertThat(queried.getFirst().getExtensionNames()).doesNotContain(EVENT_MARKER_VERSIONS);
    }

    @Test
    void writes_only_the_first_stripe_of_a_type_when_type_marker_writes_are_not_spread() {
        for (int i = 0; i < 64; i++) {
            eventStore.append(List.of(taggedEvent("e" + i, DEPOSITED, "account:s" + i)));
        }

        assertThat(existingStripes(DEPOSITED)).containsExactly(0);
        assertThat(marker(DcbMarkerVersionsSupport.stripeKey(DEPOSITED, 0)).get(CHECKPOINT_VERSION)).isEqualTo(64L);
        for (int i = 0; i < 64; i++) {
            assertThat(markerVersionsOf("e" + i)).extracting(Recorded::key).contains(KEY_DEPOSITED).doesNotContain(DcbMarkerVersionsSupport.stripeKey(DEPOSITED, 1));
        }
    }

    @Test
    void writes_more_than_one_stripe_of_a_type_when_type_marker_writes_are_spread() {
        SpringMongoEventStore spreading = storeOver(config -> config.spreadTypeMarkerWrites(true));
        for (int i = 0; i < 64; i++) {
            spreading.append(List.of(taggedEvent("e" + i, DEPOSITED, "account:s" + i)));
        }

        assertThat(existingStripes(DEPOSITED)).hasSizeGreaterThan(1);
        long total = existingStripes(DEPOSITED).stream().mapToLong(stripe -> marker(DcbMarkerVersionsSupport.stripeKey(DEPOSITED, stripe)).getLong(CHECKPOINT_VERSION)).sum();
        assertThat(total).as("every append incremented exactly one stripe of its type").isEqualTo(64L);
        for (int i = 0; i < 64; i++) {
            List<String> typeKeys = markerVersionsOf("e" + i).stream().map(Recorded::key).filter(DcbMarkerVersionsSupport::isTypeKey).toList();
            assertThat(typeKeys).as("the type keys of event e%d", i).hasSize(1);
        }
    }

    @Test
    void writes_more_than_one_stripe_of_a_type_when_tagged_conditional_appends_spread_their_type_marker_write() {
        SpringMongoEventStore spreading = storeOver(config -> config.spreadTypeMarkerWrites(true));
        for (int i = 0; i < 64; i++) {
            DcbCriteria criteria = DcbCriteria.tags(Tag.parse("seat:" + i));
            spreading.append(List.of(taggedEvent("e" + i, DEPOSITED, "seat:" + i)), failIfEventsMatch(criteria, spreading.read(criteria).consistencyToken()));
        }

        assertThat(existingStripes(DEPOSITED)).hasSizeGreaterThan(1);
    }

    @Test
    void increments_every_stripe_of_a_type_for_a_type_only_conditional_append_when_type_marker_writes_are_not_spread() {
        typeOnlyConditionalAppendIncrementsEveryStripe(eventStore);
    }

    @Test
    void increments_every_stripe_of_a_type_for_a_type_only_conditional_append_when_type_marker_writes_are_spread() {
        typeOnlyConditionalAppendIncrementsEveryStripe(storeOver(config -> config.spreadTypeMarkerWrites(true)));
    }

    private void typeOnlyConditionalAppendIncrementsEveryStripe(SpringMongoEventStore store) {
        DcbCriteria criteria = DcbCriteria.types(DEPOSITED);
        store.append(List.of(taggedEvent("a", DEPOSITED)), failIfEventsMatch(criteria, store.read(criteria).consistencyToken()));

        assertThat(existingStripes(DEPOSITED)).containsExactly(0, 1, 2, 3, 4, 5, 6, 7);
        for (int stripe = 0; stripe < DcbMarkerVersionsSupport.STRIPES; stripe++) {
            assertThat(marker(DcbMarkerVersionsSupport.stripeKey(DEPOSITED, stripe)).get(CHECKPOINT_VERSION)).as("version of stripe %d", stripe).isEqualTo(1L);
        }
    }

    @Test
    void refuses_a_conditional_append_whose_unconditional_competitor_spread_its_type_marker_write_when_the_reader_does_not_spread() {
        conflictingAppendIsRefused(false, true);
    }

    @Test
    void refuses_a_conditional_append_whose_unconditional_competitor_wrote_the_first_stripe_when_the_reader_spreads() {
        conflictingAppendIsRefused(true, false);
    }

    @Test
    void refuses_a_conditional_append_whose_unconditional_competitor_spread_its_type_marker_write_when_the_reader_spreads() {
        conflictingAppendIsRefused(true, true);
    }

    @Test
    void accepts_a_conditional_append_when_the_unconditional_competitor_appended_another_type_whatever_the_settings() {
        for (boolean[] settings : new boolean[][]{{false, false}, {false, true}, {true, false}, {true, true}}) {
            SpringMongoEventStore reader = storeOver(config -> config.spreadTypeMarkerWrites(settings[0]));
            SpringMongoEventStore writer = storeOver(config -> config.spreadTypeMarkerWrites(settings[1]));
            for (int i = 0; i < 32; i++) {
                String type = "Control" + UUID.randomUUID();
                DcbCriteria criteria = DcbCriteria.types(type);
                DcbConsistencyToken token = reader.read(criteria).consistencyToken();
                writer.append(List.of(taggedEvent(UUID.randomUUID().toString(), "Other" + UUID.randomUUID())));

                assertThatCode(() -> reader.append(List.of(taggedEvent(UUID.randomUUID().toString(), type)), failIfEventsMatch(criteria, token))).doesNotThrowAnyException();
            }
        }
    }

    private void conflictingAppendIsRefused(boolean readerSpreads, boolean writerSpreads) {
        SpringMongoEventStore reader = storeOver(config -> config.spreadTypeMarkerWrites(readerSpreads));
        SpringMongoEventStore writer = storeOver(config -> config.spreadTypeMarkerWrites(writerSpreads));
        for (int i = 0; i < 32; i++) {
            String type = "Mixed" + UUID.randomUUID();
            DcbCriteria criteria = DcbCriteria.types(type);
            DcbConsistencyToken token = reader.read(criteria).consistencyToken();
            writer.append(List.of(taggedEvent(UUID.randomUUID().toString(), type)));

            assertThatThrownBy(() -> reader.append(List.of(taggedEvent(UUID.randomUUID().toString(), type)), failIfEventsMatch(criteria, token)))
                    .as("the append %d of the type %s after a competitor that wrote it", i, type)
                    .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
        }
    }

    @Test
    void exactly_one_of_two_racing_type_only_conditional_appends_wins_when_the_first_store_does_not_spread_and_the_second_spreads() {
        racingTypeOnlyConditionalAppendsHaveOneWinner(false, true);
    }

    @Test
    void exactly_one_of_two_racing_type_only_conditional_appends_wins_when_the_first_store_spreads_and_the_second_does_not_spread() {
        racingTypeOnlyConditionalAppendsHaveOneWinner(true, false);
    }

    private void racingTypeOnlyConditionalAppendsHaveOneWinner(boolean firstSpreads, boolean secondSpreads) {
        SpringMongoEventStore first = storeOver(config -> config.spreadTypeMarkerWrites(firstSpreads));
        SpringMongoEventStore second = storeOver(config -> config.spreadTypeMarkerWrites(secondSpreads));
        for (int i = 0; i < 16; i++) {
            String type = "Raced" + UUID.randomUUID();
            DcbCriteria criteria = DcbCriteria.types(type);
            DcbAppendCondition firstCondition = failIfEventsMatch(criteria, first.read(criteria).consistencyToken());
            DcbAppendCondition secondCondition = failIfEventsMatch(criteria, second.read(criteria).consistencyToken());
            // The tags are disjoint on purpose. A shared tag would put a common tag marker under both writers and
            // serialise them whatever the type stripes do, so only the stripes of the type are left to conflict on.
            CloudEvent firstEvent = taggedEvent(UUID.randomUUID().toString(), type, "writer:first" + i);
            CloudEvent secondEvent = taggedEvent(UUID.randomUUID().toString(), type, "writer:second" + i);

            List<Outcome<DcbAppendResult>> outcomes = ConcurrentRendezvous.collide(2, index -> () -> index == 0
                    ? first.append(List.of(firstEvent), firstCondition)
                    : second.append(List.of(secondEvent), secondCondition));

            assertThat(outcomes.stream().filter(Outcome::succeeded).count())
                    .as("the winners of two racing type-only conditional appends of %s, iteration %d", type, i)
                    .isEqualTo(1);
            assertThat(outcomes.stream().filter(outcome -> !outcome.succeeded()).map(Outcome::failure).toList())
                    .as("the loser of the race over %s, iteration %d", type, i)
                    .singleElement()
                    .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
        }
    }

    @Test
    void a_read_after_versions_saved_by_a_store_that_does_not_spread_returns_the_events_a_store_that_spreads_appended() {
        resumedAfterACompetitorAppendedUnconditionally(false, true);
    }

    @Test
    void a_read_after_versions_saved_by_a_store_that_spreads_returns_the_events_a_store_that_does_not_spread_appended() {
        resumedAfterACompetitorAppendedUnconditionally(true, false);
    }

    private void resumedAfterACompetitorAppendedUnconditionally(boolean readerSpreads, boolean writerSpreads) {
        SpringMongoEventStore reader = storeOver(config -> config.spreadTypeMarkerWrites(readerSpreads));
        SpringMongoEventStore writer = storeOver(config -> config.spreadTypeMarkerWrites(writerSpreads));
        DcbCriteria criteria = DcbCriteria.types("D");
        reader.append(List.of(taggedEvent("first", "D")));
        DcbMarkerVersions saved = reader.read(criteria, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        List<String> ids = new java.util.ArrayList<>();
        for (int i = 0; i < 32; i++) {
            ids.add("later" + i);
            writer.append(List.of(taggedEvent("later" + i, "D")));
        }

        List<String> read = reader.read(criteria, DcbReadOptions.afterVersions(saved)).events().stream().map(CloudEvent::getId).toList();

        assertThat(read).containsExactlyInAnyOrderElementsOf(ids);
    }

    @Test
    void refuses_a_type_only_conditional_append_after_a_writer_that_wrote_no_marker_versions_incremented_the_type_marker_when_type_marker_writes_are_not_spread() {
        refusesAfterAnOlderWriterIncrementedTheTypeMarker(eventStore);
    }

    @Test
    void refuses_a_type_only_conditional_append_after_a_writer_that_wrote_no_marker_versions_incremented_the_type_marker_when_type_marker_writes_are_spread() {
        refusesAfterAnOlderWriterIncrementedTheTypeMarker(storeOver(config -> config.spreadTypeMarkerWrites(true)));
    }

    private void refusesAfterAnOlderWriterIncrementedTheTypeMarker(SpringMongoEventStore store) {
        DcbCriteria criteria = DcbCriteria.types("D");
        DcbConsistencyToken token = store.read(criteria).consistencyToken();

        markers().updateOne(eq("_id", DcbMarkerModel.markerId(KEY_D)), new Document("$inc", new Document(CHECKPOINT_VERSION, 1L)), new UpdateOptions().upsert(true));

        assertThatThrownBy(() -> store.append(List.of(taggedEvent("a", "D")), failIfEventsMatch(criteria, token)))
                .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
    }

    @Test
    void refuses_a_read_after_versions_with_an_absent_type_stripe_that_an_older_writer_has_incremented_since() {
        DcbCriteria criteria = DcbCriteria.types("D");
        DcbMarkerVersions saved = eventStore.read(criteria, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        markers().insertOne(new Document("_id", DcbMarkerModel.markerId(KEY_D)).append(CHECKPOINT_VERSION, 2L).append(CHECKPOINT_STAMPED, 1L).append(CHECKPOINT_EPOCH, new ObjectId()));

        assertThatThrownBy(() -> eventStore.read(criteria, DcbReadOptions.afterVersions(saved)))
                .isInstanceOf(DcbSnapshotInvalidException.class)
                .hasMessageContaining(KEY_D)
                .hasMessageContaining("writer that wrote no marker versions");
    }

    @Test
    void refuses_a_read_after_versions_with_an_absent_type_stripe_whose_marker_has_no_epoch_now() {
        DcbCriteria criteria = DcbCriteria.types("D");
        DcbMarkerVersions saved = eventStore.read(criteria, DcbReadOptions.fromBeginning().withVersions()).markerVersions().orElseThrow();
        markers().insertOne(new Document("_id", DcbMarkerModel.markerId(KEY_D)).append(CHECKPOINT_VERSION, 1L));

        assertThatThrownBy(() -> eventStore.read(criteria, DcbReadOptions.afterVersions(saved)))
                .isInstanceOf(DcbSnapshotInvalidException.class)
                .hasMessageContaining(KEY_D)
                .hasMessageContaining("has no epoch");
    }

    private List<Integer> existingStripes(String type) {
        return java.util.stream.IntStream.range(0, DcbMarkerVersionsSupport.STRIPES)
                .filter(stripe -> markers().countDocuments(eq("_id", DcbMarkerModel.markerId(DcbMarkerVersionsSupport.stripeKey(type, stripe)))) > 0)
                .boxed().toList();
    }

    private void inScopeWithoutTransaction(Runnable body) {
        TransactionTemplate supports = new TransactionTemplate(transactionManager);
        supports.setPropagationBehavior(TransactionDefinition.PROPAGATION_SUPPORTS);
        supports.executeWithoutResult(status -> body.run());
    }

    private void bindASessionThroughAPlainTemplateCommand() {
        MongoTemplate template = new MongoTemplate(databaseFactory);
        template.setSessionSynchronization(SessionSynchronization.ALWAYS);
        template.exists(new Query(), EVENTS);
    }

    private void inCallerTransaction(Runnable body) {
        callerTransactions.executeWithoutResult(status -> {
            try {
                body.run();
            } finally {
                status.setRollbackOnly();
            }
        });
    }

    private SpringMongoEventStore storeOver(Consumer<EventStoreConfig.Builder> configure) {
        return storeOver(new MongoTemplate(databaseFactory), transactionManager, configure);
    }

    private SpringMongoEventStore storeOver(MongoTemplate template, MongoTransactionManager manager, Consumer<EventStoreConfig.Builder> configure) {
        EventStoreConfig.Builder builder = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(manager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB);
        configure.accept(builder);
        return new SpringMongoEventStore(template, builder.build());
    }

    private SpringMongoEventStore storeWhoseSessionsFailToStartWhen(AtomicBoolean failing) {
        SimpleMongoClientDatabaseFactory injecting = new SimpleMongoClientDatabaseFactory(mongoClient, database.getName()) {
            @Override
            public ClientSession getSession(ClientSessionOptions options) {
                if (failing.get()) {
                    throw new MongoException("injected failure to start a session");
                }
                return super.getSession(options);
            }
        };
        return storeOver(new MongoTemplate(injecting), transactionManager, config -> {
        });
    }

    private SpringMongoEventStore storeWhoseSessionsFailToCommitWhen(AtomicBoolean failing) {
        SimpleMongoClientDatabaseFactory injecting = new SimpleMongoClientDatabaseFactory(mongoClient, database.getName()) {
            @Override
            public ClientSession getSession(ClientSessionOptions options) {
                return failingToCommitWhen(super.getSession(options), failing);
            }
        };
        return storeOver(new MongoTemplate(injecting), transactionManager, config -> {
        });
    }

    private static ClientSession failingToCommitWhen(ClientSession session, AtomicBoolean failing) {
        return (ClientSession) Proxy.newProxyInstance(ClientSession.class.getClassLoader(), new Class<?>[]{ClientSession.class}, (proxy, method, args) -> {
            if (method.getName().equals("commitTransaction") && failing.get()) {
                throw new MongoException("injected failure to commit");
            }
            try {
                return method.invoke(session, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        });
    }

    private MongoCollection<Document> events() {
        return database.getCollection(EVENTS);
    }

    private MongoCollection<Document> markers() {
        return database.getCollection(DcbMarkerModel.checkpointCollectionName(EVENTS));
    }

    private Document marker(String key) {
        return requireNonNull(markers().find(eq("_id", DcbMarkerModel.markerId(key))).first(), "No marker " + key);
    }

    private String epochOf(String key) {
        return marker(key).getObjectId(CHECKPOINT_EPOCH).toHexString();
    }

    private Document rawEvent(String id) {
        return requireNonNull(events().find(eq("id", id)).first(), "No event " + id);
    }

    private List<Recorded> markerVersionsOf(String id) {
        return rawEvent(id).getList(EVENT_MARKER_VERSIONS, Document.class).stream()
                .map(element -> new Recorded(element.getString("k"), element.getObjectId("e").toHexString(), ((Number) element.get("v")).longValue()))
                .toList();
    }

    private static List<Document> indexKeysOf(MongoCollection<Document> collection) {
        return collection.listIndexes().map(index -> index.get("key", Document.class)).into(new java.util.ArrayList<>());
    }

    private record Recorded(String key, String epoch, long version) {
    }

    private static CloudEvent streamEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(SOURCE).withType(DEPOSITED).withTime(OffsetDateTime.now()).withData("{}".getBytes(UTF_8)).build();
    }

    private static CloudEvent taggedEvent(String id, String type, String... tags) {
        return DcbCloudEvents.withTags(CloudEventBuilder.v1()
                .withId(id)
                .withSource(SOURCE)
                .withType(type)
                .withTime(OffsetDateTime.now())
                .withData("{}".getBytes(UTF_8))
                .build(), Arrays.stream(tags).map(Tag::parse).toList());
    }
}
