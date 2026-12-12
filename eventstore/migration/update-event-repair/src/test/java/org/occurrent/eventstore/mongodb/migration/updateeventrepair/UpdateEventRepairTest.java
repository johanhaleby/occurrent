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


package org.occurrent.eventstore.mongodb.migration.updateeventrepair;

import com.mongodb.ConnectionString;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.MongoException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteConcernException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.WriteConcernError;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendConditionNotFulfilledException;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbDocumentMapper;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.eventstore.mongodb.internal.OccurrentCloudEventMongoDocumentMapper;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.occurrent.testsupport.mongodb.StoredTagShapes;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * Verifies {@link UpdateEventRepair} against events damaged the way the pre-0.34.0 {@code updateEvent} damaged them.
 * <p>
 * The damage is produced by {@link #damageTheWayUpdateEventUsedTo}, which runs the write-back sequence the store ran
 * before PR 901 rather than writing a document that looks like what that sequence is assumed to produce. PR 901 added
 * four lines on top of that sequence, so the helper stays anchored to the real defect. It asserts what it produced
 * before any repair runs, so a later change to the mappers that stops producing the damage fails the test instead of
 * quietly making it prove nothing.
 * <p>
 * Where a test can check a consequence rather than a field it checks the consequence, because a damaged event's
 * whole problem is that it disappears from queries. Asserting only that {@code position} is a number again would
 * pass for a repair that left the event just as invisible.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class UpdateEventRepairTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String EVENT_COLLECTION = "events";

    // enableTestCommands is on because this class's own failpoint tests need configureFailPoint, which the server
    // otherwise refuses with CommandNotFound. Reusing the replSet name and log-message wait ReplicaSetReadyMongoDBContainer
    // already configures, since withCommand replaces the whole command line rather than adding to it.
    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true)
                    .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private MongoDatabase database;
    private MongoTemplate mongoTemplate;
    private MongoTransactionManager transactionManager;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void create_store_and_raw_client() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".update-event-repair");
        String databaseName = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        database = mongoClient.getDatabase(databaseName);

        mongoTemplate = new MongoTemplate(mongoClient, databaseName);
        transactionManager = new MongoTransactionManager(new SimpleMongoClientDatabaseFactory(mongoClient, databaseName));
        eventStore = newEventStore(false);
    }

    @AfterEach
    void close_mongo_client() {
        mongoClient.close();
    }

    @Test
    void a_dcb_read_finds_a_damaged_event_again_after_the_repair() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:1"))))
                .as("a damaged event must be missing from a DCB read, otherwise this test proves nothing")
                .isEmpty();

        newRepair().run();

        assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:1"))))
                .as("the repaired event must be found by a DCB read again")
                .containsExactly("a");
    }

    @Test
    void a_conditional_append_conflicts_again_after_the_repair() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        // Every appended event below carries a tag the condition does not look for, so the only event that can ever
        // satisfy the condition is the damaged one. An append tagged name:1 would conflict with itself from then on
        // and the test would pass with the repair taken out.
        DcbAppendCondition failIfNameTaken = DcbAppendCondition.failIfEventsMatch(DcbCriteria.tags(Tag.parse("name:1")));

        eventStore.append(List.of(taggedEvent("b", "Defined", "other:1")), failIfNameTaken);

        newRepair().run();

        assertThatThrownBy(() -> eventStore.append(List.of(taggedEvent("c", "Defined", "other:2")), failIfNameTaken))
                .as("the repaired event must be visible to the conflict query behind a conditional append")
                .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
    }

    @Test
    void a_position_ordered_read_finds_a_damaged_stream_event_again_after_the_repair() {
        eventStore.write("stream:1", List.of(event("a", "Defined")));
        eventStore.write("stream:1", List.of(event("b", "Renamed")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        assertThat(eventIdsInPositionOrder())
                .as("a damaged stream event must be missing from a position ordered read")
                .containsExactly("b");

        newRepair().run();

        assertAll(
                () -> assertThat(eventIdsInPositionOrder())
                        .as("a position ordered read must return the repaired event again, in position order")
                        .containsExactly("a", "b"),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("a repaired stream event's position must be a BSON int64 again")
                        .isInstanceOf(Long.class)
        );
    }

    @Test
    void a_repaired_event_matches_one_the_store_writes_fresh() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1", "other:2")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:1", "other:2")));
        Document freshlyWritten = storedDocument("b");
        Object positionBeforeDamage = storedDocument("a").get(OccurrentCloudEventExtension.POSITION);

        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        UpdateEventRepairResult result = newRepair().run();

        Document repaired = storedDocument("a");
        assertAll(
                () -> assertThat(repaired.get(OccurrentCloudEventExtension.POSITION))
                        .as("the repaired position must be the original value, as a BSON int64")
                        .isInstanceOf(Long.class)
                        .isEqualTo(positionBeforeDamage),
                () -> assertThat(result.minRepairedPosition())
                        .as("the only repaired position must bound both ends of the range")
                        .isEqualTo(positionBeforeDamage),
                () -> assertThat(result.maxRepairedPosition())
                        .as("the only repaired position must bound both ends of the range")
                        .isEqualTo(positionBeforeDamage),
                () -> assertThat(repaired.get(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD))
                        .as("the repaired tag array must be what the store writes for the same tags")
                        .isInstanceOf(List.class),
                () -> assertThat(sortedTags(repaired))
                        .as("the repaired tag array must hold the same canonical tags a fresh write produces")
                        .isEqualTo(sortedTags(freshlyWritten)),
                () -> assertThat(repaired.getString("subject"))
                        .as("the repair must not undo the update itself")
                        .isEqualTo("rewritten")
        );
    }

    @Test
    void an_event_with_no_dcb_tags_is_repaired_to_an_empty_tag_array() {
        eventStore.append(List.of(taggedEvent("a", "Defined")));
        assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                .as("an untagged DCB append must store an empty tag array to begin with")
                .isEmpty();

        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        newRepair().run();

        assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                .as("an empty tag set must repair to an empty array, not to an array holding one empty string")
                .isEmpty();
    }

    @Test
    void a_second_run_changes_nothing() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        UpdateEventRepairResult first = newRepair().run();
        Document afterFirstRun = storedDocument("a");

        UpdateEventRepairResult second = newRepair().run();

        assertAll(
                () -> assertThat(first.eventsRepaired()).isEqualTo(1),
                () -> assertThat(second.eventsRepaired())
                        .as("a repair only touches events that still look damaged, so a second run repairs nothing")
                        .isZero(),
                () -> assertThat(storedDocument("a"))
                        .as("a second run must leave the document exactly as the first run left it")
                        .isEqualTo(afterFirstRun)
        );
    }

    @Test
    void the_repaired_range_spans_every_position_this_call_restored_but_not_an_event_left_undamaged() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        eventStore.append(List.of(taggedEvent("c", "Defined", "name:3")));
        Object positionOfA = storedDocument("a").get(OccurrentCloudEventExtension.POSITION);
        Object positionOfC = storedDocument("c").get(OccurrentCloudEventExtension.POSITION);
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        damageTheWayUpdateEventUsedTo("c", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.minRepairedPosition())
                        .as("a's repaired position must be the floor of the range")
                        .isEqualTo(positionOfA),
                () -> assertThat(result.maxRepairedPosition())
                        .as("c's repaired position must be the ceiling of the range, with b's untouched position between the two and no effect on it")
                        .isEqualTo(positionOfC)
        );
    }

    @Test
    void a_repaired_range_with_only_one_end_set_is_refused() {
        assertThatThrownBy(() -> new UpdateEventRepairResult(1, 0, 0, List.of(), 5L, null))
                .as("minRepairedPosition without maxRepairedPosition must be refused, not silently accepted as a half range")
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new UpdateEventRepairResult(1, 0, 0, List.of(), null, 5L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void a_repaired_range_with_the_bounds_inverted_is_refused() {
        assertThatThrownBy(() -> new UpdateEventRepairResult(1, 0, 0, List.of(), 6L, 5L))
                .as("minRepairedPosition above maxRepairedPosition must be refused rather than reported as a valid range")
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void report_counts_the_damage_without_changing_anything() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        Document damaged = storedDocument("a");

        UpdateEventRepairReport report = newRepair().report();

        assertAll(
                () -> assertThat(report.eventsNeedingRepair()).isEqualTo(1),
                () -> assertThat(report.eventsWithLostPosition()).isZero(),
                () -> assertThat(storedDocument("a"))
                        .as("report must not write anything")
                        .isEqualTo(damaged)
        );
    }

    @Test
    void an_event_whose_position_was_lost_is_reported_and_never_given_an_invented_one() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        // An update function returning an event built from scratch carries none of the original's extensions, so the
        // pre-fix write-back stored no position at all for it.
        damageTheWayUpdateEventUsedTo("a", original -> taggedEvent("a", "Renamed", "name:1"));
        assertThat(storedDocument("a").containsKey(OccurrentCloudEventExtension.POSITION))
                .as("this damage must leave no position field, otherwise the test is not exercising the lost case")
                .isFalse();

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEventCount()).isEqualTo(1),
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_LOST),
                () -> assertThat(storedDocument("a").containsKey(OccurrentCloudEventExtension.POSITION))
                        .as("the repair must not invent a position for an event whose own one is gone")
                        .isFalse(),
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .as("the tag array is still rebuildable from the dcbtags extension, so it is repaired")
                        .containsExactly("name:1")
        );
    }

    @Test
    void an_event_whose_position_is_already_held_by_another_event_is_reported_and_left_untouched() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        // An update function could forge any position it liked before 901, including one another event already holds.
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(positionOfA))));
        Document damaged = storedDocument("b");

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_ALREADY_TAKEN),
                () -> assertThat(storedDocument("b"))
                        .as("a rejected repair must leave the event exactly as it was found, tag array included")
                        .isEqualTo(damaged),
                () -> assertThat(result.eventsRepaired())
                        .as("the only event in this run was rejected, so nothing was repaired")
                        .isZero(),
                () -> assertThat(result.minRepairedPosition())
                        .as("a's position is not b's own, whatever b's damaged string claimed, so it must not bound a range of events this run repaired")
                        .isNull(),
                () -> assertThat(result.maxRepairedPosition()).isNull()
        );
    }

    @Test
    void a_store_requiring_repaired_events_still_refuses_after_the_repair_over_a_lost_dcb_position_and_starts_without_that_event() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        long positionOfB = ((Number) requireNonNull(storedDocument("b").get(OccurrentCloudEventExtension.POSITION))).longValue();
        // a lost its position along with its tag array. b is what step 5 of the runbook produces, a position set by
        // hand as a number and a tag array still missing. Neither has a string position.
        damageTheWayUpdateEventUsedTo("a", original -> taggedEvent("a", "Renamed", "name:1"));
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, positionOfB)));

        assertThatThrownBy(() -> newEventStore(true))
                .as("both events are missing from the conflict query, so a store told to require repaired events must refuse")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.eventsWithLostPosition())
                        .as("a lost its position, which the repair cannot restore")
                        .isEqualTo(1L),
                () -> assertThatThrownBy(() -> newEventStore(true))
                        .as("the repair left a without a position, so it is still missing from DCB reads and the store must keep refusing")
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("updateEvent damaged")
        );

        events().deleteOne(new Document("id", "a"));

        assertThatNoException()
                .as("with the event the repair could not fix gone, a collection the repair fixed has to start")
                .isThrownBy(() -> newEventStore(true));
    }

    @Test
    void a_store_requiring_repaired_events_refuses_a_dcb_event_whose_position_is_null_before_and_after_the_repair() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, null)));

        assertThatThrownBy(() -> newEventStore(true))
                .as("a is missing from the conflict query, so a store told to require repaired events must refuse")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_LOST),
                () -> assertThat(result.eventsWithLostPosition())
                        .as("the run reads a null position as a lost one, so the count must too")
                        .isEqualTo(1L),
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .as("the tag array does not depend on the position, so it is rebuilt")
                        .containsExactly("name:1"),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:1"))))
                        .as("a DCB read still skips a, since its position is not a number")
                        .isEmpty(),
                () -> assertThatThrownBy(() -> newEventStore(true))
                        .as("the repair rebuilt a's tag array and left its null position, so the store must keep refusing")
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("updateEvent damaged")
        );
    }

    @Test
    void a_store_requiring_repaired_events_refuses_an_event_whose_position_was_set_to_zero_by_hand() {
        eventStore.write("stream:1", List.of(event("a", "Defined")));
        eventStore.write("stream:1", List.of(event("b", "Renamed")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // A wrong fix for step 5, a number but not one any store assigns
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, 0L)));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.eventsRepaired())
                        .as("zero is not a position any store assigned, so there is nothing to put back")
                        .isZero(),
                () -> assertThat(result.unrecoverableEvents())
                        .as("the store refuses this event, so the repair has to name it")
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_NOT_POSITIVE),
                () -> assertThatThrownBy(() -> newStreamOnlyEventStore(false))
                        .as("an event at position zero is missing from every position read, so the store must refuse")
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("updateEvent damaged")
        );
    }

    @Test
    void a_store_requiring_repaired_events_refuses_an_unreadable_event_until_its_dcbtags_is_written_back() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1", "other:2")));
        events().updateOne(new Document("id", "a"),
                new Document("$unset", new Document(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, ""))
                        .append("$set", new Document(DcbCloudEvents.TAGS, 42)));

        assertThat(newRepair().run().unrecoverableEvents())
                .singleElement()
                .extracting(UnrecoverableEvent::reason)
                .isEqualTo(UnrecoverableEvent.Reason.UNREADABLE);

        assertThatThrownBy(() -> newEventStore(true))
                .as("the event is still missing from the conflict query, and the refusal must say how to get past it")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("step 5")
                .hasMessageContaining("turn off requireRepairedEvents");

        // Step 5: the operator writes the event's tags back joined with a newline, in any order, and runs the repair again
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(DcbCloudEvents.TAGS, "other:2\nname:1")));
        newRepair().run();

        assertAll(
                () -> assertThatNoException()
                        .as("step 5's fix for an unreadable dcbtags must be enough for the store to start")
                        .isThrownBy(() -> newEventStore(true)),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:1"))))
                        .as("a DCB read on the first tag written back must find the event again")
                        .containsExactly("a"),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("other:2"))))
                        .as("a DCB read on the second tag written back must find the event again")
                        .containsExactly("a")
        );
    }

    @Test
    void a_store_requiring_repaired_events_keeps_refusing_a_dcb_event_whose_position_left_as_a_string_is_removed() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(positionOfA))));

        assertThat(newRepair().run().unrecoverableEvents())
                .singleElement()
                .extracting(UnrecoverableEvent::reason)
                .isEqualTo(UnrecoverableEvent.Reason.POSITION_ALREADY_TAKEN);
        assertThatThrownBy(() -> newEventStore(true))
                .as("deciding to live without b's position changes nothing while the string is still there")
                .isInstanceOf(IllegalStateException.class);

        // Removing the string instead of setting a position, which step 5 says does not help
        events().updateOne(new Document("id", "b"), new Document("$unset", new Document(OccurrentCloudEventExtension.POSITION, "")));

        assertThatThrownBy(() -> newEventStore(true))
                .as("the rejected update left b's tag array unwritten too, so removing the string alone is not enough")
                .isInstanceOf(IllegalStateException.class);

        newRepair().run();

        assertAll(
                () -> assertThatThrownBy(() -> newEventStore(true))
                        .as("b is now a POSITION_LOST event, still missing from DCB reads, so the store must keep refusing until the setting is turned off")
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("updateEvent damaged"),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:2"))))
                        .as("a DCB event without a position is still missing from DCB reads, as step 5 says")
                        .isEmpty()
        );
    }

    @Test
    void a_store_requiring_repaired_events_starts_once_a_colliding_dcb_event_gets_its_position_back() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        long positionOfB = ((Number) requireNonNull(storedDocument("b").get(OccurrentCloudEventExtension.POSITION))).longValue();
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(positionOfA))));

        assertThat(newRepair().run().unrecoverableEvents())
                .singleElement()
                .extracting(UnrecoverableEvent::reason)
                .isEqualTo(UnrecoverableEvent.Reason.POSITION_ALREADY_TAKEN);

        // Step 5: the operator sets the position their own records say b had, as a NumberLong, and runs the repair again
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, positionOfB)));
        newRepair().run();

        assertAll(
                () -> assertThatNoException()
                        .as("step 5's fix of setting the position back must be enough for the store to start")
                        .isThrownBy(() -> newEventStore(true)),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:2"))))
                        .as("with its position back and its tag array rebuilt, the event must be in DCB reads again")
                        .containsExactly("b")
        );
    }

    @Test
    void a_store_requiring_repaired_events_starts_once_a_colliding_stream_event_gets_its_position_back() {
        eventStore.write("stream:1", List.of(event("a", "Defined")));
        eventStore.write("stream:1", List.of(event("b", "Renamed")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        long positionOfB = ((Number) requireNonNull(storedDocument("b").get(OccurrentCloudEventExtension.POSITION))).longValue();
        // a is the oldest event, so a store whose position is only on by default decides from a whether to keep it
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(positionOfB))));

        assertThat(newRepair().run().unrecoverableEvents())
                .singleElement()
                .extracting(UnrecoverableEvent::reason)
                .isEqualTo(UnrecoverableEvent.Reason.POSITION_ALREADY_TAKEN);
        assertThatThrownBy(() -> newStreamOnlyEventStore(false))
                .as("a plain stream event with a string position must keep a store requiring repaired events from starting")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");

        // Step 5: the operator sets the position their own records say a had, as a NumberLong
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, positionOfA)));

        assertAll(
                () -> assertThat(newStreamOnlyEventStore(false).writesPosition())
                        .as("the oldest event has its position back, so a store whose position is only on by default must keep it on")
                        .isTrue(),
                () -> assertThatNoException()
                        .as("step 5's fix for a plain stream event must be enough for the store to start, even requiring backfilled positions")
                        .isThrownBy(() -> newStreamOnlyEventStore(true)),
                () -> assertThat(eventIdsInPositionOrder())
                        .as("a position ordered read must return the fixed event again, in position order")
                        .containsExactly("a", "b")
        );
    }

    @Test
    void a_numeric_position_event_whose_tag_array_cannot_be_rebuilt_does_not_widen_the_range() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        // Position is untouched and already valid, so this event matches the filter only through its tag array, and
        // dcbtags here cannot be decoded, so nothing about the event can actually be rebuilt.
        events().updateOne(new Document("id", "a"),
                new Document("$unset", new Document(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, ""))
                        .append("$set", new Document(DcbCloudEvents.TAGS, 42)));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.UNREADABLE),
                () -> assertThat(result.eventsRepaired())
                        .as("nothing about this event could be rebuilt, so nothing was repaired")
                        .isZero(),
                () -> assertThat(result.minRepairedPosition())
                        .as("the event's own valid position must not bound a range of events this run repaired, since nothing about it was")
                        .isNull(),
                () -> assertThat(result.maxRepairedPosition()).isNull(),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("nothing reached this event at all, so its position must stay exactly as it was")
                        .isEqualTo(positionOfA)
        );
    }

    @Test
    void a_second_run_after_a_hand_set_position_still_bounds_the_range_with_it() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        long positionOfB = ((Number) requireNonNull(storedDocument("b").get(OccurrentCloudEventExtension.POSITION))).longValue();
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(positionOfA))));

        UpdateEventRepairResult first = newRepair().run();
        assertThat(first.unrecoverableEvents())
                .as("the first run must still collide on a's position, otherwise this test is not exercising the hand-fix step")
                .singleElement()
                .extracting(UnrecoverableEvent::reason)
                .isEqualTo(UnrecoverableEvent.Reason.POSITION_ALREADY_TAKEN);

        // Step 5: the operator resolves the collision by hand, giving b back its own original position rather than
        // a's. Written as a number, the way an operator fixing this in mongosh would write it, not as the damaged
        // string the tool would refuse to write back untouched.
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, positionOfB)));

        UpdateEventRepairResult second = newRepair().run();

        assertAll(
                () -> assertThat(second.unrecoverableEvents())
                        .as("b's position is valid now, so only its tag array is left to fix")
                        .isEmpty(),
                () -> assertThat(storedDocument("b").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .containsExactly("name:2"),
                () -> assertThat(second.minRepairedPosition())
                        .as("b's hand-set position must bound the range even though this run never wrote a position field")
                        .isEqualTo(positionOfB),
                () -> assertThat(second.maxRepairedPosition())
                        .isEqualTo(positionOfB)
        );
    }

    @Test
    void a_hand_set_position_that_is_not_positive_is_reported_rather_than_included_in_the_range() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // A typo in step 5's hand fix, written as a number rather than the damaged string the tool would otherwise
        // still treat as string-typed damage. The event matches the filter through its position and through the tag
        // array still there to rebuild.
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, 0L)));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_NOT_POSITIVE),
                () -> assertThat(result.minRepairedPosition())
                        .as("a position no store ever assigned must not be reported as part of the repaired range")
                        .isNull(),
                () -> assertThat(result.maxRepairedPosition()).isNull(),
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .as("the tag array does not depend on the position, so a forged position must not cost the event its tags too")
                        .containsExactly("name:1")
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("org.occurrent.testsupport.mongodb.StoredTagShapes#shapes")
    void the_repair_rebuilds_every_tag_index_a_store_requiring_repaired_events_refuses_and_reports_the_rest(StoredTagShapes.Shape shape) {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        StoredTagShapes.give(events(), shape);

        UpdateEventRepairResult result = newRepair().run();

        if (shape.startsAfterRepair()) {
            assertAll(
                    () -> assertThatNoException()
                            .as("the repair and the store share one idea of a damaged tag index, so whatever the repair rebuilds the store must start over")
                            .isThrownBy(() -> newEventStore(true)),
                    () -> assertThat(result.eventsRepaired())
                            .as("an event the store already starts over has nothing to repair, and every other one is repaired")
                            .isEqualTo(shape.starts() ? 0 : 1),
                    () -> assertThat(result.unrecoverableEvents()).isEmpty()
            );
        } else {
            assertAll(
                    () -> assertThatThrownBy(() -> newEventStore(true))
                            .as("a dcbtags that does not decode to a tag set, or a tag index with no dcbtags, gives the repair nothing to rebuild the fields from")
                            .isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("updateEvent damaged"),
                    () -> assertThat(result.unrecoverableEvents())
                            .as("an event the store refuses and the repair cannot fix has to be named, or the refusal points at nothing")
                            .singleElement()
                            .extracting(UnrecoverableEvent::reason)
                            .isEqualTo(UnrecoverableEvent.Reason.UNREADABLE)
            );
        }
    }

    @Test
    void tags_written_back_with_whitespace_are_stored_the_way_an_append_writes_them() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1", "other:2")));
        // Step 5 lets an operator write the tags back in any order and with whitespace around them
        events().updateOne(new Document("id", "a"),
                new Document("$unset", new Document(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, ""))
                        .append("$set", new Document(DcbCloudEvents.TAGS, " other:2\nname:1 ")));

        newRepair().run();

        assertAll(
                () -> assertThat(storedDocument("a").getString(DcbCloudEvents.TAGS))
                        .as("the store compares the index with the lines of dcbtags as stored, so the whitespace has to go")
                        .isEqualTo("name:1\nother:2"),
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .containsExactly("name:1", "other:2"),
                () -> assertThatNoException()
                        .as("a step 5 fix the runbook allows must be enough for the store to start")
                        .isThrownBy(() -> newEventStore(true))
        );
    }

    static Stream<Arguments> handSetPositionsNoStoreAssigns() {
        return Stream.of(
                Arguments.of("the double 1.5", 1.5d, UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                Arguments.of("the decimal 1.5", Decimal128.parse("1.5"), UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                Arguments.of("a boolean", true, UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                Arguments.of("the double NaN", Double.NaN, UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                Arguments.of("the double 2^63", Math.pow(2, 63), UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                Arguments.of("negative zero", -0.0d, UnrecoverableEvent.Reason.POSITION_NOT_POSITIVE),
                Arguments.of("the decimal -1", new Decimal128(-1), UnrecoverableEvent.Reason.POSITION_NOT_POSITIVE)
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("handSetPositionsNoStoreAssigns")
    void a_hand_set_position_no_store_assigns_is_reported_rather_than_read_as_a_nearby_whole_number(String description, Object position, UnrecoverableEvent.Reason reason) {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        // A slip in step 5's hand fix, made before the second run has rebuilt the tag index
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, position))
                        .append("$unset", new Document(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, "")));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .as("the store refuses this value, so the repair has to name it rather than take the whole number next to it")
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(reason),
                () -> assertThat(result.minRepairedPosition())
                        .as("a value no store assigned must not be reported as part of the repaired range")
                        .isNull(),
                () -> assertThat(result.maxRepairedPosition()).isNull(),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("a position that cannot be used must be left exactly as it was found")
                        .isEqualTo(position),
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .as("the tag index does not depend on the position, so it must be rebuilt anyway")
                        .containsExactly("name:1")
        );
    }

    @Test
    void an_array_position_is_reported_and_the_tag_array_is_rebuilt_once_the_position_is_fixed() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        // MongoDB accepts the array only because the tag array is gone, since the dcbTags and position index refuses
        // a document holding both as arrays
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, List.of(1L)))
                        .append("$unset", new Document(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, "")));

        UpdateEventRepairResult firstRun = newRepair().run();

        assertAll(
                () -> assertThat(firstRun.unrecoverableEvents())
                        .as("an array is not a position, so the repair has to name it rather than read the number inside it")
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                () -> assertThat(storedDocument("a").containsKey(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD))
                        .as("writing the tag array next to an array position fails on every retry, so the run must not try")
                        .isFalse()
        );

        // Step 5, the position set back by hand
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, 1L)));
        newRepair().run();

        assertAll(
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .as("once the position is a number the next run rebuilds the tag array")
                        .containsExactly("name:1"),
                () -> assertThatNoException().isThrownBy(() -> newEventStore(true))
        );
    }

    @Test
    void an_event_whose_position_string_is_not_a_number_still_gets_its_tag_array_back() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, "not-a-number")));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .as("the tag array does not depend on the position, so an unreadable position must not cost the event its tags too")
                        .containsExactly("name:1"),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("a position that cannot be read must be left exactly as it was found")
                        .isEqualTo("not-a-number"),
                () -> assertThat(result.minRepairedPosition())
                        .as("the tag array was repaired but the position was not, so the range must stay empty")
                        .isNull(),
                () -> assertThat(result.maxRepairedPosition()).isNull()
        );
    }

    @Test
    void an_event_whose_position_string_is_zero_is_reported_rather_than_written_back_as_a_number() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // Only an update function that set position itself produces this. Zero is what getPosition returns for an
        // event that has none, so no store ever assigned it.
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, "0")));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_NOT_POSITIVE),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("every position query reads position greater than zero, so storing zero as a number would report a repair and leave the event just as invisible")
                        .isEqualTo("0"),
                () -> assertThat(eventIdsInPositionOrder())
                        .as("the event stays outside position-ordered reads, which is what makes writing the value back a lie rather than a partial fix")
                        .isEmpty(),
                () -> assertThat(storedDocument("a").getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class))
                        .as("the tag array does not depend on the position, so a forged position must not cost the event its tags too")
                        .containsExactly("name:1")
        );
    }

    @Test
    void an_event_whose_position_string_is_negative_is_reported_rather_than_written_back_as_a_number() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, "-1")));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_NOT_POSITIVE),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("a negative position is not a value any store assigned, so it must be left as it was found")
                        .isEqualTo("-1")
        );
    }

    @Test
    void an_event_whose_position_is_above_the_store_counter_is_reported_rather_than_written_back() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // Only an update function that set position itself produces this. DCB reads and reads in position order stop
        // at the same counter, so they skip a position above it as they skip one at or below zero.
        long ceiling = eventStore.currentPosition();
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(ceiling + 1000))));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_ABOVE_COUNTER),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("a position the store never handed out must be left exactly as it was found")
                        .isEqualTo(String.valueOf(ceiling + 1000)),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:1"))))
                        .as("the event stays outside a DCB read either way, which is what makes writing the value back a lie rather than a partial fix")
                        .isEmpty()
        );
    }

    @Test
    void a_position_at_the_store_counter_is_repaired_rather_than_called_forged() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .as("the event's own position equals the counter, so a ceiling check that used the wrong comparison would condemn every healthy repair")
                        .isEmpty(),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:1"))))
                        .containsExactly("a")
        );
    }

    @Test
    void a_store_with_no_position_counter_has_no_ceiling_and_nothing_is_called_forged() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // Without a counter there is no ceiling to compare against. Reading a missing counter as zero and treating
        // zero as the ceiling would condemn every event in the collection at once.
        database.getCollection(DcbMarkerModel.positionCollectionName(EVENT_COLLECTION))
                .deleteOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .as("a missing counter means the ceiling is unknown, which is not the same as a ceiling of zero")
                        .isEmpty(),
                () -> assertThat(result.eventsRepaired())
                        .as("the repair must go ahead, since nothing about the event says its position is wrong")
                        .isEqualTo(1)
        );
    }

    @Test
    void a_position_above_the_counter_of_the_event_collection_is_repaired_when_the_counter_under_the_dcb_collection_base_name_is_higher() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        long ceiling = eventStore.currentPosition();
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(ceiling + 1000))));
        String dcbCollectionBaseName = "orders";
        database.getCollection(DcbMarkerModel.positionCollectionName(dcbCollectionBaseName))
                .insertOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID).append(DcbMarkerModel.COUNTER_POSITION, ceiling + 5000));

        UpdateEventRepairResult result = new UpdateEventRepair(database, EVENT_COLLECTION, dcbCollectionBaseName, UpdateEventRepairOptions.defaults()).run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .as("the counter in %s is above the event's position, so a run that read %s instead would call it forged",
                                DcbMarkerModel.positionCollectionName(dcbCollectionBaseName), DcbMarkerModel.positionCollectionName(EVENT_COLLECTION))
                        .isEmpty(),
                () -> assertThat(result.eventsRepaired()).isEqualTo(1)
        );
    }

    @Test
    void a_position_at_the_counter_of_the_event_collection_is_reported_when_the_counter_under_the_dcb_collection_base_name_is_lower() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1"), taggedEvent("b", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        long ceiling = eventStore.currentPosition();
        String dcbCollectionBaseName = "orders";
        database.getCollection(DcbMarkerModel.positionCollectionName(dcbCollectionBaseName))
                .insertOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID).append(DcbMarkerModel.COUNTER_POSITION, ceiling - 1));

        UpdateEventRepairResult result = new UpdateEventRepair(database, EVENT_COLLECTION, dcbCollectionBaseName, UpdateEventRepairOptions.defaults()).run();

        assertThat(result.unrecoverableEvents())
                .as("the event holds position %s and the counter in %s is %s, so a run that read %s instead would repair it",
                        ceiling, DcbMarkerModel.positionCollectionName(dcbCollectionBaseName), ceiling - 1, DcbMarkerModel.positionCollectionName(EVENT_COLLECTION))
                .singleElement()
                .extracting(UnrecoverableEvent::reason)
                .isEqualTo(UnrecoverableEvent.Reason.POSITION_ABOVE_COUNTER);
    }

    @Test
    void an_event_damaged_in_two_ways_at_once_counts_as_one_unrecoverable_event() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // Two independent reasons on one document. The tag encoding cannot be read and neither can the position, so
        // the run produces two findings about one event.
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(DcbCloudEvents.TAGS, 42)
                        .append(OccurrentCloudEventExtension.POSITION, "not-a-number")));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .as("both reasons must be reported, since an operator needs to see everything wrong with the event")
                        .extracting(UnrecoverableEvent::reason)
                        .containsExactlyInAnyOrder(UnrecoverableEvent.Reason.UNREADABLE, UnrecoverableEvent.Reason.POSITION_NOT_A_NUMBER),
                () -> assertThat(result.unrecoverableEventCount())
                        .as("the count is of events, because that is what the CLI's exit message and the runbook present as how many events a person has to look at")
                        .isEqualTo(1)
        );
    }

    @Test
    void a_repair_whose_acknowledgement_is_lost_still_counts_the_event_it_repaired() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        UpdateEventRepairResult result =
                new UpdateEventRepair(databaseLosingTheFirstUpdateAcknowledgement(), EVENT_COLLECTION, UpdateEventRepairOptions.defaults()).run();

        assertAll(
                () -> assertThat(result.eventsRepaired())
                        .as("the retry modifies nothing only because the write it is retrying already landed, so counting it as unrepaired understates the run")
                        .isEqualTo(1),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:1"))))
                        .as("the event really is repaired, which is what makes the count of zero wrong rather than conservative")
                        .containsExactly("a")
        );
    }

    @Test
    void a_lost_position_is_still_reported_by_a_run_that_never_saw_the_event_lose_it() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        events().updateOne(new Document("id", "a"),
                new Document("$unset", new Document(OccurrentCloudEventExtension.POSITION, "")));

        // The first run rebuilds the tag array, which stops the event matching the damaged-event filter. Standing in
        // for a run killed between that write and its checkpoint, whose findings were never persisted.
        newRepair().run();

        UpdateEventRepairResult second = newRepair().run();

        assertAll(
                () -> assertThat(second.unrecoverableEvents())
                        .as("the second run cannot rediscover the event, which is why the count below cannot come from the walk")
                        .isEmpty(),
                () -> assertThat(second.eventsWithLostPosition())
                        .as("a finished run must not report a clean collection while an event is still missing its position")
                        .isEqualTo(1),
                () -> assertThat(eventIdsInPositionOrder())
                        .as("the event really is still outside position-ordered reads, so reporting zero would be false rather than merely incomplete")
                        .isEmpty()
        );
    }

    @Test
    void an_event_whose_dcbtags_is_an_explicit_null_is_reported_rather_than_silently_skipped() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // $exists matches a field holding null, so this document is counted as needing repair. Treating it like an
        // absent field would leave the run finishing clean while report() still counted it.
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(DcbCloudEvents.TAGS, null)));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.UNREADABLE),
                () -> assertThat(newRepair().report().eventsNeedingRepair())
                        .as("whatever the run says about this event, the report must agree, and it still counts it")
                        .isEqualTo(1)
        );
    }

    @Test
    void one_unreadable_event_does_not_stop_the_rest_of_the_collection_being_repaired() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // Nothing Occurrent writes produces a non-string dcbtags, so this stands in for a document edited outside
        // the library. Reading it throws, and the run has to carry on to the events after it.
        events().updateOne(new Document("id", "a"),
                new Document("$set", new Document(DcbCloudEvents.TAGS, 42)));

        UpdateEventRepairResult result = newRepair().run();

        assertAll(
                () -> assertThat(result.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.UNREADABLE),
                () -> assertThat(result.eventsRepaired())
                        .as("both events must be repaired, since an unreadable tag encoding does not stop the position being restored")
                        .isEqualTo(2),
                () -> assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                        .as("the position does not depend on the tags, so an unreadable tag encoding must not cost the event its position too")
                        .isInstanceOf(Long.class),
                () -> assertThat(dcbEventIds(DcbCriteria.tags(Tag.parse("name:2"))))
                        .as("an event after the unreadable one must be visible again")
                        .containsExactly("b")
        );
    }

    @Test
    void a_killed_run_leaves_a_readable_collection_and_a_later_run_finishes_the_job() throws Exception {
        for (int i = 0; i < 4; i++) {
            String id = "event-" + i;
            eventStore.append(List.of(taggedEvent(id, "Defined", "name:" + i)));
            damageTheWayUpdateEventUsedTo(id, original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        }
        assertThat(newRepair().report().eventsNeedingRepair()).isEqualTo(4);

        UpdateEventRepair throttledRepair = new UpdateEventRepair(database, EVENT_COLLECTION,
                UpdateEventRepairOptions.defaults().withBatchSize(1).withThrottleMillis(60_000));
        Thread runner = new Thread(throttledRepair::run);
        runner.start();
        waitUntilRepaired(1);
        runner.interrupt();
        runner.join(30_000);

        long repairedByTheKilledRun = 4 - newRepair().report().eventsNeedingRepair();
        assertAll(
                () -> assertThat(repairedByTheKilledRun)
                        .as("a killed run must keep the events it already repaired")
                        .isPositive(),
                () -> assertThat(repairedByTheKilledRun)
                        .as("a killed run must not have finished, otherwise this test does not exercise resuming")
                        .isLessThan(4),
                () -> assertThat(events().countDocuments())
                        .as("every event must still be readable after a killed run")
                        .isEqualTo(4)
        );

        UpdateEventRepairResult resumed = newRepair().run();

        assertAll(
                () -> assertThat(resumed.eventsRepaired()).isEqualTo(4 - repairedByTheKilledRun),
                () -> assertThat(newRepair().report().eventsNeedingRepair())
                        .as("the resumed run must leave nothing damaged behind")
                        .isZero(),
                () -> assertThat(dcbEventIds(DcbCriteria.all()))
                        .as("every repaired event must be visible to a DCB read again")
                        .hasSize(4)
        );
    }

    @Test
    void a_resumed_run_still_reports_the_unrepairable_damage_the_interrupted_run_found() {
        // The first event cannot get its position back, the rest can. Repairing one event per batch and stopping
        // after the first puts that finding behind the checkpoint, where a resumed run never looks again.
        eventStore.append(List.of(taggedEvent("event-0", "Defined", "name:0")));
        damageTheWayUpdateEventUsedTo("event-0", original -> taggedEvent("event-0", "Renamed", "name:0"));
        for (int i = 1; i < 3; i++) {
            String id = "event-" + i;
            eventStore.append(List.of(taggedEvent(id, "Defined", "name:" + i)));
            damageTheWayUpdateEventUsedTo(id, original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        }

        UpdateEventRepair oneBatchOnly = new UpdateEventRepair(database, EVENT_COLLECTION,
                UpdateEventRepairOptions.defaults().withBatchSize(1).withThrottleMillis(60_000));
        Thread runner = new Thread(oneBatchOnly::run);
        runner.start();
        waitUntilCheckpointExists();
        runner.interrupt();

        UpdateEventRepairResult resumed = newRepair().run();

        assertThat(resumed.unrecoverableEventCount())
                .as("a resumed run must carry the count the interrupted run already found, otherwise it reports a clean repair over damage that is still there")
                .isEqualTo(1);
    }

    @Test
    void a_resumed_run_still_reports_the_repaired_range_the_interrupted_run_found() throws InterruptedException {
        // Repairing one event per batch and stopping after the first checkpoints that event's position behind the
        // checkpoint, where a resumed run never looks again.
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        long positionOfB = ((Number) requireNonNull(storedDocument("b").get(OccurrentCloudEventExtension.POSITION))).longValue();
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        UpdateEventRepair oneBatchOnly = new UpdateEventRepair(database, EVENT_COLLECTION,
                UpdateEventRepairOptions.defaults().withBatchSize(1).withThrottleMillis(60_000));
        Thread runner = new Thread(oneBatchOnly::run);
        AtomicReference<Throwable> runnerFailure = new AtomicReference<>();
        runner.setUncaughtExceptionHandler((thread, failure) -> runnerFailure.set(failure));
        runner.start();
        waitUntilCheckpointExists();
        runner.interrupt();
        runner.join(30_000);

        assertAll(
                () -> assertThat(runner.isAlive())
                        .as("the interrupted run must have stopped before the resumed run starts, otherwise the two can race over the same checkpoint")
                        .isFalse(),
                // The interrupt arrives in the throttle sleep or in a driver call, which one depends on where the runner is
                // once the checkpoint is visible, and both fail the run with the interruption in the cause chain
                () -> assertThat(runnerFailure.get())
                        .as("interrupting the run must fail it rather than let it continue or die some other way")
                        .isInstanceOf(RuntimeException.class)
                        .satisfies(failure -> assertThat(causeChainOf(failure))
                                .as("the failure must say the run was interrupted")
                                .anyMatch(cause -> cause instanceof InterruptedException || cause instanceof MongoInterruptedException)),
                () -> assertThat(database.getCollection(EVENT_COLLECTION + "_update_event_repair_checkpoint").countDocuments())
                        .as("an interrupted run must keep the checkpoint it wrote, wherever the interrupt caught it")
                        .isPositive()
        );

        UpdateEventRepairResult resumed = newRepair().run();

        assertAll(
                () -> assertThat(resumed.minRepairedPosition())
                        .as("a resumed run must carry the range the interrupted run already found, otherwise it hides the earlier segment's positions from step 7")
                        .isEqualTo(Math.min(positionOfA, positionOfB)),
                () -> assertThat(resumed.maxRepairedPosition())
                        .isEqualTo(Math.max(positionOfA, positionOfB))
        );
    }

    @Test
    void a_resumed_run_still_reports_the_position_a_killed_run_repaired_but_never_got_to_checkpoint_after() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());

        UpdateEventRepair killedRightAfterRepairingTheEvent = new UpdateEventRepair(
                databaseFailingTheCheckpointWriteThatFollowsAnEventRepair(), EVENT_COLLECTION,
                UpdateEventRepairOptions.defaults().withBatchSize(1), RetryStrategy.none());

        assertThatThrownBy(killedRightAfterRepairingTheEvent::run)
                .as("the checkpoint write that follows the event write must fail, or this test never reaches the gap the fix closes")
                .isInstanceOf(MongoCommandException.class)
                .extracting(e -> ((MongoCommandException) e).getErrorCode())
                .as("the error must be the failpoint's own BadValue, or the proxy caught some other command instead of the intended checkpoint write")
                .isEqualTo(2);

        assertThat(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))
                .as("the event must already be repaired by the time the checkpoint write after it fails")
                .isInstanceOf(Number.class);

        UpdateEventRepairResult resumed = newRepair().run();

        assertAll(
                () -> assertThat(resumed.eventsRepaired())
                        .as("the event is already repaired, so the resumed run has nothing left to do itself")
                        .isZero(),
                () -> assertThat(resumed.minRepairedPosition())
                        .as("a consumer below this position must not be excluded from recovery, since the killed run repaired it before it could checkpoint")
                        .isEqualTo(positionOfA),
                () -> assertThat(resumed.maxRepairedPosition()).isEqualTo(positionOfA)
        );
    }

    @Test
    void a_resumed_run_can_report_a_range_wider_than_anything_it_actually_repaired() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        eventStore.append(List.of(taggedEvent("b", "Defined", "name:2")));
        long positionOfA = ((Number) requireNonNull(storedDocument("a").get(OccurrentCloudEventExtension.POSITION))).longValue();
        damageTheWayUpdateEventUsedTo("b", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // b's damaged string claims a's position, so its write is rejected, but the pre-batch checkpoint below
        // cannot know that yet, since finding out means asking the same index the write itself asks.
        events().updateOne(new Document("id", "b"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(positionOfA))));

        UpdateEventRepair killedRightAfterRejectingB = new UpdateEventRepair(
                databaseFailingTheCheckpointWriteThatFollowsAnEventRepair(), EVENT_COLLECTION,
                UpdateEventRepairOptions.defaults().withBatchSize(1), RetryStrategy.none());

        assertThatThrownBy(killedRightAfterRejectingB::run)
                .as("the checkpoint write that follows the rejected write must fail, or this test never reaches the gap this design accepts")
                .isInstanceOf(MongoCommandException.class)
                .extracting(e -> ((MongoCommandException) e).getErrorCode())
                .as("the error must be the failpoint's own BadValue, or the proxy caught some other command instead of the intended checkpoint write")
                .isEqualTo(2);

        UpdateEventRepairResult resumed = newRepair().run();

        assertAll(
                () -> assertThat(resumed.eventsRepaired())
                        .as("b's position is not its own, so the resumed run cannot write it any more than the killed one could")
                        .isZero(),
                () -> assertThat(resumed.unrecoverableEvents())
                        .singleElement()
                        .extracting(UnrecoverableEvent::reason)
                        .isEqualTo(UnrecoverableEvent.Reason.POSITION_ALREADY_TAKEN),
                () -> assertThat(resumed.minRepairedPosition())
                        .as("the killed run's checkpoint is a superset that already included a's position before b's write was rejected, and a kill before the post-batch write left it there")
                        .isEqualTo(positionOfA),
                () -> assertThat(resumed.maxRepairedPosition()).isEqualTo(positionOfA)
        );
    }

    @Test
    void a_resumed_run_still_reports_an_unrecoverable_finding_a_killed_run_could_no_longer_be_rediscovered_by() {
        eventStore.append(List.of(taggedEvent("a", "Defined", "name:1")));
        damageTheWayUpdateEventUsedTo("a", original -> CloudEventBuilder.v1(original).withSubject("rewritten").build());
        // A typo in step 5's hand fix, a whole number above the counter, which the filter cannot see because it
        // cannot read the counter. The tag array is still there to rebuild, so repairEvent's write reaches the
        // server and fixes the one thing that matched this event against the filter, while its position stays
        // exactly as far above the counter as it was.
        events().updateOne(new Document("id", "a"), new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, 99L)));

        UpdateEventRepair killedRightAfterFixingTheTagArray = new UpdateEventRepair(
                databaseFailingTheCheckpointWriteThatFollowsAnEventRepair(), EVENT_COLLECTION,
                UpdateEventRepairOptions.defaults().withBatchSize(1), RetryStrategy.none());

        assertThatThrownBy(killedRightAfterFixingTheTagArray::run)
                .as("the checkpoint write that follows the tag-array write must fail, or this test never reaches the gap this design closes")
                .isInstanceOf(MongoCommandException.class)
                .extracting(e -> ((MongoCommandException) e).getErrorCode())
                .as("the error must be the failpoint's own BadValue, or the proxy caught some other command instead of the intended checkpoint write")
                .isEqualTo(2);

        assertThat(newRepair().report().eventsNeedingRepair())
                .as("the tag fix must have reached the server, or this event still matches the filter and the test proves nothing")
                .isZero();

        UpdateEventRepairResult resumed = newRepair().run();

        assertAll(
                () -> assertThat(resumed.eventsRepaired())
                        .as("nothing still matches the filter, so the resumed run repairs nothing itself")
                        .isZero(),
                () -> assertThat(resumed.unrecoverableEventCount())
                        .as("the killed run's checkpoint already counted a's position above the counter before the tag fix took it out of the filter's reach, and a kill before the post-batch write left that count there")
                        .isEqualTo(1)
        );
    }

    private static List<Throwable> causeChainOf(Throwable failure) {
        return Stream.iterate(failure, Objects::nonNull, Throwable::getCause).toList();
    }

    private void waitUntilCheckpointExists() {
        for (int attempt = 0; attempt < 200; attempt++) {
            if (database.getCollection(EVENT_COLLECTION + "_update_event_repair_checkpoint").countDocuments() > 0) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new AssertionError("The throttled repair never wrote a checkpoint, so there was nothing to resume from");
    }

    private List<String> eventIdsInPositionOrder() {
        try (var events = eventStore.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            return events.map(CloudEvent::getId).toList();
        }
    }

    /**
     * Runs the write-back {@code updateEvent} ran before PR 901, so the document left behind carries the real defect
     * rather than an imitation of it. PR 901 added {@code preserveStreamIdentity}, {@code preservePosition},
     * {@code preserveTags} and {@code preservePositionAndDcbTags} on top of exactly this sequence.
     */
    private void damageTheWayUpdateEventUsedTo(String eventId, UnaryOperator<CloudEvent> updateFunction) {
        Document stored = storedDocument(eventId);
        CloudEvent current = DcbDocumentMapper.toCloudEvent(TimeRepresentation.RFC_3339_STRING, stored);
        CloudEvent updated = OccurrentCloudEventExtension.preserveAppendId(current, updateFunction.apply(current));

        Document damaged = OccurrentCloudEventMongoDocumentMapper.convertToDocument(
                TimeRepresentation.RFC_3339_STRING,
                stored.getString(OccurrentCloudEventExtension.STREAM_ID),
                requireNonNull(stored.getLong(OccurrentCloudEventExtension.STREAM_VERSION)),
                updated);
        damaged.put("_id", stored.get("_id"));
        events().replaceOne(new Document("_id", stored.get("_id")), damaged);

        Document afterDamage = storedDocument(eventId);
        assertThat(afterDamage.get(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD))
                .as("the pre-901 write-back must drop the indexed tag array, otherwise this helper no longer reproduces the defect")
                .isNull();
        Object position = afterDamage.get(OccurrentCloudEventExtension.POSITION);
        assertThat(position == null || position instanceof String)
                .as("the pre-901 write-back must leave position as a string or drop it, but it was %s", position)
                .isTrue();
    }

    private SpringMongoEventStore newEventStore(boolean requireRepairedEvents) {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENT_COLLECTION)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .requireRepairedEvents(requireRepairedEvents)
                .build();
        return new SpringMongoEventStore(mongoTemplate, config);
    }

    // STREAM only and no withStreamPosition(), so position is only on by default and the store decides at startup
    private SpringMongoEventStore newStreamOnlyEventStore(boolean requireBackfilledPosition) {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENT_COLLECTION)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .requireRepairedEvents(true)
                .requireBackfilledPosition(requireBackfilledPosition)
                .build();
        return new SpringMongoEventStore(mongoTemplate, config);
    }

    private UpdateEventRepair newRepair() {
        return new UpdateEventRepair(database, EVENT_COLLECTION, UpdateEventRepairOptions.defaults());
    }

    @Test
    void an_error_no_later_attempt_can_get_past_fails_the_run_at_once() {
        // What a MongoDB user with only the read role gets from its first command. alwaysOn, so a retry that does
        // not tell this apart from an outage spins on it for as long as the timeout lets it.
        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", "alwaysOn")
                .append("data", new Document("failCommands", List.of("find")).append("errorCode", 13)));
        try {
            assertThatThrownBy(() -> assertTimeoutPreemptively(Duration.ofSeconds(10), () -> newRepair().run()))
                    .as("Unauthorized comes back on every attempt until someone grants the privilege, so the run has to fail with it rather than retry it")
                    .isInstanceOf(MongoCommandException.class)
                    .extracting(e -> ((MongoCommandException) e).getErrorCode())
                    .isEqualTo(13);
        } finally {
            mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
        }
    }

    @Test
    void an_error_a_later_attempt_can_succeed_on_is_retried() {
        AtomicInteger counts = new AtomicInteger();
        MongoDatabase firstCountLosesItsConnection = databaseWithEvents(realEvents -> (proxy, method, args) -> {
            if (method.getName().equals("countDocuments") && counts.incrementAndGet() == 1) {
                throw new MongoSocketReadException("Simulated loss of a connection", new ServerAddress());
            }
            return invoke(method, realEvents, args);
        });

        UpdateEventRepairReport report = new UpdateEventRepair(firstCountLosesItsConnection, EVENT_COLLECTION, UpdateEventRepairOptions.defaults()).report();

        assertAll(
                () -> assertThat(report.eventsNeedingRepair()).isZero(),
                () -> assertThat(counts)
                        .as("a lost connection is an outage a later attempt gets past, so the count that met it has to run again")
                        .hasValue(3)
        );
    }

    @Test
    void an_error_code_a_later_attempt_can_succeed_on_is_retried_without_a_label() {
        // ExceededTimeLimit is on the retryable reads list, and on a read the driver raises it as a plain
        // MongoCommandException with no label and no subtype saying so. The driver retries a read once on its own,
        // so the failpoint outlasts that and the error reaches the repair.
        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                .append("mode", new Document("times", 4))
                .append("data", new Document("failCommands", List.of("find")).append("errorCode", 262)));
        try {
            assertThatNoException()
                    .as("a code the retryable reads specification lists is one a later attempt gets past, whatever exception type it arrives in")
                    .isThrownBy(() -> assertTimeoutPreemptively(Duration.ofSeconds(30), () -> newRepair().run()));
        } finally {
            mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("errorsAndWhetherALaterAttemptCanSucceed")
    void the_repair_retries_only_an_error_a_later_attempt_can_succeed_on(String description, Throwable error, boolean retried) {
        assertThat(UpdateEventRepair.retryable(error)).isEqualTo(retried);
    }

    static Stream<Arguments> errorsAndWhetherALaterAttemptCanSucceed() {
        MongoException labelledRetryableWrite = new MongoException(1, "labelled by the server");
        labelledRetryableWrite.addLabel("RetryableWriteError");
        MongoException labelledTransient = new MongoException(1, "labelled by the server");
        labelledTransient.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
        MongoCredential credential = MongoCredential.createScramSha256Credential("repair", "admin", "test".toCharArray());
        return Stream.of(
                Arguments.of("a lost connection", new MongoSocketReadException("lost", new ServerAddress()), true),
                Arguments.of("a server that is no longer primary", new MongoNotPrimaryException(commandError(10107, "NotWritablePrimary"), new ServerAddress()), true),
                Arguments.of("a server that is recovering", new MongoNodeIsRecoveringException(commandError(91, "ShutdownInProgress"), new ServerAddress()), true),
                Arguments.of("an error labelled RetryableWriteError", labelledRetryableWrite, true),
                Arguments.of("an unlabelled HostUnreachable", new MongoCommandException(commandError(6, "HostUnreachable"), new ServerAddress()), true),
                Arguments.of("an unlabelled ExceededTimeLimit", new MongoCommandException(commandError(262, "ExceededTimeLimit"), new ServerAddress()), true),
                Arguments.of("an unlabelled ReadConcernMajorityNotAvailableYet", new MongoCommandException(commandError(134, "ReadConcernMajorityNotAvailableYet"), new ServerAddress()), true),
                Arguments.of("an unlabelled PrimarySteppedDown", new MongoCommandException(commandError(189, "PrimarySteppedDown"), new ServerAddress()), true),
                Arguments.of("a write concern error ShutdownInProgress", new MongoWriteConcernException(new WriteConcernError(91, "ShutdownInProgress", "shutting down", new BsonDocument()), null, new ServerAddress()), true),
                Arguments.of("a failure to authenticate caused by a lost connection", new MongoSecurityException(credential, "authentication failed", new MongoSocketReadException("lost", new ServerAddress())), true),
                Arguments.of("a failure to authenticate caused by a wrong password", new MongoSecurityException(credential, "authentication failed", new MongoCommandException(commandError(18, "AuthenticationFailed"), new ServerAddress())), false),
                Arguments.of("no server to select, which neither specification retries", new MongoTimeoutException("no server"), false),
                Arguments.of("an error labelled TransientTransactionError, which the repair never runs in a transaction to get", labelledTransient, false),
                Arguments.of("a write concern error UnsatisfiableWriteConcern", new MongoWriteConcernException(new WriteConcernError(100, "UnsatisfiableWriteConcern", "no", new BsonDocument()), null, new ServerAddress()), false),
                Arguments.of("Unauthorized", new MongoCommandException(commandError(13, "Unauthorized"), new ServerAddress()), false),
                Arguments.of("an unlabelled BadValue", new MongoCommandException(commandError(2, "BadValue"), new ServerAddress()), false),
                Arguments.of("an error outside the driver", new IllegalStateException("not MongoDB"), false)
        );
    }

    private static BsonDocument commandError(int code, String codeName) {
        return new BsonDocument("ok", new BsonInt32(0))
                .append("code", new BsonInt32(code))
                .append("codeName", new BsonString(codeName))
                .append("errmsg", new BsonString(codeName));
    }

    @SuppressWarnings("unchecked")
    private MongoDatabase databaseWithEvents(java.util.function.Function<MongoCollection<Document>, java.lang.reflect.InvocationHandler> events) {
        MongoCollection<Document> wrapped = (MongoCollection<Document>) Proxy.newProxyInstance(
                MongoCollection.class.getClassLoader(),
                new Class<?>[]{MongoCollection.class},
                events.apply(events()));
        return (MongoDatabase) Proxy.newProxyInstance(
                MongoDatabase.class.getClassLoader(),
                new Class<?>[]{MongoDatabase.class},
                (proxy, method, args) -> method.getName().equals("getCollection") && EVENT_COLLECTION.equals(args[0])
                        ? wrapped
                        : invoke(method, database, args));
    }

    /**
     * A database whose event collection applies its first {@code updateOne} and then throws, which is what a lost
     * acknowledgement looks like from the client. The retry that follows re-sends the same {@code $set} against a
     * document that already has it, so the server matches it and modifies nothing. That is the only way the two
     * counts disagree, and it cannot be produced by writing a document into the collection by hand.
     */
    @SuppressWarnings("unchecked")
    private MongoDatabase databaseLosingTheFirstUpdateAcknowledgement() {
        MongoCollection<Document> realEvents = events();
        AtomicBoolean acknowledgementStillToLose = new AtomicBoolean(true);
        MongoCollection<Document> flakyEvents = (MongoCollection<Document>) Proxy.newProxyInstance(
                MongoCollection.class.getClassLoader(),
                new Class<?>[]{MongoCollection.class},
                (proxy, method, args) -> {
                    Object result = invoke(method, realEvents, args);
                    if (method.getName().equals("updateOne") && acknowledgementStillToLose.compareAndSet(true, false)) {
                        throw new MongoSocketReadException("Simulated loss of the acknowledgement of a write the server applied", new ServerAddress());
                    }
                    return result;
                });
        return (MongoDatabase) Proxy.newProxyInstance(
                MongoDatabase.class.getClassLoader(),
                new Class<?>[]{MongoDatabase.class},
                (proxy, method, args) -> method.getName().equals("getCollection") && EVENT_COLLECTION.equals(args[0])
                        ? flakyEvents
                        : invoke(method, database, args));
    }

    /**
     * A database whose checkpoint collection lets its first {@code findOneAndUpdate} through, the one this fix
     * writes before a batch's events are touched, then arms a real MongoDB {@code failCommand} failpoint that fails
     * the next one, which is the post-batch write. The failpoint is armed only once the first call has already
     * returned, so a race between the two calls cannot make it catch the wrong one, and {@code mode: {times: 1}}
     * means it fires exactly once and needs no cleanup. {@code BadValue} is not one of the error codes a driver's
     * own retryable-writes support retries on its own, so the failure reaches {@code UpdateEventRepair} instead of
     * being silently absorbed a layer below it.
     */
    @SuppressWarnings("unchecked")
    private MongoDatabase databaseFailingTheCheckpointWriteThatFollowsAnEventRepair() {
        MongoCollection<Document> realCheckpoints = database.getCollection(EVENT_COLLECTION + "_update_event_repair_checkpoint");
        AtomicInteger findOneAndUpdateCalls = new AtomicInteger();
        MongoCollection<Document> checkpointsFailingTheSecondWrite = (MongoCollection<Document>) Proxy.newProxyInstance(
                MongoCollection.class.getClassLoader(),
                new Class<?>[]{MongoCollection.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("findOneAndUpdate") && findOneAndUpdateCalls.incrementAndGet() > 1) {
                        mongoClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                                .append("mode", new Document("times", 1))
                                .append("data", new Document("failCommands", List.of("findAndModify")).append("errorCode", 2)));
                    }
                    return invoke(method, realCheckpoints, args);
                });
        return (MongoDatabase) Proxy.newProxyInstance(
                MongoDatabase.class.getClassLoader(),
                new Class<?>[]{MongoDatabase.class},
                (proxy, method, args) -> method.getName().equals("getCollection") && (EVENT_COLLECTION + "_update_event_repair_checkpoint").equals(args[0])
                        ? checkpointsFailingTheSecondWrite
                        : invoke(method, database, args));
    }

    private static Object invoke(Method method, Object target, Object @Nullable [] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private void waitUntilRepaired(int atLeast) throws InterruptedException {
        for (int attempt = 0; attempt < 200; attempt++) {
            if (4 - newRepair().report().eventsNeedingRepair() >= atLeast) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("The throttled repair never repaired an event, so there was nothing to interrupt");
    }

    private List<String> dcbEventIds(DcbCriteria criteria) {
        return eventStore.read(criteria, DcbReadOptions.fromBeginning()).events().stream().map(CloudEvent::getId).toList();
    }

    private static List<String> sortedTags(Document document) {
        List<String> tags = new ArrayList<>(document.getList(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, String.class));
        tags.sort(String::compareTo);
        return tags;
    }

    private MongoCollection<Document> events() {
        return database.getCollection(EVENT_COLLECTION);
    }

    private Document storedDocument(String eventId) {
        return requireNonNull(events().find(new Document("id", eventId).append("source", SOURCE.toString())).first());
    }

    private static CloudEvent taggedEvent(String id, String type, String... tags) {
        return DcbCloudEvents.withTags(event(id, type), Arrays.stream(tags).map(Tag::parse).toList());
    }

    private static CloudEvent event(String id, String type) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(SOURCE)
                .withType(type)
                .withTime(OffsetDateTime.now())
                .withData("{}".getBytes(UTF_8))
                .build();
    }
}
