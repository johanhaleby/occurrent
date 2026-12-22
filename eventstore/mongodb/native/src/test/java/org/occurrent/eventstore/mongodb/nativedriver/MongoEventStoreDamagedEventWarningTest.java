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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbDocumentMapper;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.occurrent.testsupport.mongodb.StoredPositionShapes;
import org.occurrent.testsupport.mongodb.StoredPositionShapes.Kind;
import org.occurrent.testsupport.mongodb.StoredPositionShapes.Shape;
import org.occurrent.testsupport.mongodb.StoredCounterShapes;
import org.occurrent.testsupport.mongodb.StoredTagShapes;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * The startup check for events that {@code updateEvent} damaged before 0.34.0. A damaged event is missing from every
 * position query, so this check is the only thing that tells anyone it is there, and
 * {@code requireRepairedEvents(true)} turns its warning into a refusal to start.
 * <p>
 * The healthy case matters as much as the damaged one. This warning stays in the store for as long as anyone might
 * still be upgrading across the defect, so a version that cried wolf would put a scary line in the log of every
 * store that was never damaged, on every startup, forever.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoEventStoreDamagedEventWarningTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final String EVENT_COLLECTION = "events";
    // A DCB store builds the position and tag index on its collection, and the flush keeps indexes, so the DCB tests
    // keep to a collection of their own, or the compound index refuses the array positions the other tests store.
    private static final String DCB_COLLECTION = "dcb_events";
    private static final Tag TAG = Tag.parse("name:1");

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private String databaseName;
    private ListAppender<ILoggingEvent> logAppender;
    private Logger storeLogger;

    @BeforeEach
    void create_mongo_client_and_capture_the_store_log() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".damaged");
        mongoClient = MongoClients.create(connectionString);
        databaseName = requireNonNull(connectionString.getDatabase());

        logAppender = new ListAppender<>();
        logAppender.start();
        storeLogger = (Logger) LoggerFactory.getLogger(MongoEventStore.class);
        storeLogger.addAppender(logAppender);
    }

    @AfterEach
    void close_mongo_client_and_release_the_log() {
        storeLogger.detachAppender(logAppender);
        logAppender.stop();
        mongoClient.close();
    }

    @Test
    void a_store_warns_when_it_starts_on_a_collection_holding_an_event_with_a_string_position() {
        newEventStore().write("stream:1", List.of(event("Defined")));
        makePositionAString();

        newEventStore();

        assertThat(warnings())
                .as("a store must say so when it starts on damaged events, since nothing else will")
                .anySatisfy(message -> assertThat(message).contains("updateEvent damaged", "update-event-repair"));
    }

    @Test
    void a_store_says_nothing_when_every_position_is_a_number() {
        newEventStore().write("stream:1", List.of(event("Defined")));

        logAppender.list.clear();
        newEventStore();

        assertThat(warnings())
                .as("a healthy store must not be warned about damage it does not have")
                .noneSatisfy(message -> assertThat(message).contains("updateEvent damaged"));
    }

    @Test
    void a_store_that_refuses_to_start_over_unpositioned_events_still_warns_about_the_damage_first() {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed")));
        makePositionAString();
        // An update function returning an event built from scratch stored no position at all, so this event reaches
        // the unpositioned check looking like history that predates position. Backfilling it would give it a
        // position it never had, so the damage warning has to be out before that check refuses to start.
        dropPositionFromTheSecondEvent();

        logAppender.list.clear();
        assertThatThrownBy(this::newStoreRequiringBackfilledPosition)
                .as("the unpositioned check must still fail startup when it is configured to")
                .isInstanceOf(IllegalStateException.class);

        assertThat(warnings())
                .as("the damage warning must be logged before startup is refused, otherwise the only message an operator sees points at the position backfill")
                .anySatisfy(message -> assertThat(message).contains("updateEvent damaged", "update-event-repair"));
    }

    @Test
    void a_store_told_to_require_repaired_events_refuses_to_start_until_the_damage_is_gone() {
        newEventStore().write("stream:1", List.of(event("Defined")));
        makePositionAString();

        assertThatThrownBy(this::newStoreRequiringRepairedEvents)
                .as("an operator who asked for this must not get a store that accepts a conditional append against a damaged event")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged")
                .hasMessageContaining("update-event-repair.md");

        makePositionANumberAgain();

        assertThatNoException()
                .as("the same setting must let a repaired store start, otherwise it refuses on the setting rather than on the damage")
                .isThrownBy(this::newStoreRequiringRepairedEvents);
    }

    @Test
    void a_store_told_to_require_repaired_events_refuses_a_dcb_event_that_lost_its_position_even_once_its_tag_index_is_rebuilt() {
        newEventStore().write("stream:1", List.of(event("Defined")));
        // What the old write-back left when an update function returned a DCB event built from scratch. No string
        // position is involved, so only a check that looks at the tag index can see it.
        loseTheTagIndex();
        dropPositionFromTheOldestEvent();

        assertThatThrownBy(this::newStoreRequiringRepairedEvents)
                .as("a DCB event without its tag index is missing from the conflict query whatever its position is")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");

        // The state the repair writes for a POSITION_LOST event
        rebuildTheTagIndex();

        assertThatThrownBy(this::newStoreRequiringRepairedEvents)
                .as("a DCB event without a position is still missing from DCB reads and the conflict query, so the store must keep refusing")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");
    }

    @Test
    void a_store_told_to_require_repaired_events_refuses_a_dcb_event_that_lost_its_tag_index_but_has_a_numeric_position() {
        newEventStore().write("stream:1", List.of(event("Defined")));
        // An operator who sets a POSITION_ALREADY_TAKEN event's position by hand produces this, until the second
        // repair run rebuilds its tag index.
        loseTheTagIndex();

        assertThatThrownBy(this::newStoreRequiringRepairedEvents)
                .as("a numeric position does not make a DCB event without its tag index visible to the conflict query")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");

        rebuildTheTagIndex();

        assertThatNoException()
                .as("the same event with its tag index rebuilt is repaired, and that collection must start")
                .isThrownBy(this::newStoreRequiringRepairedEvents);
    }

    @ParameterizedTest(name = "{0} on {1}")
    @MethodSource("org.occurrent.testsupport.mongodb.StoredPositionShapes#onADcbAndAPlainEvent")
    void a_store_told_to_require_repaired_events_starts_only_when_every_position_is_a_positive_integer_no_greater_than_the_counter(Shape shape, Kind kind) {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed")));
        assertThat(counter())
                .as("every case assumes this counter, so that a fraction below it is refused for its fraction alone")
                .isEqualTo(StoredPositionShapes.COUNTER);
        StoredPositionShapes.give(mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION), shape, kind, dcbFields());

        if (shape.startsOn(kind)) {
            assertThatNoException()
                    .as("a positive integer no greater than the counter is a position the store assigned, and a plain event without one predates position")
                    .isThrownBy(this::newStoreRequiringRepairedEvents);
        } else {
            assertThatThrownBy(this::newStoreRequiringRepairedEvents)
                    .as("anything else is not a position the store assigned, and reads skip it, read it as another value or fail on it")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("updateEvent damaged");
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("org.occurrent.testsupport.mongodb.StoredTagShapes#shapes")
    void a_store_told_to_require_repaired_events_starts_only_when_a_dcb_events_tag_index_holds_the_tags_it_lists(StoredTagShapes.Shape shape) {
        newEventStore().write("stream:1", List.of(event("Defined")));
        StoredTagShapes.give(mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION), shape);

        if (shape.starts()) {
            assertThatNoException()
                    .as("an index holding the tags dcbtags lists is what every append writes, and a plain event has neither")
                    .isThrownBy(this::newStoreRequiringRepairedEvents);
        } else {
            assertThatThrownBy(this::newStoreRequiringRepairedEvents)
                    .as("DCB reads and the conflict query find an event by its index alone, so any other index hides it from them or shows it under the wrong tags")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("updateEvent damaged");
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("org.occurrent.testsupport.mongodb.StoredCounterShapes#shapes")
    void a_store_told_to_require_repaired_events_starts_only_over_a_counter_a_writer_stores_and_no_position_above_it(StoredCounterShapes.Shape shape) {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed")));
        assertThat(counter()).isEqualTo(StoredPositionShapes.COUNTER);
        StoredCounterShapes.give(mongoClient.getDatabase(databaseName).getCollection(DcbMarkerModel.positionCollectionName(EVENT_COLLECTION)),
                DcbMarkerModel.POSITION_DOCUMENT_ID, DcbMarkerModel.COUNTER_POSITION, shape);

        if (shape.starts()) {
            assertThatNoException()
                    .as("every writer stores the counter as an int32 or int64, which $inc keeps exact, a missing one reads as zero, and DCB reads and reads in position order stop at it, so only such a counter covering every position is one the stores handle")
                    .isThrownBy(this::newStoreRequiringRepairedEvents);
        } else {
            assertThatThrownBy(this::newStoreRequiringRepairedEvents)
                    .as("every writer stores the counter as an int32 or int64, which $inc keeps exact, a missing one reads as zero, and DCB reads and reads in position order stop at it, so only such a counter covering every position is one the stores handle")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("updateEvent damaged")
                    .hasMessageContaining("position counter that is not an int32 or an int64 of 0 or more");
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("org.occurrent.testsupport.mongodb.StoredCounterShapes#shapesOverUnpositionedEvents")
    void a_store_told_to_require_repaired_events_over_events_without_a_position_starts_only_over_a_counter_a_writer_stores(StoredCounterShapes.Shape shape) {
        newStoreWithoutPositionRequiringRepairedEvents().write("stream:1", List.of(event("Defined"), event("Renamed")));
        StoredCounterShapes.give(mongoClient.getDatabase(databaseName).getCollection(DcbMarkerModel.positionCollectionName(EVENT_COLLECTION)),
                DcbMarkerModel.POSITION_DOCUMENT_ID, DcbMarkerModel.COUNTER_POSITION, shape);

        if (shape.starts()) {
            assertThatNoException()
                    .as("with no event positioned only the counter itself can be wrong, and a missing one reads as zero, so the store starts over no counter or an int32 or int64 at or above zero and refuses anything else")
                    .isThrownBy(this::newStoreWithoutPositionRequiringRepairedEvents);
        } else {
            assertThatThrownBy(this::newStoreWithoutPositionRequiringRepairedEvents)
                    .as("with no event positioned only the counter itself can be wrong, and a missing one reads as zero, so the store starts over no counter or an int32 or int64 at or above zero and refuses anything else")
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("updateEvent damaged")
                    .hasMessageContaining("position counter that is not an int32 or an int64 of 0 or more");
        }
    }

    @Test
    void a_store_refuses_to_start_over_a_negative_position_counter_even_when_it_is_not_told_to_require_repaired_events() {
        StoredCounterShapes.give(mongoClient.getDatabase(databaseName).getCollection(DcbMarkerModel.positionCollectionName(EVENT_COLLECTION)),
                DcbMarkerModel.POSITION_DOCUMENT_ID, DcbMarkerModel.COUNTER_POSITION, new StoredCounterShapes.Shape("the long -2", -2L, false));

        assertThatThrownBy(this::newEventStore)
                .as("the next append would store an event at a position a replay from position 0 never returns, whatever the collection holds and whether or not requireRepairedEvents is set")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position counter")
                .hasMessageContaining("is below 0");
    }

    @Test
    void a_dcb_store_refuses_to_start_over_events_whose_position_counter_document_is_missing() {
        appendDcbEvents(3);
        deleteThePositionCounter(DCB_COLLECTION);

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("DCB reads stop at the counter and the next append reserves a position an event already holds, so a store that starts over a counter missing from a collection holding positions hides events")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + DCB_COLLECTION + "'");
    }

    @Test
    void a_dcb_store_refuses_to_start_over_a_position_counter_below_the_highest_position() {
        appendDcbEvents(3);
        giveThePositionCounter(DCB_COLLECTION, new StoredCounterShapes.Shape("the long 1", 1L, false));

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("a counter of 1 hides the events at positions 2 and 3 from every DCB read")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + DCB_COLLECTION + "'");
    }

    @Test
    void a_dcb_store_restarts_over_a_position_counter_equal_to_the_highest_position() {
        appendDcbEvents(3);

        assertThatNoException()
                .as("a healthy store must start again over its own events")
                .isThrownBy(() -> newDcbEventStore(builder -> builder));
    }

    @Test
    void a_dcb_store_starts_over_a_position_counter_above_the_highest_position() {
        appendDcbEvents(3);
        giveThePositionCounter(DCB_COLLECTION, new StoredCounterShapes.Shape("the long 99", 99L, true));

        assertThatNoException()
                .as("a counter ahead of the events only leaves a gap in the positions, which hides nothing")
                .isThrownBy(() -> newDcbEventStore(builder -> builder));
    }

    @Test
    void a_dcb_store_starts_over_an_empty_collection_without_a_position_counter() {
        assertThatNoException()
                .as("every store starts like this, with no event and no counter")
                .isThrownBy(() -> newDcbEventStore(builder -> builder));
    }

    @Test
    void a_dcb_store_refuses_to_start_over_events_whose_position_counter_is_a_double() {
        appendDcbEvents(3);
        giveThePositionCounter(DCB_COLLECTION, new StoredCounterShapes.Shape("the double 3.0", 3.0d, false));

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("$inc rounds a double past 2^53, so only an int32 or an int64 counter is one the store can keep exact")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + DCB_COLLECTION + "'");
    }

    @Test
    void a_dcb_store_told_to_require_repaired_events_still_refuses_to_start_over_events_whose_position_counter_document_is_missing() {
        appendDcbEvents(3);
        deleteThePositionCounter(DCB_COLLECTION);

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder.requireRepairedEvents(true)))
                .as("requireRepairedEvents(true) refused this before the default did, and must keep doing so")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged")
                .hasMessageContaining("update-event-repair.md");
    }

    @Test
    void a_dcb_store_over_events_reports_a_negative_position_counter_as_negative_and_not_as_behind_the_events() {
        appendDcbEvents(3);
        giveThePositionCounter(DCB_COLLECTION, new StoredCounterShapes.Shape("the long -2", -2L, false));

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("the negative counter is the more specific refusal and has its own remedy")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position counter")
                .hasMessageContaining("is below 0");
    }

    @Test
    void a_positioned_stream_store_refuses_to_start_over_events_whose_position_counter_document_is_missing() {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed")));
        deleteThePositionCounter(EVENT_COLLECTION);

        assertThatThrownBy(this::newEventStore)
                .as("a store that writes positions must not start over a counter missing from a collection holding positions, since reads in position order stop at the counter and the next append reserves a position an event already holds")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + EVENT_COLLECTION + "'");
    }

    @Test
    void a_positioned_stream_store_refuses_a_string_position_without_a_counter() {
        newEventStore().write("stream:1", List.of(event("Defined")));
        makeTheNewestEventsPositionAString();
        deleteThePositionCounter(EVENT_COLLECTION);

        assertThatThrownBy(this::newEventStore)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("below the highest position")
                .hasMessageContaining(EVENT_COLLECTION);
    }

    @Test
    void a_positioned_stream_store_refuses_to_start_over_a_position_counter_below_the_highest_position() {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed"), event("Archived")));
        giveThePositionCounter(EVENT_COLLECTION, new StoredCounterShapes.Shape("the long 1", 1L, false));

        assertThatThrownBy(this::newEventStore)
                .as("a counter of 1 hides the events at positions 2 and 3 from every read in position order")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + EVENT_COLLECTION + "'");
    }

    @Test
    void a_positioned_stream_store_restarts_over_a_position_counter_equal_to_the_highest_position() {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed"), event("Archived")));

        assertThatNoException()
                .as("a healthy store must start again over its own events")
                .isThrownBy(this::newEventStore);
    }

    @Test
    void a_positioned_stream_store_starts_over_an_empty_collection_without_a_position_counter() {
        assertThatNoException()
                .as("every store starts like this, with no event and no counter")
                .isThrownBy(this::newEventStore);
    }

    @Test
    void a_stream_store_without_position_starts_over_events_whose_position_counter_document_is_missing() {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed")));
        deleteThePositionCounter(EVENT_COLLECTION);

        assertThatNoException()
                .as("a store that writes no position never reserves one, so the missing counter hides nothing it will write over")
                .isThrownBy(this::newStoreWithoutPosition);
    }

    @ParameterizedTest(name = "requireRepairedEvents = {0}")
    @ValueSource(booleans = {false, true})
    void a_positioned_store_reopens_and_replays_its_last_position_at_an_exhausted_counter(boolean requireRepairedEvents) {
        giveThePositionCounter(DCB_COLLECTION, new StoredCounterShapes.Shape("two below the largest long", Long.MAX_VALUE - 2, true));
        UnaryOperator<EventStoreConfig.Builder> configure = builder -> builder.eventStoreCapabilities(STREAM, DCB)
                .withStreamPosition().requireRepairedEvents(requireRepairedEvents);
        MongoEventStore store = newDcbEventStore(configure);
        CloudEvent previous = event("Previous");
        CloudEvent last = event("Last");
        store.write("stream:1", List.of(previous, last));
        Document storedCounter = counterDocument(DCB_COLLECTION);
        assertThat(storedCounter.get(DcbMarkerModel.COUNTER_POSITION)).isEqualTo(Long.MAX_VALUE);

        MongoEventStore reopened = assertDoesNotThrow(() -> newDcbEventStore(configure),
                "A store must reopen at the last valid position so its events can be replayed");
        try (Stream<CloudEvent> replay = reopened.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            assertThat(replay.toList()).extracting(CloudEvent::getId, OccurrentCloudEventExtension::getPosition)
                    .containsExactly(tuple(previous.getId(), Long.MAX_VALUE - 1), tuple(last.getId(), Long.MAX_VALUE));
        }

        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(DCB_COLLECTION);
        List<Document> storedEvents = events.find().into(new ArrayList<>());
        assertThatThrownBy(() -> reopened.write("stream:1", List.of(event("Beyond"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("too few positions left in the int64 range for a batch of size 1");
        assertThat(events.find().into(new ArrayList<>())).containsExactlyInAnyOrderElementsOf(storedEvents);
        assertThat(counterDocument(DCB_COLLECTION)).isEqualTo(storedCounter);
    }

    @ParameterizedTest(name = "DCB append = {0}")
    @ValueSource(booleans = {false, true})
    void an_append_reserves_the_last_position_but_refuses_a_batch_that_needs_two(boolean dcb) {
        giveThePositionCounter(DCB_COLLECTION, new StoredCounterShapes.Shape("one below the largest long", Long.MAX_VALUE - 1, true));
        MongoEventStore store = newDcbEventStore(builder -> builder.eventStoreCapabilities(STREAM, DCB).withStreamPosition());
        Consumer<List<CloudEvent>> append = dcb
                ? events -> store.append(events.stream().map(cloudEvent -> DcbCloudEvents.withTags(cloudEvent, List.of(TAG))).toList())
                : events -> store.write("stream:1", events);

        assertThatThrownBy(() -> append.accept(List.of(event("First"), event("Second"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("too few positions left in the int64 range for a batch of size 2");
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(DCB_COLLECTION);
        assertThat(events.countDocuments()).isZero();
        assertThat(counter(DCB_COLLECTION)).isEqualTo(Long.MAX_VALUE - 1);

        append.accept(List.of(event("Last")));

        assertThat(events.countDocuments()).isEqualTo(1);
        assertThat(requireNonNull(events.find().first()).getLong(OccurrentCloudEventExtension.POSITION)).isEqualTo(Long.MAX_VALUE);
        assertThat(counter(DCB_COLLECTION)).isEqualTo(Long.MAX_VALUE);
        assertThatThrownBy(() -> append.accept(List.of(event("Beyond"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("too few positions left in the int64 range for a batch of size 1");
        assertThat(events.countDocuments()).isEqualTo(1);
        assertThat(requireNonNull(events.find().first()).getLong(OccurrentCloudEventExtension.POSITION)).isEqualTo(Long.MAX_VALUE);
        assertThat(counter(DCB_COLLECTION)).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    void a_dcb_store_refuses_to_start_when_an_event_holds_an_array_position_and_the_position_counter_document_is_missing() {
        appendDcbEvents(2);
        insertAnEventHoldingTheRawPosition(DCB_COLLECTION, List.of(100L));
        deleteThePositionCounter(DCB_COLLECTION);

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("the array [100] sorts above the valid positions 1 and 2 and cannot be compared with the counter, so it must not stand in for the highest position and let a missing counter through")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position counter")
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + DCB_COLLECTION + "'");
    }

    @Test
    void a_dcb_store_refuses_to_start_when_an_event_holds_an_array_position_and_the_position_counter_is_below_the_highest_scalar_position() {
        appendDcbEvents(2);
        insertAnEventHoldingTheRawPosition(DCB_COLLECTION, List.of(100L));
        giveThePositionCounter(DCB_COLLECTION, new StoredCounterShapes.Shape("the long 1", 1L, false));

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("a counter of 1 hides the event at position 2 from every DCB read, and the array at 100 must not hide that")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position counter")
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + DCB_COLLECTION + "'");
    }

    @Test
    void a_dcb_store_starts_when_an_event_holds_an_array_position_and_the_position_counter_equals_the_highest_scalar_position() {
        appendDcbEvents(2);
        insertAnEventHoldingTheRawPosition(DCB_COLLECTION, List.of(100L));

        assertThatNoException()
                .as("the default check never refuses a right counter, and what the array holds is for requireRepairedEvents to refuse")
                .isThrownBy(() -> newDcbEventStore(builder -> builder));
    }

    @Test
    void a_positioned_stream_store_refuses_to_start_when_an_event_holds_an_array_position_and_the_position_counter_document_is_missing() {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed")));
        insertAnEventHoldingTheRawPosition(EVENT_COLLECTION, List.of(100L));
        deleteThePositionCounter(EVENT_COLLECTION);

        assertThatThrownBy(this::newEventStore)
                .as("the array [100] must not stand in for the highest position and let a missing counter through")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position counter")
                .hasMessageContaining("update-event-repair.md")
                .hasMessageContaining("'" + EVENT_COLLECTION + "'");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("positiveInfinities")
    void a_dcb_store_refuses_to_start_when_an_event_holds_a_position_of_positive_infinity_and_the_position_counter_document_is_missing(Object infinity) {
        appendDcbEvents(2);
        insertAnEventHoldingTheRawPosition(DCB_COLLECTION, infinity);
        deleteThePositionCounter(DCB_COLLECTION);

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("positive infinity sorts above every position and is above any counter")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position counter")
                .hasMessageContaining("'" + DCB_COLLECTION + "'");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("positiveInfinities")
    void a_dcb_store_refuses_to_start_when_an_event_holds_a_position_of_positive_infinity_even_when_the_position_counter_is_right_for_the_other_events(Object infinity) {
        appendDcbEvents(2);
        insertAnEventHoldingTheRawPosition(DCB_COLLECTION, infinity);

        assertThatThrownBy(() -> newDcbEventStore(builder -> builder))
                .as("a counter of 2 is right for the positions 1 and 2, and no counter is above positive infinity")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position counter")
                .hasMessageContaining("'" + DCB_COLLECTION + "'");
    }

    private static Stream<Object> positiveInfinities() {
        return Stream.of(Double.POSITIVE_INFINITY, Decimal128.POSITIVE_INFINITY);
    }

    @Test
    void a_store_told_to_require_repaired_events_refuses_even_when_it_writes_no_position() {
        newEventStore().write("stream:1", List.of(event("Defined")));
        makePositionAString();

        assertThatThrownBy(this::newStoreWithoutPositionRequiringRepairedEvents)
                .as("withoutStreamPosition() says the store wants no global position, not that the damage stopped mattering, so the refusal has to hold there too")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");
    }

    @Test
    void a_store_whose_position_is_turned_off_over_unpositioned_history_still_refuses_when_it_was_told_to() {
        newEventStore().write("stream:1", List.of(event("Defined"), event("Renamed")));
        makeTheNewestEventsPositionAString();
        // The resolver reads the oldest event only, and turns position off when that one has no position. That is
        // the store ADR 136 says reaches neither ordered check, so it is the one an operator hears nothing from.
        dropPositionFromTheOldestEvent();

        assertThatThrownBy(this::newStoreWithPositionOnByDefaultRequiringRepairedEvents)
                .as("this store turns position off at startup and so runs neither ordered check, which makes it the one an operator hears nothing from unless the refusal reaches it")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("updateEvent damaged");
    }

    // Raw, so that the position is stored as given, which no store would write
    private void insertAnEventHoldingTheRawPosition(String eventCollection, Object position) {
        String id = UUID.randomUUID().toString();
        mongoClient.getDatabase(databaseName).getCollection(eventCollection).insertOne(new Document()
                .append("specversion", "1.0")
                .append("id", id)
                .append("source", SOURCE.toString())
                .append("type", "Raw")
                .append(OccurrentCloudEventExtension.STREAM_ID, id)
                .append(OccurrentCloudEventExtension.STREAM_VERSION, 1L)
                .append(OccurrentCloudEventExtension.POSITION, position));
    }

    private void appendDcbEvents(int count) {
        MongoEventStore store = newDcbEventStore(builder -> builder);
        for (int i = 0; i < count; i++) {
            store.append(List.of(DcbCloudEvents.withTags(event("E" + i), List.of(TAG))));
        }
        assertThat(counter(DCB_COLLECTION)).isEqualTo(count);
    }

    private void deleteThePositionCounter(String eventCollection) {
        mongoClient.getDatabase(databaseName).getCollection(DcbMarkerModel.positionCollectionName(eventCollection))
                .deleteOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID));
    }

    private void giveThePositionCounter(String eventCollection, StoredCounterShapes.Shape shape) {
        StoredCounterShapes.give(mongoClient.getDatabase(databaseName).getCollection(DcbMarkerModel.positionCollectionName(eventCollection)),
                DcbMarkerModel.POSITION_DOCUMENT_ID, DcbMarkerModel.COUNTER_POSITION, shape);
    }

    private MongoEventStore newDcbEventStore(UnaryOperator<EventStoreConfig.Builder> customize) {
        EventStoreConfig config = customize.apply(new EventStoreConfig.Builder()
                        .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                        .eventStoreCapabilities(DCB))
                .build();
        return new MongoEventStore(mongoClient, databaseName, DCB_COLLECTION, config);
    }

    private MongoEventStore newStoreWithoutPosition() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withoutStreamPosition()
                .build();
        return new MongoEventStore(mongoClient, databaseName, EVENT_COLLECTION, config);
    }

    private MongoEventStore newStoreWithoutPositionRequiringRepairedEvents() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withoutStreamPosition()
                .requireRepairedEvents(true)
                .build();
        return new MongoEventStore(mongoClient, databaseName, EVENT_COLLECTION, config);
    }

    // No withStreamPosition() call, so position is on only by default and the resolver is free to turn it off.
    private MongoEventStore newStoreWithPositionOnByDefaultRequiringRepairedEvents() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .requireRepairedEvents(true)
                .build();
        return new MongoEventStore(mongoClient, databaseName, EVENT_COLLECTION, config);
    }

    private void makeTheNewestEventsPositionAString() {
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION);
        Document newest = requireNonNull(events.find().sort(new Document("_id", -1)).first());
        long position = requireNonNull(newest.getLong(OccurrentCloudEventExtension.POSITION));
        events.updateOne(new Document("_id", newest.get("_id")),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(position))));
    }

    private void dropPositionFromTheOldestEvent() {
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION);
        Document oldest = requireNonNull(events.find().sort(new Document("_id", 1)).first());
        events.updateOne(new Document("_id", oldest.get("_id")),
                new Document("$unset", new Document(OccurrentCloudEventExtension.POSITION, "")));
    }

    private MongoEventStore newStoreRequiringRepairedEvents() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .requireRepairedEvents(true)
                .build();
        return new MongoEventStore(mongoClient, databaseName, EVENT_COLLECTION, config);
    }

    private void makePositionANumberAgain() {
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION);
        Document damaged = requireNonNull(events.find(
                new Document(OccurrentCloudEventExtension.POSITION, new Document("$type", "string"))).first());
        long position = Long.parseLong(requireNonNull(damaged.getString(OccurrentCloudEventExtension.POSITION)));
        events.updateOne(new Document("_id", damaged.get("_id")),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, position)));
    }

    private MongoEventStore newStoreRequiringBackfilledPosition() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .requireBackfilledPosition(true)
                .build();
        return new MongoEventStore(mongoClient, databaseName, EVENT_COLLECTION, config);
    }

    private void dropPositionFromTheSecondEvent() {
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION);
        Document withNumericPosition = requireNonNull(events.find(
                new Document(OccurrentCloudEventExtension.POSITION, new Document("$type", "long"))).first());
        events.updateOne(new Document("_id", withNumericPosition.get("_id")),
                new Document("$unset", new Document(OccurrentCloudEventExtension.POSITION, "")));
    }

    // A DCB event that updateEvent rewrote kept its dcbtags extension and lost the dcbTags index derived from it.
    private void loseTheTagIndex() {
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION);
        events.updateOne(new Document(), new Document("$set", new Document(DcbCloudEvents.TAGS, DcbCloudEvents.encodeTags(List.of(TAG)))));
    }

    private void rebuildTheTagIndex() {
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION);
        events.updateOne(new Document(), new Document("$set", new Document(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, List.of(TAG.canonical()))));
    }

    private static Document dcbFields() {
        return new Document(DcbCloudEvents.TAGS, DcbCloudEvents.encodeTags(List.of(TAG)))
                .append(DcbDocumentMapper.DCB_TAGS_INDEX_FIELD, List.of(TAG.canonical()));
    }

    private long counter() {
        return counter(EVENT_COLLECTION);
    }

    private long counter(String eventCollection) {
        return ((Number) requireNonNull(counterDocument(eventCollection).get(DcbMarkerModel.COUNTER_POSITION))).longValue();
    }

    private Document counterDocument(String eventCollection) {
        return requireNonNull(mongoClient.getDatabase(databaseName)
                .getCollection(DcbMarkerModel.positionCollectionName(eventCollection))
                .find(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID)).first());
    }

    private void makePositionAString() {
        MongoCollection<Document> events = mongoClient.getDatabase(databaseName).getCollection(EVENT_COLLECTION);
        Document stored = requireNonNull(events.find().first());
        long position = requireNonNull(stored.getLong(OccurrentCloudEventExtension.POSITION));
        events.updateOne(new Document("_id", stored.get("_id")),
                new Document("$set", new Document(OccurrentCloudEventExtension.POSITION, String.valueOf(position))));
    }

    private List<String> warnings() {
        return logAppender.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .toList();
    }

    private MongoEventStore newEventStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .build();
        return new MongoEventStore(mongoClient, databaseName, EVENT_COLLECTION, config);
    }

    private static CloudEvent event(String type) {
        return CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(SOURCE)
                .withType(type)
                .withData("{}".getBytes(UTF_8))
                .build();
    }
}
