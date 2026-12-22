/*
 * Copyright 2026 Johan Haleby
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
import com.mongodb.MongoNamespace;
import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.client.FindIterable;
import com.mongodb.client.ListCollectionNamesIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.eventstore.mongodb.dcb.internal.UpdateEventDamage;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

class MongoEventStorePositionCounterTest {

    private static final String OVERSIZED_POSITION = "9".repeat(1_000_000);

    @Test
    void startup_rejects_a_counter_raise_that_is_only_visible_with_local_reads() {
        assertStartupRejectsCounter(1L, 2L, 2L, 2L, ReadConcern.MAJORITY);
    }

    @Test
    void startup_rejects_a_counter_reset_that_is_only_visible_with_local_reads() {
        assertStartupRejectsCounter(100L, 1L, 100L, 100L, ReadConcern.LOCAL);
    }

    @Test
    void startup_checks_the_counter_against_an_event_that_is_only_visible_with_local_reads() {
        assertStartupRejectsCounter(1L, 1L, 1L, 100L, ReadConcern.LOCAL);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void startup_rejects_a_string_position_above_the_counter_at_either_read_concern(boolean onlyVisibleLocally) {
        String counterName = DcbMarkerModel.positionCollectionName("events");
        long counter = 9_007_199_254_740_992L;
        assertThatThrownBy(() -> store((collection, concern) -> {
            if (collection.equals(counterName)) {
                return new Document(DcbMarkerModel.COUNTER_POSITION, counter);
            }
            return onlyVisibleLocally && ReadConcern.MAJORITY.equals(concern)
                    ? null
                    : new Document(OccurrentCloudEventExtension.POSITION, "9007199254740993");
        }, (filter, options) -> {
            throw new AssertionError("Startup must not reserve a position");
        }, creation -> {
            throw new AssertionError("Startup must not create the counter");
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("below the highest position");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stringPositionsBeforeOverflow")
    void startup_stops_reading_string_positions_after_a_valid_integer_overflows(String scenario, List<String> positions,
                                                                                int expectedReads) {
        AtomicInteger positionsRead = new AtomicInteger();

        assertThatThrownBy(() -> storeWithStringPositions(positions, Long.MAX_VALUE, positionsRead))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("below the highest position");

        assertThat(positionsRead.get()).isEqualTo(expectedReads);
    }

    private static Stream<Arguments> stringPositionsBeforeOverflow() {
        return Stream.of(
                Arguments.of("oversized decimal", List.of(OVERSIZED_POSITION, "1"), 1),
                Arguments.of("leading zeros", List.of("0".repeat(1_000_000) + Long.MAX_VALUE, OVERSIZED_POSITION, "1"), 2),
                Arguments.of("trailing non-digit", List.of(OVERSIZED_POSITION + "x", OVERSIZED_POSITION, "1"), 2)
        );
    }

    @Test
    void startup_accepts_a_counter_covering_padded_and_signed_integer_strings_and_skips_malformed_strings() {
        List<String> positions = List.of("0".repeat(1_000_000) + Long.MAX_VALUE, OVERSIZED_POSITION + "x",
                "-" + OVERSIZED_POSITION, "+\u0660\u0661", "", "+", " 1", "1+2");
        AtomicInteger positionsRead = new AtomicInteger();

        assertThatNoException().isThrownBy(() -> storeWithStringPositions(positions, Long.MAX_VALUE, positionsRead));

        assertThat(positionsRead.get()).isEqualTo(2 * positions.size());
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 0L})
    void startup_rejects_a_local_counter_below_the_majority_counter_after_deletion(long remainingPosition) {
        String counterName = DcbMarkerModel.positionCollectionName("events");

        assertThatThrownBy(() -> store((collection, concern) -> {
            if (collection.equals(counterName)) {
                if (ReadConcern.MAJORITY.equals(concern)) {
                    return new Document(DcbMarkerModel.COUNTER_POSITION, 100L);
                }
                return remainingPosition == 0 ? null : new Document(DcbMarkerModel.COUNTER_POSITION, remainingPosition);
            }
            return remainingPosition == 0 ? null : new Document(OccurrentCloudEventExtension.POSITION, remainingPosition);
        }, (filter, options) -> {
            throw new AssertionError("Startup must not reserve a position");
        }, creation -> {
            throw new AssertionError("Startup must not create the counter");
        })).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("below the counter read at majority (100)");
    }

    @Test
    void startup_accepts_an_exhausted_counter_without_reserving_positions() {
        assertThatNoException().isThrownBy(() -> store(Long.MAX_VALUE, (filter, options) -> {
            throw new AssertionError("Startup must not reserve a position");
        }, creation -> {
            throw new AssertionError("Startup must not create the counter");
        }));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void only_counter_creation_uses_upsert_and_both_increments_check_the_batch_limit(boolean creationReportsDuplicateKey) {
        List<BsonDocument> filters = new ArrayList<>();
        List<Boolean> upserts = new ArrayList<>();
        List<CounterCreation> creations = new ArrayList<>();
        MongoEventStore store = store(Long.MAX_VALUE - 1, (filter, options) -> {
            filters.add(filter);
            upserts.add(options.isUpsert());
            if (options.isUpsert()) {
                throw new MongoException(11000, "An upsert with a range filter misses the existing counter");
            }
            return null;
        }, creation -> {
            creations.add(creation);
            if (creationReportsDuplicateKey) {
                throw new MongoException(11000, "Duplicate counter");
            }
            return UpdateResult.acknowledged(1, 0L, null);
        });

        Throwable failure = catchThrowable(() -> store.write("stream", List.of(event("1"), event("2"))));

        BsonDocument limit = new BsonDocument(DcbMarkerModel.COUNTER_POSITION,
                new BsonDocument("$lte", new BsonInt64(Long.MAX_VALUE - 2)));
        assertThat(filters).hasSize(2).allSatisfy(filter ->
                assertThat(filter.getArray("$and", new BsonArray())).contains(limit));
        assertThat(upserts).containsExactly(false, false);
        assertThat(creations).containsExactly(new CounterCreation(
                new BsonDocument("_id", new BsonString(DcbMarkerModel.POSITION_DOCUMENT_ID)),
                new BsonDocument("$setOnInsert", new BsonDocument(DcbMarkerModel.COUNTER_POSITION, new BsonInt64(2))),
                true));
        assertThat(failure).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("too few positions left in the int64 range for a batch of size 2");
    }

    private static MongoEventStore store(long position, BiFunction<BsonDocument, FindOneAndUpdateOptions, Document> reserve,
                                         Function<CounterCreation, UpdateResult> createCounter) {
        String counterName = DcbMarkerModel.positionCollectionName("events");
        return store((name, concern) -> name.equals(counterName) ? new Document(DcbMarkerModel.COUNTER_POSITION, position) : null,
                reserve, createCounter);
    }

    private static void assertStartupRejectsCounter(long majorityCounter, long localCounter,
                                                    long majorityHighestPosition, long localHighestPosition,
                                                    ReadConcern rejectingConcern) {
        String counterName = DcbMarkerModel.positionCollectionName("events");
        List<String> readsAtRejectingConcern = new ArrayList<>();

        assertThatThrownBy(() -> store((collection, concern) -> {
            if (rejectingConcern.equals(concern)) {
                readsAtRejectingConcern.add(collection);
            }
            boolean majority = ReadConcern.MAJORITY.equals(concern);
            if (collection.equals(counterName)) {
                return new Document(DcbMarkerModel.COUNTER_POSITION, majority ? majorityCounter : localCounter);
            }
            return new Document(OccurrentCloudEventExtension.POSITION, majority ? majorityHighestPosition : localHighestPosition);
        }, (filter, options) -> {
            throw new AssertionError("Startup must not reserve a position");
        }, creation -> {
            throw new AssertionError("Startup must not create the counter");
        })).isInstanceOf(IllegalStateException.class).hasMessageContaining("below the highest position");

        assertThat(readsAtRejectingConcern).endsWith("events", counterName);
    }

    private static MongoEventStore store(BiFunction<String, ReadConcern, Document> read,
                                         BiFunction<BsonDocument, FindOneAndUpdateOptions, Document> reserve,
                                         Function<CounterCreation, UpdateResult> createCounter) {
        return store(read, concern -> {
            Document document = read.apply("events", concern);
            return (document != null && document.get(OccurrentCloudEventExtension.POSITION) instanceof String
                    ? List.of(document) : List.<Document>of()).iterator();
        }, reserve, createCounter);
    }

    private static MongoEventStore storeWithStringPositions(List<String> positions, long counter, AtomicInteger positionsRead) {
        String counterName = DcbMarkerModel.positionCollectionName("events");
        return store((name, concern) -> name.equals(counterName) ? new Document(DcbMarkerModel.COUNTER_POSITION, counter) : null,
                concern -> positions.stream().map(position -> {
                    positionsRead.incrementAndGet();
                    return new Document(OccurrentCloudEventExtension.POSITION, position);
                }).iterator(), (filter, options) -> {
                    throw new AssertionError("Startup must not reserve a position");
                }, creation -> {
                    throw new AssertionError("Startup must not create the counter");
                });
    }

    private static MongoEventStore store(BiFunction<String, ReadConcern, Document> read,
                                         Function<ReadConcern, Iterator<Document>> readStringPositions,
                                         BiFunction<BsonDocument, FindOneAndUpdateOptions, Document> reserve,
                                         Function<CounterCreation, UpdateResult> createCounter) {
        String eventsName = "events";
        String counterName = DcbMarkerModel.positionCollectionName(eventsName);
        MongoCollection<Document> events = collection(eventsName, ReadConcern.LOCAL, read, readStringPositions, reserve, createCounter);
        MongoCollection<Document> counter = collection(counterName, ReadConcern.LOCAL, read, readStringPositions, reserve, createCounter);
        MongoClient client = proxy(MongoClient.class, (self, method, args) -> {
            throw new AssertionError("Unexpected client call " + method.getName());
        });
        MongoDatabase database = proxy(MongoDatabase.class, (self, method, args) -> switch (method.getName()) {
            case "getCollection" -> counter;
            case "createCollection" -> null;
            case "listCollectionNames" -> proxy(ListCollectionNamesIterable.class, (names, ignored, parameters) ->
                    proxy(MongoCursor.class, (cursor, next, arguments) -> false));
            default -> throw new AssertionError("Unexpected database call " + method.getName());
        });
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .withStreamPosition()
                .build();
        return new MongoEventStore(client, database, events, config);
    }

    @SuppressWarnings("unchecked")
    private static MongoCollection<Document> collection(String name, ReadConcern readConcern,
                                                         BiFunction<String, ReadConcern, Document> read,
                                                         Function<ReadConcern, Iterator<Document>> readStringPositions,
                                                         BiFunction<BsonDocument, FindOneAndUpdateOptions, Document> reserve,
                                                         Function<CounterCreation, UpdateResult> createCounter) {
        return proxy(MongoCollection.class, (self, method, args) -> switch (method.getName()) {
            case "getNamespace" -> new MongoNamespace("test", name);
            case "createIndex" -> "index";
            case "find" -> {
                BsonDocument filter = args == null ? new BsonDocument() : ((Bson) args[0]).toBsonDocument();
                boolean stringPositions = UpdateEventDamage.positionStoredAsString().toBsonDocument().equals(filter);
                yield proxy(FindIterable.class, (find, call, arguments) -> switch (call.getName()) {
                    case "first" -> {
                        Document document = read.apply(name, readConcern);
                        yield document != null && filter.containsKey("$and")
                                && document.get(OccurrentCloudEventExtension.POSITION) instanceof String ? null : document;
                    }
                    case "iterator" -> {
                        var matches = stringPositions ? readStringPositions.apply(readConcern) : List.<Document>of().iterator();
                        yield proxy(MongoCursor.class, (cursor, next, ignored) -> switch (next.getName()) {
                            case "hasNext" -> matches.hasNext();
                            case "next" -> matches.next();
                            case "close" -> null;
                            default -> throw new AssertionError("Unexpected cursor call " + next.getName());
                        });
                    }
                    case "sort", "limit", "projection" -> find;
                    default -> throw new AssertionError("Unexpected find call " + call.getName());
                });
            }
            case "estimatedDocumentCount" -> 0L;
            case "getWriteConcern" -> WriteConcern.MAJORITY;
            case "getTimeout" -> null;
            case "withReadConcern" -> collection(name, (ReadConcern) args[0], read, readStringPositions, reserve, createCounter);
            case "withReadPreference", "withWriteConcern" -> self;
            case "findOneAndUpdate" -> reserve.apply(((Bson) args[0]).toBsonDocument(), (FindOneAndUpdateOptions) args[2]);
            case "updateOne" -> createCounter.apply(new CounterCreation(((Bson) args[0]).toBsonDocument(),
                    ((Bson) args[1]).toBsonDocument(), ((UpdateOptions) args[2]).isUpsert()));
            default -> throw new AssertionError("Unexpected collection call " + method.getName());
        });
    }

    private record CounterCreation(BsonDocument filter, BsonDocument update, boolean upsert) {}

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withType("Event").withSource(URI.create("urn:test")).build();
    }
}
