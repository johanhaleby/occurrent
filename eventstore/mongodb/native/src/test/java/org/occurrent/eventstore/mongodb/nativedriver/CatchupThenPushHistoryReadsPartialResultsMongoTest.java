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
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.bson.BsonBoolean;
import org.occurrent.condition.Condition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.RecordingCommandListener;
import org.occurrent.testsupport.mongodb.RecordingCommandListener.Command;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.Spliterator;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.tck.ConformanceEvents.event;
import static org.occurrent.tck.ConformanceEvents.idsOf;

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushHistoryReadsPartialResultsMongoTest {

    private static final String COLLECTION = "events";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final RecordingCommandListener commands = new RecordingCommandListener();
    private MongoClient mongoClient;
    private MongoEventStore eventStore;
    private String databaseName;

    @BeforeEach
    void open_a_store_that_allows_partial_results() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".partial");
        mongoClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .queryOptions(query -> query.partial(true))
                .build();
        databaseName = connectionString.getDatabase();
        eventStore = new MongoEventStore(mongoClient, databaseName, COLLECTION, config);
    }

    @AfterEach
    void close_mongo_client() {
        mongoClient.close();
    }

    @Test
    void the_catchup_replay_does_not_allow_partial_results_when_the_store_is_configured_to_allow_them() {
        eventStore.write("stream", List.of(event("first", "Happened"), event("second", "Happened")));
        commands.clear();
        List<String> delivered = new CopyOnWriteArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(eventStore, liveFeed, null);

        model.subscribe("history", null, StartAt.subscriptionModelDefault(), cloudEvent -> delivered.add(cloudEvent.getId())).waitUntilStarted();

        await().untilAsserted(() -> assertThat(delivered).containsExactly("first", "second"));
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
        model.shutdown();
    }

    @Test
    void a_direct_position_ordered_read_allows_partial_results_when_the_store_is_configured_to_allow_them() {
        eventStore.write("stream", List.of(event("first", "Happened")));
        commands.clear();

        List<String> read;
        try (var events = eventStore.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = idsOf(events);
        }

        assertThat(read).containsExactly("first");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isTrue());
    }

    @Test
    void a_complete_read_returns_what_an_overriding_store_narrows_the_read_to_and_still_does_not_allow_partial_results() {
        eventStore.write("stream", List.of(event("first", "Happened"), event("second", "Happened")));
        MongoEventStore narrowingStore = narrowingStore();
        commands.clear();

        List<String> read;
        try (var events = narrowingStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = idsOf(events);
        }

        assertThat(read).containsExactly("second");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
    }

    @Test
    void a_complete_read_turns_partial_results_off_for_a_read_an_override_defers_until_the_stream_is_traversed() {
        eventStore.write("stream", List.of(event("first", "Happened"), event("second", "Happened")));
        MongoEventStore deferringStore = deferringStore();
        commands.clear();

        List<String> read;
        try (var events = deferringStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = idsOf(events);
        }

        assertThat(read).containsExactly("first", "second");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
    }

    @Test
    void a_complete_read_turns_partial_results_off_for_a_read_an_override_builds_from_a_spliterator_supplier() {
        eventStore.write("stream", List.of(event("first", "Happened"), event("second", "Happened")));
        MongoEventStore supplierStore = supplierStore();
        commands.clear();

        List<String> read;
        try (var events = supplierStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = idsOf(events);
        }

        assertThat(read).containsExactly("first", "second");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
    }

    @Test
    void the_catchup_replay_delivers_what_an_overriding_store_narrows_the_read_to() {
        eventStore.write("stream", List.of(event("first", "Happened"), event("second", "Happened")));
        MongoEventStore narrowingStore = narrowingStore();
        commands.clear();
        List<String> delivered = new CopyOnWriteArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(narrowingStore, liveFeed, null);

        model.subscribe("history", null, StartAt.subscriptionModelDefault(), cloudEvent -> delivered.add(cloudEvent.getId())).waitUntilStarted();

        await().untilAsserted(() -> assertThat(delivered).containsExactly("second"));
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
        model.shutdown();
    }

    private MongoEventStore narrowingStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .queryOptions(query -> query.partial(true))
                .build();
        return new MongoEventStore(mongoClient, databaseName, COLLECTION, config) {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return super.readInPositionOrder(filter.and(Filter.id(Condition.ne("first"))), range);
            }
        };
    }

    private MongoEventStore deferringStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .queryOptions(query -> query.partial(true))
                .build();
        return new MongoEventStore(mongoClient, databaseName, COLLECTION, config) {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Stream.of(1).flatMap(ignored -> super.readInPositionOrder(filter, range));
            }
        };
    }

    private MongoEventStore supplierStore() {
        EventStoreConfig config = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .queryOptions(query -> query.partial(true))
                .build();
        return new MongoEventStore(mongoClient, databaseName, COLLECTION, config) {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return StreamSupport.stream(() -> super.readInPositionOrder(filter, range).spliterator(), Spliterator.ORDERED, false);
            }
        };
    }

    private static boolean allowsPartialResults(Command find) {
        return find.document().getBoolean("allowPartialResults", BsonBoolean.FALSE).getValue();
    }
}
