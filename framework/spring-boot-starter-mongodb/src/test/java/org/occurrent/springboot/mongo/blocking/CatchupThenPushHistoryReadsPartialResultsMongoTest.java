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
package org.occurrent.springboot.mongo.blocking;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.bson.BsonBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.condition.Condition;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.occurrent.testsupport.mongodb.RecordingCommandListener;
import org.occurrent.testsupport.mongodb.RecordingCommandListener.Command;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.query.Meta;
import org.springframework.data.mongodb.core.query.Query;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Spliterator;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
@Timeout(120)
class CatchupThenPushHistoryReadsPartialResultsMongoTest {

    private static final String COLLECTION = "events";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private final RecordingCommandListener commands = new RecordingCommandListener();
    private MongoClient mongoClient;
    private SpringMongoEventStore eventStore;

    @BeforeEach
    void open_a_store_that_allows_partial_results() {
        eventStore = openStore(Query::partialResults);
    }

    private SpringMongoEventStore openStore(Function<Query, Query> queryOptions) {
        return openStore(queryOptions, SpringMongoEventStore::new);
    }

    private SpringMongoEventStore openStore(Function<Query, Query> queryOptions, BiFunction<MongoTemplate, EventStoreConfig, SpringMongoEventStore> storeFactory) {
        String databaseName = "catchup-partial-" + UUID.randomUUID();
        mongoClient = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(mongoDBContainer.getReplicaSetUrl()))
                .addCommandListener(commands)
                .build());
        SimpleMongoClientDatabaseFactory databaseFactory = new SimpleMongoClientDatabaseFactory(mongoClient, databaseName);
        return storeFactory.apply(new MongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName(COLLECTION)
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .queryOptions(queryOptions)
                .build());
    }

    private void open_a_store_whose_read_override_withholds_the_first_event() {
        mongoClient.close();
        eventStore = openStore(Query::partialResults, (template, config) -> new SpringMongoEventStore(template, config) {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return super.readInPositionOrder(filter.and(Filter.id(Condition.ne("first"))), range);
            }
        });
    }

    @Test
    void a_complete_read_returns_what_an_overriding_store_narrows_the_read_to_and_still_does_not_allow_partial_results() {
        open_a_store_whose_read_override_withholds_the_first_event();
        write("first", "second");
        commands.clear();

        List<String> read;
        try (var events = eventStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = events.map(CloudEvent::getId).toList();
        }

        assertThat(read).containsExactly("second");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
    }

    @Test
    void a_complete_read_turns_partial_results_off_for_a_read_an_override_defers_until_the_stream_is_traversed() {
        mongoClient.close();
        eventStore = openStore(Query::partialResults, (template, config) -> new SpringMongoEventStore(template, config) {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Stream.of(1).flatMap(ignored -> super.readInPositionOrder(filter, range));
            }
        });
        write("first", "second");
        commands.clear();

        List<String> read;
        try (var events = eventStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = events.map(CloudEvent::getId).toList();
        }

        assertThat(read).containsExactly("first", "second");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
    }

    @Test
    void a_complete_read_turns_partial_results_off_for_a_read_an_override_builds_from_a_spliterator_supplier() {
        mongoClient.close();
        eventStore = openStore(Query::partialResults, (template, config) -> new SpringMongoEventStore(template, config) {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return StreamSupport.stream(() -> super.readInPositionOrder(filter, range).spliterator(), Spliterator.ORDERED, false);
            }
        });
        write("first", "second");
        commands.clear();

        List<String> read;
        try (var events = eventStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = events.map(CloudEvent::getId).toList();
        }

        assertThat(read).containsExactly("first", "second");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
    }

    @Test
    void the_catchup_replay_delivers_what_an_overriding_store_narrows_the_read_to() {
        open_a_store_whose_read_override_withholds_the_first_event();
        write("first", "second");
        commands.clear();
        List<String> delivered = new CopyOnWriteArrayList<>();
        PushSubscriptionModel liveFeed = new PushSubscriptionModel();
        liveFeed.liveFeedReady();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(eventStore, liveFeed, null);

        model.subscribe("history", null, StartAt.subscriptionModelDefault(), cloudEvent -> delivered.add(cloudEvent.getId())).waitUntilStarted();

        await().untilAsserted(() -> assertThat(delivered).containsExactly("second"));
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse());
        model.shutdown();
    }

    @Test
    void a_complete_read_refuses_a_query_whose_own_meta_still_allows_partial_results() {
        mongoClient.close();
        eventStore = openStore(query -> new QueryWithOwnPartialMeta());
        write("first");
        commands.clear();

        assertThatThrownBy(() -> {
            try (var events = eventStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
                events.forEach(event -> {
                });
            }
        }).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_complete_read_keeps_the_configured_comment_and_max_time_but_not_partial_results() {
        mongoClient.close();
        eventStore = openStore(query -> query.partialResults().comment("history-read").maxTime(Duration.ofSeconds(30)));
        write("first");
        commands.clear();

        List<String> read;
        try (var events = eventStore.readCompleteInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = events.map(CloudEvent::getId).toList();
        }

        assertThat(read).containsExactly("first");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> {
                    assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isFalse();
                    assertThat(find.document().getString("comment").getValue()).as("comment of %s", find).isEqualTo("history-read");
                    assertThat(find.document().getNumber("maxTimeMS").longValue()).as("maxTimeMS of %s", find).isEqualTo(30_000L);
                });
    }

    private static final class QueryWithOwnPartialMeta extends Query {
        private final Meta meta = new Meta();

        QueryWithOwnPartialMeta() {
            meta.addFlag(Meta.CursorOption.PARTIAL);
        }

        @Override
        public Meta getMeta() {
            return meta;
        }
    }

    @AfterEach
    void close_client() {
        mongoClient.close();
    }

    @Test
    void the_catchup_replay_does_not_allow_partial_results_when_the_store_is_configured_to_allow_them() {
        write("first", "second");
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
        write("first");
        commands.clear();

        List<String> read;
        try (var events = eventStore.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            read = events.map(CloudEvent::getId).toList();
        }

        assertThat(read).containsExactly("first");
        List<Command> finds = commands.commands("find", COLLECTION);
        assertThat(finds).as("finds of %s", COLLECTION).isNotEmpty()
                .allSatisfy(find -> assertThat(allowsPartialResults(find)).as("allowPartialResults of %s", find).isTrue());
    }

    private void write(String... ids) {
        List<CloudEvent> events = Arrays.stream(ids)
                .map(id -> CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Happened").build())
                .toList();
        eventStore.write("stream", events);
    }

    private static boolean allowsPartialResults(Command find) {
        return find.document().getBoolean("allowPartialResults", BsonBoolean.FALSE).getValue();
    }
}
