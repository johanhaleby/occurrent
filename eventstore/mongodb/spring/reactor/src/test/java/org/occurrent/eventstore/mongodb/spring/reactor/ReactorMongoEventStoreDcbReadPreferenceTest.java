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

package org.occurrent.eventstore.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.ReadPreference;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.bson.BsonDocument;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.RecordingCommandListener;
import org.occurrent.testsupport.mongodb.RecordingCommandListener.Command;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A plain DCB read, outside a transaction and with no session bound, sends every command of its marker, counter and
 * event reads to the database its factory resolved once, at the read preference that database has, or that the
 * template has been given. The factory here routes the resolution after the read's first to a second database that
 * has another read preference.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbReadPreferenceTest {

    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag(ACCOUNT));
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Set<String> READS = Set.of("find", "aggregate", "count", "distinct");

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final RecordingCommandListener commands = new RecordingCommandListener();
    private MongoClient client;
    private ReadPreferenceRoutingFactory databaseFactory;
    private ReactiveMongoTemplate routedTemplate;
    private ReactorMongoEventStore store;
    private String databaseA;
    private String databaseB;

    @BeforeEach
    void create_the_event_store_on_a_factory_that_routes_to_a_second_database_with_another_read_preference_once_armed() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        databaseA = connectionString.getDatabase();
        databaseB = new ConnectionString(mongoDBContainer.getReplicaSetUrl("routed-b")).getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).addCommandListener(commands).build());
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        databaseFactory = new ReadPreferenceRoutingFactory(client, databaseA, ReadPreference.nearest(), databaseB, ReadPreference.secondaryPreferred());
        routedTemplate = new ReactiveMongoTemplate(databaseFactory);
        store = new ReactorMongoEventStore(routedTemplate, config(new ReactiveMongoTransactionManager(databaseFactory)));
        appendSeedEventToTheFirstDatabaseThroughAStoreThatDoesNotRoute();
    }

    @AfterEach
    void drop_the_second_database_and_close_the_client() {
        Mono.from(client.getDatabase(databaseB).drop()).block(TIMEOUT);
        client.close();
    }

    @Test
    void reads_the_markers_the_counter_and_the_events_at_the_read_preference_of_the_first_database_when_the_factory_routes_every_later_resolution_to_a_database_with_another_read_preference() {
        databaseFactory.arm();
        commands.clear();

        List<CloudEvent> events = store.read(BOUNDARY).block(TIMEOUT).events();

        assertThat(events).extracting(CloudEvent::getId).as("Ids a read returns").containsExactly("seed");
        assertReadsOfTheFirstDatabaseWereSentAt("nearest");
    }

    @Test
    void reads_at_the_read_preference_set_on_the_template_when_the_factory_routes_every_later_resolution_to_a_database_with_another_read_preference() {
        routedTemplate.setReadPreference(ReadPreference.primaryPreferred());
        databaseFactory.arm();
        commands.clear();

        List<CloudEvent> events = store.read(BOUNDARY).block(TIMEOUT).events();

        assertThat(events).extracting(CloudEvent::getId).as("Ids a read returns").containsExactly("seed");
        assertReadsOfTheFirstDatabaseWereSentAt("primaryPreferred");
    }

    private void assertReadsOfTheFirstDatabaseWereSentAt(String mode) {
        List<Command> reads = commands.commands().stream()
                .filter(command -> command.database().equals(databaseA) && READS.contains(command.name()))
                .toList();
        List<String> described = reads.stream().map(command -> command.name() + " " + command.collection() + " at " + modeOf(command)).toList();
        assertThat(reads).as("Reads of the first database, which should be one of the markers, one of the position counter and one of the events: %s", described).hasSize(3);
        assertThat(reads).as("Reads of the first database: %s", described).extracting(ReactorMongoEventStoreDcbReadPreferenceTest::modeOf).containsOnly(mode);
    }

    private static String modeOf(Command command) {
        BsonDocument readPreference = command.document().containsKey("$readPreference") ? command.document().getDocument("$readPreference") : null;
        return readPreference == null ? "primary" : readPreference.getString("mode").getValue();
    }

    private void appendSeedEventToTheFirstDatabaseThroughAStoreThatDoesNotRoute() {
        SimpleReactiveMongoDatabaseFactory plain = new SimpleReactiveMongoDatabaseFactory(client, databaseA);
        ReactorMongoEventStore seeding = new ReactorMongoEventStore(new ReactiveMongoTemplate(plain), config(new ReactiveMongoTransactionManager(plain)));
        seeding.append(List.of(taggedEventWithId("seed", DEPOSITED, ACCOUNT))).block(TIMEOUT);
    }

    private static EventStoreConfig config(ReactiveMongoTransactionManager transactionManager) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static final class ReadPreferenceRoutingFactory extends SimpleReactiveMongoDatabaseFactory {
        private final String first;
        private final ReadPreference firstReadPreference;
        private final String second;
        private final ReadPreference secondReadPreference;
        private final AtomicInteger resolutionsWhenArmed = new AtomicInteger(-1);

        ReadPreferenceRoutingFactory(MongoClient client, String first, ReadPreference firstReadPreference, String second, ReadPreference secondReadPreference) {
            super(client, first);
            this.first = first;
            this.firstReadPreference = firstReadPreference;
            this.second = second;
            this.secondReadPreference = secondReadPreference;
        }

        void arm() {
            resolutionsWhenArmed.set(0);
        }

        @Override
        public Mono<MongoDatabase> getMongoDatabase() {
            return Mono.defer(() -> {
                boolean isFirst = resolutionsWhenArmed.get() < 0 || resolutionsWhenArmed.getAndIncrement() == 0;
                return getMongoDatabase(isFirst ? first : second).map(database -> database.withReadPreference(isFirst ? firstReadPreference : secondReadPreference));
            });
        }
    }
}
