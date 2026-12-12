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
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import com.mongodb.reactivestreams.client.MongoCollection;
import com.mongodb.reactivestreams.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.reactivestreams.Publisher;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * The startup checks of a reactive store with the DCB capability read the event and position collections of the store's own
 * database, with only the settings of what the template's {@code prepareCollection} answers. A template that answers
 * with the clean collections of a second MongoDB deployment, under the same names, therefore can't make a check pass
 * over history the DCB reads of the store would meet, and the second deployment receives no read from the store.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreStartupCollectionOfAnotherDeploymentTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final Set<String> READS = Set.of("find", "count", "aggregate", "distinct");

    @Container
    private static final MongoDBContainer ownDeployment =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @Container
    private static final MongoDBContainer otherDeployment = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(ownDeployment));

    private final Queue<String> commandsOfTheOtherDeployment = new ConcurrentLinkedQueue<>();
    private MongoClient client;
    private MongoClient otherClient;
    private ReactiveMongoDatabaseFactory databaseFactory;
    private String database;

    @BeforeEach
    void create_a_client_to_each_deployment_and_record_the_commands_the_second_one_starts() {
        ConnectionString connectionString = new ConnectionString(ownDeployment.getReplicaSetUrl());
        database = connectionString.getDatabase();
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        CommandListener recorder = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                String collection = event.getCommand().get(event.getCommandName()) instanceof BsonString name ? name.getValue() : "";
                commandsOfTheOtherDeployment.add(event.getCommandName() + " " + collection);
            }
        };
        otherClient = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(otherDeployment.getReplicaSetUrl()))
                .addCommandListener(recorder)
                .build());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
    }

    @AfterEach
    void drop_the_database_of_the_second_deployment_and_close_both_clients() {
        block(otherClient.getDatabase(database).drop());
        otherClient.close();
        client.close();
    }

    @Test
    void refuses_to_start_when_the_stores_own_event_collection_holds_an_event_without_a_position_and_the_template_answers_a_clean_collection_of_another_deployment() {
        seedEvents(1);
        block(events().updateMany(new Document(), new Document("$unset", new Document("position", ""))));

        assertThatThrownBy(() -> new ReactorMongoEventStore(templateAnsweringTheOtherDeployment(), config(true, false)))
                .as("Construction over an own event collection with an unpositioned event, when the template answers a clean collection of another deployment")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require backfilled positions");
    }

    @Test
    void refuses_to_start_when_the_stores_own_event_collection_holds_an_event_with_a_string_position_and_the_template_answers_a_clean_collection_of_another_deployment() {
        seedEvents(1);
        block(events().updateMany(new Document(), new Document("$set", new Document("position", "1"))));

        assertThatThrownBy(() -> new ReactorMongoEventStore(templateAnsweringTheOtherDeployment(), config(false, true)))
                .as("Construction over an own event collection with a string position, when the template answers a clean collection of another deployment")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require repaired events");
    }

    @Test
    void refuses_to_start_when_the_stores_own_counter_is_below_the_highest_position_of_its_events_and_the_template_answers_clean_collections_of_another_deployment() {
        seedEvents(5);
        block(positionCounters().updateOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID), new Document("$set", new Document(DcbMarkerModel.COUNTER_POSITION, 2L))));
        assertThat(highestPositionOfTheEvents()).as("Highest position of the stored events").isEqualTo(5L);

        assertThatThrownBy(() -> new ReactorMongoEventStore(templateAnsweringTheOtherDeployment(), config(false, true)))
                .as("Construction over a counter at 2 and events up to position 5, when the template answers clean collections of another deployment")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The position counter in '" + DcbMarkerModel.positionCollectionName(EVENTS) + "' is 2 (Long)")
                .hasMessageContaining("the highest position in '" + EVENTS + "' is 5 (Long)");
    }

    @Test
    void sends_the_other_deployment_no_read_while_a_store_with_nothing_wrong_starts_and_checks_its_collections() {
        seedEvents(2);
        commandsOfTheOtherDeployment.clear();

        assertThatCode(() -> new ReactorMongoEventStore(templateAnsweringTheOtherDeployment(), config(true, true)))
                .as("Construction over a healthy own collection")
                .doesNotThrowAnyException();

        assertThat(readsOfTheOtherDeployment()).as("Read commands started by the client of the second deployment, as command and collection").isEmpty();
        block(otherClient.getDatabase(database).getCollection(EVENTS).find().first());
        assertThat(readsOfTheOtherDeployment()).as("Read commands recorded after a read sent to the second deployment directly").containsExactly("find events");
    }

    private List<String> readsOfTheOtherDeployment() {
        return commandsOfTheOtherDeployment.stream().filter(command -> READS.contains(command.substring(0, command.indexOf(' ')))).toList();
    }

    private void seedEvents(int count) {
        ReactorMongoEventStore seeding = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), config(false, false));
        seeding.append(IntStream.rangeClosed(1, count).mapToObj(i -> taggedEventWithId("e" + i, DEPOSITED, ACCOUNT)).toList()).block(TIMEOUT);
    }

    private Template templateAnsweringTheOtherDeployment() {
        return new Template(databaseFactory, otherClient.getDatabase(database));
    }

    private MongoCollection<Document> events() {
        return client.getDatabase(database).getCollection(EVENTS);
    }

    private MongoCollection<Document> positionCounters() {
        return client.getDatabase(database).getCollection(DcbMarkerModel.positionCollectionName(EVENTS));
    }

    private long highestPositionOfTheEvents() {
        return ((Number) block(events().find().sort(new Document("position", -1)).first()).get("position")).longValue();
    }

    private EventStoreConfig config(boolean requireBackfilledPosition, boolean requireRepairedEvents) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .requireBackfilledPosition(requireBackfilledPosition)
                .requireRepairedEvents(requireRepairedEvents)
                .build();
    }

    private static <T> T block(Publisher<T> publisher) {
        return Mono.from(publisher).block(TIMEOUT);
    }

    private static final class Template extends ReactiveMongoTemplate {
        private final MongoDatabase sameNamespaceOfTheOtherDeployment;

        Template(ReactiveMongoDatabaseFactory databaseFactory, MongoDatabase sameNamespaceOfTheOtherDeployment) {
            super(databaseFactory);
            this.sameNamespaceOfTheOtherDeployment = sameNamespaceOfTheOtherDeployment;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return sameNamespaceOfTheOtherDeployment.getCollection(collection.getNamespace().getCollectionName());
        }
    }
}
