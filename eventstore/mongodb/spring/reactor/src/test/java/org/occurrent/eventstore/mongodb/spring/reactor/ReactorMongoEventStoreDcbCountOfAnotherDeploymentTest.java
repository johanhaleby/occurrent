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
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.Tag;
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
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * A DCB count or existence check runs on the store's own database, with only the settings of what the template's
 * {@code prepareCollection} answers. A template that answers with the collection of a second MongoDB deployment, under
 * the same name, therefore doesn't move either to the second deployment, which receives no command. A template that
 * answers with a collection under another name or in another database gets the count or the check refused, as a read does.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbCountOfAnotherDeploymentTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String EVENTS = "events";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT_OF_BOTH = "account:a1";
    private static final String ACCOUNT_OF_THE_OTHER_ONLY = "account:a2";
    private static final DcbCriteria BOTH = DcbCriteria.tags(Tag.parse(ACCOUNT_OF_BOTH));
    private static final DcbCriteria THE_OTHER_ONLY = DcbCriteria.tags(Tag.parse(ACCOUNT_OF_THE_OTHER_ONLY));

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
                commandsOfTheOtherDeployment.add(event.getCommandName());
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
    void counts_the_events_of_the_stores_own_deployment_when_the_template_answers_the_event_collection_with_one_of_another_deployment_and_sends_that_deployment_no_command() {
        ReactorMongoEventStore store = storeAnsweringTheOtherDeployment();
        seedBothDeployments();

        long count = store.count(BOTH, DcbReadOptions.fromBeginning()).block(TIMEOUT);

        assertThat(count).as("Events counted for the boundary, where the own deployment holds 2 and the other holds 5").isEqualTo(2L);
        assertThat(idsOf(store, BOTH)).as("Events read for the same boundary").hasSize(2);
        assertThat(commandsOfTheOtherDeployment).as("Commands started by the client of the second deployment").isEmpty();
    }

    @Test
    void answers_an_existence_check_from_the_stores_own_deployment_when_the_template_answers_the_event_collection_with_one_of_another_deployment_and_sends_that_deployment_no_command() {
        ReactorMongoEventStore store = storeAnsweringTheOtherDeployment();
        seedBothDeployments();

        boolean existsInTheOwn = store.exists(BOTH, DcbReadOptions.fromBeginning()).block(TIMEOUT);
        boolean existsOnlyInTheOther = store.exists(THE_OTHER_ONLY, DcbReadOptions.fromBeginning()).block(TIMEOUT);

        assertThat(existsInTheOwn).as("Existence of an event in the own deployment").isTrue();
        assertThat(existsOnlyInTheOther).as("Existence of an event that only the other deployment holds").isFalse();
        assertThat(commandsOfTheOtherDeployment).as("Commands started by the client of the second deployment").isEmpty();
    }

    @Test
    void refuses_a_count_and_an_existence_check_when_the_template_answers_the_event_collection_with_one_under_another_name() {
        ReactorMongoEventStore store = storeAnswering(collection -> client.getDatabase(database).getCollection("somewhere-else"));
        seedBothDeployments();

        assertThatThrownBy(() -> store.count(BOTH, DcbReadOptions.fromBeginning()).block(TIMEOUT))
                .as("Count when the template answers a collection under another name")
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.exists(BOTH, DcbReadOptions.fromBeginning()).block(TIMEOUT))
                .as("Existence check when the template answers a collection under another name")
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void refuses_a_count_and_an_existence_check_when_the_template_answers_the_event_collection_with_one_in_another_database() {
        ReactorMongoEventStore store = storeAnswering(collection -> client.getDatabase(database + "-elsewhere").getCollection(EVENTS));
        seedBothDeployments();

        assertThatThrownBy(() -> store.count(BOTH, DcbReadOptions.fromBeginning()).block(TIMEOUT))
                .as("Count when the template answers a collection in another database")
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.exists(BOTH, DcbReadOptions.fromBeginning()).block(TIMEOUT))
                .as("Existence check when the template answers a collection in another database")
                .isInstanceOf(IllegalStateException.class);
    }

    private void seedBothDeployments() {
        append(databaseFactory, 2, ACCOUNT_OF_BOTH);
        ReactiveMongoDatabaseFactory otherFactory = new SimpleReactiveMongoDatabaseFactory(otherClient, database);
        append(otherFactory, 5, ACCOUNT_OF_BOTH);
        append(otherFactory, 1, ACCOUNT_OF_THE_OTHER_ONLY);
        commandsOfTheOtherDeployment.clear();
    }

    private static void append(ReactiveMongoDatabaseFactory factory, int count, String tag) {
        ReactorMongoEventStore seeding = new ReactorMongoEventStore(new ReactiveMongoTemplate(factory), config(factory));
        seeding.append(IntStream.rangeClosed(1, count).mapToObj(i -> taggedEventWithId(tag + "-" + i, DEPOSITED, tag)).toList()).block(TIMEOUT);
    }

    private static List<String> idsOf(ReactorMongoEventStore store, DcbCriteria criteria) {
        return store.read(criteria).block(TIMEOUT).events().stream().map(CloudEvent::getId).toList();
    }

    private ReactorMongoEventStore storeAnsweringTheOtherDeployment() {
        MongoDatabase sameNamespaceOfTheOtherDeployment = otherClient.getDatabase(database);
        return storeAnswering(collection -> sameNamespaceOfTheOtherDeployment.getCollection(collection.getNamespace().getCollectionName()));
    }

    private ReactorMongoEventStore storeAnswering(Function<MongoCollection<Document>, MongoCollection<Document>> answer) {
        Template template = new Template(databaseFactory);
        ReactorMongoEventStore store = new ReactorMongoEventStore(template, config(databaseFactory));
        template.answer(answer);
        return store;
    }

    private static EventStoreConfig config(ReactiveMongoDatabaseFactory factory) {
        return new EventStoreConfig.Builder()
                .eventStoreCollectionName(EVENTS)
                .transactionConfig(new ReactiveMongoTransactionManager(factory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .build();
    }

    private static <T> T block(Publisher<T> publisher) {
        return Mono.from(publisher).block(TIMEOUT);
    }

    private static final class Template extends ReactiveMongoTemplate {
        private volatile Function<MongoCollection<Document>, MongoCollection<Document>> answer = Function.identity();

        Template(ReactiveMongoDatabaseFactory databaseFactory) {
            super(databaseFactory);
        }

        void answer(Function<MongoCollection<Document>, MongoCollection<Document>> answer) {
            this.answer = answer;
        }

        @Override
        protected MongoCollection<Document> prepareCollection(MongoCollection<Document> collection) {
            return answer.apply(collection);
        }
    }
}
