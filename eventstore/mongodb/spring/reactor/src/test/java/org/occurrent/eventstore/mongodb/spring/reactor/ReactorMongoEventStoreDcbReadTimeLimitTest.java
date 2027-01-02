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
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbMarkerVersions;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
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
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * What limits a DCB read that the store runs in a transaction of its own. {@code markerVersionsCommitTimeout} limits
 * the commit and not the reading, and a {@code timeoutMS} on the client limits both. Every command that is slow here
 * takes longer than {@code markerVersionsCommitTimeout}.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoEventStoreDcbReadTimeLimitTest {

    private static final long COMMIT_TIMEOUT_MILLIS = 200;
    private static final int SLOW_COMMAND_MILLIS = 400;
    private static final int BATCH_SIZE = 2;
    private static final DcbCriteria BOUNDARY = DcbCriteria.tags(tag("account:a1"));
    private static final List<String> SAVED = List.of("e0", "e1");
    private static final List<String> LATER = List.of("e2", "e3", "e4", "e5", "e6");
    private static final List<String> ALL = List.of("e0", "e1", "e2", "e3", "e4", "e5", "e6");

    private enum Read {
        PLAIN, WITH_VERSIONS, AFTER_VERSIONS
    }

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    private final RecordingCommandListener commands = new RecordingCommandListener();
    private MongoClient failPointClient;
    private MongoClient mongoClient;
    private ReactorMongoEventStore store;
    private DcbMarkerVersions saved;
    private String database;

    @BeforeEach
    void append_events_that_take_more_than_one_batch_to_read() {
        database = "timelimit" + UUID.randomUUID().toString().replace("-", "");
        failPointClient = MongoClients.create(mongoDBContainer.getReplicaSetUrl());
        openStore(settings -> {
        });
        append(SAVED);
        saved = store.read(BOUNDARY, DcbReadOptions.fromBeginning().withVersions()).block().markerVersions().orElseThrow();
        append(LATER);
    }

    private void openStore(Consumer<MongoClientSettings.Builder> clientSettings) {
        MongoClientSettings.Builder settings = MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(mongoDBContainer.getReplicaSetUrl()))
                .addCommandListener(commands);
        clientSettings.accept(settings);
        mongoClient = MongoClients.create(settings.build());
        SimpleReactiveMongoDatabaseFactory databaseFactory = new SimpleReactiveMongoDatabaseFactory(mongoClient, database);
        store = new ReactorMongoEventStore(new ReactiveMongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(new ReactiveMongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .queryOptions(query -> query.cursorBatchSize(BATCH_SIZE))
                .markerVersionsCommitTimeout(Duration.ofMillis(COMMIT_TIMEOUT_MILLIS))
                .build());
    }

    private void reopenStoreWithClientTimeout(long timeoutMillis) {
        mongoClient.close();
        openStore(settings -> settings.timeout(timeoutMillis, TimeUnit.MILLISECONDS));
    }

    @AfterEach
    void turn_the_fail_point_off_and_close_the_clients() {
        Mono.from(failPointClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"))).block();
        Mono.from(failPointClient.getDatabase(database).drop()).block();
        failPointClient.close();
        mongoClient.close();
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    void returns_every_event_when_each_find_takes_longer_than_the_commit_timeout(Read read) {
        slowDown("find");

        assertReturnsItsEvents(read);
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    void returns_every_event_when_each_getMore_takes_longer_than_the_commit_timeout(Read read) {
        slowDown("getMore");

        assertReturnsItsEvents(read);
    }

    @ParameterizedTest
    @ValueSource(strings = {"find", "getMore"})
    void fails_a_read_that_takes_longer_than_the_timeoutMS_of_the_client(String command) {
        reopenStoreWithClientTimeout(SLOW_COMMAND_MILLIS / 2);
        slowDown(command);

        Throwable failure = catchThrowable(() -> store.read(BOUNDARY).block());

        assertThat(Stream.iterate(failure, Objects::nonNull, Throwable::getCause)).hasAtLeastOneElementOfType(MongoOperationTimeoutException.class);
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    void limits_only_the_commit_on_a_client_without_timeoutMS(Read read) {
        commands.clear();

        read(read);

        BsonDocument commit = onlyCommit();
        assertThat(commit.getNumber("maxTimeMS").longValue()).as("%s, which must not run out before the wtimeout", commit).isEqualTo(COMMIT_TIMEOUT_MILLIS + 1_000);
        assertThat(commit.getDocument("writeConcern").getString("w").getValue()).as("%s", commit).isEqualTo("majority");
        assertThat(commit.getDocument("writeConcern").getNumber("wtimeout").longValue()).as("%s", commit).isEqualTo(COMMIT_TIMEOUT_MILLIS);
        assertThat(commands.commands()).filteredOn(command -> !command.name().equals("commitTransaction"))
                .as("the commands that read").isNotEmpty()
                .allSatisfy(command -> assertThat(command.document().containsKey("maxTimeMS")).as("%s", command).isFalse());
    }

    @Test
    void limits_the_commit_by_the_timeoutMS_of_the_client_instead_when_that_is_above_0() {
        reopenStoreWithClientTimeout(60_000);
        commands.clear();

        store.read(BOUNDARY).block();

        BsonDocument commit = onlyCommit();
        assertThat(commit.getNumber("maxTimeMS").longValue()).as("%s", commit).isBetween(COMMIT_TIMEOUT_MILLIS + 1_001, 60_000L);
        assertThat(commit.getDocument("writeConcern").containsKey("wtimeout")).as("%s", commit).isFalse();
    }

    @Test
    void gives_the_commit_the_whole_timeoutMS_of_the_client_after_reads_that_took_part_of_it() {
        long timeoutMillis = SLOW_COMMAND_MILLIS * 10;
        reopenStoreWithClientTimeout(timeoutMillis);
        slowDown("find");
        commands.clear();

        store.read(BOUNDARY).block();

        assertThat(commands.commands()).filteredOn(command -> command.name().equals("find")).as("the slow finds").hasSize(3);
        assertThat(onlyCommit().getNumber("maxTimeMS").longValue()).isGreaterThan(timeoutMillis - 3 * SLOW_COMMAND_MILLIS);
    }

    @Test
    void sets_no_limit_on_the_commit_when_the_timeoutMS_of_the_client_is_0() {
        reopenStoreWithClientTimeout(0);
        commands.clear();

        store.read(BOUNDARY).block();

        BsonDocument commit = onlyCommit();
        assertThat(commit.containsKey("maxTimeMS")).as("%s", commit).isFalse();
        assertThat(commit.getDocument("writeConcern").containsKey("wtimeout")).as("%s", commit).isFalse();
    }

    private void assertReturnsItsEvents(Read read) {
        DcbEventStream stream = read(read);

        assertThat(stream.events()).extracting(CloudEvent::getId).containsExactlyElementsOf(read == Read.AFTER_VERSIONS ? LATER : ALL);
        assertThat(stream.markerVersions().isPresent()).as("reports marker versions").isEqualTo(read != Read.PLAIN);
    }

    private DcbEventStream read(Read read) {
        return store.read(BOUNDARY, switch (read) {
            case PLAIN -> DcbReadOptions.fromBeginning();
            case WITH_VERSIONS -> DcbReadOptions.fromBeginning().withVersions();
            case AFTER_VERSIONS -> DcbReadOptions.afterVersions(saved);
        }).block();
    }

    private BsonDocument onlyCommit() {
        List<Command> commits = commands.commands().stream().filter(command -> command.name().equals("commitTransaction")).toList();
        assertThat(commits).as("commits in %s", commands.commands()).hasSize(1);
        return commits.get(0).document();
    }

    private void slowDown(String command) {
        Mono.from(failPointClient.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                .append("data", new Document("failCommands", List.of(command)).append("blockConnection", true).append("blockTimeMS", SLOW_COMMAND_MILLIS)))).block();
    }

    private void append(List<String> ids) {
        store.append(ids.stream().map(id -> taggedEventWithId(id, "Deposited", "account:a1")).toList()).block();
    }
}
