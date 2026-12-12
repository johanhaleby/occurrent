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

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.DuplicateCloudEventException;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.dcb.DcbAppendConditionNotFulfilledException;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.mongodb.dcb.internal.DcbMarkerModel;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.eventstore.api.dcb.DcbAppendCondition.failIfEventsMatch;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.tag;
import static org.occurrent.tck.eventstore.blocking.DcbConformanceEvents.taggedEventWithId;

/**
 * The collections as a 0.34.0 {@code prepareCollection} that redirected only the event collection left them, and the
 * script of "What to do" in doc/migration/upgrading-to-0.35.0.md that repairs it. The events sit under
 * {@code orders_v2} while {@code orders_position} and {@code orders_dcb_checkpoints} stay under the old name, in the
 * document shape 0.34.0 wrote: a counter {@code {_id: "dcb", position}} and markers {@code {_id: "marker:<key>",
 * version, lastPosition}} without an epoch, and events without the marker versions a 0.35.0 append adds. The script is
 * read from the guide and run with mongosh in the Mongo container.
 */
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class SpringMongoEventStoreRedirectedEventCollectionRecipeTest {

    private static final String OLD_NAME = "orders";
    private static final String NEW_NAME = "orders_v2";
    private static final String DEPOSITED = "Deposited";
    private static final String ACCOUNT = "account:a1";
    private static final String GUIDE = "doc/migration/upgrading-to-0.35.0.md";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient client;
    private MongoDatabaseFactory databaseFactory;
    private MongoDatabase database;

    @BeforeEach
    void create_a_client_and_leave_three_positioned_events_under_the_new_name_with_the_counter_and_markers_of_a_0_34_0_store_under_the_old_name() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl());
        client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString).build());
        database = client.getDatabase(connectionString.getDatabase());
        databaseFactory = new SimpleMongoClientDatabaseFactory(client, database.getName());
        for (String eventCollection : List.of(OLD_NAME, NEW_NAME)) {
            database.getCollection(eventCollection).drop();
            database.getCollection(DcbMarkerModel.positionCollectionName(eventCollection)).drop();
            database.getCollection(DcbMarkerModel.checkpointCollectionName(eventCollection)).drop();
            database.getCollection(DcbMarkerModel.checkpointCollectionName(eventCollection) + "_precreated").drop();
        }

        newStore(NEW_NAME, false).append(List.of(
                taggedEventWithId("e1", DEPOSITED, ACCOUNT), taggedEventWithId("e2", DEPOSITED, ACCOUNT), taggedEventWithId("e3", DEPOSITED, ACCOUNT)));
        database.getCollection(NEW_NAME).updateMany(new Document(), new Document("$unset", new Document(DcbMarkerModel.EVENT_MARKER_VERSIONS, "")));
        database.getCollection(DcbMarkerModel.positionCollectionName(NEW_NAME)).drop();
        database.getCollection(DcbMarkerModel.checkpointCollectionName(NEW_NAME)).drop();
        database.getCollection(DcbMarkerModel.positionCollectionName(OLD_NAME)).insertOne(counter(3L));
        database.getCollection(DcbMarkerModel.checkpointCollectionName(OLD_NAME)).insertMany(List.of(
                marker("tag:" + ACCOUNT, 2L, 3L), marker("type:" + DEPOSITED, 3L, 3L)));
    }

    @AfterEach
    void close_the_client() {
        client.close();
    }

    @Test
    void a_store_over_the_redirected_collection_refuses_to_start_under_require_repaired_events_since_the_counter_stayed_under_the_old_name() {
        assertThatThrownBy(() -> newStore(NEW_NAME, true))
                .as("Construction over the redirected event collection with the counter under the old name")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("configured to require repaired events");
    }

    @Test
    void a_store_over_the_redirected_collection_without_require_repaired_events_starts_at_position_zero_and_reserves_a_position_a_stored_event_already_has() {
        SpringMongoEventStore store = newStore(NEW_NAME, false);

        assertThat(store.currentPosition()).as("Current position of a store that started under the new name").isZero();
        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT))))
                .as("Append of a store that reserves position 1 over events that hold positions 1 to 3")
                .isInstanceOf(DuplicateCloudEventException.class)
                .hasMessageContaining("position_1");
        assertThat(database.getCollection(NEW_NAME).countDocuments()).as("Events stored under the new name after the refused append").isEqualTo(3L);
    }

    @Test
    void the_script_of_the_upgrade_guide_gives_a_store_over_the_redirected_collection_its_history_its_markers_its_position_and_the_next_free_position() {
        newStore(NEW_NAME, false);

        ExecResult result = runScript(scriptOfTheGuide());
        assertThat(result.getExitCode()).as("Exit code of the script, output: %s %s", result.getStdout(), result.getStderr()).isZero();
        SpringMongoEventStore store = newStore(NEW_NAME, true);

        assertThat(store.read(DcbCriteria.all()).events()).as("Events a DCB read returns after the script").extracting(CloudEvent::getId).containsExactly("e1", "e2", "e3");
        assertThat(store.currentPosition()).as("Current position after the script").isEqualTo(3L);
        DcbConsistencyToken token = store.read(DcbCriteria.type(DEPOSITED).tags(tag(ACCOUNT))).consistencyToken();
        store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)), failIfEventsMatch(token));
        assertThat(positionOf(NEW_NAME, "e4")).as("Position of the event appended after the script").isEqualTo(4L);
        assertThatThrownBy(() -> store.append(List.of(taggedEventWithId("e5", DEPOSITED, ACCOUNT)), failIfEventsMatch(token)))
                .as("Second append on the token read before the first append, which bumped the moved markers")
                .isInstanceOf(DcbAppendConditionNotFulfilledException.class);
    }

    @Test
    void the_script_moves_the_markers_with_their_versions_and_last_positions_to_the_new_namespace_and_leaves_none_under_the_old_one() {
        ExecResult result = runScript(scriptOfTheGuide());

        assertThat(result.getExitCode()).as("Exit code of the script, output: %s %s", result.getStdout(), result.getStderr()).isZero();
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(NEW_NAME))).as("Marker documents under the new name")
                .containsExactly(marker("tag:" + ACCOUNT, 2L, 3L), marker("type:" + DEPOSITED, 3L, 3L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(OLD_NAME))).as("Marker documents left under the old name").isEmpty();
    }

    @Test
    void the_script_moves_the_counter_to_the_new_namespace_and_leaves_none_under_the_old_one() {
        ExecResult result = runScript(scriptOfTheGuide());

        assertThat(result.getExitCode()).as("Exit code of the script, output: %s %s", result.getStdout(), result.getStderr()).isZero();
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(NEW_NAME))).as("Counter documents under the new name").containsExactly(counter(3L));
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(OLD_NAME))).as("Counter documents left under the old name").isEmpty();
    }

    @Test
    void the_script_throws_and_changes_nothing_when_markers_exist_under_both_names() {
        database.getCollection(DcbMarkerModel.positionCollectionName(NEW_NAME)).insertOne(counter(1L));
        database.getCollection(DcbMarkerModel.checkpointCollectionName(NEW_NAME)).insertOne(marker("tag:account:a2", 1L, 1L));
        Map<String, List<Document>> before = snapshot();

        ExecResult result = runScript(scriptOfTheGuide());

        assertThat(snapshot()).as("Counter and marker collections of both names after the script met markers at both").isEqualTo(before);
        assertThat(result.getExitCode()).as("Exit code of the script that met markers at both names").isNotZero();
        assertThat(result.getStdout() + result.getStderr()).as("Output of the script that met markers at both names").contains("Nothing was changed.");
    }

    @Test
    void the_script_raises_a_lower_counter_under_the_new_name_to_the_old_position_keeps_the_old_counter_and_moves_the_markers() {
        database.getCollection(DcbMarkerModel.positionCollectionName(NEW_NAME)).insertOne(counter(1L));

        ExecResult result = runScript(scriptOfTheGuide());

        assertThat(result.getExitCode()).as("Exit code of the script, output: %s %s", result.getStdout(), result.getStderr()).isZero();
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(NEW_NAME))).as("Counter documents under the new name").containsExactly(counter(3L));
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(OLD_NAME))).as("Counter documents under the old name").containsExactly(counter(3L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(NEW_NAME))).as("Marker documents under the new name")
                .containsExactly(marker("tag:" + ACCOUNT, 2L, 3L), marker("type:" + DEPOSITED, 3L, 3L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(OLD_NAME))).as("Marker documents left under the old name").isEmpty();
        SpringMongoEventStore store = newStore(NEW_NAME, true);
        store.append(List.of(taggedEventWithId("e4", DEPOSITED, ACCOUNT)));
        assertThat(positionOf(NEW_NAME, "e4")).as("Position of the event appended after the script raised the counter").isEqualTo(4L);
    }

    @Test
    void the_script_never_lowers_a_higher_counter_under_the_new_name_and_keeps_the_old_counter() {
        database.getCollection(DcbMarkerModel.positionCollectionName(NEW_NAME)).insertOne(counter(7L));

        ExecResult result = runScript(scriptOfTheGuide());

        assertThat(result.getExitCode()).as("Exit code of the script, output: %s %s", result.getStdout(), result.getStderr()).isZero();
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(NEW_NAME))).as("Counter documents under the new name").containsExactly(counter(7L));
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(OLD_NAME))).as("Counter documents under the old name").containsExactly(counter(3L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(NEW_NAME))).as("Marker documents under the new name")
                .containsExactly(marker("tag:" + ACCOUNT, 2L, 3L), marker("type:" + DEPOSITED, 3L, 3L));
    }

    @Test
    void the_script_moves_the_markers_on_a_rerun_when_an_interruption_left_the_counter_moved_and_the_markers_not() {
        database.getCollection(DcbMarkerModel.positionCollectionName(OLD_NAME))
                .renameCollection(new com.mongodb.MongoNamespace(database.getName(), DcbMarkerModel.positionCollectionName(NEW_NAME)));

        ExecResult result = runScript(scriptOfTheGuide());

        assertThat(result.getExitCode()).as("Exit code of the rerun, output: %s %s", result.getStdout(), result.getStderr()).isZero();
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(NEW_NAME))).as("Marker documents under the new name after the rerun")
                .containsExactly(marker("tag:" + ACCOUNT, 2L, 3L), marker("type:" + DEPOSITED, 3L, 3L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(OLD_NAME))).as("Marker documents left under the old name").isEmpty();
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(NEW_NAME))).as("Counter documents under the new name after the rerun").containsExactly(counter(3L));
    }

    @Test
    void running_the_script_twice_leaves_the_same_state_as_running_it_once() {
        String script = scriptOfTheGuide();
        ExecResult first = runScript(script);
        Map<String, List<Document>> afterOne = snapshot();

        ExecResult second = runScript(script);

        assertThat(first.getExitCode()).as("Exit code of the first run, output: %s %s", first.getStdout(), first.getStderr()).isZero();
        assertThat(second.getExitCode()).as("Exit code of the second run, output: %s %s", second.getStdout(), second.getStderr()).isZero();
        assertThat(afterOne.get(DcbMarkerModel.checkpointCollectionName(NEW_NAME))).as("Marker documents after the first run").hasSize(2);
        assertThat(snapshot()).as("Counter and marker collections after the second run").isEqualTo(afterOne);
    }

    @Test
    void the_script_refuses_and_changes_nothing_when_it_is_connected_to_a_node_that_is_not_the_primary() {
        Map<String, List<Document>> before = snapshot();
        ExecResult result;
        try {
            stepTheNodeDownFor(10);
            result = runScript(scriptOfTheGuide());
        } finally {
            waitUntilTheNodeIsWritablePrimary();
        }

        assertThat(result.getExitCode()).as("Exit code of the script run against a node that stepped down, output: %s %s", result.getStdout(), result.getStderr()).isNotZero();
        assertThat(result.getStdout() + result.getStderr()).as("Output of the script run against a node that stepped down").contains("not the primary");
        assertThat(snapshot()).as("Counter and marker collections of both names after the script ran against a node that stepped down").isEqualTo(before);
    }

    @Test
    void the_script_refuses_and_changes_nothing_when_a_writer_is_still_appending_events() {
        Map<String, List<Document>> before = snapshot();
        AtomicBoolean writing = new AtomicBoolean(true);
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                for (long position = 100; writing.get(); position++) {
                    database.getCollection(NEW_NAME).insertOne(new Document("id", "w" + position).append("streamid", "w" + position).append("streamversion", 1L).append("position", position));
                    Thread.sleep(200);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                writerFailure.set(e);
            }
        });
        ExecResult result;
        writer.start();
        try {
            result = runScript(scriptOfTheGuide());
        } finally {
            writing.set(false);
            joinWriter(writer);
        }

        assertThat(writerFailure.get()).as("Failure of the writer that appended events while the script ran").isNull();
        assertThat(result.getExitCode()).as("Exit code of the script run while a writer appended events, output: %s %s", result.getStdout(), result.getStderr()).isNotZero();
        assertThat(result.getStdout() + result.getStderr()).as("Output of the script run while a writer appended events").contains("a writer is still running");
        assertThat(snapshot()).as("Counter and marker collections of both names after the script met a writer").isEqualTo(before);
    }

    @Test
    void the_script_keeps_a_higher_counter_and_every_marker_through_a_second_run_after_a_partial_write_to_the_destination() {
        database.getCollection(DcbMarkerModel.positionCollectionName(NEW_NAME)).insertOne(counter(7L));
        database.createCollection(DcbMarkerModel.checkpointCollectionName(NEW_NAME));
        String script = scriptOfTheGuide();
        ExecResult first = runScript(script);
        database.getCollection(DcbMarkerModel.checkpointCollectionName(NEW_NAME)).insertOne(marker("tag:account:a2", 1L, 1L));
        database.getCollection(DcbMarkerModel.positionCollectionName(NEW_NAME)).updateOne(new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID),
                new Document("$set", new Document(DcbMarkerModel.COUNTER_POSITION, 9L)));

        ExecResult second = runScript(script);

        assertThat(first.getExitCode()).as("Exit code of the first run, output: %s %s", first.getStdout(), first.getStderr()).isZero();
        assertThat(second.getExitCode()).as("Exit code of the second run, output: %s %s", second.getStdout(), second.getStderr()).isZero();
        assertThat(documentsOf(DcbMarkerModel.positionCollectionName(NEW_NAME))).as("Counter documents under the new name after the second run").containsExactly(counter(9L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(NEW_NAME))).as("Marker documents under the new name after the second run")
                .containsExactly(marker("tag:" + ACCOUNT, 2L, 3L), marker("tag:account:a2", 1L, 1L), marker("type:" + DEPOSITED, 3L, 3L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(OLD_NAME))).as("Marker documents left under the old name").isEmpty();
    }

    @Test
    void the_script_moves_an_empty_precreated_markers_destination_aside_instead_of_dropping_it_and_moves_the_markers_to_the_new_name() {
        database.createCollection(DcbMarkerModel.checkpointCollectionName(NEW_NAME));

        ExecResult result = runScript(scriptOfTheGuide());

        assertThat(result.getExitCode()).as("Exit code of the script, output: %s %s", result.getStdout(), result.getStderr()).isZero();
        String aside = DcbMarkerModel.checkpointCollectionName(NEW_NAME) + "_precreated";
        assertThat(database.listCollectionNames()).as("Collections after the script moved the empty destination aside").contains(aside);
        assertThat(documentsOf(aside)).as("Documents of the collection the empty destination moved to").isEmpty();
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(NEW_NAME))).as("Marker documents under the new name")
                .containsExactly(marker("tag:" + ACCOUNT, 2L, 3L), marker("type:" + DEPOSITED, 3L, 3L));
        assertThat(documentsOf(DcbMarkerModel.checkpointCollectionName(OLD_NAME))).as("Marker documents left under the old name").isEmpty();
    }

    private void stepTheNodeDownFor(int seconds) {
        try {
            client.getDatabase("admin").runCommand(new Document("replSetStepDown", seconds).append("force", true));
        } catch (MongoException e) {
            // The node closes its connections when it steps down, so the answer may never arrive
        }
    }

    private void waitUntilTheNodeIsWritablePrimary() {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(90);
        while (System.nanoTime() < deadline) {
            try {
                if (client.getDatabase("admin").runCommand(new Document("hello", 1)).getBoolean("isWritablePrimary", false)) {
                    return;
                }
            } catch (MongoException e) {
                // Not reachable yet
            }
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        throw new IllegalStateException("The node did not become the writable primary again within 90 seconds");
    }

    private static void joinWriter(Thread writer) {
        try {
            writer.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private String scriptOfTheGuide() {
        return mongoshScriptIn(guide());
    }

    private ExecResult runScript(String script) {
        try {
            return mongoDBContainer.execInContainer("mongosh", "--quiet", "mongodb://localhost:27017/" + database.getName(), "--eval", script);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Path guide() {
        Path directory = Path.of("").toAbsolutePath();
        while (directory != null && !Files.isRegularFile(directory.resolve(GUIDE))) {
            directory = directory.getParent();
        }
        assertThat(directory).as("Repository root above the working directory that holds %s", GUIDE).isNotNull();
        return directory.resolve(GUIDE);
    }

    private static String mongoshScriptIn(Path guide) {
        List<String> lines;
        try {
            lines = Files.readAllLines(guide);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        List<String> scripts = new ArrayList<>();
        List<String> block = null;
        for (String line : lines) {
            if (block == null && line.strip().startsWith("```")) {
                block = new ArrayList<>();
            } else if (block != null && line.strip().equals("```")) {
                if (block.stream().anyMatch(l -> l.contains("const markers = {"))) {
                    scripts.add(String.join("\n", block));
                }
                block = null;
            } else if (block != null) {
                block.add(line.replaceFirst("^ {0,3}", ""));
            }
        }
        assertThat(scripts).as("Fenced blocks of the guide that define the markers collection names").hasSize(1);
        return scripts.get(0);
    }

    private SpringMongoEventStore newStore(String eventCollection, boolean requireRepairedEvents) {
        return new SpringMongoEventStore(new MongoTemplate(databaseFactory), new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollection)
                .transactionConfig(new MongoTransactionManager(databaseFactory))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(EventStoreCapability.STREAM, EventStoreCapability.DCB)
                .requireRepairedEvents(requireRepairedEvents)
                .build());
    }

    private static Document counter(long position) {
        return new Document("_id", DcbMarkerModel.POSITION_DOCUMENT_ID).append(DcbMarkerModel.COUNTER_POSITION, position);
    }

    private static Document marker(String key, long version, long lastPosition) {
        return new Document("_id", DcbMarkerModel.markerId(key)).append(DcbMarkerModel.CHECKPOINT_VERSION, version).append(DcbMarkerModel.CHECKPOINT_LAST_POSITION, lastPosition);
    }

    private List<Document> documentsOf(String collection) {
        return database.getCollection(collection).find().sort(new Document("_id", 1)).into(new ArrayList<>());
    }

    private Map<String, List<Document>> snapshot() {
        Map<String, List<Document>> snapshot = new LinkedHashMap<>();
        for (String eventCollection : List.of(OLD_NAME, NEW_NAME)) {
            for (String name : List.of(DcbMarkerModel.positionCollectionName(eventCollection), DcbMarkerModel.checkpointCollectionName(eventCollection))) {
                snapshot.put(name, documentsOf(name));
            }
        }
        return snapshot;
    }

    private long positionOf(String eventCollection, String id) {
        return ((Number) database.getCollection(eventCollection).find(new Document("id", id)).first().get("position")).longValue();
    }
}
