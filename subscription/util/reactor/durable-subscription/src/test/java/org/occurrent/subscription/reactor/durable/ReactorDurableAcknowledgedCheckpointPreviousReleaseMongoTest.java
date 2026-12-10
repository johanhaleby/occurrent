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

package org.occurrent.subscription.reactor.durable;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.junit.jupiter.api.*;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Key;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Scope;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorCheckpointStorage;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.occurrent.testsupport.previousrelease.PreviousRelease;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A live checkpoint stored with the events a catch-up acknowledged keeps its resume token where Occurrent 0.34 reads
 * it, so a 0.34 node resumes from the same position and ignores the evidence, see ADR 192.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReactorDurableAcknowledgedCheckpointPreviousReleaseMongoTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final String DATABASE = "reactoracknowledgedcheckpoint";

    // Reads the checkpoint the way a 0.34 node does when it resumes a subscription from storage
    private static final String READER = """
            import com.mongodb.reactivestreams.client.MongoClient;
            import org.occurrent.subscription.mongodb.spring.reactor.ReactorCheckpointStorage;
            import org.springframework.data.mongodb.core.ReactiveMongoTemplate;

            import java.time.Duration;

            public class Reader {
                public static Object run(Object... args) {
                    ReactiveMongoTemplate template = new ReactiveMongoTemplate((MongoClient) args[0], (String) args[1]);
                    var read = new ReactorCheckpointStorage(template, (String) args[2]).read("sub").block(Duration.ofSeconds(20));
                    return read.getClass().getSimpleName() + " " + read.asString();
                }
            }
            """;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static PreviousRelease.Driver reader;
    private static MongoClient mongoClient;
    private static String databaseName;

    @BeforeAll
    static void connect_and_compile_the_0_34_reader() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(DATABASE));
        mongoClient = MongoClients.create(connectionString);
        databaseName = requireNonNull(connectionString.getDatabase());
        reader = PreviousRelease.fromJarsIn(Path.of("target", "occurrent-0.34.0")).compile("Reader", READER);
    }

    @AfterAll
    static void disconnect() {
        mongoClient.close();
    }

    @Test
    void occurrent_0_34_reads_the_resume_token_of_a_checkpoint_stored_with_acknowledged_events() {
        // Given
        String checkpointCollectionName = "checkpoints-" + UUID.randomUUID();
        ReactorCheckpointStorage storage = new ReactorCheckpointStorage(new ReactiveMongoTemplate(mongoClient, databaseName), checkpointCollectionName);
        MongoResumeTokenCheckpoint resumeToken = new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("82ABCDEF")));
        AcknowledgedEvidence evidence = AcknowledgedEvidence.none(new Scope("sub", "stream", "events", "")).with(new Key("1", "urn:test"), 10);
        storage.save("sub", AcknowledgedCheckpoint.of(resumeToken, evidence)).block(TIMEOUT);

        // When
        Object readBy034 = reader.run(mongoClient, databaseName, checkpointCollectionName);

        // Then
        assertThat(readBy034).as("what 0.34 reads back").isEqualTo("MongoResumeTokenCheckpoint " + resumeToken.asString());
        Checkpoint readByThisRelease = requireNonNull(storage.read("sub").block(TIMEOUT));
        assertThat(AcknowledgedCheckpoint.evidenceOf(readByThisRelease)).as("what this release reads back").contains(evidence);
    }
}
