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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.Disposable;
import reactor.test.StepVerifier;

import java.time.Duration;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A fail point makes the {@code hostInfo} that {@code globalCheckpoint} sends, or the probe of {@code canResumeFrom},
 * fail the way an election or a refused command does.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoSubscriptionModelGlobalCheckpointTransientFailureTest {

    private static final String SUBSCRIBER_APPLICATION_NAME = "global-checkpoint-subscriber";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Duration BACKOFF = Duration.ofMillis(500);
    private static final int NOT_WRITABLE_PRIMARY = 10107;
    private static final int UNAUTHORIZED = 13;

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    private MongoClient adminClient;
    private MongoClient subscriberClient;
    private CommandLog commands;
    private ReactorMongoSubscriptionModel subscriptionModel;

    @BeforeEach
    void createModel() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".globalcheckpointtransient");
        String database = requireNonNull(connectionString.getDatabase());
        commands = new CommandLog();
        adminClient = MongoClients.create(connectionString);
        subscriberClient = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connectionString)
                .applicationName(SUBSCRIBER_APPLICATION_NAME).addCommandListener(commands).build());
        subscriptionModel = new ReactorMongoSubscriptionModel(new ReactiveMongoTemplate(subscriberClient, database), "events", TimeRepresentation.RFC_3339_STRING,
                ReactorMongoSubscriptionModelConfig.withConfig().backoff(BACKOFF, BACKOFF));
    }

    @AfterEach
    void close() {
        FailPoint.off(adminClient);
        subscriberClient.close();
        adminClient.close();
    }

    @Test
    void globalCheckpoint_asks_again_after_a_primary_that_stepped_down_failed_hostInfo_and_emits_an_operation_time_checkpoint() {
        FailPoint.failNext(adminClient, SUBSCRIBER_APPLICATION_NAME, "hostInfo", new Document("errorCode", NOT_WRITABLE_PRIMARY));

        Checkpoint checkpoint = subscriptionModel.globalCheckpoint().block(TIMEOUT);

        assertThat(checkpoint).isInstanceOf(MongoOperationTimeCheckpoint.class);
        assertThat(commands.named("hostInfo")).as("hostInfo sent").hasSize(2);
        assertThat(commands.failed("hostInfo")).as("hostInfo the server failed").hasSize(1);
    }

    @Test
    void globalCheckpoint_completes_empty_without_asking_again_when_the_server_refuses_hostInfo() {
        // A refused hostInfo is what a shared Atlas cluster answers, and it stays refused, so empty is the contract's answer and not a failure
        FailPoint.failNext(adminClient, SUBSCRIBER_APPLICATION_NAME, "hostInfo", new Document("errorCode", UNAUTHORIZED));

        StepVerifier.create(subscriptionModel.globalCheckpoint()).expectComplete().verify(TIMEOUT);

        assertThat(commands.named("hostInfo")).as("hostInfo sent").hasSize(1);
    }

    @Test
    void globalCheckpoint_stops_asking_when_the_subscriber_cancels_during_the_backoff() throws InterruptedException {
        FailPoint.failing(adminClient, SUBSCRIBER_APPLICATION_NAME, "hostInfo", "alwaysOn", new Document("errorCode", NOT_WRITABLE_PRIMARY));

        Disposable subscription = subscriptionModel.globalCheckpoint().subscribe(checkpoint -> { }, error -> { });
        await().atMost(TIMEOUT).until(() -> commands.failed("hostInfo").size() == 1);
        subscription.dispose();
        int sentWhenCancelled = commands.named("hostInfo").size();

        // Three backoffs, so an ask that went on would have been sent again by now
        Thread.sleep(BACKOFF.multipliedBy(3).toMillis());
        assertThat(commands.named("hostInfo")).as("hostInfo sent").hasSize(sentWhenCancelled);
    }

    @Test
    void canResumeFrom_stops_asking_when_the_subscriber_cancels_during_the_backoff() throws InterruptedException {
        Checkpoint checkpoint = requireNonNull(subscriptionModel.globalCheckpoint().block(TIMEOUT));
        FailPoint.failing(adminClient, SUBSCRIBER_APPLICATION_NAME, "aggregate", "alwaysOn", new Document("errorCode", NOT_WRITABLE_PRIMARY));

        Disposable subscription = subscriptionModel.canResumeFrom(checkpoint).subscribe(canResume -> { }, error -> { });
        await().atMost(TIMEOUT).until(() -> commands.failed("aggregate").size() == 1);
        subscription.dispose();
        int sentWhenCancelled = commands.changeStreamsOpened().size();

        Thread.sleep(BACKOFF.multipliedBy(3).toMillis());
        assertThat(commands.changeStreamsOpened()).as("probes sent").hasSize(sentWhenCancelled);
    }
}
