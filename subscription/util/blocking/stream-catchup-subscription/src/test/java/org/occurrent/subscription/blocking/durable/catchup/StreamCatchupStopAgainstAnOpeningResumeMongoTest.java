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

package org.occurrent.subscription.blocking.durable.catchup;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.cloudevents.CloudEvent;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.mongodb.nativedriver.EventStoreConfig;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.subscription.blocking.durable.catchup.HookedSubscriptionModel.awaitLatch;

/**
 * Over a {@link NativeMongoSubscriptionModel}, a resume of x that a {@code stop()} overtook while it opened x under its
 * claim alone neither resumes x in the native model nor starts it again, so no handler of x runs after the stop.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupStopAgainstAnOpeningResumeMongoTest {

    private static final URI SOURCE = URI.create("urn:test");
    private static final Duration QUIET = Duration.ofSeconds(1);

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final CountDownLatch resumeOfXHeld = new CountDownLatch(1);
    private final CountDownLatch resumeOfXReleased = new CountDownLatch(1);
    private final AtomicBoolean armed = new AtomicBoolean();
    private final AtomicBoolean asked = new AtomicBoolean();
    private final List<String> received = new CopyOnWriteArrayList<>();

    private MongoClient mongoClient;
    private MongoEventStore eventStore;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private ExecutorService executor;
    private NativeMongoSubscriptionModel liveDelegate;
    private StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        mongoClient = MongoClients.create(connectionString);
        String databaseName = requireNonNull(connectionString.getDatabase());
        String collectionName = requireNonNull(connectionString.getCollection());
        MongoDatabase database = mongoClient.getDatabase(databaseName);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM)
                .build();
        eventStore = new MongoEventStore(mongoClient, databaseName, collectionName, eventStoreConfig);
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), SOURCE).idMapper(DomainEvent::eventId).build();
        executor = Executors.newCachedThreadPool();
        liveDelegate = new NativeMongoSubscriptionModel(database, collectionName, TimeRepresentation.RFC_3339_STRING, executor);
        catchup = new StreamCatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void shutdown() {
        resumeOfXReleased.countDown();
        if (catchup != null) {
            catchup.shutdown();
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        if (mongoClient != null) {
            mongoClient.close();
        }
    }

    @Test
    void a_stop_that_returns_while_a_resume_of_x_is_held_before_the_native_model_resumes_x_leaves_x_paused_and_the_native_model_stopped_and_a_later_start_runs_x() throws Exception {
        // Given x that went live and is held paused, whose StartAt.dynamic function the next resume of x asks under the claim of x before it resumes the native model
        String x = UUID.randomUUID().toString();
        catchup.subscribe(x, StartAt.dynamic(() -> {
            if (armed.get() && asked.compareAndSet(false, true)) {
                resumeOfXHeld.countDown();
                awaitLatch(resumeOfXReleased);
            }
            return StartAt.now();
        }), event -> received.add(nameOf(event))).waitUntilStarted();
        catchup.pauseSubscription(x);
        armed.set(true);
        CompletableFuture<?> resume = CompletableFuture.runAsync(() -> catchup.resumeSubscription(x), daemonExecutor("resume-of-x"));
        assertThat(resumeOfXHeld.await(10, SECONDS)).as("whether the resume of x asked the function of x").isTrue();

        // When a stop returns while the resume is held, and the resume is then released
        CompletableFuture.runAsync(catchup::stop, daemonExecutor("stop-of-the-model")).get(10, SECONDS);
        resumeOfXReleased.countDown();
        resume.get(30, SECONDS);
        append("afterTheStop");

        // Then no handler of x runs, x stays paused, and neither the catch-up model nor the native model runs
        try {
            await().during(QUIET).atMost(QUIET.multipliedBy(4)).until(received::isEmpty);
        } catch (ConditionTimeoutException ignored) {
            // The assertion below says what x received
        }
        assertThat(received).as("what x received after the stop and the released resume").isEmpty();
        assertThat(catchup.isRunning()).as("whether the catch-up model runs after the stop and the released resume").isFalse();
        assertThat(liveDelegate.isRunning()).as("whether the native model runs after the stop and the released resume").isFalse();
        assertThat(catchup.isPaused(x)).as("whether x is paused after the stop and the released resume").isTrue();

        // And a later start(true) runs x, which gets an event written after it
        CompletableFuture.runAsync(() -> catchup.start(true), daemonExecutor("start-of-the-model")).get(30, SECONDS);
        append("afterTheStart");
        await("x receives the event written after the later start(true)").atMost(10, SECONDS)
                .untilAsserted(() -> assertThat(received).contains("afterTheStart"));
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private String nameOf(CloudEvent cloudEvent) {
        return ((NameDefined) cloudEventConverter.toDomainEvent(cloudEvent)).name();
    }

    private void append(String name) {
        DomainEvent event = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.of(2026, 1, 1, 0, 0), "name", name);
        eventStore.write(UUID.randomUUID().toString(), cloudEventConverter.toCloudEvents(List.of(event)));
    }
}
