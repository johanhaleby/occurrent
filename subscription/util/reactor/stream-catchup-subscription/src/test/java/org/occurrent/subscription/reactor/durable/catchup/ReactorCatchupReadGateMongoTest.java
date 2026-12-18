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

package org.occurrent.subscription.reactor.durable.catchup;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.api.reactor.internal.ReadGates;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A run of {@link ReactorMongoSubscriptionModel} that replaces one a pause or a stop closed while the catch-up's call
 * of the action for it still ran. The new run reads nothing until that call ended, and the pause, the resume, the stop
 * and the start return while it runs.
 */
@Timeout(120)
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupReadGateMongoTest {
    private static final String ID = "x";
    private static final Duration STARTUP = Duration.ofSeconds(60);
    private static final Duration DEADLINE = Duration.ofSeconds(30);
    private static final StreamSubscriptionFilter FILTER = StreamSubscriptionFilter.filter(Filter.all());

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    @RegisterExtension
    OccurrentMongoFlush flush = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer, "catchupreadgate"));

    private final HeldAtTheNextRun witness = new HeldAtTheNextRun();
    private final AskedGate probe = new AskedGate();
    private final List<String> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch firstCallRuns = new CountDownLatch(1);
    private final Sinks.Empty<Void> firstCallEnds = Sinks.empty();
    private MongoClient mongoClient;
    private ReactiveMongoTemplate template;
    private String database;
    private ReactorStreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("catchupreadgate"));
        mongoClient = MongoClients.create(connectionString);
        database = requireNonNull(connectionString.getDatabase());
        template = new ReactiveMongoTemplate(mongoClient, database);
        ReactorMongoSubscriptionModel mongo = new ReactorMongoSubscriptionModel(template, "events", TimeRepresentation.RFC_3339_STRING);
        // Asked before the catch-up's gate, and the probe after it
        mongo.addReadGate(witness);
        catchup = new ReactorStreamCatchupSubscriptionModel(mongo, new NoReplay());
        mongo.addReadGate(probe);
    }

    @AfterEach
    void shutdown() {
        firstCallEnds.tryEmitEmpty();
        if (catchup != null) {
            catchup.shutdown();
        }
        mongoClient.close();
    }

    @Test
    void a_resume_while_the_paused_run_still_runs_the_action_reads_only_once_that_call_ended() {
        // Given a call of the action that still runs
        subscribeWithAHeldFirstCall();

        // When the subscription is paused and resumed
        CompletableFuture<Void> pausedAndResumed = CompletableFuture.runAsync(() -> {
            catchup.pauseSubscription(ID);
            catchup.resumeSubscription(ID);
        });

        // Then the new run reads nothing until the call ended, and goes on delivering after it
        thenTheNewRunWaitsForTheCall(pausedAndResumed);
    }

    @Test
    void a_start_after_a_stop_while_the_stopped_run_still_runs_the_action_reads_only_once_that_call_ended() {
        // Given a call of the action that still runs
        subscribeWithAHeldFirstCall();

        // When the model is stopped and started again with its subscriptions resumed
        CompletableFuture<Void> stoppedAndStarted = CompletableFuture.runAsync(() -> {
            catchup.stop();
            catchup.start(true);
        });

        // Then the new run reads nothing until the call ended, and goes on delivering after it
        thenTheNewRunWaitsForTheCall(stoppedAndStarted);
    }

    private void subscribeWithAHeldFirstCall() {
        AtomicBoolean first = new AtomicBoolean(true);
        catchup.subscribe(ID, FILTER, StartAt.now(), cloudEvent -> first.compareAndSet(true, false)
                ? firstCallEnds.asMono().doOnSubscribe(__ -> firstCallRuns.countDown())
                : Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(STARTUP);
        writeAnEvent("e1");
        awaitLatch(firstCallRuns, "The action was not called for e1");
    }

    private void thenTheNewRunWaitsForTheCall(CompletableFuture<Void> lifecycle) {
        awaitLatch(witness.nextRunAsked, "The new run did not reach its read gates");
        boolean lifecycleReturnedWhileTheCallRan = returnsWithin(lifecycle);
        // Lets the new run on to the gates after the witness, on this thread, so a gate that doesn't hold it asks the
        // probe before this returns
        witness.letTheNextRunOn();
        int probeAskedWhileTheCallRan = probe.asked.get();

        firstCallEnds.tryEmitEmpty();
        Awaitility.await("The probe is asked once the call ended").atMost(DEADLINE).untilAsserted(() ->
                assertThat(probe.asked).as("how many runs asked the probe").hasValue(2));
        writeAnEvent("e2");
        Awaitility.await("The new run delivers e2").atMost(DEADLINE).untilAsserted(() ->
                assertThat(received).as("the events the action got after the first call").contains("e2"));

        assertAll(
                () -> assertThat(lifecycleReturnedWhileTheCallRan).as("whether the lifecycle calls returned while the call ran").isTrue(),
                () -> assertThat(probeAskedWhileTheCallRan).as("how many runs asked the probe while the call ran").isEqualTo(1)
        );
    }

    private void writeAnEvent(String id) {
        ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, database));
        ReactorMongoEventStore eventStore = new ReactorMongoEventStore(template, new EventStoreConfig.Builder().eventStoreCollectionName("events")
                .transactionConfig(transactionManager).timeRepresentation(TimeRepresentation.RFC_3339_STRING).eventStoreCapabilities(STREAM).build());
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").withTime(OffsetDateTime.now()).build();
        eventStore.write("stream", WriteCondition.anyStreamVersion(), Flux.just(event)).block(STARTUP);
    }

    private static boolean returnsWithin(CompletableFuture<Void> future) {
        try {
            future.get(DEADLINE.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static void awaitLatch(CountDownLatch latch, String failure) {
        try {
            if (!latch.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError(failure);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    // Lets the first run of the id read, and holds the next one until the test lets it on
    private static final class HeldAtTheNextRun implements ReadGates.ReadGate {
        private final AtomicInteger asks = new AtomicInteger();
        private final Sinks.Empty<Void> nextRunGoesOn = Sinks.empty();
        final CountDownLatch nextRunAsked = new CountDownLatch(1);

        @Override
        public Mono<Void> beforeReading(String subscriptionId) {
            return Mono.defer(() -> {
                if (asks.incrementAndGet() == 1) {
                    return Mono.<Void>empty();
                }
                nextRunAsked.countDown();
                return nextRunGoesOn.asMono();
            });
        }

        void letTheNextRunOn() {
            nextRunGoesOn.tryEmitEmpty();
        }
    }

    private static final class AskedGate implements ReadGates.ReadGate {
        final AtomicInteger asked = new AtomicInteger();

        @Override
        public Mono<Void> beforeReading(String subscriptionId) {
            return Mono.fromRunnable(asked::incrementAndGet);
        }
    }

    // A subscribe at StartAt.now() goes straight to live, so nothing is replayed
    private static final class NoReplay implements UnscopedPositionOrderedReader {
        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Flux.error(new AssertionError("Nothing is replayed"));
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.just(0L);
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }
}
