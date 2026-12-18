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
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.Awaitility;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.internal.ReadGates;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.occurrent.subscription.mongodb.spring.reactor.ReactorMongoSubscriptionModel;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModel;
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
 * A run of {@link ReactorMongoSubscriptionModel} under a durable model that replaces one a pause closed while
 * something the closed run started still runs: a checkpoint write of the durable model, or a call of the action that
 * a catch-up over the durable model made. The new run reads nothing until it ended, and the resume returns while it
 * runs.
 */
@Timeout(120)
@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableReadGateMongoTest {
    private static final String ID = "x";
    private static final Duration STARTUP = Duration.ofSeconds(60);
    private static final Duration DEADLINE = Duration.ofSeconds(30);
    private static final StreamSubscriptionFilter FILTER = StreamSubscriptionFilter.filter(Filter.all());

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    @RegisterExtension
    OccurrentMongoFlush flush = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer, "durablereadgate"));

    private final HeldAtTheNextRun witness = new HeldAtTheNextRun();
    private final AskedGate probe = new AskedGate();
    private final HeldNextSave storage = new HeldNextSave(new InMemoryCheckpointStorage());
    private final List<String> received = new CopyOnWriteArrayList<>();
    private MongoClient mongoClient;
    private ReactiveMongoTemplate template;
    private String database;
    private ReactorMongoSubscriptionModel mongo;
    private ReactorDurableSubscriptionModel durable;
    private @Nullable ReactorStreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl("durablereadgate"));
        mongoClient = MongoClients.create(connectionString);
        database = requireNonNull(connectionString.getDatabase());
        template = new ReactiveMongoTemplate(mongoClient, database);
        mongo = new ReactorMongoSubscriptionModel(template, "events", TimeRepresentation.RFC_3339_STRING);
        // Asked before the gates of the models built on top, and the probe after them
        mongo.addReadGate(witness);
        durable = new ReactorDurableSubscriptionModel(mongo, storage, new ReactorDurableSubscriptionModelConfig(1).neverSaveQuietPosition());
    }

    @AfterEach
    void shutdown() {
        storage.releaseTheHeldSave();
        if (catchup != null) {
            catchup.shutdown();
        }
        durable.shutdown();
        mongoClient.close();
    }

    @Test
    void a_resume_while_a_checkpoint_write_of_the_paused_run_is_in_flight_reads_only_once_that_write_ended() {
        // Given a checkpoint write of an event that is held
        mongo.addReadGate(probe);
        durable.subscribe(ID, FILTER, StartAt.now(), cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(STARTUP);
        storage.holdTheNextSave();
        writeAnEvent("e1");
        awaitLatch(storage.saveHeld, "The checkpoint of e1 was not saved");

        // When the subscription is paused and resumed
        CompletableFuture<Void> pausedAndResumed = CompletableFuture.runAsync(() -> {
            durable.pauseSubscription(ID);
            durable.resumeSubscription(ID);
        });

        // Then the new run reads nothing until the write ended, and goes on delivering after it
        thenTheNewRunWaitsUntil(pausedAndResumed, storage::releaseTheHeldSave);
    }

    @Test
    void a_resume_through_a_catch_up_over_the_durable_model_while_the_paused_run_still_runs_the_action_reads_only_once_that_call_ended() {
        // Given a call of the action, through a catch-up over the durable model, that still runs
        catchup = new ReactorStreamCatchupSubscriptionModel(durable, new NoReplay());
        mongo.addReadGate(probe);
        CountDownLatch firstCallRuns = new CountDownLatch(1);
        Sinks.Empty<Void> firstCallEnds = Sinks.empty();
        AtomicBoolean first = new AtomicBoolean(true);
        catchup.subscribe(ID, FILTER, StartAt.now(), cloudEvent -> first.compareAndSet(true, false)
                ? firstCallEnds.asMono().doOnSubscribe(__ -> firstCallRuns.countDown())
                : Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(STARTUP);
        writeAnEvent("e1");
        awaitLatch(firstCallRuns, "The action was not called for e1");

        // When the subscription is paused and resumed
        CompletableFuture<Void> pausedAndResumed = CompletableFuture.runAsync(() -> {
            catchup.pauseSubscription(ID);
            catchup.resumeSubscription(ID);
        });

        // Then the new run reads nothing until the call ended, and goes on delivering after it
        thenTheNewRunWaitsUntil(pausedAndResumed, firstCallEnds::tryEmitEmpty);
    }

    private void thenTheNewRunWaitsUntil(CompletableFuture<Void> lifecycle, Runnable whatTheRunWaitsForEnds) {
        awaitLatch(witness.nextRunAsked, "The new run did not reach its read gates");
        boolean lifecycleReturnedWhileItRan = returnsWithin(lifecycle);
        // Lets the new run on to the gates after the witness, on this thread, so a gate that doesn't hold it asks the
        // probe before this returns
        witness.letTheNextRunOn();
        int probeAskedWhileItRan = probe.asked.get();

        whatTheRunWaitsForEnds.run();
        Awaitility.await("The probe is asked once what the run waits for ended").atMost(DEADLINE).untilAsserted(() ->
                assertThat(probe.asked).as("how many runs asked the probe").hasValue(2));
        writeAnEvent("e2");
        Awaitility.await("The new run delivers e2").atMost(DEADLINE).untilAsserted(() ->
                assertThat(received).as("the events the action got").contains("e2"));

        assertAll(
                () -> assertThat(lifecycleReturnedWhileItRan).as("whether the pause and the resume returned while what the run waits for ran").isTrue(),
                () -> assertThat(probeAskedWhileItRan).as("how many runs asked the probe while what the run waits for ran").isEqualTo(1)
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

    // Holds the next save once the test asks it to, until the test releases it
    private static final class HeldNextSave implements CheckpointStorage {
        private final CheckpointStorage delegate;
        private final AtomicBoolean holdsTheNextSave = new AtomicBoolean();
        private final Sinks.Empty<Void> heldSaveGoesOn = Sinks.empty();
        final CountDownLatch saveHeld = new CountDownLatch(1);

        HeldNextSave(CheckpointStorage delegate) {
            this.delegate = delegate;
        }

        void holdTheNextSave() {
            holdsTheNextSave.set(true);
        }

        void releaseTheHeldSave() {
            heldSaveGoesOn.tryEmitEmpty();
        }

        private Mono<Checkpoint> held(Mono<Checkpoint> save) {
            return Mono.defer(() -> {
                if (!holdsTheNextSave.compareAndSet(true, false)) {
                    return save;
                }
                saveHeld.countDown();
                return heldSaveGoesOn.asMono().then(save);
            });
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return delegate.read(subscriptionId);
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint) {
            return held(delegate.save(subscriptionId, checkpoint));
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            return held(delegate.save(subscriptionId, checkpoint, condition));
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return delegate.evaluatesWriteConditions();
        }

        @Override
        public boolean evaluatesWriteConditionsFor(String subscriptionId) {
            return delegate.evaluatesWriteConditionsFor(subscriptionId);
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return delegate.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return delegate.delete(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
            return delegate.delete(subscriptionId, condition);
        }

        @Override
        public boolean evaluatesDeleteConditions() {
            return delegate.evaluatesDeleteConditions();
        }

        @Override
        public Mono<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
            return delegate.resolveFirstCheckpointRace(subscriptionId, candidate);
        }
    }

    // A subscribe at StartAt.now() goes straight to live, so nothing is replayed
    private static final class NoReplay implements PositionOrderedReader, CatchupReads {
        @Override
        public Mono<CatchupReadScope> openCatchupReadScope(@Nullable String notBefore) {
            return CatchupReads.unscoped(this).openCatchupReadScope(notBefore);
        }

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
