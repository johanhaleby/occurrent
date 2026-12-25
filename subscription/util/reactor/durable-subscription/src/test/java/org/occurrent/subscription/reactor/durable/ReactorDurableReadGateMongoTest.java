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
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

/**
 * A run of {@link ReactorMongoSubscriptionModel} under a durable model that replaces one a pause closed while
 * something the closed run started still runs: a checkpoint write of the durable model, or a call of the action that
 * a catch-up over the durable model made. The new run reads nothing until it ended, and the resume returns while it
 * runs. A resume at a given position stores that position, and its run reads nothing until it is stored.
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

    @Test
    void a_resume_at_a_later_checkpoint_stores_it_before_the_next_event() {
        // Given a paused subscription whose stored checkpoint is the one of e1, with e2 and e3 written while paused. A
        // second subscription shows where e2 is in the feed
        witness.letTheNextRunOn();
        Deliveries deliveries = subscribeRecordingDeliveries(ID);
        Deliveries observer = subscribeRecordingDeliveries("observer");
        writeAnEvent("e1");
        Checkpoint atE1 = checkpointStoredFor(deliveries, "e1");
        checkpointStoredFor(observer, "e1");
        durable.pauseSubscription(ID);
        writeAnEvent("e2");
        Checkpoint atE2 = checkpointStoredFor(observer, "e2");
        writeAnEvent("e3");
        assertThat(atE2.asString()).isNotEqualTo(atE1.asString());

        // When it is resumed at the checkpoint of e2
        deliveries.holdEveryCallFromNowOn();
        durable.resumeSubscription(ID, StartAt.checkpoint(atE2));

        // Then storage holds that checkpoint when the next event is delivered, with no further event written
        assertThat(deliveries.storedWhenCalledWith("e3")).isEqualTo(atE2.asString());
        assertThat(storedPosition(ID)).isEqualTo(atE2.asString());
    }

    @Test
    void a_resume_at_an_earlier_checkpoint_stores_it_before_the_next_event() {
        // Given a paused subscription whose stored checkpoint is the one of e3
        witness.letTheNextRunOn();
        Deliveries deliveries = subscribeRecordingDeliveries(ID);
        writeAnEvent("e1");
        Checkpoint atE1 = checkpointStoredFor(deliveries, "e1");
        writeAnEvent("e2");
        checkpointStoredFor(deliveries, "e2");
        writeAnEvent("e3");
        Checkpoint atE3 = checkpointStoredFor(deliveries, "e3");
        durable.pauseSubscription(ID);
        assertThat(storedPosition(ID)).isEqualTo(atE3.asString());

        // When it is resumed at the checkpoint of e1
        deliveries.forgetTheCallsSoFar();
        deliveries.holdEveryCallFromNowOn();
        durable.resumeSubscription(ID, StartAt.checkpoint(atE1));

        // Then storage holds that checkpoint when the first event after it is delivered again, before any new event
        assertThat(deliveries.storedWhenCalledWith("e2")).isEqualTo(atE1.asString());
        assertThat(storedPosition(ID)).isEqualTo(atE1.asString());
    }

    @Test
    void a_resumed_subscription_delivers_nothing_while_the_save_of_the_resume_position_is_held() {
        // Given a paused subscription whose stored checkpoint is the one of e2, and a storage that holds the next save
        witness.letTheNextRunOn();
        Deliveries deliveries = subscribeRecordingDeliveries(ID);
        writeAnEvent("e1");
        Checkpoint atE1 = checkpointStoredFor(deliveries, "e1");
        writeAnEvent("e2");
        Checkpoint atE2 = checkpointStoredFor(deliveries, "e2");
        durable.pauseSubscription(ID);
        deliveries.forgetTheCallsSoFar();
        storage.holdTheNextSave();

        // When it is resumed at the checkpoint of e1 and a new event is written
        durable.resumeSubscription(ID, StartAt.checkpoint(atE1));
        awaitLatch(storage.saveHeld, "The position the subscription was resumed at was not saved");
        writeAnEvent("e3");

        // Then the action isn't called while the save is held
        Awaitility.await("No call of the action while the save is held").during(Duration.ofSeconds(3)).atMost(DEADLINE).untilAsserted(() ->
                assertThat(deliveries.storedAtCall).isEmpty());
        assertThat(storedPosition(ID)).isEqualTo(atE2.asString());

        // And once the save ends, the events are delivered with the resume position stored before the first of them
        deliveries.holdEveryCallFromNowOn();
        storage.releaseTheHeldSave();
        assertThat(deliveries.storedWhenCalledWith("e2")).isEqualTo(atE1.asString());
    }

    @Test
    void a_resume_at_the_subscription_model_default_leaves_the_stored_checkpoint() {
        // Given a paused subscription whose stored checkpoint is the one of e1
        witness.letTheNextRunOn();
        Deliveries deliveries = subscribeRecordingDeliveries(ID);
        writeAnEvent("e1");
        Checkpoint atE1 = checkpointStoredFor(deliveries, "e1");
        durable.pauseSubscription(ID);

        // When it is resumed at the subscription model default, which for the MongoDB model is the moment of the call,
        // and e2 is written after it
        deliveries.forgetTheCallsSoFar();
        deliveries.holdEveryCallFromNowOn();
        durable.resumeSubscription(ID, StartAt.subscriptionModelDefault());
        writeAnEvent("e2");

        // Then storage still holds the checkpoint of e1 at the first call of the action. That call is for e2, or for e1
        // again when the change stream opens at a time that still covers it
        assertThat(deliveries.storedWhenFirstCalled()).isEqualTo(atE1.asString());
        assertThat(storedPosition(ID)).isEqualTo(atE1.asString());
    }

    @Test
    void a_resume_at_now_stores_the_present_position_before_the_next_event() {
        // Given a paused subscription whose stored checkpoint is the one of e1, with e2 and e3 written while paused
        witness.letTheNextRunOn();
        Deliveries deliveries = subscribeRecordingDeliveries(ID);
        writeAnEvent("e1");
        Checkpoint atE1 = checkpointStoredFor(deliveries, "e1");
        durable.pauseSubscription(ID);
        writeAnEvent("e2");
        writeAnEvent("e3");

        // When it is resumed at now, with every call held so no event's checkpoint is saved, since a run opening at the
        // present may deliver the last of the events again
        deliveries.holdEveryCallFromNowOn();
        durable.resumeSubscription(ID, StartAt.now());

        // Then storage holds another position than the one of e1, with no further event written
        Awaitility.await("The present position is stored").atMost(DEADLINE).untilAsserted(() ->
                assertThat(storedPosition(ID)).isNotEqualTo(atE1.asString()));
    }

    @Test
    void a_resume_at_now_whose_first_save_fails_stores_a_position_that_delivers_the_events_written_before_the_retried_save() {
        // Given a paused subscription, and a storage that holds the next save
        witness.letTheNextRunOn();
        Deliveries deliveries = subscribeRecordingDeliveries(ID);
        writeAnEvent("e1");
        Checkpoint atE1 = checkpointStoredFor(deliveries, "e1");
        durable.pauseSubscription(ID);
        storage.holdTheNextSave();

        // When it is resumed at now, events are written while the first save runs, and that save then fails
        deliveries.holdEveryCallFromNowOn();
        durable.resumeSubscription(ID, StartAt.now());
        awaitLatch(storage.saveHeld, "The position the subscription was resumed at was not saved");
        writeAnEvent("e2");
        writeAnEvent("e3");
        storage.failTheHeldSave();
        Awaitility.await("The retried save stores the position").atMost(DEADLINE).untilAsserted(() ->
                assertThat(storedPosition(ID)).isNotEqualTo(atE1.asString()));

        // Then a restart from the stored position delivers the events
        durable.shutdown();
        List<String> receivedAfterRestart = new CopyOnWriteArrayList<>();
        durable = new ReactorDurableSubscriptionModel(new ReactorMongoSubscriptionModel(template, "events", TimeRepresentation.RFC_3339_STRING),
                storage, new ReactorDurableSubscriptionModelConfig(1).neverSaveQuietPosition());
        durable.subscribe(ID, FILTER, StartAt.subscriptionModelDefault(), cloudEvent -> Mono.fromRunnable(() -> receivedAfterRestart.add(cloudEvent.getId())))
                .waitUntilStarted().block(STARTUP);
        Awaitility.await("The restarted subscription delivers the events").atMost(DEADLINE).untilAsserted(() ->
                assertThat(receivedAfterRestart).as("the events delivered after the restart").contains("e2", "e3"));
    }

    @Test
    void a_resume_whose_save_is_in_backoff_does_not_overwrite_the_position_of_a_later_resume() {
        // Given a paused subscription whose stored checkpoint is the one of e2, and a storage that fails every save of
        // the checkpoint of e3. A second subscription shows where e3 is in the feed
        witness.letTheNextRunOn();
        Deliveries deliveries = subscribeRecordingDeliveries(ID);
        Deliveries observer = subscribeRecordingDeliveries("observer");
        writeAnEvent("e1");
        Checkpoint atE1 = checkpointStoredFor(deliveries, "e1");
        checkpointStoredFor(observer, "e1");
        writeAnEvent("e2");
        checkpointStoredFor(deliveries, "e2");
        checkpointStoredFor(observer, "e2");
        durable.pauseSubscription(ID);
        writeAnEvent("e3");
        Checkpoint atE3 = checkpointStoredFor(observer, "e3");
        storage.failSavesOf(ID, atE3);
        deliveries.holdEveryCallFromNowOn();
        durable.resumeSubscription(ID, StartAt.checkpoint(atE3));
        awaitLatch(storage.saveFailed, "The save of the checkpoint of e3 did not fail");

        // When it is paused, resumed at the checkpoint of e1, and the storage then accepts every save again
        durable.pauseSubscription(ID);
        durable.resumeSubscription(ID, StartAt.checkpoint(atE1));
        Awaitility.await("The checkpoint of e1 is stored").atMost(DEADLINE).untilAsserted(() ->
                assertThat(storedPosition(ID)).isEqualTo(atE1.asString()));
        storage.acceptEverySave();

        // Then the checkpoint of e1 stays stored past the retry delay of the earlier resume
        Awaitility.await("The checkpoint of e1 stays stored").during(Duration.ofSeconds(5)).atMost(DEADLINE).untilAsserted(() ->
                assertThat(storedPosition(ID)).as("the stored position").isEqualTo(atE1.asString()));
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

    private Deliveries subscribeRecordingDeliveries(String subscriptionId) {
        Deliveries deliveries = new Deliveries(subscriptionId);
        durable.subscribe(subscriptionId, FILTER, StartAt.now(), cloudEvent -> deliveries.deliver(cloudEvent)).waitUntilStarted().block(STARTUP);
        return deliveries;
    }

    private String storedPosition(String subscriptionId) {
        return storage.read(subscriptionId).map(Checkpoint::asString).defaultIfEmpty("nothing").block(STARTUP);
    }

    // The checkpoint stored after the event. The save follows the call of the action, so it is the first position
    // that differs from the one stored at the call
    private Checkpoint checkpointStoredFor(Deliveries deliveries, String eventId) {
        String before = deliveries.storedWhenCalledWith(eventId);
        Awaitility.await("The checkpoint of " + eventId + " is stored").atMost(DEADLINE).untilAsserted(() ->
                assertThat(storedPosition(deliveries.subscriptionId)).isNotEqualTo(before));
        return requireNonNull(storage.read(deliveries.subscriptionId).block(STARTUP));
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

    // What storage held at each call of the action. A held call never ends, so no checkpoint is saved for its event
    private final class Deliveries {
        private final String subscriptionId;
        private final Map<String, String> storedAtCall = new ConcurrentHashMap<>();
        private final AtomicBoolean holdsCalls = new AtomicBoolean();

        private Deliveries(String subscriptionId) {
            this.subscriptionId = subscriptionId;
        }

        Mono<Void> deliver(CloudEvent cloudEvent) {
            return storage.read(subscriptionId).map(Checkpoint::asString).defaultIfEmpty("nothing")
                    .doOnNext(stored -> storedAtCall.put(cloudEvent.getId(), stored))
                    .then(Mono.defer(() -> holdsCalls.get() ? Mono.never() : Mono.empty()));
        }

        void holdEveryCallFromNowOn() {
            holdsCalls.set(true);
        }

        void forgetTheCallsSoFar() {
            storedAtCall.clear();
        }

        // Only while every call is held, so that there is no more than one call
        String storedWhenFirstCalled() {
            Awaitility.await("The action is called").atMost(DEADLINE).untilAsserted(() ->
                    assertThat(storedAtCall).isNotEmpty());
            return storedAtCall.values().iterator().next();
        }

        String storedWhenCalledWith(String eventId) {
            Awaitility.await("The action is called with " + eventId).atMost(DEADLINE).untilAsserted(() ->
                    assertThat(storedAtCall).containsKey(eventId));
            return storedAtCall.get(eventId);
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

    // Holds the next save once the test asks it to, until the test releases or fails it. Also fails every save of one
    // position of one subscription while the test asks it to
    private static final class HeldNextSave implements CheckpointStorage {
        private final CheckpointStorage delegate;
        private final AtomicBoolean holdsTheNextSave = new AtomicBoolean();
        private final Sinks.Empty<Void> heldSaveGoesOn = Sinks.empty();
        final CountDownLatch saveHeld = new CountDownLatch(1);
        private final AtomicReference<@Nullable String> failingSave = new AtomicReference<>();
        final CountDownLatch saveFailed = new CountDownLatch(1);

        HeldNextSave(CheckpointStorage delegate) {
            this.delegate = delegate;
        }

        void failTheHeldSave() {
            heldSaveGoesOn.tryEmitError(new IllegalStateException("The held save fails"));
        }

        void failSavesOf(String subscriptionId, Checkpoint checkpoint) {
            failingSave.set(subscriptionId + " " + checkpoint.asString());
        }

        void acceptEverySave() {
            failingSave.set(null);
        }

        private Mono<Checkpoint> failingOr(String subscriptionId, Checkpoint checkpoint, Mono<Checkpoint> save) {
            return Mono.defer(() -> {
                if (!(subscriptionId + " " + checkpoint.asString()).equals(failingSave.get())) {
                    return held(save);
                }
                saveFailed.countDown();
                return Mono.error(new IllegalStateException("The save of " + checkpoint.asString() + " fails"));
            });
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
            return failingOr(subscriptionId, checkpoint, delegate.save(subscriptionId, checkpoint));
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            return failingOr(subscriptionId, checkpoint, delegate.save(subscriptionId, checkpoint, condition));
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
