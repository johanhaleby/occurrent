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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A position write that one generation of a subscription started can still reach the store after the next generation
 * of the id started. The next generation's writes wait for it, so the older position never replaces one the next
 * generation stores, see ADR 192. Reading the stored position doesn't wait for it, so a subscribe after a cancel can
 * start from the position before that write and deliver the events after it again, as ADR 59 allows.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelEarlierGenerationWriteTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String SUBSCRIPTION_ID = "sub";
    private static final StringBasedCheckpoint STARTS_AT = new StringBasedCheckpoint("event-0");
    private static final Comparator<String> BY_POSITION = Comparator.comparingInt(position -> Integer.parseInt(position.substring("event-".length())));

    @Test
    void a_resumed_subscription_stores_nothing_until_the_write_of_the_paused_one_ended() throws InterruptedException {
        nextGenerationWaitsForTheWriteOfTheFirst(ReactorDurableSubscriptionModelEarlierGenerationWriteTest::pauseAndResume);
    }

    @Test
    void a_subscription_started_again_stores_nothing_until_the_write_of_the_stopped_one_ended() throws InterruptedException {
        nextGenerationWaitsForTheWriteOfTheFirst(ReactorDurableSubscriptionModelEarlierGenerationWriteTest::stopAndStart);
    }

    @Test
    void a_resumed_subscription_that_delivered_past_the_held_write_of_the_paused_one_never_stores_an_older_position() throws InterruptedException {
        nextGenerationDeliveringPastTheHeldWriteNeverStoresAnOlderPosition(ReactorDurableSubscriptionModelEarlierGenerationWriteTest::pauseAndResume, false);
    }

    @Test
    void a_subscription_started_again_that_delivered_past_the_held_write_of_the_stopped_one_never_stores_an_older_position() throws InterruptedException {
        nextGenerationDeliveringPastTheHeldWriteNeverStoresAnOlderPosition(ReactorDurableSubscriptionModelEarlierGenerationWriteTest::stopAndStart, false);
    }

    @Test
    void a_resumed_subscription_that_delivered_past_a_held_write_at_the_same_version_never_stores_an_older_position() throws InterruptedException {
        nextGenerationDeliveringPastTheHeldWriteNeverStoresAnOlderPosition(ReactorDurableSubscriptionModelEarlierGenerationWriteTest::pauseAndResume, true);
    }

    @Test
    void a_subscription_started_again_that_delivered_past_a_held_write_at_the_same_version_never_stores_an_older_position() throws InterruptedException {
        nextGenerationDeliveringPastTheHeldWriteNeverStoresAnOlderPosition(ReactorDurableSubscriptionModelEarlierGenerationWriteTest::stopAndStart, true);
    }

    @Test
    void a_subscribe_after_a_cancel_that_read_while_the_write_of_the_cancelled_one_was_held_starts_from_the_older_position_and_loses_no_event() throws InterruptedException {
        // Given
        RecordingSubscriptionModel wrapped = new RecordingSubscriptionModel("global");
        Sinks.Many<CloudEvent> nextGeneration = Sinks.many().unicast().onBackpressureBuffer();
        CountDownLatch nextGenerationAsksForEvents = new CountDownLatch(1);
        wrapped.events = generations(
                Flux.just(eventAt(1), eventAt(2)).concatWith(Flux.never()),
                nextGeneration.asFlux().doOnRequest(__ -> nextGenerationAsksForEvents.countDown()));
        HoldingStorage storage = new HoldingStorage("event-2");
        storage.save(SUBSCRIPTION_ID, STARTS_AT).block(TIMEOUT);
        List<String> delivered = new CopyOnWriteArrayList<>();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage, new ReactorDurableSubscriptionModelConfig(1));
        try {
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recordingIn(delivered)).waitUntilStarted(TIMEOUT).block();
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the cancelled generation's write of event-2 has reached the storage").isTrue();

            // When
            model.cancelSubscription(SUBSCRIPTION_ID);
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recordingIn(delivered));
            assertThat(storage.readWhileHeld.await(5, TimeUnit.SECONDS)).as("storage was read while event-2 was being written").isTrue();
            storage.release.countDown();
            assertThat(nextGenerationAsksForEvents.await(5, TimeUnit.SECONDS)).as("the next generation asks the wrapped model for events").isTrue();
            nextGeneration.tryEmitNext(eventAt(2));
            nextGeneration.tryEmitNext(eventAt(3));

            // Then
            await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(storage.storedAfterEachSave).as("positions stored, after each save").contains("event-3"));
            assertThat(startedAt(wrapped)).as("where the wrapped model was asked to start each generation").containsExactly("event-0", "event-1");
            assertThat(delivered).as("events delivered by both generations").contains("1", "2", "3");
            assertThat(storage.storedAfterEachSave).as("positions stored, after each save")
                    .isSortedAccordingTo(BY_POSITION)
                    .last().isEqualTo("event-3");
        } finally {
            storage.release.countDown();
            model.shutdown();
        }
    }

    private static void pauseAndResume(ReactorDurableSubscriptionModel model) {
        model.pauseSubscription(SUBSCRIPTION_ID);
        model.resumeSubscription(SUBSCRIPTION_ID);
    }

    private static void stopAndStart(ReactorDurableSubscriptionModel model) {
        model.stop();
        model.start(true);
    }

    private static void nextGenerationWaitsForTheWriteOfTheFirst(Consumer<ReactorDurableSubscriptionModel> startAgain) throws InterruptedException {
        // Given
        RecordingSubscriptionModel wrapped = new RecordingSubscriptionModel("global");
        Sinks.Many<CloudEvent> nextGeneration = Sinks.many().unicast().onBackpressureBuffer();
        CountDownLatch nextGenerationAsksForEvents = new CountDownLatch(1);
        wrapped.events = generations(
                Flux.just(eventAt(1)).concatWith(Flux.never()),
                nextGeneration.asFlux().doOnRequest(__ -> nextGenerationAsksForEvents.countDown()));
        HoldingStorage storage = new HoldingStorage("event-1");
        storage.save(SUBSCRIPTION_ID, STARTS_AT).block(TIMEOUT);
        List<String> delivered = new CopyOnWriteArrayList<>();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage, new ReactorDurableSubscriptionModelConfig(1));
        try {
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recordingIn(delivered)).waitUntilStarted(TIMEOUT).block();
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the first generation's write of event-1 has reached the storage").isTrue();
            storage.calls.clear();

            // When
            startAgain.accept(model);
            assertThat(nextGenerationAsksForEvents.await(5, TimeUnit.SECONDS)).as("the next generation asks the wrapped model for events").isTrue();
            nextGeneration.tryEmitNext(eventAt(2));

            // Then
            assertThat(delivered).as("events delivered, the last on this thread before the next generation saves it").containsExactly("1", "2");
            assertThat(storage.calls).as("what the next generation asked the storage while event-1 was being written").noneMatch(call -> call.startsWith("save"));
            storage.release.countDown();
            await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(storage.read(SUBSCRIPTION_ID).map(Checkpoint::asString).block(TIMEOUT)).as("the stored position").isEqualTo("event-2"));
            assertThat(storage.calls).as("the storage writes after event-1 was released").filteredOn(call -> call.contains("save")).startsWith("ended save event-1").contains("save event-2");
        } finally {
            storage.release.countDown();
            model.shutdown();
        }
    }

    // The next generation starts after the position of the held write, and stores the events after it. With
    // atTheSameVersion, a subscribe takes over the delete of a cancel first, so both generations write with the same
    // version and the storage's version check lets the held write through whenever it arrives.
    private static void nextGenerationDeliveringPastTheHeldWriteNeverStoresAnOlderPosition(Consumer<ReactorDurableSubscriptionModel> startAgain, boolean atTheSameVersion)
            throws InterruptedException {
        // Given
        RecordingSubscriptionModel wrapped = new RecordingSubscriptionModel("global");
        Sinks.Many<CloudEvent> nextGeneration = Sinks.many().unicast().onBackpressureBuffer();
        CountDownLatch nextGenerationAsksForEvents = new CountDownLatch(1);
        Flux<CloudEvent> firstGeneration = Flux.just(eventAt(1), eventAt(2)).concatWith(Flux.never());
        Flux<CloudEvent> secondGeneration = nextGeneration.asFlux().doOnRequest(__ -> nextGenerationAsksForEvents.countDown());
        wrapped.events = atTheSameVersion ? generations(Flux.never(), firstGeneration, secondGeneration) : generations(firstGeneration, secondGeneration);
        HoldingStorage storage = new HoldingStorage("event-2");
        storage.save(SUBSCRIPTION_ID, STARTS_AT).block(TIMEOUT);
        List<String> delivered = new CopyOnWriteArrayList<>();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage, new ReactorDurableSubscriptionModelConfig(1));
        CountDownLatch releaseDelete = new CountDownLatch(1);
        try {
            if (atTheSameVersion) {
                model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recordingIn(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
                storage.deleteGate = releaseDelete;
                model.cancelSubscription(SUBSCRIPTION_ID);
                assertThat(storage.deleteEntered.await(5, TimeUnit.SECONDS)).as("the delete of the cancel has reached the storage").isTrue();
            }
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), recordingIn(delivered)).waitUntilStarted(TIMEOUT).block();
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the first generation's write of event-2 has reached the storage").isTrue();

            // When
            startAgain.accept(model);
            assertThat(nextGenerationAsksForEvents.await(5, TimeUnit.SECONDS)).as("the next generation asks the wrapped model for events").isTrue();
            nextGeneration.tryEmitNext(eventAt(3));
            nextGeneration.tryEmitNext(eventAt(4));
            storage.release.countDown();

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(storage.heldWriteEnded.getCount()).as("the first generation's write of event-2 has ended").isZero();
                assertThat(storage.storedAfterEachSave).as("positions stored, after each save").contains("event-4");
            });
            assertThat(startedAt(wrapped)).as("where the wrapped model was asked to start each generation").last().isEqualTo("event-2");
            assertThat(storage.conditionsOfTheWritesOf("event-2", "event-3", "event-4")).as("conditions of the held write and of the next generation's writes")
                    .hasSize(3)
                    .hasOnlyElementsOfType(atTheSameVersion ? CheckpointWriteCondition.NotOlderThan.class : CheckpointWriteCondition.Any.class)
                    .containsOnly(storage.conditionsOfTheWritesOf("event-2").getFirst());
            assertThat(delivered).as("events delivered by both generations").contains("1", "2", "3", "4");
            assertThat(storage.storedAfterEachSave).as("positions stored, after each save")
                    .isSortedAccordingTo(BY_POSITION)
                    .last().isEqualTo("event-4");
        } finally {
            storage.release.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    // Each subscribe to the wrapped model gets the next of these, and nothing once they are used up
    @SafeVarargs
    private static Flux<CloudEvent> generations(Flux<CloudEvent>... events) {
        Queue<Flux<CloudEvent>> left = new ConcurrentLinkedQueue<>(List.of(events));
        return Flux.defer(() -> Objects.requireNonNullElse(left.poll(), Flux.never()));
    }

    private static Function<CloudEvent, Mono<Void>> recordingIn(List<String> delivered) {
        return event -> Mono.fromRunnable(() -> delivered.add(event.getId()));
    }

    private static List<String> startedAt(RecordingSubscriptionModel wrapped) {
        return wrapped.startedAt.stream().map(startAt -> ((StartAt.StartAtCheckpoint) startAt).checkpoint.asString()).toList();
    }

    private static CloudEvent eventAt(int position) {
        CloudEvent event = CloudEventBuilder.v1().withId(String.valueOf(position)).withSource(URI.create("urn:test")).withType("Something").build();
        return new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint("event-" + position));
    }

    private record Write(String position, CheckpointWriteCondition condition) {
    }

    // Holds the first save of one position on a thread of its own until released, and records every call after that,
    // the condition of every write, and what it holds after each save that succeeded, in the order they succeeded. A
    // conditional delete is held as well while deleteGate is set.
    private static final class HoldingStorage implements CheckpointStorage {
        private final InMemoryCheckpointStorage backing = new InMemoryCheckpointStorage();
        private final String held;
        private final AtomicBoolean heldSaveStarted = new AtomicBoolean();
        private final CountDownLatch saveEntered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch heldWriteEnded = new CountDownLatch(1);
        private final CountDownLatch readWhileHeld = new CountDownLatch(1);
        private final CountDownLatch deleteEntered = new CountDownLatch(1);
        private volatile @Nullable CountDownLatch deleteGate;
        private final List<String> calls = new CopyOnWriteArrayList<>();
        private final List<Write> writes = new CopyOnWriteArrayList<>();
        private final List<String> storedAfterEachSave = new CopyOnWriteArrayList<>();
        private final Object saving = new Object();

        private HoldingStorage(String held) {
            this.held = held;
        }

        private List<CheckpointWriteCondition> conditionsOfTheWritesOf(String... positions) {
            List<String> of = List.of(positions);
            return writes.stream().filter(write -> of.contains(write.position())).map(Write::condition).toList();
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return Mono.defer(() -> {
                calls.add("read");
                boolean whileHeld = saveEntered.getCount() == 0 && release.getCount() == 1;
                return backing.read(subscriptionId).doOnNext(__ -> {
                    if (whileHeld) {
                        readWhileHeld.countDown();
                    }
                });
            });
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            String position = checkpoint.asString();
            if (!position.equals(held) || !heldSaveStarted.compareAndSet(false, true)) {
                return Mono.defer(() -> {
                    calls.add("save " + position);
                    writes.add(new Write(position, condition));
                    return saveAndRecord(subscriptionId, checkpoint, condition);
                });
            }
            return Mono.defer(() -> {
                writes.add(new Write(position, condition));
                saveEntered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return Mono.<Checkpoint>error(e);
                }
                return saveAndRecord(subscriptionId, checkpoint, condition).doOnSuccess(__ -> calls.add("ended save " + position));
            }).doFinally(__ -> heldWriteEnded.countDown()).subscribeOn(Schedulers.boundedElastic());
        }

        // The save and the read after it under one lock, so a save of another thread cannot run between them
        private Mono<Checkpoint> saveAndRecord(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            synchronized (saving) {
                final @Nullable Checkpoint saved;
                try {
                    saved = backing.save(subscriptionId, checkpoint, condition).block();
                } catch (RuntimeException e) {
                    return Mono.error(Exceptions.unwrap(e));
                }
                storedAfterEachSave.add(Objects.requireNonNull(backing.read(subscriptionId).block()).asString());
                return Mono.justOrEmpty(saved);
            }
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return backing.evaluatesWriteConditions();
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return backing.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return backing.delete(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
            @Nullable CountDownLatch gate = deleteGate;
            if (gate == null) {
                return backing.delete(subscriptionId, condition);
            }
            deleteGate = null;
            return Mono.defer(() -> {
                deleteEntered.countDown();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return Mono.<Void>error(e);
                }
                return backing.delete(subscriptionId, condition);
            }).subscribeOn(Schedulers.boundedElastic());
        }

        @Override
        public boolean evaluatesDeleteConditions() {
            return backing.evaluatesDeleteConditions();
        }
    }
}
