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
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A position write that one generation of a subscription started can still reach the store after the subscription was
 * paused and resumed, or the model stopped and started. The next generation waits for it, so the older position never
 * replaces the one the next generation stores, see ADR 192.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelEarlierGenerationWriteTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String SUBSCRIPTION_ID = "sub";
    private static final StringBasedCheckpoint STARTS_AT = new StringBasedCheckpoint("starts-at");

    @Test
    void a_resumed_subscription_stores_nothing_until_the_write_of_the_paused_one_ended() throws InterruptedException {
        nextGenerationWaitsForTheWriteOfTheFirst(model -> {
            model.pauseSubscription(SUBSCRIPTION_ID);
            model.resumeSubscription(SUBSCRIPTION_ID);
        });
    }

    @Test
    void a_subscription_started_again_stores_nothing_until_the_write_of_the_stopped_one_ended() throws InterruptedException {
        nextGenerationWaitsForTheWriteOfTheFirst(model -> {
            model.stop();
            model.start(true);
        });
    }

    private static void nextGenerationWaitsForTheWriteOfTheFirst(Consumer<ReactorDurableSubscriptionModel> startAgain) throws InterruptedException {
        // Given
        RecordingSubscriptionModel wrapped = new RecordingSubscriptionModel("global");
        AtomicInteger generations = new AtomicInteger();
        wrapped.events = Flux.defer(() -> Flux.just(eventAt(generations.incrementAndGet())).concatWith(Flux.never()));
        HoldingStorage storage = new HoldingStorage("event-1");
        storage.save(SUBSCRIPTION_ID, STARTS_AT).block(TIMEOUT);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage, new ReactorDurableSubscriptionModelConfig(1));
        try {
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()).waitUntilStarted(TIMEOUT).block();
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the first generation's write of event-1 has reached the storage").isTrue();
            storage.calls.clear();

            // When
            startAgain.accept(model);

            // Then
            await().during(Duration.ofMillis(500)).atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(storage.calls).as("what the next generation asked the storage while event-1 was being written").isEmpty());
            storage.release.countDown();
            await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(storage.read(SUBSCRIPTION_ID).map(Checkpoint::asString).block(TIMEOUT)).as("the stored position").isEqualTo("event-2"));
            assertThat(storage.calls).as("the storage calls after event-1 was released").startsWith("ended save event-1").contains("save event-2");
        } finally {
            storage.release.countDown();
            model.shutdown();
        }
    }

    private static CloudEvent eventAt(int position) {
        CloudEvent event = CloudEventBuilder.v1().withId(String.valueOf(position)).withSource(URI.create("urn:test")).withType("Something").build();
        return new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint("event-" + position));
    }

    // Holds the save of one position on a thread of its own until released, and records every call after that
    private static final class HoldingStorage implements CheckpointStorage {
        private final InMemoryCheckpointStorage backing = new InMemoryCheckpointStorage();
        private final String held;
        private final CountDownLatch saveEntered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final List<String> calls = new CopyOnWriteArrayList<>();

        private HoldingStorage(String held) {
            this.held = held;
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return Mono.defer(() -> {
                calls.add("read");
                return backing.read(subscriptionId);
            });
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            String position = checkpoint.asString();
            if (!position.equals(held)) {
                return Mono.defer(() -> {
                    calls.add("save " + position);
                    return backing.save(subscriptionId, checkpoint, condition);
                });
            }
            return Mono.defer(() -> {
                saveEntered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return Mono.<Checkpoint>error(e);
                }
                return backing.save(subscriptionId, checkpoint, condition).doOnSuccess(__ -> calls.add("ended save " + position));
            }).subscribeOn(Schedulers.boundedElastic());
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
            return backing.delete(subscriptionId, condition);
        }

        @Override
        public boolean evaluatesDeleteConditions() {
            return backing.evaluatesDeleteConditions();
        }
    }
}
