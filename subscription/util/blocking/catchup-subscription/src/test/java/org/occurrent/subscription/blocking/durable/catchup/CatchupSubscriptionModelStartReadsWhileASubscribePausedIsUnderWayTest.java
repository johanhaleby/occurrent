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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code start(true)} that reads the registrations while a {@code subscribePaused(..)} is under way, and gets its turn
 * once that subscribe has returned, keeps the subscription paused, whatever of the subscribe had taken effect as it read.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupSubscriptionModelStartReadsWhileASubscribePausedIsUnderWayTest {

    private static final String NEW = "new";
    private static final String READ_HELD = "read-held";
    private static final Duration BOUND = Duration.ofSeconds(5);

    /** Where the subscribe is as the start reads */
    enum SubscribeIs {
        BETWEEN_ITS_REGISTRATION_AND_ITS_PAUSE,
        DONE_APART_FROM_ITS_CLAIM
    }

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final StorageThatHoldsARead storage = new StorageThatHoldsARead();
    private final CountDownLatch subscribeEntered = new CountDownLatch(1);
    private final CountDownLatch subscribeReleased = new CountDownLatch(1);
    private @Nullable SubscriptionModel model;

    static Stream<Arguments> subscribes() {
        return Stream.of(true, false).flatMap(composite -> Arrays.stream(SubscribeIs.values()).map(where -> Arguments.of(composite, where)));
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        subscribeReleased.countDown();
        storage.released.countDown();
        async("shutdown-of-the-model", () -> {
            if (model != null) {
                model.shutdown();
            }
            inMemory.shutdown();
        }).get(30, TimeUnit.SECONDS);
    }

    @ParameterizedTest(name = "composite={0}, the subscribe is {1}")
    @MethodSource("subscribes")
    void a_subscription_made_paused_while_a_start_reads_gets_the_history_only_once_resumed(boolean composite, SubscribeIs where) throws Exception {
        // Given a subscribePaused held midway in a stopped model
        String history = write(0);
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        HookedSubscriptionModel live = new HookedSubscriptionModel(inMemory);
        StreamCatchupSubscriptionModel stream;
        SubscriptionModel model;
        if (composite) {
            CatchupSubscriptionModel dispatcher = new CatchupSubscriptionModel(live, eventStore, config);
            stream = streamChildOf(dispatcher);
            model = dispatcher;
        } else {
            stream = new StreamCatchupSubscriptionModel(live, eventStore, config);
            model = stream;
        }
        this.model = model;
        model.subscribe(READ_HELD, StartAt.now(), event -> {
        });
        model.stop();
        Runnable hold = () -> {
            subscribeEntered.countDown();
            awaitLatch(subscribeReleased);
        };
        switch (where) {
            case BETWEEN_ITS_REGISTRATION_AND_ITS_PAUSE -> stream.runBetweenTheRegistrationAndThePauseOfASubscribe(hold);
            case DONE_APART_FROM_ITS_CLAIM -> stream.runBetweenTheHandoverLockAndTheClaimOfASubscribe(hold);
        }
        List<String> delivered = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> subscribe = async("subscribe-of-new", () -> model.subscribePaused(NEW, null, StartAtTime.beginningOfTime(), event -> delivered.add(event.getId())));
        assertThat(subscribeEntered.await(BOUND.toSeconds(), TimeUnit.SECONDS)).as("whether the subscribe was held").isTrue();

        // When a start reads meanwhile, and gets its turn once the subscribe has returned
        CompletableFuture<Void> start = async("start-of-the-model", () -> model.start(true));
        assertThat(storage.entered.await(BOUND.toSeconds(), TimeUnit.SECONDS)).as("whether the start read the checkpoint of " + READ_HELD).isTrue();
        subscribeReleased.countDown();
        subscribe.get(BOUND.toSeconds(), TimeUnit.SECONDS);
        assertThat(start.isDone()).as("whether the start returned before its read answered").isFalse();
        storage.released.countDown();
        start.get(BOUND.toSeconds(), TimeUnit.SECONDS);

        // Then
        await().during(Duration.ofMillis(300)).atMost(BOUND).untilAsserted(() -> assertAll(
                () -> assertThat(model.isRunning(READ_HELD)).as("whether the older subscription runs").isTrue(),
                () -> assertThat(model.isPaused(NEW)).as("whether the new subscription is paused").isTrue(),
                () -> assertThat(delivered).as("what the new subscription was delivered before it was resumed").isEmpty()));
        model.resumeSubscription(NEW);
        await().atMost(BOUND).untilAsserted(() -> assertThat(delivered).as("what the new subscription was delivered once resumed").containsExactly(history));
    }

    private static StreamCatchupSubscriptionModel streamChildOf(CatchupSubscriptionModel dispatcher) throws ReflectiveOperationException {
        Field child = CatchupSubscriptionModel.class.getDeclaredField("streamCatchupSubscriptionModel");
        child.setAccessible(true);
        return (StreamCatchupSubscriptionModel) child.get(dispatcher);
    }

    private String write(int minute) {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event")
                .withTime(OffsetDateTime.of(2026, 1, 1, 12, minute, 0, 0, ZoneOffset.UTC)).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    private static CompletableFuture<Void> async(String name, Runnable call) {
        return CompletableFuture.runAsync(call, runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        });
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(BOUND.toSeconds(), TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class StorageThatHoldsARead extends InMemoryCheckpointStorage {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (subscriptionId.equals(READ_HELD)) {
                entered.countDown();
                awaitLatch(released);
            }
            return super.read(subscriptionId);
        }
    }
}
