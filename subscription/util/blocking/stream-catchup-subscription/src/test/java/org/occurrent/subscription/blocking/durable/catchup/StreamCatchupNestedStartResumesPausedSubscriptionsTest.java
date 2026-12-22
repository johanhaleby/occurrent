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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code start(true)} nested in a live start or in a {@code StartAt.dynamic} function resumes paused
 * subscriptions. Both starts return, and each subscription receives events written afterwards.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupNestedStartResumesPausedSubscriptionsTest {

    private static final List<String> IDS = List.of("first", "second");

    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel wrapped;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;
    private final AtomicBoolean acted = new AtomicBoolean();
    private final AtomicReference<@Nullable Throwable> nestedStartThrew = new AtomicReference<>();
    private final CountDownLatch nestedStartReturned = new CountDownLatch(1);
    private final AtomicBoolean holdFirstCheckpoint = new AtomicBoolean();
    private final CountDownLatch firstCheckpointRead = new CountDownLatch(1);
    private final CountDownLatch firstCheckpointMayReturn = new CountDownLatch(1);
    private CompletableFuture<Void> outerStart;
    private final Map<String, List<String>> delivered = new ConcurrentHashMap<>();

    @BeforeEach
    void create_a_model_over_a_wrapped_model() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedSubscriptionModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public @Nullable Checkpoint read(String subscriptionId) {
                if (holdFirstCheckpoint.get() && subscriptionId.equals("first")) {
                    firstCheckpointRead.countDown();
                    HookedSubscriptionModel.awaitLatch(firstCheckpointMayReturn);
                }
                return super.read(subscriptionId);
            }
        };
        model = new StreamCatchupSubscriptionModel(wrapped, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
    }

    @AfterEach
    void shut_down_without_waiting_for_a_start_that_never_returned() {
        firstCheckpointMayReturn.countDown();
        shutDownOnADaemonThread(model::shutdown);
        shutDownOnADaemonThread(inMemory::shutdown);
    }

    @Test
    @Timeout(60)
    void a_start_nested_in_the_start_of_the_live_delegate_returns_and_resumes_each_subscription_the_live_delegate_holds_paused() throws Exception {
        // Given two paused subscriptions in a stopped model, and a live delegate whose start starts the model
        givenTwoPausedSubscriptionsInAStoppedModel(() -> {
        });
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                nestedStart();
            }
        };

        // When the model is started
        startOffTheTestThread();

        // Then both starts return, and each subscription runs and gets what is written afterwards
        assertThatBothStartsReturnedAndEachSubscriptionResumed();
    }

    @Test
    @Timeout(60)
    void a_start_nested_in_a_start_at_function_the_outer_start_asks_returns_and_resumes_each_subscription_the_live_delegate_holds_paused() throws Exception {
        // Given two paused subscriptions in a stopped model, the first of which has a function that stops the model and starts it
        givenTwoPausedSubscriptionsInAStoppedModel(() -> {
            if (acted.compareAndSet(false, true)) {
                model.stop();
                holdFirstCheckpoint.set(true);
                nestedStart();
            }
        });

        // When the model is started
        startOffTheTestThread();

        assertThat(firstCheckpointRead.await(15, TimeUnit.SECONDS)).as("whether the nested start reads the first checkpoint").isTrue();
        assertThat(nestedStartReturned.await(15, TimeUnit.SECONDS)).as("whether the nested start returns with the checkpoint blocked").isTrue();
        await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory.isRunning("second"));
        assertThat(inMemory.isPaused("first")).isTrue();
        assertThatThrownBy(() -> outerStart.get(1, TimeUnit.SECONDS))
                .as("the outer start while the live delegate still holds first paused").isInstanceOf(TimeoutException.class);
        firstCheckpointMayReturn.countDown();

        // Then both starts return, and each subscription runs and gets what is written afterwards
        assertThatBothStartsReturnedAndEachSubscriptionResumed();
    }

    private void givenTwoPausedSubscriptionsInAStoppedModel(Runnable onAskedByTheStart) {
        AtomicBoolean armed = new AtomicBoolean();
        for (String id : IDS) {
            model.subscribe(id, null, StartAt.dynamic(() -> {
                if (armed.get() && id.equals("first")) {
                    onAskedByTheStart.run();
                }
                return null;
            }), event -> delivered.computeIfAbsent(id, key -> new CopyOnWriteArrayList<>()).add(event.getId()));
            model.pauseSubscription(id);
            assertThat(model.isPaused(id)).as("whether " + id + " is paused before the start").isTrue();
        }
        model.stop();
        armed.set(true);
    }

    private void nestedStart() {
        try {
            model.start(true);
        } catch (Throwable e) {
            nestedStartThrew.set(e);
        } finally {
            nestedStartReturned.countDown();
        }
    }

    private void startOffTheTestThread() {
        outerStart = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("outer-start"));
    }

    private void assertThatBothStartsReturnedAndEachSubscriptionResumed() throws Exception {
        assertThat(nestedStartReturned.await(15, TimeUnit.SECONDS)).as("whether the nested start returned").isTrue();
        assertThat(outerStart).as("whether the outer start returned").succeedsWithin(Duration.ofSeconds(15));
        assertThat(nestedStartThrew.get()).as("what the nested start threw").isNull();
        for (String id : IDS) {
            assertThat(model.isPaused(id)).as("whether " + id + " is paused once the starts returned").isFalse();
        }
        String event = write();
        for (String id : IDS) {
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(delivered.getOrDefault(id, List.of())).as("the events " + id + " got after the starts returned").contains(event));
        }
    }

    private String write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static void shutDownOnADaemonThread(Runnable shutdown) {
        try {
            CompletableFuture.runAsync(shutdown, daemonExecutor("shutdown")).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            // A start that never returned holds the lock, and the daemon threads end with the test JVM
        }
    }
}
