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
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code start(true)} reads the checkpoint only of the subscriptions it resumes, and waits up to ten seconds
 * ({@code LIFECYCLE_WAIT}) for those reads before it resumes any of them. So the resume of a paused subscription never
 * waits for the checkpoint read of a running one, even when that read doesn't answer.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupStartDoesNotHoldAPausedSubscriptionBehindAnotherSubscriptionsHungReadTest {

    private static final String RUNNING = "running";
    private static final String PAUSED = "paused";
    // Well below the ten seconds of LIFECYCLE_WAIT, so a resume that waits for the read of the running subscription fails the test
    private static final long BOUND_SECONDS = 2;

    private final CountDownLatch pausedTakenBackByTheLiveDelegate = new CountDownLatch(1);
    private final CountDownLatch pausedReceivedTheEvent = new CountDownLatch(1);
    private volatile @Nullable String eventId;
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private HookedSubscriptionModel hooked;
    private StorageThatHoldsReadsOfOneSubscription storage;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_with_a_running_subscription_and_a_paused_one() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        storage = new StorageThatHoldsReadsOfOneSubscription();
        hooked = new HookedSubscriptionModel(inMemory);
        model = new StreamCatchupSubscriptionModel(hooked, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        model.subscribe(RUNNING, null, StartAt.now(), event -> {
        });
        model.subscribe(PAUSED, null, StartAt.now(), event -> {
            if (event.getId().equals(eventId)) {
                pausedReceivedTheEvent.countDown();
            }
        });
        model.pauseSubscription(PAUSED);
    }

    @AfterEach
    void release_the_read_and_shut_down() throws Exception {
        storage.release.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_start_resumes_the_paused_subscription_while_the_checkpoint_read_of_the_running_one_hangs() throws Exception {
        // Given a checkpoint read of the running subscription doesn't answer
        storage.held = RUNNING;

        // When a start is made, and an event is written once the live delegate has the paused subscription back or the bound has passed
        boolean takenBack = startAndWriteAnEvent();

        // Then the paused subscription receives the event within the bound
        assertThat(pausedReceivedTheEvent.await(BOUND_SECONDS, TimeUnit.SECONDS)).as(() -> receivedTheEvent(takenBack)).isTrue();
    }

    @Test
    void a_start_resumes_the_paused_subscription_when_no_checkpoint_read_hangs() throws Exception {
        // When a start is made, and an event is written once the live delegate has the paused subscription back or the bound has passed
        boolean takenBack = startAndWriteAnEvent();

        // Then the paused subscription receives the event within the bound
        assertThat(pausedReceivedTheEvent.await(BOUND_SECONDS, TimeUnit.SECONDS)).as(() -> receivedTheEvent(takenBack)).isTrue();
    }

    private boolean startAndWriteAnEvent() throws InterruptedException {
        // After the resume, since the in-memory model gives a subscription that is still paused no event
        hooked.afterResume = id -> {
            if (PAUSED.equals(id)) {
                pausedTakenBackByTheLiveDelegate.countDown();
            }
        };
        hooked.afterSubscribe = id -> {
            if (PAUSED.equals(id)) {
                pausedTakenBackByTheLiveDelegate.countDown();
            }
        };
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-under-test"));
        boolean takenBack = pausedTakenBackByTheLiveDelegate.await(BOUND_SECONDS, TimeUnit.SECONDS);
        CloudEvent event = cloudEvent();
        eventId = event.getId();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return takenBack;
    }

    private String receivedTheEvent(boolean takenBack) {
        return "whether the paused subscription received an event written after the start, with a read of " + storage.held + " "
                + (storage.entered.getCount() == 0 ? "made and held back" : "never made") + " and the paused one "
                + (takenBack ? "" : "not ") + "taken back by the live delegate within " + BOUND_SECONDS + " seconds";
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static final class StorageThatHoldsReadsOfOneSubscription extends InMemoryCheckpointStorage {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private volatile @Nullable String held;

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (subscriptionId.equals(held)) {
                entered.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(subscriptionId);
        }
    }
}
