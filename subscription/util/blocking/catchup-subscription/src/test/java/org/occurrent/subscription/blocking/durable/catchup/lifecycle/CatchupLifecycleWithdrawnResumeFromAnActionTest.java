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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A {@code resumeSubscription(x)} that a live action hands over, whose read of the checkpoint storage doesn't answer
 * within {@code LIFECYCLE_WAIT}, is withdrawn, and the calls the action handed over after it go on. Once the storage
 * answers, the withdrawn resume changes nothing, so x stays paused and the live delegate gets no resume of it, and its
 * handle throws {@link IllegalStateException}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class CatchupLifecycleWithdrawnResumeFromAnActionTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final String W = "w";
    // LIFECYCLE_WAIT is 10 s, so a handed call behind the held resume goes on well within this
    private static final Duration BOUND = Duration.ofSeconds(30);

    private final HoldableStorage storage = new HoldableStorage();
    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"));
    private final DurableSubscriptionModel durable = new DurableSubscriptionModel(live, storage);
    private final CatchupSubscriptionModel model = new CatchupSubscriptionModel(durable, history, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
    private final List<String> deliveredToY = new CopyOnWriteArrayList<>();
    private final AtomicReference<@Nullable Subscription> handleOfX = new AtomicReference<>();
    private final AtomicReference<@Nullable Throwable> thrownByTheAction = new AtomicReference<>();

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        storage.release.countDown();
        CompletableFuture.runAsync(model::shutdown, runnable -> {
            Thread thread = new Thread(runnable, "shutdown-of-the-model");
            thread.setDaemon(true);
            thread.start();
        }).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_resume_from_a_live_action_whose_storage_read_outlasts_the_wait_is_withdrawn_so_the_calls_after_it_go_on_and_it_changes_nothing_once_the_storage_answers() throws Exception {
        // Given x and w paused, and a live action of y that resumes x and then w
        subscribeAndPause(X);
        subscribeAndPause(W);
        model.subscribe(Y, null, StartAt.now(), event -> {
            if (event.getId().equals("live-1")) {
                try {
                    handleOfX.set(model.resumeSubscription(X));
                    model.resumeSubscription(W);
                } catch (Throwable e) {
                    thrownByTheAction.set(e);
                }
            }
            deliveredToY.add(event.getId());
        });
        storage.holdTheNextReadOfX();

        // When y receives an event, and the storage holds the read of the handed resume of x past the wait
        publishToY("live-1");
        assertThat(storage.entered.await(20, TimeUnit.SECONDS)).as("whether the handed resume of x reached the storage read").isTrue();
        await().atMost(BOUND).untilAsserted(() -> assertThat(model.isRunning(W)).as("whether w runs, the resume handed over after the held resume of x").isTrue());

        // Then once the storage answers, the withdrawn resume changes nothing and its handle throws
        storage.release.countDown();
        Throwable thrownByTheHandle = catchThrowable(() -> handleOfX.get().waitUntilStarted(BOUND));
        assertThat(thrownByTheAction.get()).as("what the action threw").isNull();
        assertThat(thrownByTheHandle).as("what the handle of the withdrawn resume of x threw once the storage answered").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("didn't begin within");
        assertThat(model.isPaused(X)).as("whether x is still paused after the withdrawn resume").isTrue();
        assertThat(model.isRunning(X)).as("whether x runs after the withdrawn resume").isFalse();
        assertThat(live.isRunning(X)).as("whether the live delegate runs x after the withdrawn resume").isFalse();
    }

    private void subscribeAndPause(String subscriptionId) {
        model.subscribe(subscriptionId, null, StartAt.now(), event -> {
        });
        model.pauseSubscription(subscriptionId);
        assertThat(model.isPaused(subscriptionId)).as("whether " + subscriptionId + " is paused before the test starts").isTrue();
    }

    private void publishToY(String eventId) {
        CloudEvent event = new CheckpointAwareCloudEvent(cloudEvent(eventId), new StringBasedCheckpoint("checkpoint-" + eventId));
        Thread thread = new Thread(() -> live.publish(event), "live-delivery-" + eventId);
        thread.setDaemon(true);
        thread.start();
    }

    // The next read of x waits for release, after entered counted down
    private static final class HoldableStorage extends InMemoryCheckpointStorage {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private volatile boolean holdTheNextReadOfX;

        void holdTheNextReadOfX() {
            holdTheNextReadOfX = true;
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (subscriptionId.equals(X) && holdTheNextReadOfX) {
                holdTheNextReadOfX = false;
                entered.countDown();
                try {
                    if (!release.await(60, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("storage read not released");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            return super.read(subscriptionId);
        }
    }
}
