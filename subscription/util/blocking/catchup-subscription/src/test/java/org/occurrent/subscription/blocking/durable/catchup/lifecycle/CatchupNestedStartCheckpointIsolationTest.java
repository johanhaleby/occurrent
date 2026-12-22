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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupNestedStartCheckpointIsolationTest {

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_nested_start_resumes_the_ready_subscription_and_cancel_ends_the_other_wait(boolean composite) throws InterruptedException {
        String ready = "ready";
        String blocked = "blocked";
        AtomicBoolean nestedStartBegun = new AtomicBoolean();
        CountDownLatch readingBlockedCheckpoint = new CountDownLatch(1);
        CountDownLatch checkpointMayAnswer = new CountDownLatch(1);
        CountDownLatch readyResumed = new CountDownLatch(1);
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        ControllableLiveModel live = new ControllableLiveModel();
        class Delegate extends DurableSubscriptionModel implements IntrospectableSubscriptions {
            Delegate() {
                super(live, storage);
            }

            @Override
            public Set<String> subscriptionIds() {
                return live.subscriptions.containsKey(blocked)
                        ? new LinkedHashSet<>(List.of(ready, blocked)) : Set.of(ready);
            }

            @Override
            public PreparedResume prepareResume(String subscriptionId) {
                if (blocked.equals(subscriptionId)) {
                    readingBlockedCheckpoint.countDown();
                    awaitLatch(checkpointMayAnswer, 45);
                }
                return super.prepareResume(subscriptionId);
            }

            @Override
            public Optional<Subscription> resumeAsPrepared(String subscriptionId, PreparedResume prepared) {
                Optional<Subscription> resumed = super.resumeAsPrepared(subscriptionId, prepared);
                if (ready.equals(subscriptionId) && resumed.isPresent()) {
                    readyResumed.countDown();
                }
                return resumed;
            }
        }
        Delegate delegate = new Delegate();
        GatedHistory history = new GatedHistory();
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        SubscriptionModel model = composite ? new CatchupSubscriptionModel(delegate, history, config)
                : new StreamCatchupSubscriptionModel(delegate, history, config);
        try {
            model.subscribe(ready, StartAt.now(), event -> {
            });
            model.pauseSubscription(ready);
            live.beforeStart = () -> {
                if (nestedStartBegun.compareAndSet(false, true)) {
                    // This id is registered after the outer start prepares its reads.
                    delegate.subscribePaused(blocked, null, StartAt.now(), event -> {
                    });
                    model.start(true);
                    awaitLatch(readingBlockedCheckpoint, 5);
                }
            };
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("outer-start"));
            assertThat(readingBlockedCheckpoint.await(5, TimeUnit.SECONDS)).as("the nested start reads the blocked checkpoint").isTrue();
            assertThat(readyResumed.await(5, TimeUnit.SECONDS)).as("the ready subscription resumes while the other checkpoint read is blocked").isTrue();
            assertThat(start).isNotDone();

            assertThat(CompletableFuture.runAsync(() -> model.cancelSubscription(blocked), daemonExecutor("cancel")))
                    .as("cancel returns while the checkpoint is still blocked").succeedsWithin(Duration.ofSeconds(5));

            assertThat(start).as("start returns while the cancelled subscription's checkpoint read is still blocked")
                    .succeedsWithin(Duration.ofSeconds(5));
            assertThat(model.isRunning(ready)).isTrue();
            assertThat(delegate.subscriptionIds()).doesNotContain(blocked);
        } finally {
            checkpointMayAnswer.countDown();
            model.shutdown();
        }
    }

    private static void awaitLatch(CountDownLatch latch, long seconds) {
        try {
            assertThat(latch.await(seconds, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
