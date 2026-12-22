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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupDeferredResumeCancelTest {

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void start_returns_if_cancel_completes_after_deferral_and_before_publication(boolean composite) throws InterruptedException {
        String cancelled = "cancelled";
        String other = "other";
        CountDownLatch readingCheckpoint = new CountDownLatch(1);
        CountDownLatch checkpointMayAnswer = new CountDownLatch(1);
        CountDownLatch cancelling = new CountDownLatch(1);
        CountDownLatch cancelMayFinish = new CountDownLatch(1);
        CountDownLatch resumingOther = new CountDownLatch(1);
        CountDownLatch otherMayResume = new CountDownLatch(1);
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        ControllableLiveModel live = new ControllableLiveModel();
        class Delegate extends DurableSubscriptionModel implements IntrospectableSubscriptions {
            Delegate() {
                super(live, storage);
            }

            @Override
            public Set<String> subscriptionIds() {
                return Set.copyOf(live.subscriptions.keySet());
            }

            @Override
            public PreparedResume prepareResume(String subscriptionId) {
                if (cancelled.equals(subscriptionId)) {
                    readingCheckpoint.countDown();
                    awaitLatch(checkpointMayAnswer);
                }
                return super.prepareResume(subscriptionId);
            }

            @Override
            public Optional<Subscription> resumeAsPrepared(String subscriptionId, PreparedResume prepared) {
                if (other.equals(subscriptionId)) {
                    resumingOther.countDown();
                    awaitLatch(otherMayResume);
                }
                return super.resumeAsPrepared(subscriptionId, prepared);
            }

            @Override
            public void cancelSubscription(String subscriptionId) {
                if (cancelled.equals(subscriptionId)) {
                    cancelling.countDown();
                    awaitLatch(cancelMayFinish);
                }
                super.cancelSubscription(subscriptionId);
            }
        }
        Delegate delegate = new Delegate();
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        GatedHistory history = new GatedHistory();
        SubscriptionModel model = composite ? new CatchupSubscriptionModel(delegate, history, config)
                : new StreamCatchupSubscriptionModel(delegate, history, config);
        try {
            delegate.subscribe(cancelled, StartAt.now(), event -> {
            });
            model.subscribe(other, StartAt.now(), event -> {
            });
            model.pauseSubscription(other);
            CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> model.cancelSubscription(cancelled), daemonExecutor("cancel"));
            assertThat(cancelling.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start"));
            assertThat(readingCheckpoint.await(5, TimeUnit.SECONDS)).isTrue();
            // The start visits the id being cancelled first. By the time it tries the other id, it has deferred that resume.
            assertThat(resumingOther.await(20, TimeUnit.SECONDS)).isTrue();

            cancelMayFinish.countDown();
            assertThat(cancel).succeedsWithin(Duration.ofSeconds(5));
            otherMayResume.countDown();

            assertThat(start).as("start returns while the cancelled subscription's checkpoint read is still blocked")
                    .succeedsWithin(Duration.ofSeconds(5));
            assertThat(model.isRunning(other)).isTrue();
            assertThat(delegate.subscriptionIds()).doesNotContain(cancelled);
        } finally {
            cancelMayFinish.countDown();
            otherMayResume.countDown();
            checkpointMayAnswer.countDown();
            model.shutdown();
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(45, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
