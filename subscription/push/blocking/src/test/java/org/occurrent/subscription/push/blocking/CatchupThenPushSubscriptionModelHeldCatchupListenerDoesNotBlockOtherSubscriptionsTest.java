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

package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A catch-up listener of one subscription that is still inside {@code catchupStarted} must not keep a lifecycle call
 * for another subscription on the same model from returning.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelHeldCatchupListenerDoesNotBlockOtherSubscriptionsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    @Test
    void a_listener_held_in_catchup_started_does_not_keep_another_subscription_from_being_paused_and_cancelled() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(cloudEvent()));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, new InMemoryCheckpointStorage());

        CountDownLatch catchupStartedEntered = new CountDownLatch(1);
        CountDownLatch releaseCatchupStarted = new CountDownLatch(1);
        model.listenForCatchup("a", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                catchupStartedEntered.countDown();
                awaitRelease(releaseCatchupStarted);
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        Thread subscribeHeld = new Thread(() -> model.subscribe("a", null, StartAt.subscriptionModelDefault(), __ -> {
        }), "subscribe-a");
        try {
            subscribeHeld.start();
            assertThat(catchupStartedEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the listener is inside catchupStarted").isTrue();

            // The push feed takes one subscription at a time, so a is cancelled before b can be subscribed
            CompletableFuture<Void> lifecycleCalls = CompletableFuture.runAsync(() -> {
                model.cancelSubscription("a");
                model.subscribe("b", null, StartAt.subscriptionModelDefault(), __ -> {
                });
                model.pauseSubscription("b");
                model.cancelSubscription("b");
            });

            assertThat(lifecycleCalls)
                    .as("subscribe, pauseSubscription and cancelSubscription for b return while a's listener is still inside catchupStarted")
                    .succeedsWithin(TIMEOUT);
        } finally {
            releaseCatchupStarted.countDown();
            subscribeHeld.join(TIMEOUT.toMillis());
            model.shutdown();
        }
    }

    // Twice the test's own wait, so the assertion above gives up before a listener the model calls under its monitor returns
    private static void awaitRelease(CountDownLatch release) {
        try {
            if (!release.await(TIMEOUT.toMillis() * 2, TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("The test never released the latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the latch", e);
        }
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1()
                .withId("1")
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Created")
                .build();
    }
}
