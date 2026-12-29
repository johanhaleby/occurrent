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

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.lang.Thread.State.BLOCKED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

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

    @Test
    void a_replay_that_a_stop_kept_from_telling_catchup_started_delivers_its_history_only_after_catchup_started() throws Exception {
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
        List<String> resubscribed = new CopyOnWriteArrayList<>();
        CountDownLatch historyDelivered = new CountDownLatch(1);
        Thread subscribeHeld = new Thread(() -> model.subscribe("a", null, StartAt.subscriptionModelDefault(), __ -> {
        }), "subscribe-a");
        Thread resubscribe = new Thread(() -> model.subscribe("a", null, StartAt.subscriptionModelDefault(), event -> {
            resubscribed.add("delivered " + event.getId());
            historyDelivered.countDown();
        }), "resubscribe-a");
        AtomicBoolean releaseCarriers = new AtomicBoolean();
        try {
            subscribeHeld.start();
            assertThat(catchupStartedEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the first listener is inside catchupStarted").isTrue();
            model.cancelSubscription("a");
            model.listenForCatchup("a", new CatchupListener() {
                @Override
                public void catchupStarted(Object episode) {
                    resubscribed.add("catchupStarted");
                }

                @Override
                public void historyRead(Object episode) {
                }
            });

            // The first subscribe holds the listener turn of a, so the resubscribe reserves its replay and waits there
            resubscribe.start();
            await().atMost(TIMEOUT).until(() -> isBlockedOn(resubscribe, subscribeHeld));
            model.stop();
            // A virtual thread runs until it parks, so the replay thread the resubscribe starts waits for a carrier
            // and checks the live-feed fence only after start(true)
            assertThat(occupyEveryCarrier(releaseCarriers)).as("every carrier of the virtual thread scheduler is busy").isTrue();
            releaseCatchupStarted.countDown();
            resubscribe.join(TIMEOUT.toMillis());
            assertThat(resubscribe.isAlive()).as("the resubscribe returned while stopped").isFalse();
            model.start(true);
            releaseCarriers.set(true);
            historyDelivered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(resubscribed)
                    .as("the resubscribed handler gets its history only after its listener heard catchupStarted")
                    .containsExactly("catchupStarted", "delivered 1");
        } finally {
            releaseCarriers.set(true);
            releaseCatchupStarted.countDown();
            subscribeHeld.join(TIMEOUT.toMillis());
            resubscribe.join(TIMEOUT.toMillis());
            model.shutdown();
        }
    }

    private static boolean isBlockedOn(Thread thread, Thread lockHolder) {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
        return info != null && info.getThreadState() == BLOCKED && info.getLockOwnerId() == lockHolder.threadId();
    }

    // One spinning virtual thread per carrier, each spinning until released
    private static boolean occupyEveryCarrier(AtomicBoolean release) throws InterruptedException {
        int carriers = Integer.getInteger("jdk.virtualThreadScheduler.parallelism", Runtime.getRuntime().availableProcessors());
        CountDownLatch spinning = new CountDownLatch(carriers);
        for (int i = 0; i < carriers; i++) {
            Thread.ofVirtual().name("carrier-occupier-" + i).start(() -> {
                spinning.countDown();
                while (!release.get()) {
                    Thread.onSpinWait();
                }
            });
        }
        return spinning.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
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
