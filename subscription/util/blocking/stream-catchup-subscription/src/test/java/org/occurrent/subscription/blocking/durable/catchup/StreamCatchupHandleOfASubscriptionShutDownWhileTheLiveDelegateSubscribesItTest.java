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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A shutdown forgets a subscription without waiting for the handover lock, so it can do so while the live delegate is
 * still in the subscribe that started the subscription. The handle of that subscription answers {@code true} once the
 * live delegate returns it, though the replay hadn't returned when the handle found the subscription forgotten.
 */
@Timeout(60)
@DisplayName("StreamCatchupHandleOfASubscriptionShutDownWhileTheLiveDelegateSubscribesIt")
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupHandleOfASubscriptionShutDownWhileTheLiveDelegateSubscribesItTest {

    private static final String X = "x";

    private final CountDownLatch subscribing = new CountDownLatch(1);
    private final CountDownLatch releaseTheSubscribe = new CountDownLatch(1);
    private final AtomicReference<AskedLiveFuture> live = new AtomicReference<>();
    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final StreamCatchupSubscriptionModel model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory) {
        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            Subscription subscription = super.subscribe(subscriptionId, filter, startAt, action);
            try {
                live.set(AskedLiveFuture.standInForTheHandleOfTheHandoverOnThisThread());
            } finally {
                subscribing.countDown();
            }
            awaitLatch(releaseTheSubscribe);
            return subscription;
        }
    }, eventStore, new CatchupSubscriptionModelConfig(100));

    @AfterEach
    void release_the_subscribe_and_shut_down() throws Exception {
        releaseTheSubscribe.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }).get(20, TimeUnit.SECONDS);
    }

    @Test
    void waiting_answers_true_once_the_live_delegate_returns_the_subscription_it_started_before_the_shutdown() throws Exception {
        // Given x, whose live delegate holds its subscribe once the in-memory subscription has started
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        Subscription handle = model.subscribe(X, null, StartAtTime.beginningOfTime(), event -> {
        });
        assertThat(subscribing.await(10, TimeUnit.SECONDS)).as("whether the live delegate was asked to subscribe x").isTrue();
        assertThat(live.get()).as("the handle of the replay that subscribes x in the live delegate").isNotNull();
        assertThat(inMemory.isRunning(X)).as("whether the live delegate started x before the shutdown").isTrue();

        // When the shutdown has forgotten x, and a wait on its handle asks the handle of its replay before the subscribe returns
        CompletableFuture.runAsync(model::markShuttingDown).get(10, TimeUnit.SECONDS);
        CompletableFuture<Boolean> waiting = CompletableFuture.supplyAsync(() -> handle.waitUntilStarted(Duration.ofSeconds(5)));
        CompletableFuture.anyOf(waiting, live.get().asked).get(10, TimeUnit.SECONDS);
        releaseTheSubscribe.countDown();

        // Then
        assertThat(waiting.get(10, TimeUnit.SECONDS)).as("whether the handle of a subscription the live delegate started before the shutdown answers started").isTrue();
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }
}
