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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A cancel can return after the replay handed the subscription to the live delegate, which started it, and before the
 * replay returned. The handle of that subscription still answers {@code true}, since the subscription started before
 * the cancel.
 */
@Timeout(60)
@DisplayName("StreamCatchupHandleOfALiveSubscriptionCancelledBeforeItsReplayReturned")
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupHandleOfALiveSubscriptionCancelledBeforeItsReplayReturnedTest {

    private static final String X = "x";

    private final CountDownLatch handedOver = new CountDownLatch(1);
    private final CountDownLatch releaseTheReplay = new CountDownLatch(1);
    private final AtomicReference<Subscription> live = new AtomicReference<>();
    private InMemorySubscriptionModel inMemory;
    private StreamCatchupSubscriptionModel model;
    private Subscription handle;

    @BeforeEach
    void subscribe_x_whose_replay_is_held_after_its_handover_and_cancel_it() throws Exception {
        inMemory = new InMemorySubscriptionModel();
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100)) {
            @Override
            protected Future<Subscription> startCatchupAsync(String subscriptionId, CatchupReplay catchup, boolean holdPaused) {
                return super.startCatchupAsync(subscriptionId, lastStored -> {
                    Subscription subscription = catchup.replayFrom(lastStored);
                    live.set(subscription);
                    handedOver.countDown();
                    HookedSubscriptionModel.awaitLatch(releaseTheReplay);
                    return subscription;
                }, holdPaused);
            }
        };
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        handle = model.subscribe(X, null, StartAtTime.beginningOfTime(), event -> {
        });
        assertThat(handedOver.await(10, TimeUnit.SECONDS)).as("whether the replay of x handed over").isTrue();
        assertThat(live.get().waitUntilStarted(Duration.ofSeconds(10))).as("whether the live delegate started x before the cancel").isTrue();
        CompletableFuture.runAsync(() -> model.cancelSubscription(X)).get(10, TimeUnit.SECONDS);
        assertThat(releaseTheReplay.getCount()).as("whether the replay of x is still held after the cancel returned").isEqualTo(1);
    }

    @AfterEach
    void release_the_replay_and_shut_down() throws Exception {
        releaseTheReplay.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }).get(20, TimeUnit.SECONDS);
    }

    @Test
    void waiting_answers_true() {
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(5));

        assertThat(started).as("whether the handle of a subscription that started before the cancel answers started").isTrue();
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }
}
