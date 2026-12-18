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
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A cancel returns after waiting about a second for a replay action still running, so the replay hasn't returned when
 * it does. The handle of that subscription answers {@code false} soon after the cancel all the same, rather than once
 * the replay returns.
 */
@Timeout(60)
@DisplayName("StreamCatchupHandleOfAReplayCancelledInItsAction")
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupHandleOfAReplayCancelledInItsActionTest {

    private static final String X = "x";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final CountDownLatch inTheReplay = new CountDownLatch(1);
    private final CountDownLatch releaseTheReplay = new CountDownLatch(1);
    private InMemorySubscriptionModel inMemory;
    private StreamCatchupSubscriptionModel model;
    private Subscription handle;

    @BeforeEach
    void subscribe_x_whose_replay_is_held_in_its_action_and_cancel_it() throws Exception {
        inMemory = new InMemorySubscriptionModel();
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        handle = model.subscribe(X, null, StartAtTime.beginningOfTime(), event -> {
            inTheReplay.countDown();
            HookedSubscriptionModel.awaitLatch(releaseTheReplay);
        });
        assertThat(inTheReplay.await(10, TimeUnit.SECONDS)).as("whether the replay of x reached its action").isTrue();
        CompletableFuture.runAsync(() -> model.cancelSubscription(X)).get(10, TimeUnit.SECONDS);
        assertThat(releaseTheReplay.getCount()).as("whether the replay of x is still held in its action after the cancel returned").isEqualTo(1);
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
    void waiting_with_a_timeout_answers_false_well_before_it() {
        // When
        long startedAt = System.nanoTime();
        boolean started = handle.waitUntilStarted(WAIT);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        // Then
        assertAll(
                () -> assertThat(started).as("whether the handle of the cancelled subscription answers started").isFalse(),
                () -> assertThat(elapsed).as("how long the wait took").isLessThan(Duration.ofSeconds(2))
        );
    }

    @Test
    void waiting_without_a_timeout_returns() {
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> handle.waitUntilStarted());
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }
}
