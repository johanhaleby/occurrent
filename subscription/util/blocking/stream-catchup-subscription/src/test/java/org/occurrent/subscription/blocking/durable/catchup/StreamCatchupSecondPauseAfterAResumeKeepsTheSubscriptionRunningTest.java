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
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A subscription reads as running for as long as an action call its replay was in when a pause held the replay is still
 * running, so a competing consumer over the catch-up model keeps its lease until that call has returned. A pause that
 * returned after its wait for the call, a resume that ran the replay again behind the call, and a second pause that
 * holds the replay the resume ran do not change that, since the call is the one the first pause left running.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupSecondPauseAfterAResumeKeepsTheSubscriptionRunningTest {

    private static final String A = "a";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private final CountDownLatch leaveTheAction = new CountDownLatch(1);
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_over_an_in_memory_model() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        leaveTheAction.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }).get(10, TimeUnit.SECONDS);
    }

    @Test
    void a_second_pause_after_a_resume_keeps_the_subscription_running_until_the_action_the_first_pause_left_running_returns() throws Exception {
        // Given a replay of a in its action, and a pause of a from another thread that holds the replay and returns after its wait for the action
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        CountDownLatch inTheAction = new CountDownLatch(1);
        AtomicInteger actionCalls = new AtomicInteger();
        AtomicInteger inTheActionNow = new AtomicInteger();
        model.subscribe(A, StartAtTime.beginningOfTime(), event -> {
            inTheActionNow.incrementAndGet();
            try {
                if (actionCalls.incrementAndGet() == 1) {
                    inTheAction.countDown();
                    HookedSubscriptionModel.awaitLatch(leaveTheAction);
                }
            } finally {
                inTheActionNow.decrementAndGet();
            }
        });
        assertThat(inTheAction.await(10, TimeUnit.SECONDS)).as("whether the replay of a reached its action").isTrue();
        CompletableFuture.runAsync(() -> model.pauseSubscription(A)).get(10, TimeUnit.SECONDS);
        assertThat(inTheActionNow).as("window: calls in the action of a when the first pause returned, the one the pause left running").hasValue(1);
        assertThat(model.isRunning(A)).as("window: whether a runs after the first pause returned while its action call still runs").isTrue();

        // When a is resumed, so a replay waits behind that call, and a is paused again
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> model.resumeSubscription(A));
        resume.get(10, TimeUnit.SECONDS);
        CompletableFuture.runAsync(() -> model.pauseSubscription(A)).get(10, TimeUnit.SECONDS);

        // Then a is paused and still reads as running, as the call the first pause left running has not returned
        assertThat(inTheActionNow).as("window: calls in the action of a when the second pause returned").hasValue(1);
        assertThat(model.isPaused(A)).as("whether a is paused after the second pause").isTrue();
        assertThat(model.isRunning(A)).as("whether a runs while the action call the first pause left running has not returned").isTrue();

        // And a stops reading as running once that call has returned
        leaveTheAction.countDown();
        await().atMost(WAIT).untilAsserted(() -> assertThat(model.isRunning(A)).as("whether a runs once the action call the first pause left running has returned").isFalse());
        assertThat(model.isPaused(A)).as("whether a is paused once the action call the first pause left running has returned").isTrue();
        assertThat(actionCalls).as("calls of the action of a, only the one the first pause left running, as the second pause held the replay the resume ran").hasValue(1);
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }
}
