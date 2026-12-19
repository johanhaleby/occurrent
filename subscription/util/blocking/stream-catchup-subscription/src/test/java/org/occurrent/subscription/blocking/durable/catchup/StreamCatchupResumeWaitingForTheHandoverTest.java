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
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A resume of a subscription whose replay a pause held while the replay was still in its action takes effect as the
 * serial order subscribe, pause, resume says. The resume returns while the held replay is still in its action, runs the
 * replay again once that action has returned, and its handle waits for the handover of that replay, so the subscription
 * ends running and not paused, and the event the held replay was in is delivered again.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupResumeWaitingForTheHandoverTest {

    private static final String A = "a";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private HookedSubscriptionModel hooked;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_over_an_in_memory_model() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        hooked = new HookedSubscriptionModel(inMemory);
        model = new StreamCatchupSubscriptionModel(hooked, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }).get(10, TimeUnit.SECONDS);
    }

    @Test
    void a_resume_that_returns_while_a_replay_a_pause_held_is_still_in_its_action_runs_the_replay_again_and_resumes_the_subscription() throws Exception {
        // Given a replay of a in its action, and a pause of a that holds it there and returns after its wait for the action
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        CountDownLatch inTheAction = new CountDownLatch(1);
        CountDownLatch leaveTheAction = new CountDownLatch(1);
        CountDownLatch inTheHandover = new CountDownLatch(1);
        CountDownLatch leaveTheHandover = new CountDownLatch(1);
        AtomicInteger actionCalls = new AtomicInteger();
        AtomicInteger inTheActionNow = new AtomicInteger();
        AtomicInteger mostInTheActionAtOnce = new AtomicInteger();
        hooked.beforeSubscribe = id -> {
            if (A.equals(id)) {
                inTheHandover.countDown();
                HookedSubscriptionModel.awaitLatch(leaveTheHandover);
            }
        };
        model.subscribe(A, StartAtTime.beginningOfTime(), event -> {
            mostInTheActionAtOnce.accumulateAndGet(inTheActionNow.incrementAndGet(), Math::max);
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
        model.pauseSubscription(A);
        assertThat(model.isPaused(A)).as("window: whether a reads as paused once the pause returned").isTrue();

        // When a resume of a from another thread returns while the held replay is still in its action
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> model.resumeSubscription(A));
        AtomicReference<Subscription> handleOfTheResume = new AtomicReference<>();
        assertThat(catchThrowable(() -> handleOfTheResume.set(resume.get(10, TimeUnit.SECONDS)))).as("what resumeSubscription(a) threw while the held replay was in its action").isNull();
        assertThat(actionCalls).as("window: calls of the action of a when the resume returned, only the one the pause held").hasValue(1);

        // And the held replay leaves its action, and the replay the resume ran again reaches the subscribe of the live model under the handover lock of a
        leaveTheAction.countDown();
        assertThat(inTheHandover.await(10, TimeUnit.SECONDS)).as("whether the replay of a reached the subscribe of the live model").isTrue();
        assertThat(handleOfTheResume.get().waitUntilStarted(Duration.ZERO)).as("window: whether the handle of resumeSubscription(a) answers started while the handover is blocked").isFalse();
        leaveTheHandover.countDown();

        // Then the outcome is that of subscribe, pause and resume in that order, so the handle of the resume starts, and a runs and is not paused
        assertThat(handleOfTheResume.get().waitUntilStarted(WAIT)).as("whether the handle of resumeSubscription(a) answers started").isTrue();
        assertThat(model.isPaused(A)).as("whether a is paused after the subscribe, the pause and the resume ran in that order").isFalse();
        assertThat(model.isRunning(A)).as("whether a runs after the subscribe, the pause and the resume ran in that order").isTrue();
        assertThat(actionCalls).as("calls of the action of a, the one the pause held and the one of the replay the resume ran again").hasValue(2);
        assertThat(mostInTheActionAtOnce).as("calls of the action of a at once, so the replay the resume ran again waited for the held one").hasValue(1);
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }
}
