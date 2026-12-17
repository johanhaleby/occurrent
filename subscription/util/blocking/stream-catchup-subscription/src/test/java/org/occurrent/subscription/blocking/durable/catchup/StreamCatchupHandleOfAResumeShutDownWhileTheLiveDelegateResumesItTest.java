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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A shutdown forgets a subscription without waiting for the handover lock, so it can do so while the live delegate is
 * still in the resume that started the subscription again. The handle the resume returned answers {@code true} once
 * the live delegate returns the subscription, though the replay of the resume hadn't returned when the handle found
 * the subscription forgotten.
 */
@Timeout(60)
@DisplayName("StreamCatchupHandleOfAResumeShutDownWhileTheLiveDelegateResumesIt")
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupHandleOfAResumeShutDownWhileTheLiveDelegateResumesItTest {

    private static final String X = "x";

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory);
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final ResumeHeldOnceResumed live = new ResumeHeldOnceResumed(inMemory);
    private final StreamCatchupSubscriptionModel model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));

    @AfterEach
    void release_the_resume_and_shut_down() throws Exception {
        live.releaseTheResume.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }).get(20, TimeUnit.SECONDS);
    }

    @Test
    void waiting_answers_true_once_the_live_delegate_returns_the_subscription_it_resumed_before_the_shutdown() throws Exception {
        // Given a paused x whose resume replays from its stored position, and a live delegate that holds the resume of x once the in-memory subscription has resumed
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        Subscription subscribed = model.subscribe(X, null, StartAtTime.beginningOfTime(), event -> {
        });
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("whether x started before its pause").isTrue();
        model.pauseSubscription(X);
        storage.save(X, new StringBasedCheckpoint(CatchupCheckpoints.format(1, 1, 1, new StringBasedCheckpoint("token-1"))));
        CompletableFuture<Subscription> resume = CompletableFuture.supplyAsync(() -> model.resumeSubscription(X));
        assertThat(live.resuming.await(10, TimeUnit.SECONDS)).as("whether the live delegate was asked to resume x").isTrue();
        assertThat(live.asked.get()).as("the handle of the replay that resumes x in the live delegate").isNotNull();
        assertThat(inMemory.isPaused(X)).as("whether x is still paused in the live delegate before the shutdown").isFalse();
        Subscription handle = resume.get(10, TimeUnit.SECONDS);

        // When the shutdown has forgotten x, and a wait on the handle of the resume asks the handle of its replay before the live delegate's resume returns
        CompletableFuture.runAsync(model::markShuttingDown).get(10, TimeUnit.SECONDS);
        CompletableFuture<Boolean> waiting = CompletableFuture.supplyAsync(() -> handle.waitUntilStarted(Duration.ofSeconds(5)));
        CompletableFuture.anyOf(waiting, live.asked.get().asked).get(10, TimeUnit.SECONDS);
        live.releaseTheResume.countDown();

        // Then
        assertThat(waiting.get(10, TimeUnit.SECONDS)).as("whether the handle of a subscription the live delegate resumed before the shutdown answers started").isTrue();
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    // A live delegate a catch-up can reposition, which holds a resume made in a handover once the in-memory subscription has resumed
    private static final class ResumeHeldOnceResumed extends HookedSubscriptionModel implements RepositionableSubscriptions {
        private final CountDownLatch resuming = new CountDownLatch(1);
        private final CountDownLatch releaseTheResume = new CountDownLatch(1);
        private final AtomicReference<AskedLiveFuture> asked = new AtomicReference<>();

        private ResumeHeldOnceResumed(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            Subscription subscription = super.resumeSubscription(subscriptionId);
            try {
                asked.set(AskedLiveFuture.standInForTheHandleOfTheHandoverOnThisThread());
            } finally {
                resuming.countDown();
            }
            awaitLatch(releaseTheResume);
            return subscription;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }
    }
}
