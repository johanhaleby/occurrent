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
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Once the replay thread of x has started, a failure of the launch leaves that replay running.
 */
@DisplayName("StreamCatchupReplayWhoseLaunchFailsAfterItsThreadStarted")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupReplayWhoseLaunchFailsAfterItsThreadStartedTest {

    private static final String X = "x";

    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final ModelWhoseHandoverLockReleaseCanFail model = new ModelWhoseHandoverLockReleaseCanFail(new HookedSubscriptionModel(inMemory), eventStore);

    private final CountDownLatch actionMayReturn = new CountDownLatch(1);

    @AfterEach
    void shut_down() throws Exception {
        actionMayReturn.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }).get(30, TimeUnit.SECONDS);
    }

    // The subscribe threw, so a resume while the replay runs is what gets the handle of that replay
    @Test
    void the_handle_of_x_starts_and_does_not_fail_when_releasing_the_handover_lock_throws() {
        // Given
        List<CloudEvent> history = List.of(write(), write(), write());
        Error failure = new InternalError("releasing the handover lock failed");
        model.failTheFirstReleaseAfterAThreadIsMade(failure);
        Throwable thrown = catchThrowable(() -> model.subscribe(X, StartAtTime.beginningOfTime(), event -> {
            HookedSubscriptionModel.awaitLatch(actionMayReturn);
            idsDeliveredToX.add(event.getId());
        }));

        // When
        AtomicReference<Subscription> handle = new AtomicReference<>();
        Throwable resumeFailure = catchThrowable(() -> handle.set(model.resumeSubscription(X)));
        actionMayReturn.countDown();
        AtomicBoolean started = new AtomicBoolean();
        Throwable startFailure = handle.get() == null ? null : catchThrowable(() -> started.set(handle.get().waitUntilStarted(Duration.ofSeconds(10))));

        // Then
        assertThat(thrown).as("what the subscribe of x threw").isSameAs(failure);
        assertThat(resumeFailure).as("what the resume of x threw").isNull();
        assertThat(startFailure).as("what waiting for the handle of x to start threw").isNull();
        assertThat(started).as("whether the handle of x started").isTrue();
        assertThat(idsDeliveredToX).as("the history delivered to x").containsExactlyElementsOf(history.stream().map(CloudEvent::getId).toList());
    }

    private CloudEvent write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event;
    }

    private static final class ModelWhoseHandoverLockReleaseCanFail extends StreamCatchupSubscriptionModel {

        private final AtomicReference<Error> releaseFailure = new AtomicReference<>();
        private volatile Thread subscriber;

        private ModelWhoseHandoverLockReleaseCanFail(HookedSubscriptionModel subscriptionModel, InMemoryEventStore eventStore) {
            super(subscriptionModel, eventStore, new CatchupSubscriptionModelConfig(100));
        }

        // Armed by the first thread the calling thread makes, and only by that one
        private void failTheFirstReleaseAfterAThreadIsMade(Error failure) {
            ThreadFactory workingThreads = replayThreads;
            subscriber = Thread.currentThread();
            AtomicBoolean armed = new AtomicBoolean();
            replayThreads = runnable -> {
                Thread thread = workingThreads.newThread(runnable);
                if (Thread.currentThread() == subscriber && armed.compareAndSet(false, true)) {
                    releaseFailure.set(failure);
                }
                return thread;
            };
        }

        @Override
        protected HandoverLock lockHandover(String subscriptionId) {
            HandoverLock held = super.lockHandover(subscriptionId);
            return () -> {
                held.close();
                Error failure = releaseFailure.get();
                if (failure != null && Thread.currentThread() == subscriber && releaseFailure.compareAndSet(failure, null)) {
                    throw failure;
                }
            };
        }
    }
}
