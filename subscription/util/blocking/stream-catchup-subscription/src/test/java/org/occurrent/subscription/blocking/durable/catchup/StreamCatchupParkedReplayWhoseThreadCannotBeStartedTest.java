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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A resume of x runs its parked replay on a thread of its own. When that thread can't be started, x stays paused with its
 * replay parked, so a later resume runs it and a cancel ends it.
 */
@DisplayName("StreamCatchupParkedReplayWhoseThreadCannotBeStarted")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupParkedReplayWhoseThreadCannotBeStartedTest {

    private static final String X = "x";

    private final CopyOnWriteArrayList<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;
    private ThreadFactory workingThreads;
    private List<CloudEvent> history;
    private Subscription handle;

    @BeforeEach
    void create_a_running_model_with_a_parked_replay_of_x() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        workingThreads = model.replayThreads;
        history = List.of(write(), write(), write());
        model.stop();
        handle = model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToX.add(event.getId()));
        model.start(false);
        assertThat(model.isPaused(X)).as("whether x is paused with its replay parked").isTrue();
    }

    @AfterEach
    void shut_down() throws Exception {
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void x_stays_paused_with_its_handle_pending_when_the_thread_start_throws_an_error() {
        assertThatAFailedResumeLeavesXPaused(new OutOfMemoryError("unable to create native thread"));
    }

    @Test
    void x_stays_paused_with_its_handle_pending_when_the_thread_start_throws_a_runtime_exception() {
        assertThatAFailedResumeLeavesXPaused(new IllegalStateException("no thread for the replay"));
    }

    @Test
    void a_later_resume_replays_every_event_and_starts_the_handle() {
        // Given
        resumeWithoutAThread(new OutOfMemoryError("unable to create native thread"));
        model.replayThreads = workingThreads;

        // When
        assertThatCode(() -> model.resumeSubscription(X)).as("a second resume of x, once threads can be started").doesNotThrowAnyException();

        // Then
        assertThat(handle.waitUntilStarted(Duration.ofSeconds(10))).as("whether the handle of x started").isTrue();
        CloudEvent writtenAfterwards = write();
        List<String> expected = new ArrayList<>(history.stream().map(CloudEvent::getId).toList());
        expected.add(writtenAfterwards.getId());
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToX).as("the history and the live event delivered to x").containsExactlyElementsOf(expected));
    }

    @Test
    void a_cancel_returns_and_a_new_subscribe_of_x_replays_the_history() {
        // Given
        resumeWithoutAThread(new OutOfMemoryError("unable to create native thread"));
        model.replayThreads = workingThreads;

        // When
        CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> model.cancelSubscription(X), daemonExecutor("cancel-of-x"));
        assertThat(cancel).as("the cancel of x").succeedsWithin(Duration.ofSeconds(10));
        List<String> idsDeliveredToTheNewSubscriber = new CopyOnWriteArrayList<>();
        Subscription newHandle = model.subscribe(X, StartAtTime.beginningOfTime(), event -> idsDeliveredToTheNewSubscriber.add(event.getId()));

        // Then
        assertThat(newHandle.waitUntilStarted(Duration.ofSeconds(10))).as("whether the new subscription of x started").isTrue();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToTheNewSubscriber).as("the history delivered to the new subscriber of x")
                        .containsExactlyElementsOf(history.stream().map(CloudEvent::getId).toList()));
    }

    private void assertThatAFailedResumeLeavesXPaused(Throwable failure) {
        // When
        Throwable thrown = resumeWithoutAThread(failure);

        // Then
        assertThat(thrown).as("what the resume of x threw").isSameAs(failure);
        assertThat(model.isRunning(X)).as("whether x runs when no thread replays it").isFalse();
        assertThat(model.isPaused(X)).as("whether x is paused").isTrue();
        assertThat(handle.waitUntilStarted(Duration.ofMillis(200))).as("whether the handle of x started").isFalse();
        assertThat(idsDeliveredToX).as("the events delivered to x").isEmpty();
    }

    private Throwable resumeWithoutAThread(Throwable failure) {
        model.replayThreads = runnable -> {
            if (failure instanceof Error error) {
                throw error;
            }
            throw (RuntimeException) failure;
        };
        return catchThrowable(() -> model.resumeSubscription(X));
    }

    private CloudEvent write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event;
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
