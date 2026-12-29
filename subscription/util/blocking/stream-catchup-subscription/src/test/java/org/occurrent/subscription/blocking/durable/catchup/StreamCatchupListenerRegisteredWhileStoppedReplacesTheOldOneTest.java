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
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

/**
 * A listener registered while its subscription doesn't run replaces the earlier one from the next catch-up start, so an
 * earlier listener whose resource is closed by then can't fail the replay that runs again. A replay only runs again
 * when it was stopped before it went live, so the subscription is stopped while the action holds the first event.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupListenerRegisteredWhileStoppedReplacesTheOldOneTest {

    private static final String X = "x";

    private final CountDownLatch actionHoldsTheFirstEvent = new CountDownLatch(1);
    private final CountDownLatch actionMayReturn = new CountDownLatch(1);
    private final AtomicBoolean holdTheNextEvent = new AtomicBoolean(true);
    private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
    private final ClosableListener oldListener = new ClosableListener();
    private final ClosableListener newListener = new ClosableListener();
    private final List<String> history = new ArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void subscribe_x_and_hold_its_replay_in_the_action() throws InterruptedException {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(new HookedSubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        for (int i = 0; i < 3; i++) {
            history.add(write());
        }
        model.listenForCatchup(X, oldListener);
        model.subscribe(X, StartAtTime.beginningOfTime(), this::action);
        assertThat(actionHoldsTheFirstEvent.await(10, TimeUnit.SECONDS)).as("whether the replay of x reached its action").isTrue();
        assertThat(oldListener.started).as("episodes the old listener saw start before x was stopped").hasSize(1);
    }

    @AfterEach
    void shut_down() {
        actionMayReturn.countDown();
        model.shutdown();
        inMemory.shutdown();
    }

    @Test
    void a_listener_registered_while_x_is_paused_replaces_the_old_one_when_the_resume_runs_the_replay_again() {
        // Given x paused during its replay, and the resource of the old listener closed
        model.pauseSubscription(X);
        oldListener.close();
        actionMayReturn.countDown();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(model.isRunning(X)).as("whether x runs after the pause").isFalse());

        // When a new listener is registered and x is resumed
        model.listenForCatchup(X, newListener);
        Subscription resumed = model.resumeSubscription(X);

        // Then
        assertThat(resumed.waitUntilStarted(Duration.ofSeconds(10))).as("whether the resumed replay of x started").isTrue();
        assertThatTheReplayWentLiveTellingOnlyTheNewListener();
    }

    @Test
    void a_listener_registered_while_the_model_is_stopped_replaces_the_old_one_when_the_start_runs_the_replay_again() {
        // Given the model stopped during the replay of x, and the resource of the old listener closed
        model.stop();
        oldListener.close();
        actionMayReturn.countDown();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(model.isRunning(X)).as("whether x runs after the stop").isFalse());

        // When a new listener is registered and the model is started
        model.listenForCatchup(X, newListener);
        model.start(true);

        // Then
        assertThatTheReplayWentLiveTellingOnlyTheNewListener();
    }

    @Test
    void a_listener_registered_after_a_pause_but_before_the_action_returns_replaces_the_old_one() {
        // Given x paused while its action still holds the first event, and the resource of the old listener closed
        model.pauseSubscription(X);
        oldListener.close();
        assertThat(model.isRunning(X)).as("whether x still reads as running after the pause").isTrue();
        assertThat(model.isPaused(X)).as("whether x reads as paused after the pause").isTrue();

        // When a new listener is registered before the action returns and x is then resumed
        model.listenForCatchup(X, newListener);
        actionMayReturn.countDown();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(model.isRunning(X)).as("whether x runs after the action returned").isFalse());

        // Then
        assertThatCode(() -> model.resumeSubscription(X)).as("resume of x").doesNotThrowAnyException();
        assertThatTheReplayWentLiveTellingOnlyTheNewListener();
    }

    @Test
    void the_end_of_a_paused_replay_tells_a_listener_registered_before_the_action_returned_nothing() {
        // Given x paused while its action still holds the first event
        model.pauseSubscription(X);
        assertThat(model.isRunning(X)).as("whether x still reads as running after the pause").isTrue();

        // When a new listener is registered and the action returns
        model.listenForCatchup(X, newListener);
        actionMayReturn.countDown();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(model.isRunning(X)).as("whether x runs after the action returned").isFalse());

        // Then
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(newListener.started).as("episodes the new listener saw start").isEmpty();
            assertThat(newListener.historyRead).as("episodes whose history the new listener saw read").isEmpty();
            assertThat(newListener.alreadyDelivered).as("replayed events the new listener was told about").isEmpty();
        });
    }

    private void assertThatTheReplayWentLiveTellingOnlyTheNewListener() {
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(newListener.historyRead).as("episodes whose history the new listener saw read").hasSize(1);
            assertThat(model.isCatchingUp(X)).as("whether x still catches up").isFalse();
        });
        assertThat(newListener.started).as("episodes the new listener saw start").hasSize(1);
        assertThat(newListener.historyRead.get(0)).as("episode whose history was read").isSameAs(newListener.started.get(0));

        String liveEvent = write();
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(received).as("events the action of x received").containsAll(history).contains(liveEvent));
        assertThat(oldListener.callsAfterClose).as("calls to the old listener after its resource was closed").isEmpty();
    }

    private void action(CloudEvent event) {
        if (holdTheNextEvent.compareAndSet(true, false)) {
            actionHoldsTheFirstEvent.countDown();
            try {
                if (!actionMayReturn.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("action not released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
        received.add(event.getId());
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        eventStore.write(UUID.randomUUID().toString(), List.of(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build()));
        return id;
    }

    private static final class ClosableListener implements CatchupListener {
        private final CopyOnWriteArrayList<Object> started = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<Object> historyRead = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<String> callsAfterClose = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<CloudEvent> alreadyDelivered = new CopyOnWriteArrayList<>();
        private volatile boolean closed;

        private void close() {
            closed = true;
        }

        @Override
        public void catchupStarted(Object episode) {
            failWhenClosed("catchupStarted");
            started.add(episode);
        }

        @Override
        public void historyRead(Object episode) {
            failWhenClosed("historyRead");
            historyRead.add(episode);
        }

        @Override
        public void alreadyDeliveredByReplay(CloudEvent event) {
            failWhenClosed("alreadyDeliveredByReplay");
            alreadyDelivered.add(event);
        }

        private void failWhenClosed(String call) {
            if (closed) {
                callsAfterClose.add(call);
                throw new RuntimeException("closed listener called: " + call);
            }
        }
    }
}
