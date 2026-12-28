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

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

/**
 * A catch-up listener registered while a stop holds the subscription replaces the earlier one from the next catch-up,
 * so an earlier listener whose resource is closed cannot abandon the replay.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushListenerRegisteredWhileStoppedReplacesTheOldOneTest {

    @Test
    void a_listener_registered_while_stopped_replaces_the_old_one_when_start_replays_again() throws Exception {
        assertNewListenerReplacesOldOne(model -> model.start(true));
    }

    @Test
    void a_listener_registered_while_stopped_replaces_the_old_one_when_resume_replays_again() throws Exception {
        assertNewListenerReplacesOldOne(model -> {
            model.start(false);
            assertThat(model.isRunning("sub")).isFalse();
            model.resumeSubscription("sub");
        });
    }

    @Test
    void a_listener_registered_after_stop_but_before_the_replay_gives_up_the_id_replaces_the_old_one() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(event("1"), event("2"), event("3")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        RecordingListener oldListener = new RecordingListener();
        model.listenForCatchup("sub", oldListener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
                handled.add(ce.getId());
                replayParked.countDown();
                awaitLatch(releaseReplay);
            });
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(oldListener.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            oldListener.close();
            assertThat(model.isRunning("sub")).isTrue();
            RecordingListener newListener = new RecordingListener();
            model.listenForCatchup("sub", newListener);
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning("sub")).isFalse());
            handled.clear();

            assertThatCode(() -> model.start(true)).doesNotThrowAnyException();

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(model.isCatchingUp("sub")).isFalse();
                assertThat(model.isRunning("sub")).isTrue();
                assertThat(handled).containsExactly("1", "2", "3");
            });
            store.write("s2", List.of(event("4")));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).containsExactly("1", "2", "3", "4"));
            List<Call> boundaries = new ArrayList<>(newListener.calls);
            boundaries.removeIf(call -> call.name().equals("alreadyDeliveredByReplay"));
            assertThat(boundaries).extracting(Call::name).containsExactly("catchupStarted", "historyRead");
            assertThat(boundaries.get(1).argument()).isSameAs(boundaries.get(0).argument());
            assertThat(oldListener.calls).isEmpty();
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void the_end_of_a_stopped_replay_tells_a_listener_registered_before_it_gave_up_the_id_nothing() throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(event("1"), event("2"), event("3")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        RecordingListener oldListener = new RecordingListener();
        model.listenForCatchup("sub", oldListener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        try {
            model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
                replayParked.countDown();
                awaitLatch(releaseReplay);
            });
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(oldListener.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            assertThat(model.isRunning("sub")).isTrue();
            RecordingListener newListener = new RecordingListener();
            model.listenForCatchup("sub", newListener);
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning("sub")).isFalse());

            assertThat(newListener.calls).isEmpty();
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    private static void assertNewListenerReplacesOldOne(Consumer<CatchupThenPushSubscriptionModel> restart) throws Exception {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("s1", List.of(event("1"), event("2"), event("3")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);

        RecordingListener oldListener = new RecordingListener();
        model.listenForCatchup("sub", oldListener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
                handled.add(ce.getId());
                replayParked.countDown();
                awaitLatch(releaseReplay);
            });
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(oldListener.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning("sub")).isFalse());
            oldListener.close();

            RecordingListener newListener = new RecordingListener();
            model.listenForCatchup("sub", newListener);
            handled.clear();

            assertThatCode(() -> restart.accept(model)).doesNotThrowAnyException();

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(model.isCatchingUp("sub")).isFalse();
                assertThat(model.isRunning("sub")).isTrue();
                assertThat(handled).containsExactly("1", "2", "3");
            });
            store.write("s2", List.of(event("4")));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).containsExactly("1", "2", "3", "4"));
            List<Call> boundaries = new ArrayList<>(newListener.calls);
            boundaries.removeIf(call -> call.name().equals("alreadyDeliveredByReplay"));
            assertThat(boundaries).extracting(Call::name).containsExactly("catchupStarted", "historyRead");
            assertThat(boundaries.get(1).argument()).isSameAs(boundaries.get(0).argument());
            assertThat(oldListener.calls).isEmpty();
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    private record Call(String name, Object argument) {
    }

    // Stands for a listener whose resource is closed, after which every call fails
    private static final class RecordingListener implements CatchupListener {
        private final List<Call> calls = new CopyOnWriteArrayList<>();
        private volatile boolean closed;

        void close() {
            calls.clear();
            closed = true;
        }

        @Override
        public void catchupStarted(Object episode) {
            record("catchupStarted", episode);
        }

        @Override
        public void historyRead(Object episode) {
            record("historyRead", episode);
        }

        @Override
        public void alreadyDeliveredByReplay(CloudEvent event) {
            record("alreadyDeliveredByReplay", event);
        }

        private void record(String name, Object argument) {
            calls.add(new Call(name, argument));
            if (closed) {
                throw new IllegalStateException("The listener is closed");
            }
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for the latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("Created")
                .build();
    }
}
