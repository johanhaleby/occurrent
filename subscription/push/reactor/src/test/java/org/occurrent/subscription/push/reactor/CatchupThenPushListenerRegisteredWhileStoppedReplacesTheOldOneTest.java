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

package org.occurrent.subscription.push.reactor;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

/**
 * A catch-up listener registered after a stop replaces the earlier one from the next catch-up, so the replay succeeds
 * even though the earlier listener's resource is closed.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushListenerRegisteredWhileStoppedReplacesTheOldOneTest {

    @Test
    void a_listener_registered_after_stop_but_before_the_replay_gives_up_the_id_replaces_the_old_one() throws Exception {
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = readerWithHistory();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        RecordingListener oldListener = new RecordingListener();
        model.listenForCatchup("sub", oldListener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            subscribeParking(model, handled, replayParked, releaseReplay);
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

            assertRestartReplaysToLiveTellingOnlyTheNewListener(model, reader, feed, handled, oldListener, newListener);
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_listener_registered_after_the_stopped_replay_gave_up_the_id_replaces_the_old_one() throws Exception {
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = readerWithHistory();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, null);
        RecordingListener oldListener = new RecordingListener();
        model.listenForCatchup("sub", oldListener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            subscribeParking(model, handled, replayParked, releaseReplay);
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(oldListener.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning("sub")).isFalse());
            oldListener.close();
            RecordingListener newListener = new RecordingListener();
            model.listenForCatchup("sub", newListener);
            handled.clear();

            assertRestartReplaysToLiveTellingOnlyTheNewListener(model, reader, feed, handled, oldListener, newListener);
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void the_end_of_a_stopped_replay_tells_a_listener_registered_before_it_gave_up_the_id_nothing() throws Exception {
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(readerWithHistory(), feed, null);
        RecordingListener oldListener = new RecordingListener();
        model.listenForCatchup("sub", oldListener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        try {
            subscribeParking(model, new CopyOnWriteArrayList<>(), replayParked, releaseReplay);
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

    @Test
    void the_same_listener_registered_again_while_stopped_hears_the_history_read_when_the_restart_resumes_after_a_marker() throws Exception {
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = readerWithHistory();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, storage);
        RecordingListener listener = new RecordingListener();
        model.listenForCatchup("sub", listener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            subscribeParking(model, handled, replayParked, releaseReplay);
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(listener.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isCatchingUp("sub")).isFalse());
            model.listenForCatchup("sub", listener);
            assertThat(listener.calls).extracting(Call::name).containsExactly("catchupStarted");
            storage.save("sub", GlobalCheckpoint.of(1)).block(Duration.ofSeconds(5));
            handled.clear();
            model.start(true);

            // Replayed after the marker, so this restart starts no episode of its own
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(model.isCatchingUp("sub")).isFalse();
                assertThat(model.isRunning("sub")).isTrue();
                assertThat(handled).containsExactly("2", "3");
            });
            // Checked before the live event is sent, so the listener has left history mode when it arrives
            assertThat(listener.calls).extracting(Call::name).containsExactly("catchupStarted", "historyRead");
            assertThat(listener.calls.get(1).argument()).isSameAs(listener.calls.get(0).argument());

            reader.append(List.of(event("4")));
            feed.accept(event("4")).block(Duration.ofSeconds(5));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).containsExactly("2", "3", "4"));
            assertThat(listener.calls).filteredOn(call -> !call.name().equals("alreadyDeliveredByReplay"))
                    .extracting(Call::name).containsExactly("catchupStarted", "historyRead");
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_restart_that_resumes_after_a_marker_completes_when_the_history_read_of_the_old_listener_throws_after_a_new_one_is_registered_while_stopped() throws Exception {
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = readerWithHistory();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, storage);
        RecordingListener oldListener = new RecordingListener();
        model.listenForCatchup("sub", oldListener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            subscribeParking(model, handled, replayParked, releaseReplay);
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(oldListener.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isCatchingUp("sub")).isFalse());
            oldListener.close();
            RecordingListener newListener = new RecordingListener();
            model.listenForCatchup("sub", newListener);
            storage.save("sub", GlobalCheckpoint.of(1)).block(Duration.ofSeconds(5));
            handled.clear();
            assertThatCode(() -> model.start(true)).doesNotThrowAnyException();

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(model.isCatchingUp("sub")).as("catching up").isFalse();
                assertThat(model.isRunning("sub")).as("running").isTrue();
                assertThat(handled).containsExactly("2", "3");
            });
            assertThat(oldListener.calls).extracting(Call::name).containsExactly("historyRead");

            reader.append(List.of(event("4")));
            feed.accept(event("4")).block(Duration.ofSeconds(5));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).containsExactly("2", "3", "4"));
            assertThat(newListener.calls).isEmpty();
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_restart_that_resumes_after_a_marker_fails_when_the_history_read_of_the_listener_that_stays_registered_throws() throws Exception {
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = readerWithHistory();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, storage);
        RecordingListener listener = new RecordingListener();
        model.listenForCatchup("sub", listener);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            subscribeParking(model, handled, replayParked, releaseReplay);
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(listener.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isCatchingUp("sub")).isFalse());
            listener.close();
            storage.save("sub", GlobalCheckpoint.of(1)).block(Duration.ofSeconds(5));

            handled.clear();
            model.start(true);

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isCatchingUp("sub")).as("catching up").isFalse());
            assertThat(listener.calls).extracting(Call::name).containsExactly("historyRead");
            assertThat(handled).as("replayed after the marker").isEmpty();
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    @Test
    void every_listener_of_the_stopped_replay_hears_its_history_read_when_a_new_listener_and_one_of_them_are_registered_while_stopped() throws Exception {
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = readerWithHistory();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, storage);
        RecordingListener listenerA = new RecordingListener();
        RecordingListener listenerB = new RecordingListener();
        model.listenForCatchup("sub", listenerA);
        model.listenForCatchup("sub", listenerB);

        CountDownLatch replayParked = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            subscribeParking(model, handled, replayParked, releaseReplay);
            assertThat(replayParked.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(listenerA.calls).extracting(Call::name).containsExactly("catchupStarted");
            assertThat(listenerB.calls).extracting(Call::name).containsExactly("catchupStarted");

            model.stop();
            releaseReplay.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isCatchingUp("sub")).isFalse());
            RecordingListener listenerC = new RecordingListener();
            model.listenForCatchup("sub", listenerC);
            model.listenForCatchup("sub", listenerA);
            storage.save("sub", GlobalCheckpoint.of(1)).block(Duration.ofSeconds(5));
            handled.clear();
            model.start(true);

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(model.isCatchingUp("sub")).isFalse();
                assertThat(model.isRunning("sub")).isTrue();
                assertThat(handled).containsExactly("2", "3");
            });
            assertHeardOneEpisodeStartAndEnd(listenerA);
            assertHeardOneEpisodeStartAndEnd(listenerB);
            assertThat(listenerC.calls).extracting(Call::name).doesNotContain("historyRead");

            reader.append(List.of(event("4")));
            feed.accept(event("4")).block(Duration.ofSeconds(5));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).containsExactly("2", "3", "4"));
            assertHeardOneEpisodeStartAndEnd(listenerA);
            assertHeardOneEpisodeStartAndEnd(listenerB);
            assertThat(listenerC.calls).extracting(Call::name).doesNotContain("historyRead");
        } finally {
            releaseReplay.countDown();
            model.shutdown();
        }
    }

    private static void assertHeardOneEpisodeStartAndEnd(RecordingListener listener) {
        List<Call> boundaries = new ArrayList<>(listener.calls);
        boundaries.removeIf(call -> call.name().equals("alreadyDeliveredByReplay"));
        assertThat(boundaries).extracting(Call::name).containsExactly("catchupStarted", "historyRead");
        assertThat(boundaries.get(1).argument()).isSameAs(boundaries.get(0).argument());
    }

    private static void subscribeParking(CatchupThenPushSubscriptionModel model, List<String> handled,
                                         CountDownLatch replayParked, CountDownLatch releaseReplay) {
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> Mono.<Void>fromRunnable(() -> {
            handled.add(ce.getId());
            replayParked.countDown();
            awaitLatch(releaseReplay);
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    private static void assertRestartReplaysToLiveTellingOnlyTheNewListener(CatchupThenPushSubscriptionModel model,
                                                                            InMemoryReactivePositionOrderedReader reader,
                                                                            PushSubscriptionModel feed,
                                                                            List<String> handled,
                                                                            RecordingListener oldListener,
                                                                            RecordingListener newListener) {
        assertThatCode(() -> model.start(true)).doesNotThrowAnyException();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(model.isCatchingUp("sub")).isFalse();
            assertThat(model.isRunning("sub")).isTrue();
            assertThat(handled).containsExactly("1", "2", "3");
        });
        reader.append(List.of(event("4")));
        feed.accept(event("4")).block(Duration.ofSeconds(5));

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).containsExactly("1", "2", "3", "4"));
        List<Call> boundaries = new ArrayList<>(newListener.calls);
        boundaries.removeIf(call -> call.name().equals("alreadyDeliveredByReplay"));
        assertThat(boundaries).extracting(Call::name).containsExactly("catchupStarted", "historyRead");
        assertThat(boundaries.get(1).argument()).isSameAs(boundaries.get(0).argument());
        assertThat(oldListener.calls).isEmpty();
    }

    private static InMemoryReactivePositionOrderedReader readerWithHistory() {
        InMemoryReactivePositionOrderedReader reader = new InMemoryReactivePositionOrderedReader();
        reader.append(List.of(event("1"), event("2"), event("3")));
        return reader;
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
