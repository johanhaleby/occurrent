package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.entry;
import static org.awaitility.Awaitility.await;

class CatchupThenPushSubscriptionModelMarkerDeleteFailureTest {

    @Test
    void a_cancel_whose_marker_delete_fails_keeps_the_subscription_and_a_cancel_tried_again_makes_the_next_subscribe_replay_the_history() {
        // Given
        InMemoryCheckpointStorage backing = new InMemoryCheckpointStorage();
        AtomicInteger deleteFailuresLeft = new AtomicInteger(1);
        CheckpointStorage marker = new CheckpointStorage() {
            @Override
            public Checkpoint read(String subscriptionId) {
                return backing.read(subscriptionId);
            }

            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition writeCondition) {
                return backing.save(subscriptionId, checkpoint, writeCondition);
            }

            @Override
            public OptionalLong writeVersion(String subscriptionId) {
                return backing.writeVersion(subscriptionId);
            }

            @Override
            public boolean exists(String subscriptionId) {
                return backing.exists(subscriptionId);
            }

            @Override
            public void delete(String subscriptionId) {
                if (deleteFailuresLeft.getAndDecrement() > 0) {
                    throw new IllegalStateException("The marker store is unavailable");
                }
                backing.delete(subscriptionId);
            }
        };
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("stream", List.of(event("1"), event("2")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        List<String> first = new CopyOnWriteArrayList<>();
        model.subscribe("projection", null, StartAt.subscriptionModelDefault(), e -> first.add(e.getId())).waitUntilStarted();
        assertThat(backing.exists("projection")).as("the marker once the first subscription has caught up").isTrue();

        // When
        Throwable cancelFailure = catchThrowable(() -> model.cancelSubscription("projection"));

        // Then
        assertThat(cancelFailure).as("the cancel whose marker delete failed").hasMessage("The marker store is unavailable");
        assertThat(model.isRunning("projection")).as("the subscription a cancel whose marker delete failed was asked to cancel runs").isTrue();
        store.write("stream", List.of(event("3")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(first).as("events delivered to the subscription whose cancel failed").containsExactly("1", "2", "3"));

        model.cancelSubscription("projection");
        List<String> afterTheCancel = new CopyOnWriteArrayList<>();
        model.subscribe("projection", null, StartAt.subscriptionModelDefault(), e -> afterTheCancel.add(e.getId())).waitUntilStarted();
        store.write("stream", List.of(event("4")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(afterTheCancel).as("events delivered to the subscription made after the cancel that was tried again").containsExactly("1", "2", "3", "4"));
    }

    @Test
    void events_held_during_the_replay_are_delivered_after_a_restart_when_the_marker_save_failed_after_storing_the_marker() {
        // Given
        InMemoryCheckpointStorage backing = new InMemoryCheckpointStorage();
        AtomicBoolean firstSaveFailsAfterStoring = new AtomicBoolean(true);
        CheckpointStorage marker = new CheckpointStorage() {
            @Override
            public Checkpoint read(String subscriptionId) {
                return backing.read(subscriptionId);
            }

            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition writeCondition) {
                Checkpoint saved = backing.save(subscriptionId, checkpoint, writeCondition);
                if (firstSaveFailsAfterStoring.compareAndSet(true, false)) {
                    throw new IllegalStateException("The marker store accepted the marker and then failed");
                }
                return saved;
            }

            @Override
            public OptionalLong writeVersion(String subscriptionId) {
                return backing.writeVersion(subscriptionId);
            }

            @Override
            public boolean exists(String subscriptionId) {
                return backing.exists(subscriptionId);
            }

            @Override
            public void delete(String subscriptionId) {
                backing.delete(subscriptionId);
            }
        };
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("stream", List.of(event("1"), event("2")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        List<String> first = new CopyOnWriteArrayList<>();
        AtomicBoolean written = new AtomicBoolean();

        // When the catch-up, holding the events written while its replay runs, fails after the marker was stored
        Throwable failure = catchThrowable(() -> model.subscribe("projection", null, StartAt.subscriptionModelDefault(), e -> {
            first.add(e.getId());
            if (written.compareAndSet(false, true)) {
                store.write("stream", List.of(event("3"), event("4")));
            }
        }).waitUntilStarted());
        assertThat(failure).as("failure of the first catch-up").hasStackTraceContaining("The marker store accepted the marker and then failed");
        assertThat(first).as("events delivered by the failed catch-up").doesNotContain("3", "4");
        boolean markerStoredAfterTheFailure = backing.exists("projection");

        // A restart is a fresh model over the same event store and marker storage
        PushSubscriptionModel restartedFeed = new PushSubscriptionModel();
        restartedFeed.liveFeedReady();
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(store, restartedFeed, marker);
        List<String> afterTheRestart = new CopyOnWriteArrayList<>();
        restarted.subscribe("projection", null, StartAt.subscriptionModelDefault(), e -> afterTheRestart.add(e.getId())).waitUntilStarted();

        // Then
        assertThat(afterTheRestart)
                .as("events delivered after the restart (failed catch-up delivered %s, marker stored after the failure: %s)", first, markerStoredAfterTheFailure)
                .contains("3", "4");
    }

    @Test
    void a_catch_up_whose_marker_confirmation_save_failed_delivers_live_events_and_replays_the_history_after_a_restart() {
        // Given
        InMemoryCheckpointStorage backing = new InMemoryCheckpointStorage();
        AtomicInteger saves = new AtomicInteger();
        CheckpointStorage marker = new CheckpointStorage() {
            @Override
            public Checkpoint read(String subscriptionId) {
                return backing.read(subscriptionId);
            }

            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition writeCondition) {
                if (saves.incrementAndGet() == 2) {
                    throw new IllegalStateException("The marker store is unavailable");
                }
                return backing.save(subscriptionId, checkpoint, writeCondition);
            }

            @Override
            public OptionalLong writeVersion(String subscriptionId) {
                return backing.writeVersion(subscriptionId);
            }

            @Override
            public boolean exists(String subscriptionId) {
                return backing.exists(subscriptionId);
            }

            @Override
            public void delete(String subscriptionId) {
                backing.delete(subscriptionId);
            }
        };
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        store.write("stream", List.of(event("1"), event("2")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        List<String> first = new CopyOnWriteArrayList<>();
        Map<String, Integer> handlerInvocations = new ConcurrentHashMap<>();

        // When
        Throwable failure = catchThrowable(() -> model.subscribe("projection", null, StartAt.subscriptionModelDefault(), e -> {
            handlerInvocations.merge(e.getId(), 1, Integer::sum);
            first.add(e.getId());
        }).waitUntilStarted());

        // Then
        assertThat(failure).as("failure of the catch-up whose marker confirmation save failed").isNull();
        store.write("stream", List.of(event("3")));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(first).as("events delivered to the subscription whose marker confirmation save failed").containsExactly("1", "2", "3"));

        // A restart is a fresh model over the same event store and marker storage
        PushSubscriptionModel restartedFeed = new PushSubscriptionModel();
        restartedFeed.liveFeedReady();
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(store, restartedFeed, marker);
        List<String> afterTheRestart = new CopyOnWriteArrayList<>();
        restarted.subscribe("projection", null, StartAt.subscriptionModelDefault(), e -> {
            handlerInvocations.merge(e.getId(), 1, Integer::sum);
            afterTheRestart.add(e.getId());
        }).waitUntilStarted();

        assertThat(handlerInvocations)
                .as("handler invocations per event across the restart, where the replay applies already applied events again")
                .containsOnly(entry("1", 2), entry("2", 2), entry("3", 2));
        assertThat(afterTheRestart).as("events delivered after the restart").containsExactly("1", "2", "3");
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }
}
