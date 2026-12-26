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

package org.occurrent.subscription.blocking.competingconsumers;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.DrainingSubscriptions;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A competing consumer model over a catch-up model, stopped from inside the action of a subscription that replays. The
 * stop is a call from a replay thread of the catch-up model, so it takes effect once the action has returned instead
 * of throwing.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CompetingConsumerStopFromAReplayActionOverCatchupTest {

    private static final String NODE = "node";
    private static final String ID = "subscription";
    private static final Duration EVENTUALLY = Duration.ofSeconds(10);
    private static final Duration HOLD_THE_ACTION_OPEN = Duration.ofMillis(1500);
    // Clearly past the about one second a pause of the catch-up model waits for a replay action under way
    private static final Duration PAST_THE_BOUNDED_PAUSE_WAIT = Duration.ofSeconds(3);

    private InMemorySubscriptionModel inMemory;
    private StreamCatchupSubscriptionModel catchup;
    private CompetingConsumerSubscriptionModel competing;
    private final List<Node> nodes = new CopyOnWriteArrayList<>();

    @BeforeEach
    void create_a_competing_consumer_model_over_a_catchup_model_over_an_in_memory_model_with_some_history() {
        inMemory = new InMemorySubscriptionModel();
        catchup = new StreamCatchupSubscriptionModel(new LiveModel(inMemory), new History(1), new CatchupSubscriptionModelConfig(100));
        competing = new CompetingConsumerSubscriptionModel(catchup, new GrantingStrategy());
    }

    @AfterEach
    void shutdown() {
        try {
            nodes.forEach(Node::shutdown);
        } finally {
            try {
                competing.shutdown();
            } finally {
                inMemory.shutdown();
            }
        }
    }

    @Test
    @Timeout(40)
    void a_stop_of_the_competing_consumer_model_from_the_action_of_a_replay_throws_nothing_and_stops_both_models_once_the_action_has_returned() throws InterruptedException {
        // Given
        AtomicReference<@Nullable Throwable> thrown = new AtomicReference<>();
        CountDownLatch actionReturned = new CountDownLatch(1);

        // When
        competing.subscribe(NODE, ID, null, StartAtTime.beginningOfTime(), event -> {
            try {
                competing.stop();
            } catch (Throwable e) {
                thrown.set(e);
            } finally {
                actionReturned.countDown();
            }
        });

        // Then
        assertThat(actionReturned.await(20, TimeUnit.SECONDS)).as("the action of the replay ran and returned").isTrue();
        assertThat(thrown.get()).as("what stop() on the competing consumer model threw when called from the action of a replay").isNull();
        await().atMost(EVENTUALLY).untilAsserted(() -> {
            assertThat(catchup.isRunning()).as("whether the catch-up model runs once the action has returned").isFalse();
            assertThat(competing.isRunning()).as("whether the competing consumer model runs once the action has returned").isFalse();
        });
    }

    @Test
    @Timeout(60)
    void a_stop_from_the_action_of_a_replay_over_several_events_hands_the_lease_on_only_once_the_action_has_returned_and_the_stopped_node_delivers_nothing_more() throws InterruptedException {
        // Given two nodes that share one lease, the second of which waits for it
        SharedLease lease = new SharedLease();
        List<Delivery> deliveries = new CopyOnWriteArrayList<>();
        CountDownLatch secondNodeWaits = new CountDownLatch(1);
        CountDownLatch secondNodeDelivers = new CountDownLatch(1);
        AtomicBoolean firstEvent = new AtomicBoolean(true);
        AtomicReference<@Nullable Throwable> stopThrew = new AtomicReference<>();
        Node first = new Node("node-1", lease, 3);
        Node second = new Node("node-2", lease, 3);
        nodes.add(first);
        nodes.add(second);
        long begin = System.nanoTime();
        first.competing.subscribe(first.name, ID, null, StartAtTime.beginningOfTime(), event -> {
            long started = System.nanoTime();
            try {
                if (firstEvent.compareAndSet(true, false)) {
                    secondNodeWaits.await(10, TimeUnit.SECONDS);
                    try {
                        first.competing.stop();
                    } catch (Throwable e) {
                        stopThrew.set(e);
                    }
                    // The action stays open, so a lease given up inside stop() lets the second node deliver meanwhile
                    secondNodeDelivers.await(HOLD_THE_ACTION_OPEN.toMillis(), TimeUnit.MILLISECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                deliveries.add(new Delivery(first.name, event.getId(), started, System.nanoTime()));
            }
        });

        // When the second node subscribes, and the first node's action stops the first node on the first event
        second.competing.subscribe(second.name, ID, null, StartAtTime.beginningOfTime(), event -> {
            long started = System.nanoTime();
            secondNodeDelivers.countDown();
            deliveries.add(new Delivery(second.name, event.getId(), started, System.nanoTime()));
        });
        secondNodeWaits.countDown();
        boolean secondNodeDelivered = waitUpTo(EVENTUALLY, () -> deliveries.stream().anyMatch(delivery -> delivery.node.equals(second.name)));
        waitUpTo(Duration.ofSeconds(1), () -> deliveries.stream().filter(delivery -> delivery.node.equals(second.name)).count() == 3);

        // Then
        String timeline = timeline(begin, deliveries, lease);
        List<Delivery> byTheFirstNode = deliveries.stream().filter(delivery -> delivery.node.equals(first.name)).toList();
        List<Delivery> byTheSecondNode = deliveries.stream().filter(delivery -> delivery.node.equals(second.name)).toList();
        long firstNodeDeliveredLastAt = byTheFirstNode.stream().mapToLong(delivery -> delivery.endedAt).max().orElse(Long.MIN_VALUE);
        assertThat(stopThrew.get()).as("what stop() threw when called from the action of the replay").isNull();
        assertThat(secondNodeDelivered).as("whether the second node delivered once the first gave up the lease. " + timeline).isTrue();
        assertAll(
                () -> assertThat(byTheFirstNode).as("what the first node delivered, which is nothing after the event whose action stopped it. " + timeline)
                        .extracting(delivery -> delivery.eventId).containsExactly("history-1"),
                () -> assertThat(byTheSecondNode).as("what the second node delivered before the first node's last delivery ended. " + timeline)
                        .noneMatch(delivery -> delivery.startedAt < firstNodeDeliveredLastAt)
        );
    }

    @Test
    @Timeout(60)
    void a_pause_while_a_replay_action_runs_past_the_bounded_pause_wait_keeps_the_lease_until_the_action_has_returned_so_no_other_node_delivers_the_event_again() throws InterruptedException {
        // Given two nodes that share one lease, the first of which replays an event whose action is held open, and the second of which waits for the lease
        SharedLease lease = new SharedLease();
        List<Delivery> deliveries = new CopyOnWriteArrayList<>();
        CountDownLatch theActionHandlesTheEvent = new CountDownLatch(1);
        CountDownLatch letTheActionReturn = new CountDownLatch(1);
        CountDownLatch theActionHasReturned = new CountDownLatch(1);
        Node first = new Node("node-1", lease, 1, DrainingLiveModel::new, new CatchupSubscriptionModelConfig(100));
        Node second = new Node("node-2", lease, 1, DrainingLiveModel::new, new CatchupSubscriptionModelConfig(100));
        nodes.add(first);
        nodes.add(second);
        long begin = System.nanoTime();
        first.competing.subscribe(first.name, ID, null, StartAtTime.beginningOfTime(), event -> {
            long started = System.nanoTime();
            theActionHandlesTheEvent.countDown();
            try {
                letTheActionReturn.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                deliveries.add(new Delivery(first.name, event.getId(), started, System.nanoTime()));
                theActionHasReturned.countDown();
            }
        });
        second.competing.subscribe(second.name, ID, null, StartAtTime.beginningOfTime(), event -> deliveries.add(new Delivery(second.name, event.getId(), System.nanoTime(), System.nanoTime())));
        assertThat(theActionHandlesTheEvent.await(10, TimeUnit.SECONDS)).as("whether the first node's action began to handle the replayed event").isTrue();

        // When the first node's subscription is paused, and its action is still handling the event once the bounded pause wait is over
        first.competing.pauseSubscription(ID);
        boolean theSecondNodeTookOverWhileTheActionRan = waitUpTo(PAST_THE_BOUNDED_PAUSE_WAIT, () -> lease.hasLock(ID, second.name) || deliveredBy(second, deliveries));
        boolean theActionStillRan = theActionHasReturned.getCount() == 1;
        letTheActionReturn.countDown();

        // Then
        String timeline = timeline(begin, deliveries, lease);
        assertThat(theActionStillRan).as("whether the first node's action still handled the event when the second node was looked at. " + timeline).isTrue();
        assertThat(theSecondNodeTookOverWhileTheActionRan).as("whether the second node got the lease or delivered while the first node's action still handled the event. " + timeline).isFalse();
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(lease.hasLock(ID, second.name)).as("whether the second node holds the lease once the first node's action has returned. " + timeline(begin, deliveries, lease)).isTrue());
    }

    @Test
    @Timeout(60)
    void a_pause_while_a_replay_action_runs_over_a_live_model_that_does_not_know_the_subscription_yet_keeps_the_lease_until_the_action_has_returned() throws InterruptedException {
        // Given two nodes that share one lease over live models that hold nothing for the subscription during the replay, the first of which replays an event whose action is held open
        SharedLease lease = new SharedLease();
        List<Delivery> deliveries = new CopyOnWriteArrayList<>();
        CountDownLatch theActionHandlesTheEvent = new CountDownLatch(1);
        CountDownLatch letTheActionReturn = new CountDownLatch(1);
        CountDownLatch theActionHasReturned = new CountDownLatch(1);
        Node first = new Node("node-1", lease, 1, UnknownIdDrainingLiveModel::new, new CatchupSubscriptionModelConfig(100));
        Node second = new Node("node-2", lease, 1, UnknownIdDrainingLiveModel::new, new CatchupSubscriptionModelConfig(100));
        nodes.add(first);
        nodes.add(second);
        long begin = System.nanoTime();
        first.competing.subscribe(first.name, ID, null, StartAtTime.beginningOfTime(), event -> {
            long started = System.nanoTime();
            theActionHandlesTheEvent.countDown();
            try {
                letTheActionReturn.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                deliveries.add(new Delivery(first.name, event.getId(), started, System.nanoTime()));
                theActionHasReturned.countDown();
            }
        });
        second.competing.subscribe(second.name, ID, null, StartAtTime.beginningOfTime(), event -> deliveries.add(new Delivery(second.name, event.getId(), System.nanoTime(), System.nanoTime())));
        assertThat(theActionHandlesTheEvent.await(10, TimeUnit.SECONDS)).as("whether the first node's action began to handle the replayed event").isTrue();

        // When the first node's subscription is paused, and its action is still handling the event once the bounded pause wait is over
        first.competing.pauseSubscription(ID);
        boolean theSecondNodeTookOverWhileTheActionRan = waitUpTo(PAST_THE_BOUNDED_PAUSE_WAIT, () -> lease.hasLock(ID, second.name) || deliveredBy(second, deliveries));
        boolean theActionStillRan = theActionHasReturned.getCount() == 1;
        letTheActionReturn.countDown();

        // Then
        String timeline = timeline(begin, deliveries, lease);
        assertThat(theActionStillRan).as("whether the first node's action still handled the event when the second node was looked at. " + timeline).isTrue();
        assertThat(theSecondNodeTookOverWhileTheActionRan).as("whether the second node got the lease or delivered while the first node's action still handled the event. " + timeline).isFalse();
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(lease.hasLock(ID, second.name)).as("whether the second node holds the lease once the first node's action has returned. " + timeline(begin, deliveries, lease)).isTrue());
    }

    @Test
    @Timeout(60)
    void a_pause_while_the_checkpoint_decision_after_a_replay_action_runs_past_the_bounded_pause_wait_keeps_the_lease_until_the_decision_has_returned() throws InterruptedException {
        // Given two nodes that share one lease and one checkpoint storage, the first of which replays an event whose checkpoint decision is held open, and the second of which waits for the lease
        SharedLease lease = new SharedLease();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        List<Delivery> deliveries = new CopyOnWriteArrayList<>();
        CountDownLatch theDecisionIsAsked = new CountDownLatch(1);
        CountDownLatch letTheDecisionReturn = new CountDownLatch(1);
        CountDownLatch theDecisionHasReturned = new CountDownLatch(1);
        CatchupSubscriptionModelConfig whoseDecisionIsHeldOpen = new CatchupSubscriptionModelConfig(100, CheckpointStorageConfig.useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseWhen(event -> {
            theDecisionIsAsked.countDown();
            try {
                letTheDecisionReturn.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                theDecisionHasReturned.countDown();
            }
            return true;
        }));
        CatchupSubscriptionModelConfig whoseDecisionReturnsAtOnce = new CatchupSubscriptionModelConfig(100, CheckpointStorageConfig.useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseWhen(event -> true));
        Node first = new Node("node-1", lease, 1, DrainingLiveModel::new, whoseDecisionIsHeldOpen);
        Node second = new Node("node-2", lease, 1, DrainingLiveModel::new, whoseDecisionReturnsAtOnce);
        nodes.add(first);
        nodes.add(second);
        long begin = System.nanoTime();
        first.competing.subscribe(first.name, ID, null, StartAtTime.beginningOfTime(), event -> deliveries.add(new Delivery(first.name, event.getId(), System.nanoTime(), System.nanoTime())));
        second.competing.subscribe(second.name, ID, null, StartAtTime.beginningOfTime(), event -> deliveries.add(new Delivery(second.name, event.getId(), System.nanoTime(), System.nanoTime())));
        assertThat(theDecisionIsAsked.await(10, TimeUnit.SECONDS)).as("whether the first node's checkpoint decision was asked about the replayed event").isTrue();

        // When the first node's subscription is paused, and its checkpoint decision is still under way once the bounded pause wait is over
        first.competing.pauseSubscription(ID);
        boolean theSecondNodeTookOverWhileTheDecisionRan = waitUpTo(PAST_THE_BOUNDED_PAUSE_WAIT, () -> lease.hasLock(ID, second.name) || deliveredBy(second, deliveries));
        boolean theDecisionStillRan = theDecisionHasReturned.getCount() == 1;
        letTheDecisionReturn.countDown();

        // Then
        String timeline = timeline(begin, deliveries, lease);
        assertThat(theDecisionStillRan).as("whether the first node's checkpoint decision was still under way when the second node was looked at. " + timeline).isTrue();
        assertThat(theSecondNodeTookOverWhileTheDecisionRan).as("whether the second node got the lease or delivered while the first node's checkpoint decision was still under way. " + timeline).isFalse();
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(lease.hasLock(ID, second.name)).as("whether the second node holds the lease once the first node's checkpoint decision has returned. " + timeline(begin, deliveries, lease)).isTrue());
    }

    private static boolean deliveredBy(Node node, List<Delivery> deliveries) {
        return deliveries.stream().anyMatch(delivery -> delivery.node.equals(node.name));
    }

    private String timeline(long begin, List<Delivery> deliveries, SharedLease lease) {
        List<Map.Entry<Long, String>> lines = new ArrayList<>();
        deliveries.forEach(delivery -> lines.add(Map.entry(delivery.startedAt, delivery.node + " delivered " + delivery.eventId + " from " + millis(begin, delivery.startedAt) + " to " + millis(begin, delivery.endedAt))));
        lease.releases.forEach(release -> lines.add(Map.entry(release.at, release.subscriberId + " released the lease at " + millis(begin, release.at) + " on thread " + release.thread)));
        lines.sort(Map.Entry.comparingByKey());
        return "Timeline in ms since the first subscribe: " + lines.stream().map(Map.Entry::getValue).toList();
    }

    private static String millis(long begin, long nanos) {
        return String.format("%.1f", (nanos - begin) / 1_000_000.0);
    }

    @Test
    @Timeout(60)
    void a_shutdown_from_the_action_of_a_replay_returns_at_once_and_hands_the_lease_on_only_once_the_action_has_returned_and_its_position_is_stored() throws InterruptedException {
        // Given two nodes that share one lease and one checkpoint storage, the second of which waits for the lease
        SharedLease lease = new SharedLease();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        ActionThatShutsDown action = new ActionThatShutsDown();
        CatchupSubscriptionModelConfig whosePositionSaveIsHeldOpen = new CatchupSubscriptionModelConfig(100, CheckpointStorageConfig.useCheckpointStorage(storage)
                .andPersistCheckpointDuringCatchupPhaseWhen(event -> {
                    action.holdThePositionSave();
                    return true;
                }));
        CatchupSubscriptionModelConfig whosePositionIsSavedAtOnce = new CatchupSubscriptionModelConfig(100, CheckpointStorageConfig.useCheckpointStorage(storage)
                .andPersistCheckpointDuringCatchupPhaseWhen(event -> true));
        Node first = new Node("node-1", lease, 1, DrainingLiveModel::new, whosePositionSaveIsHeldOpen);
        Node second = new Node("node-2", lease, 1, DrainingLiveModel::new, whosePositionIsSavedAtOnce);
        nodes.add(first);
        nodes.add(second);

        // When the first node's replay action shuts the first node down
        first.competing.subscribe(first.name, ID, null, StartAtTime.beginningOfTime(), event -> action.handle(first, event));
        second.competing.subscribe(second.name, ID, null, StartAtTime.beginningOfTime(), action.recordingDeliveriesOf(second));

        // Then
        action.assertThatTheLeaseIsHandedOnOnlyOnceTheDeliveryHasEnded(lease, storage, first, second);
    }

    @Test
    @Timeout(60)
    void a_shutdown_from_a_replay_action_while_the_subscribe_call_is_still_in_progress_hands_the_lease_on_only_once_the_action_has_returned() throws InterruptedException {
        // Given two nodes that share one lease and one checkpoint storage, where the first node's subscribe call is held after it has started the replay
        // until shutdown() has begun to shut the catch-up model down, and that shutdown is held until the subscribe call has paused the replay
        CountDownLatch firstHasStartedTheReplay = new CountDownLatch(1);
        CountDownLatch catchupShutdownBegun = new CountDownLatch(1);
        CountDownLatch subscribeHasPausedOrEnded = new CountDownLatch(1);
        SharedLease lease = new SharedLease();
        Runnable notYetWatched = lease.whenGivenUp;
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        ActionThatShutsDown action = new ActionThatShutsDown();
        CatchupSubscriptionModelConfig whosePositionSaveIsHeldOpen = new CatchupSubscriptionModelConfig(100, CheckpointStorageConfig.useCheckpointStorage(storage)
                .andPersistCheckpointDuringCatchupPhaseWhen(event -> {
                    action.holdThePositionSave();
                    return true;
                }));
        CatchupSubscriptionModelConfig whosePositionIsSavedAtOnce = new CatchupSubscriptionModelConfig(100, CheckpointStorageConfig.useCheckpointStorage(storage)
                .andPersistCheckpointDuringCatchupPhaseWhen(event -> true));
        Node first = new Node("node-1", lease, inMemory -> new StreamCatchupSubscriptionModel(new DrainingLiveModel(inMemory), new History(1), whosePositionSaveIsHeldOpen) {
            @Override
            public Subscription resumeSubscription(String subscriptionId) {
                // The competing consumer model starts the replay by resuming the subscription it made paused
                Subscription resumed = super.resumeSubscription(subscriptionId);
                firstHasStartedTheReplay.countDown();
                ActionThatShutsDown.awaitUninterruptedly(catchupShutdownBegun);
                await().atMost(Duration.ofSeconds(20)).until(() -> lease.whenGivenUp != notYetWatched);
                return resumed;
            }

            @Override
            public void pauseSubscription(String subscriptionId) {
                try {
                    super.pauseSubscription(subscriptionId);
                } finally {
                    subscribeHasPausedOrEnded.countDown();
                }
            }

            @Override
            public void shutdown() {
                catchupShutdownBegun.countDown();
                ActionThatShutsDown.awaitUninterruptedly(subscribeHasPausedOrEnded);
                super.shutdown();
            }
        });
        Node second = new Node("node-2", lease, 1, DrainingLiveModel::new, whosePositionIsSavedAtOnce);
        nodes.add(first);
        nodes.add(second);

        // When the first node's replay action shuts the first node down while the subscribe call is still in progress
        Thread subscribing = new Thread(() -> {
            try {
                first.competing.subscribe(first.name, ID, null, StartAtTime.beginningOfTime(), event -> action.handle(first, event));
            } finally {
                subscribeHasPausedOrEnded.countDown();
            }
        }, "node-1-subscribing");
        subscribing.setDaemon(true);
        subscribing.start();
        assertThat(firstHasStartedTheReplay.await(20, TimeUnit.SECONDS)).as("whether the first node's subscribe call started the replay").isTrue();
        second.competing.subscribe(second.name, ID, null, StartAtTime.beginningOfTime(), action.recordingDeliveriesOf(second));

        // Then
        action.assertThatTheLeaseIsHandedOnOnlyOnceTheDeliveryHasEnded(lease, storage, first, second);
    }

    @Test
    @Timeout(60)
    void a_shutdown_from_the_action_of_a_live_delivery_returns_at_once_and_hands_the_lease_on_only_once_the_action_has_returned_and_its_position_is_stored() throws InterruptedException {
        // Given two nodes without history that share one lease and one checkpoint storage, over live models that count a delivery as under way until its position is stored
        SharedLease lease = new SharedLease();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        ActionThatShutsDown action = new ActionThatShutsDown();
        Node first = new Node("node-1", lease, 0, inMemory -> new TrackingDrainingLiveModel(inMemory, () -> {
            action.holdThePositionSave();
            storage.save(ID, new StringBasedCheckpoint("after the live event"));
        }), new CatchupSubscriptionModelConfig(100));
        Node second = new Node("node-2", lease, 0, inMemory -> new TrackingDrainingLiveModel(inMemory, () -> {
        }), new CatchupSubscriptionModelConfig(100));
        nodes.add(first);
        nodes.add(second);
        Subscription subscription = first.competing.subscribe(first.name, ID, null, StartAtTime.beginningOfTime(), event -> action.handle(first, event));
        second.competing.subscribe(second.name, ID, null, StartAtTime.beginningOfTime(), action.recordingDeliveriesOf(second));
        assertThat(subscription.waitUntilStarted(EVENTUALLY)).as("whether the first node's subscription went live").isTrue();

        // When the first node's action shuts the first node down on a live event
        first.inMemory.accept(List.of(CloudEventBuilder.v1().withId("live").withSource(URI.create("urn:test")).withType("test.event").build()));

        // Then
        action.assertThatTheLeaseIsHandedOnOnlyOnceTheDeliveryHasEnded(lease, storage, first, second);
    }

    // An action that shuts down its own node and is then held open, followed by the save of its position, which is held open too
    private static final class ActionThatShutsDown {
        private static final Duration AT_ONCE = Duration.ofSeconds(2);
        // Both together stay well within the 5 seconds a shutdown allows its deliveries to end in
        private static final Duration HELD_OPEN = Duration.ofSeconds(1);

        private final CountDownLatch shutdownReturned = new CountDownLatch(1);
        private final CountDownLatch letTheActionReturn = new CountDownLatch(1);
        private final CountDownLatch actionReturned = new CountDownLatch(1);
        private final CountDownLatch letThePositionBeSaved = new CountDownLatch(1);
        private final AtomicReference<Duration> shutdownTook = new AtomicReference<>();
        private final AtomicReference<@Nullable Throwable> shutdownThrew = new AtomicReference<>();
        private final List<Delivery> deliveries = new CopyOnWriteArrayList<>();

        private void handle(Node node, CloudEvent event) {
            long started = System.nanoTime();
            try {
                node.competing.shutdown();
            } catch (Throwable e) {
                shutdownThrew.set(e);
            }
            shutdownTook.set(Duration.ofNanos(System.nanoTime() - started));
            shutdownReturned.countDown();
            awaitUninterruptedly(letTheActionReturn);
            deliveries.add(new Delivery(node.name, event.getId(), started, System.nanoTime()));
            actionReturned.countDown();
        }

        private void holdThePositionSave() {
            awaitUninterruptedly(letThePositionBeSaved);
        }

        private Consumer<CloudEvent> recordingDeliveriesOf(Node node) {
            return event -> deliveries.add(new Delivery(node.name, event.getId(), System.nanoTime(), System.nanoTime()));
        }

        private static void awaitUninterruptedly(CountDownLatch latch) {
            try {
                latch.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void assertThatTheLeaseIsHandedOnOnlyOnceTheDeliveryHasEnded(SharedLease lease, InMemoryCheckpointStorage storage, Node first, Node second) throws InterruptedException {
            AtomicReference<String> storedWhenGivenUp = new AtomicReference<>();
            lease.whenGivenUp = () -> storedWhenGivenUp.compareAndSet(null, String.valueOf(storage.read(ID)));
            BooleanSupplier takenOver = () -> lease.hasLock(ID, second.name) || deliveredBy(second, deliveries);

            assertThat(shutdownReturned.await(20, TimeUnit.SECONDS)).as("whether shutdown() returned to the action that called it").isTrue();
            boolean takenOverWhileTheActionRan = waitUpTo(HELD_OPEN, takenOver);
            letTheActionReturn.countDown();
            boolean actionHasReturned = actionReturned.await(10, TimeUnit.SECONDS);
            boolean takenOverWhileThePositionWasSaved = waitUpTo(HELD_OPEN, takenOver);
            letThePositionBeSaved.countDown();
            boolean handedOn = waitUpTo(AT_ONCE, () -> lease.hasLock(ID, second.name));

            assertAll("lease releases: " + lease.releases,
                    () -> assertThat(shutdownThrew.get()).as("what shutdown() threw when called from the action").isNull(),
                    () -> assertThat(shutdownTook.get()).as("how long shutdown() took to return to the action").isLessThan(AT_ONCE),
                    () -> assertThat(actionHasReturned).as("whether the action returned").isTrue(),
                    () -> assertThat(takenOverWhileTheActionRan).as("whether the second node got the lease or delivered while the action still ran").isFalse(),
                    () -> assertThat(takenOverWhileThePositionWasSaved).as("whether the second node got the lease or delivered before the position was stored").isFalse(),
                    () -> assertThat(handedOn).as("whether the second node got the lease soon after the delivery ended").isTrue(),
                    () -> assertThat(storedWhenGivenUp.get()).as("the position stored when the first node gave up the lease").isNotNull().isNotEqualTo("null")
            );
        }
    }

    private static boolean waitUpTo(Duration timeout, BooleanSupplier condition) {
        try {
            await().atMost(timeout).pollInterval(5, TimeUnit.MILLISECONDS).until(condition::getAsBoolean);
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    private record Delivery(String node, String eventId, long startedAt, long endedAt) {
    }

    private record Release(String subscriberId, long at, String thread) {
    }

    // A catch-up model over a live model of its own, under a competing consumer model of its own
    private static final class Node {
        private final String name;
        private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
        private final StreamCatchupSubscriptionModel catchup;
        private final CompetingConsumerSubscriptionModel competing;

        private Node(String name, CompetingConsumerStrategy strategy, int events) {
            this(name, strategy, events, LiveModel::new, new CatchupSubscriptionModelConfig(100));
        }

        private Node(String name, CompetingConsumerStrategy strategy, int events, Function<InMemorySubscriptionModel, LiveModel> liveModel, CatchupSubscriptionModelConfig config) {
            this(name, strategy, inMemory -> new StreamCatchupSubscriptionModel(liveModel.apply(inMemory), new History(events), config));
        }

        private Node(String name, CompetingConsumerStrategy strategy, Function<InMemorySubscriptionModel, StreamCatchupSubscriptionModel> catchupModel) {
            this.name = name;
            this.catchup = catchupModel.apply(inMemory);
            this.competing = new CompetingConsumerSubscriptionModel(catchup, strategy);
        }

        private void shutdown() {
            try {
                competing.shutdown();
            } finally {
                inMemory.shutdown();
            }
        }
    }

    // One lease for each subscription, held by one subscriber at a time. Giving it up grants it to the subscriber that has waited longest, which is told on a thread of the strategy's own
    private static final class SharedLease implements CompetingConsumerStrategy {
        private final Map<String, String> holders = new HashMap<>();
        private final Map<String, Deque<String>> waiting = new HashMap<>();
        private final List<CompetingConsumerListener> listeners = new CopyOnWriteArrayList<>();
        // Daemon threads, since a node that shuts down leaves the lease of the other nodes working
        private final ExecutorService notifier = Executors.newSingleThreadExecutor(task -> {
            Thread thread = new Thread(task, "shared-lease-notifier");
            thread.setDaemon(true);
            return thread;
        });
        private final List<Release> releases = new CopyOnWriteArrayList<>();
        private volatile Runnable whenGivenUp = () -> {
        };

        @Override
        public synchronized boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            String holder = holders.putIfAbsent(subscriptionId, subscriberId);
            if (holder == null || holder.equals(subscriberId)) {
                return true;
            }
            Deque<String> queue = waiting.computeIfAbsent(subscriptionId, __ -> new ArrayDeque<>());
            if (!queue.contains(subscriberId)) {
                queue.add(subscriberId);
            }
            return false;
        }

        @Override
        public synchronized void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            waiting.getOrDefault(subscriptionId, new ArrayDeque<>()).remove(subscriberId);
            giveUp(subscriptionId, subscriberId);
        }

        @Override
        public synchronized void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            giveUp(subscriptionId, subscriberId);
        }

        @Override
        public synchronized boolean hasLock(String subscriptionId, String subscriberId) {
            return subscriberId.equals(holders.get(subscriptionId));
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
            listeners.add(listenerConsumer);
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
            listeners.remove(listenerConsumer);
        }

        @Override
        public void shutdown() {
        }

        private void giveUp(String subscriptionId, String subscriberId) {
            if (!holders.remove(subscriptionId, subscriberId)) {
                return;
            }
            releases.add(new Release(subscriberId, System.nanoTime(), Thread.currentThread().getName()));            whenGivenUp.run();
            String next = waiting.getOrDefault(subscriptionId, new ArrayDeque<>()).poll();
            if (next != null) {
                holders.put(subscriptionId, next);
                notifier.execute(() -> listeners.forEach(listener -> listener.onConsumeGranted(subscriptionId, next)));
            }
        }
    }

    // The history a replay reads, whichever way it asks for it
    private static final class History implements EventStoreQueries, CatchupReads {
        private final List<CloudEvent> history;

        private History(int events) {
            this.history = IntStream.rangeClosed(1, events).<CloudEvent>mapToObj(number -> CloudEventBuilder.v1().withId(events == 1 ? "history" : "history-" + number)
                    .withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.parse("2026-01-01T00:00:00Z").plusSeconds(number)).build()).toList();
        }

        @Override
        public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
            return new CatchupReadScope() {
                @Override
                public @Nullable String liveStart() {
                    return null;
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Stream.empty();
                }

                @Override
                public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
                    return History.this.query(filter, skip, limit, sortBy);
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
            return history.stream().skip(skip).limit(limit);
        }

        @Override
        public long count(Filter filter) {
            return history.size();
        }

        @Override
        public boolean exists(Filter filter) {
            return !history.isEmpty();
        }
    }

    private static final class GrantingStrategy implements CompetingConsumerStrategy {
        private final Set<String> holders = ConcurrentHashMap.newKeySet();

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            holders.add(subscriptionId);
            return true;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            holders.remove(subscriptionId);
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            holders.remove(subscriptionId);
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            return holders.contains(subscriptionId);
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
        }
    }

    // A live model that tells it has no delivery under way, so what a competing consumer model waits for after a pause is the catch-up model's replay alone
    private static final class DrainingLiveModel extends LiveModel implements DrainingSubscriptions {
        private DrainingLiveModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
            return Optional.of(CompletableFuture.completedFuture(null));
        }
    }

    // A live model that answers as the MongoDB models do for a subscription it holds no entry for, which is the case until the replay hands over to it
    private static final class UnknownIdDrainingLiveModel extends LiveModel implements DrainingSubscriptions {
        private UnknownIdDrainingLiveModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
            return Optional.empty();
        }
    }

    // A live model that counts a delivery as under way until its action has returned and its position is stored
    private static final class TrackingDrainingLiveModel extends LiveModel implements DrainingSubscriptions {
        private final Map<String, CompletableFuture<Void>> underWay = new ConcurrentHashMap<>();
        private final Runnable storePosition;

        private TrackingDrainingLiveModel(InMemorySubscriptionModel delegate, Runnable storePosition) {
            super(delegate);
            this.storePosition = storePosition;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return super.subscribe(subscriptionId, filter, startAt, event -> {
                CompletableFuture<Void> delivery = new CompletableFuture<>();
                underWay.put(subscriptionId, delivery);
                try {
                    action.accept(event);
                    storePosition.run();
                } finally {
                    delivery.complete(null);
                }
            });
        }

        @Override
        public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
            return Optional.of(underWay.getOrDefault(subscriptionId, CompletableFuture.completedFuture(null)));
        }
    }

    // A live model that takes any position the catch-up model hands it and starts from now
    private static class LiveModel implements CheckpointAwareSubscriptionModel {
        private final InMemorySubscriptionModel delegate;

        private LiveModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("live start read now");
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }
}
