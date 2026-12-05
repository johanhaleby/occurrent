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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A durable model refuses a subscribe for a newer write version stored, and the cancel in the model under it fails, so
 * that model still holds the subscription. When this node then wins the lease with a newer version and subscribes
 * again, the durable model stores that version with the checkpoint stored before the wrapped model delivers anything,
 * so a save by the node that stored the older version, and may still have one on its way, is refused.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CompetingConsumerGrantAfterARefusedWriteWhoseCancelFailedOverDurableTest {

    private static final String NODE = "this-node";
    private static final String ID = "subscription";
    private static final Checkpoint OTHER_NODES_POSITION = new StringBasedCheckpoint("other-nodes-position");
    private static final long OLD_VERSION = 2;
    private static final long OTHER_NODES_VERSION = 3;
    private static final long NEWEST_VERSION = 4;

    private final AtomicLong versionOfThisNodesLease = new AtomicLong(OLD_VERSION);
    private final Strategy strategy = new Strategy();
    private final Live live = new Live();
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final List<OptionalLong> versionStoredWhenAnEventWasDelivered = new CopyOnWriteArrayList<>();
    private CompetingConsumerSubscriptionModel model;

    @AfterEach
    void shutdown() {
        if (model != null) {
            model.shutdown();
        }
    }

    @Test
    void the_newest_lease_version_is_stored_before_the_first_delivery_after_a_grant_that_follows_a_refused_write_whose_cancel_failed() {
        // Given a subscribe refused for a newer version stored, whose cancel in the wrapped model failed
        aRefusedSubscribeWhoseCancelFailed();

        // When this node wins the lease with a newer version and subscribes again, and an event is delivered
        subscribeAfterTheGrantOfTheNewestLease();
        live.deliver("event-1", "position-1");

        // Then
        assertAll(
                () -> assertThat(versionStoredWhenAnEventWasDelivered).as("versions stored when the first event reached the action").containsExactly(OptionalLong.of(NEWEST_VERSION)),
                () -> assertThat(storage.writeVersion(ID)).as("stored version").hasValue(NEWEST_VERSION),
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(new StringBasedCheckpoint("position-1"))
        );
    }

    @Test
    void a_late_save_with_the_older_version_is_refused_after_a_grant_that_follows_a_refused_write_whose_cancel_failed() {
        // Given a subscribe refused for a newer version stored, whose cancel in the wrapped model failed
        aRefusedSubscribeWhoseCancelFailed();

        // When this node wins the lease with a newer version and subscribes again, and the old holder's delayed save comes
        subscribeAfterTheGrantOfTheNewestLease();
        Throwable saveOfTheOldHolder = catchThrowable(() -> storage.save(ID, new StringBasedCheckpoint("old-holders-position"), CheckpointWriteCondition.notOlderThan(OTHER_NODES_VERSION)));

        // Then
        assertAll(
                () -> assertThat(saveOfTheOldHolder).as("save with the older version").isInstanceOf(CheckpointWriteConditionNotFulfilledException.class),
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(OTHER_NODES_POSITION),
                () -> assertThat(storage.writeVersion(ID)).as("stored version").hasValue(NEWEST_VERSION)
        );
    }

    private void aRefusedSubscribeWhoseCancelFailed() {
        storage.save(ID, OTHER_NODES_POSITION, CheckpointWriteCondition.notOlderThan(OTHER_NODES_VERSION));
        DurableSubscriptionModel durable = new DurableSubscriptionModel(live, storage, id -> OptionalLong.of(versionOfThisNodesLease.get()));
        model = new CompetingConsumerSubscriptionModel(durable, strategy);
        strategy.grantOnRegister = true;
        live.failTheNextCancel.set(true);
        Throwable refused = catchThrowable(() -> model.subscribe(NODE, ID, null, StartAt.subscriptionModelDefault(), cloudEvent -> versionStoredWhenAnEventWasDelivered.add(storage.writeVersion(ID))));
        assertThat(refused).as("thrown by the subscribe that was refused").isInstanceOf(CheckpointWriteConditionNotFulfilledException.class);
        assertThat(live.isRunning(ID)).as("running in the wrapped model after the refusal").isFalse();
        assertThat(storage.writeVersion(ID)).as("stored version after the refusal").hasValue(OTHER_NODES_VERSION);
        strategy.holders.clear();
    }

    private void subscribeAfterTheGrantOfTheNewestLease() {
        versionOfThisNodesLease.set(NEWEST_VERSION);
        model.subscribe(NODE, ID, null, StartAt.subscriptionModelDefault(), cloudEvent -> versionStoredWhenAnEventWasDelivered.add(storage.writeVersion(ID)));
        await().untilAsserted(() -> assertThat(live.isRunning(ID)).as("running in the wrapped model after the grant").isTrue());
    }

    // Grants the lease on register when told to
    private static final class Strategy implements CompetingConsumerStrategy {
        final Set<String> holders = ConcurrentHashMap.newKeySet();
        private final List<CompetingConsumerListener> listeners = new CopyOnWriteArrayList<>();
        volatile boolean grantOnRegister;

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            if (grantOnRegister) {
                holders.add(subscriptionId);
                return true;
            }
            return false;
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
            listeners.add(listenerConsumer);
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
            listeners.remove(listenerConsumer);
        }

        @Override
        public void shutdown() {
        }
    }

    // A live model that holds a subscription made paused until it is resumed, delivers the
    // events a test hands it, and fails the cancel once when told to
    private static final class Live implements CheckpointAwareSubscriptionModel {
        final AtomicBoolean failTheNextCancel = new AtomicBoolean();
        private final Map<String, Consumer<CloudEvent>> subscribed = new ConcurrentHashMap<>();
        private final Set<String> paused = ConcurrentHashMap.newKeySet();

        void deliver(String eventId, String position) {
            CloudEvent event = CloudEventBuilder.v1().withId(eventId).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
            subscribed.get(ID).accept(new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint(position)));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            subscribed.put(subscriptionId, action);
            paused.remove(subscriptionId);
            return subscription(subscriptionId);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            subscribe(subscriptionId, filter, startAt, action);
            paused.add(subscriptionId);
            return subscription(subscriptionId);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return null;
        }

        @Override
        public void stop() {
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return subscribed.containsKey(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            paused.remove(subscriptionId);
            return subscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            paused.add(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            if (failTheNextCancel.getAndSet(false)) {
                throw new IllegalStateException("cancel failed once");
            }
            subscribed.remove(subscriptionId);
            paused.remove(subscriptionId);
        }

        private static Subscription subscription(String subscriptionId) {
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }
    }
}
