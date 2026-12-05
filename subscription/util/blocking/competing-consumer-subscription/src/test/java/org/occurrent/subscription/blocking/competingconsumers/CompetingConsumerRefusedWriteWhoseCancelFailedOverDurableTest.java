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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.Checkpoint;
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

import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A durable model refuses a subscribe for a newer write version stored, cancels the subscription in the model under it
 * and the cancel fails, so the model under it still holds the subscription paused. The competing consumer model must not
 * record that subscription as waiting for the lease, since a later grant would find it held. The subscribe throws the
 * refusal with the failed cancel suppressed.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CompetingConsumerRefusedWriteWhoseCancelFailedOverDurableTest {

    private static final String NODE = "this-node";
    private static final String ID = "subscription";
    private static final long THIS_NODES_VERSION = 2;
    private static final long STORED_VERSION = 3;

    private final Strategy strategy = new Strategy();
    private final Holding wrapped = new Holding();
    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private CompetingConsumerSubscriptionModel model;

    @AfterEach
    void shutdown() {
        if (model != null) {
            model.shutdown();
        }
    }

    @Test
    void a_subscribe_refused_for_a_newer_write_version_whose_cancel_in_the_wrapped_model_failed_throws_the_refusal_with_the_failed_cancel_suppressed() {
        // Given a checkpoint stored with a newer write version than this node's lease, and a wrapped model whose cancel fails
        aModelWhoseWrappedModelFailsTheCancelAfterTheRefusal();

        // When
        Throwable thrown = catchThrowable(this::subscribe);

        // Then
        assertAll(
                () -> assertThat(thrown).as("thrown by subscribe").isInstanceOf(CheckpointWriteConditionNotFulfilledException.class),
                () -> assertThat(thrown.getSuppressed()).as("suppressed by the refusal").anyMatch(suppressed -> isOrIsCausedBy(suppressed, wrapped.cancelFailure)),
                () -> assertThat(wrapped.isPaused(ID)).as("the wrapped model still holds the subscription paused").isTrue()
        );
    }

    @Test
    void a_subscribe_refused_for_a_newer_write_version_whose_cancel_in_the_wrapped_model_failed_is_not_waiting_for_the_lease() {
        // Given
        aModelWhoseWrappedModelFailsTheCancelAfterTheRefusal();
        catchThrowable(this::subscribe);

        // When the lease is granted with a version newer than the stored one
        strategy.grantTheLeaseToThisNode();

        // Then nothing was recorded as waiting for the lease
        assertAll(
                () -> assertThat(strategy.registrations).as("registered as a candidate for the lease").isEmpty(),
                () -> assertThat(wrapped.resumeCalls.get()).as("resumes of the subscription in the wrapped model").isZero(),
                () -> assertThat(wrapped.isRunning(ID)).as("running in the wrapped model").isFalse()
        );
    }

    private void aModelWhoseWrappedModelFailsTheCancelAfterTheRefusal() {
        storage.save(ID, new StringBasedCheckpoint("other-nodes-position"), CheckpointWriteCondition.notOlderThan(STORED_VERSION));
        DurableSubscriptionModel durable = new DurableSubscriptionModel(wrapped, storage, id -> OptionalLong.of(THIS_NODES_VERSION));
        model = new CompetingConsumerSubscriptionModel(durable, strategy);
        wrapped.failTheNextCancel.set(true);
    }

    private Subscription subscribe() {
        return model.subscribe(NODE, ID, null, StartAt.subscriptionModelDefault(), __ -> {
        });
    }

    private static boolean isOrIsCausedBy(Throwable failure, Throwable expected) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current == expected) {
                return true;
            }
        }
        return false;
    }

    // Holds a subscription paused until it is resumed, and fails the cancel once when told to
    private static final class Holding implements CheckpointAwareSubscriptionModel {
        private final Set<String> paused = ConcurrentHashMap.newKeySet();
        private final Set<String> running = ConcurrentHashMap.newKeySet();
        final AtomicBoolean failTheNextCancel = new AtomicBoolean();
        final AtomicInteger resumeCalls = new AtomicInteger();
        final IllegalStateException cancelFailure = new IllegalStateException("cancel failed once");

        @Override
        public Subscription subscribePaused(String id, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            paused.add(id);
            return handle(id);
        }

        @Override
        public Subscription subscribe(String id, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            running.add(id);
            return handle(id);
        }

        @Override
        public Subscription resumeSubscription(String id) {
            resumeCalls.incrementAndGet();
            paused.remove(id);
            running.add(id);
            return handle(id);
        }

        @Override
        public void pauseSubscription(String id) {
            running.remove(id);
            paused.add(id);
        }

        @Override
        public void cancelSubscription(String id) {
            if (failTheNextCancel.getAndSet(false)) {
                throw cancelFailure;
            }
            running.remove(id);
            paused.remove(id);
        }

        @Override
        public boolean isRunning(String id) {
            return running.contains(id);
        }

        @Override
        public boolean isPaused(String id) {
            return paused.contains(id);
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
        }

        @Override
        public void stop() {
        }

        @Override
        public void shutdown() {
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return null;
        }

        private static Subscription handle(String id) {
            return new Subscription() {
                @Override
                public String id() {
                    return id;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }
    }

    // Grants the lease on register, so the consumer holds it while the wrapped model is asked to subscribe
    private final class Strategy implements CompetingConsumerStrategy {
        final Set<String> holders = ConcurrentHashMap.newKeySet();
        final Set<String> registrations = ConcurrentHashMap.newKeySet();
        private final List<CompetingConsumerListener> listeners = new CopyOnWriteArrayList<>();

        void grantTheLeaseToThisNode() {
            holders.add(ID);
            model.onConsumeGranted(ID, NODE);
        }

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            registrations.add(subscriptionId);
            holders.add(subscriptionId);
            return true;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            registrations.remove(subscriptionId);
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
}
