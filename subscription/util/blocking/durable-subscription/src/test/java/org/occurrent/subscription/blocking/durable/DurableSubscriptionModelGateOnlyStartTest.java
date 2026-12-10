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

package org.occurrent.subscription.blocking.durable;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.GateOnlyStartSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The durable model has the gate-only start only when the model it wraps has one, since its start goes there. The
 * one it has starts the model it wraps through that model's gate-only start.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DurableSubscriptionModelGateOnlyStartTest {

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();

    @AfterEach
    void shut_down() {
        inMemory.shutdown();
    }

    @Test
    void has_no_gate_only_start_over_a_model_without_one() {
        DurableSubscriptionModel durable = new DurableSubscriptionModel(new QuietPositionReportingModel(), new InMemoryCheckpointStorage());

        assertThat(GateOnlyStartSubscriptions.findIn(durable)).as("the gate-only start of a durable model over a model without one").isEmpty();
    }

    @Test
    void has_a_gate_only_start_over_a_model_with_one_that_starts_the_model_and_leaves_a_paused_subscription_paused() {
        // Given a durable model over the in-memory model, with a paused subscription, stopped
        DurableSubscriptionModel durable = new DurableSubscriptionModel(new CheckpointAwareInMemory(inMemory), new InMemoryCheckpointStorage());
        durable.subscribe("x", null, StartAt.now(), event -> {
        });
        durable.pauseSubscription("x");
        durable.stop();

        // When it is started through its gate-only start
        GateOnlyStartSubscriptions gate = GateOnlyStartSubscriptions.findIn(durable).orElseThrow();
        gate.startGateOnly();

        // Then the model runs, and x stays paused
        assertThat(gate.isRunning()).as("whether the model runs after the gate-only start").isTrue();
        assertThat(durable.isPaused("x")).as("whether x stays paused").isTrue();
    }

    // The in-memory model with the checkpoint awareness the durable model needs beneath it, passing every call through
    private record CheckpointAwareInMemory(InMemorySubscriptionModel delegate) implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return null;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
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
        public void startGateOnly() {
            delegate.startGateOnly();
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
        public void shutdown() {
            delegate.shutdown();
        }
    }
}
