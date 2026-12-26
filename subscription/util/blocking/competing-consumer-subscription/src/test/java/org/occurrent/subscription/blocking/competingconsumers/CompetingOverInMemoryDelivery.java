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
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.util.Set;
import java.util.function.Consumer;

/**
 * Lets a test run competing consumers over in-memory delivery. {@link CompetingConsumerSubscriptionModel} refuses an
 * {@link InMemorySubscriptionModel} itself, since a new lease owner has no history to replay.
 */
class CompetingOverInMemoryDelivery implements SubscriptionModel, IntrospectableSubscriptions {

    private final InMemorySubscriptionModel inMemory;

    CompetingOverInMemoryDelivery(InMemorySubscriptionModel inMemory) {
        this.inMemory = inMemory;
    }

    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return inMemory.subscribe(subscriptionId, filter, startAt, action);
    }

    @Override
    public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return inMemory.subscribePaused(subscriptionId, filter, startAt, action);
    }

    @Override
    public void cancelSubscription(String subscriptionId) {
        inMemory.cancelSubscription(subscriptionId);
    }

    @Override
    public void stop() {
        inMemory.stop();
    }

    @Override
    public void start() {
        inMemory.start();
    }

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        inMemory.start(resumeSubscriptionsAutomatically);
    }

    @Override
    public boolean isRunning() {
        return inMemory.isRunning();
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return inMemory.isRunning(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        return inMemory.isPaused(subscriptionId);
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        return inMemory.resumeSubscription(subscriptionId);
    }

    @Override
    public void pauseSubscription(String subscriptionId) {
        inMemory.pauseSubscription(subscriptionId);
    }

    @Override
    public void shutdown() {
        inMemory.shutdown();
    }

    @Override
    public Set<String> subscriptionIds() {
        return inMemory.subscriptionIds();
    }
}
