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

package org.occurrent.broker.api.blocking;

import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * Drives stored events out of the event store into a {@link CloudEventSink}, one durable subscription at a time.
 * The subscription model has to be or wrap a {@link DurableSubscriptionModel}, and a model without one is refused.
 * {@code DurableSubscriptionModel} already persists the checkpoint only once its action returns, and the action here is a call to the sink, so a sink that throws leaves the checkpoint where it
 * was and the event is published again on the next run. That makes publication at least once, provided the sink
 * itself holds to its own contract and does not return until it has confirmed delivery, which is the guarantee to
 * document rather than to try to improve.
 * <p>
 * That guarantee holds for the {@link #forward(String)} and {@link #forward(String, SubscriptionFilter)} overloads,
 * which leave {@code startAt} at the subscription model's default and so read the checkpoint on every start,
 * restart included. The two overloads that take an explicit {@link StartAt} hand that decision to the caller
 * instead, and {@code DurableSubscriptionModel} only consults the checkpoint for its own default position, so a
 * literal position such as {@link StartAt#now()} restarts from there again after a crash rather than resuming, and
 * whatever failed to publish just before the crash is skipped. Pass an explicit {@code startAt} only when the
 * caller tracks its own resume position durably, or accept that restarting loses that guarantee.
 * <p>
 * You can also pass a model that wraps a {@code DurableSubscriptionModel}, such as the
 * {@code CompetingConsumerSubscriptionModel} that the Occurrent Spring Boot starter creates, to
 * {@link #CloudEventForwarder(SubscriptionModel, CloudEventSink)}. {@code forward(..)} subscribes on the model you
 * pass in, so with a competing consumer model only the instance that holds the lease forwards. If you wrap the durable
 * model in a {@link SubscriptionModelWrapper} of your own, the action it passes down must not return before the action
 * it was given has returned, because the checkpoint is saved at that point. The constructor can't check this.
 */
public class CloudEventForwarder {

    private final SubscriptionModel subscriptionModel;
    private final CloudEventSink sink;

    public CloudEventForwarder(DurableSubscriptionModel subscriptionModel, CloudEventSink sink) {
        this.subscriptionModel = requireNonNull(subscriptionModel, DurableSubscriptionModel.class.getSimpleName() + " cannot be null");
        this.sink = requireNonNull(sink, CloudEventSink.class.getSimpleName() + " cannot be null");
    }

    /**
     * Forward from a subscription model that wraps a {@link DurableSubscriptionModel}.
     *
     * @throws IllegalArgumentException if {@code subscriptionModel} is not a {@link DurableSubscriptionModel} and its
     *                                  {@link SubscriptionModelWrapper} chain has none, which includes a chain that
     *                                  loops back on itself
     */
    public CloudEventForwarder(SubscriptionModel subscriptionModel, CloudEventSink sink) {
        this.subscriptionModel = requireDurable(subscriptionModel);
        this.sink = requireNonNull(sink, CloudEventSink.class.getSimpleName() + " cannot be null");
    }

    static SubscriptionModel requireDurable(SubscriptionModel subscriptionModel) {
        requireNonNull(subscriptionModel, SubscriptionModel.class.getSimpleName() + " cannot be null");
        Set<SubscriptionModel> passed = Collections.newSetFromMap(new IdentityHashMap<>());
        SubscriptionModel model = subscriptionModel;
        while (!(model instanceof DurableSubscriptionModel)) {
            if (!(model instanceof SubscriptionModelWrapper wrapper)) {
                throw new IllegalArgumentException("Forwarding requires a " + DurableSubscriptionModel.class.getSimpleName()
                        + ", but " + subscriptionModel.getClass().getName() + " neither is one nor wraps one");
            }
            if (!passed.add(model)) {
                throw new IllegalArgumentException("Forwarding requires a " + DurableSubscriptionModel.class.getSimpleName()
                        + ", but the wrapper chain of " + model.getClass().getName() + " loops back on itself without reaching one");
            }
            model = wrapper.getWrappedSubscriptionModel();
        }
        return subscriptionModel;
    }

    /**
     * Start forwarding at the subscription model's default start position, with no filter.
     */
    public Subscription forward(String subscriptionId) {
        return subscriptionModel.subscribe(subscriptionId, sink::publish);
    }

    /**
     * Start forwarding at {@code startAt}, with no filter. See the class javadoc for what an explicit
     * {@code startAt} costs on a restart.
     */
    public Subscription forward(String subscriptionId, StartAt startAt) {
        return subscriptionModel.subscribe(subscriptionId, startAt, sink::publish);
    }

    /**
     * Start forwarding only events matching {@code filter}, at the subscription model's default start position.
     */
    public Subscription forward(String subscriptionId, @Nullable SubscriptionFilter filter) {
        return subscriptionModel.subscribe(subscriptionId, filter, sink::publish);
    }

    /**
     * Start forwarding only events matching {@code filter}, at {@code startAt}. See the class javadoc for what an
     * explicit {@code startAt} costs on a restart.
     */
    public Subscription forward(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt) {
        return subscriptionModel.subscribe(subscriptionId, filter, startAt, sink::publish);
    }
}
