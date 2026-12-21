/*
 *
 *  Copyright 2026 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.subscription.api.blocking.internal;

import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;

import java.util.Optional;

/**
 * Internal, not part of the public API. A subscription model whose retry strategy can give up opening a subscription
 * while the model keeps it running, so it opens again only after a pause and a resume. The MongoDB change stream models
 * do this, and a catch-up model asks them so its {@code start(true)} stops waiting for such a subscription, as their
 * own {@code start(true)} does.
 */
public interface RetryExhaustingSubscriptions {

    /**
     * Whether the run that a resume of this model returned {@code resumed} for opens nothing more without another
     * resume. A pause, a resume, a cancel or a shutdown ended it, or its retry strategy gave up on it. Since a resume
     * replaces the run, this answers for that run, not for the one that replaced it. For a handle no resume of this
     * model returned, it answers for the run the model has running for {@code subscriptionId}, {@code true} once its
     * retry strategy gave up and {@code false} when the model doesn't run the subscription.
     *
     * @param subscriptionId The subscription {@code resumed} is a handle of.
     * @param resumed        The handle a resume returned.
     * @return {@code true} once the run {@code resumed} stands for can no longer open.
     */
    boolean hasStoppedOpening(String subscriptionId, Subscription resumed);

    /**
     * Finds the model behind {@code subscriptionModel} that implements this interface, unwrapping a
     * {@link SubscriptionModelWrapper} chain until one is found.
     *
     * @param subscriptionModel The subscription model to look in.
     * @return The model, or empty if nothing in the chain implements this interface.
     */
    static Optional<RetryExhaustingSubscriptions> findIn(SubscriptionModelCapability subscriptionModel) {
        SubscriptionModelCapability model = subscriptionModel;
        while (true) {
            if (model instanceof RetryExhaustingSubscriptions found) {
                return Optional.of(found);
            } else if (model instanceof SubscriptionModelWrapper wrapper) {
                model = wrapper.getWrappedSubscriptionModel();
            } else {
                return Optional.empty();
            }
        }
    }
}
