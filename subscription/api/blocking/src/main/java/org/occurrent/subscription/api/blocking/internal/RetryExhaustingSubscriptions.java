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
     * Whether the retry strategy gave up on the run this model has running for {@code subscriptionId}. It answers
     * {@code false} when the model doesn't run the subscription, and for a run that still retries.
     *
     * @param subscriptionId The subscription to ask about.
     * @return {@code true} once the running run of the subscription has stopped retrying.
     */
    boolean hasStoppedRetrying(String subscriptionId);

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
