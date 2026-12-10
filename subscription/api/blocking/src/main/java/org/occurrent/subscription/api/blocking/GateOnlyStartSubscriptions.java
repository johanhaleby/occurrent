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

package org.occurrent.subscription.api.blocking;

import org.jspecify.annotations.NullMarked;

import java.util.Optional;

/**
 * A subscription model that can start without touching any of its subscriptions. A catch-up subscription model starts
 * the model it wraps this way and then resumes each of its own subscriptions one by one, so the model beneath never
 * opens a subscription that a replay is about to hand over.
 * <p>
 * {@link #startGateOnly()} must open no subscription, resume none, and call no code that belongs to one, such as an
 * action, a listener or a {@code StartAt.dynamic(..)} function. A wrapper may implement this only when it passes the
 * call straight to a model beneath it that implements it too, and it has to answer {@link #capability(Class)} with
 * nothing when that model doesn't. A model that resumes anything of its own on start, such as a competing consumer
 * that takes back a lease, can't implement it.
 * <p>
 * A catch-up subscription model refuses to start, and so does a resume that would start it, when the model it wraps
 * has no such start. Find it with {@link #findIn(SubscriptionModelCapability)}.
 */
@NullMarked
public interface GateOnlyStartSubscriptions extends SubscriptionModelCapability {

    /**
     * Marks the model started, so a subscription that is resumed afterwards gets events, without resuming, opening or
     * calling back any subscription. A subscription that is paused stays paused. Calling it on a model that is
     * already started changes nothing.
     */
    void startGateOnly();

    /**
     * @return Whether the model is started, which {@link #startGateOnly()} makes true unless the model is shut down.
     */
    boolean isRunning();

    /**
     * Waits for {@code resumed}, the handle a resume of {@code subscriptionId} returned after {@link #startGateOnly()},
     * as this model's {@code start(true)} waits for each subscription it resumes, and throws what that wait throws,
     * such as a start position the model refused once the resume had returned. A catch-up subscription model whose
     * {@code start(true)} resumes its subscriptions itself calls this without holding any lock, so its start waits and
     * fails as this model's {@code start(true)} would. The default waits for nothing, as fits a model whose
     * {@code start(true)} doesn't wait for what it resumes.
     *
     * @param subscriptionId The subscription that was resumed.
     * @param resumed        The handle that resume returned.
     */
    default void waitAsStartDoes(String subscriptionId, Subscription resumed) {
    }

    /**
     * The model's own start without resuming, without looking beneath a {@link SubscriptionModelWrapper} that doesn't
     * implement it, since such a wrapper would never hear about the start.
     *
     * @param subscriptionModel The model to ask.
     * @return The start, or empty if {@code subscriptionModel} has none.
     */
    static Optional<GateOnlyStartSubscriptions> findIn(SubscriptionModelCapability subscriptionModel) {
        return subscriptionModel.capability(GateOnlyStartSubscriptions.class);
    }
}
