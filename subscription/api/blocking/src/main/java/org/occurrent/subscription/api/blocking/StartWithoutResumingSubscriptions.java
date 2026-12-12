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
 * A subscription model whose {@code start(false)} touches none of its subscriptions. A catch-up subscription model
 * starts the model it wraps with {@code start(false)} and then resumes each of its own subscriptions one by one, so the
 * model beneath never opens a subscription that a replay is about to hand over.
 * <p>
 * The model's {@code start(false)} must open no subscription, resume none, and call no code that belongs to one, such
 * as an action, a listener or a {@code StartAt.dynamic(..)} function. A subclass that overrides {@code start(boolean)}
 * has to keep this. A wrapper may implement this only when its {@code start(false)} passes the call straight to a model
 * beneath it that implements it too, and it has to answer {@link #capability(Class)} with nothing when that model
 * doesn't. A model that resumes anything of its own on start, such as a competing consumer that takes back a lease,
 * can't implement it.
 * <p>
 * The model's {@code start(false)} may call the catch-up subscription model that wraps it, such as its
 * {@code start(..)}, {@code stop()} or {@code shutdown()}, as the catch-up's {@code start(..)} describes. When it makes
 * such a call and then throws, the catch-up can be left replaying history for new subscriptions.
 * <p>
 * When {@code start(false)} throws after it started the model, a catch-up that was stopped before the start stays
 * stopped, unless a start of the catch-up made from inside that {@code start(false)} started it again. A replay that handed over to this model while {@code start(false)} ran isn't taken back, so that
 * subscription keeps getting events though the catch-up reports itself stopped.
 * <p>
 * A catch-up subscription model refuses to start, and so does a resume that would start it, when the model it wraps
 * doesn't implement this. Find it with {@link #findIn(SubscriptionModelCapability)}.
 */
@NullMarked
public interface StartWithoutResumingSubscriptions extends SubscriptionModelCapability {

    /**
     * @return Whether the model is started, which {@code start(false)} makes true unless the model is shut down.
     */
    boolean isRunning();

    /**
     * Waits for {@code resumed}, the handle a resume of {@code subscriptionId} returned after {@code start(false)},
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
     * Whether the model's {@code start(false)} resumes nothing, without looking beneath a
     * {@link SubscriptionModelWrapper} that doesn't implement it, since such a wrapper's {@code start(false)} may do
     * more than pass the call down.
     *
     * @param subscriptionModel The model to ask.
     * @return The model as this capability, or empty if its {@code start(false)} may resume a subscription.
     */
    static Optional<StartWithoutResumingSubscriptions> findIn(SubscriptionModelCapability subscriptionModel) {
        return subscriptionModel.capability(StartWithoutResumingSubscriptions.class);
    }
}
