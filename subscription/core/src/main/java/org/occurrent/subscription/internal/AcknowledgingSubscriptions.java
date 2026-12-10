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

package org.occurrent.subscription.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.SubscriptionFilter;

/**
 * Internal, not part of the public API. A subscription model whose named subscribe takes a {@link GoverningCheckpoint}
 * holding {@link AcknowledgedEvidence}, suppresses the live copies of the events in it, and moves its position past each
 * of them, see ADR 192. A catch-up hands the evidence of its reconciliation to such a model, and keeps it to itself for
 * any other model.
 */
@NullMarked
public interface AcknowledgingSubscriptions {

    /**
     * Whether {@code asSeenByCaller} is this instance of the exact class that implements the protocol, rather than a
     * subclass or a proxy that may not.
     */
    boolean acknowledgesFor(Object asSeenByCaller);

    /**
     * The scope evidence recorded for a named subscribe of {@code subscriptionId} with {@code filter} on this model is
     * bound to. {@code route} names the catch-up route that records it.
     */
    AcknowledgedEvidence.Scope acknowledgementScope(String subscriptionId, String route, @Nullable SubscriptionFilter filter);

    /**
     * Whether {@code model} takes evidence, as seen by the caller holding it.
     */
    static boolean acknowledges(@Nullable Object model) {
        return model instanceof AcknowledgingSubscriptions acknowledging && acknowledging.acknowledgesFor(model);
    }

}
