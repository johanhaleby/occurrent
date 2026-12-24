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

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Internal, not part of the public API. A subscription model that can tell when the deliveries of a subscription it
 * admitted have ended. A competing consumer model asks it after a pause or a stop, so it gives up the lease only once the
 * event that was being delivered is handled and its position stored, and no other node runs the action for that event at
 * the same time.
 * <p>
 * A model that wraps another implements this by asking the model it wraps, so a caller asks only the outermost model
 * and no layer's own bookkeeping is skipped. Don't look for it further down a wrapper chain.
 */
public interface DrainingSubscriptions {

    /**
     * A future that completes once no delivery of {@code subscriptionId} that this model admitted before the call is
     * still under way. A delivery is under way until the action, its retries, the checkpoint decision (a save, a skip, a
     * failure or an {@code Error}) and any quiet position written for it are done. The call never blocks. Called on the
     * thread of a delivery, the future completes once that delivery has ended.
     *
     * @param subscriptionId The subscription to ask about.
     * @return The future, already complete when nothing is under way, or empty when this model can't tell, in which case
     * the caller goes on as if nothing were under way.
     */
    Optional<CompletableFuture<Void>> drained(String subscriptionId);
}
