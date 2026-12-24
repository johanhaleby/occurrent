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

/**
 * Internal, not part of the public API. A {@link org.occurrent.subscription.api.blocking.CompetingConsumerStrategy}
 * that can stop taking new leases while it goes on renewing the leases it holds. A competing consumer model calls
 * {@link #stopAcquiringLeases()} as its {@code shutdown()} begins, so the leases of the subscriptions it still delivers
 * stay with this node while it waits for those deliveries, and calls the strategy's own {@code shutdown()} once that
 * wait is over. A strategy that doesn't implement this is shut down as the model's {@code shutdown()} begins.
 */
public interface StoppableLeaseAcquisition {

    /**
     * Stops taking leases this node doesn't hold, ends a registration or a removal of a lease waiting between two
     * attempts, and makes each later one a single attempt. The leases this node holds go on being renewed until the
     * strategy is shut down. Calling it again does nothing more.
     */
    void stopAcquiringLeases();
}
