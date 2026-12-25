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
 * that can stop taking the lease of one competing consumer while it goes on renewing that lease if this node holds it.
 * A competing consumer model calls {@link #stopAcquiringLease(String, String)} when a pause or a stop has to wait for
 * deliveries still running before it gives the lease up, so a lease this node holds stays with it while those deliveries
 * run, and a lease it lost is not taken back for a consumer that delivers nothing. The model then unregisters the
 * consumer once the deliveries have ended, whatever {@code hasLock} answers meanwhile, or calls
 * {@link #resumeAcquiringLease(String, String)} when the consumer is resumed first. With a strategy that doesn't
 * implement this, the model unregisters such a consumer as soon as {@code hasLock} answers {@code false}, since the
 * strategy would otherwise take the lease back for it.
 * <p>
 * It composes with {@link StoppableLeaseAcquisition}: a consumer takes a lease only while neither stop applies to it.
 */
public interface StoppableSubscriptionLeaseAcquisition {

    /**
     * Stops taking the lease of the given consumer while this node doesn't hold it. A lease this node holds goes on
     * being renewed until it is lost, released or unregistered, and so does a lease that an attempt already under way
     * when this is called gets. A register of the consumer still tries to take the lease, and an unregister ends the
     * stop. Calling it again does nothing more.
     *
     * @param subscriptionId The id of the subscription
     * @param subscriberId   The id of the subscriber
     */
    void stopAcquiringLease(String subscriptionId, String subscriberId);

    /**
     * Ends a stop that {@link #stopAcquiringLease(String, String)} began, so the consumer takes the lease again as soon
     * as it is free. Does nothing when no stop applies to the consumer.
     *
     * @param subscriptionId The id of the subscription
     * @param subscriberId   The id of the subscriber
     */
    void resumeAcquiringLease(String subscriptionId, String subscriberId);
}
