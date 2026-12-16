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

package org.occurrent.subscription.api.blocking.internal;

import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;

/**
 * Waits for the handle of a resumed subscription as the live model does when it starts paused subscriptions.
 * The catch-up model calls this after giving back its lock and the subscription's claim.
 */
@FunctionalInterface
public interface WaitForSubscriptionStart extends SubscriptionModelCapability {
    void waitAsStartDoes(String subscriptionId, Subscription resumed);
}
