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

import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;

/**
 * Internal, not part of the public API. A subscription model whose subscriptions get only the events handed to them in
 * this process, and that keeps no history to replay them from. The {@code InMemorySubscriptionModel} is one. A
 * competing consumer model refuses to compete for a lease over such a model, since a consumer that takes the lease over
 * gets none of the events the previous owner had not handled yet.
 * <p>
 * Found through {@link SubscriptionModelCapability#capability(Class)}, which doesn't unwrap a wrapper for it, so a
 * wrapper declares it only by implementing it.
 */
public interface ProcessLocalSubscriptions extends SubscriptionModelCapability {
}
