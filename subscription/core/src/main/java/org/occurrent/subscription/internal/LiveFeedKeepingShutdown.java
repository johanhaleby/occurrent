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

/**
 * Internal, not part of the public API. Implemented by the catch-up then push models, whose live feed can belong to
 * someone else, such as a feed bean that a Spring context inherits from its parent.
 */
public interface LiveFeedKeepingShutdown {

    /**
     * Shuts the model down but not its live feed. It cancels the subscriptions the model registered on the
     * feed and keeps their catch-up markers. A second call cancels what was subscribed after the first one.
     */
    void shutdownKeepingLiveFeed();
}
