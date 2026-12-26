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

import org.jspecify.annotations.NullMarked;

/**
 * Internal, not part of the public API. A subscription that keeps the events admitted to it in the process until its
 * action has settled them, as an in-memory subscription does. A catch-up model asks it before it repositions the
 * subscription, since a reposition replays from a stored position and the events this subscription still keeps would
 * then run after events that came later.
 */
@NullMarked
public interface UnsettledWorkSubscription {

    /**
     * Whether this subscription holds an event whose retries gave up, or keeps admitted events its action has not
     * settled yet.
     *
     * @return {@code true} while such work is outstanding.
     */
    boolean hasUnsettledWork();
}
