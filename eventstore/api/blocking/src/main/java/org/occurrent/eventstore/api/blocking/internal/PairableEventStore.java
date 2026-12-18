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

package org.occurrent.eventstore.api.blocking.internal;

import org.jspecify.annotations.NullMarked;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;

/**
 * Internal, not part of the public API. An event store in the same process as the push feed its listener calls, which
 * a catch-up subscription can read from a cursor of its own instead of taking the events the listener routes. The
 * store's positions must become visible together with their events and in commit order, so every position up to
 * {@link PositionOrderedReader#currentPosition()} is either readable or will never be. The in-memory event store is
 * the one store that does this.
 */
@NullMarked
public interface PairableEventStore extends PositionOrderedReader {

    /**
     * Calls the store's listener with an empty {@link CommitNotification}, so a push feed the listener reaches learns
     * which store feeds it before anything subscribes.
     */
    void announceToListener();

    /**
     * Keeps the store append-only until the returned handle runs. While any claim is held, an operation that deletes or
     * changes a stored event, or resets the positions, throws an {@link IllegalStateException} before it changes
     * anything, because a cursor over the positions would otherwise skip or misread events. Running the handle more
     * than once releases the claim once.
     *
     * @param owner Named in the exception message, so the refused caller knows what holds the store.
     * @return Releases the claim.
     */
    Runnable claimAppendOnly(String owner);
}
