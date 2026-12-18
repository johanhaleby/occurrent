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

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;

import java.util.AbstractList;
import java.util.List;
import java.util.Objects;
import java.util.RandomAccess;

/**
 * Internal, not part of the public API. The list a {@link PairableEventStore} hands its listener after a commit. It is
 * an ordinary {@code List<CloudEvent>} of the committed events, so a listener that iterates it sees what it always saw,
 * and it also names the store that sent it, so a push feed paired with that store can tell its notifications apart
 * from events fed to it any other way. An empty one is the store announcing itself, see
 * {@link PairableEventStore#announceToListener()}.
 */
@NullMarked
public final class CommitNotification extends AbstractList<CloudEvent> implements RandomAccess {

    private final PairableEventStore store;
    private final List<CloudEvent> events;

    private CommitNotification(PairableEventStore store, List<CloudEvent> events) {
        this.store = Objects.requireNonNull(store, "store cannot be null");
        this.events = List.copyOf(Objects.requireNonNull(events, "events cannot be null"));
    }

    /**
     * The events {@code store} has just committed, in commit order.
     */
    public static CommitNotification of(PairableEventStore store, List<CloudEvent> events) {
        return new CommitNotification(store, events);
    }

    /**
     * The empty notification {@code store} sends to announce itself to its listener.
     */
    public static CommitNotification announcement(PairableEventStore store) {
        return new CommitNotification(store, List.of());
    }

    /**
     * The store that committed these events, compared by identity.
     */
    public PairableEventStore store() {
        return store;
    }

    /**
     * Whether this is the store announcing itself rather than reporting a commit.
     */
    public boolean isAnnouncement() {
        return events.isEmpty();
    }

    @Override
    public CloudEvent get(int index) {
        return events.get(index);
    }

    @Override
    public int size() {
        return events.size();
    }
}
