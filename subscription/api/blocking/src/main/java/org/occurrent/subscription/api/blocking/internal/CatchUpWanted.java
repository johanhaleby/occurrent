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

import org.jspecify.annotations.NullMarked;

import java.util.Collections;
import java.util.Set;
import java.util.WeakHashMap;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. Lets the code that owns a blocking feed withdraw every catch-up of that feed
 * for good. {@code DomainEventFeed} asks right after its catch-up has counted the stops made so far, and when the feed
 * is withdrawn the catch-up returns without waiting for {@code liveFeedReady()}, reading the store or replaying, as a
 * stopped catch-up does. A stop made before that count doesn't stop the catch-up, so code that withdraws a feed before
 * it stops it always ends the catch-up. Either the catch-up sees the withdrawal, or the stop is newer than the count.
 * The Spring Boot starter withdraws the feeds it registered a catching-up projection on as its context closes, and
 * waits only for the catch-ups it ran itself.
 * <p>
 * Asked of the feed rather than the thread, so a catch-up of a withdrawn feed is refused whoever asks for it and on
 * whatever thread, a fold or callback of that feed included, and a catch-up of another feed is not. Feeds are compared
 * by identity and held weakly, so a withdrawn feed can still be collected.
 */
@NullMarked
public final class CatchUpWanted {

    // Locked on every add and read, so a withdrawal is seen by every read that comes after it
    private static final Set<Object> WITHDRAWN = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

    private CatchUpWanted() {
    }

    /**
     * Withdraws every catch-up of {@code feed} that asks after this call, whenever it was asked for. Calling it again
     * does nothing.
     *
     * @param feed A feed whose {@code equals} is identity, such as a {@code DomainEventFeed}.
     */
    public static void withdraw(Object feed) {
        WITHDRAWN.add(requireNonNull(feed, "feed cannot be null"));
    }

    /**
     * @return {@code false} once {@link #withdraw(Object)} has been called for {@code feed}, {@code true} otherwise.
     */
    public static boolean stillWanted(Object feed) {
        return !WITHDRAWN.contains(requireNonNull(feed, "feed cannot be null"));
    }
}
