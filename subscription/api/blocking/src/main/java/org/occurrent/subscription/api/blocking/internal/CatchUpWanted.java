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

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. Lets the code that registers a view on a blocking feed withdraw every
 * catch-up of that view on that feed for good. {@code DomainEventFeed} asks, naming itself and the view registered on
 * it, right after its catch-up has counted the stops made so far, and when the two are withdrawn the catch-up returns
 * without waiting for {@code liveFeedReady()}, reading the store or replaying, as a stopped catch-up does. A stop made
 * before that count doesn't stop the catch-up, so code that withdraws a view before it stops the feed always ends the
 * catch-up. Either the catch-up sees the withdrawal, or the stop is newer than the count.
 * The Spring Boot starter withdraws each view it hands to a feed's {@code register(..)} for a catching-up projection as
 * its context closes, and waits only for the catch-ups it ran itself.
 * <p>
 * Naming the view as well as the feed is what lets the starter withdraw before {@code register(..)} has run, or while
 * it runs. A feed whose registration failed, or never ran, holds another view or none, so none of its catch-ups is
 * withdrawn. Asked of the feed and its view rather than the thread, so a catch-up of a withdrawn view is refused
 * whoever asks for it and on whatever thread, a fold or callback of that feed included, and a catch-up of another feed
 * is not. Feeds and views are compared by identity and held weakly, so either can still be collected.
 */
@NullMarked
public final class CatchUpWanted {

    // Locked on every add and read, so a withdrawal is seen by every read that comes after it. Views are compared with
    // ==, since a view's own equals may not be identity.
    private static final Map<Object, List<WeakReference<Object>>> WITHDRAWN = new WeakHashMap<>();

    private CatchUpWanted() {
    }

    /**
     * Withdraws every catch-up of {@code feed} that asks after this call while {@code view} is the view registered on
     * it, whenever it was asked for. Calling it again does nothing.
     *
     * @param feed A feed whose {@code equals} is identity, such as a {@code DomainEventFeed}.
     * @param view The view handed to the feed's {@code register(..)}.
     */
    public static void withdraw(Object feed, Object view) {
        requireNonNull(feed, "feed cannot be null");
        requireNonNull(view, "view cannot be null");
        synchronized (WITHDRAWN) {
            if (stillWanted(feed, view)) {
                WITHDRAWN.computeIfAbsent(feed, __ -> new ArrayList<>()).add(new WeakReference<>(view));
            }
        }
    }

    /**
     * @return {@code false} once {@link #withdraw(Object, Object)} has been called for {@code feed} and {@code view},
     * {@code true} otherwise.
     */
    public static boolean stillWanted(Object feed, Object view) {
        requireNonNull(feed, "feed cannot be null");
        requireNonNull(view, "view cannot be null");
        synchronized (WITHDRAWN) {
            List<WeakReference<Object>> views = WITHDRAWN.get(feed);
            if (views == null) {
                return true;
            }
            for (WeakReference<Object> withdrawn : views) {
                if (withdrawn.get() == view) {
                    return false;
                }
            }
            return true;
        }
    }
}
