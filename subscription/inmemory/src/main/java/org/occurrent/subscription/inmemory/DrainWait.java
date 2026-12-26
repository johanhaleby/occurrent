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

package org.occurrent.subscription.inmemory;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * One call of {@link InMemorySubscriptionModel#waitUntilAllEventsProcessed(java.time.Duration)}: the subscriptions it
 * still waits for, and the first hold or cancel among them. A subscription calls in here while it holds its own lock,
 * and this never calls back into a subscription.
 */
@NullMarked
final class DrainWait {
    private final Set<InMemorySubscription> pending = new HashSet<>();
    private @Nullable String failure;
    private @Nullable Throwable failureCause;

    synchronized void expect(InMemorySubscription subscription) {
        pending.add(subscription);
    }

    synchronized void settled(InMemorySubscription subscription) {
        pending.remove(subscription);
        notifyAll();
    }

    synchronized void fail(String message, @Nullable Throwable cause) {
        if (failure == null) {
            failure = message;
            failureCause = cause;
        }
        notifyAll();
    }

    /**
     * @return The subscriptions still pending when {@code timeoutNanos} ran out, or an empty list once all of them settled
     * @throws IllegalStateException The first hold or cancel reported for a pending subscription
     */
    synchronized List<InMemorySubscription> await(long timeoutNanos) throws InterruptedException {
        long start = System.nanoTime();
        while (failure == null && !pending.isEmpty()) {
            // Elapsed against the budget, so a huge timeout cannot overflow into a deadline in the past
            long remaining = timeoutNanos - (System.nanoTime() - start);
            if (remaining <= 0) {
                return List.copyOf(pending);
            }
            NANOSECONDS.timedWait(this, remaining);
        }
        if (failure != null) {
            throw new IllegalStateException(failure, failureCause);
        }
        return List.of();
    }
}
