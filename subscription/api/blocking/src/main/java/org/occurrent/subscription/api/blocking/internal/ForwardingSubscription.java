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
import org.occurrent.subscription.api.blocking.Subscription;

import java.util.Optional;

/**
 * Internal, not part of the public API. A subscription handle that stands for a subscription another model runs, as
 * the handle a catch-up model returns stands for the subscription its live delegate runs once the replay has handed
 * over. Lets a caller reach the handle of the model that does the work through the handles wrapped around it.
 */
@NullMarked
public interface ForwardingSubscription {

    /**
     * The handle that this handle stands for at the moment of the call, or empty while it stands for none, such as before a
     * catch-up replay has handed over.
     *
     * @return The handle, which may itself forward.
     */
    Optional<Subscription> forwardedTo();

    /**
     * Follows {@code handle} through every {@link ForwardingSubscription} it stands for until it finds one of
     * {@code type}.
     *
     * @param handle The handle to start from.
     * @param type   The type to look for.
     * @return The first handle of {@code type}, {@code handle} included, or empty when the chain ends before one.
     */
    static <T> Optional<T> find(Subscription handle, Class<T> type) {
        Subscription current = handle;
        while (true) {
            if (type.isInstance(current)) {
                return Optional.of(type.cast(current));
            } else if (current instanceof ForwardingSubscription forwarding) {
                Optional<Subscription> next = forwarding.forwardedTo();
                if (next.isEmpty() || next.get() == current) {
                    return Optional.empty();
                }
                current = next.get();
            } else {
                return Optional.empty();
            }
        }
    }
}
