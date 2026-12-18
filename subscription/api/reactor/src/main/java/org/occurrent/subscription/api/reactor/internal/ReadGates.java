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

package org.occurrent.subscription.api.reactor.internal;

import org.jspecify.annotations.NullMarked;
import reactor.core.publisher.Mono;

/**
 * Internal, not part of the public API. Implemented by a reactor subscription model that reads named subscriptions, or
 * that wraps one and forwards to it, so a wrapper can make each new run of an id wait before it reads. A run waits for
 * every gate added, after the runs before it for the id ended and before it opens the change stream. A run that is
 * closed while it waits stops waiting and reads nothing.
 */
@NullMarked
public interface ReadGates {

    /**
     * Makes every run started from now on wait for {@code gate} before it reads.
     */
    void addReadGate(ReadGate gate);

    /**
     * Stops runs started from now on from waiting for {@code gate}.
     */
    void removeReadGate(ReadGate gate);

    /**
     * What a new run of an id waits for before it reads.
     */
    @FunctionalInterface
    interface ReadGate {
        /**
         * Called each time a run of {@code subscriptionId} is about to read, with no lock of the model held.
         *
         * @return A {@code Mono} that completes once the run may read. An error fails the run as a failure to read
         * would. Cancelling it, as closing the run does, stops the wait.
         */
        Mono<Void> beforeReading(String subscriptionId);
    }
}
