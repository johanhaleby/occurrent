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
import org.jspecify.annotations.Nullable;

/**
 * Internal, not part of the public API. A model that runs subscriptions in {@link NativeRun}s and tells which run it
 * started last for a subscription. A wrapper compares that run with the one that reported a history loss, so a
 * subscription paused at the reporting run is told apart from one paused at a run a resume or a {@code start(true)}
 * started since.
 */
@NullMarked
public interface NativeRuns {

    /**
     * @return The run the model started last for {@code subscriptionId}, open or closed, or {@code null} when the model
     * holds no such subscription or has started no run for it.
     */
    @Nullable NativeRun latestRun(String subscriptionId);

    /**
     * Pauses {@code subscriptionId} as {@code pauseSubscription} does, but only while {@code run} is the run the model
     * started last for it and is still open, checked and paused in one step, so a subscription made under the id since
     * {@code run} was read keeps running.
     *
     * @return {@code true} when the model paused {@code run}, {@code false} when it paused nothing.
     */
    boolean pauseRun(String subscriptionId, NativeRun run);
}
