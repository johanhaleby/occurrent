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
import reactor.util.context.ContextView;

/**
 * Internal, not part of the public API. One run of a named subscription in the reactor subscription model that reads
 * the events, from the moment the model starts reading for the id until a pause, a stop, a cancel, a shutdown or a
 * failure closes it. A resume or a {@code start(true)} starts a new run.
 * <p>
 * The model puts the run in the Reactor context of each call of the action it makes, and of each save of a quiet
 * position, under {@link #CONTEXT_KEY}. A wrapper that runs the action, or saves the position, only while
 * {@link #isOpen()} answers {@code true} runs nothing for a run that a later run replaced. The model disposes the reads
 * of a run it closes, so a call the wrapper holds back instead of running is cancelled once the run closes.
 */
@NullMarked
public interface NativeRun {

    /**
     * The key of the run in the Reactor context.
     */
    String CONTEXT_KEY = NativeRun.class.getName();

    /**
     * @return {@code true} until the run is closed, and {@code false} from then on.
     */
    boolean isOpen();

    /**
     * @return The run in {@code context}, or {@code null} when the call wasn't made by a model that puts one there.
     */
    static @Nullable NativeRun in(ContextView context) {
        return context.getOrDefault(CONTEXT_KEY, null);
    }
}
