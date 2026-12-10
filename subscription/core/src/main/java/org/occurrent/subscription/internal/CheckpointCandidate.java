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

package org.occurrent.subscription.internal;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.Checkpoint;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. The checkpoint a durable subscription stores once the action has handled
 * {@link #cloudEvent()}, in place of the one the event carries, see ADR 192. A wrapped model that delivers the event puts
 * it in the Reactor context of the action's {@code Mono} under {@link #CONTEXT_KEY}. The event still carries the plain
 * checkpoint, so the application never sees the evidence.
 */
@NullMarked
public record CheckpointCandidate(CloudEvent cloudEvent, Checkpoint checkpoint) {
    /**
     * The Reactor context key the candidate goes under.
     */
    public static final Object CONTEXT_KEY = CheckpointCandidate.class;

    public CheckpointCandidate {
        requireNonNull(cloudEvent, "cloudEvent cannot be null");
        requireNonNull(checkpoint, "checkpoint cannot be null");
    }

    /**
     * Whether this is the candidate for {@code delivered}, the very event the action was called with.
     */
    public boolean isFor(CloudEvent delivered) {
        return cloudEvent == delivered;
    }
}
