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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;

import static java.util.Objects.requireNonNull;

/**
 * The events a named catch-up's reconciliation delivered with success in one line of delivery, the replay from one live
 * start, together with the events the checkpoint it started from acknowledged, see ADR 192. An event counts only once its
 * action, and the checkpoint save a durable subscription runs in it, have completed. A failed action, an event read ahead
 * but not handled, and an event of the history windows add nothing.
 * <p>
 * A new line of delivery, a replay from a live start other than the one the evidence goes with, starts with none.
 */
@NullMarked
final class Acknowledgements {
    private final int maxCount;
    private AcknowledgedEvidence evidence;
    private @Nullable String liveStart;

    Acknowledgements(AcknowledgedEvidence evidence, @Nullable Checkpoint liveStart, int maxCount) {
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than zero");
        }
        this.maxCount = maxCount;
        this.evidence = requireNonNull(evidence, "evidence cannot be null").bounded(maxCount);
        this.liveStart = liveStart == null ? null : liveStart.asString();
    }

    /**
     * Called as a replay attempt resolves its live start. A live start other than the last one begins a new line of
     * delivery, whose replay delivers again everything the evidence held, so the evidence is dropped.
     */
    synchronized void startsFrom(Checkpoint liveFrom) {
        String next = liveFrom.asString();
        if (liveStart != null && !liveStart.equals(next)) {
            evidence = AcknowledgedEvidence.none(evidence.scope());
        }
        liveStart = next;
    }

    synchronized AcknowledgedEvidence current() {
        return evidence;
    }

    /**
     * The evidence with {@code cloudEvent} added, which is what is stored with its checkpoint once its action completes.
     */
    synchronized AcknowledgedEvidence with(CloudEvent cloudEvent) {
        return evidence.with(AcknowledgedEvidence.Key.of(cloudEvent), maxCount);
    }

    /**
     * Records that the action for {@code cloudEvent} completed.
     */
    synchronized void acknowledge(CloudEvent cloudEvent) {
        evidence = evidence.with(AcknowledgedEvidence.Key.of(cloudEvent), maxCount);
    }

    synchronized boolean contains(CloudEvent cloudEvent) {
        return evidence.contains(AcknowledgedEvidence.Key.of(cloudEvent));
    }
}
