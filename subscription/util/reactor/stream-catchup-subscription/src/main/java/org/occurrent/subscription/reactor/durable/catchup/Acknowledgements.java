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
import org.occurrent.subscription.internal.AcknowledgedEvents;
import org.occurrent.subscription.internal.AcknowledgedEvidence;

import static java.util.Objects.requireNonNull;

/**
 * The events a named catch-up's reconciliation delivered with success in one line of delivery, the replay from one live
 * start, together with the events the checkpoint it started from acknowledged, see ADR 192. An event counts only once its
 * action, and the checkpoint save a durable subscription runs in it, have completed. A failed action, an event read ahead
 * but not handled, and an event of the history windows add nothing.
 * <p>
 * Live copies are suppressed for as many events as the handover cache holds. A checkpoint stores the newest of them
 * that fit in {@link AcknowledgedEvidence#MAX_ENCODED_LENGTH} characters.
 * <p>
 * A new line of delivery, a replay from a live start other than the one the evidence goes with, starts with none.
 */
@NullMarked
final class Acknowledgements {
    private final AcknowledgedEvents events;
    private @Nullable String liveStart;

    Acknowledgements(AcknowledgedEvidence evidence, @Nullable Checkpoint liveStart, int maxCount) {
        this.events = new AcknowledgedEvents(requireNonNull(evidence, "evidence cannot be null"), maxCount);
        this.liveStart = liveStart == null ? null : liveStart.asString();
    }

    /**
     * Called as a replay attempt resolves its live start. A live start other than the last one begins a new line of
     * delivery, whose replay delivers again everything the evidence held, so the evidence is dropped.
     */
    synchronized void startsFrom(Checkpoint liveFrom) {
        String next = liveFrom.asString();
        if (liveStart != null && !liveStart.equals(next)) {
            events.clear();
        }
        liveStart = next;
    }

    /**
     * What a checkpoint stores of the events acknowledged so far.
     */
    AcknowledgedEvidence current() {
        return events.evidence();
    }

    /**
     * What a checkpoint stores of the events acknowledged so far with {@code cloudEvent} added, which is what is stored
     * with its checkpoint once its action completes.
     */
    AcknowledgedEvidence with(CloudEvent cloudEvent) {
        return events.evidenceWith(AcknowledgedEvidence.Key.of(cloudEvent));
    }

    /**
     * Every event acknowledged so far, for the live start this catch-up hands over within the run.
     */
    AcknowledgedEvidence handedOver() {
        return events.all();
    }

    /**
     * Records that the action for {@code cloudEvent} completed.
     */
    void acknowledge(CloudEvent cloudEvent) {
        events.add(AcknowledgedEvidence.Key.of(cloudEvent));
    }

    boolean contains(CloudEvent cloudEvent) {
        return events.contains(AcknowledgedEvidence.Key.of(cloudEvent));
    }
}
