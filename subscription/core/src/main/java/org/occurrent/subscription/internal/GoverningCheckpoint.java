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

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. A checkpoint a durable subscription read from its own storage for
 * {@link #subscriptionId()} and hands to the model it wraps. Only the {@link AcknowledgedEvidence} in a checkpoint
 * handed over this way suppresses a live copy, see ADR 192. A checkpoint a caller passes in keeps its position and loses
 * its evidence, since nothing says the events in it were handled.
 * <p>
 * {@link #asString()} is the stored checkpoint's, so a model that doesn't know this class reads the position as before.
 */
@NullMarked
public final class GoverningCheckpoint implements Checkpoint {
    private final Checkpoint stored;
    private final String subscriptionId;

    private GoverningCheckpoint(Checkpoint stored, String subscriptionId) {
        this.stored = requireNonNull(stored, "stored cannot be null");
        this.subscriptionId = requireNonNull(subscriptionId, "subscriptionId cannot be null");
    }

    /**
     * {@code startAt} marked as the checkpoint the durable subscription {@code subscriptionId} read from its storage,
     * when it is a checkpoint holding evidence, and {@code startAt} itself otherwise.
     */
    public static StartAt governing(StartAt startAt, String subscriptionId) {
        if (startAt instanceof StartAt.StartAtCheckpoint at && !(at.checkpoint instanceof GoverningCheckpoint)
                && (AcknowledgedCheckpoint.evidenceOf(at.checkpoint).isPresent() || AcknowledgedCheckpoint.holdsUnreadableEvidence(at.checkpoint))) {
            return StartAt.checkpoint(new GoverningCheckpoint(at.checkpoint, subscriptionId));
        }
        return startAt;
    }

    public Checkpoint stored() {
        return stored;
    }

    public String subscriptionId() {
        return subscriptionId;
    }

    /**
     * The position of {@code startAt} without evidence, for a model that wraps another, and the evidence only when
     * a durable subscription handed it over for {@code subscriptionId}.
     */
    public static Decoded decode(StartAt startAt, String subscriptionId) {
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        if (!(startAt instanceof StartAt.StartAtCheckpoint at)) {
            return new Decoded(startAt, null, false);
        }
        Checkpoint checkpoint = at.checkpoint;
        Checkpoint cursor = AcknowledgedCheckpoint.cursorOf(checkpoint);
        StartAt plain = cursor == checkpoint ? startAt : StartAt.checkpoint(cursor);
        if (checkpoint instanceof GoverningCheckpoint governing && governing.subscriptionId.equals(subscriptionId)) {
            return new Decoded(plain, AcknowledgedCheckpoint.evidenceOf(governing.stored).orElse(null), AcknowledgedCheckpoint.holdsUnreadableEvidence(governing.stored));
        }
        return new Decoded(plain, null, false);
    }

    /**
     * A start position without evidence, the evidence a durable subscription handed over with it, and whether it handed
     * over evidence this version can't read.
     */
    public record Decoded(StartAt startAt, @Nullable AcknowledgedEvidence evidence, boolean unreadableEvidence) {
        public Optional<AcknowledgedEvidence> acknowledged() {
            return Optional.ofNullable(evidence);
        }
    }

    @Override
    public String asString() {
        return stored.asString();
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof GoverningCheckpoint that)) return false;
        return stored.equals(that.stored) && subscriptionId.equals(that.subscriptionId);
    }

    @Override
    public int hashCode() {
        return 31 * stored.hashCode() + subscriptionId.hashCode();
    }

    @Override
    public String toString() {
        return asString();
    }
}
