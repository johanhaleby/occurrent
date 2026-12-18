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
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StringBasedCheckpoint;

import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. A change stream position stored together with the {@link AcknowledgedEvidence}
 * of the events the live feed is still to deliver again from it, see ADR 192.
 * <p>
 * The evidence goes in a field of its own, {@value #FIELD}, next to the native position. That is next to {@code resumeToken} or
 * {@code operationTime} in the stored document, or as an extra member of the position's JSON when the checkpoint is kept
 * as a string. Its value is lowercase hex, so it holds neither of those two names, and a version that knows only the
 * native position reads the position and ignores the field. A checkpoint whose evidence is empty is stored as the plain
 * native position.
 */
@NullMarked
public final class AcknowledgedCheckpoint implements Checkpoint {
    /**
     * The field the encoded evidence is stored in next to the native position.
     */
    public static final String FIELD = "occurrentAcknowledged";
    private static final Pattern MEMBER = Pattern.compile(",\\s*\"" + FIELD + "\"\\s*:\\s*\"([0-9a-f]*)\"");

    private final Checkpoint cursor;
    private final @Nullable AcknowledgedEvidence evidence;
    private final String encoded;

    private AcknowledgedCheckpoint(Checkpoint cursor, @Nullable AcknowledgedEvidence evidence, String encoded) {
        this.cursor = requireNonNull(cursor, "cursor cannot be null");
        this.evidence = evidence;
        this.encoded = requireNonNull(encoded, "encoded cannot be null");
        if (cursor instanceof AcknowledgedCheckpoint || cursor instanceof GoverningCheckpoint) {
            throw new IllegalArgumentException("The cursor must be a native position, was " + cursor.getClass().getName());
        }
    }

    /**
     * {@code cursor} with {@code evidence}, or {@code cursor} itself when {@code evidence} is empty. {@link #evidence()}
     * gives all of {@code evidence}, and the checkpoint stores what {@link AcknowledgedEvidence#encode()} writes, the
     * newest identities that fit.
     */
    public static Checkpoint of(Checkpoint cursor, AcknowledgedEvidence evidence) {
        Checkpoint native_ = cursorOf(cursor);
        return evidence.isEmpty() ? native_ : new AcknowledgedCheckpoint(native_, evidence, evidence.encode());
    }

    /**
     * {@code cursor} with the evidence a storage read back as {@code encoded}. Evidence this version can't read is kept as
     * it was stored, so writing the checkpoint again stores the same, and {@link #holdsUnreadableEvidence(Checkpoint)}
     * answers {@code true} for it.
     */
    public static Checkpoint stored(Checkpoint cursor, String encoded) {
        Checkpoint native_ = cursorOf(cursor);
        AcknowledgedEvidence evidence = AcknowledgedEvidence.decode(encoded).orElse(null);
        if (evidence != null && evidence.isEmpty()) {
            return native_;
        }
        return new AcknowledgedCheckpoint(native_, evidence, encoded);
    }

    /**
     * The native position.
     */
    public Checkpoint cursor() {
        return cursor;
    }

    /**
     * The evidence, or empty when it was stored in a form this version can't read.
     */
    public Optional<AcknowledgedEvidence> evidence() {
        return Optional.ofNullable(evidence);
    }

    /**
     * The evidence as it is stored.
     */
    public String encodedEvidence() {
        return encoded;
    }

    /**
     * The native position's string form with the evidence as one more JSON member. A native position whose string form
     * isn't a JSON object is returned as it is, without the evidence.
     */
    @Override
    public String asString() {
        String native_ = cursor.asString();
        String trimmed = native_.stripTrailing();
        if (!trimmed.startsWith("{") || !trimmed.endsWith("}") || trimmed.equals("{}")) {
            return native_;
        }
        return trimmed.substring(0, trimmed.length() - 1) + ", \"" + FIELD + "\": \"" + encoded + "\"}";
    }

    /**
     * {@code checkpoint} without evidence. An {@code AcknowledgedCheckpoint} gives its native position, a
     * {@link GoverningCheckpoint} what it holds without evidence, a {@link GlobalCheckpoint} its live start without
     * evidence, and a string form the same string without the evidence member.
     */
    public static Checkpoint cursorOf(Checkpoint checkpoint) {
        requireNonNull(checkpoint, "checkpoint cannot be null");
        return switch (checkpoint) {
            case AcknowledgedCheckpoint acknowledged -> acknowledged.cursor;
            case GoverningCheckpoint governing -> cursorOf(governing.stored());
            case GlobalCheckpoint global when global.liveFrom().isPresent() -> {
                Checkpoint liveFrom = global.liveFrom().get();
                Checkpoint cursor = cursorOf(liveFrom);
                yield cursor == liveFrom ? global : GlobalCheckpoint.of(global.position(), cursor, global.replayOrigin().orElseThrow(), global.replayTo().orElseThrow());
            }
            case StringBasedCheckpoint string -> {
                String value = string.asString();
                String without = MEMBER.matcher(value).replaceFirst("");
                yield without.equals(value) ? string : new StringBasedCheckpoint(without);
            }
            default -> checkpoint;
        };
    }

    /**
     * The evidence {@code checkpoint} holds, in an {@code AcknowledgedCheckpoint}, as the live start of a
     * {@link GlobalCheckpoint}, or as a member of a string form. Empty when it holds none, or holds evidence this version
     * can't read, see {@link #holdsUnreadableEvidence(Checkpoint)}.
     */
    public static Optional<AcknowledgedEvidence> evidenceOf(Checkpoint checkpoint) {
        requireNonNull(checkpoint, "checkpoint cannot be null");
        return switch (checkpoint) {
            case AcknowledgedCheckpoint acknowledged -> acknowledged.evidence();
            case GoverningCheckpoint governing -> evidenceOf(governing.stored());
            case GlobalCheckpoint global -> global.liveFrom().flatMap(AcknowledgedCheckpoint::evidenceOf);
            default -> encodedEvidenceIn(checkpoint.asString()).flatMap(AcknowledgedEvidence::decode);
        };
    }

    /**
     * The encoded evidence member of the string form {@code value}, if it has one.
     */
    public static Optional<String> encodedEvidenceIn(String value) {
        Matcher matcher = MEMBER.matcher(value);
        return matcher.find() ? Optional.of(matcher.group(1)) : Optional.empty();
    }

    /**
     * Whether {@code checkpoint} holds evidence this version can't read, which a resume goes without.
     */
    public static boolean holdsUnreadableEvidence(Checkpoint checkpoint) {
        return switch (checkpoint) {
            case AcknowledgedCheckpoint acknowledged -> acknowledged.evidence == null;
            case GoverningCheckpoint governing -> holdsUnreadableEvidence(governing.stored());
            case GlobalCheckpoint global -> global.liveFrom().map(AcknowledgedCheckpoint::holdsUnreadableEvidence).orElse(false);
            default -> encodedEvidenceIn(checkpoint.asString()).map(encoded -> AcknowledgedEvidence.decode(encoded).isEmpty()).orElse(false);
        };
    }

    // Compared by the native position's string form, since the same position is a typed checkpoint when it was read
    // and a StringBasedCheckpoint once a storage that keeps strings read it back
    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof AcknowledgedCheckpoint that)) return false;
        return cursor.asString().equals(that.cursor.asString()) && encoded.equals(that.encoded);
    }

    @Override
    public int hashCode() {
        return Objects.hash(cursor.asString(), encoded);
    }

    @Override
    public String toString() {
        return asString();
    }
}
