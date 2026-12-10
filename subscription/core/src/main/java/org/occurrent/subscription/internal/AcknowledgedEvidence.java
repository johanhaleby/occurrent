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

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedCollection;
import java.util.SequencedSet;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. The events a named catch-up's reconciliation delivered and had stored, that
 * the live feed delivers again from the live start the catch-up stored with them. A live copy of one of them is
 * suppressed instead of delivered a second time, see ADR 192.
 * <p>
 * An event is identified by its id and the exact text of its source, as the event store wrote it. Two sources that
 * differ only in case or in some other way a {@link java.net.URI} compares as equal are two events.
 * <p>
 * The evidence is bound to the subscription id, the catch-up route, the live feed and the selection on that feed it
 * was recorded for. It holds at most as many identities as a caller allows, dropping the oldest first. Its encoded form
 * holds the newest identities that fit in {@link #MAX_ENCODED_LENGTH} characters.
 */
@NullMarked
public final class AcknowledgedEvidence {

    /**
     * The most characters the encoded evidence of one checkpoint takes, 64 KiB.
     */
    public static final int MAX_ENCODED_LENGTH = 64 * 1024;
    private static final byte VERSION = 1;
    private static final HexFormat HEX = HexFormat.of();

    private final Scope scope;
    private final SequencedSet<Key> keys;

    private AcknowledgedEvidence(Scope scope, SequencedSet<Key> keys) {
        this.scope = requireNonNull(scope, "scope cannot be null");
        this.keys = Collections.unmodifiableSequencedSet(keys);
    }

    /**
     * Evidence holding no event, for {@code scope}.
     */
    public static AcknowledgedEvidence none(Scope scope) {
        return new AcknowledgedEvidence(scope, new LinkedHashSet<>());
    }

    /**
     * The scope this evidence was recorded for.
     */
    public Scope scope() {
        return scope;
    }

    /**
     * The identities, oldest first.
     */
    public List<Key> keys() {
        return List.copyOf(keys);
    }

    public boolean isEmpty() {
        return keys.isEmpty();
    }

    public boolean contains(Key key) {
        return keys.contains(key);
    }

    /**
     * Evidence for {@code scope} holding {@code keys}, oldest first.
     */
    public static AcknowledgedEvidence of(Scope scope, Collection<Key> keys) {
        return new AcknowledgedEvidence(scope, new LinkedHashSet<>(keys));
    }

    /**
     * This evidence with {@code key} added as the newest identity, and with at most {@code maxCount} identities, dropping
     * the oldest first.
     */
    public AcknowledgedEvidence with(Key key, int maxCount) {
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than zero");
        }
        LinkedHashSet<Key> added = new LinkedHashSet<>(keys);
        added.remove(key);
        added.add(key);
        while (added.size() > maxCount) {
            added.removeFirst();
        }
        return new AcknowledgedEvidence(scope, added);
    }

    /**
     * The newest identities of this evidence that fit in {@link #MAX_ENCODED_LENGTH} encoded characters, which is what
     * {@link #encode()} writes. It reads only the identities that fit, newest first.
     */
    public AcknowledgedEvidence fitted() {
        AcknowledgedEvidence fitted = fitted(scope, keys);
        return fitted.keys.size() == keys.size() ? this : fitted;
    }

    /**
     * Evidence for {@code scope} holding the newest of {@code keys}, given oldest first, that fit in
     * {@link #MAX_ENCODED_LENGTH} encoded characters. It reads only the keys that fit, newest first.
     */
    public static AcknowledgedEvidence fitted(Scope scope, SequencedCollection<Key> keys) {
        int length = (1 + stringBytes(scope.subscriptionId()) + stringBytes(scope.route()) + stringBytes(scope.feed()) + stringBytes(scope.selection()) + 4) * 2;
        ArrayList<Key> newestFirst = new ArrayList<>();
        for (Key key : keys.reversed()) {
            length += encodedLength(key);
            if (length > MAX_ENCODED_LENGTH) {
                break;
            }
            newestFirst.add(key);
        }
        return new AcknowledgedEvidence(scope, new LinkedHashSet<>(newestFirst.reversed()));
    }

    /**
     * The {@link #fitted()} evidence as lowercase hex, which holds neither of the field names a resume token or an
     * operation time is stored under.
     */
    public String encode() {
        SequencedSet<Key> fitting = fitted().keys;
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(VERSION);
            writeString(out, scope.subscriptionId());
            writeString(out, scope.route());
            writeString(out, scope.feed());
            writeString(out, scope.selection());
            out.writeInt(fitting.size());
            for (Key key : fitting) {
                writeString(out, key.id());
                writeString(out, key.source());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return HEX.formatHex(bytes.toByteArray());
    }

    /**
     * Reads evidence back from what {@link #encode()} returned, or empty when {@code encoded} isn't evidence this
     * version can read.
     */
    public static Optional<AcknowledgedEvidence> decode(String encoded) {
        requireNonNull(encoded, "encoded cannot be null");
        if (encoded.length() > MAX_ENCODED_LENGTH || encoded.length() % 2 != 0) {
            return Optional.empty();
        }
        try (DataInputStream in = new DataInputStream(new java.io.ByteArrayInputStream(HEX.parseHex(encoded)))) {
            if (in.readByte() != VERSION) {
                return Optional.empty();
            }
            Scope scope = new Scope(readString(in), readString(in), readString(in), readString(in));
            int count = in.readInt();
            if (count < 0) {
                return Optional.empty();
            }
            LinkedHashSet<Key> keys = new LinkedHashSet<>();
            for (int i = 0; i < count; i++) {
                keys.add(new Key(readString(in), readString(in)));
            }
            if (in.available() != 0) {
                return Optional.empty();
            }
            return Optional.of(new AcknowledgedEvidence(scope, keys));
        } catch (IOException | RuntimeException e) {
            return Optional.empty();
        }
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > in.available()) {
            throw new IOException("Truncated");
        }
        return new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }

    // Hex doubles every byte. The version byte, four length-prefixed scope strings and the count come before the keys.
    private static int encodedLength(Key key) {
        return (stringBytes(key.id()) + stringBytes(key.source())) * 2;
    }

    private static int stringBytes(String value) {
        return 4 + value.getBytes(StandardCharsets.UTF_8).length;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof AcknowledgedEvidence that)) return false;
        return scope.equals(that.scope) && new ArrayList<>(keys).equals(new ArrayList<>(that.keys));
    }

    @Override
    public int hashCode() {
        return Objects.hash(scope, new ArrayList<>(keys));
    }

    @Override
    public String toString() {
        return "AcknowledgedEvidence{scope=" + scope + ", keys=" + keys + "}";
    }

    /**
     * An event's identity, its id and the exact text of its source.
     */
    public record Key(String id, String source) {
        public Key {
            requireNonNull(id, "id cannot be null");
            requireNonNull(source, "source cannot be null");
        }

        /**
         * The identity of {@code cloudEvent}, with its source as the text it was read with.
         */
        public static Key of(CloudEvent cloudEvent) {
            return new Key(cloudEvent.getId(), cloudEvent.getSource().toString());
        }
    }

    /**
     * The subscription id, the catch-up route, the live feed and the selection on it that evidence was recorded for.
     * An empty feed or selection is one the recording side couldn't name, and matches any.
     */
    public record Scope(String subscriptionId, String route, String feed, String selection) {
        public Scope {
            requireNonNull(subscriptionId, "subscriptionId cannot be null");
            requireNonNull(route, "route cannot be null");
            requireNonNull(feed, "feed cannot be null");
            requireNonNull(selection, "selection cannot be null");
        }

        /**
         * Whether evidence recorded for this scope may suppress a live copy on a subscription in {@code current}.
         */
        public boolean sameSubscriptionAndRoute(Scope current) {
            return subscriptionId.equals(current.subscriptionId) && route.equals(current.route);
        }

        /**
         * Whether the feed or the selection differs from {@code current}'s, where both sides name it.
         */
        public boolean feedOrSelectionDiffers(Scope current) {
            return differs(feed, current.feed) || differs(selection, current.selection);
        }

        private static boolean differs(String recorded, String current) {
            return !recorded.isEmpty() && !current.isEmpty() && !recorded.equals(current);
        }
    }
}
