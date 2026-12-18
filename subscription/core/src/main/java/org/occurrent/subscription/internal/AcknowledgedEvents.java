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

import java.util.LinkedHashSet;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. The events whose live copies a handover suppresses, at most {@code maxCount}
 * of them with the oldest dropped first, see ADR 192. {@link #evidence()} is what a checkpoint stores of them, the
 * newest that fit in {@link AcknowledgedEvidence#MAX_ENCODED_LENGTH} encoded characters, so the size of a checkpoint
 * never limits what is suppressed in memory.
 * <p>
 * Thread-safe. Adding, removing and looking up an event take constant time, and taking the evidence reads only the
 * events it holds.
 */
@NullMarked
public final class AcknowledgedEvents {
    private final AcknowledgedEvidence.Scope scope;
    private final int maxCount;
    // Oldest first
    private final LinkedHashSet<AcknowledgedEvidence.Key> keys = new LinkedHashSet<>();
    // The newest keys that fit in a checkpoint, kept up to date as keys change
    private AcknowledgedEvidence evidence;

    /**
     * The events in {@code initial}, at most {@code maxCount} of them.
     */
    public AcknowledgedEvents(AcknowledgedEvidence initial, int maxCount) {
        requireNonNull(initial, "initial cannot be null");
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be greater than zero");
        }
        this.scope = initial.scope();
        this.maxCount = maxCount;
        initial.keys().forEach(this::addLast);
        this.evidence = AcknowledgedEvidence.fitted(scope, keys);
    }

    /**
     * Every event in {@code initial}, for a holder that only removes events.
     */
    public static AcknowledgedEvents of(AcknowledgedEvidence initial) {
        return new AcknowledgedEvents(initial, Integer.MAX_VALUE);
    }

    public synchronized boolean contains(AcknowledgedEvidence.Key key) {
        return keys.contains(key);
    }

    public synchronized boolean isEmpty() {
        return keys.isEmpty();
    }

    /**
     * Adds {@code key} as the newest event, dropping the oldest when there are more than {@code maxCount}.
     */
    public synchronized void add(AcknowledgedEvidence.Key key) {
        addLast(key);
        evidence = evidence.with(key, maxCount).fitted();
    }

    /**
     * Removes {@code key}, and answers whether it was held.
     */
    public synchronized boolean remove(AcknowledgedEvidence.Key key) {
        if (!keys.remove(key)) {
            return false;
        }
        if (evidence.contains(key)) {
            // An older event that didn't fit may fit now
            evidence = AcknowledgedEvidence.fitted(scope, keys);
        }
        return true;
    }

    public synchronized void clear() {
        keys.clear();
        evidence = AcknowledgedEvidence.none(scope);
    }

    /**
     * What a checkpoint stores of the events, the newest that fit.
     */
    public synchronized AcknowledgedEvidence evidence() {
        return evidence;
    }

    /**
     * What a checkpoint stores of the events with {@code key} added as the newest, without adding it here.
     */
    public synchronized AcknowledgedEvidence evidenceWith(AcknowledgedEvidence.Key key) {
        return evidence.with(key, maxCount).fitted();
    }

    /**
     * Every event held, for a handover within one run, where no checkpoint size applies.
     */
    public synchronized AcknowledgedEvidence all() {
        return AcknowledgedEvidence.of(scope, keys);
    }

    private void addLast(AcknowledgedEvidence.Key key) {
        keys.remove(key);
        keys.add(key);
        if (keys.size() > maxCount) {
            keys.removeFirst();
        }
    }
}
