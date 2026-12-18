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

package org.occurrent.eventstore.api.dcb;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.dcb.internal.DcbConsistencyTokenAccess.Provenance;

import java.util.Map;
import java.util.Objects;

import static java.util.Objects.requireNonNull;

/**
 * What a DCB read saw of the events matching its criteria, which a later conditional append is checked against.
 * <p>
 * {@link DcbEventStore#read(DcbCriteria, DcbReadOptions)} returns a token on {@link DcbEventStream#consistencyToken()}.
 * Pass it to {@link DcbAppendCondition#failIfEventsMatch(DcbConsistencyToken)}, and the store refuses the append when an
 * event matching the read's criteria was committed after the read. For a token read with
 * {@link DcbCriteria#all()}, the MongoDB stores don't refuse the append for an event committed after the read by an
 * append with no condition on {@code all()}, which {@link DcbAppendCondition#wholeStoreLock(DcbConsistencyToken)}
 * describes. A store can also refuse the append when no matching event was committed, and accept it when a matching
 * event was committed, for example one deleted or changed before the append, which {@link DcbAppendCondition} describes.
 * <p>
 * The token holds the {@link #criteria() criteria} it was read with. An append condition with other criteria throws
 * {@link IllegalArgumentException} when it's created, on every store, so code that reads with one criteria and appends
 * with another, passing the token the read returned, fails before it reaches the store.
 * <p>
 * The {@link #version() version} and the {@link #markers() markers} are defined by the store that created the token and
 * mean nothing outside it. Only store implementations read them. Don't save them to turn them back into a token later,
 * and don't assume the token holds nothing else. A token value saved under Occurrent 0.34 isn't valid on 0.35, so read again
 * instead.
 * <p>
 * A token from a read in a caller's MongoDB transaction can be used only in that transaction. The store throws
 * {@link IllegalStateException} before reserving a position if the transaction has ended or the append runs in another
 * transaction. Read again before deciding what to append in a new transaction.
 * <p>
 * It's a separate type from the {@link DcbEventStream#lastSequencePosition() sequence position} so the two can't be
 * mixed up. The position is a value of the store's position counter, which doesn't protect an append on its own.
 */
@NullMarked
public final class DcbConsistencyToken {

    private final DcbCriteria criteria;
    private final long version;
    private final Map<String, MarkerObservation> markers;
    private final @Nullable Provenance provenance;

    private DcbConsistencyToken(DcbCriteria criteria, long version, Map<String, MarkerObservation> markers,
                                @Nullable Provenance provenance) {
        this.criteria = criteria;
        this.version = version;
        this.markers = markers;
        this.provenance = provenance;
    }

    /**
     * What a read saw of one marker. A marker the read didn't find is {@link #absent()}. It's separate from
     * {@link DcbMarkerVersions.MarkerVersion}, which holds either an epoch and a version of at least 1 or no epoch and
     * version 0, because a token also has to hold what a read saw of a marker that {@code MarkerVersion} refuses, such
     * as one with a version and no epoch.
     *
     * @param epoch     the marker's epoch, {@code null} when the marker has none
     * @param version   the marker's version
     * @param unstamped how many of the marker's increments wrote no marker versions
     */
    public record MarkerObservation(@Nullable String epoch, long version, long unstamped) {
        private static final MarkerObservation ABSENT = new MarkerObservation(null, 0, 0);

        /**
         * What a read holds for a marker it didn't find.
         */
        public static MarkerObservation absent() {
            return ABSENT;
        }
    }

    /**
     * Creates a token for a read with {@code criteria}. A {@link DcbEventStore} implementation calls it with the
     * criteria the read was given and a version it can check a later append against.
     *
     * @param criteria the criteria the read was given
     * @param version  the store's version for the read, never negative
     * @throws IllegalArgumentException if {@code version} is negative
     */
    public static DcbConsistencyToken of(DcbCriteria criteria, long version) {
        return of(criteria, version, Map.of());
    }

    /**
     * Creates a token for a read with {@code criteria} on a store that also compares each marker. The MongoDB stores
     * call it with what the read saw of every marker key of {@code criteria}.
     *
     * @param criteria the criteria the read was given
     * @param version  the store's version for the read, never negative
     * @param markers  what the read saw of each marker, by marker key
     * @throws IllegalArgumentException if {@code version} is negative
     */
    public static DcbConsistencyToken of(DcbCriteria criteria, long version, Map<String, MarkerObservation> markers) {
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(markers, "Markers cannot be null");
        if (version < 0) {
            throw new IllegalArgumentException("Consistency token version cannot be negative");
        }
        return new DcbConsistencyToken(criteria, version, Map.copyOf(markers), null);
    }

    /**
     * Returns a copy with the provenance recorded by the store that performed the read.
     *
     * @throws IllegalStateException if the token already has provenance
     */
    private DcbConsistencyToken withProvenance(Provenance provenance) {
        if (this.provenance != null) {
            throw new IllegalStateException("The consistency token already has provenance");
        }
        return new DcbConsistencyToken(criteria, version, markers, requireNonNull(provenance, "Provenance cannot be null"));
    }

    /**
     * The criteria the read that returned this token was given.
     * {@link DcbAppendCondition#failIfEventsMatch(DcbConsistencyToken)} uses them as the condition's criteria.
     */
    public DcbCriteria criteria() {
        return criteria;
    }

    /**
     * The store's version for the read. Only the store that created the token knows what it means, so code outside a
     * store shouldn't read it or keep it.
     */
    public long version() {
        return version;
    }

    /**
     * What the read saw of each marker, by marker key. It's empty for a token made with
     * {@link #of(DcbCriteria, long)}. Only the store that created the token knows what it means, so code outside a store
     * shouldn't read it or keep it.
     */
    public Map<String, MarkerObservation> markers() {
        return markers;
    }

    /**
     * The provenance recorded by the store that performed the read, or {@code null} if the store supplied none.
     */
    private @Nullable Provenance provenance() {
        return provenance;
    }

    /**
     * Tokens are equal when their criteria, versions, markers and provenance are equal. Two criteria are the same
     * when they hold the same set of alternatives, as {@link DcbAppendCondition} describes.
     */
    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof DcbConsistencyToken other)) {
            return false;
        }
        return version == other.version && markers.equals(other.markers) && Objects.equals(provenance, other.provenance)
                && DcbCriteriaIdentity.same(criteria, other.criteria);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * (31 * DcbCriteriaIdentity.hash(criteria) + Long.hashCode(version)) + markers.hashCode())
                + Objects.hashCode(provenance);
    }

    @Override
    public String toString() {
        return "DcbConsistencyToken[criteria=" + criteria + ", version=" + version + ", markers=" + markers + "]";
    }
}
