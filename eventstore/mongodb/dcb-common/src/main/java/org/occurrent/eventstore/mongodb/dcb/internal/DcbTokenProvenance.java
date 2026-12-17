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

package org.occurrent.eventstore.mongodb.dcb.internal;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.session.ClientSession;
import com.mongodb.session.ServerSession;
import org.bson.BsonDocument;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.internal.DcbConsistencyTokenAccess;
import org.occurrent.eventstore.api.dcb.internal.DcbConsistencyTokenAccess.Provenance;
import org.occurrent.mongodb.deployment.internal.MongoDeployment;

import java.lang.reflect.Method;
import java.util.Objects;

/**
 * Checks the MongoDB read that supplied a DCB consistency token.
 */
@NullMarked
public final class DcbTokenProvenance {
    private static final TransactionOptions SNAPSHOT_READ_OPTIONS = TransactionOptions.builder()
            .readPreference(ReadPreference.primary())
            .readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY)
            .build();

    private DcbTokenProvenance() {
    }

    /**
     * The options for a store-owned decision read.
     */
    public static TransactionOptions snapshotReadOptions() {
        return SNAPSHOT_READ_OPTIONS;
    }

    /**
     * Whether the transaction can read markers, counter and events in one snapshot.
     */
    public static boolean readsAtOnePointInTime(TransactionOptions options, MongoDeployment deployment) {
        ReadPreference preference = options.getReadPreference();
        return (preference == null || preference.equals(ReadPreference.primary()))
                && ReadConcern.SNAPSHOT.equals(options.getReadConcern())
                && (deployment != MongoDeployment.MONGOS || commitsWithMajority(options));
    }

    private static boolean commitsWithMajority(TransactionOptions options) {
        WriteConcern writeConcern = options.getWriteConcern();
        return writeConcern != null && "majority".equals(writeConcern.getWObject());
    }

    /**
     * Requires a transaction that can provide a decision snapshot.
     */
    public static void requireReadableTransaction(TransactionOptions options, MongoDeployment deployment) {
        if (!readsAtOnePointInTime(options, deployment)) {
            throw new IllegalStateException("A DCB read in a caller's transaction needs primary read preference and "
                    + "snapshot read concern, with majority write concern through mongos. Start the transaction with "
                    + "those options or read outside it.");
        }
    }

    /**
     * Identifies one transaction on one client session.
     */
    public static final class Generation implements Provenance {
        private final ClientSession session;
        private final BsonDocument serverSessionId;
        private final long transactionNumber;

        private Generation(ClientSession session, BsonDocument serverSessionId, long transactionNumber) {
            this.session = session;
            this.serverSessionId = serverSessionId;
            this.transactionNumber = transactionNumber;
        }

        /**
         * Captures the identity of the transaction currently active on the session.
         */
        public static Generation of(ClientSession session) {
            ServerSession serverSession = session.getServerSession();
            return new Generation(session, serverSession.getIdentifier(), serverSession.getTransactionNumber());
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Generation generation && session == generation.session
                    && transactionNumber == generation.transactionNumber
                    && serverSessionId.equals(generation.serverSessionId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(System.identityHashCode(session), serverSessionId, transactionNumber);
        }
    }

    private enum ReplayOnly implements Provenance {
        INSTANCE
    }

    /**
     * Marks a replay whose read settings cannot supply a decision snapshot.
     */
    public static DcbEventStream replayOnly(DcbEventStream stream) {
        return withProvenance(stream, ReplayOnly.INSTANCE);
    }

    /**
     * Binds the token to the transaction in which the caller read the stream.
     */
    public static DcbEventStream stamped(DcbEventStream stream, Generation before, @Nullable Generation after) {
        if (!before.equals(after)) {
            throw new IllegalStateException("The caller's transaction changed during the DCB read. Read again in the transaction that appends.");
        }
        return withProvenance(stream, before);
    }

    private static DcbEventStream withProvenance(DcbEventStream stream, Provenance provenance) {
        return new DcbEventStream(stream.events(), stream.lastSequencePosition(),
                DcbConsistencyTokenAccess.withProvenance(stream.consistencyToken(), provenance), stream.markerVersions());
    }

    /**
     * Whether the token can only be used in the transaction that performed the read.
     */
    public static boolean isTransactionBound(DcbConsistencyToken token) {
        return DcbConsistencyTokenAccess.provenance(token) instanceof Generation;
    }

    /**
     * Rejects a transaction token outside its original transaction and a token from a replay without a decision snapshot.
     */
    public static void requireUsable(DcbConsistencyToken token, @Nullable Generation current) {
        Provenance provenance = DcbConsistencyTokenAccess.provenance(token);
        if (provenance == null) {
            return;
        }
        if (provenance instanceof Generation generation) {
            if (generation.equals(current)) {
                return;
            }
            throw new IllegalStateException("This DCB token belongs to a different or completed transaction. "
                    + "Read again in the transaction that appends.");
        }
        if (provenance == ReplayOnly.INSTANCE) {
            throw new IllegalStateException("This DCB token came from a replay without a decision snapshot. "
                    + "Read again to obtain a token for the append.");
        }
        throw new IllegalArgumentException("The event store does not recognize this DCB token's provenance.");
    }

    /**
     * Reads the session from a holder bound by Spring Data MongoDB.
     */
    public static @Nullable Object sessionOfSpringResourceHolder(Object holder) {
        // Spring Data exposes the holder through the synchronization manager and keeps its getSession method package-private.
        try {
            Method getSession = holder.getClass().getDeclaredMethod("getSession");
            getSession.setAccessible(true);
            return getSession.invoke(holder);
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Cannot verify the MongoDB session bound to the event store. "
                    + "Use a transaction manager for the event store's database factory.", e);
        }
    }

    /**
     * Rejects a factory-bound transaction whose session the store cannot identify.
     */
    public static void requireIdentifiedTransaction(boolean holderFound, boolean factoryReportsTransaction) {
        if (!holderFound && factoryReportsTransaction) {
            throw new IllegalStateException("The event store's database factory has a MongoDB transaction whose session "
                    + "the store cannot verify. Build the store with an unbound template and open the transaction "
                    + "through a Spring MongoDB transaction manager.");
        }
    }
}
