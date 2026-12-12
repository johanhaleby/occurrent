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

import com.mongodb.ReadConcernLevel;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.session.ClientSession;
import org.bson.BsonDocument;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.mongodb.deployment.internal.MongoDeployment;

import java.util.Objects;

/**
 * Where a MongoDB store's DCB read ran, recorded on the consistency token it returns, and the checks a conditional
 * append makes with it.
 * <p>
 * A read in a caller's transaction reads the markers, the counter and the events in that transaction, so its token holds
 * what that transaction saw at the point in time it reads at, including the transaction's own writes, and nothing else.
 * It's only safe in that transaction. After the transaction ends, an append in another one could pass with markers read
 * before a matching event was committed outside the transaction. Such a token is bound to the session object, its server
 * session id and its transaction number. A read outside any caller's transaction returns a token bound to the store's
 * namespace and to the client object it reads through, the {@code MongoClient} on the native store, and on a Spring
 * store the {@code MongoClient} the session its commands ran in came from, which {@code ClientSession.getOriginator()}
 * returns. The driver refuses a command in a session from another client than the database's, so that's the client
 * the commands ran through.
 * <p>
 * The client object stands in for the deployment, and it can't tell two deployments apart on its own. A client
 * repointed at another deployment between the read and the append, such as on a failover to a restored copy, keeps its
 * identity, so the append accepts the token. A Spring store asks its database factory for the database once when a DCB
 * read, {@code exists} or {@code count} starts, once when a DCB append starts and once when a catch-up read scope
 * opens. Every command of that read,
 * append or scope runs on that database in a session, and the token holds the database's name and the session's
 * client. Each command runs on a collection of that database, with the settings the template's
 * {@code prepareCollection} gives it. A collection the hook returns in another database or under another name throws
 * {@code IllegalStateException} before the command runs. A collection the hook returns of another client under the same
 * name gives only its settings, so the command still runs through the database's client. When the factory answers one
 * append a session of another client than its database, the driver refuses the command with
 * {@code IllegalStateException}, and the append may have reserved positions that stay unused. When the factory answers
 * another database or another client for the append than for the read, the append refuses the token before it writes
 * anything. A Spring read that can't start a session reads the same database without one, and no append accepts its
 * token, since the client it read through isn't known. On a Spring store the stream {@code exists} and {@code count}
 * methods, {@code currentPosition}, {@code readInPositionOrder} and the events of a stream write return no token and
 * still run through the template, on the collection its {@code prepareCollection} returns. The position counter that
 * {@code readInPositionOrder} reads inside a transaction, and the positions a stream write reserves, are the exceptions
 * and run on the store's own collection. The startup checks for unpositioned events, damaged events and a counter below
 * the highest numeric position of a Spring store with the DCB capability run on the database's own collections with the hook's
 * settings too, so a hook can't make them pass over history that DCB reads. A token built by hand through this class
 * holds whatever namespace and client it's given.
 */
@NullMarked
public final class DcbTokenProvenance {

    private DcbTokenProvenance() {
    }

    /**
     * The provenance a MongoDB store records on a token.
     */
    public sealed interface Mongo extends DcbConsistencyToken.Provenance {
        /**
         * The database and event collection of the store that read the token.
         */
        String namespace();
    }

    /**
     * A read the store ran outside any caller's transaction. Two are equal only for the same namespace and the same
     * client object, so a store over another deployment with the same database and collection names, or another client
     * over the same one, refuses the token.
     *
     * @param namespace the database and event collection of the store
     * @param client    what the store reads through, its {@code MongoClient} on the native store and the {@code MongoClient}
     *                  its session came from on a Spring store, compared by identity
     */
    public record Owned(String namespace, Object client) implements Mongo {
        public Owned {
            Objects.requireNonNull(namespace, "namespace cannot be null");
            Objects.requireNonNull(client, "client cannot be null");
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return o instanceof Owned other && client == other.client && namespace.equals(other.namespace);
        }

        @Override
        public int hashCode() {
            return 31 * namespace.hashCode() + System.identityHashCode(client);
        }

        @Override
        public String toString() {
            return "Owned[namespace=" + namespace + ", client=" + client.getClass().getName() + "@" + Integer.toHexString(System.identityHashCode(client)) + "]";
        }
    }

    /**
     * A read a Spring store ran without a session, since it couldn't start one. The client its commands ran through isn't
     * known, so no conditional append accepts the token.
     *
     * @param namespace the database and event collection of the store
     */
    public record ClientUnknown(String namespace) implements Mongo {
        public ClientUnknown {
            Objects.requireNonNull(namespace, "namespace cannot be null");
        }
    }

    /**
     * A read in a caller's transaction.
     *
     * @param namespace  the database and event collection of the store
     * @param generation the transaction the read ran in
     */
    public record InTransaction(String namespace, Generation generation) implements Mongo {
        public InTransaction {
            Objects.requireNonNull(namespace, "namespace cannot be null");
            Objects.requireNonNull(generation, "generation cannot be null");
        }
    }

    /**
     * One transaction of one session. Two generations are equal only for the same session object, the same server session
     * id and the same transaction number, so a session that starts another transaction, or one that took over the server
     * session of a closed one, is another generation.
     */
    public static final class Generation {
        private final Object session;
        private final BsonDocument serverSessionId;
        private final long transactionNumber;

        private Generation(Object session, BsonDocument serverSessionId, long transactionNumber) {
            this.session = session;
            this.serverSessionId = serverSessionId;
            this.transactionNumber = transactionNumber;
        }

        /**
         * The generation of the transaction {@code session} has in force. The caller checks that it has one.
         *
         * @throws IllegalStateException if the session is closed
         */
        public static Generation of(ClientSession session) {
            Objects.requireNonNull(session, "session cannot be null");
            com.mongodb.session.ServerSession serverSession = session.getServerSession();
            return new Generation(session, serverSession.getIdentifier(), serverSession.getTransactionNumber());
        }

        @Override
        public boolean equals(@Nullable Object o) {
            return o instanceof Generation other && session == other.session && transactionNumber == other.transactionNumber && serverSessionId.equals(other.serverSessionId);
        }

        @Override
        public int hashCode() {
            return 31 * (31 * System.identityHashCode(session) + serverSessionId.hashCode()) + Long.hashCode(transactionNumber);
        }

        @Override
        public String toString() {
            return "Generation[lsid=" + serverSessionId.toJson() + ", txnNumber=" + transactionNumber + "]";
        }
    }

    /**
     * The namespace a store records on its tokens.
     *
     * @param databaseName        the store's database
     * @param eventCollectionName the store's event collection
     */
    public static String namespace(String databaseName, String eventCollectionName) {
        return databaseName + "." + eventCollectionName;
    }

    /**
     * The session of a Spring Data MongoDB resource holder, which Spring binds for a database factory while a transaction
     * or a session synchronization runs on it. Spring Data has no public way to read it, so the session is read through the
     * holder's package-private {@code getSession()} method.
     *
     * @param holder the resource {@code TransactionSynchronizationManager} holds for the store's database factory
     * @return the holder's session, {@code null} when it has none
     * @throws IllegalStateException if the holder has no readable session, so the store can't tell which transaction it reads in
     */
    public static @Nullable Object sessionOfSpringResourceHolder(Object holder) {
        try {
            java.lang.reflect.Method getSession = holder.getClass().getDeclaredMethod("getSession");
            getSession.setAccessible(true);
            return getSession.invoke(holder);
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Cannot tell which session the " + holder.getClass().getName() + " bound for the event store's database holds, so a DCB operation can't verify the transaction it runs in", e);
        }
    }

    /**
     * Throws when a Spring store found no transaction holder for its database factory, but the factory itself reports a
     * transaction in force. A factory bound to a session, such as the one behind a template from {@code withSession},
     * runs the store's commands in that session's transaction with nothing bound that the store can read the session
     * from. A read there can't tell which transaction its token holds, so it must not read.
     *
     * @param holderFound               whether the store found the session of a transaction bound for its database factory
     * @param factoryReportsTransaction what the store's database factory answers to {@code isTransactionActive()}
     * @throws IllegalStateException if the factory reports a transaction and the store found none
     */
    public static void requireIdentifiedTransaction(boolean holderFound, boolean factoryReportsTransaction) {
        if (!holderFound && factoryReportsTransaction) {
            throw new IllegalStateException("The event store's database factory reports a transaction in force, but no transaction bound through Spring holds its session, "
                    + "so a DCB read can't tell which transaction it reads in and reads nothing. This happens with a template on a factory bound to a session, such as one from withSession. "
                    + "Build the store on a template whose factory isn't bound to a session, and open the transaction through a Spring transaction manager.");
        }
    }

    /**
     * {@code stream} with {@code provenance} on its consistency token.
     */
    public static DcbEventStream stamped(DcbEventStream stream, Mongo provenance) {
        return new DcbEventStream(stream.events(), stream.lastSequencePosition(), stream.consistencyToken().withProvenance(provenance), stream.markerVersions());
    }

    /**
     * {@code stream} with the provenance of a read that found the caller's transaction {@code before} it ran and
     * {@code after}. A read that found none either time ran outside any caller's transaction. A read that found one only
     * after ran in the one its first command bound. Its token is bound to that transaction.
     *
     * @throws IllegalStateException if the read found a transaction before and another one, or none, after
     */
    public static DcbEventStream stamped(DcbEventStream stream, Owned store, @Nullable Generation before, @Nullable Generation after) {
        if (before == null && after == null) {
            return stamped(stream, store);
        }
        if (after == null || (before != null && !before.equals(after))) {
            throw new IllegalStateException("The caller's transaction ended or changed during the DCB read, so the read didn't come from one transaction");
        }
        return stamped(stream, new InTransaction(store.namespace(), after));
    }

    private static final String OPTIONS_TO_SET = "Start the transaction with TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY).build()";

    /**
     * Throws unless a DCB read can read its markers, counter and events in the caller's transaction with {@code options}.
     * The transaction must read from the primary and use {@code ReadConcern.SNAPSHOT}, the only read concern for which
     * MongoDB promises that a transaction reads every collection, and through a mongos every shard, at one point in time.
     * Through a mongos it must also use {@code WriteConcern.MAJORITY}, without which MongoDB doesn't guarantee that read
     * concern.
     *
     * @param options    the effective options of the caller's transaction
     * @param deployment the store's deployment
     * @throws IllegalStateException if the transaction doesn't
     */
    public static void requireReadableTransaction(TransactionOptions options, MongoDeployment deployment) {
        if (readsAtOnePointInTime(options, deployment)) {
            return;
        }
        if (!readsFromThePrimary(options)) {
            throw new IllegalStateException("A DCB read in a caller's transaction needs the transaction to read from the primary, but it reads with " + options.getReadPreference());
        }
        ReadConcernLevel level = readConcernLevel(options);
        if (level != ReadConcernLevel.SNAPSHOT) {
            throw new IllegalStateException("A DCB read in a caller's transaction needs the transaction to have read concern snapshot, so it reads the markers, the position counter and the events at one point in time, but it has "
                    + (level == null ? "the server default" : level.getValue()) + ". " + OPTIONS_TO_SET);
        }
        throw new IllegalStateException("A DCB read in a caller's transaction through a mongos needs the transaction to have write concern majority, since read concern snapshot holds only for a transaction that commits with it, but it has "
                + options.getWriteConcern() + ". " + OPTIONS_TO_SET);
    }

    /**
     * Whether a transaction with {@code options} reads every collection, and through a mongos every shard, at one point
     * in time. It does when it reads from the primary and uses {@code ReadConcern.SNAPSHOT}, and through a mongos also
     * {@code WriteConcern.MAJORITY}. A transaction with no read concern of its own runs at the server's default and
     * doesn't.
     *
     * @param options    the effective options of the transaction
     * @param deployment the store's deployment
     */
    public static boolean readsAtOnePointInTime(TransactionOptions options, MongoDeployment deployment) {
        return readsFromThePrimary(options) && readConcernLevel(options) == ReadConcernLevel.SNAPSHOT && (deployment != MongoDeployment.MONGOS || commitsWithMajority(options));
    }

    private static boolean readsFromThePrimary(TransactionOptions options) {
        ReadPreference readPreference = options.getReadPreference();
        return readPreference == null || readPreference.equals(ReadPreference.primary());
    }

    private static @Nullable ReadConcernLevel readConcernLevel(TransactionOptions options) {
        return options.getReadConcern() == null ? null : options.getReadConcern().getLevel();
    }

    private static boolean commitsWithMajority(TransactionOptions options) {
        WriteConcern writeConcern = options.getWriteConcern();
        return writeConcern != null && "majority".equals(writeConcern.getWObject());
    }

    /**
     * Throws unless a DCB append that the application service then dispatches to synchronous subscriptions commits or
     * rolls back with the dispatch. That takes a transaction the application service's transaction executor opened, on
     * the store's database, that a DCB read can read in. In a transaction the executor joined, a caller that catches a
     * failing handler can still commit the append, and with no transaction the append commits before any handler runs.
     * When an executor opened its transaction on another resource, the store's database is still in the transaction that
     * was in force before the executor ran, and a handler that throws doesn't roll that one back.
     *
     * @param openedByExecutor      whether the transaction executor opened the transaction the call runs in
     * @param inForceBeforeExecutor the generation of the transaction in force on the store's database before the executor
     *                              ran, {@code null} when none was
     * @param inForce               the generation of the transaction in force on the store's database now, {@code null} when none is
     * @param inForceOptions        the options of that transaction, {@code null} when none is in force
     * @param deployment            the store's deployment
     * @throws IllegalStateException if the append and the dispatch can't commit or roll back together
     */
    public static void requireTransactionForSynchronousDispatch(boolean openedByExecutor, @Nullable Object inForceBeforeExecutor, @Nullable Generation inForce, @Nullable TransactionOptions inForceOptions, MongoDeployment deployment) {
        if (!openedByExecutor) {
            throw new IllegalStateException("A DCB application service that dispatches to synchronous subscriptions over a MongoDB event store needs its transaction executor to open the transaction the append runs in, "
                    + "so a handler that throws rolls the append back. This executor joined a transaction it didn't open, or runs in none. " + EXECUTOR_TO_USE);
        }
        if (inForce == null || inForceOptions == null) {
            throw new IllegalStateException("The transaction executor opened a transaction, but none is in force on the event store's database, so the append wouldn't roll back with a synchronous handler that throws. "
                    + EXECUTOR_TO_USE);
        }
        if (inForce.equals(inForceBeforeExecutor)) {
            throw new IllegalStateException("The transaction executor opened a transaction, but the event store's database is still in the transaction that was in force before the executor ran, "
                    + "so the executor's transaction is on another resource and a synchronous handler that throws wouldn't roll the append back. " + EXECUTOR_TO_USE);
        }
        try {
            requireReadableTransaction(inForceOptions, deployment);
        } catch (IllegalStateException e) {
            throw new IllegalStateException("The transaction the executor opened for a DCB append with synchronous subscriptions can't hold the DCB read. " + e.getMessage(), e);
        }
    }

    private static final String EXECUTOR_TO_USE = "Use an executor that opens a transaction on the event store's database with ReadConcern.SNAPSHOT and WriteConcern.MAJORITY, such as a SpringTransactionExecutor "
            + "or a SpringReactiveTransactionExecutor on a transaction manager with those options called outside any transaction, or a NativeMongoTransactionExecutor called with no ClientSession bound.";

    /**
     * Throws unless a conditional append on the store that records {@code store} on the tokens it reads outside a
     * transaction, running in the transaction {@code current}, may use {@code token}. A token read outside any caller's
     * transaction may be used in any transaction, by a store with the same namespace that reads through the same client
     * object. A token read in a caller's transaction may be used only in that same transaction, by a store with the same
     * namespace. A store calls it before it reserves positions and again before it writes, also when the token holds no
     * markers.
     *
     * @param token   the token of the append's condition
     * @param store   the provenance the store that appends records on a read outside a transaction
     * @param current the caller's transaction the append runs in, {@code null} when it runs in one of the store's own
     * @throws IllegalArgumentException if no read with this store's namespace and client returned the token, or a read
     *                                  without a session did
     * @throws IllegalStateException    if the token was read in a caller's transaction other than {@code current}
     */
    public static void requireUsable(DcbConsistencyToken token, Owned store, @Nullable Generation current) {
        if (!(token.provenance() instanceof Mongo provenance) || !provenance.namespace().equals(store.namespace()) || (provenance instanceof Owned owned && !owned.equals(store))) {
            throw new IllegalArgumentException("The consistency token wasn't returned by a read on this event store (" + store.namespace() + ") through the same client, so it can't be checked. Use the token a read on this store returned.");
        }
        if (provenance instanceof ClientUnknown) {
            throw new IllegalArgumentException("The consistency token was returned by a read on this event store (" + store.namespace() + ") that couldn't start a session, so the client it read through isn't known and the token can't be checked. "
                    + "Read again, and append with the token of that read.");
        }
        if (provenance instanceof InTransaction inTransaction && !inTransaction.generation().equals(current)) {
            throw new IllegalStateException("The consistency token was read in a caller's transaction (" + inTransaction.generation() + ") and this append runs " + (current == null ? "outside it" : "in another (" + current + ")")
                    + ". Such a token holds what that transaction saw, so it can only be used in it. Read again in the transaction that appends.");
        }
    }
}
