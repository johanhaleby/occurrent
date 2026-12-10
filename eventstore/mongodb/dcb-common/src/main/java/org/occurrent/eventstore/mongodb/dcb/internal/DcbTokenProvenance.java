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
 * session id and its transaction number. A read outside any caller's transaction returns a token bound only to the
 * store's namespace.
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
     * A read the store ran outside any caller's transaction.
     *
     * @param namespace the database and event collection of the store
     */
    public record Owned(String namespace) implements Mongo {
        public Owned {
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
     * Throws if a Spring Data MongoDB template runs its commands in no session bound for its database, which it does on
     * {@code SessionSynchronization.NEVER}. A Spring store sets its template to {@code ALWAYS} when it's created, so this
     * catches a template set back to {@code NEVER} afterwards. On it the store's DCB append would run outside the
     * transaction it opens, and outside a caller's transaction that its read and its token check use. Spring Data has no
     * public way to read the setting, so it's read from the template's {@code sessionSynchronization} field.
     *
     * @param template a {@code MongoTemplate} or a {@code ReactiveMongoTemplate}
     * @throws IllegalStateException if the template is on {@code NEVER}, or the setting can't be read
     */
    public static void requireTemplateInBoundSessions(Object template) {
        final Object sessionSynchronization;
        try {
            sessionSynchronization = sessionSynchronizationField(template.getClass()).get(template);
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Cannot tell which session synchronization the " + template.getClass().getName() + " of the event store has, so a DCB operation can't verify that its commands run in the session it checks", e);
        }
        if (sessionSynchronization instanceof Enum<?> setting && "NEVER".equals(setting.name())) {
            throw new IllegalStateException("The event store's " + template.getClass().getSimpleName() + " is on SessionSynchronization.NEVER, so a DCB append would write outside the transaction it runs in and outside the one its read and its token check use. "
                    + "The store sets its template to SessionSynchronization.ALWAYS when it's created. Don't set it to NEVER afterwards, or give the store a template of its own.");
        }
    }

    private static java.lang.reflect.Field sessionSynchronizationField(Class<?> templateClass) throws NoSuchFieldException {
        for (Class<?> type = templateClass; type != null; type = type.getSuperclass()) {
            try {
                java.lang.reflect.Field field = type.getDeclaredField("sessionSynchronization");
                field.setAccessible(true);
                return field;
            } catch (NoSuchFieldException e) {
                // Declared on a superclass
            }
        }
        throw new NoSuchFieldException("sessionSynchronization");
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
    public static DcbEventStream stamped(DcbEventStream stream, String namespace, @Nullable Generation before, @Nullable Generation after) {
        if (before == null && after == null) {
            return stamped(stream, new Owned(namespace));
        }
        if (after == null || (before != null && !before.equals(after))) {
            throw new IllegalStateException("The caller's transaction ended or changed during the DCB read, so the read didn't come from one transaction");
        }
        return stamped(stream, new InTransaction(namespace, after));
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
        ReadPreference readPreference = options.getReadPreference();
        if (readPreference != null && !readPreference.equals(ReadPreference.primary())) {
            throw new IllegalStateException("A DCB read in a caller's transaction needs the transaction to read from the primary, but it reads with " + readPreference);
        }
        ReadConcernLevel level = options.getReadConcern() == null ? null : options.getReadConcern().getLevel();
        if (level != ReadConcernLevel.SNAPSHOT) {
            throw new IllegalStateException("A DCB read in a caller's transaction needs the transaction to have read concern snapshot, so it reads the markers, the position counter and the events at one point in time, but it has "
                    + (level == null ? "the server default" : level.getValue()) + ". " + OPTIONS_TO_SET);
        }
        if (deployment != MongoDeployment.MONGOS) {
            return;
        }
        WriteConcern writeConcern = options.getWriteConcern();
        if (writeConcern == null || !"majority".equals(writeConcern.getWObject())) {
            throw new IllegalStateException("A DCB read in a caller's transaction through a mongos needs the transaction to have write concern majority, since read concern snapshot holds only for a transaction that commits with it, but it has "
                    + writeConcern + ". " + OPTIONS_TO_SET);
        }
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
     * Throws unless a conditional append on the store with {@code namespace}, running in the transaction {@code current},
     * may use {@code token}. A token read outside any caller's transaction may be used on the same namespace in any
     * transaction. A token read in a caller's transaction may be used only in that same transaction. A store calls it
     * before it reserves positions and again before it writes, also when the token holds no markers.
     *
     * @param token     the token of the append's condition
     * @param namespace the namespace of the store that appends
     * @param current   the caller's transaction the append runs in, {@code null} when it runs in one of the store's own
     * @throws IllegalArgumentException if this store's read didn't return the token
     * @throws IllegalStateException    if the token was read in a caller's transaction other than {@code current}
     */
    public static void requireUsable(DcbConsistencyToken token, String namespace, @Nullable Generation current) {
        if (!(token.provenance() instanceof Mongo provenance) || !provenance.namespace().equals(namespace)) {
            throw new IllegalArgumentException("The consistency token wasn't returned by a read on this event store (" + namespace + "), so it can't be checked. Use the token a read on this store returned.");
        }
        if (provenance instanceof InTransaction inTransaction && !inTransaction.generation().equals(current)) {
            throw new IllegalStateException("The consistency token was read in a caller's transaction (" + inTransaction.generation() + ") and this append runs " + (current == null ? "outside it" : "in another (" + current + ")")
                    + ". Such a token holds what that transaction saw, so it can only be used in it. Read again in the transaction that appends.");
        }
    }
}
