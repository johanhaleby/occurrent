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

package org.occurrent.application.service.mongodb.nativedriver;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import org.jspecify.annotations.NullMarked;
import org.occurrent.application.service.blocking.TransactionExecutor;
import org.occurrent.eventstore.mongodb.nativedriver.ClientSessionHolder;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * A {@link TransactionExecutor} for non-Spring applications that use the native (synchronous java driver)
 * {@code MongoEventStore}. It opens a MongoDB {@link ClientSession} and transaction, binds the session to the
 * current thread via {@link ClientSessionHolder}, runs the unit of work, and commits on normal return or aborts
 * if the work throws.
 * <p>
 * While the session is bound, the native {@code MongoEventStore}'s write and DCB append join it instead of opening
 * their own session, so the event write and any synchronous subscription handlers dispatched inside the same unit
 * of work commit atomically: in a transaction this executor opens, a handler that throws rolls the event write back. This gives a native application the
 * same "write plus synchronous handler in one transaction" guarantee a Spring-backed executor gives, without the
 * application service depending on Spring or the store changing its public write/append signatures.
 * <p>
 * The transaction is run through {@link ClientSession#withTransaction(com.mongodb.client.TransactionBody, TransactionOptions)},
 * so the driver's automatic retry of transient transaction errors and commit retries are preserved. A re-entrant
 * call (one made while a session is already bound on the thread) runs the action in that session, in its transaction if it has one, rather
 * than opening a nested one.
 */
@NullMarked
public class NativeMongoTransactionExecutor implements TransactionExecutor {

    private static final TransactionOptions DEFAULT_TRANSACTION_OPTIONS = TransactionOptions.builder()
            .readPreference(ReadPreference.primary())
            .readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY)
            .build();

    private final MongoClient mongoClient;
    private final TransactionOptions transactionOptions;

    /**
     * Create an executor that uses {@code ReadPreference.primary()}, {@code ReadConcern.SNAPSHOT}
     * and {@code WriteConcern.MAJORITY}.
     *
     * @param mongoClient The {@link MongoClient} used to open sessions. The same client must back the
     *                    {@code MongoEventStore} whose writes should join the transaction.
     */
    public NativeMongoTransactionExecutor(MongoClient mongoClient) {
        this(mongoClient, DEFAULT_TRANSACTION_OPTIONS);
    }

    /**
     * Create an executor using the supplied {@link TransactionOptions}. Unset options use the same defaults as
     * {@link #NativeMongoTransactionExecutor(MongoClient)}. A DCB read in the transaction requires
     * {@code ReadPreference.primary()} and {@code ReadConcern.SNAPSHOT}. Through a mongos it also requires
     * {@code WriteConcern.MAJORITY}.
     *
     * @param mongoClient        The {@link MongoClient} used to open sessions. The same client must back the
     *                           {@code MongoEventStore} whose writes should join the transaction.
     * @param transactionOptions The {@link TransactionOptions} applied to each transaction this executor opens.
     */
    public NativeMongoTransactionExecutor(MongoClient mongoClient, TransactionOptions transactionOptions) {
        this.mongoClient = Objects.requireNonNull(mongoClient, "mongoClient cannot be null");
        this.transactionOptions = TransactionOptions.merge(
                Objects.requireNonNull(transactionOptions, "transactionOptions cannot be null"), DEFAULT_TRANSACTION_OPTIONS);
    }

    @Override
    public <T> T inTransaction(Supplier<T> action) {
        Objects.requireNonNull(action, "action cannot be null");

        if (ClientSessionHolder.get() != null) {
            // A session is already bound on this thread, so run in it rather than opening a nested transaction. Whoever
            // bound it owns it and its commit/abort.
            return action.get();
        }

        try (ClientSession session = mongoClient.startSession()) {
            ClientSessionHolder.set(session);
            try {
                return session.withTransaction(action::get, transactionOptions);
            } finally {
                ClientSessionHolder.remove();
            }
        }
    }

    /**
     * Whether the session bound to this thread has a transaction in force. It's the live state, like the Spring executors
     * read, so the application service can tell a transaction {@link #inTransaction(java.util.function.Supplier)} would open
     * from one it would join.
     */
    @Override
    public boolean isTransactional() {
        ClientSession session = ClientSessionHolder.get();
        return session != null && session.hasActiveTransaction();
    }

    @Override
    public String toString() {
        return NativeMongoTransactionExecutor.class.getSimpleName() + "{transactionOptions=" + transactionOptions + "}";
    }
}
