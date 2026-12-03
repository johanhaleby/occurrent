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

package org.occurrent.mongodb.deployment.internal;

import com.mongodb.MongoConnectionPoolClearedException;
import com.mongodb.MongoNodeIsRecoveringException;
import com.mongodb.MongoNotPrimaryException;
import com.mongodb.MongoOperationTimeoutException;
import com.mongodb.MongoServerException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import org.jspecify.annotations.NullMarked;

import java.util.List;
import java.util.Set;

/**
 * Tells a MongoDB failure that can pass on its own from one that stays the same on every attempt, for a component that
 * retries a call to MongoDB.
 */
@NullMarked
public final class MongoTransientFailure {

    // The error codes the driver itself retries a read on (6, 7, 89, 91, 134, 189, 262, 9001, 10107, 11600, 11602, 13435, 13436),
    // and the ones it does not list but that pass on their own: 133 (FailedToSatisfyReadPreference, which has the
    // ResumableChangeStreamError label) and the sharded cluster's stale config codes 63 (StaleShardVersion), 150
    // (StaleEpoch) and 13388 (StaleConfig). The driver's own check is not public.
    private static final Set<Integer> TRANSIENT_ERROR_CODES = Set.of(6, 7, 63, 89, 91, 133, 134, 150, 189, 262, 9001, 10107, 11600, 11602, 13388, 13435, 13436);

    // A server selection timeout names the reason each server was not usable in its message and not in its cause chain.
    // These are the reasons that stay the same on every attempt: credentials the server refuses, a certificate the client
    // does not trust or that names another host. A replica set name no member answers to is not among them, because the
    // driver reports it as a server it is still connecting to, the same as a server that is down.
    private static final List<String> PERMANENT_SERVER_SELECTION_REASONS = List.of(
            "MongoSecurityException",
            "SSLPeerUnverifiedException",
            "PKIX path",
            "unable to find valid certification path",
            "No subject alternative");

    private MongoTransientFailure() {
    }

    /**
     * Whether {@code throwable} is a failure that can go away on its own, such as a lost connection, a server selection
     * timeout, a primary that stepped down, or a command that failed with an error code that passes on its own. Anything
     * else, such as a refused command or a malformed resume token, stays the same on every attempt, and so does a
     * server selection timeout whose message names wrong credentials or a certificate the client refuses. A
     * {@link MongoOperationTimeoutException} is not transient either, since a caller waits on the call and another attempt
     * would run past the {@code timeoutMS} set on the client. On a client that sets {@code timeoutMS}, 0 included, the
     * driver throws one for every server selection timeout, so there no server selection timeout is transient.
     */
    public static boolean isTransient(Throwable throwable) {
        return isTransient(throwable, false);
    }

    /**
     * {@link #isTransient(Throwable)}, except that a {@link MongoOperationTimeoutException} is transient too, unless its
     * message names wrong credentials or a certificate the client refuses. The MongoDB subscription models use it, so
     * they retry a server selection timeout whether or not the client sets {@code timeoutMS}, as their test counted
     * every timeout as transient in 0.34.0.
     */
    public static boolean isTransientIncludingOperationTimeout(Throwable throwable) {
        return isTransient(throwable, true);
    }

    private static boolean isTransient(Throwable throwable, boolean operationTimeoutIsTransient) {
        // Spring translates the driver's exception into one of its own and keeps the driver's as the cause
        boolean transientCauseFound = false;
        int hops = 0;
        for (Throwable cause = throwable; cause != null && hops < 64; cause = cause.getCause() == cause ? null : cause.getCause(), hops++) {
            // Extends MongoTimeoutException, so it is told apart before the server selection timeout below
            if ((cause instanceof MongoOperationTimeoutException && !operationTimeoutIsTransient)
                    || (cause instanceof MongoTimeoutException timeout && namesAPermanentReason(timeout))) {
                return false;
            }
            if (cause instanceof MongoSocketException || cause instanceof MongoTimeoutException || cause instanceof MongoNotPrimaryException
                    || cause instanceof MongoNodeIsRecoveringException || cause instanceof MongoConnectionPoolClearedException
                    || (cause instanceof MongoServerException serverException && TRANSIENT_ERROR_CODES.contains(serverException.getCode()))) {
                transientCauseFound = true;
            }
        }
        return transientCauseFound;
    }

    private static boolean namesAPermanentReason(MongoTimeoutException timeout) {
        String message = timeout.getMessage();
        return message != null && PERMANENT_SERVER_SELECTION_REASONS.stream().anyMatch(message::contains);
    }
}
