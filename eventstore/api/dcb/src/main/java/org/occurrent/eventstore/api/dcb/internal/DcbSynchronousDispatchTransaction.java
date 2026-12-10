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

package org.occurrent.eventstore.api.dcb.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.dcb.DcbEventStore;

/**
 * Internal, not part of the public API. Implemented by a {@link DcbEventStore} whose DCB append can be dispatched to
 * synchronous subscriptions only inside a transaction the application service's transaction executor opened. A store
 * that doesn't implement it lets the application service append and dispatch in any scope.
 */
@NullMarked
public interface DcbSynchronousDispatchTransaction {

    /**
     * The transaction in force for this store in the current scope, which only the store can compare, or {@code null}
     * when none is. The DCB application service calls it before it calls its transaction executor.
     */
    @Nullable Object transactionInForce();

    /**
     * Throws unless an append in the current scope, followed by synchronous dispatch, commits or rolls back with the
     * dispatch. The DCB application service calls it inside its transaction executor, before it reads or writes. A
     * transaction in force for this store that is still {@code inForceBeforeExecutor} wasn't opened by the executor.
     *
     * @param openedByExecutor      whether the transaction executor opened the transaction the call runs in
     * @param inForceBeforeExecutor what {@link #transactionInForce()} returned before the executor ran
     * @throws IllegalStateException if the append and the dispatch can't commit or roll back together here
     */
    void requireTransactionForSynchronousDispatch(boolean openedByExecutor, @Nullable Object inForceBeforeExecutor);
}
