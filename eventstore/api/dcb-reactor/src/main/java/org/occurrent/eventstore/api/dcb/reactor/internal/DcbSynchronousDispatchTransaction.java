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

package org.occurrent.eventstore.api.dcb.reactor.internal;

import org.jspecify.annotations.NullMarked;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import reactor.core.publisher.Mono;

import java.util.Optional;

/**
 * Internal, not part of the public API. Implemented by a {@link DcbEventStore} whose DCB append can be dispatched to
 * synchronous subscriptions only inside a transaction the application service's transaction executor opened. A store
 * that doesn't implement it lets the application service append and dispatch in any scope.
 */
@NullMarked
public interface DcbSynchronousDispatchTransaction {

    /**
     * The transaction in force for this store in the subscriber's context, which only the store can compare, or empty
     * when none is. The DCB application service subscribes to it outside its transaction executor.
     */
    Mono<Optional<Object>> transactionInForce();

    /**
     * Completes empty when an append in the subscriber's context, followed by synchronous dispatch, commits or rolls
     * back with the dispatch, and fails with an {@link IllegalStateException} otherwise. The DCB application service
     * subscribes to it inside its transaction executor, before it reads or writes. A transaction in force for this store
     * that is still {@code inForceBeforeExecutor} wasn't opened by the executor.
     *
     * @param openedByExecutor      whether the transaction executor opened the transaction the call runs in
     * @param inForceBeforeExecutor what {@link #transactionInForce()} emitted outside the executor
     */
    Mono<Void> requireTransactionForSynchronousDispatch(boolean openedByExecutor, Optional<Object> inForceBeforeExecutor);
}
