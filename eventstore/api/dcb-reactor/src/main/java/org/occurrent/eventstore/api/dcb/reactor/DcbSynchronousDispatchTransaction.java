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

package org.occurrent.eventstore.api.dcb.reactor;

import org.jspecify.annotations.NullMarked;
import reactor.core.publisher.Mono;

import java.util.Optional;

/**
 * Implemented by a {@link DcbEventStore} that a reactive DCB application service can dispatch to synchronous
 * subscriptions over. The service refuses synchronous dispatch over a store that doesn't implement it, with an
 * {@link IllegalStateException} before it reads.
 * <p>
 * The service checks the store object it was given. A store that wraps another, for metrics or tracing, implements
 * this interface and forwards both methods to the store it wraps. A store with nothing to check emits an empty
 * {@code Optional} from {@link #transactionInForce()} and completes every call to
 * {@link #requireTransactionForSynchronousDispatch(boolean, Optional)} empty.
 */
@NullMarked
public interface DcbSynchronousDispatchTransaction {

    /**
     * Emits the transaction in force for this store in the subscriber's context, which only the store can compare, or
     * an empty {@code Optional} when none is. It never completes empty, and the DCB application service fails a command
     * with an {@link IllegalStateException} when it does. The service subscribes to it outside its transaction executor.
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
