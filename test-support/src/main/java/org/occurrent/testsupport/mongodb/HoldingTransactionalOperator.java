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

package org.occurrent.testsupport.mongodb;

import org.springframework.transaction.reactive.TransactionCallback;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * A {@link TransactionalOperator} that runs a hook at a point of a write of the reactive {@code ReactorMongoEventStore},
 * so a test can park the write while it holds a position that nothing has committed.
 * <p>
 * Two points are available. {@link #beforeCommit} runs the hook once the work inside the transaction has completed and
 * before the transaction commits, which is where a stream write has reserved its positions and inserted its events
 * without making them visible. The constructor runs the hook before the transaction begins, which is before a stream
 * write has reserved anything but after a DCB append has. A DCB append that is held after its work has run keeps the
 * marker writes it made in its transaction, so an append that touches one of those markers waits for it. Hold a DCB
 * append before its transaction when another append has to overtake it on the same marker.
 * <p>
 * The hook returns a {@code Mono} rather than blocking, so a held append does not occupy a thread. A hook that
 * returns {@code Mono.empty()} lets the transaction through. Needs Spring's transaction support and Reactor on the
 * classpath, which is why both are optional dependencies of this module.
 */
public final class HoldingTransactionalOperator implements TransactionalOperator {

    private final TransactionalOperator delegate;
    private final Supplier<Mono<Void>> hold;
    private final boolean beforeCommit;

    /**
     * Runs {@code hold} before each transaction it wraps begins.
     */
    public HoldingTransactionalOperator(TransactionalOperator delegate, Supplier<Mono<Void>> hold) {
        this(delegate, hold, false);
    }

    /**
     * Runs {@code hold} after the work of each transaction it wraps has completed and before the transaction commits.
     * The hook does not run when the work fails, since that transaction rolls back.
     */
    public static HoldingTransactionalOperator beforeCommit(TransactionalOperator delegate, Supplier<Mono<Void>> hold) {
        return new HoldingTransactionalOperator(delegate, hold, true);
    }

    private HoldingTransactionalOperator(TransactionalOperator delegate, Supplier<Mono<Void>> hold, boolean beforeCommit) {
        this.delegate = requireNonNull(delegate, "delegate cannot be null");
        this.hold = requireNonNull(hold, "hold cannot be null");
        this.beforeCommit = beforeCommit;
    }

    @Override
    public <T> Mono<T> transactional(Mono<T> mono) {
        if (beforeCommit) {
            return delegate.transactional(mono.flatMap(value -> Mono.defer(hold).thenReturn(value))
                    .switchIfEmpty(Mono.defer(hold).then(Mono.<T>empty())));
        }
        return Mono.defer(hold).then(delegate.transactional(mono));
    }

    @Override
    public <T> Flux<T> transactional(Flux<T> flux) {
        if (beforeCommit) {
            return delegate.transactional(flux.concatWith(Mono.defer(hold).then(Mono.<T>empty())));
        }
        return Mono.defer(hold).thenMany(delegate.transactional(flux));
    }

    @Override
    public <T> Flux<T> execute(TransactionCallback<T> action) {
        if (beforeCommit) {
            return delegate.execute(status -> Flux.from(action.doInTransaction(status)).concatWith(Mono.defer(hold).then(Mono.<T>empty())));
        }
        return Mono.defer(hold).thenMany(delegate.execute(action));
    }
}
