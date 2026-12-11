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

package org.occurrent.dsl.snapshot.reactor;

import io.cloudevents.CloudEvent;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.reactor.DcbAppendConfirmation;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.dcb.reactor.DcbSynchronousDispatchTransaction;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Optional;

/**
 * The blocking {@link InMemoryEventStore} as a reactive DCB event store. It implements {@link DcbSynchronousDispatchTransaction}
 * with no check, so it doesn't ask the service for a transaction the executor opened and a synchronous subscription runs on it in any scope.
 */
record ReactiveEventStore(InMemoryEventStore delegate) implements DcbEventStore, DcbAppendConfirmation, DcbSynchronousDispatchTransaction {
    @Override
    public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
        return Mono.fromSupplier(() -> delegate.read(criteria, options));
    }

    @Override
    public Mono<DcbAppendResult> append(List<CloudEvent> events) {
        return Mono.fromSupplier(() -> delegate.append(events));
    }

    @Override
    public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
        return Mono.fromSupplier(() -> delegate.append(events, condition));
    }

    @Override
    public Mono<Boolean> isConfirmed(DcbAppendResult result) {
        return Mono.fromSupplier(() -> delegate.isConfirmed(result));
    }

    @Override
    public Mono<Optional<Object>> transactionInForce() {
        return Mono.just(Optional.empty());
    }

    @Override
    public Mono<Void> requireTransactionForSynchronousDispatch(boolean openedByExecutor, Optional<Object> inForceBeforeExecutor) {
        return Mono.empty();
    }
}
