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

package org.occurrent.application.service.reactor.dcb;

import org.jspecify.annotations.NullMarked;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.reactor.DcbAppendConfirmation;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Reactive counterpart of the blocking DCB application service. It runs domain decisions against events selected by a
 * Dynamic Consistency Boundary query, returning a {@link Mono} for the asynchronous read and append.
 * <p>
 * The domain function stays synchronous because a DCB read materializes its matching events into a list and the
 * decision is a pure function over them. Only the read and the append are reactive.
 */
@NullMarked
public interface DcbApplicationService<E> {

    /**
     * Executes a domain function for the events selected by {@code criteria}.
     *
     * @param criteria the DCB query that defines which existing events are relevant to the decision
     * @param functionThatCallsDomainModel receives the current matching domain events and returns new domain events to append
     * @return a {@link Mono} of the append result, or an empty {@link Mono} when the domain function produced no new events
     */
    default Mono<DcbAppendResult> execute(DcbCriteria criteria, Function<List<E>, List<E>> functionThatCallsDomainModel) {
        return execute(criteria, DcbExecuteOptions.empty(), functionThatCallsDomainModel);
    }

    /**
     * Executes a domain function for the events selected by {@code criteria}, with the supplied {@link DcbExecuteOptions}.
     * <p>
     * When the options carry a side-effect, it is invoked once with the newly produced domain events after they have
     * been appended successfully. It is not invoked when the domain function produced no new events.
     *
     * @param criteria the DCB query that defines which existing events are relevant to the decision
     * @param options the execute options (for example a post-append side-effect)
     * @param functionThatCallsDomainModel receives the current matching domain events and returns new domain events to append
     * @return a {@link Mono} of the append result, or an empty {@link Mono} when the domain function produced no new events
     */
    Mono<DcbAppendResult> execute(DcbCriteria criteria, DcbExecuteOptions<E> options, Function<List<E>, List<E>> functionThatCallsDomainModel);

    /**
     * Returns whether the append that produced {@code appendResult} is durably committed, so its
     * {@link DcbAppendResult#markerVersions() marker versions} can't be given to other events again. A snapshot of the
     * boundary saves at those versions only when this returns {@code true}.
     * <p>
     * Returns {@code false} unless an implementation overrides it. {@link GenericDcbApplicationService} asks the event
     * store when it implements {@link DcbAppendConfirmation}.
     *
     * @param appendResult the result {@code execute} returned
     * @return a {@link Mono} of whether the append is confirmed
     */
    default Mono<Boolean> isAppendConfirmed(DcbAppendResult appendResult) {
        Objects.requireNonNull(appendResult, "appendResult cannot be null");
        return Mono.just(false);
    }

    /**
     * Returns the CloudEvent type this service writes and reads for the event class {@code type}. A
     * {@code DcbDecider} whose read boundary names event classes asks the service for their types with this method, so
     * the decider doesn't need a converter. The answer is a plain value, not a {@link Mono}.
     * <p>
     * {@link GenericDcbApplicationService} answers with its converter. Unless an implementation overrides it, this
     * throws an {@link UnsupportedOperationException}, so a class that wraps another {@code DcbApplicationService}
     * should forward it to the wrapped service. Resolving a boundary built from a {@code DcbCriteria} never calls it.
     * A snapshot service never saves a snapshot under criteria that restrict event types when this method throws, because
     * it can't check the appended events against those criteria without their CloudEvent types.
     *
     * @param type the event class
     * @return the CloudEvent type of {@code type}
     */
    default String getCloudEventType(Class<? extends E> type) {
        Objects.requireNonNull(type, "type cannot be null");
        throw new UnsupportedOperationException(getClass().getName() + " doesn't implement getCloudEventType(Class), so it can't give the CloudEvent type of " +
                type.getName() + " named in a DcbDecider boundary. GenericDcbApplicationService answers it with its converter. If " + getClass().getSimpleName() +
                " wraps another DcbApplicationService, forward getCloudEventType(Class) to it. A boundary built from a DcbCriteria never calls it.");
    }
}
