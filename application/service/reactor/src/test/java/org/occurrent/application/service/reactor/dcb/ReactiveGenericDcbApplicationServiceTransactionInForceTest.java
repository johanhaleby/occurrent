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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.generic.GenericCloudEventConverter;
import org.occurrent.application.service.reactor.ReactiveSynchronousEventDispatcher;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.DomainEventConverter;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.dcb.reactor.DcbSynchronousDispatchTransaction;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.dcb.DcbCriteria.tags;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactiveGenericDcbApplicationServiceTransactionInForceTest {

    private static final Tag TAG = Tag.parse("name:1");

    @Test
    void fails_a_command_with_illegal_state_exception_and_never_runs_the_domain_function_when_the_store_reports_its_transaction_in_force_as_an_empty_mono() {
        EmptyTransactionInForceStore store = new EmptyTransactionInForceStore();
        DomainEventConverter domainEventConverter = new DomainEventConverter(new ObjectMapper());
        CloudEventConverter<DomainEvent> cloudEventConverter = new GenericCloudEventConverter<>(domainEventConverter::convertToDomainEvent, domainEventConverter::convertToCloudEvent, Class::getName);
        var applicationService = GenericDcbApplicationService.builder(store, cloudEventConverter)
                .tagGenerator(event -> Set.of(TAG))
                .synchronousSubscriptions(new NoOpDispatcher())
                .build();
        AtomicInteger decisions = new AtomicInteger();

        Throwable thrown = catchThrowable(() -> applicationService.execute(tags(TAG), events -> {
            decisions.incrementAndGet();
            return List.of(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "Johan"));
        }).block());

        assertAll(
                () -> assertThat(thrown).as("exception reaching the caller").isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("transactionInForce()"),
                () -> assertThat(decisions).as("domain function runs").hasValue(0),
                () -> assertThat(store.reads).as("reads").hasValue(0),
                () -> assertThat(store.appends).as("appends").hasValue(0));
    }

    private static final class EmptyTransactionInForceStore implements DcbEventStore, DcbSynchronousDispatchTransaction {
        final AtomicInteger reads = new AtomicInteger();
        final AtomicInteger appends = new AtomicInteger();

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            reads.incrementAndGet();
            return Mono.empty();
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events) {
            appends.incrementAndGet();
            return Mono.empty();
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
            appends.incrementAndGet();
            return Mono.empty();
        }

        @Override
        public Mono<Optional<Object>> transactionInForce() {
            return Mono.empty();
        }

        @Override
        public Mono<Void> requireTransactionForSynchronousDispatch(boolean openedByExecutor, Optional<Object> inForceBeforeExecutor) {
            return Mono.empty();
        }
    }

    private static final class NoOpDispatcher implements ReactiveSynchronousEventDispatcher {

        @Override
        public WriteCheck beforeWrite() {
            return WriteCheck.NONE;
        }

        @Override
        public Mono<Void> dispatch(List<CloudEvent> writtenCloudEvents, boolean transactional) {
            return Mono.empty();
        }

        @Override
        public boolean hasSubscriptions() {
            return true;
        }
    }
}
