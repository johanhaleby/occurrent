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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.application.service.reactor.ReactiveSynchronousEventDispatcher;
import org.occurrent.application.service.reactor.ReactiveTransactionExecutor;
import org.occurrent.application.service.reactor.dcb.GenericDcbApplicationService;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Over the in-memory store a DCB command with a synchronous subscription and no transaction stores its event and hands it
 * to the handler. The store has no transaction to check, so the service doesn't refuse it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactiveSynchronousSubscriptionsOverTheInMemoryStoreTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final Tag ACCOUNT = Tag.of("name", "acct");
    private static final DcbCriteria CRITERIA = DcbCriteria.tags(ACCOUNT);

    private ReactiveEventStore eventStore;
    private CloudEventConverter<DomainEvent> converter;

    @BeforeEach
    void initialize() {
        eventStore = new ReactiveEventStore(new InMemoryEventStore());
        converter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
    }

    @Test
    void a_command_without_a_transaction_stores_the_event_and_dispatches_it_to_the_synchronous_handler() {
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        var applicationService = GenericDcbApplicationService.builder(eventStore, converter)
                .tagGenerator((DomainEvent event) -> Set.of(ACCOUNT))
                .synchronousSubscriptions(dispatcher)
                .transactionExecutor(ReactiveTransactionExecutor.noTransaction())
                .build();
        String eventId = UUID.randomUUID().toString();

        DcbAppendResult result = applicationService.execute(CRITERIA, events -> List.of(new NameWasChanged(eventId, LocalDateTime.now(), "name", "Johan"))).block(TIMEOUT);

        assertThat(result).isNotNull();
        List<String> stored = requireNonNull(eventStore.read(CRITERIA).block(TIMEOUT)).events().stream().map(CloudEvent::getId).toList();
        assertThat(stored).as("events in the boundary").containsExactly(eventId);
        assertThat(dispatcher.dispatched).as("events the handler got").extracting(CloudEvent::getId).containsExactly(eventId);
    }

    private static final class RecordingDispatcher implements ReactiveSynchronousEventDispatcher {
        final List<CloudEvent> dispatched = new CopyOnWriteArrayList<>();

        @Override
        public WriteCheck beforeWrite() {
            return WriteCheck.NONE;
        }

        @Override
        public Mono<Void> dispatch(List<CloudEvent> writtenCloudEvents, boolean transactional) {
            return Mono.fromRunnable(() -> dispatched.addAll(writtenCloudEvents));
        }

        @Override
        public boolean hasSubscriptions() {
            return true;
        }
    }
}
