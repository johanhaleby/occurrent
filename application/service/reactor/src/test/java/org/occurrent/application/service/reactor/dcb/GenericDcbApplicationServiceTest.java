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

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.eventstore.api.dcb.*;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.URI;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;
import static org.occurrent.eventstore.api.dcb.DcbCriteria.tags;

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores.class)
class GenericDcbApplicationServiceTest {

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private ReactorMongoEventStore eventStore;

    @BeforeEach
    void create_reactive_event_store() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".dcbappservice");
        MongoClient mongoClient = MongoClients.create(connectionString);
        ReactiveMongoTemplate mongoTemplate = new ReactiveMongoTemplate(mongoClient, requireNonNull(connectionString.getDatabase()));
        ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase())));
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .eventStoreCapabilities(STREAM, DCB)
                .build();
        eventStore = new ReactorMongoEventStore(mongoTemplate, config);
    }

    @Test
    void reads_by_dcb_query_and_appends_with_tags_from_domain_events() {
        eventStore.append(List.of(DcbCloudEvents.withTags(converter().toCloudEvent(new NameDefined("name:1")), Set.of(Tag.parse("name:1"))))).block();
        GenericDcbApplicationService<DomainEvent> applicationService = new GenericDcbApplicationService<>(eventStore, converter(), event -> Set.of(Tag.parse(event.name())));

        DcbAppendResult result = applicationService.execute(tags(Tag.parse("name:1")), events -> {
            assertThat(events).extracting(DomainEvent::type).containsExactly("NameDefined");
            return List.of(new NameChanged("name:1"));
        }).block();

        assertThat(requireNonNull(result).eventCount()).isEqualTo(1);
        DcbEventStream eventStream = eventStore.read(tags(Tag.parse("name:1"))).block();
        assertThat(requireNonNull(eventStream).events()).extracting(CloudEvent::getType).containsExactly("NameDefined", "NameChanged");
        assertThat(DcbCloudEvents.getTags(eventStream.events().get(1))).containsExactly(Tag.of("name", "1"));
    }

    @Test
    void does_not_append_when_domain_function_returns_no_events() {
        GenericDcbApplicationService<DomainEvent> applicationService = new GenericDcbApplicationService<>(eventStore, converter(), event -> Set.of(Tag.parse(event.name())));

        StepVerifier.create(applicationService.execute(tags(Tag.parse("name:1")), events -> List.of()))
                .expectNextCount(0)
                .verifyComplete();

        assertThat(requireNonNull(eventStore.read(tags(Tag.parse("name:1"))).block()).events()).isEmpty();
    }

    @Test
    void runs_the_side_effect_once_after_a_successful_append() {
        GenericDcbApplicationService<DomainEvent> applicationService = new GenericDcbApplicationService<>(eventStore, converter(), event -> Set.of(Tag.parse(event.name())));
        AtomicInteger sideEffectInvocations = new AtomicInteger();

        applicationService.execute(tags(Tag.parse("name:1")),
                DcbExecuteOptions.<DomainEvent>options().sideEffect(events -> Mono.fromRunnable(() -> {
                    assertThat(events).extracting(DomainEvent::type).containsExactly("NameDefined");
                    sideEffectInvocations.incrementAndGet();
                })),
                events -> List.of(new NameDefined("name:1"))).block();

        assertThat(sideEffectInvocations).hasValue(1);
    }

    @Test
    void does_not_run_the_side_effect_when_no_events_are_produced() {
        GenericDcbApplicationService<DomainEvent> applicationService = new GenericDcbApplicationService<>(eventStore, converter(), event -> Set.of(Tag.parse(event.name())));
        AtomicInteger sideEffectInvocations = new AtomicInteger();

        applicationService.execute(tags(Tag.parse("name:1")),
                DcbExecuteOptions.<DomainEvent>options().sideEffect(events -> Mono.fromRunnable(sideEffectInvocations::incrementAndGet)),
                events -> List.<DomainEvent>of()).block();

        assertThat(sideEffectInvocations).hasValue(0);
    }

    @Test
    void retries_from_a_fresh_dcb_read_when_append_condition_detects_a_conflict() {
        eventStore.append(List.of(DcbCloudEvents.withTags(converter().toCloudEvent(new NameDefined("name:1")), Set.of(Tag.parse("name:1"))))).block();
        CloudEvent conflictingEvent = DcbCloudEvents.withTags(converter().toCloudEvent(new NameChangedByOther("name:1")), Set.of(Tag.parse("name:1")));
        ConflictingOnceDcbEventStore conflictingStore = new ConflictingOnceDcbEventStore(eventStore, conflictingEvent);
        AtomicInteger attempts = new AtomicInteger();
        GenericDcbApplicationService<DomainEvent> applicationService = new GenericDcbApplicationService<>(conflictingStore, converter(), event -> Set.of(Tag.parse(event.name())));

        DcbAppendResult result = applicationService.execute(tags(Tag.parse("name:1")), events -> {
            int attempt = attempts.incrementAndGet();
            if (attempt == 1) {
                assertThat(events).extracting(DomainEvent::type).containsExactly("NameDefined");
            } else {
                assertThat(events).extracting(DomainEvent::type).containsExactly("NameDefined", "NameChangedByOther");
            }
            return List.of(new NameChangedByService("name:1"));
        }).block();

        assertThat(result).isNotNull();
        assertThat(attempts).hasValue(2);
        assertThat(requireNonNull(eventStore.read(tags(Tag.parse("name:1"))).block()).events())
                .extracting(CloudEvent::getType)
                .containsExactly("NameDefined", "NameChangedByOther", "NameChangedByService");
    }

    @Test
    void runs_the_side_effect_once_even_when_the_append_retries_after_a_conflict() {
        eventStore.append(List.of(DcbCloudEvents.withTags(converter().toCloudEvent(new NameDefined("name:1")), Set.of(Tag.parse("name:1"))))).block();
        CloudEvent conflictingEvent = DcbCloudEvents.withTags(converter().toCloudEvent(new NameChangedByOther("name:1")), Set.of(Tag.parse("name:1")));
        ConflictingOnceDcbEventStore conflictingStore = new ConflictingOnceDcbEventStore(eventStore, conflictingEvent);
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger sideEffectInvocations = new AtomicInteger();
        GenericDcbApplicationService<DomainEvent> applicationService = new GenericDcbApplicationService<>(conflictingStore, converter(), event -> Set.of(Tag.parse(event.name())));

        applicationService.execute(tags(Tag.parse("name:1")),
                DcbExecuteOptions.<DomainEvent>options().sideEffect(events -> Mono.fromRunnable(sideEffectInvocations::incrementAndGet)),
                events -> {
                    attempts.incrementAndGet();
                    return List.of(new NameChangedByService("name:1"));
                }).block();

        // The decider runs twice (the first append conflicts, the second succeeds), but the side-effect is composed
        // after the retry, so it fires once on the committed result, not once per attempt.
        assertThat(attempts).hasValue(2);
        assertThat(sideEffectInvocations).hasValue(1);
    }

    @Test
    void rethrows_the_condition_failure_when_the_retries_are_exhausted() {
        eventStore.append(List.of(DcbCloudEvents.withTags(converter().toCloudEvent(new NameDefined("name:1")), Set.of(Tag.parse("name:1"))))).block();
        AlwaysConflictingDcbEventStore conflictingStore = new AlwaysConflictingDcbEventStore(eventStore, converter());
        AtomicInteger attempts = new AtomicInteger();
        GenericDcbApplicationService<DomainEvent> applicationService = new GenericDcbApplicationService<>(conflictingStore, converter(), event -> Set.of(Tag.parse(event.name())));

        StepVerifier.create(applicationService.execute(tags(Tag.parse("name:1")), events -> {
                    attempts.incrementAndGet();
                    return List.of(new NameChangedByService("name:1"));
                }))
                .expectError(DcbAppendConditionNotFulfilledException.class)
                .verify();

        // The default policy allows five attempts in total (the initial attempt plus four retries) before giving up,
        // matching the blocking counterpart, so the decider runs five times and the original condition failure
        // surfaces rather than a retry-exhausted wrapper.
        assertThat(attempts).hasValue(5);
    }

    private static CloudEventConverter<DomainEvent> converter() {
        return new CloudEventConverter<>() {
            @Override
            public CloudEvent toCloudEvent(DomainEvent domainEvent) {
                return CloudEventBuilder.v1()
                        .withId(UUID.randomUUID().toString())
                        .withSource(URI.create("urn:test"))
                        .withType(domainEvent.type())
                        .withData(domainEvent.name().getBytes(UTF_8))
                        .build();
            }

            @Override
            public DomainEvent toDomainEvent(CloudEvent cloudEvent) {
                String name = new String(requireNonNull(cloudEvent.getData()).toBytes(), UTF_8);
                return switch (cloudEvent.getType()) {
                    case "NameDefined" -> new NameDefined(name);
                    case "NameChanged" -> new NameChanged(name);
                    case "NameChangedByOther" -> new NameChangedByOther(name);
                    case "NameChangedByService" -> new NameChangedByService(name);
                    default -> throw new IllegalArgumentException(cloudEvent.getType());
                };
            }

            @Override
            public String getCloudEventType(Class<? extends DomainEvent> type) {
                return type.getSimpleName();
            }
        };
    }

    private interface DomainEvent {
        String name();

        default String type() {
            return getClass().getSimpleName();
        }
    }

    private record NameDefined(String name) implements DomainEvent {
    }

    private record NameChanged(String name) implements DomainEvent {
    }

    private record NameChangedByOther(String name) implements DomainEvent {
    }

    private record NameChangedByService(String name) implements DomainEvent {
    }

    /**
     * A reactive DCB event store that, on the first conditional append, first commits a conflicting matching event so
     * the carried consistency token is stale and the append fails once, then delegates normally on later attempts.
     */
    private static class ConflictingOnceDcbEventStore implements DcbEventStore {
        private final DcbEventStore delegate;
        private final CloudEvent conflictingEvent;
        private final AtomicBoolean conflictInserted = new AtomicBoolean();

        private ConflictingOnceDcbEventStore(DcbEventStore delegate, CloudEvent conflictingEvent) {
            this.delegate = delegate;
            this.conflictingEvent = conflictingEvent;
        }

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            return delegate.read(criteria, options);
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events) {
            return delegate.append(events);
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
            if (conflictInserted.compareAndSet(false, true)) {
                return delegate.append(List.of(conflictingEvent)).then(delegate.append(events, condition));
            }
            return delegate.append(events, condition);
        }
    }

    /**
     * A reactive DCB event store that commits a fresh conflicting matching event before every conditional append, so
     * the carried consistency token is always stale and the condition never holds. It drives the retry policy to
     * exhaustion.
     */
    private static class AlwaysConflictingDcbEventStore implements DcbEventStore {
        private final DcbEventStore delegate;
        private final CloudEventConverter<DomainEvent> converter;

        private AlwaysConflictingDcbEventStore(DcbEventStore delegate, CloudEventConverter<DomainEvent> converter) {
            this.delegate = delegate;
            this.converter = converter;
        }

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            return delegate.read(criteria, options);
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events) {
            return delegate.append(events);
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
            CloudEvent interloper = DcbCloudEvents.withTags(converter.toCloudEvent(new NameChangedByOther("name:1")), Set.of(Tag.parse("name:1")));
            return delegate.append(List.of(interloper)).then(delegate.append(events, condition));
        }
    }
}
