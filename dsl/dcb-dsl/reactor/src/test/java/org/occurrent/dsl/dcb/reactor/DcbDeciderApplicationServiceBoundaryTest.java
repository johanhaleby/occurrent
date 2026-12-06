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

package org.occurrent.dsl.dcb.reactor;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.service.dcb.TagGenerator;
import org.occurrent.application.service.reactor.dcb.DcbApplicationService;
import org.occurrent.application.service.reactor.dcb.DcbExecuteOptions;
import org.occurrent.application.service.reactor.dcb.GenericDcbApplicationService;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.dsl.dcb.DcbDecider;
import org.occurrent.dsl.dcb.DecisionBoundary;
import org.occurrent.dsl.dcb.EventSelector;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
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
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.eventstore.api.EventStoreCapability.DCB;
import static org.occurrent.eventstore.api.EventStoreCapability.STREAM;

@Testcontainers
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class DcbDeciderApplicationServiceBoundaryTest {

    private static final String CUSTOM_TYPE_PREFIX = "custom:";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private ReactorMongoEventStore eventStore;
    private CloudEventConverter<DomainEvent> converter;
    private DcbApplicationService<DomainEvent> applicationService;
    private DcbDeciderApplicationService<DomainEvent> deciderApplicationService;
    private LocalDateTime time;

    @BeforeEach
    void create_instances() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".dcbdeciderboundary");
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
        converter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        applicationService = serviceWith(converter);
        deciderApplicationService = new DcbDeciderApplicationService<>(applicationService);
        time = LocalDateTime.now();
    }

    @Nested
    class AClassBasedBoundary {

        @Test
        void reads_and_appends_through_the_cloud_event_types_of_the_service_converter() {
            // Given
            append(converter, new NameDefined("event-0", time, "name", "Jane Doe"));

            // When
            Decider.Decision<String, DomainEvent> decision = deciderApplicationService.executeAndReturnDecision(new ChangeName("John Doe"), classBasedNameDcbDecider()).block();

            // Then
            assertAll(
                    () -> assertThat(requireNonNull(decision).state()).isEqualTo("John Doe"),
                    () -> assertThat(readNameEvents(converter)).containsExactly(
                            new NameDefined("event-0", time, "name", "Jane Doe"),
                            new NameWasChanged("event-2", time, "name", "John Doe"))
            );
        }

        @Test
        void reads_and_appends_through_a_non_default_cloud_event_type_of_the_service_converter() {
            // Given a converter that stores every class under a type other than its class name
            CloudEventConverter<DomainEvent> customTypeConverter = customTypeConverter();
            var customTypeService = new DcbDeciderApplicationService<>(serviceWith(customTypeConverter));
            append(customTypeConverter, new NameDefined("event-0", time, "name", "Jane Doe"));

            // When the decider asks for a change on top of the stored event
            Decider.Decision<String, DomainEvent> decision = customTypeService.executeAndReturnDecision(new ChangeName("John Doe"), classBasedNameDcbDecider()).block();

            // Then the stored event was read under the custom type, and the new one was written under it as well
            assertAll(
                    () -> assertThat(requireNonNull(decision).state()).isEqualTo("John Doe"),
                    () -> assertThat(eventStore.read(DcbCriteria.type(CUSTOM_TYPE_PREFIX + NameDefined.class.getName())).block().events()).hasSize(1),
                    () -> assertThat(eventStore.read(DcbCriteria.type(CUSTOM_TYPE_PREFIX + NameWasChanged.class.getName())).block().events()).hasSize(1),
                    () -> assertThat(readNameEvents(customTypeConverter)).hasSize(2)
            );
        }

        @Test
        void does_not_see_the_events_of_the_default_types_when_the_service_converter_has_a_non_default_type() {
            // Given an event stored under the default type, which the custom type lookup does not name
            append(converter, new NameDefined("event-0", time, "name", "Jane Doe"));
            var customTypeService = new DcbDeciderApplicationService<>(serviceWith(customTypeConverter()));

            // When
            List<DomainEvent> newEvents = customTypeService.executeAndReturnEvents(new DefineName("Jane Doe"), classBasedNameDcbDecider()).block();

            // Then the old event was invisible to the decision, so the name was defined again
            assertThat(newEvents).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe"));
        }

        @Test
        void criteriaFor_equals_toCriteria_with_the_type_getter_of_the_service_converter() {
            // When
            DcbCriteria criteria = deciderApplicationService.criteriaFor(new ChangeName("John Doe"), classBasedNameDcbDecider());

            // Then
            assertThat(criteria).isEqualTo(classBasedNameBoundary().toCriteria(type -> converter.getCloudEventType(type)));
        }

        @Test
        void criteriaFor_with_a_non_default_type_equals_toCriteria_with_that_converters_getter_and_differs_from_the_default() {
            // Given
            CloudEventConverter<DomainEvent> customTypeConverter = customTypeConverter();
            var customTypeService = new DcbDeciderApplicationService<>(serviceWith(customTypeConverter));

            // When
            DcbCriteria criteria = customTypeService.criteriaFor(new ChangeName("John Doe"), classBasedNameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(criteria).isEqualTo(classBasedNameBoundary().toCriteria(type -> customTypeConverter.getCloudEventType(type))),
                    () -> assertThat(criteria).isNotEqualTo(classBasedNameBoundary().toCriteria(type -> converter.getCloudEventType(type)))
            );
        }

        @Test
        void criteriaFor_a_list_of_commands_equals_toCriteria_with_the_type_getter_of_the_service_converter() {
            // When
            DcbCriteria criteria = deciderApplicationService.criteriaFor(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), classBasedNameDcbDecider());

            // Then
            assertThat(criteria).isEqualTo(classBasedNameBoundary().toCriteria(type -> converter.getCloudEventType(type)));
        }

        @Test
        void criteriaFor_an_unrecognized_command_throws_IllegalArgumentException() {
            // Given
            var unrecognizingDecider = DcbDecider.fromBoundary(
                    nameDecider(),
                    (NameCommand command) -> command instanceof DefineName ? classBasedNameBoundary() : null,
                    (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event))
            );

            // When
            Throwable thrown = catchThrowable(() -> deciderApplicationService.criteriaFor(new ChangeName("John Doe"), unrecognizingDecider));

            // Then
            assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void a_batch_of_commands_is_decided_and_appended_as_one_unit_under_the_resolved_boundary() {
            // When
            List<DomainEvent> newEvents = deciderApplicationService.executeAndReturnEvents(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), classBasedNameDcbDecider()).block();

            // Then
            assertAll(
                    () -> assertThat(newEvents).containsExactly(
                            new NameDefined("event-1", time, "name", "Jane Doe"),
                            new NameWasChanged("event-2", time, "name", "John Doe")),
                    () -> assertThat(readNameEvents(converter)).containsExactlyElementsOf(requireNonNull(newEvents))
            );
        }

        @Test
        void a_batch_whose_commands_resolve_to_different_class_based_boundaries_fails_with_IllegalArgumentException_inside_the_Mono() {
            // Given
            var perCommandDecider = DcbDecider.fromBoundary(
                    nameDecider(),
                    (NameCommand command) -> DecisionBoundary.<DomainEvent>events(NameDefined.class, NameWasChanged.class).taggedWith(Tag.of("name", command instanceof DefineName ? "a" : "b")),
                    (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event))
            );

            // When
            Mono<DcbAppendResult> result = deciderApplicationService.execute(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), perCommandDecider);

            // Then
            StepVerifier.create(result).expectError(IllegalArgumentException.class).verify();
        }

        @Test
        void an_unrecognized_command_fails_inside_the_Mono_and_not_while_it_is_built() {
            // Given
            var unrecognizingDecider = DcbDecider.fromBoundary(
                    nameDecider(),
                    (NameCommand command) -> command instanceof DefineName ? classBasedNameBoundary() : null,
                    (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event))
            );

            // When building the Mono does not throw
            Mono<Decider.Decision<String, DomainEvent>> result = deciderApplicationService.executeAndReturnDecision(new ChangeName("John Doe"), unrecognizingDecider);

            // Then the failure is delivered to the subscriber
            StepVerifier.create(result).expectError(IllegalArgumentException.class).verify();
        }
    }

    @Nested
    class ARawBoundary {

        @Test
        void reads_and_appends_as_before() {
            // Given
            append(converter, new NameDefined("event-0", time, "name", "Jane Doe"));

            // When
            Decider.Decision<String, DomainEvent> decision = deciderApplicationService.executeAndReturnDecision(new ChangeName("John Doe"), rawNameDcbDecider()).block();

            // Then
            assertAll(
                    () -> assertThat(requireNonNull(decision).state()).isEqualTo("John Doe"),
                    () -> assertThat(readNameEvents(converter)).containsExactly(
                            new NameDefined("event-0", time, "name", "Jane Doe"),
                            new NameWasChanged("event-2", time, "name", "John Doe"))
            );
        }

        @Test
        void criteriaFor_gives_the_lifted_criteria_unchanged() {
            // When
            DcbCriteria criteria = deciderApplicationService.criteriaFor(new ChangeName("John Doe"), rawNameDcbDecider());

            // Then
            assertThat(criteria).isEqualTo(nameQuery());
        }

        @Test
        void criteriaFor_a_list_of_commands_gives_the_lifted_criteria_unchanged() {
            // When
            DcbCriteria criteria = deciderApplicationService.criteriaFor(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), rawNameDcbDecider());

            // Then
            assertThat(criteria).isEqualTo(nameQuery());
        }

        @Test
        void a_batch_appends_all_events_in_order() {
            // When
            List<DomainEvent> newEvents = deciderApplicationService.executeAndReturnEvents(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), rawNameDcbDecider()).block();

            // Then
            assertThat(newEvents).containsExactly(
                    new NameDefined("event-1", time, "name", "Jane Doe"),
                    new NameWasChanged("event-2", time, "name", "John Doe"));
        }
    }

    @Nested
    class AnApplicationServiceThatWrapsAnotherOne {

        @Test
        void fails_with_UnsupportedOperationException_naming_the_wrapper_inside_the_Mono_when_the_boundary_names_event_classes() {
            // Given
            var wrapper = new DelegatingApplicationService(applicationService);

            // When building the Mono does not throw
            Mono<DcbAppendResult> result = new DcbDeciderApplicationService<>(wrapper).execute(new DefineName("Jane Doe"), classBasedNameDcbDecider());

            // Then the subscriber is told, and nothing was written
            StepVerifier.create(result)
                    .expectErrorSatisfies(error -> assertThat(error)
                            .isInstanceOf(UnsupportedOperationException.class)
                            .hasMessageContaining(DelegatingApplicationService.class.getName())
                            .hasMessageContaining("forward getCloudEventType(Class)"))
                    .verify();
            assertThat(readNameEvents(converter)).isEmpty();
        }

        @Test
        void fails_per_subscription_for_every_execute_variant_when_the_boundary_names_event_classes() {
            // Given
            var wrapperService = new DcbDeciderApplicationService<>(new DelegatingApplicationService(applicationService));
            var decider = classBasedNameDcbDecider();

            // When
            List<Mono<?>> results = List.of(
                    wrapperService.execute(List.of(new DefineName("Jane Doe")), decider),
                    wrapperService.executeAndReturnDecision(List.of(new DefineName("Jane Doe")), decider),
                    wrapperService.executeAndReturnState(new DefineName("Jane Doe"), decider),
                    wrapperService.executeAndReturnEvents(new DefineName("Jane Doe"), decider));

            // Then
            results.forEach(result -> StepVerifier.create(result).expectError(UnsupportedOperationException.class).verify());
        }

        @Test
        void executes_a_raw_boundary_without_forwarding_getCloudEventType() {
            // Given
            var wrapper = new DelegatingApplicationService(applicationService);

            // When
            DcbAppendResult result = new DcbDeciderApplicationService<>(wrapper).execute(new DefineName("Jane Doe"), rawNameDcbDecider()).block();

            // Then
            assertAll(
                    () -> assertThat(result).isNotNull(),
                    () -> assertThat(readNameEvents(converter)).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe"))
            );
        }

        @Test
        void executes_a_boundary_that_names_event_classes_when_it_forwards_getCloudEventType() {
            // Given
            var wrapper = new ForwardingApplicationService(applicationService);

            // When
            DcbAppendResult result = new DcbDeciderApplicationService<>(wrapper).execute(new DefineName("Jane Doe"), classBasedNameDcbDecider()).block();

            // Then
            assertAll(
                    () -> assertThat(result).isNotNull(),
                    () -> assertThat(readNameEvents(converter)).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe"))
            );
        }
    }

    private DcbApplicationService<DomainEvent> serviceWith(CloudEventConverter<DomainEvent> eventConverter) {
        return new GenericDcbApplicationService<>(eventStore, eventConverter, (DomainEvent event) -> Set.of(tagFor(event)), GenericDcbApplicationService.defaultRetry());
    }

    // Writes every event under a type with a prefix and reads it back from that type
    private CloudEventConverter<DomainEvent> customTypeConverter() {
        return new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test"))
                .idMapper(DomainEvent::eventId)
                .typeMapper(new CloudEventTypeMapper<>() {
                    @Override
                    public String getCloudEventType(Class<? extends DomainEvent> type) {
                        return CUSTOM_TYPE_PREFIX + type.getName();
                    }

                    @Override
                    @SuppressWarnings("unchecked")
                    public <E extends DomainEvent> Class<E> getDomainEventType(String cloudEventType) {
                        try {
                            return (Class<E>) Class.forName(cloudEventType.substring(CUSTOM_TYPE_PREFIX.length()));
                        } catch (ClassNotFoundException e) {
                            throw new IllegalArgumentException(e);
                        }
                    }
                })
                .build();
    }

    private static EventSelector<DomainEvent> classBasedNameBoundary() {
        return DecisionBoundary.<DomainEvent>events(NameDefined.class, NameWasChanged.class).taggedWith(Tag.of("name", "name"));
    }

    private DcbDecider<NameCommand, String, DomainEvent> classBasedNameDcbDecider() {
        return DcbDecider.fromBoundary(nameDecider(), (NameCommand command) -> classBasedNameBoundary(), (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event)));
    }

    private DcbDecider<NameCommand, String, DomainEvent> rawNameDcbDecider() {
        return DcbDecider.from(nameDecider(), (NameCommand command) -> nameQuery(), (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event)));
    }

    private Decider<NameCommand, String, DomainEvent> nameDecider() {
        return nameDeciderAt(time);
    }

    private static Decider<NameCommand, String, DomainEvent> nameDeciderAt(LocalDateTime at) {
        return Decider.create(
                "",
                (NameCommand command, String state) -> switch (command) {
                    case DefineName defineName -> state.isEmpty() ? List.of(new NameDefined("event-1", at, "name", defineName.name())) : List.of();
                    case ChangeName changeName -> List.of(new NameWasChanged("event-2", at, "name", changeName.name()));
                },
                (state, event) -> event.name()
        );
    }

    private void append(CloudEventConverter<DomainEvent> eventConverter, DomainEvent... events) {
        List<Tag> tags = List.of(Tag.of("name", "name"));
        var cloudEvents = eventConverter.toCloudEvents(List.of(events)).stream()
                .map(event -> DcbCloudEvents.withTags(event, tags))
                .toList();
        eventStore.append(cloudEvents).block();
    }

    private List<DomainEvent> readNameEvents(CloudEventConverter<DomainEvent> eventConverter) {
        return eventConverter.toDomainEvents(requireNonNull(eventStore.read(nameQuery()).block()).events().stream()).toList();
    }

    private static DcbCriteria nameQuery() {
        return DcbCriteria.tags(Tag.of("name", "name"));
    }

    private static Tag tagFor(DomainEvent event) {
        return Tag.of("name", event.userId());
    }

    private sealed interface NameCommand {
    }

    private record DefineName(String name) implements NameCommand {
    }

    private record ChangeName(String name) implements NameCommand {
    }

    private static class DelegatingApplicationService implements DcbApplicationService<DomainEvent> {
        private final DcbApplicationService<DomainEvent> delegate;

        DelegatingApplicationService(DcbApplicationService<DomainEvent> delegate) {
            this.delegate = delegate;
        }

        @Override
        public Mono<DcbAppendResult> execute(DcbCriteria criteria, DcbExecuteOptions<DomainEvent> options, Function<List<DomainEvent>, List<DomainEvent>> functionThatCallsDomainModel) {
            return delegate.execute(criteria, options, functionThatCallsDomainModel);
        }

        @Override
        public Mono<Boolean> isAppendConfirmed(DcbAppendResult appendResult) {
            return delegate.isAppendConfirmed(appendResult);
        }
    }

    private static final class ForwardingApplicationService extends DelegatingApplicationService {
        private final DcbApplicationService<DomainEvent> forwardTo;

        ForwardingApplicationService(DcbApplicationService<DomainEvent> delegate) {
            super(delegate);
            this.forwardTo = delegate;
        }

        @Override
        public String getCloudEventType(Class<? extends DomainEvent> type) {
            return forwardTo.getCloudEventType(type);
        }
    }
}
