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

package org.occurrent.dsl.dcb.blocking;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.*;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.generic.GenericCloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.service.blocking.dcb.DcbApplicationService;
import org.occurrent.application.service.blocking.dcb.DcbExecuteOptions;
import org.occurrent.application.service.blocking.dcb.GenericDcbApplicationService;
import org.occurrent.application.service.dcb.TagGenerator;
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
import org.occurrent.eventstore.inmemory.InMemoryEventStore;

import java.net.URI;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("DcbApplicationServiceDeciders")
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class DcbDeciderApplicationServiceTest {

    private InMemoryEventStore eventStore;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private DcbApplicationService<DomainEvent> applicationService;
    private DcbDeciderApplicationService<DomainEvent> deciderApplicationService;
    private LocalDateTime time;

    @BeforeEach
    void create_instances() {
        eventStore = new InMemoryEventStore();
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        applicationService = new GenericDcbApplicationService<>(
                eventStore,
                cloudEventConverter,
                (DomainEvent event) -> Set.of(tagFor(event)),
                GenericDcbApplicationService.defaultRetryStrategy()
        );
        deciderApplicationService = new DcbDeciderApplicationService<>(applicationService);
        time = LocalDateTime.now();
    }

    @Nested
    @DisplayName("execute")
    class Execute {

        @Test
        void appends_the_events_decided_by_the_decider() {
            // When
            Optional<DcbAppendResult> result = deciderApplicationService.execute(new DefineName("Jane Doe"), nameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(result).isPresent(),
                    () -> assertThat(result.orElseThrow().eventCount()).isEqualTo(1),
                    () -> assertThat(readNameEvents("name")).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe"))
            );
        }

        @Test
        void returns_empty_when_the_decision_produces_no_new_events() {
            // Given
            append(new NameDefined("event-0", time, "name", "Jane Doe"));

            // When
            Optional<DcbAppendResult> result = deciderApplicationService.execute(new DefineName("Jane Doe"), nameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(result).isEmpty(),
                    () -> assertThat(readNameEvents("name")).containsExactly(new NameDefined("event-0", time, "name", "Jane Doe"))
            );
        }

        @Test
        void appends_events_for_multiple_commands_that_resolve_to_the_same_boundary() {
            // When
            Optional<DcbAppendResult> result = deciderApplicationService.execute(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), nameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(result).isPresent(),
                    () -> assertThat(readNameEvents("name")).containsExactly(
                            new NameDefined("event-1", time, "name", "Jane Doe"),
                            new NameWasChanged("event-2", time, "name", "John Doe")
                    )
            );
        }

        @Test
        void throws_IllegalArgumentException_when_the_decider_does_not_recognize_the_command() {
            // Given
            var unrecognizingDecider = DcbDecider.from(
                    nameDecider(),
                    (NameCommand command) -> command instanceof DefineName ? nameQuery("name") : null,
                    (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event))
            );

            // When
            var thrown = catchThrowable(() -> deciderApplicationService.execute(new ChangeName("John Doe"), unrecognizingDecider));

            // Then
            assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void throws_IllegalArgumentException_when_commands_in_a_batch_resolve_to_different_boundaries() {
            // Given
            var perCommandDecider = DcbDecider.from(
                    nameDecider(),
                    (NameCommand command) -> switch (command) {
                        case DefineName defineName -> nameQuery(defineName.name());
                        case ChangeName changeName -> nameQuery(changeName.name());
                        case NoOp __ -> nameQuery("name");
                    },
                    (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event))
            );

            // When
            var thrown = catchThrowable(() -> deciderApplicationService.execute(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), perCommandDecider));

            // Then
            assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void executes_under_the_boundary_it_is_given_without_asking_the_decider_for_one() {
            // Given a criteria function that counts how often it is asked
            AtomicInteger derivations = new AtomicInteger();
            var countingDecider = DcbDecider.from(
                    nameDecider(),
                    (NameCommand command) -> {
                        derivations.incrementAndGet();
                        return nameQuery("name");
                    },
                    (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event))
            );

            // When the boundary is passed in rather than derived
            Optional<DcbAppendResult> result = deciderApplicationService.execute(nameQuery("name"), List.of(new DefineName("Jane Doe")), countingDecider);

            // Then the events landed and the decider was never asked to resolve a boundary
            assertAll(
                    () -> assertThat(result).isPresent(),
                    () -> assertThat(derivations).hasValue(0),
                    () -> assertThat(readNameEvents("name")).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe"))
            );
        }
    }

    @Nested
    @DisplayName("executeAndReturnDecision")
    class ExecuteAndReturnDecision {

        @Test
        void returns_the_folded_state_plus_the_new_events() {
            // Given
            append(new NameDefined("event-0", time, "name", "Jane Doe"));

            // When
            Decider.Decision<String, DomainEvent> decision = deciderApplicationService.executeAndReturnDecision(new ChangeName("John Doe"), nameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(decision.state()).isEqualTo("John Doe"),
                    () -> assertThat(decision.events()).containsExactly(new NameWasChanged("event-2", time, "name", "John Doe"))
            );
        }

        @Test
        void throws_IllegalArgumentException_when_the_decider_does_not_recognize_the_command() {
            // Given
            var unrecognizingDecider = DcbDecider.from(
                    nameDecider(),
                    (NameCommand command) -> command instanceof DefineName ? nameQuery("name") : null,
                    (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event))
            );

            // When
            var thrown = catchThrowable(() -> deciderApplicationService.executeAndReturnDecision(new ChangeName("John Doe"), unrecognizingDecider));

            // Then
            assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    @DisplayName("executeAndReturnState")
    class ExecuteAndReturnState {

        @Test
        void returns_the_folded_state_after_multiple_commands() {
            // When
            deciderApplicationService.execute(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), nameDcbDecider());
            String state = deciderApplicationService.executeAndReturnState(NoOp.INSTANCE, nameDcbDecider());

            // Then
            assertThat(state).isEqualTo("John Doe");
        }
    }

    @Nested
    @DisplayName("executeAndReturnEvents")
    class ExecuteAndReturnEvents {

        @Test
        void returns_the_new_events_for_multiple_commands_in_order() {
            // When
            List<DomainEvent> newEvents = deciderApplicationService.executeAndReturnEvents(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), nameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(newEvents).containsExactly(
                            new NameDefined("event-1", time, "name", "Jane Doe"),
                            new NameWasChanged("event-2", time, "name", "John Doe")
                    ),
                    () -> assertThat(readNameEvents("name")).containsExactlyElementsOf(newEvents)
            );
        }
    }

    @Nested
    @DisplayName("a boundary that names event classes")
    class ClassBasedBoundary {

        @Test
        void reads_the_events_of_the_named_classes_under_the_cloud_event_types_of_the_application_service() {
            // Given
            append(new NameDefined("event-0", time, "name", "Jane Doe"));

            // When
            Decider.Decision<String, DomainEvent> decision = deciderApplicationService.executeAndReturnDecision(new ChangeName("John Doe"), classBasedNameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(decision.state()).isEqualTo("John Doe"),
                    () -> assertThat(readNameEvents("name")).containsExactly(
                            new NameDefined("event-0", time, "name", "Jane Doe"),
                            new NameWasChanged("event-2", time, "name", "John Doe")
                    )
            );
        }

        @Test
        void criteriaFor_resolves_the_boundary_with_the_converter_of_the_application_service() {
            // When
            DcbCriteria criteria = deciderApplicationService.criteriaFor(new ChangeName("John Doe"), classBasedNameDcbDecider());

            // Then
            assertThat(criteria).isEqualTo(classBasedNameBoundary().toCriteria(type -> cloudEventConverter.getCloudEventType(type)));
        }

        @Test
        void criteriaFor_a_list_of_commands_resolves_the_boundary_with_the_converter_of_the_application_service() {
            // When
            DcbCriteria criteria = deciderApplicationService.criteriaFor(List.of(new DefineName("Jane Doe"), new ChangeName("John Doe")), classBasedNameDcbDecider());

            // Then
            assertThat(criteria).isEqualTo(classBasedNameBoundary().toCriteria(type -> cloudEventConverter.getCloudEventType(type)));
        }

        @Test
        void reads_an_event_stored_under_an_older_type_string_when_the_boundary_adds_the_old_type_as_an_alternative() {
            // Given an event stored under a type string the class no longer maps to, which the converter still decodes
            var legacyService = new DcbDeciderApplicationService<>(legacyTypeApplicationService());
            appendUnderType(LEGACY_NAME_DEFINED_TYPE, new NameDefined("event-0", time, "name", "Jane Doe"));
            Tag nameTag = Tag.of("name", "name");
            DecisionBoundary<DomainEvent> boundary = DecisionBoundary.anyOf(
                    DecisionBoundary.<DomainEvent>events(NameDefined.class, NameWasChanged.class).taggedWith(nameTag),
                    DecisionBoundary.of(DcbCriteria.type(LEGACY_NAME_DEFINED_TYPE).tags(nameTag)));

            // When
            List<DomainEvent> newEvents = legacyService.executeAndReturnEvents(new DefineName("Jane Doe"), boundaryNameDcbDecider(boundary));

            // Then the decision saw the old event and the stored event is untouched
            assertAll(
                    () -> assertThat(newEvents).isEmpty(),
                    () -> assertThat(eventStore.all()).extracting(CloudEvent::getType).containsExactly(LEGACY_NAME_DEFINED_TYPE)
            );
        }

        @Test
        void reads_an_event_it_wrote_under_a_custom_type_when_the_converter_supplies_the_type_lookup() {
            // Given a converter that writes NameDefined under a custom type and supplies the same type as its lookup
            // The custom type is not the class name nor the simple name
            String customType = "NameDefinedV2";
            var customTypeConverter = new GenericCloudEventConverter<DomainEvent>(
                    cloudEvent -> cloudEventConverter.toDomainEvent(customType.equals(cloudEvent.getType())
                            ? CloudEventBuilder.v1(cloudEvent).withType(NameDefined.class.getName()).build() : cloudEvent),
                    event -> event instanceof NameDefined
                            ? CloudEventBuilder.v1(cloudEventConverter.toCloudEvent(event)).withType(customType).build() : cloudEventConverter.toCloudEvent(event),
                    type -> NameDefined.class.equals(type) ? customType : type.getName());
            var customTypeService = new DcbDeciderApplicationService<>(
                    new GenericDcbApplicationService<>(eventStore, customTypeConverter, (DomainEvent event) -> Set.of(tagFor(event)), GenericDcbApplicationService.defaultRetryStrategy()));
            customTypeService.execute(new DefineName("Jane Doe"), classBasedNameDcbDecider());

            // When
            List<DomainEvent> newEvents = customTypeService.executeAndReturnEvents(new DefineName("Jane Doe"), classBasedNameDcbDecider());

            // Then the decision saw the event it wrote, so nothing more was appended
            assertAll(
                    () -> assertThat(newEvents).isEmpty(),
                    () -> assertThat(eventStore.all()).extracting(CloudEvent::getType).containsExactly(customType)
            );
        }

        @Test
        void does_not_read_an_event_stored_under_an_older_type_string_when_the_boundary_only_names_the_class() {
            // Given
            var legacyService = new DcbDeciderApplicationService<>(legacyTypeApplicationService());
            appendUnderType(LEGACY_NAME_DEFINED_TYPE, new NameDefined("event-0", time, "name", "Jane Doe"));
            Tag nameTag = Tag.of("name", "name");
            DecisionBoundary<DomainEvent> boundary = DecisionBoundary.<DomainEvent>events(NameDefined.class, NameWasChanged.class).taggedWith(nameTag);

            // When
            List<DomainEvent> newEvents = legacyService.executeAndReturnEvents(new DefineName("Jane Doe"), boundaryNameDcbDecider(boundary));

            // Then the old event was invisible, so the name was defined again under the current type
            assertAll(
                    () -> assertThat(newEvents).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe")),
                    () -> assertThat(eventStore.all()).extracting(CloudEvent::getType).containsExactly(LEGACY_NAME_DEFINED_TYPE, NameDefined.class.getName())
            );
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
            var thrown = catchThrowable(() -> deciderApplicationService.criteriaFor(new ChangeName("John Doe"), unrecognizingDecider));

            // Then
            assertThat(thrown).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    @DisplayName("an application service that wraps another one")
    class WrappedApplicationService {

        @Test
        void throws_UnsupportedOperationException_naming_the_wrapper_when_it_does_not_forward_getCloudEventType_and_the_boundary_names_event_classes() {
            // Given
            var wrapper = new DelegatingApplicationService(applicationService);

            // When
            var thrown = catchThrowable(() -> new DcbDeciderApplicationService<>(wrapper).execute(new DefineName("Jane Doe"), classBasedNameDcbDecider()));

            // Then
            assertAll(
                    () -> assertThat(thrown).isInstanceOf(UnsupportedOperationException.class),
                    () -> assertThat(thrown).hasMessageContaining(DelegatingApplicationService.class.getName()),
                    () -> assertThat(thrown).hasMessageContaining("forward getCloudEventType(Class)"),
                    () -> assertThat(eventStore.all()).isEmpty()
            );
        }

        @Test
        void executes_a_raw_boundary_without_forwarding_getCloudEventType() {
            // Given
            var wrapper = new DelegatingApplicationService(applicationService);

            // When
            Optional<DcbAppendResult> result = new DcbDeciderApplicationService<>(wrapper).execute(new DefineName("Jane Doe"), nameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(result).isPresent(),
                    () -> assertThat(readNameEvents("name")).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe"))
            );
        }

        @Test
        void executes_a_boundary_that_names_event_classes_when_it_forwards_getCloudEventType() {
            // Given
            var wrapper = new ForwardingApplicationService(applicationService);

            // When
            Optional<DcbAppendResult> result = new DcbDeciderApplicationService<>(wrapper).execute(new DefineName("Jane Doe"), classBasedNameDcbDecider());

            // Then
            assertAll(
                    () -> assertThat(result).isPresent(),
                    () -> assertThat(readNameEvents("name")).containsExactly(new NameDefined("event-1", time, "name", "Jane Doe"))
            );
        }
    }

    private static EventSelector<DomainEvent> classBasedNameBoundary() {
        return DecisionBoundary.<DomainEvent>events(NameDefined.class, NameWasChanged.class).taggedWith(Tag.of("name", "name"));
    }

    private DcbDecider<NameCommand, String, DomainEvent> classBasedNameDcbDecider() {
        return DcbDecider.fromBoundary(nameDecider(), (NameCommand command) -> classBasedNameBoundary(), (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event)));
    }

    private static final String LEGACY_NAME_DEFINED_TYPE = "NameDefinedLegacy";

    // Encodes the current class name, and decodes the legacy type string to the current class as well
    private DcbApplicationService<DomainEvent> legacyTypeApplicationService() {
        CloudEventTypeMapper<DomainEvent> typeMapper = new CloudEventTypeMapper<>() {
            @Override
            public String getCloudEventType(Class<? extends DomainEvent> type) {
                return type.getName();
            }

            @Override
            @SuppressWarnings("unchecked")
            public <E extends DomainEvent> Class<E> getDomainEventType(String cloudEventType) {
                try {
                    return LEGACY_NAME_DEFINED_TYPE.equals(cloudEventType) ? (Class<E>) NameDefined.class : (Class<E>) Class.forName(cloudEventType);
                } catch (ClassNotFoundException e) {
                    throw new IllegalArgumentException(e);
                }
            }
        };
        CloudEventConverter<DomainEvent> legacyConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test"))
                .idMapper(DomainEvent::eventId)
                .typeMapper(typeMapper)
                .build();
        return new GenericDcbApplicationService<>(eventStore, legacyConverter, (DomainEvent event) -> Set.of(tagFor(event)), GenericDcbApplicationService.defaultRetryStrategy());
    }

    private void appendUnderType(String type, DomainEvent event) {
        CloudEvent retyped = CloudEventBuilder.v1(cloudEventConverter.toCloudEvent(event)).withType(type).build();
        eventStore.append(List.of(DcbCloudEvents.withTags(retyped, List.of(Tag.of("name", "name")))));
    }

    private DcbDecider<NameCommand, String, DomainEvent> boundaryNameDcbDecider(DecisionBoundary<DomainEvent> boundary) {
        return DcbDecider.fromBoundary(nameDecider(), (NameCommand command) -> boundary, (TagGenerator<DomainEvent>) event -> Set.of(tagFor(event)));
    }

    private static class DelegatingApplicationService implements DcbApplicationService<DomainEvent> {
        private final DcbApplicationService<DomainEvent> delegate;

        DelegatingApplicationService(DcbApplicationService<DomainEvent> delegate) {
            this.delegate = delegate;
        }

        @Override
        public Optional<DcbAppendResult> execute(DcbCriteria criteria, DcbExecuteOptions<DomainEvent> options, Function<List<DomainEvent>, List<DomainEvent>> functionThatCallsDomainModel) {
            return delegate.execute(criteria, options, functionThatCallsDomainModel);
        }

        @Override
        public boolean isAppendConfirmed(DcbAppendResult appendResult) {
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

    // executeAndReturnState cannot carry a null state, so this decider uses a non-null String, with an empty string
    // for "no name yet".
    private Decider<NameCommand, String, DomainEvent> nameDecider() {
        return Decider.create(
                "",
                (NameCommand command, String state) -> switch (command) {
                    case DefineName defineName -> state.isEmpty() ? List.of(new NameDefined("event-1", time, "name", defineName.name())) : List.of();
                    case ChangeName changeName -> List.of(new NameWasChanged("event-2", time, "name", changeName.name()));
                    case NoOp __ -> List.of();
                },
                (state, event) -> event.name()
        );
    }

    private DcbDecider<NameCommand, String, DomainEvent> nameDcbDecider() {
        return DcbDecider.from(nameDecider(), command -> nameQuery("name"), event -> Set.of(tagFor(event)));
    }

    private void append(DomainEvent... events) {
        List<Tag> tags = List.of(Tag.of("name", "name"));
        var cloudEvents = cloudEventConverter.toCloudEvents(List.of(events)).stream()
                .map(event -> DcbCloudEvents.withTags(event, tags))
                .toList();
        eventStore.append(cloudEvents);
    }

    private List<DomainEvent> readNameEvents(String nameId) {
        return cloudEventConverter.toDomainEvents(eventStore.read(nameQuery(nameId)).stream()).toList();
    }

    private static DcbCriteria nameQuery(String nameId) {
        return DcbCriteria.tags(Tag.of("name", nameId));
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

    private enum NoOp implements NameCommand {
        INSTANCE
    }
}
