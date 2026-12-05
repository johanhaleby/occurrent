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

package org.occurrent.dsl.dcb.blocking

import com.fasterxml.jackson.databind.ObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertAll
import org.occurrent.application.converter.CloudEventConverter
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper
import org.occurrent.application.service.blocking.dcb.DcbApplicationService
import org.occurrent.application.service.blocking.dcb.GenericDcbApplicationService
import org.occurrent.application.service.dcb.TagGenerator
import org.occurrent.domain.DomainEvent
import org.occurrent.domain.NameDefined
import org.occurrent.domain.NameWasChanged
import org.occurrent.dsl.dcb.DcbDecider
import org.occurrent.dsl.dcb.DecisionBoundary
import org.occurrent.dsl.dcb.dcbDecider
import org.occurrent.dsl.dcb.dcbDeciderWithBoundary
import org.occurrent.dsl.dcb.decisionBoundary
import org.occurrent.dsl.dcb.toDcb
import org.occurrent.dsl.dcb.toDcbWithBoundary
import org.occurrent.dsl.decider.Decider
import org.occurrent.dsl.decider.decider
import org.occurrent.eventstore.api.dcb.DcbCloudEvents
import org.occurrent.eventstore.api.dcb.DcbCriteria
import org.occurrent.eventstore.api.dcb.Tag
import org.occurrent.eventstore.inmemory.InMemoryEventStore
import java.net.URI
import java.time.LocalDateTime
import java.util.UUID

@DisplayNameGeneration(ReplaceUnderscores::class)
class DcbApplicationServiceDeciderExtensionsTest {

    private lateinit var eventStore: InMemoryEventStore
    private lateinit var cloudEventConverter: CloudEventConverter<DomainEvent>
    private lateinit var applicationService: DcbApplicationService<DomainEvent>
    private lateinit var time: LocalDateTime

    @BeforeEach
    fun createInstances() {
        eventStore = InMemoryEventStore()
        cloudEventConverter = JacksonCloudEventConverter.Builder<DomainEvent>(ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build()
        applicationService = GenericDcbApplicationService(
            eventStore,
            cloudEventConverter,
            { event: DomainEvent -> setOf(tagFor(event)) },
            GenericDcbApplicationService.defaultRetryStrategy()
        )
        time = LocalDateTime.now()
    }

    @Test
    fun command_execution_appends_decider_produced_events() {
        val result = applicationService.execute(DefineName("Jane Doe"), nameDcbDecider())

        assertThat(result).isNotNull()
        assertThat(result!!.eventCount()).isEqualTo(1)
        assertThat(readNameEvents("name")).containsExactly(NameDefined("event-1", time, "name", "Jane Doe"))
    }

    @Test
    fun no_op_decisions_return_null() {
        append(NameDefined("event-0", time, "name", "Jane Doe"))

        val result = applicationService.execute(DefineName("Jane Doe"), nameDcbDecider())

        assertThat(result).isNull()
        assertThat(readNameEvents("name")).containsExactly(NameDefined("event-0", time, "name", "Jane Doe"))
    }

    @Test
    fun executeAndReturnDecision_returns_folded_state_plus_new_events() {
        append(NameDefined("event-0", time, "name", "Jane Doe"))

        val decision = applicationService.executeAndReturnDecision(ChangeName("John Doe"), nameDcbDecider())

        assertThat(decision.state).isEqualTo("John Doe")
        assertThat(decision.events).containsExactly(NameWasChanged("event-2", time, "name", "John Doe"))
        assertThat(readNameEvents("name")).containsExactly(
            NameDefined("event-0", time, "name", "Jane Doe"),
            NameWasChanged("event-2", time, "name", "John Doe")
        )
    }

    @Test
    fun multiple_commands_are_handled_in_order() {
        val newEvents = applicationService.executeAndReturnEvents(
            listOf(DefineName("Jane Doe"), ChangeName("John Doe")),
            nameDcbDecider()
        )

        assertThat(newEvents).containsExactly(
            NameDefined("event-1", time, "name", "Jane Doe"),
            NameWasChanged("event-2", time, "name", "John Doe")
        )
        assertThat(applicationService.executeAndReturnState(NoOp, nameDcbDecider())).isEqualTo("John Doe")
        assertThat(readNameEvents("name")).containsExactlyElementsOf(newEvents)
    }

    @Test
    fun a_batch_whose_commands_resolve_to_different_criteria_is_rejected() {
        // A decider whose read boundary depends on the command, so two commands can resolve to different boundaries.
        // A single execute appends atomically under one condition, so a mixed-boundary batch must fail loudly.
        val perCommandDecider = nameDecider().toDcb(
            criteria = { command ->
                when (command) {
                    is DefineName -> nameQuery(command.name)
                    is ChangeName -> nameQuery(command.name)
                    NoOp -> nameQuery("name")
                }
            },
            tags = { event -> setOf(tagFor(event)) }
        )

        assertThatThrownBy {
            applicationService.execute(listOf(DefineName("Jane Doe"), ChangeName("John Doe")), perCommandDecider)
        }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun execute_throws_on_a_command_the_decider_does_not_recognize() {
        val unrecognizingDecider = DcbDecider.from(
            nameDecider(),
            { command -> if (command is DefineName) nameQuery("name") else null },
            TagGenerator { event -> setOf(tagFor(event)) }
        )

        assertThatThrownBy {
            applicationService.execute(ChangeName("John Doe"), unrecognizingDecider)
        }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun executeAndReturnDecision_throws_on_a_command_the_decider_does_not_recognize() {
        val unrecognizingDecider = DcbDecider.from(
            nameDecider(),
            { command -> if (command is DefineName) nameQuery("name") else null },
            TagGenerator { event -> setOf(tagFor(event)) }
        )

        assertThatThrownBy {
            applicationService.executeAndReturnDecision(ChangeName("John Doe"), unrecognizingDecider)
        }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun a_batch_mixing_a_recognized_and_an_unrecognized_command_reports_the_unrecognized_command_not_a_boundary_mismatch() {
        val unrecognizingDecider = DcbDecider.from(
            nameDecider(),
            { command -> if (command is DefineName) nameQuery("name") else null },
            TagGenerator { event -> setOf(tagFor(event)) }
        )

        assertThatThrownBy {
            applicationService.execute(listOf(DefineName("Jane Doe"), ChangeName("John Doe")), unrecognizingDecider)
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("does not recognize")
    }

    @Test
    fun decider_over_a_narrower_event_type_runs_without_an_explicit_adaptEvents() {
        // Given a decider whose event type (NameDefined) is a subtype of the service's event type (DomainEvent).
        // Its state is nullable (null means "no name yet"), which toDcb and execute now accept.
        val narrowDecider: Decider<DefineName, String?, NameDefined> = decider(
            initialState = null,
            decide = { command, _ -> listOf(NameDefined("event-1", time, "name", command.name)) },
            evolve = { _, event -> event.name() }
        )
        val narrowDcbDecider = narrowDecider.toDcb(
            criteria = { nameQuery("name") },
            tags = { event -> setOf(tagFor(event)) }
        )

        // When passed straight to execute, no narrowDecider.adaptEvents() needed
        val result = applicationService.execute(DefineName("Jane Doe"), narrowDcbDecider)

        // Then
        assertThat(result).isNotNull()
        assertThat(readNameEvents("name")).containsExactly(NameDefined("event-1", time, "name", "Jane Doe"))
    }

    @Test
    fun executeAndReturnState_with_a_single_command_refuses_a_null_state_before_anything_is_appended() {
        val thrown = catchThrowable { applicationService.executeAndReturnState(Vanish, nullFoldDcbDecider()) }

        assertAll(
            { assertThat(readNullFoldEvents()).`as`("nothing appended for a refused null state").isEmpty() },
            { assertThat(thrown).isInstanceOf(NullPointerException::class.java).hasMessageContaining("executeAndReturnState cannot return null") }
        )
    }

    @Test
    fun executeAndReturnState_with_a_command_list_refuses_a_null_state_before_anything_is_appended_even_when_an_earlier_command_folds_non_null() {
        val thrown = catchThrowable { applicationService.executeAndReturnState(listOf(Materialize, Vanish), nullFoldDcbDecider()) }

        assertAll(
            { assertThat(readNullFoldEvents()).`as`("nothing appended, not even Materialize's event").isEmpty() },
            { assertThat(thrown).isInstanceOf(NullPointerException::class.java).hasMessageContaining("executeAndReturnState cannot return null") }
        )
    }

    @Test
    fun executeAndReturnState_with_a_command_list_checks_only_the_state_after_the_last_command() {
        var state: String? = null

        val thrown = catchThrowable { state = applicationService.executeAndReturnState(listOf(Vanish, Materialize), nullFoldDcbDecider()) }

        assertAll(
            { assertThat(thrown).`as`("what the call threw").isNull() },
            { assertThat(state).isEqualTo("materialized") },
            { assertThat(readNullFoldEvents()).`as`("both events appended, including the one decided while the state was null").hasSize(2) }
        )
    }

    @Test
    fun dcbDecider_with_a_boundary_reads_the_events_of_the_named_classes_through_executeAndReturnDecision() {
        append(NameDefined("event-0", time, "name", "Jane Doe"))
        val dcbDecider = dcbDeciderWithBoundary(nameDecider(), boundary = { classBasedNameBoundary() }, tags = { event -> setOf(tagFor(event)) })

        val decision = applicationService.executeAndReturnDecision(ChangeName("John Doe"), dcbDecider)

        assertThat(decision.state).isEqualTo("John Doe")
        assertThat(readNameEvents("name")).containsExactly(
            NameDefined("event-0", time, "name", "Jane Doe"),
            NameWasChanged("event-2", time, "name", "John Doe")
        )
    }

    @Test
    fun dcbDecider_from_an_initial_state_with_a_boundary_runs_through_execute_and_executeAndReturnState() {
        val dcbDecider = dcbDeciderWithBoundary(
            initialState = "",
            decide = { command: NameCommand, state: String ->
                when (command) {
                    is DefineName -> if (state.isEmpty()) listOf(NameDefined("event-1", time, "name", command.name)) else emptyList()
                    is ChangeName -> listOf(NameWasChanged("event-2", time, "name", command.name))
                    NoOp -> emptyList()
                }
            },
            evolve = { _: String, event: DomainEvent -> event.name() },
            boundary = { _: NameCommand -> classBasedNameBoundary() },
            tags = { event: DomainEvent -> setOf(tagFor(event)) }
        )

        val result = applicationService.execute(listOf(DefineName("Jane Doe"), ChangeName("John Doe")), dcbDecider)
        val state = applicationService.executeAndReturnState(NoOp, dcbDecider)

        assertThat(result).isNotNull()
        assertThat(state).isEqualTo("John Doe")
        assertThat(readNameEvents("name")).containsExactly(
            NameDefined("event-1", time, "name", "Jane Doe"),
            NameWasChanged("event-2", time, "name", "John Doe")
        )
    }

    @Test
    fun toDcb_with_a_boundary_runs_through_executeAndReturnEvents() {
        append(NameDefined("event-0", time, "name", "Jane Doe"))
        val dcbDecider = nameDecider().toDcbWithBoundary(boundary = { classBasedNameBoundary() }, tags = { event -> setOf(tagFor(event)) })

        val events = applicationService.executeAndReturnEvents(ChangeName("John Doe"), dcbDecider)

        assertThat(events).containsExactly(NameWasChanged("event-2", time, "name", "John Doe"))
        assertThat(readNameEvents("name")).hasSize(2)
    }

    @Test
    fun decider_over_a_narrower_event_type_with_a_boundary_reads_the_events_of_the_named_classes() {
        append(NameDefined("event-0", time, "name", "Jane Doe"))
        val narrowDecider: Decider<DefineName, String?, NameDefined> = decider(
            initialState = null,
            decide = { command, _ -> listOf(NameDefined("event-1", time, "name", command.name)) },
            evolve = { _, event -> event.name() }
        )
        val narrowDcbDecider = narrowDecider.toDcbWithBoundary(
            boundary = { decisionBoundary<NameDefined> { events<NameDefined> { taggedWith(Tag.of("name", "name")) } } },
            tags = { event -> setOf(tagFor(event)) }
        )

        val decision = applicationService.executeAndReturnDecision(DefineName("John Doe"), narrowDcbDecider)

        assertThat(decision.state).isEqualTo("John Doe")
        assertThat(decision.events).containsExactly(NameDefined("event-1", time, "name", "John Doe"))
    }

    @Test
    fun a_positional_lambda_returning_a_criteria_picks_the_criteria_overload() {
        val criteria = nameQuery("name")
        val noTags: (DomainEvent) -> Set<Tag> = { emptySet() }

        val dcbDecider = dcbDecider(nameDecider(), { _: NameCommand -> criteria }, noTags)

        assertThat(dcbDecider.boundary().apply(DefineName("Jane Doe"))).isEqualTo(DecisionBoundary.of<DomainEvent>(criteria))
    }

    @Test
    fun a_positional_lambda_returning_a_boundary_is_passed_to_dcbDeciderWithBoundary() {
        val boundary = DecisionBoundary.events<DomainEvent>(NameDefined::class.java)
        val noTags: (DomainEvent) -> Set<Tag> = { emptySet() }

        val dcbDecider = dcbDeciderWithBoundary(nameDecider(), { _: NameCommand -> boundary }, noTags)

        assertThat(dcbDecider.boundary().apply(DefineName("Jane Doe"))).isSameAs(boundary)
    }

    @Test
    fun a_class_based_boundary_is_resolved_with_the_cloud_event_type_of_the_services_converter() {
        val prefixedConverter = JacksonCloudEventConverter.Builder<DomainEvent>(ObjectMapper(), URI.create("urn:test"))
            .idMapper(DomainEvent::eventId)
            .typeMapper(object : CloudEventTypeMapper<DomainEvent> {
                override fun getCloudEventType(type: Class<out DomainEvent>): String = "custom:" + type.name

                @Suppress("UNCHECKED_CAST")
                override fun <E : DomainEvent> getDomainEventType(cloudEventType: String): Class<E> =
                    Class.forName(cloudEventType.removePrefix("custom:")) as Class<E>
            })
            .build()
        val service = GenericDcbApplicationService(
            eventStore,
            prefixedConverter,
            { event: DomainEvent -> setOf(tagFor(event)) },
            GenericDcbApplicationService.defaultRetryStrategy()
        )
        val existing = NameDefined("event-0", time, "name", "Jane Doe")
        eventStore.append(prefixedConverter.toCloudEvents(listOf(existing)).map { DcbCloudEvents.withTags(it, setOf(Tag.of("name", "name"))) })
        val dcbDecider = dcbDeciderWithBoundary(nameDecider(), boundary = { classBasedNameBoundary() }, tags = { event -> setOf(tagFor(event)) })

        val result = service.execute(DefineName("Jane Doe"), dcbDecider)

        assertThat(result).isNull()
        assertThat(prefixedConverter.toDomainEvents(eventStore.read(nameQuery("name")).stream()).toList()).containsExactly(existing)
    }

    private fun classBasedNameBoundary(): DecisionBoundary<DomainEvent> =
        decisionBoundary { events<NameDefined, NameWasChanged> { taggedWith(Tag.of("name", "name")) } }

    // executeAndReturnState returns the state directly and cannot carry null, so this decider uses a non-null String, with an empty string for "no name yet".
    private fun nameDecider(): Decider<NameCommand, String, DomainEvent> =
        decider(
            initialState = "",
            decide = { command, state ->
                when (command) {
                    is DefineName -> if (state.isEmpty()) listOf(NameDefined("event-1", time, "name", command.name)) else emptyList()
                    is ChangeName -> listOf(NameWasChanged("event-2", time, "name", command.name))
                    NoOp -> emptyList()
                }
            },
            evolve = { _, event -> event.name() }
        )

    private fun nameDcbDecider() = nameDecider().toDcb(
        criteria = { nameQuery("name") },
        tags = { event -> setOf(tagFor(event)) }
    )

    // Folds to null although its state type is String, as a decider written in Java does. executeAndReturnState binds the
    // state to a non-null type, so the erased cast is how a Kotlin test gets a null into it.
    @Suppress("UNCHECKED_CAST")
    private fun nullFoldDcbDecider(): DcbDecider<NullFoldCommand, String, DomainEvent> {
        val nullFoldDecider: Decider<NullFoldCommand, String?, DomainEvent> = decider(
            initialState = null,
            decide = { command, _ ->
                val marker = if (command is Materialize) "materialized" else "vanished"
                listOf(NameWasChanged("event-${UUID.randomUUID()}", time, "nullfold", marker))
            },
            evolve = { _, event -> if (event is NameWasChanged && event.name() == "materialized") "materialized" else null }
        )
        return (nullFoldDecider as Decider<NullFoldCommand, String, DomainEvent>).toDcb(
            criteria = { nullFoldQuery() },
            tags = { setOf(Tag.of("nullfold", "nullfold")) }
        )
    }

    private fun readNullFoldEvents(): List<DomainEvent> =
        cloudEventConverter.toDomainEvents(eventStore.read(nullFoldQuery()).stream()).toList()

    private fun nullFoldQuery(): DcbCriteria = DcbCriteria.tags(Tag.of("nullfold", "nullfold"))

    private fun append(vararg events: DomainEvent) {
        val cloudEvents = cloudEventConverter.toCloudEvents(listOf(*events))
            .map { event -> DcbCloudEvents.withTags(event, setOf(Tag.of("name", "name"))) }
        eventStore.append(cloudEvents)
    }

    private fun readNameEvents(nameId: String): List<DomainEvent> =
        cloudEventConverter.toDomainEvents(eventStore.read(nameQuery(nameId)).stream()).toList()

    private fun nameQuery(nameId: String): DcbCriteria = DcbCriteria.tags(Tag.of("name", nameId))

    private fun tagFor(event: DomainEvent): Tag = Tag.of("name", event.userId())

    private sealed interface NameCommand
    private data class DefineName(val name: String) : NameCommand
    private data class ChangeName(val name: String) : NameCommand
    private data object NoOp : NameCommand

    private sealed interface NullFoldCommand
    private data object Materialize : NullFoldCommand
    private data object Vanish : NullFoldCommand
}
