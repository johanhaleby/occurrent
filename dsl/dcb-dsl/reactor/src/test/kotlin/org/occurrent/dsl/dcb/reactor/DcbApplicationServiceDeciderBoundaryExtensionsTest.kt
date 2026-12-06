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

package org.occurrent.dsl.dcb.reactor

import com.fasterxml.jackson.databind.ObjectMapper
import com.mongodb.ConnectionString
import com.mongodb.reactivestreams.client.MongoClients
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension
import org.occurrent.application.converter.CloudEventConverter
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper
import org.occurrent.application.service.reactor.dcb.DcbApplicationService
import org.occurrent.application.service.reactor.dcb.GenericDcbApplicationService
import org.occurrent.domain.DomainEvent
import org.occurrent.domain.NameDefined
import org.occurrent.domain.NameWasChanged
import org.occurrent.dsl.dcb.DcbDecider
import org.occurrent.dsl.dcb.DecisionBoundary
import org.occurrent.dsl.dcb.dcbDeciderWithBoundary
import org.occurrent.dsl.dcb.decisionBoundary
import org.occurrent.dsl.decider.Decider
import org.occurrent.dsl.decider.decider
import org.occurrent.eventstore.api.EventStoreCapability.DCB
import org.occurrent.eventstore.api.EventStoreCapability.STREAM
import org.occurrent.eventstore.api.dcb.DcbCloudEvents
import org.occurrent.eventstore.api.dcb.DcbCriteria
import org.occurrent.eventstore.api.dcb.Tag
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore
import org.occurrent.mongodb.timerepresentation.TimeRepresentation
import org.occurrent.testing.mongodb.OccurrentMongoFlush
import org.occurrent.testsupport.mongodb.MongoTestDatabase
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer
import org.springframework.data.mongodb.ReactiveMongoTransactionManager
import org.springframework.data.mongodb.core.ReactiveMongoTemplate
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.mongodb.MongoDBContainer
import reactor.test.StepVerifier
import java.net.URI
import java.time.LocalDateTime

@Testcontainers
@DisplayNameGeneration(ReplaceUnderscores::class)
class DcbApplicationServiceDeciderBoundaryExtensionsTest {

    private lateinit var eventStore: ReactorMongoEventStore
    private lateinit var converter: CloudEventConverter<DomainEvent>
    private lateinit var applicationService: DcbApplicationService<DomainEvent>
    private lateinit var time: LocalDateTime

    @BeforeEach
    fun create_instances() {
        val connectionString = ConnectionString(mongoDBContainer.replicaSetUrl + ".dcbdeciderboundaryext")
        val mongoClient = MongoClients.create(connectionString)
        val mongoTemplate = ReactiveMongoTemplate(mongoClient, connectionString.database!!)
        val transactionManager = ReactiveMongoTransactionManager(SimpleReactiveMongoDatabaseFactory(mongoClient, connectionString.database!!))
        val config = EventStoreConfig.Builder()
            .eventStoreCollectionName("events")
            .transactionConfig(transactionManager)
            .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
            .eventStoreCapabilities(STREAM, DCB)
            .build()
        eventStore = ReactorMongoEventStore(mongoTemplate, config)
        converter = JacksonCloudEventConverter.Builder<DomainEvent>(ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build()
        applicationService = GenericDcbApplicationService(eventStore, converter, { event: DomainEvent -> setOf(tagFor(event)) }, GenericDcbApplicationService.defaultRetry())
        time = LocalDateTime.now()
    }

    @Test
    fun execute_with_a_class_based_boundary_appends_the_decided_events() {
        val result = applicationService.execute(DefineName("Jane Doe"), classBasedNameDcbDecider()).block()

        assertThat(result).isNotNull
        assertThat(result!!.eventCount()).isEqualTo(1)
        assertThat(readNameEvents(converter)).containsExactly(NameDefined("event-1", time, "name", "Jane Doe"))
    }

    @Test
    fun execute_with_a_class_based_boundary_reads_the_stored_events_so_a_no_op_decision_completes_empty() {
        append(converter, NameDefined("event-0", time, "name", "Jane Doe"))

        val result = applicationService.execute(DefineName("Jane Doe"), classBasedNameDcbDecider()).block()

        assertThat(result).isNull()
        assertThat(readNameEvents(converter)).containsExactly(NameDefined("event-0", time, "name", "Jane Doe"))
    }

    @Test
    fun execute_with_a_list_of_commands_and_a_class_based_boundary_appends_them_as_one_unit() {
        val result = applicationService.execute(listOf(DefineName("Jane Doe"), ChangeName("John Doe")), classBasedNameDcbDecider()).block()

        assertThat(result!!.eventCount()).isEqualTo(2)
        assertThat(readNameEvents(converter)).containsExactly(
            NameDefined("event-1", time, "name", "Jane Doe"),
            NameWasChanged("event-2", time, "name", "John Doe")
        )
    }

    @Test
    fun executeAndReturnDecision_with_a_class_based_boundary_reads_the_events_of_the_named_classes() {
        append(converter, NameDefined("event-0", time, "name", "Jane Doe"))

        val decision = applicationService.executeAndReturnDecision(ChangeName("John Doe"), classBasedNameDcbDecider()).block()

        assertThat(decision!!.state).isEqualTo("John Doe")
        assertThat(decision.events).containsExactly(NameWasChanged("event-2", time, "name", "John Doe"))
        assertThat(readNameEvents(converter)).hasSize(2)
    }

    @Test
    fun executeAndReturnState_with_a_class_based_boundary_folds_the_stored_events_and_the_new_ones() {
        append(converter, NameDefined("event-0", time, "name", "Jane Doe"))

        val state = applicationService.executeAndReturnState(listOf(ChangeName("John Doe")), classBasedNameDcbDecider()).block()

        assertThat(state).isEqualTo("John Doe")
    }

    @Test
    fun executeAndReturnEvents_with_a_class_based_boundary_returns_the_new_events_in_order() {
        val events = applicationService.executeAndReturnEvents(listOf(DefineName("Jane Doe"), ChangeName("John Doe")), classBasedNameDcbDecider()).block()

        assertThat(events).containsExactly(
            NameDefined("event-1", time, "name", "Jane Doe"),
            NameWasChanged("event-2", time, "name", "John Doe")
        )
    }

    @Test
    fun execute_with_a_class_based_boundary_uses_the_cloud_event_type_of_the_services_converter() {
        val prefixedConverter = JacksonCloudEventConverter.Builder<DomainEvent>(ObjectMapper(), URI.create("urn:test"))
            .idMapper(DomainEvent::eventId)
            .typeMapper(object : CloudEventTypeMapper<DomainEvent> {
                override fun getCloudEventType(type: Class<out DomainEvent>): String = "custom:" + type.name

                @Suppress("UNCHECKED_CAST")
                override fun <E : DomainEvent> getDomainEventType(cloudEventType: String): Class<E> =
                    Class.forName(cloudEventType.removePrefix("custom:")) as Class<E>
            })
            .build()
        val service = GenericDcbApplicationService(eventStore, prefixedConverter, { event: DomainEvent -> setOf(tagFor(event)) }, GenericDcbApplicationService.defaultRetry())
        val existing = NameDefined("event-0", time, "name", "Jane Doe")
        append(prefixedConverter, existing)

        val result = service.execute(DefineName("Jane Doe"), classBasedNameDcbDecider()).block()

        assertThat(result).isNull()
        assertThat(readNameEvents(prefixedConverter)).containsExactly(existing)
    }

    @Test
    fun execute_with_a_class_based_boundary_over_a_service_that_does_not_forward_getCloudEventType_fails_inside_the_Mono() {
        val wrapper = NonForwardingService(applicationService)

        val result = wrapper.execute(DefineName("Jane Doe"), classBasedNameDcbDecider())

        StepVerifier.create(result).expectError(UnsupportedOperationException::class.java).verify()
        assertThat(readNameEvents(converter)).isEmpty()
    }

    @Test
    fun execute_with_a_raw_boundary_works_over_a_service_that_does_not_forward_getCloudEventType() {
        val wrapper = NonForwardingService(applicationService)
        val rawDecider = dcbDeciderWithBoundary(nameDecider(), boundary = { _: NameCommand -> DecisionBoundary.of<DomainEvent>(nameQuery()) }, tags = { event -> setOf(tagFor(event)) })

        val result = wrapper.execute(DefineName("Jane Doe"), rawDecider).block()

        assertThat(result).isNotNull
        assertThat(readNameEvents(converter)).containsExactly(NameDefined("event-1", time, "name", "Jane Doe"))
    }

    @Test
    fun a_decider_over_a_narrower_event_type_with_a_class_based_boundary_reads_the_events_of_the_named_class() {
        append(converter, NameDefined("event-0", time, "name", "Jane Doe"))
        val narrowDecider: Decider<DefineName, String?, NameDefined> = decider(
            initialState = null,
            decide = { command, _ -> listOf(NameDefined("event-1", time, "name", command.name)) },
            evolve = { _, event -> event.name() }
        )
        val narrowDcbDecider = dcbDeciderWithBoundary(
            narrowDecider,
            boundary = { _: DefineName -> decisionBoundary<NameDefined> { events<NameDefined> { taggedWith(Tag.of("name", "name")) } } },
            tags = { event: NameDefined -> setOf(tagFor(event)) }
        )

        val decision = applicationService.executeAndReturnDecision(DefineName("John Doe"), narrowDcbDecider).block()

        assertThat(decision!!.state).isEqualTo("John Doe")
        assertThat(decision.events).containsExactly(NameDefined("event-1", time, "name", "John Doe"))
    }

    private fun classBasedNameDcbDecider(): DcbDecider<NameCommand, String, DomainEvent> =
        dcbDeciderWithBoundary(nameDecider(), boundary = { _: NameCommand -> classBasedNameBoundary() }, tags = { event: DomainEvent -> setOf(tagFor(event)) })

    private fun classBasedNameBoundary(): DecisionBoundary<DomainEvent> =
        decisionBoundary { events<NameDefined, NameWasChanged> { taggedWith(Tag.of("name", "name")) } }

    private fun nameDecider(): Decider<NameCommand, String, DomainEvent> = decider(
        initialState = "",
        decide = { command: NameCommand, state: String ->
            when (command) {
                is DefineName -> if (state.isEmpty()) listOf(NameDefined("event-1", time, "name", command.name)) else emptyList()
                is ChangeName -> listOf(NameWasChanged("event-2", time, "name", command.name))
            }
        },
        evolve = { _: String, event: DomainEvent -> event.name() }
    )

    private fun append(eventConverter: CloudEventConverter<DomainEvent>, vararg events: DomainEvent) {
        val cloudEvents = eventConverter.toCloudEvents(events.toList()).map { DcbCloudEvents.withTags(it, listOf(Tag.of("name", "name"))) }
        eventStore.append(cloudEvents).block()
    }

    private fun readNameEvents(eventConverter: CloudEventConverter<DomainEvent>): List<DomainEvent> =
        eventConverter.toDomainEvents(eventStore.read(nameQuery()).block()!!.events().stream()).toList()

    private fun nameQuery(): DcbCriteria = DcbCriteria.tags(Tag.of("name", "name"))

    private fun tagFor(event: DomainEvent): Tag = Tag.of("name", event.userId())

    private sealed interface NameCommand

    private data class DefineName(val name: String) : NameCommand

    private data class ChangeName(val name: String) : NameCommand

    // Wraps another service and, like a decorator that forgot to, does not forward getCloudEventType
    private class NonForwardingService(private val delegate: DcbApplicationService<DomainEvent>) : DcbApplicationService<DomainEvent> {
        override fun execute(
            criteria: DcbCriteria,
            options: org.occurrent.application.service.reactor.dcb.DcbExecuteOptions<DomainEvent>,
            functionThatCallsDomainModel: java.util.function.Function<List<DomainEvent>, List<DomainEvent>>
        ): reactor.core.publisher.Mono<org.occurrent.eventstore.api.dcb.DcbAppendResult> = delegate.execute(criteria, options, functionThatCallsDomainModel)
    }

    companion object {
        @Container
        @JvmStatic
        private val mongoDBContainer: MongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().apply {
            withReuse(true)
        }
    }

    @RegisterExtension
    val flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer))
}
