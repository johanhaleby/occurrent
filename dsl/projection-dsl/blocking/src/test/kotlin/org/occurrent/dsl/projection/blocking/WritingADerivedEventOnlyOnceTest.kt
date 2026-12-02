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

package org.occurrent.dsl.projection.blocking

import com.fasterxml.jackson.databind.ObjectMapper
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores
import org.junit.jupiter.api.Test
import org.occurrent.application.converter.jackson.jacksonCloudEventConverter
import org.occurrent.application.service.blocking.generic.GenericApplicationService
import org.occurrent.domain.DomainEvent
import org.occurrent.domain.NameDefined
import org.occurrent.eventstore.inmemory.InMemoryEventStore
import java.net.URI
import java.util.*

/**
 * The Kotlin shape of the documentation's "Writing a refused event to the event store" snippet for an application
 * service: the decision derives the event only when its stream is empty, so executing it again stores nothing.
 */
@DisplayNameGeneration(ReplaceUnderscores::class)
class WritingADerivedEventOnlyOnceTest {

    @Test
    fun executing_a_decision_that_derives_an_event_only_when_the_stream_is_empty_twice_stores_one_event() {
        val converter = jacksonCloudEventConverter(ObjectMapper(), URI.create("urn:occurrent:projection"), DomainEvent::eventId)
        val eventStore = InMemoryEventStore()
        val applicationService = GenericApplicationService.builder(eventStore, converter).build()
        val derived = NameDefined(UUID.randomUUID().toString(), Date(), "johan", "Johan Haleby")
        val streamId = "derived-from-1"

        applicationService.execute(streamId) { events -> if (events.isEmpty()) listOf(derived) else emptyList() }
        applicationService.execute(streamId) { events -> if (events.isEmpty()) listOf(derived) else emptyList() }

        assertThat(eventStore.read(streamId).events().map { it.id }.toList()).containsExactly(derived.eventId())
    }
}
