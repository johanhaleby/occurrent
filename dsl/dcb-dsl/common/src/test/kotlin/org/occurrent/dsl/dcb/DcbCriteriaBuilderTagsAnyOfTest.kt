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

package org.occurrent.dsl.dcb

import io.cloudevents.CloudEvent
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores
import org.junit.jupiter.api.Test
import org.occurrent.application.converter.CloudEventConverter
import org.occurrent.eventstore.api.dcb.DcbCriteria
import org.occurrent.eventstore.api.dcb.DcbCriterion
import org.occurrent.eventstore.api.dcb.Tag

sealed interface TagsAnyOfEvent

data class EnrolledStudent(val studentId: String) : TagsAnyOfEvent

data class ClosedCourse(val courseId: String) : TagsAnyOfEvent

@DisplayName("DcbCriteriaBuilder tagsAnyOf")
@DisplayNameGeneration(ReplaceUnderscores::class)
class DcbCriteriaBuilderTagsAnyOfTest {

    private val tenant = Tag.of("tenant", "t1")
    private val course = Tag.of("course", "c1")
    private val student = Tag.of("student", "s1")

    @Test
    fun a_seeded_builder_returns_the_boundary_tagsAnyOf() {
        val boundary = DcbCriteria.type("EnrolledStudent").tags(tenant).excludingTypes("X")
        val builder = DcbCriteriaBuilder(enrollmentConverter(), boundary)

        val criteria = builder.tagsAnyOf(course, student)

        assertThat(criteria).isEqualTo(boundary.tagsAnyOf(course, student))
        assertThat(criteria).isEqualTo(
            DcbCriteria.anyOf(
                DcbCriterion(setOf("EnrolledStudent"), setOf(tenant, course), setOf("X")),
                DcbCriterion(setOf("EnrolledStudent"), setOf(tenant, student), setOf("X")),
            )
        )
    }

    @Test
    fun types_on_a_seeded_builder_then_tagsAnyOf_keeps_the_boundary_tags() {
        val builder = DcbCriteriaBuilder(enrollmentConverter(), DcbCriteria.tags(tenant))

        val criteria = builder.types(EnrolledStudent::class.java, ClosedCourse::class.java).tagsAnyOf(course, student)

        assertThat(criteria).isEqualTo(
            DcbCriteria.anyOf(
                DcbCriteria.types("EnrolledStudent", "ClosedCourse").tags(tenant, course),
                DcbCriteria.types("EnrolledStudent", "ClosedCourse").tags(tenant, student),
            )
        )
    }

    @Test
    fun an_unseeded_builder_still_returns_the_plain_tagsAnyOf() {
        val builder = DcbCriteriaBuilder(enrollmentConverter())

        assertThat(builder.tagsAnyOf(course, student)).isEqualTo(DcbCriteria.tagsAnyOf(course, student))
    }

    @Test
    fun a_seeded_builder_still_refuses_all_and_anyOf() {
        val builder = DcbCriteriaBuilder(enrollmentConverter(), DcbCriteria.tags(tenant))

        assertThatThrownBy { builder.all() }.isInstanceOf(IllegalStateException::class.java)
        assertThatThrownBy { builder.anyOf(DcbCriteria.tags(course)) }.isInstanceOf(IllegalStateException::class.java)
    }
}

private fun enrollmentConverter(): CloudEventConverter<TagsAnyOfEvent> = object : CloudEventConverter<TagsAnyOfEvent> {
    override fun toCloudEvent(domainEvent: TagsAnyOfEvent): CloudEvent = throw UnsupportedOperationException("not needed for these tests")
    override fun toDomainEvent(cloudEvent: CloudEvent): TagsAnyOfEvent = throw UnsupportedOperationException("not needed for these tests")
    override fun getCloudEventType(type: Class<out TagsAnyOfEvent>): String = type.simpleName
}
