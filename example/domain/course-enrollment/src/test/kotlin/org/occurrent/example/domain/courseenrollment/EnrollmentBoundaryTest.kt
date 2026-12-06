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

package org.occurrent.example.domain.courseenrollment

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator
import org.junit.jupiter.api.Test
import org.occurrent.application.converter.CloudEventConverter
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter
import org.occurrent.eventstore.api.dcb.DcbCloudEvents
import org.occurrent.eventstore.api.dcb.DcbCriteria
import org.occurrent.eventstore.inmemory.InMemoryEventStore
import org.occurrent.example.domain.courseenrollment.common.CourseId
import org.occurrent.example.domain.courseenrollment.common.DomainEvent
import org.occurrent.example.domain.courseenrollment.common.StudentId
import org.occurrent.example.domain.courseenrollment.features.coursemanagement.model.CourseCancelled
import org.occurrent.example.domain.courseenrollment.features.coursemanagement.model.CourseDefined
import org.occurrent.example.domain.courseenrollment.features.coursemanagement.model.CourseTags
import org.occurrent.example.domain.courseenrollment.features.coursemanagement.model.courseDcbDecider
import org.occurrent.example.domain.courseenrollment.features.enrollment.model.EnrollmentCommand
import org.occurrent.example.domain.courseenrollment.features.enrollment.model.StudentEnrolledInCourse
import org.occurrent.example.domain.courseenrollment.features.enrollment.model.StudentUnenrolledFromCourse
import org.occurrent.example.domain.courseenrollment.features.enrollment.model.enrollmentDcbDecider
import org.occurrent.example.domain.courseenrollment.features.studentmanagement.model.StudentDeregistered
import org.occurrent.example.domain.courseenrollment.features.studentmanagement.model.StudentRegistered
import org.occurrent.example.domain.courseenrollment.features.studentmanagement.model.StudentTags
import org.occurrent.example.domain.courseenrollment.features.studentmanagement.model.studentDcbDecider
import tools.jackson.databind.json.JsonMapper
import java.net.URI
import java.time.Instant
import java.util.*

/**
 * The enrollment boundary names the six event classes the example defines. This test checks that it reads exactly the
 * events the tags-only read of the course and the student reads, so a class dropped from the boundary changes what the
 * decision sees. It runs against the in-memory event store and the converter built from the example's own type mapper,
 * the same way the Spring starter builds it.
 */
@DisplayNameGeneration(DisplayNameGenerator.Simple::class)
class EnrollmentBoundaryTest {

    private val converter: CloudEventConverter<DomainEvent> =
        JacksonCloudEventConverter.Builder<DomainEvent>(JsonMapper.builder().findAndAddModules().build(), URI.create("urn:occurrent:example:course-enrollment"))
            .typeMapper(Bootstrap().courseEnrollmentCloudEventTypeMapper())
            .build()
    private val eventStore = InMemoryEventStore()

    private val at = Instant.parse("2026-01-01T00:00:00Z")
    private val course1: CourseId = UUID.randomUUID()
    private val course2: CourseId = UUID.randomUUID()
    private val student1: StudentId = UUID.randomUUID()
    private val student2: StudentId = UUID.randomUUID()

    private val course1Defined = CourseDefined(UUID.randomUUID(), at, course1, "Course 1", 10)
    private val course1Cancelled = CourseCancelled(UUID.randomUUID(), at, course1)
    private val course2Defined = CourseDefined(UUID.randomUUID(), at, course2, "Course 2", 10)
    private val course2Cancelled = CourseCancelled(UUID.randomUUID(), at, course2)
    private val student1Registered = StudentRegistered(UUID.randomUUID(), at, student1, "Student 1")
    private val student1Deregistered = StudentDeregistered(UUID.randomUUID(), at, student1)
    private val student2Registered = StudentRegistered(UUID.randomUUID(), at, student2, "Student 2")
    private val student2Deregistered = StudentDeregistered(UUID.randomUUID(), at, student2)
    private val course1Student1Enrolled = StudentEnrolledInCourse(UUID.randomUUID(), at, course1, student1)
    private val course1Student1Unenrolled = StudentUnenrolledFromCourse(UUID.randomUUID(), at, course1, student1)
    private val course2Student1Enrolled = StudentEnrolledInCourse(UUID.randomUUID(), at, course2, student1)
    private val course1Student2Enrolled = StudentEnrolledInCourse(UUID.randomUUID(), at, course1, student2)
    private val course2Student2Enrolled = StudentEnrolledInCourse(UUID.randomUUID(), at, course2, student2)
    private val course2Student2Unenrolled = StudentUnenrolledFromCourse(UUID.randomUUID(), at, course2, student2)

    /** The cloud event id each stored domain event was written with. */
    private val storedIds: Map<DomainEvent, String> = listOf(
        course1Defined, course1Cancelled, course2Defined, course2Cancelled,
        student1Registered, student1Deregistered, student2Registered, student2Deregistered,
        course1Student1Enrolled, course1Student1Unenrolled, course2Student1Enrolled,
        course1Student2Enrolled, course2Student2Enrolled, course2Student2Unenrolled
    ).associateWith { append(it) }

    @Test
    fun `an EnrollStudent command reads the same events as a read of the course and student tags`() {
        val command = EnrollmentCommand.EnrollStudent(UUID.randomUUID(), at, course1, student1)

        assertBoundaryReadsSameEventsAsTagsOfCourseAndStudent(command)
    }

    @Test
    fun `an UnenrollStudent command reads the same events as a read of the course and student tags`() {
        val command = EnrollmentCommand.UnenrollStudent(UUID.randomUUID(), at, course1, student1)

        assertBoundaryReadsSameEventsAsTagsOfCourseAndStudent(command)
    }

    private fun assertBoundaryReadsSameEventsAsTagsOfCourseAndStudent(command: EnrollmentCommand) {
        // Given the events of the course and the student, which span all six event classes, plus events of another course and student
        val expected = idsOf(
            course1Defined, course1Cancelled, student1Registered, student1Deregistered,
            course1Student1Enrolled, course1Student1Unenrolled, course2Student1Enrolled, course1Student2Enrolled
        )

        // When the tags-only criteria and the resolved boundary are read
        val readByTags = readIds(DcbCriteria.tagsAnyOf(CourseTags.course(command.courseId), StudentTags.student(command.studentId)))
        val readByBoundary = readIds(enrollmentDcbDecider.criteriaFor(command, CloudEventTypeGetter<DomainEvent> { converter.getCloudEventType(it) }))

        // Then both read the events of the course and the student, of every event class, and none of the other course's or student's own
        assertThat(readByTags).isEqualTo(expected)
        assertThat(readByBoundary).isEqualTo(expected)
    }

    private fun idsOf(vararg events: DomainEvent): Set<String> = events.map { storedIds.getValue(it) }.toSet()

    private fun readIds(criteria: DcbCriteria): Set<String> = eventStore.read(criteria).events().map { it.id }.toSet()

    private fun append(event: DomainEvent): String {
        val tags = when (event) {
            is CourseDefined, is CourseCancelled -> courseDcbDecider.tags().tags(event)
            is StudentRegistered, is StudentDeregistered -> studentDcbDecider.tags().tags(event)
            else -> enrollmentDcbDecider.tags().tags(event)
        }
        val cloudEvent = DcbCloudEvents.withTags(converter.toCloudEvent(event), tags)
        eventStore.append(listOf(cloudEvent))
        return cloudEvent.id
    }
}
