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

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores
import org.junit.jupiter.api.Test
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter
import org.occurrent.application.service.dcb.TagGenerator
import org.occurrent.dsl.decider.decider
import org.occurrent.eventstore.api.dcb.DcbCriteria
import org.occurrent.eventstore.api.dcb.Tag
import java.util.function.Function

@DisplayNameGeneration(ReplaceUnderscores::class)
class DcbDeciderTest {

    // ---- criteria/tags from a single DcbDecider ----

    @Test
    fun criteria_is_derived_from_the_command() {
        val dcbDecider = courseDecider().toDcb(
            criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
            tags = { event -> setOf(Tag.of("course", event.courseId)) }
        )

        val criteria = dcbDecider.criteria().apply(RegisterCourse("course-1"))

        assertThat(criteria).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
    }

    @Test
    fun tags_are_applied_to_emitted_events() {
        val dcbDecider = courseDecider().toDcb(
            criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
            tags = { event -> setOf(Tag.of("course", event.courseId)) }
        )

        val events = dcbDecider.decider().decide(RegisterCourse("course-1"), false)

        assertThat(events).containsExactly(CourseRegistered("course-1"))
        assertThat(dcbDecider.tags().tags(events.single())).containsExactly(Tag.of("course", "course-1"))
    }

    // ---- build-from-parts factories ----

    @Test
    fun kotlin_dcbDecider_factory_builds_from_parts_without_naming_a_plain_decider() {
        val dcbDecider = dcbDecider(
            initialState = false,
            decide = { command: RegisterCourse, _: Boolean -> listOf(CourseRegistered(command.courseId)) },
            evolve = { _: Boolean, _: CourseRegistered -> true },
            criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
            tags = { event -> setOf(Tag.of("course", event.courseId)) }
        )

        val criteria = dcbDecider.criteria().apply(RegisterCourse("course-1"))
        val events = dcbDecider.decider().decide(RegisterCourse("course-1"), false)

        assertThat(criteria).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
        assertThat(events).containsExactly(CourseRegistered("course-1"))
        assertThat(dcbDecider.tags().tags(events.single())).containsExactly(Tag.of("course", "course-1"))
        assertThat(dcbDecider.decider().evolve(false, events.single())).isTrue()
    }

    @Test
    fun java_DcbDecider_create_factory_builds_from_parts_without_naming_a_plain_decider() {
        val dcbDecider = DcbDecider.create(
            false,
            { command: RegisterCourse, _: Boolean -> listOf(CourseRegistered(command.courseId)) },
            { _: Boolean, _: CourseRegistered -> true },
            { command: RegisterCourse -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
            TagGenerator<CourseRegistered> { event -> setOf(Tag.of("course", event.courseId)) }
        )

        val criteria = dcbDecider.criteria().apply(RegisterCourse("course-1"))
        val events = dcbDecider.decider().decide(RegisterCourse("course-1"), false)

        assertThat(criteria).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
        assertThat(events).containsExactly(CourseRegistered("course-1"))
        assertThat(dcbDecider.tags().tags(events.single())).containsExactly(Tag.of("course", "course-1"))
        assertThat(dcbDecider.decider().evolve(false, events.single())).isTrue()
    }

    @Test
    fun java_DcbDecider_create_factory_with_isTerminal_stops_folding_once_terminal() {
        val dcbDecider = DcbDecider.create(
            false,
            { command: RegisterCourse, _: Boolean -> listOf(CourseRegistered(command.courseId)) },
            { _: Boolean, _: CourseRegistered -> true },
            { command: RegisterCourse -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
            TagGenerator<CourseRegistered> { event -> setOf(Tag.of("course", event.courseId)) },
            { state: Boolean -> state }
        )

        assertThat(dcbDecider.decider().isTerminal(true)).isTrue()
        assertThat(dcbDecider.decider().isTerminal(false)).isFalse()
    }

    @Test
    fun java_DcbDecider_createWithBoundary_factory_with_isTerminal_stops_folding_once_terminal() {
        val dcbDecider = DcbDecider.createWithBoundary(
            false,
            { command: RegisterCourse, _: Boolean -> listOf(CourseRegistered(command.courseId)) },
            { _: Boolean, _: CourseRegistered -> true },
            Function<RegisterCourse, DecisionBoundary<CourseRegistered>?> { DecisionBoundary.all() },
            TagGenerator<CourseRegistered> { event -> setOf(Tag.of("course", event.courseId)) },
            { state: Boolean -> state }
        )

        assertThat(dcbDecider.decider().isTerminal(true)).isTrue()
        assertThat(dcbDecider.decider().isTerminal(false)).isFalse()
    }

    @Test
    fun dcbDeciderWithBoundary_from_parts_with_isTerminal_stops_folding_once_terminal() {
        val dcbDecider = dcbDeciderWithBoundary(
            false,
            { command: RegisterCourse, _: Boolean -> listOf(CourseRegistered(command.courseId)) },
            { _: Boolean, _: CourseRegistered -> true },
            { _: RegisterCourse -> DecisionBoundary.all<CourseRegistered>() },
            { event: CourseRegistered -> setOf(Tag.of("course", event.courseId)) },
            { state -> state }
        )

        assertThat(dcbDecider.decider().isTerminal(true)).isTrue()
        assertThat(dcbDecider.decider().isTerminal(false)).isFalse()
    }

    // ---- adapt ----

    @Test
    fun adapt_returns_null_criteria_and_empty_tags_for_a_foreign_command_or_event() {
        val courseDcbDecider = courseDecider().toDcb(
            criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
            tags = { event -> setOf(Tag.of("course", event.courseId)) }
        )
        val widened: DcbDecider<SchoolCommand, Boolean, SchoolEvent> =
            DcbDecider.adapt(courseDcbDecider, RegisterCourse::class.java, CourseRegistered::class.java)

        assertThat(widened.criteria().apply(EnrollStudent("student-1"))).isNull()
        assertThat(widened.tags().tags(StudentEnrolled("student-1"))).isEmpty()

        // And it still recognizes its own command/event once widened.
        assertThat(widened.criteria().apply(RegisterCourse("course-1"))).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
        assertThat(widened.tags().tags(CourseRegistered("course-1"))).containsExactly(Tag.of("course", "course-1"))
    }

    // ---- compose ----

    @Test
    fun compose_of_two_independent_deciders_routes_criteria_and_tags_to_the_recognizing_child_and_exposes_both_slices() {
        val courseDcbDecider: DcbDecider<SchoolCommand, Boolean, SchoolEvent> = DcbDecider.adapt(
            courseDecider().toDcb(
                criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
                tags = { event -> setOf(Tag.of("course", event.courseId)) }
            ),
            RegisterCourse::class.java,
            CourseRegistered::class.java
        )
        val studentDcbDecider: DcbDecider<SchoolCommand, Boolean, SchoolEvent> = DcbDecider.adapt(
            studentDecider().toDcb(
                criteria = { command -> DcbCriteria.tags(Tag.of("student", command.studentId)) },
                tags = { event -> setOf(Tag.of("student", event.studentId)) }
            ),
            EnrollStudent::class.java,
            StudentEnrolled::class.java
        )

        val composed = DcbDecider.compose(listOf(courseDcbDecider, studentDcbDecider))

        // Criteria for a command recognized only by the course decider is that decider's own boundary.
        assertThat(composed.criteria().apply(RegisterCourse("course-1")))
            .isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
        // Criteria for a command recognized only by the student decider is that decider's own boundary.
        assertThat(composed.criteria().apply(EnrollStudent("student-1")))
            .isEqualTo(DcbCriteria.tags(Tag.of("student", "student-1")))

        // Tags union: an event recognized by only one child is tagged by that child alone.
        assertThat(composed.tags().tags(CourseRegistered("course-1"))).containsExactly(Tag.of("course", "course-1"))
        assertThat(composed.tags().tags(StudentEnrolled("student-1"))).containsExactly(Tag.of("student", "student-1"))

        // The composed state keeps both children's slices side by side, each evolved only by its own events.
        val afterCourse = composed.decider().decideOnEvents(emptyList(), RegisterCourse("course-1")).state
        assertThat(afterCourse.slice<Boolean>(0)).isTrue()
        assertThat(afterCourse.slice<Boolean>(1)).isFalse()

        val afterStudent = composed.decider().decideOnEvents(emptyList(), EnrollStudent("student-1")).state
        assertThat(afterStudent.slice<Boolean>(0)).isFalse()
        assertThat(afterStudent.slice<Boolean>(1)).isTrue()
    }

    @Test
    fun compose_unions_criteria_and_tags_when_more_than_one_child_recognizes_the_command() {
        // Two independent deciders both recognize RegisterCourse / CourseRegistered but scope it to different tags.
        val course: DcbDecider<SchoolCommand, Boolean, SchoolEvent> = DcbDecider.adapt(
            courseDecider().toDcb(
                criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
                tags = { event -> setOf(Tag.of("course", event.courseId)) }
            ),
            RegisterCourse::class.java,
            CourseRegistered::class.java
        )
        val audit: DcbDecider<SchoolCommand, Boolean, SchoolEvent> = DcbDecider.adapt(
            courseDecider().toDcb(
                criteria = { command -> DcbCriteria.tags(Tag.of("audit", command.courseId)) },
                tags = { event -> setOf(Tag.of("audit", event.courseId)) }
            ),
            RegisterCourse::class.java,
            CourseRegistered::class.java
        )

        val composed = DcbDecider.compose(listOf(course, audit))

        assertThat(composed.criteria().apply(RegisterCourse("course-1"))).isEqualTo(
            DcbCriteria.anyOf(listOf(DcbCriteria.tags(Tag.of("course", "course-1")), DcbCriteria.tags(Tag.of("audit", "course-1"))))
        )
        assertThat(composed.tags().tags(CourseRegistered("course-1")))
            .containsExactly(Tag.of("course", "course-1"), Tag.of("audit", "course-1"))
    }

    @Test
    fun compose_of_no_deciders_fails_loudly() {
        assertThatThrownBy { DcbDecider.compose(emptyList<DcbDecider<SchoolCommand, Boolean, SchoolEvent>>()) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun compose_of_a_single_decider_fails_loudly() {
        val course: DcbDecider<SchoolCommand, Boolean, SchoolEvent> = DcbDecider.adapt(
            courseDecider().toDcb(
                criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
                tags = { event -> setOf(Tag.of("course", event.courseId)) }
            ),
            RegisterCourse::class.java,
            CourseRegistered::class.java
        )

        assertThatThrownBy { DcbDecider.compose(listOf(course)) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun compose_of_a_list_with_a_null_decider_fails_loudly() {
        val course: DcbDecider<SchoolCommand, Boolean, SchoolEvent> = DcbDecider.adapt(
            courseDecider().toDcb(
                criteria = { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) },
                tags = { event -> setOf(Tag.of("course", event.courseId)) }
            ),
            RegisterCourse::class.java,
            CourseRegistered::class.java
        )
        val deciders = listOf(course, null)

        assertThatThrownBy {
            @Suppress("UNCHECKED_CAST")
            DcbDecider.compose(deciders as List<DcbDecider<SchoolCommand, Boolean, SchoolEvent>>)
        }.isInstanceOf(NullPointerException::class.java)
    }

    // ---- boundary resolution ----

    @Test
    fun criteriaFor_of_a_decider_built_with_from_returns_the_criteria_without_calling_the_type_getter() {
        val dcbDecider = rawCourseDecider()

        val criteria = dcbDecider.criteriaFor(RegisterCourse("course-1"), failingTypeGetter)

        assertThat(criteria).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
    }

    @Test
    fun criteria_of_a_decider_built_with_from_is_the_function_given_to_from() {
        val criteriaFunction = Function<RegisterCourse, DcbCriteria?> { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) }
        val dcbDecider = DcbDecider.from(courseDecider(), criteriaFunction, courseTags)

        @Suppress("DEPRECATION")
        val criteria = dcbDecider.criteria()

        assertThat(criteria).isSameAs(criteriaFunction)
    }

    @Test
    fun criteriaFor_of_a_class_based_boundary_resolves_the_event_classes_with_the_given_type_getter() {
        val dcbDecider = classBasedCourseDecider()
        val boundary = DecisionBoundary.events<CourseRegistered>(CourseRegistered::class.java).taggedWith(Tag.of("audit", "course-1"))

        val criteria = dcbDecider.criteriaFor(RegisterCourse("course-1"), typeGetter)

        assertThat(criteria).isEqualTo(boundary.toCriteria(typeGetter))
        assertThat(criteria).isEqualTo(DcbCriteria.type("CourseRegistered").tags(Tag.of("audit", "course-1")))
    }

    @Test
    fun criteriaFor_a_list_of_commands_with_equal_resolved_boundaries_returns_that_criteria() {
        val dcbDecider = adapted(classBasedCourseDecider())

        val criteria = dcbDecider.criteriaFor(listOf(RegisterCourse("course-1"), RegisterCourse("course-1")), typeGetter)

        assertThat(criteria).isEqualTo(dcbDecider.criteriaFor(RegisterCourse("course-1"), typeGetter))
    }

    @Test
    fun criteriaFor_a_list_of_commands_with_different_resolved_boundaries_fails_loudly() {
        val dcbDecider = adapted(classBasedCourseDecider())

        assertThatThrownBy { dcbDecider.criteriaFor(listOf(RegisterCourse("course-1"), RegisterCourse("course-2")), typeGetter) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun criteriaFor_an_empty_list_of_commands_fails_loudly() {
        val dcbDecider = adapted(classBasedCourseDecider())

        assertThatThrownBy { dcbDecider.criteriaFor(emptyList(), typeGetter) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun criteriaFor_an_unrecognized_command_fails_loudly() {
        val dcbDecider = adapted(classBasedCourseDecider())

        assertThatThrownBy { dcbDecider.criteriaFor(EnrollStudent("student-1"), typeGetter) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun criteriaFor_a_list_with_an_unrecognized_command_fails_loudly() {
        val dcbDecider = adapted(classBasedCourseDecider())

        assertThatThrownBy { dcbDecider.criteriaFor(listOf(EnrollStudent("student-1")), typeGetter) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }

    // ---- adapt and compose over mixed boundaries ----

    @Test
    fun adapt_keeps_a_raw_boundary_raw_and_a_class_based_boundary_class_based() {
        val raw = adapted(rawCourseDecider())
        val classBased = adapted(classBasedCourseDecider())

        assertThat(raw.criteriaFor(RegisterCourse("course-1"), failingTypeGetter)).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
        assertThat(classBased.criteriaFor(RegisterCourse("course-1"), typeGetter))
            .isEqualTo(DcbCriteria.type("CourseRegistered").tags(Tag.of("audit", "course-1")))
        assertThat(raw.boundary().apply(EnrollStudent("student-1"))).isNull()
        assertThat(classBased.boundary().apply(EnrollStudent("student-1"))).isNull()
    }

    @Test
    fun compose_resolves_a_command_both_a_raw_and_a_class_based_child_recognize_to_the_union_of_their_criteria() {
        val raw = adapted(rawCourseDecider())
        val classBased = adapted(classBasedCourseDecider())

        val composed = DcbDecider.compose(listOf(raw, classBased))

        assertThat(composed.criteriaFor(RegisterCourse("course-1"), typeGetter)).isEqualTo(
            DcbCriteria.anyOf(
                listOf(
                    DcbCriteria.tags(Tag.of("course", "course-1")),
                    DecisionBoundary.events<SchoolEvent>(CourseRegistered::class.java).taggedWith(Tag.of("audit", "course-1")).toCriteria(typeGetter)
                )
            )
        )
    }

    @Test
    fun compose_resolves_a_command_only_one_child_recognizes_to_that_childs_criteria() {
        val composed = DcbDecider.compose(listOf(adapted(rawCourseDecider()), adapted(classBasedStudentDecider())))

        assertThat(composed.criteriaFor(RegisterCourse("course-1"), typeGetter)).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
        assertThat(composed.criteriaFor(EnrollStudent("student-1"), typeGetter))
            .isEqualTo(DcbCriteria.type("StudentEnrolled").tags(Tag.of("student", "student-1")))
    }

    @Test
    fun compose_gives_a_null_boundary_for_a_command_no_child_recognizes() {
        val composed = DcbDecider.compose(listOf(adapted(rawCourseDecider()), adapted(classBasedStudentDecider())))

        assertThat(composed.boundary().apply(UnknownCommand)).isNull()
    }

    @Test
    fun compose_of_two_raw_children_resolves_to_anyOf_their_criteria_without_calling_the_type_getter() {
        val course = adapted(rawCourseDecider())
        val audit = adapted(
            DcbDecider.from(
                courseDecider(),
                Function<RegisterCourse, DcbCriteria?> { command -> DcbCriteria.tags(Tag.of("audit", command.courseId)) },
                courseTags
            )
        )

        val composed = DcbDecider.compose(listOf(course, audit))

        assertThat(composed.criteriaFor(RegisterCourse("course-1"), failingTypeGetter)).isEqualTo(
            DcbCriteria.anyOf(listOf(DcbCriteria.tags(Tag.of("course", "course-1")), DcbCriteria.tags(Tag.of("audit", "course-1"))))
        )
    }

    @Test
    fun kotlin_compose_resolves_a_command_both_a_raw_and_a_class_based_child_recognize_to_the_union_of_their_criteria() {
        val composed: DcbDecider<SchoolCommand, Pair<Boolean, Boolean>, SchoolEvent> = compose(rawCourseDecider(), classBasedCourseDecider())

        assertThat(composed.criteriaFor(RegisterCourse("course-1"), typeGetter)).isEqualTo(
            DcbCriteria.anyOf(
                listOf(
                    DcbCriteria.tags(Tag.of("course", "course-1")),
                    DecisionBoundary.events<SchoolEvent>(CourseRegistered::class.java).taggedWith(Tag.of("audit", "course-1")).toCriteria(typeGetter)
                )
            )
        )
    }

    @Test
    fun kotlin_compose_resolves_a_command_only_one_child_recognizes_to_that_childs_criteria() {
        val composed: DcbDecider<SchoolCommand, Pair<Boolean, Boolean>, SchoolEvent> = compose(rawCourseDecider(), classBasedStudentDecider())

        assertThat(composed.criteriaFor(RegisterCourse("course-1"), typeGetter)).isEqualTo(DcbCriteria.tags(Tag.of("course", "course-1")))
        assertThat(composed.criteriaFor(EnrollStudent("student-1"), typeGetter))
            .isEqualTo(DcbCriteria.type("StudentEnrolled").tags(Tag.of("student", "student-1")))
    }

    @Test
    fun kotlin_compose_gives_a_null_boundary_for_a_command_no_child_recognizes() {
        val composed: DcbDecider<SchoolCommand, Pair<Boolean, Boolean>, SchoolEvent> = compose(rawCourseDecider(), classBasedStudentDecider())

        assertThat(composed.boundary().apply(UnknownCommand)).isNull()
    }

    @Test
    fun kotlin_compose_of_two_raw_children_resolves_to_anyOf_their_criteria_without_calling_the_type_getter() {
        val audit = DcbDecider.from(
            courseDecider(),
            Function<RegisterCourse, DcbCriteria?> { command -> DcbCriteria.tags(Tag.of("audit", command.courseId)) },
            courseTags
        )
        val composed: DcbDecider<SchoolCommand, Pair<Boolean, Boolean>, SchoolEvent> = compose(rawCourseDecider(), audit)

        assertThat(composed.criteriaFor(RegisterCourse("course-1"), failingTypeGetter)).isEqualTo(
            DcbCriteria.anyOf(listOf(DcbCriteria.tags(Tag.of("course", "course-1")), DcbCriteria.tags(Tag.of("audit", "course-1"))))
        )
    }

    // ---- deprecated criteria views ----

    @Test
    @Suppress("DEPRECATION")
    fun criteria_view_of_a_class_based_boundary_throws_and_points_at_criteriaFor_with_a_type_getter() {
        val dcbDecider = classBasedCourseDecider()

        val criteriaView = dcbDecider.criteria()

        assertThatThrownBy { criteriaView.apply(RegisterCourse("course-1")) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("criteriaFor(command, typeGetter)")
    }

    @Test
    @Suppress("DEPRECATION")
    fun criteriaFor_view_of_a_class_based_boundary_throws_and_points_at_criteriaFor_with_a_type_getter() {
        val dcbDecider = classBasedCourseDecider()

        assertThatThrownBy { dcbDecider.criteriaFor(RegisterCourse("course-1")) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("criteriaFor(command, typeGetter)")
    }

    @Test
    @Suppress("DEPRECATION")
    fun criteriaFor_list_view_of_a_class_based_boundary_throws_and_points_at_criteriaFor_with_a_type_getter() {
        val dcbDecider = classBasedCourseDecider()

        assertThatThrownBy { dcbDecider.criteriaFor(listOf(RegisterCourse("course-1"))) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("criteriaFor(command, typeGetter)")
    }

    @Test
    @Suppress("DEPRECATION")
    fun criteria_views_of_an_anyOf_boundary_containing_a_class_based_boundary_throw() {
        val dcbDecider = DcbDecider.fromBoundary(courseDecider(), Function<RegisterCourse, DecisionBoundary<CourseRegistered>?> { command ->
            DecisionBoundary.anyOf<CourseRegistered>(
                listOf(
                    DecisionBoundary.of<CourseRegistered>(DcbCriteria.tags(Tag.of("course", command.courseId))),
                    DecisionBoundary.events<CourseRegistered>(CourseRegistered::class.java)
                )
            )
        }, courseTags)

        val criteriaView = dcbDecider.criteria()

        assertThatThrownBy { criteriaView.apply(RegisterCourse("course-1")) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("criteriaFor(command, typeGetter)")
        assertThatThrownBy { dcbDecider.criteriaFor(RegisterCourse("course-1")) }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("criteriaFor(command, typeGetter)")
    }

    @Test
    @Suppress("DEPRECATION")
    fun criteria_views_of_a_boundary_made_of_a_criteria_return_that_criteria() {
        val criteria = DcbCriteria.tags(Tag.of("course", "course-1"))
        val dcbDecider = fromBoundaryOf(DecisionBoundary.of(criteria))

        assertThat(dcbDecider.criteria().apply(RegisterCourse("course-1"))).isEqualTo(criteria)
        assertThat(dcbDecider.criteriaFor(RegisterCourse("course-1"))).isEqualTo(criteria)
    }

    @Test
    @Suppress("DEPRECATION")
    fun criteria_views_of_the_boundary_over_all_events_return_the_match_all_criteria() {
        val dcbDecider = fromBoundaryOf(DecisionBoundary.all())

        assertThat(dcbDecider.criteria().apply(RegisterCourse("course-1"))).isEqualTo(DcbCriteria.all())
        assertThat(dcbDecider.criteriaFor(RegisterCourse("course-1"))).isEqualTo(DcbCriteria.all())
    }

    @Test
    @Suppress("DEPRECATION")
    fun criteria_views_of_a_tags_only_boundary_return_the_tags_criteria() {
        val tag = Tag.of("course", "course-1")
        val dcbDecider = fromBoundaryOf(DecisionBoundary.taggedWith(tag))

        assertThat(dcbDecider.criteria().apply(RegisterCourse("course-1"))).isEqualTo(DcbCriteria.tags(tag))
        assertThat(dcbDecider.criteriaFor(RegisterCourse("course-1"))).isEqualTo(DcbCriteria.tags(tag))
    }

    @Test
    @Suppress("DEPRECATION")
    fun criteria_view_returns_null_for_a_command_the_boundary_does_not_recognize() {
        val dcbDecider = adapted(classBasedCourseDecider())

        assertThat(dcbDecider.criteria().apply(EnrollStudent("student-1"))).isNull()
    }

    // ---- code compiled against 0.34.0 ----

    @Test
    fun canonical_constructor_given_a_function_that_returns_a_criteria_resolves_it_as_a_boundary_over_that_criteria() {
        val criteria = DcbCriteria.tags(Tag.of("course", "course-1"))
        val criteriaFunction = Function<RegisterCourse, DcbCriteria?> { criteria }

        @Suppress("UNCHECKED_CAST")
        val dcbDecider = DcbDecider(courseDecider(), criteriaFunction as Function<RegisterCourse, DecisionBoundary<CourseRegistered>>, courseTags)

        assertThat(dcbDecider.boundary().apply(RegisterCourse("course-1"))).isEqualTo(DecisionBoundary.of<CourseRegistered>(criteria))
        assertThat(dcbDecider.criteriaFor(RegisterCourse("course-1"), failingTypeGetter)).isEqualTo(criteria)
    }

    // ---- boundary-based factories ----

    @Test
    fun java_DcbDecider_createWithBoundary_factory_builds_from_parts_with_a_class_based_boundary() {
        val dcbDecider = DcbDecider.createWithBoundary(
            false,
            { command: RegisterCourse, _: Boolean -> listOf(CourseRegistered(command.courseId)) },
            { _: Boolean, _: CourseRegistered -> true },
            Function<RegisterCourse, DecisionBoundary<CourseRegistered>?> { DecisionBoundary.events<CourseRegistered>(CourseRegistered::class.java) },
            courseTags
        )

        assertThat(dcbDecider.criteriaFor(RegisterCourse("course-1"), typeGetter)).isEqualTo(DcbCriteria.type("CourseRegistered"))
        assertThat(dcbDecider.decider().evolve(false, CourseRegistered("course-1"))).isTrue()
    }

    // ---- fixtures ----

    private val typeGetter = CloudEventTypeGetter<SchoolEvent> { type -> type.simpleName }
    private val failingTypeGetter = CloudEventTypeGetter<SchoolEvent> { type -> fail<String>("The type getter must not be called, got ${type.name}") }
    private val courseTags = TagGenerator<CourseRegistered> { event -> setOf(Tag.of("course", event.courseId)) }

    private fun rawCourseDecider(): DcbDecider<RegisterCourse, Boolean, CourseRegistered> =
        DcbDecider.from(courseDecider(), Function<RegisterCourse, DcbCriteria?> { command -> DcbCriteria.tags(Tag.of("course", command.courseId)) }, courseTags)

    private fun classBasedCourseDecider(): DcbDecider<RegisterCourse, Boolean, CourseRegistered> =
        DcbDecider.fromBoundary(
            courseDecider(),
            Function<RegisterCourse, DecisionBoundary<CourseRegistered>?> { command ->
                DecisionBoundary.events<CourseRegistered>(CourseRegistered::class.java).taggedWith(Tag.of("audit", command.courseId))
            },
            TagGenerator<CourseRegistered> { event -> setOf(Tag.of("audit", event.courseId)) }
        )

    private fun classBasedStudentDecider(): DcbDecider<EnrollStudent, Boolean, StudentEnrolled> =
        DcbDecider.fromBoundary(
            studentDecider(),
            Function<EnrollStudent, DecisionBoundary<StudentEnrolled>?> { command ->
                DecisionBoundary.events<StudentEnrolled>(StudentEnrolled::class.java).taggedWith(Tag.of("student", command.studentId))
            },
            TagGenerator<StudentEnrolled> { event -> setOf(Tag.of("student", event.studentId)) }
        )

    private fun fromBoundaryOf(boundary: DecisionBoundary<CourseRegistered>): DcbDecider<RegisterCourse, Boolean, CourseRegistered> =
        DcbDecider.fromBoundary(courseDecider(), Function<RegisterCourse, DecisionBoundary<CourseRegistered>?> { boundary }, courseTags)

    private fun adapted(dcbDecider: DcbDecider<RegisterCourse, Boolean, CourseRegistered>): DcbDecider<SchoolCommand, Boolean, SchoolEvent> =
        DcbDecider.adapt(dcbDecider, RegisterCourse::class.java, CourseRegistered::class.java)

    @JvmName("adaptedStudent")
    private fun adapted(dcbDecider: DcbDecider<EnrollStudent, Boolean, StudentEnrolled>): DcbDecider<SchoolCommand, Boolean, SchoolEvent> =
        DcbDecider.adapt(dcbDecider, EnrollStudent::class.java, StudentEnrolled::class.java)

    private data object UnknownCommand : SchoolCommand

    private sealed interface SchoolCommand
    private sealed interface SchoolEvent

    private data class RegisterCourse(val courseId: String) : SchoolCommand
    private data class CourseRegistered(val courseId: String) : SchoolEvent

    private data class EnrollStudent(val studentId: String) : SchoolCommand
    private data class StudentEnrolled(val studentId: String) : SchoolEvent

    private fun courseDecider() = decider(
        initialState = false,
        decide = { command: RegisterCourse, _: Boolean -> listOf(CourseRegistered(command.courseId)) },
        evolve = { _: Boolean, _: CourseRegistered -> true }
    )

    private fun studentDecider() = decider(
        initialState = false,
        decide = { command: EnrollStudent, _: Boolean -> listOf(StudentEnrolled(command.studentId)) },
        evolve = { _: Boolean, _: StudentEnrolled -> true }
    )
}
