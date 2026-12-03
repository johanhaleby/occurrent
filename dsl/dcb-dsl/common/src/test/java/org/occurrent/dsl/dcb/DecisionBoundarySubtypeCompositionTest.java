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

package org.occurrent.dsl.dcb;

import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class DecisionBoundarySubtypeCompositionTest {

    sealed interface DomainEvent permits CourseEvent, StudentEvent {
    }

    sealed interface CourseEvent extends DomainEvent permits CourseDefined, CourseCancelled {
    }

    sealed interface StudentEvent extends DomainEvent permits StudentEnrolled {
    }

    record CourseDefined(String id) implements CourseEvent {
    }

    record CourseCancelled(String id) implements CourseEvent {
    }

    record StudentEnrolled(String id) implements StudentEvent {
    }

    private final Tag course = Tag.of("course", "c1");
    private final Tag student = Tag.of("student", "s1");

    private final CloudEventTypeGetter<DomainEvent> typeGetter = type -> type.getSimpleName();

    @Test
    void varargs_any_of_combines_selectors_of_two_subtypes_into_a_boundary_of_their_supertype() {
        EventSelector<CourseEvent> courseEvents = DecisionBoundary.<CourseEvent>events(CourseDefined.class, CourseCancelled.class).taggedWith(course);
        EventSelector<StudentEvent> studentEvents = DecisionBoundary.<StudentEvent>events(StudentEnrolled.class).taggedWithAnyOf(course, student);

        DecisionBoundary<DomainEvent> boundary = DecisionBoundary.anyOf(courseEvents, studentEvents);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.anyOf(
                DcbCriteria.types("CourseDefined", "CourseCancelled").tags(course),
                DcbCriteria.types("StudentEnrolled").tagsAnyOf(course, student)));
    }

    @Test
    void collection_any_of_combines_boundaries_of_two_subtypes_into_a_boundary_of_their_supertype() {
        List<DecisionBoundary<? extends DomainEvent>> alternatives = List.of(
                DecisionBoundary.<CourseEvent>events(CourseEvent.class),
                DecisionBoundary.<StudentEvent>taggedWith(student));

        DecisionBoundary<DomainEvent> boundary = DecisionBoundary.anyOf(alternatives);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.anyOf(
                DcbCriteria.types("CourseEvent", "CourseDefined", "CourseCancelled"),
                DcbCriteria.tags(student)));
    }

    @Test
    void collection_any_of_accepts_a_list_of_selectors_of_one_subtype() {
        List<EventSelector<CourseEvent>> alternatives = List.of(
                DecisionBoundary.<CourseEvent>events(CourseDefined.class),
                DecisionBoundary.<CourseEvent>events(CourseCancelled.class));

        DecisionBoundary<DomainEvent> boundary = DecisionBoundary.anyOf(alternatives);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.anyOf(DcbCriteria.type("CourseDefined"), DcbCriteria.type("CourseCancelled")));
    }

    @Test
    void a_nested_any_of_of_a_subtype_flattens_into_one_criteria() {
        DecisionBoundary<CourseEvent> inner = DecisionBoundary.anyOf(
                DecisionBoundary.<CourseEvent>events(CourseDefined.class),
                DecisionBoundary.<CourseEvent>taggedWith(course));

        DecisionBoundary<DomainEvent> boundary = DecisionBoundary.anyOf(inner, DecisionBoundary.<StudentEvent>taggedWith(student));

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.anyOf(
                DcbCriteria.type("CourseDefined"), DcbCriteria.tags(course), DcbCriteria.tags(student)));
    }

    @Test
    void a_boundary_of_the_supertype_resolves_with_a_type_getter_of_a_wider_type() {
        DecisionBoundary<DomainEvent> boundary = DecisionBoundary.anyOf(DecisionBoundary.<CourseEvent>events(CourseDefined.class));
        CloudEventTypeGetter<Object> objectGetter = type -> "x:" + type.getSimpleName();

        assertThat(boundary.toCriteria(objectGetter)).isEqualTo(DcbCriteria.type("x:CourseDefined"));
    }
}
