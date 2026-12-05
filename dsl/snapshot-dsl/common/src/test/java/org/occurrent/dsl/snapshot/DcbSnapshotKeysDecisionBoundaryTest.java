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

package org.occurrent.dsl.snapshot;

import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter;
import org.occurrent.dsl.dcb.DecisionBoundary;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;

import static org.assertj.core.api.Assertions.assertThat;

class DcbSnapshotKeysDecisionBoundaryTest {

    sealed interface ShopEvent permits Ordered, Cancelled {
    }

    record Ordered(String id) implements ShopEvent {
    }

    record Cancelled(String id) implements ShopEvent {
    }

    private final Tag tenant = Tag.of("tenant", "t1");
    private final Tag course = Tag.of("course", "c1");
    private final Tag student = Tag.of("student", "s1");

    private final CloudEventTypeGetter<Object> typeGetter = type -> type.getSimpleName();

    @Test
    void types_only_has_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(Ordered.class, Cancelled.class);

        assertSameKey(boundary, DcbCriteria.types("Ordered", "Cancelled"));
    }

    @Test
    void tags_only_has_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.taggedWith(course, student);

        assertSameKey(boundary, DcbCriteria.tags(course, student));
    }

    @Test
    void types_and_tags_has_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>events(Ordered.class).taggedWith(course);

        assertSameKey(boundary, DcbCriteria.types("Ordered").tags(course));
    }

    @Test
    void any_of_tags_without_types_has_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.taggedWithAnyOf(course, student);

        assertSameKey(boundary, DcbCriteria.tagsAnyOf(course, student));
    }

    @Test
    void any_of_tags_with_types_has_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>events(Ordered.class, Cancelled.class).taggedWithAnyOf(course, student);

        assertSameKey(boundary, DcbCriteria.types("Ordered", "Cancelled").tagsAnyOf(course, student));
    }

    @Test
    void any_of_tags_with_types_and_tags_has_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>events(Ordered.class, Cancelled.class).taggedWith(tenant).taggedWithAnyOf(course, student);

        assertSameKey(boundary, DcbCriteria.types("Ordered", "Cancelled").tags(tenant).tagsAnyOf(course, student));
    }

    @Test
    void any_of_tags_with_tags_and_no_types_has_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>taggedWith(tenant).taggedWithAnyOf(course, student);

        assertSameKey(boundary, DcbCriteria.tags(tenant).tagsAnyOf(course, student));
    }

    @Test
    void several_selectors_have_the_key_of_the_hand_written_criteria() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(
                DecisionBoundary.<ShopEvent>events(Ordered.class, Cancelled.class).taggedWithAnyOf(course, student),
                DecisionBoundary.<ShopEvent>taggedWith(tenant));

        assertSameKey(boundary, DcbCriteria.anyOf(DcbCriteria.types("Ordered", "Cancelled").tagsAnyOf(course, student), DcbCriteria.tags(tenant)));
    }

    @Test
    void a_lifted_criteria_has_its_own_key() {
        DcbCriteria raw = DcbCriteria.types("Legacy").tags(course).excludingTypes("Gone");

        assertSameKey(DecisionBoundary.<ShopEvent>of(raw), DcbCriteria.types("Legacy").tags(course).excludingTypes("Gone"));
    }

    @Test
    void all_has_the_key_of_the_hand_written_criteria() {
        assertSameKey(DecisionBoundary.<ShopEvent>all(), DcbCriteria.all());
    }

    @Test
    void boundaries_that_differ_in_an_any_of_tag_have_different_keys() {
        DecisionBoundary<ShopEvent> withStudent = DecisionBoundary.<ShopEvent>events(Ordered.class).taggedWithAnyOf(course, student);
        DecisionBoundary<ShopEvent> withTenant = DecisionBoundary.<ShopEvent>events(Ordered.class).taggedWithAnyOf(course, tenant);

        assertThat(DcbSnapshotKeys.canonicalKey(withStudent.toCriteria(typeGetter))).isNotEqualTo(DcbSnapshotKeys.canonicalKey(withTenant.toCriteria(typeGetter)));
    }

    @Test
    void several_event_classes_have_another_key_than_an_any_of_with_one_criterion_per_type() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(Ordered.class, Cancelled.class);

        DcbCriteria onePerType = DcbCriteria.anyOf(DcbCriteria.type("Ordered"), DcbCriteria.type("Cancelled"));

        assertThat(DcbSnapshotKeys.canonicalKey(boundary.toCriteria(typeGetter))).isNotEqualTo(DcbSnapshotKeys.canonicalKey(onePerType));
    }

    private void assertSameKey(DecisionBoundary<ShopEvent> boundary, DcbCriteria handWritten) {
        assertThat(DcbSnapshotKeys.canonicalKey(boundary.toCriteria(typeGetter))).isEqualTo(DcbSnapshotKeys.canonicalKey(handWritten));
    }
}
