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

package org.occurrent.eventstore.api.dcb;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayNameGeneration(ReplaceUnderscores.class)
class DcbCriterionTagsAnyOfTest {

    private static final Tag TENANT = Tag.of("tenant", "t1");
    private static final Tag COURSE = Tag.of("course", "c1");
    private static final Tag STUDENT = Tag.of("student", "s1");

    @Test
    void keeps_the_existing_tags_in_every_alternative() {
        DcbCriteria criteria = DcbCriteria.tags(TENANT).tagsAnyOf(COURSE, STUDENT);

        assertThat(criteria).isEqualTo(DcbCriteria.anyOf(DcbCriteria.tags(TENANT, COURSE), DcbCriteria.tags(TENANT, STUDENT)));
        assertThat(criteria).isInstanceOfSatisfying(DcbCriteria.Items.class, items ->
                assertThat(items.items()).extracting(DcbCriterion::tags).containsExactly(
                        Set.of(TENANT, COURSE),
                        Set.of(TENANT, STUDENT)));
    }

    @Test
    void one_tag_gives_the_single_criterion_with_that_tag_added() {
        DcbCriteria criteria = DcbCriteria.type("A").tags(TENANT).tagsAnyOf(COURSE);

        assertThat(criteria).isEqualTo(DcbCriteria.type("A").tags(TENANT, COURSE));
        assertThat(criteria).isInstanceOf(DcbCriterion.class);
    }

    @Test
    void a_duplicate_tag_gives_one_alternative() {
        DcbCriteria criteria = DcbCriteria.tags(TENANT).tagsAnyOf(COURSE, COURSE);

        assertThat(criteria).isEqualTo(DcbCriteria.tags(TENANT, COURSE));
    }

    @Test
    void a_tag_the_criterion_already_has_leaves_that_alternative_unchanged() {
        DcbCriteria criteria = DcbCriteria.tags(TENANT).tagsAnyOf(TENANT, COURSE);

        assertThat(criteria).isEqualTo(DcbCriteria.anyOf(DcbCriteria.tags(TENANT), DcbCriteria.tags(TENANT, COURSE)));
    }

    @Test
    void keeps_types_and_excluded_types_in_every_alternative() {
        DcbCriteria criteria = DcbCriteria.types("A", "B").tags(TENANT).excludingTypes("X").tagsAnyOf(COURSE, STUDENT);

        assertThat(criteria).isEqualTo(DcbCriteria.anyOf(
                DcbCriteria.types("A", "B").tags(TENANT, COURSE).excludingTypes("X"),
                DcbCriteria.types("A", "B").tags(TENANT, STUDENT).excludingTypes("X")));
        assertThat(criteria).isInstanceOfSatisfying(DcbCriteria.Items.class, items ->
                assertThat(items.items()).allSatisfy(item -> {
                    assertThat(item.types()).containsExactlyInAnyOrder("A", "B");
                    assertThat(item.excludedTypes()).containsExactly("X");
                }));
    }

    @Test
    void the_alternatives_follow_the_supplied_tag_order() {
        DcbCriteria criteria = DcbCriteria.tags(TENANT).tagsAnyOf(STUDENT, COURSE);

        assertThat(criteria).isInstanceOfSatisfying(DcbCriteria.Items.class, items ->
                assertThat(items.items()).containsExactly(DcbCriteria.tags(TENANT, STUDENT), DcbCriteria.tags(TENANT, COURSE)));
    }

    @Test
    void the_collection_overload_gives_the_same_criteria_as_the_varargs_one() {
        DcbCriterion criterion = DcbCriteria.types("A").tags(TENANT).excludingTypes("X");

        assertThat(criterion.tagsAnyOf(List.of(COURSE, STUDENT, COURSE))).isEqualTo(criterion.tagsAnyOf(COURSE, STUDENT));
        assertThat(criterion.tagsAnyOf(List.of(COURSE))).isEqualTo(criterion.tagsAnyOf(COURSE));
    }

    @Test
    void the_collection_overload_refuses_an_empty_collection() {
        assertThatThrownBy(() -> DcbCriteria.tags(TENANT).tagsAnyOf(List.<Tag>of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("tagsAnyOf needs at least one tag");
    }

    @Test
    void a_null_tag_is_refused() {
        assertThatThrownBy(() -> DcbCriteria.tags(TENANT).tagsAnyOf(COURSE, (Tag) null)).isInstanceOf(NullPointerException.class);
    }
}
