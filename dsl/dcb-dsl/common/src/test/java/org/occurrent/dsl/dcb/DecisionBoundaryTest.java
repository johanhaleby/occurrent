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

import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbCriterion;
import org.occurrent.eventstore.api.dcb.Tag;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DecisionBoundaryTest {

    sealed interface ShopEvent permits Ordered, Cancelled {
    }

    record Ordered(String id) implements ShopEvent {
    }

    record Cancelled(String id) implements ShopEvent {
    }

    sealed interface PaymentEvent permits PaymentKind {
    }

    enum PaymentKind implements PaymentEvent {
        CARD, INVOICE
    }

    interface OpenEvent {
    }

    private final Tag tenant = Tag.of("tenant", "t1");
    private final Tag course = Tag.of("course", "c1");
    private final Tag student = Tag.of("student", "s1");

    private final CloudEventTypeGetter<Object> typeGetter = type -> type.getSimpleName();

    @Test
    void tags_only_resolves_to_a_tags_criterion() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.taggedWith(course);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tags(course));
    }

    @Test
    void several_tags_resolve_to_one_all_of_criterion() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.taggedWith(course, student);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tags(course, student));
    }

    @Test
    void types_and_tags_resolve_to_one_criterion() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>events(Ordered.class, Cancelled.class).taggedWith(course);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("Ordered", "Cancelled").tags(course));
    }

    @Test
    void several_event_classes_without_tags_resolve_to_one_criterion_holding_all_their_types() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(Ordered.class, Cancelled.class);

        DcbCriteria criteria = boundary.toCriteria(typeGetter);

        assertThat(criteria).isNotInstanceOf(DcbCriteria.Items.class).isInstanceOfSatisfying(DcbCriterion.class, criterion ->
                assertThat(criterion.types()).containsExactlyInAnyOrder("Ordered", "Cancelled"));
        assertThat(criteria).isNotEqualTo(DcbCriteria.anyOf(DcbCriteria.type("Ordered"), DcbCriteria.type("Cancelled")));
    }

    @Test
    void any_of_tags_without_types_resolves_to_one_alternative_per_tag() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.taggedWithAnyOf(course, student);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tagsAnyOf(course, student));
    }

    @Test
    void a_single_any_of_tag_resolves_to_a_tags_criterion() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.taggedWithAnyOf(course);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tags(course));
    }

    @Test
    void any_of_tags_with_types_keeps_the_types_on_every_alternative() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>events(Ordered.class, Cancelled.class).taggedWithAnyOf(course, student);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("Ordered", "Cancelled").tagsAnyOf(course, student));
    }

    @Test
    void any_of_tags_with_types_and_tags_keeps_both_on_every_alternative() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>events(Ordered.class, Cancelled.class).taggedWith(tenant).taggedWithAnyOf(course, student);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("Ordered", "Cancelled").tags(tenant).tagsAnyOf(course, student));
    }

    @Test
    void any_of_tags_with_tags_and_no_types_keeps_the_tags_on_every_alternative() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>taggedWith(tenant).taggedWithAnyOf(course, student);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tags(tenant).tagsAnyOf(course, student));
    }

    @Test
    void tagged_with_called_after_any_of_tags_still_applies_to_every_alternative() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.<ShopEvent>events(Ordered.class).taggedWithAnyOf(course, student).taggedWith(tenant);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("Ordered").tags(tenant).tagsAnyOf(course, student));
    }

    @Test
    void any_of_several_selectors_lists_the_alternatives_in_order() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(
                DecisionBoundary.<ShopEvent>events(Ordered.class, Cancelled.class).taggedWith(course),
                DecisionBoundary.<ShopEvent>taggedWith(student));

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(
                DcbCriteria.anyOf(DcbCriteria.types("Ordered", "Cancelled").tags(course), DcbCriteria.tags(student)));
    }

    @Test
    void any_of_a_tags_only_selector_and_an_events_selector_keeps_each_alternative_apart() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(
                DecisionBoundary.<ShopEvent>taggedWith(student),
                DecisionBoundary.<ShopEvent>events(Ordered.class).taggedWithAnyOf(course, tenant));

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(
                DcbCriteria.anyOf(DcbCriteria.tags(student), DcbCriteria.types("Ordered").tagsAnyOf(course, tenant)));
    }

    @Test
    void any_of_a_collection_resolves_like_the_varargs_form() {
        List<DecisionBoundary<ShopEvent>> alternatives = List.of(
                DecisionBoundary.<ShopEvent>events(Ordered.class).taggedWith(course),
                DecisionBoundary.<ShopEvent>taggedWith(student));

        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(alternatives);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(
                DcbCriteria.anyOf(DcbCriteria.types("Ordered").tags(course), DcbCriteria.tags(student)));
    }

    @Test
    void any_of_a_single_boundary_resolves_to_that_boundary() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(DecisionBoundary.<ShopEvent>taggedWith(course));

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tags(course));
    }

    @Test
    void a_lifted_criteria_resolves_to_exactly_that_criteria() {
        DcbCriteria raw = DcbCriteria.anyOf(DcbCriteria.types("A").tags(course), DcbCriteria.tags(student));

        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.of(raw);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(raw);
    }

    @Test
    void a_lifted_criteria_with_excluded_types_keeps_them() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.of(DcbCriteria.tags(course).excludingTypes("Cancelled"));

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tags(course).excludingTypes("Cancelled"));
    }

    @Test
    void a_lifted_criteria_combines_with_selectors() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(
                DecisionBoundary.<ShopEvent>of(DcbCriteria.types("Legacy").tags(course)),
                DecisionBoundary.<ShopEvent>taggedWith(student));

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(
                DcbCriteria.anyOf(DcbCriteria.types("Legacy").tags(course), DcbCriteria.tags(student)));
    }

    @Test
    void all_resolves_to_match_all() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.all();

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.all());
    }

    @Test
    void any_of_containing_all_collapses_to_match_all() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(
                DecisionBoundary.<ShopEvent>taggedWith(course),
                DecisionBoundary.<ShopEvent>all());

        assertThat(boundary.toCriteria(typeGetter)).isInstanceOf(DcbCriteria.MatchAll.class).isEqualTo(DcbCriteria.all());
    }

    @Test
    void a_sealed_type_resolves_to_itself_and_its_permitted_types() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(ShopEvent.class);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("ShopEvent", "Ordered", "Cancelled"));
    }

    @Test
    void a_sealed_type_resolves_to_the_types_the_criteria_builder_gives() {
        DcbCriteriaBuilder builder = new DcbCriteriaBuilder(new SimpleNameConverter());

        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(ShopEvent.class);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(builder.type(ShopEvent.class));
    }

    @Test
    void an_enum_resolves_to_its_sealed_parent_and_itself() {
        DecisionBoundary<PaymentEvent> boundary = DecisionBoundary.events(PaymentEvent.class);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("PaymentEvent", "PaymentKind"));
    }

    @Test
    void an_open_type_is_refused() {
        DecisionBoundary<OpenEvent> boundary = DecisionBoundary.events(OpenEvent.class);

        assertThatThrownBy(() -> boundary.toCriteria(typeGetter))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("OpenEvent")
                .hasMessageContaining("Declare the concrete event types instead")
                .hasMessageContaining("DecisionBoundary.of(..)");
    }

    @Test
    void a_type_string_with_leading_whitespace_is_refused_naming_the_class_and_the_string() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(Ordered.class);

        assertThatThrownBy(() -> boundary.toCriteria(type -> " Ordered"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(Ordered.class.getName())
                .hasMessageContaining("\" Ordered\"");
    }

    @Test
    void a_type_string_with_trailing_whitespace_is_refused_naming_the_class_and_the_string() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(Ordered.class);

        assertThatThrownBy(() -> boundary.toCriteria(type -> "Ordered "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(Ordered.class.getName())
                .hasMessageContaining("\"Ordered \"");
    }

    @Test
    void a_blank_type_string_is_refused_naming_the_class() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(Ordered.class);

        assertThatThrownBy(() -> boundary.toCriteria(type -> "  "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(Ordered.class.getName())
                .hasMessageContaining("\"  \"");
    }

    @Test
    void a_padded_type_string_is_refused_inside_any_of() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.anyOf(
                DecisionBoundary.<ShopEvent>taggedWith(student),
                DecisionBoundary.<ShopEvent>events(Cancelled.class).taggedWith(course));

        assertThatThrownBy(() -> boundary.toCriteria(type -> type.getSimpleName() + " "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(Cancelled.class.getName())
                .hasMessageContaining("\"Cancelled \"");
    }

    @Test
    void a_padded_type_string_for_a_type_a_sealed_type_expands_to_names_that_concrete_class() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(ShopEvent.class);

        assertThatThrownBy(() -> boundary.toCriteria(type -> type == Cancelled.class ? "Cancelled " : type.getSimpleName()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(Cancelled.class.getName())
                .hasMessageContaining("\"Cancelled \"");
    }

    @Test
    void a_sealed_root_a_type_getter_throws_for_is_refused_naming_the_root_with_the_getter_failure_as_cause() {
        RuntimeException failure = new IllegalStateException("no type for ShopEvent");
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(ShopEvent.class);

        assertThatThrownBy(() -> boundary.toCriteria(type -> {
            if (type == ShopEvent.class) {
                throw failure;
            }
            return type.getSimpleName();
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(ShopEvent.class.getName())
                .cause().isSameAs(failure);
    }

    @Test
    void a_type_string_without_surrounding_whitespace_still_resolves() {
        DecisionBoundary<ShopEvent> boundary = DecisionBoundary.events(Ordered.class);

        assertThat(boundary.toCriteria(type -> "Ordered")).isEqualTo(DcbCriteria.types("Ordered"));
    }

    @Test
    void an_empty_selector_is_refused_and_points_at_all() {
        assertThatThrownBy(() -> new EventSelector<ShopEvent>(Set.of(), Set.of(), Set.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("needs at least one event class or tag")
                .hasMessageContaining("DecisionBoundary.all()");
    }

    @Test
    void a_second_any_of_group_is_refused_and_says_what_to_write_instead() {
        EventSelector<ShopEvent> selector = DecisionBoundary.<ShopEvent>events(Ordered.class).taggedWithAnyOf(course, student);

        assertThatThrownBy(() -> selector.taggedWithAnyOf(tenant))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already matches any one of")
                .hasMessageContaining("put them in a single taggedWithAnyOf(..) call")
                .hasMessageContaining("DecisionBoundary.anyOf(..)");
    }

    @Test
    void any_of_no_boundaries_is_refused_and_points_at_all() {
        assertThatThrownBy(() -> DecisionBoundary.<ShopEvent>anyOf(List.<DecisionBoundary<ShopEvent>>of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("anyOf needs at least one boundary")
                .hasMessageContaining("DecisionBoundary.all()");
    }

    private static final class SimpleNameConverter implements CloudEventConverter<ShopEvent> {
        @Override
        public CloudEvent toCloudEvent(ShopEvent domainEvent) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ShopEvent toDomainEvent(CloudEvent cloudEvent) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String getCloudEventType(Class<? extends ShopEvent> type) {
            return type.getSimpleName();
        }
    }
}
