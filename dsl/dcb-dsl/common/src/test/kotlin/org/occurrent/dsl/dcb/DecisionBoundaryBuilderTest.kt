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
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores
import org.junit.jupiter.api.Test
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter
import org.occurrent.eventstore.api.dcb.DcbCriteria
import org.occurrent.eventstore.api.dcb.DcbCriterion
import org.occurrent.eventstore.api.dcb.Tag

@DisplayName("decisionBoundary")
@DisplayNameGeneration(ReplaceUnderscores::class)
class DecisionBoundaryBuilderTest {

    private val tenant = Tag.of("tenant", "t1")
    private val course = Tag.of("course", "c1")
    private val student = Tag.of("student", "s1")

    private val typeGetter = CloudEventTypeGetter<Any> { it.simpleName }

    @Test
    fun events_of_two_reified_types_resolves_to_a_types_only_criterion() {
        val boundary = decisionBoundary<OrderEvent> { events<OrderPlaced, OrderCancelled>() }

        val criteria = boundary.toCriteria(typeGetter)

        assertThat(criteria).isEqualTo(DcbCriteria.types("OrderPlaced", "OrderCancelled"))
        assertThat(criteria).isInstanceOfSatisfying(DcbCriterion::class.java) {
            assertThat(it.tags).isEmpty()
            assertThat(it.excludedTypes).isEmpty()
        }
    }

    @Test
    fun events_of_one_reified_type_resolves_to_that_type() {
        val boundary = decisionBoundary<OrderEvent> { events<OrderPlaced>() }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.type("OrderPlaced"))
    }

    @Test
    fun events_of_three_reified_types_resolves_to_those_types() {
        val boundary = decisionBoundary<Any> { events<OrderPlaced, OrderCancelled, Unit>() }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("OrderPlaced", "OrderCancelled", "Unit"))
    }

    @Test
    fun events_of_kclasses_and_of_classes_resolve_like_the_reified_form() {
        val reified = decisionBoundary<OrderEvent> { events<OrderPlaced, OrderCancelled>() }
        val kclasses = decisionBoundary<OrderEvent> { events(OrderPlaced::class, OrderCancelled::class) }
        val classes = decisionBoundary<OrderEvent> { events(OrderPlaced::class.java, OrderCancelled::class.java) }

        assertThat(kclasses.toCriteria(typeGetter)).isEqualTo(reified.toCriteria(typeGetter))
        assertThat(classes.toCriteria(typeGetter)).isEqualTo(reified.toCriteria(typeGetter))
    }

    @Test
    fun tags_only_resolves_to_a_tags_criterion() {
        val boundary = decisionBoundary<OrderEvent> { taggedWith(course) }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tags(course))
    }

    @Test
    fun types_and_tags_resolve_to_one_criterion() {
        val boundary = decisionBoundary<OrderEvent> { events<OrderPlaced, OrderCancelled> { taggedWith(course) } }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("OrderPlaced", "OrderCancelled").tags(course))
    }

    @Test
    fun any_of_tags_without_types_resolves_to_one_alternative_per_tag() {
        val boundary = decisionBoundary<OrderEvent> { taggedWithAnyOf(course, student) }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.tagsAnyOf(course, student))
    }

    @Test
    fun any_of_tags_with_types_keeps_the_types_on_every_alternative() {
        val boundary = decisionBoundary<OrderEvent> { events<OrderPlaced, OrderCancelled> { taggedWithAnyOf(course, student) } }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("OrderPlaced", "OrderCancelled").tagsAnyOf(course, student))
    }

    @Test
    fun any_of_tags_with_types_and_tags_keeps_both_on_every_alternative() {
        val boundary = decisionBoundary<OrderEvent> {
            events<OrderPlaced, OrderCancelled> {
                taggedWith(tenant)
                taggedWithAnyOf(course, student)
            }
        }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("OrderPlaced", "OrderCancelled").tags(tenant).tagsAnyOf(course, student))
    }

    @Test
    fun several_alternatives_resolve_to_any_of_in_the_order_written() {
        val boundary = decisionBoundary<OrderEvent> {
            events<OrderPlaced, OrderCancelled> { taggedWithAnyOf(course, student) }
            events<OrderPlaced> { taggedWith(course) }
            taggedWith(student)
        }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(
            DcbCriteria.anyOf(
                DcbCriteria.types("OrderPlaced", "OrderCancelled").tagsAnyOf(course, student),
                DcbCriteria.types("OrderPlaced").tags(course),
                DcbCriteria.tags(student),
            )
        )
    }

    @Test
    fun a_tags_only_alternative_combined_with_an_events_alternative_keeps_each_apart() {
        val boundary = decisionBoundary<OrderEvent> {
            taggedWith(student)
            events<OrderPlaced> { taggedWith(course) }
        }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(
            DcbCriteria.anyOf(DcbCriteria.tags(student), DcbCriteria.types("OrderPlaced").tags(course))
        )
    }

    @Test
    fun the_dsl_resolves_to_the_same_criteria_as_the_java_api() {
        val dsl = decisionBoundary<OrderEvent> {
            events<OrderPlaced, OrderCancelled> { taggedWithAnyOf(course, student) }
            taggedWith(tenant)
        }
        val java = DecisionBoundary.anyOf(
            DecisionBoundary.events<OrderEvent>(OrderPlaced::class.java, OrderCancelled::class.java).taggedWithAnyOf(course, student),
            DecisionBoundary.taggedWith<OrderEvent>(tenant),
        )

        assertThat(dsl.toCriteria(typeGetter)).isEqualTo(java.toCriteria(typeGetter))
    }

    @Test
    fun a_sealed_type_resolves_to_itself_and_its_permitted_types() {
        val boundary = decisionBoundary<OrderEvent> { events<OrderEvent>() }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("OrderEvent", "OrderPlaced", "OrderCancelled"))
    }

    @Test
    fun a_sealed_type_resolves_to_the_types_the_criteria_builder_gives() {
        val builder = DcbCriteriaBuilder(simpleNameConverterOf<OrderEvent>())

        val boundary = decisionBoundary<OrderEvent> { events<OrderEvent>() }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(builder.type(OrderEvent::class.java))
    }

    @Test
    fun an_enum_under_a_sealed_root_resolves_to_the_root_and_the_enum() {
        val boundary = decisionBoundary<BodilessEnumRoot> { events<BodilessEnumRoot>() }

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.types("BodilessEnumRoot", "EnumWithoutBodies"))
    }

    @Test
    fun an_open_type_is_refused() {
        val boundary = decisionBoundary<ReopenedEvent> { events<ReopenedBase>() }

        assertThatThrownBy { boundary.toCriteria(typeGetter) }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("ReopenedBase")
            .hasMessageContaining("Declare the concrete event types instead")
    }

    @Test
    fun an_empty_block_is_refused_and_points_at_all() {
        assertThatThrownBy { decisionBoundary<OrderEvent> { } }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("needs at least one events(..), taggedWith(..) or taggedWithAnyOf(..)")
            .hasMessageContaining("DecisionBoundary.all()")
    }

    @Test
    fun a_second_any_of_group_inside_an_events_block_is_refused_and_says_what_to_write_instead() {
        assertThatThrownBy {
            decisionBoundary<OrderEvent> {
                events<OrderPlaced> {
                    taggedWithAnyOf(course, student)
                    taggedWithAnyOf(tenant)
                }
            }
        }
            .isInstanceOf(IllegalStateException::class.java)
            .hasMessageContaining("already matches any one of")
            .hasMessageContaining("put them in a single taggedWithAnyOf(..) call")
            .hasMessageContaining("DecisionBoundary.anyOf(..)")
    }
}

private fun <E : Any> simpleNameConverterOf(): org.occurrent.application.converter.CloudEventConverter<E> =
    object : org.occurrent.application.converter.CloudEventConverter<E> {
        override fun toCloudEvent(domainEvent: E): io.cloudevents.CloudEvent = throw UnsupportedOperationException()
        override fun toDomainEvent(cloudEvent: io.cloudevents.CloudEvent): E = throw UnsupportedOperationException()
        override fun getCloudEventType(type: Class<out E>): String = type.simpleName
    }
