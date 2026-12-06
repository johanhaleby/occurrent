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
import org.junit.jupiter.api.DisplayNameGeneration
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores
import org.junit.jupiter.api.Test
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter
import org.occurrent.dsl.decider.Decider
import org.occurrent.dsl.decider.decider
import org.occurrent.eventstore.api.dcb.DcbCriteria
import org.occurrent.eventstore.api.dcb.Tag

@DisplayNameGeneration(ReplaceUnderscores::class)
@Suppress("DEPRECATION")
class DcbDeciderPositionalLambdaTest {

    sealed interface PCmd { val id: String }
    data class PDo(override val id: String) : PCmd
    sealed interface PEvt { val id: String }
    data class PDone(override val id: String) : PEvt

    private val expected = DcbCriteria.tags(Tag.of("p", "x"))

    private fun plain(): Decider<PCmd, Boolean, PEvt> =
        decider(false, { c: PCmd, _: Boolean -> listOf(PDone(c.id)) }, { _: Boolean, _: PEvt -> true })

    // ---- criteria forms ----

    @Test
    fun criteria_dcbDecider_with_decider_positional() {
        val d = dcbDecider(plain(), { c -> DcbCriteria.tags(Tag.of("p", c.id)) }, { e -> setOf(Tag.of("p", e.id)) })
        assertThat(d.criteria().apply(PDo("x"))).isEqualTo(expected)
    }

    @Test
    fun criteria_dcbDecider_from_parts_positional_without_isTerminal() {
        val d = dcbDecider(
            false,
            { c: PCmd, _: Boolean -> listOf(PDone(c.id)) },
            { _: Boolean, _: PEvt -> true },
            { c -> DcbCriteria.tags(Tag.of("p", c.id)) },
            { e -> setOf(Tag.of("p", e.id)) })
        assertThat(d.criteria().apply(PDo("x"))).isEqualTo(expected)
    }

    @Test
    fun criteria_dcbDecider_from_parts_positional_with_isTerminal() {
        val d = dcbDecider(
            false,
            { c: PCmd, _: Boolean -> listOf(PDone(c.id)) },
            { _: Boolean, _: PEvt -> true },
            { c -> DcbCriteria.tags(Tag.of("p", c.id)) },
            { e -> setOf(Tag.of("p", e.id)) },
            { s -> s })
        assertThat(d.criteria().apply(PDo("x"))).isEqualTo(expected)
    }

    @Test
    fun criteria_toDcb_positional() {
        val d = plain().toDcb({ c -> DcbCriteria.tags(Tag.of("p", c.id)) }, { e -> setOf(Tag.of("p", e.id)) })
        assertThat(d.criteria().apply(PDo("x"))).isEqualTo(expected)
    }

    // ---- boundary forms ----

    private val typeGetter = CloudEventTypeGetter<PEvt> { type -> type.simpleName }
    private val expectedBoundary = DcbCriteria.type("PDone").tags(Tag.of("p", "x"))
    private val classBasedBoundary = { _: PCmd -> decisionBoundary<PEvt> { events<PDone> { taggedWith(Tag.of("p", "x")) } } }

    private fun DcbDecider<PCmd, *, PEvt>.resolvedBoundary(): DcbCriteria =
        boundary().apply(PDo("x"))!!.toCriteria(typeGetter)

    @Test
    fun dcbDeciderWithBoundary_over_a_decider_accepts_positional_lambdas() {
        val d = dcbDeciderWithBoundary(plain(), classBasedBoundary, { e -> setOf(Tag.of("p", e.id)) })
        assertThat(d.resolvedBoundary()).isEqualTo(expectedBoundary)
    }

    @Test
    fun dcbDeciderWithBoundary_from_parts_accepts_positional_lambdas_without_isTerminal() {
        val d = dcbDeciderWithBoundary(
            false,
            { c: PCmd, _: Boolean -> listOf(PDone(c.id)) },
            { _: Boolean, _: PEvt -> true },
            classBasedBoundary,
            { e -> setOf(Tag.of("p", e.id)) })
        assertThat(d.resolvedBoundary()).isEqualTo(expectedBoundary)
    }

    @Test
    fun dcbDeciderWithBoundary_from_parts_accepts_positional_lambdas_with_isTerminal() {
        val d = dcbDeciderWithBoundary(
            false,
            { c: PCmd, _: Boolean -> listOf(PDone(c.id)) },
            { _: Boolean, _: PEvt -> true },
            classBasedBoundary,
            { e -> setOf(Tag.of("p", e.id)) },
            { s -> s })
        assertThat(d.resolvedBoundary()).isEqualTo(expectedBoundary)
    }

    @Test
    fun toDcbWithBoundary_accepts_positional_lambdas() {
        val d = plain().toDcbWithBoundary(classBasedBoundary, { e -> setOf(Tag.of("p", e.id)) })
        assertThat(d.resolvedBoundary()).isEqualTo(expectedBoundary)
    }

    @Test
    fun dcbDeciderWithBoundary_accepts_a_boundary_built_from_event_classes_directly() {
        val d = dcbDeciderWithBoundary(plain(), { _: PCmd -> DecisionBoundary.events<PEvt>(PDone::class.java) }, { e -> setOf(Tag.of("p", e.id)) })
        assertThat(d.resolvedBoundary()).isEqualTo(DcbCriteria.type("PDone"))
    }
}
