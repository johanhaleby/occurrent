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

import org.occurrent.eventstore.api.dcb.Tag
import kotlin.reflect.KClass

/**
 * Marks the receivers of [decisionBoundary], so a call inside an `events { }` block can't reach the outer builder.
 */
@DslMarker
annotation class DecisionBoundaryDsl

/**
 * A [DecisionBoundary] built from event classes and tags. Each call in [block] adds one alternative, and an event is
 * read when any alternative matches it.
 *
 * ```
 * decisionBoundary<DomainEvent> {
 *     events<StudentEnrolledInCourse, StudentUnenrolledFromCourse> { taggedWithAnyOf(course, student) }
 *     events<CourseDefined, CourseCancelled> { taggedWith(course) }
 *     taggedWith(student)
 * }
 * ```
 *
 * A block that adds nothing is refused. Use [DecisionBoundary.all] to read every event.
 *
 * @param E the domain event type
 */
fun <E : Any> decisionBoundary(block: DecisionBoundaryBuilder<E>.() -> Unit): DecisionBoundary<E> =
    DecisionBoundaryBuilder<E>().apply(block).build()

/**
 * The receiver of [decisionBoundary]. Each call adds one [EventSelector].
 *
 * @param E the domain event type
 */
@DecisionBoundaryDsl
class DecisionBoundaryBuilder<E : Any> internal constructor() {
    private val selectors = mutableListOf<EventSelector<E>>()

    /**
     * Adds an alternative matching events whose class is any of the supplied classes, or any of the concrete types a
     * sealed type or an enum among them expands into. [block] narrows it by tags.
     */
    fun events(first: Class<out E>, vararg rest: Class<out E>, block: EventSelectorBuilder<E>.() -> Unit = {}) {
        selectors += EventSelectorBuilder(DecisionBoundary.events<E>(first, *rest)).apply(block).selector
    }

    /** [KClass] form of [events]. */
    fun events(first: KClass<out E>, vararg rest: KClass<out E>, block: EventSelectorBuilder<E>.() -> Unit = {}) =
        events(first.java, *rest.map { it.java }.toTypedArray(), block = block)

    /** Adds an alternative matching events of type [E1]. [block] narrows it by tags. */
    inline fun <reified E1 : E> events(noinline block: EventSelectorBuilder<E>.() -> Unit = {}) =
        events(E1::class.java, block = block)

    /**
     * Adds an alternative matching events of type [E1] or [E2]. [block] narrows it by tags.
     *
     * The `@JvmName` only tells the JVM signature apart from the other reified overloads. Kotlin callers write
     * `events<A, B>()`.
     */
    @JvmName("events2")
    inline fun <reified E1 : E, reified E2 : E> events(noinline block: EventSelectorBuilder<E>.() -> Unit = {}) =
        events(E1::class.java, E2::class.java, block = block)

    /** Adds an alternative matching events of type [E1], [E2] or [E3]. [block] narrows it by tags. */
    @JvmName("events3")
    inline fun <reified E1 : E, reified E2 : E, reified E3 : E> events(noinline block: EventSelectorBuilder<E>.() -> Unit = {}) =
        events(E1::class.java, E2::class.java, E3::class.java, block = block)

    /** Adds an alternative matching events of any type that have all the supplied tags. */
    fun taggedWith(first: Tag, vararg rest: Tag) {
        selectors += DecisionBoundary.taggedWith<E>(first, *rest)
    }

    /** Adds an alternative matching events of any type that have any one of the supplied tags. */
    fun taggedWithAnyOf(first: Tag, vararg rest: Tag) {
        selectors += DecisionBoundary.taggedWithAnyOf<E>(first, *rest)
    }

    internal fun build(): DecisionBoundary<E> = when (selectors.size) {
        0 -> throw IllegalArgumentException("decisionBoundary { } needs at least one events(..), taggedWith(..) or taggedWithAnyOf(..). To read every event, use DecisionBoundary.all().")
        1 -> selectors.single()
        else -> DecisionBoundary.anyOf(selectors)
    }
}

/**
 * The receiver of an `events { }` block, which narrows that alternative by tags.
 *
 * @param E the domain event type
 */
@DecisionBoundaryDsl
class EventSelectorBuilder<E : Any> internal constructor(selector: EventSelector<E>) {
    internal var selector: EventSelector<E> = selector
        private set

    /** Requires all the supplied tags as well. */
    fun taggedWith(first: Tag, vararg rest: Tag) {
        selector = selector.taggedWith(first, *rest)
    }

    /**
     * Requires any one of the supplied tags as well. An alternative has one such group, so a second call is refused
     * with an [IllegalStateException].
     */
    fun taggedWithAnyOf(first: Tag, vararg rest: Tag) {
        selector = selector.taggedWithAnyOf(first, *rest)
    }
}
