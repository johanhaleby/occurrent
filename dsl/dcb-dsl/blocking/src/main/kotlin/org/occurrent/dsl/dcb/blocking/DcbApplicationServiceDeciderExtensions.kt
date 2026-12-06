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

package org.occurrent.dsl.dcb.blocking

import org.occurrent.application.converter.typemapper.CloudEventTypeGetter
import org.occurrent.application.service.blocking.dcb.DcbApplicationService
import org.occurrent.application.service.blocking.dcb.DcbExecuteOptions
import org.occurrent.application.service.dcb.TagGenerator
import org.occurrent.dsl.dcb.DcbDecider
import org.occurrent.dsl.decider.Decider
import org.occurrent.dsl.decider.adaptEvents
import org.occurrent.eventstore.api.dcb.DcbAppendResult
import org.occurrent.eventstore.api.dcb.DcbCriteria
import java.util.concurrent.atomic.AtomicReference

// A DcbDecider carries both the read boundary (derived from the command) and the tags for the events it emits, so the
// caller no longer passes a separate DcbCriteria. The decider's event type may be a subtype of the service event type
// [E]. These overloads widen it with `adaptEvents` and route the decider's tags through DcbExecuteOptions so they take
// precedence over any global TagGenerator on the service.

/**
 * Resolve the read boundary for [commands] from [dcbDecider]. The boundary comes from the command, and every command in
 * one execute must resolve to the same boundary because they are appended atomically under one condition. The boundary
 * is taken from the first command and the rest must match it. An unrecognized command, meaning no decider recognizes
 * it, is a programming error and throws [IllegalArgumentException] rather than being treated as a no-op, and a batch
 * that mixes a recognized and an unrecognized command throws that same unrecognized-command error rather than the
 * boundary-mismatch one, so the message points at the actual cause.
 *
 * A boundary that names event classes throws [IllegalStateException] here, since this has no application service to
 * turn a class into a CloudEvent type. A Kotlin module compiled against 0.34.0 still calls this from its inlined
 * `execute` bodies, so it has to be rebuilt before it gets a decider with such a boundary.
 */
@PublishedApi
// Bodies inlined by callers compiled against an earlier version call this, so its JVM signature must not change.
// It can't reach the application service, so a boundary that names event classes throws here
@Suppress("DEPRECATION")
internal fun <C : Any, E : Any> dcbCriteriaFor(commands: List<C>, dcbDecider: DcbDecider<C, *, E>): DcbCriteria =
    dcbDecider.criteriaFor(commands)

/**
 * Resolve the read boundary for [commands] from [dcbDecider] the way [dcbCriteriaFor] does, turning each event class the
 * boundary names into a CloudEvent type with [DcbApplicationService.getCloudEventType] of this application service.
 */
@PublishedApi
internal fun <C : Any, SubE : E, E : Any> DcbApplicationService<E>.decisionCriteriaFor(commands: List<C>, dcbDecider: DcbDecider<C, *, SubE>): DcbCriteria =
    dcbDecider.criteriaFor(commands, CloudEventTypeGetter<SubE> { type -> getCloudEventType(type) })

/**
 * Execute a decider command. The [dcbDecider] carries the DCB decision boundary and the tags for the events it emits.
 *
 * Returns the [DcbAppendResult], or `null` when the decider produced no new events (a no-op command). This is the
 * Kotlin-idiomatic counterpart to the Java [DcbApplicationService.execute] which returns `Optional<DcbAppendResult>`.
 * Throws [IllegalArgumentException] when [command] is not recognized by [dcbDecider].
 */
inline fun <C : Any, S, reified SubE : E, E : Any> DcbApplicationService<E>.execute(
    command: C,
    dcbDecider: DcbDecider<C, S, SubE>
): DcbAppendResult? = execute(listOf(command), dcbDecider)

/**
 * Execute decider commands in order. The [dcbDecider] carries the DCB decision boundary and the tags for the events it
 * emits.
 *
 * Returns the [DcbAppendResult], or `null` when the decider produced no new events. Throws [IllegalArgumentException]
 * when any of [commands] is not recognized by [dcbDecider].
 */
inline fun <C : Any, S, reified SubE : E, E : Any> DcbApplicationService<E>.execute(
    commands: List<C>,
    dcbDecider: DcbDecider<C, S, SubE>
): DcbAppendResult? {
    val criteria = decisionCriteriaFor(commands, dcbDecider)
    val widened: Decider<C, S, E> = dcbDecider.decider().adaptEvents()
    val tags = TagGenerator<E> { event -> if (event is SubE) dcbDecider.tags().tags(event) else emptySet() }
    val options = DcbExecuteOptions.options<E>().tagGenerator(tags)
    return execute(criteria, options) { events: List<E> ->
        widened.decideOnEventsAndReturnEvents(events, commands)
    }.orElse(null)
}

/**
 * Execute a command and return the folded state plus the new events decided by [dcbDecider]. Throws
 * [IllegalArgumentException] when [command] is not recognized by [dcbDecider].
 */
inline fun <C : Any, S, reified SubE : E, E : Any> DcbApplicationService<E>.executeAndReturnDecision(
    command: C,
    dcbDecider: DcbDecider<C, S, SubE>
): Decider.Decision<S, E> = executeAndReturnDecision(listOf(command), dcbDecider)

/**
 * Execute commands and return the folded state plus the new events decided by [dcbDecider]. Throws
 * [IllegalArgumentException] when any of [commands] is not recognized by [dcbDecider].
 */
inline fun <C : Any, S, reified SubE : E, E : Any> DcbApplicationService<E>.executeAndReturnDecision(
    commands: List<C>,
    dcbDecider: DcbDecider<C, S, SubE>
): Decider.Decision<S, E> {
    val widened: Decider<C, S, E> = dcbDecider.decider().adaptEvents()
    val tags = TagGenerator<E> { event -> if (event is SubE) dcbDecider.tags().tags(event) else emptySet() }
    return decideAndAppend(commands, DcbDecider.fromBoundary(widened, dcbDecider.boundary(), tags), refuseNullState = false)
}

/**
 * Decide [commands] with [dcbDecider] and append the new events. When [refuseNullState] is set, a null state after the
 * last command throws [NullPointerException] before anything is appended.
 */
@PublishedApi
// Not inline, so the public inline functions keep only the widening that needs the reified event type, and a fix here
// reaches callers without a recompile
internal fun <C : Any, S, E : Any> DcbApplicationService<E>.decideAndAppend(commands: List<C>, dcbDecider: DcbDecider<C, S, E>, refuseNullState: Boolean): Decider.Decision<S, E> {
    val criteria = decisionCriteriaFor(commands, dcbDecider)
    val options = DcbExecuteOptions.options<E>().tagGenerator(dcbDecider.tags())
    val decision = AtomicReference<Decider.Decision<S, E>>()
    execute(criteria, options) { events: List<E> ->
        val result = dcbDecider.decider().decideOnEvents(events, commands)
        // Refused inside the decide function, which runs before the append, so a rejected command is never committed
        if (refuseNullState && result.state == null) {
            throw NullPointerException("The decider produced a null state, but executeAndReturnState cannot return null. Use executeAndReturnDecision for a nullable state.")
        }
        decision.set(result)
        result.events
    }
    return decision.get()
}

/**
 * Execute a command and return the folded state after the decision.
 *
 * The state is bound to a non-null type. A decider that folds to null, such as one written in Java with a non-null
 * state type, is refused with a [NullPointerException] before anything is appended. A decider whose folded state can be
 * null should use [executeAndReturnDecision] and read its state instead.
 */
inline fun <C : Any, S : Any, reified SubE : E, E : Any> DcbApplicationService<E>.executeAndReturnState(command: C, dcbDecider: DcbDecider<C, S, SubE>): S =
    executeAndReturnState(listOf(command), dcbDecider)

/**
 * Execute commands and return the folded state after the decision. The commands are decided as one unit and appended
 * once, so only the state after the last command is checked. If that state is null, nothing is appended, not even the
 * events the earlier commands decided. See the single-command overload.
 */
inline fun <C : Any, S : Any, reified SubE : E, E : Any> DcbApplicationService<E>.executeAndReturnState(commands: List<C>, dcbDecider: DcbDecider<C, S, SubE>): S {
    val widened: Decider<C, S, E> = dcbDecider.decider().adaptEvents()
    val tags = TagGenerator<E> { event -> if (event is SubE) dcbDecider.tags().tags(event) else emptySet() }
    return decideAndAppend(commands, DcbDecider.fromBoundary(widened, dcbDecider.boundary(), tags), refuseNullState = true).state
}

/**
 * Execute a command and return the new events decided by [dcbDecider].
 */
inline fun <C : Any, S, reified SubE : E, E : Any> DcbApplicationService<E>.executeAndReturnEvents(command: C, dcbDecider: DcbDecider<C, S, SubE>): List<E> =
    executeAndReturnDecision(command, dcbDecider).events

/**
 * Execute commands and return the new events decided by [dcbDecider].
 */
inline fun <C : Any, S, reified SubE : E, E : Any> DcbApplicationService<E>.executeAndReturnEvents(commands: List<C>, dcbDecider: DcbDecider<C, S, SubE>): List<E> =
    executeAndReturnDecision(commands, dcbDecider).events
