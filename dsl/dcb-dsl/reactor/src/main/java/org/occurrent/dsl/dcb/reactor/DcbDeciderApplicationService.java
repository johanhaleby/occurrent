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

package org.occurrent.dsl.dcb.reactor;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.service.reactor.dcb.DcbApplicationService;
import org.occurrent.application.service.reactor.dcb.DcbExecuteOptions;
import org.occurrent.dsl.dcb.DcbDecider;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A thin facade over a reactive {@link DcbApplicationService} that runs a {@link DcbDecider}, the Java counterpart to
 * the Kotlin {@code execute(command, dcbDecider)} extension in the reactor
 * {@code DcbApplicationServiceDeciderExtensions.kt}. Construct it once around an existing DCB application service and
 * call {@link #execute} with a command and a decider.
 * <p>
 * The {@code DcbDecider} holds all three pieces DCB execution needs: the decision function, the
 * {@link org.occurrent.dsl.dcb.DecisionBoundary} read boundary derived from the command, and the
 * {@link org.occurrent.application.service.dcb.TagGenerator} for the events it writes. This facade resolves the boundary
 * to a {@link DcbCriteria} with {@link DcbApplicationService#getCloudEventType(Class)} of the wrapped application
 * service. The decision itself is synchronous, only the read and append are reactive.
 * <p>
 * The decider's event type must be the same as the application service's event type {@code E}. A feature decider whose
 * event type is narrower than {@code E} should first be widened with {@link DcbDecider#adapt(DcbDecider, Class, Class)}
 * (or combined with {@link DcbDecider#compose}, which already yields a decider over {@code E}).
 */
@NullMarked
public final class DcbDeciderApplicationService<E> {

    private final DcbApplicationService<E> applicationService;

    public DcbDeciderApplicationService(DcbApplicationService<E> applicationService) {
        this.applicationService = Objects.requireNonNull(applicationService, "applicationService cannot be null");
    }

    /**
     * Execute a single command using {@code dcbDecider}. Emits the {@link DcbAppendResult}, or completes empty when the
     * decider produced no new events. Fails with {@link IllegalArgumentException} when the command is not recognized.
     */
    public <C, S extends @Nullable Object> Mono<DcbAppendResult> execute(C command, DcbDecider<C, S, E> dcbDecider) {
        return execute(List.of(command), dcbDecider);
    }

    /**
     * Execute {@code commands} in order using {@code dcbDecider}. All commands must resolve to the same read boundary
     * since they are appended atomically under one condition.
     */
    public <C, S extends @Nullable Object> Mono<DcbAppendResult> execute(List<C> commands, DcbDecider<C, S, E> dcbDecider) {
        // Deferred so boundary resolution (and the IllegalArgumentException it may throw) happens per subscription
        // rather than eagerly when the Mono is built.
        return Mono.defer(() -> execute(criteriaFor(commands, dcbDecider), commands, dcbDecider));
    }

    /**
     * Resolve the read boundary {@code dcbDecider} gives for {@code command} to a {@link DcbCriteria}, turning each
     * event class it names into a CloudEvent type with {@link DcbApplicationService#getCloudEventType(Class)} of the
     * wrapped application service. Throws {@link IllegalArgumentException} when the command is not recognized by the
     * decider.
     */
    public <C> DcbCriteria criteriaFor(C command, DcbDecider<C, ?, E> dcbDecider) {
        Objects.requireNonNull(dcbDecider, "dcbDecider cannot be null");
        return dcbDecider.criteriaFor(command, applicationService::getCloudEventType);
    }

    /**
     * Resolve the single read boundary {@code dcbDecider} gives for all of {@code commands}, the way
     * {@link #criteriaFor(Object, DcbDecider)} resolves one. Throws {@link IllegalArgumentException} when
     * {@code commands} is empty, when a command is not recognized by the decider, or when the commands resolve to
     * different boundaries.
     */
    public <C> DcbCriteria criteriaFor(List<C> commands, DcbDecider<C, ?, E> dcbDecider) {
        Objects.requireNonNull(dcbDecider, "dcbDecider cannot be null");
        return dcbDecider.criteriaFor(commands, applicationService::getCloudEventType);
    }

    /**
     * Execute {@code commands} in order under the boundary {@code criteria}, using {@code dcbDecider} to decide and tag
     * the new events. For a caller that has already resolved the boundary and would otherwise make the decider derive
     * it a second time.
     * <p>
     * {@code criteria} is expected to be the boundary {@link #criteriaFor(List, DcbDecider)} resolves for these commands. This is not
     * enforced here, unlike {@link #execute(List, DcbDecider)}, which derives the boundary itself and rejects a batch
     * whose commands disagree. Passing a boundary the commands do not resolve to reads the wrong events and appends
     * under the wrong condition, which can under-scope the DCB append condition without anything raising an error.
     * Prefer {@link #execute(List, DcbDecider)} unless the boundary came from {@code dcbDecider} for these same
     * commands.
     *
     * @param criteria   the read boundary to read under and append against
     * @param commands   the commands to execute in order
     * @param dcbDecider the decider that decides and tags the new events
     */
    public <C, S extends @Nullable Object> Mono<DcbAppendResult> execute(DcbCriteria criteria, List<C> commands, DcbDecider<C, S, E> dcbDecider) {
        // Deferred for the same reason as the overload above: the application service validates its arguments before it
        // returns a Mono, so without this the failure would surface when the Mono is built rather than per subscription.
        return Mono.defer(() -> {
            DcbExecuteOptions<E> options = DcbExecuteOptions.<E>options().tagGenerator(dcbDecider.tags());
            return applicationService.execute(criteria, options, events -> dcbDecider.decider().decideOnEventsAndReturnEvents(events, commands));
        });
    }

    /**
     * Execute a single command and emit the folded state plus the new events decided by {@code dcbDecider}.
     */
    public <C, S extends @Nullable Object> Mono<Decider.Decision<S, E>> executeAndReturnDecision(C command, DcbDecider<C, S, E> dcbDecider) {
        return executeAndReturnDecision(List.of(command), dcbDecider);
    }

    /**
     * Execute {@code commands} and emit the folded state plus the new events decided by {@code dcbDecider}.
     */
    public <C, S extends @Nullable Object> Mono<Decider.Decision<S, E>> executeAndReturnDecision(List<C> commands, DcbDecider<C, S, E> dcbDecider) {
        return doExecuteAndReturnDecision(commands, dcbDecider, false);
    }

    /**
     * Execute a single command and emit the folded state after the decision. The state type {@code S} may be nullable,
     * but a {@link Mono} cannot carry a null value, so a decider that folds to null is refused with a
     * {@link NullPointerException} before anything is appended. The blocking
     * {@code org.occurrent.dsl.dcb.blocking.DcbDeciderApplicationService} returns a null state instead. Use
     * {@link #executeAndReturnDecision} for a nullable state.
     */
    public <C, S extends @Nullable Object> Mono<@NonNull S> executeAndReturnState(C command, DcbDecider<C, S, E> dcbDecider) {
        return doExecuteAndReturnState(List.of(command), dcbDecider);
    }

    /**
     * Execute {@code commands} and emit the folded state after the decision. The commands are decided as one unit
     * and appended once, so only the state after the last command is checked. If that state is null, nothing is
     * appended, not even the events the earlier commands decided. See {@link #executeAndReturnState(Object, DcbDecider)}.
     */
    public <C, S extends @Nullable Object> Mono<@NonNull S> executeAndReturnState(List<C> commands, DcbDecider<C, S, E> dcbDecider) {
        return doExecuteAndReturnState(commands, dcbDecider);
    }

    private <C, S extends @Nullable Object> Mono<@NonNull S> doExecuteAndReturnState(List<C> commands, DcbDecider<C, S, E> dcbDecider) {
        return doExecuteAndReturnDecision(commands, dcbDecider, true).map(Decider.Decision::state);
    }

    // A Mono cannot carry null, so a null folded state fails fast with guidance instead of a bare NPE from Reactor.
    private static <S, E> S requireNonNullState(Decider.Decision<S, E> decision) {
        return Objects.requireNonNull(decision.state(), "The decider produced a null state, but a Mono cannot carry null. Use executeAndReturnDecision for a nullable state.");
    }

    private <C, S extends @Nullable Object> Mono<Decider.Decision<S, E>> doExecuteAndReturnDecision(List<C> commands, DcbDecider<C, S, E> dcbDecider, boolean refuseNullState) {
        // Deferred so the AtomicReference is created per subscription. A shared reference would let concurrent or
        // repeat subscribers see each other's decision.
        return Mono.defer(() -> {
            DcbCriteria criteria = criteriaFor(commands, dcbDecider);
            DcbExecuteOptions<E> options = DcbExecuteOptions.<E>options().tagGenerator(dcbDecider.tags());
            AtomicReference<Decider.Decision<S, E>> decision = new AtomicReference<>();
            return applicationService.execute(criteria, options, events -> {
                Decider.Decision<S, E> result = dcbDecider.decider().decideOnEvents(events, commands);
                // The decision is known before this function returns, which is before the application service
                // appends anything, so refusing a null state here (rather than after the append) keeps a rejected
                // command from ever being committed.
                if (refuseNullState) {
                    requireNonNullState(result);
                }
                decision.set(result);
                return result.events();
            }).then(Mono.fromCallable(() -> Objects.requireNonNull(decision.get(), "The decider produced no decision")));
        });
    }

    /**
     * Execute a single command and emit the new events decided by {@code dcbDecider}.
     */
    public <C, S extends @Nullable Object> Mono<List<E>> executeAndReturnEvents(C command, DcbDecider<C, S, E> dcbDecider) {
        return executeAndReturnDecision(command, dcbDecider).map(Decider.Decision::events);
    }

    /**
     * Execute {@code commands} and emit the new events decided by {@code dcbDecider}.
     */
    public <C, S extends @Nullable Object> Mono<List<E>> executeAndReturnEvents(List<C> commands, DcbDecider<C, S, E> dcbDecider) {
        return executeAndReturnDecision(commands, dcbDecider).map(Decider.Decision::events);
    }
}
