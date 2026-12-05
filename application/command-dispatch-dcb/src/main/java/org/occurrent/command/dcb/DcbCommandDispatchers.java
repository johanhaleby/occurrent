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

package org.occurrent.command.dcb;

import org.occurrent.application.service.blocking.dcb.DcbApplicationService;
import org.occurrent.application.service.blocking.dcb.DcbExecuteOptions;
import org.occurrent.application.service.dcb.TagGenerator;
import org.occurrent.command.CommandDispatcher;
import org.occurrent.command.internal.CommandGrouping;
import org.occurrent.dsl.dcb.DcbDecider;
import org.occurrent.dsl.dcb.blocking.DcbDeciderApplicationService;
import org.occurrent.eventstore.api.dcb.DcbCriteria;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Ready-made {@link CommandDispatcher}s, the DCB twin of {@code org.occurrent.command.CommandDispatchers}. A {@link DcbDecider}
 * already carries its own {@code DecisionBoundary} read boundary and {@code TagGenerator}, so unlike the stream-based
 * {@code CommandDispatchers.decider(...)} there is no separate stream id resolver to supply.
 */
public final class DcbCommandDispatchers {

    private DcbCommandDispatchers() {
    }

    /**
     * A dispatcher that runs a command through {@code dcbDecider} via {@code applicationService}. The decider
     * re-reads the boundary it derives from the command before deciding, so a decider whose rules are idempotent
     * turns a duplicated or stale command into no new events. At-least-once dispatch is therefore safe only to the
     * extent the decider's own rules make it so.
     * <p>
     * {@link CommandDispatcher#dispatchAll(List)} folds a run of <i>consecutive</i> commands resolving to the same
     * {@link DcbCriteria} into a single {@code execute}, so a reaction issuing three commands inside one boundary is
     * one append rather than three. The decider sees them in order and each one decides against what the ones before
     * it decided. Only consecutive commands fold, so commands for boundary A, then boundary B, then boundary A again
     * stay three appends, because the two boundary A commands are not next to each other.
     * <p>
     * Unlike the stream twin, the boundary is derived from the command by the decider rather than by a resolver, so a
     * command this decider does not recognise fails the whole batch before anything is appended. Each command's
     * boundary is derived exactly once, when the batch is grouped, and the run is then executed under the boundary
     * that grouped it.
     * <p>
     * Boundaries are compared by value, as the {@link DcbCriteria} that {@code applicationService} resolves them to with
     * {@link DcbDeciderApplicationService#criteriaFor(Object, DcbDecider)}. One built from the same criteria in a
     * different order counts as a different boundary, which costs an extra append and never merges two that differ.
     *
     * @param applicationService the DCB decider-backed application service to execute against
     * @param dcbDecider         the decider handling the commands, including its read boundary and tags
     * @param <C>                the command type
     * @param <E>                the event type of the application service and decider
     */
    public static <C, E> CommandDispatcher<C> decider(DcbDeciderApplicationService<E> applicationService,
                                                      DcbDecider<C, ?, E> dcbDecider) {
        requireNonNull(applicationService, "applicationService cannot be null");
        requireNonNull(dcbDecider, "dcbDecider cannot be null");
        return new CommandDispatcher<>() {
            @Override
            public void dispatch(C command) {
                requireNonNull(command, "command cannot be null");
                applicationService.execute(command, dcbDecider);
            }

            @Override
            public void dispatchAll(List<C> commands) {
                CommandGrouping.forEachRun(commands, command -> applicationService.criteriaFor(command, dcbDecider),
                        (criteria, group) -> applicationService.execute(criteria, group, dcbDecider));
            }
        };
    }

    /**
     * A dispatcher for commands that carry their own handling logic, the DCB twin of
     * {@code CommandDispatchers.invocation(...)}. Each {@link DcbInvocation} names a read boundary and a domain
     * function, and this runs that function through {@code applicationService} inside that boundary.
     * <p>
     * This is the one dispatcher that does not fold a batch. {@link CommandDispatcher#dispatchAll(List)} is left at its
     * default here, because invocations sharing a {@link DcbCriteria} may carry different {@link TagGenerator}s and one
     * append can only be tagged one way. {@link #decider} has no such problem, since a {@link DcbDecider} carries one
     * tag generator for every command it handles.
     *
     * @param applicationService the DCB application service to execute each invocation's decision against
     * @param <E>                the event type of the write model
     */
    public static <E> CommandDispatcher<DcbInvocation<E>> invocation(DcbApplicationService<E> applicationService) {
        requireNonNull(applicationService, "applicationService cannot be null");
        return invocation -> {
            requireNonNull(invocation, "invocation cannot be null");
            TagGenerator<E> tagGenerator = invocation.tagGenerator();
            DcbExecuteOptions<E> options = tagGenerator == null
                    ? DcbExecuteOptions.empty()
                    : DcbExecuteOptions.<E>options().tagGenerator(tagGenerator);
            applicationService.execute(invocation.criteria(), options, invocation.decision());
        };
    }
}
