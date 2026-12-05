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

import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter;
import org.occurrent.application.service.dcb.TagGenerator;
import org.occurrent.dsl.decider.CompositeState;
import org.occurrent.dsl.decider.Decider;
import org.occurrent.eventstore.api.dcb.DcbCriteria;

import java.util.*;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * A {@link Decider} paired with the two things DCB execution needs from it: the {@link DecisionBoundary} read boundary
 * for a command, and a {@link TagGenerator} for the events it writes. This keeps a feature's read boundary and write
 * tags next to its decision logic rather than in whatever application service wires it to the store.
 * <p>
 * A boundary can name event classes, as {@link DecisionBoundary#events(Class, Class[])} does, or wrap a
 * {@link DcbCriteria} written by hand, which is what {@link #from} does with the function it gets. The application
 * service that runs the decider turns the boundary into a {@link DcbCriteria} with
 * {@link #criteriaFor(Object, CloudEventTypeGetter)}, passing the type getter of its own converter, so the decider
 * doesn't need a converter.
 * <p>
 * Like {@link Decider}, it widens with {@link #adapt} and combines with {@link #compose}. Composing combines the
 * children's boundaries with {@link DecisionBoundary#anyOf} over the commands they recognize, and combines the tags
 * from whichever child recognizes each event.
 *
 * @param decider  the decision logic: what to do for a command given the current state, and how to fold events into state
 * @param boundary returns the DCB read boundary for a command, or {@code null} if this decider does not apply to that
 *                 command
 * @param tags     returns the DCB tags for an event this decider emits, or an empty set for an event it does not
 *                 recognize
 * @param <C>      the command type
 * @param <S>      the state type
 * @param <E>      the event type
 */
public record DcbDecider<C, S extends @Nullable Object, E>(
        Decider<C, S, E> decider,
        Function<C, @Nullable DecisionBoundary<E>> boundary,
        TagGenerator<E> tags
) {

    public DcbDecider {
        Objects.requireNonNull(decider, "decider cannot be null");
        Objects.requireNonNull(boundary, "boundary cannot be null");
        Objects.requireNonNull(tags, "tags cannot be null");
        boundary = BoundaryFunction.of(boundary);
    }

    /**
     * Creates a {@code DcbDecider} whose boundary is the {@link DcbCriteria} that {@code criteria} returns, each one
     * wrapped with {@link DecisionBoundary#of(DcbCriteria)}. The application service reads, appends and keys snapshots
     * with exactly the {@link DcbCriteria} that {@code criteria} returns, and {@link #criteria()} returns
     * {@code criteria} itself.
     * <p>
     * {@code criteria} and {@code decider} are expected to agree on which commands they recognize: whenever
     * {@code decider} produces events for a command, {@code criteria} should return a non-null boundary for that same
     * command. This is not enforced here. Building both from a shared command type check, as {@link #adapt} does,
     * keeps them in sync automatically. A hand-built pair that disagrees can under-scope the DCB append condition
     * without either the decider or the criteria function raising an error.
     *
     * @see #fromBoundary(Decider, Function, TagGenerator)
     */
    public static <C, S extends @Nullable Object, E> DcbDecider<C, S, E> from(Decider<C, S, E> decider, Function<C, @Nullable DcbCriteria> criteria, TagGenerator<E> tags) {
        Objects.requireNonNull(criteria, "criteria cannot be null");
        return new DcbDecider<>(decider, new BoundaryFunction<>(criteria, true), tags);
    }

    /**
     * Creates a {@code DcbDecider} whose {@code boundary} returns a {@link DecisionBoundary} for a command, or
     * {@code null} for a command the decider doesn't recognize. The function may return a boundary of a subtype of
     * {@code E}, such as {@code DecisionBoundary.events(StudentEnrolled.class, StudentDropped.class)}, whose type Java
     * infers from the classes.
     * <p>
     * {@code boundary} and {@code decider} are expected to agree on which commands they recognize, the same way as
     * for {@link #from}.
     * <p>
     * A boundary that names event classes runs on the blocking application services only. A reactor service throws
     * {@link IllegalStateException} for it, so a decider that a reactor service runs keeps {@link #from}.
     * <p>
     * The converter's {@code getCloudEventType} must return the type string the converter writes for every class the
     * boundary names, because the store filters by type before it converts. The two-argument
     * {@code GenericCloudEventConverter} returns the simple class name, so a converter that writes another type string
     * needs the three-argument constructor.
     */
    public static <C, S extends @Nullable Object, E> DcbDecider<C, S, E> fromBoundary(Decider<C, S, E> decider, Function<C, ? extends @Nullable DecisionBoundary<? extends E>> boundary, TagGenerator<E> tags) {
        Objects.requireNonNull(boundary, "boundary cannot be null");
        return new DcbDecider<>(decider, new BoundaryFunction<>(boundary, false), tags);
    }

    /**
     * Builds a {@code DcbDecider} directly from decision parts plus its DCB {@code criteria} and {@code tags}, without
     * naming an intermediate {@link Decider}. The boundary is built the way {@link #from} builds it. Never terminal,
     * see {@link #create(Object, BiFunction, BiFunction, Function, TagGenerator, Predicate)} to also supply an
     * {@code isTerminal} predicate.
     */
    public static <C, S extends @Nullable Object, E> DcbDecider<C, S, E> create(
            S initialState, BiFunction<C, S, List<E>> decide, BiFunction<S, E, S> evolve,
            Function<C, @Nullable DcbCriteria> criteria, TagGenerator<E> tags) {
        return from(Decider.create(initialState, decide, evolve), criteria, tags);
    }

    /**
     * Like {@link #create(Object, BiFunction, BiFunction, Function, TagGenerator)} but also supplies an
     * {@code isTerminal} predicate for the built decider.
     */
    public static <C, S extends @Nullable Object, E> DcbDecider<C, S, E> create(
            S initialState, BiFunction<C, S, List<E>> decide, BiFunction<S, E, S> evolve,
            Function<C, @Nullable DcbCriteria> criteria, TagGenerator<E> tags, Predicate<S> isTerminal) {
        return from(Decider.create(initialState, decide, evolve, isTerminal), criteria, tags);
    }

    /**
     * Builds a {@code DcbDecider} directly from decision parts plus its {@code boundary} and {@code tags}, without
     * naming an intermediate {@link Decider}. The boundary is built the way {@link #fromBoundary} builds it. Never
     * terminal, see {@link #createWithBoundary(Object, BiFunction, BiFunction, Function, TagGenerator, Predicate)} to
     * also supply an {@code isTerminal} predicate.
     * <p>
     * A boundary that names event classes runs on the blocking application services only. A reactor service throws
     * {@link IllegalStateException} for it, so a decider that a reactor service runs keeps {@link #create}.
     * <p>
     * The converter's {@code getCloudEventType} must return the type string the converter writes for every class the
     * boundary names, because the store filters by type before it converts. The two-argument
     * {@code GenericCloudEventConverter} returns the simple class name, so a converter that writes another type string
     * needs the three-argument constructor.
     */
    public static <C, S extends @Nullable Object, E> DcbDecider<C, S, E> createWithBoundary(
            S initialState, BiFunction<C, S, List<E>> decide, BiFunction<S, E, S> evolve,
            Function<C, ? extends @Nullable DecisionBoundary<? extends E>> boundary, TagGenerator<E> tags) {
        return fromBoundary(Decider.create(initialState, decide, evolve), boundary, tags);
    }

    /**
     * Like {@link #createWithBoundary(Object, BiFunction, BiFunction, Function, TagGenerator)} but also supplies an
     * {@code isTerminal} predicate for the built decider. A boundary that names event classes runs on the blocking
     * application services only, see {@link #createWithBoundary(Object, BiFunction, BiFunction, Function, TagGenerator)}.
     * <p>
     * The converter's {@code getCloudEventType} must return the type string the converter writes for every class the
     * boundary names, because the store filters by type before it converts. The two-argument
     * {@code GenericCloudEventConverter} returns the simple class name, so a converter that writes another type string
     * needs the three-argument constructor.
     */
    public static <C, S extends @Nullable Object, E> DcbDecider<C, S, E> createWithBoundary(
            S initialState, BiFunction<C, S, List<E>> decide, BiFunction<S, E, S> evolve,
            Function<C, ? extends @Nullable DecisionBoundary<? extends E>> boundary, TagGenerator<E> tags, Predicate<S> isTerminal) {
        return fromBoundary(Decider.create(initialState, decide, evolve, isTerminal), boundary, tags);
    }

    /**
     * Widen a {@code DcbDecider} so it can be used where a decider over broader command and event types is expected,
     * mirroring {@link Decider#adapt(Decider, Class, Class)}. The wrapped decider is widened the same way. The
     * {@code boundary} function is widened to return {@code null} for commands that are not {@code commandType}, and the
     * {@code tags} generator is widened to return an empty set for events that are not {@code eventType}, so a
     * composed boundary/tags computed over the broader types still correctly skips this decider for anything foreign to
     * it.
     *
     * @param d           the feature DcbDecider to widen
     * @param commandType the command type the decider understands
     * @param eventType   the event type the decider understands
     */
    public static <C, S extends @Nullable Object, E, SubC extends C, SubE extends E> DcbDecider<C, S, E> adapt(DcbDecider<SubC, S, SubE> d, Class<SubC> commandType, Class<SubE> eventType) {
        Objects.requireNonNull(d, "DcbDecider cannot be null");
        Objects.requireNonNull(commandType, "commandType cannot be null");
        Objects.requireNonNull(eventType, "eventType cannot be null");
        Decider<C, S, E> widenedDecider = Decider.adapt(d.decider(), commandType, eventType);
        Function<C, @Nullable DecisionBoundary<SubE>> widenedBoundary = c -> commandType.isInstance(c) ? d.boundary().apply(commandType.cast(c)) : null;
        TagGenerator<E> widenedTags = e -> eventType.isInstance(e) ? d.tags().tags(eventType.cast(e)) : Set.of();
        return fromBoundary(widenedDecider, widenedBoundary, widenedTags);
    }

    /**
     * Combine several DcbDeciders that already share the same command and event types into one, mirroring
     * {@link Decider#compose(Decider, Decider, Decider[])}. Use {@link #adapt} first to bring each feature decider onto
     * the common types. Requires at least two deciders; use {@link #compose(List)} when the count is only known at
     * runtime. It enforces the same two-decider minimum.
     * <p>
     * The combined {@code boundary} reads the union of the boundaries of the children that recognize the command: each
     * child is asked for its {@link DecisionBoundary}, children that return {@code null} (they do not recognize the
     * command) are skipped, and the remaining boundaries are combined with {@link DecisionBoundary#anyOf}. If no child
     * recognizes the command, the combined boundary is {@code null}. This matches {@link Decider#compose}, where a
     * command is offered to every child decider and adapted children silently ignore commands that are not their own,
     * so the resulting state only depends on the children that actually recognize it. The combined boundary gives
     * the same {@link DcbCriteria} as {@link DcbCriteria#anyOf} over the children's criteria, so children built with
     * {@link #from} give the same criteria as before they had a {@link DecisionBoundary}.
     * <p>
     * <b>{@code MatchAll} collapse:</b> {@link DcbCriteria#anyOf} collapses to {@link DcbCriteria.MatchAll} as soon as
     * any one of the boundaries being combined is itself {@code MatchAll}. So if any child that recognizes a command
     * reads the whole store, the composed criteria for that command silently becomes whole-store too, downgrading every
     * other child's scoped optimistic lock for that command to a whole-store lock. This is rarely what you want:
     * before composing, check whether a child's {@code boundary} function ever returns {@link DecisionBoundary#all()}
     * or a {@code MatchAll} criteria and, if so, whether that is intentional for the composed decider.
     * <p>
     * The combined {@code tags} is {@link TagGenerator#compose} over the children's tag generators, so an event is
     * tagged by whichever child recognizes it.
     * <p>
     * {@code boundary} and {@code decider} on each child are expected to agree on which commands they recognize, see
     * {@link #from}. {@code compose} does not enforce that agreement.
     */
    @SafeVarargs
    public static <C, E> DcbDecider<C, CompositeState, E> compose(DcbDecider<C, ?, E> first, DcbDecider<C, ?, E> second, DcbDecider<C, ?, E>... rest) {
        Objects.requireNonNull(first, "first cannot be null");
        Objects.requireNonNull(second, "second cannot be null");
        Objects.requireNonNull(rest, "rest cannot be null");
        List<DcbDecider<C, ?, E>> deciders = new ArrayList<>();
        deciders.add(first);
        deciders.add(second);
        Collections.addAll(deciders, rest);
        return compose(deciders);
    }

    /**
     * Like {@link #compose(DcbDecider, DcbDecider, DcbDecider[])} but takes the deciders as a list, for when the
     * number is not known at compile time. Requires at least two deciders.
     */
    public static <C, E> DcbDecider<C, CompositeState, E> compose(List<? extends DcbDecider<C, ?, E>> deciders) {
        Objects.requireNonNull(deciders, "deciders cannot be null");
        if (deciders.size() < 2) {
            throw new IllegalArgumentException("compose requires at least two deciders, got " + deciders.size());
        }

        List<Decider<C, ?, E>> childDeciders = new ArrayList<>();
        for (DcbDecider<C, ?, E> d : deciders) {
            Objects.requireNonNull(d, "deciders cannot contain null");
            childDeciders.add(d.decider());
        }
        Decider<C, CompositeState, E> composedDecider = Decider.compose(childDeciders);

        Function<C, @Nullable DecisionBoundary<E>> composedBoundary = command -> {
            List<DecisionBoundary<E>> parts = deciders.stream()
                    .map(d -> d.boundary().apply(command))
                    .filter(Objects::nonNull)
                    .toList();
            return parts.isEmpty() ? null : DecisionBoundary.anyOf(parts);
        };

        TagGenerator<E> composedTags = TagGenerator.compose(deciders.stream().map(DcbDecider::tags).toList());

        return fromBoundary(composedDecider, composedBoundary, composedTags);
    }

    /**
     * Resolve the DCB read boundary for a single {@code command} to a {@link DcbCriteria}, turning each event class it
     * names into a CloudEvent type with {@code typeGetter}. An application service passes the type getter of its own
     * converter. Throws {@link IllegalArgumentException} if this decider does not recognize the command (its
     * {@link #boundary} returns {@code null}), since then there is no boundary to read and no decision to make.
     */
    public DcbCriteria criteriaFor(C command, CloudEventTypeGetter<? super E> typeGetter) {
        Objects.requireNonNull(typeGetter, "typeGetter cannot be null");
        return recognizedBoundaryFor(command).toCriteria(typeGetter);
    }

    /**
     * Resolve the single DCB read boundary shared by all of {@code commands}, the way
     * {@link #criteriaFor(Object, CloudEventTypeGetter)} resolves one. Requires at least one command, and requires every
     * command to resolve to the same {@link DcbCriteria}, since the events they produce are appended atomically under
     * one append condition. Throws {@link IllegalArgumentException} otherwise.
     */
    public DcbCriteria criteriaFor(List<C> commands, CloudEventTypeGetter<? super E> typeGetter) {
        Objects.requireNonNull(typeGetter, "typeGetter cannot be null");
        return sharedCriteria(commands, command -> criteriaFor(command, typeGetter));
    }

    /**
     * The boundary as a function returning a {@link DcbCriteria}, for code written before {@code DcbDecider} had a
     * {@link DecisionBoundary}. For a decider built with {@link #from} or {@link #create(Object, BiFunction, BiFunction, Function, TagGenerator)}
     * it returns the function given there. For any other decider, the returned function throws an
     * {@link IllegalStateException} for a command whose boundary names event classes, since only an application service
     * can turn those into CloudEvent types.
     *
     * @deprecated Use {@link #boundary()}, or {@link #criteriaFor(Object, CloudEventTypeGetter)} with the type getter
     * of the application service's converter.
     */
    @Deprecated(since = "0.35.0")
    public Function<C, @Nullable DcbCriteria> criteria() {
        if (boundary instanceof BoundaryFunction<C, E> boundaryFunction && boundaryFunction.raw()) {
            return boundaryFunction.rawCriteria();
        }
        return command -> {
            DecisionBoundary<E> decisionBoundary = boundary.apply(command);
            return decisionBoundary == null ? null : criteriaWithoutEventClasses(decisionBoundary, command);
        };
    }

    /**
     * Resolve the DCB read boundary for a single {@code command}, for code written before {@code DcbDecider} had a
     * {@link DecisionBoundary}. Throws {@link IllegalArgumentException} if this decider does not recognize the command,
     * and {@link IllegalStateException} if its boundary names event classes, since only an application service can turn
     * those into CloudEvent types.
     *
     * @deprecated Use {@link #criteriaFor(Object, CloudEventTypeGetter)} with the type getter of the application
     * service's converter.
     */
    @Deprecated(since = "0.35.0")
    public DcbCriteria criteriaFor(C command) {
        return criteriaWithoutEventClasses(recognizedBoundaryFor(command), command);
    }

    /**
     * Resolve the single DCB read boundary shared by all of {@code commands}, the way {@link #criteriaFor(Object)}
     * resolves one, for code written before {@code DcbDecider} had a {@link DecisionBoundary}.
     *
     * @deprecated Use {@link #criteriaFor(List, CloudEventTypeGetter)} with the type getter of the application
     * service's converter.
     */
    @Deprecated(since = "0.35.0")
    public DcbCriteria criteriaFor(List<C> commands) {
        return sharedCriteria(commands, this::criteriaFor);
    }

    private DecisionBoundary<E> recognizedBoundaryFor(C command) {
        DecisionBoundary<E> decisionBoundary = boundary.apply(command);
        if (decisionBoundary == null) {
            throw new IllegalArgumentException("The decider does not recognize command " + command + ", so there is no boundary to read and no decision to make");
        }
        return decisionBoundary;
    }

    private static <C> DcbCriteria sharedCriteria(List<C> commands, Function<C, DcbCriteria> criteriaOfCommand) {
        if (commands.isEmpty()) {
            throw new IllegalArgumentException("Must supply at least one command");
        }
        DcbCriteria first = criteriaOfCommand.apply(commands.getFirst());
        for (int i = 1; i < commands.size(); i++) {
            DcbCriteria criteria = criteriaOfCommand.apply(commands.get(i));
            if (!criteria.equals(first)) {
                throw new IllegalArgumentException("All commands in a single execute must resolve to the same DcbCriteria boundary, they are appended atomically under one condition");
            }
        }
        return first;
    }

    private static <C, E> DcbCriteria criteriaWithoutEventClasses(DecisionBoundary<E> decisionBoundary, C command) {
        if (namesEventClasses(decisionBoundary)) {
            throw new IllegalStateException("The boundary for command " + command + " names event classes, and only an application service can turn them into " +
                    "CloudEvent types with its converter. Call criteriaFor(command, typeGetter) with the type getter of the application service, " +
                    "such as applicationService::getCloudEventType, instead of criteria() or criteriaFor(command).");
        }
        return decisionBoundary.toCriteria(type -> {
            throw new IllegalStateException("No event class to resolve in a boundary that names none, got " + type.getName());
        });
    }

    private static boolean namesEventClasses(DecisionBoundary<?> decisionBoundary) {
        return switch (decisionBoundary) {
            case EventSelector<?> selector -> !selector.types().isEmpty();
            case DecisionBoundary.AnyOf<?> anyOf -> anyOf.alternatives().stream().anyMatch(DcbDecider::namesEventClasses);
            case DecisionBoundary.Criteria<?> ignored -> false;
            case DecisionBoundary.MatchAll<?> ignored -> false;
        };
    }

    // Every boundary passes through here, so a function compiled against 0.34.0 and handed to the canonical constructor,
    // which returns a DcbCriteria where a DecisionBoundary is declared, still reads that DcbCriteria
    private record BoundaryFunction<C, E>(Function<C, ?> function, boolean raw) implements Function<C, @Nullable DecisionBoundary<E>> {

        @SuppressWarnings("unchecked")
        static <C, E> Function<C, @Nullable DecisionBoundary<E>> of(Function<C, @Nullable DecisionBoundary<E>> function) {
            if (function instanceof BoundaryFunction<?, ?>) {
                return function;
            }
            return new BoundaryFunction<>((Function<C, ?>) function, false);
        }

        @SuppressWarnings("unchecked")
        @Override
        public @Nullable DecisionBoundary<E> apply(C command) {
            Object result = function.apply(command);
            if (result == null) {
                return null;
            } else if (result instanceof DcbCriteria criteria) {
                return DecisionBoundary.of(criteria);
            }
            return (DecisionBoundary<E>) result;
        }

        @SuppressWarnings("unchecked")
        Function<C, @Nullable DcbCriteria> rawCriteria() {
            return (Function<C, @Nullable DcbCriteria>) function;
        }
    }
}
