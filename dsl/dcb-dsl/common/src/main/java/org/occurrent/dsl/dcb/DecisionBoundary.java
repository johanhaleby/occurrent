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

import org.occurrent.application.converter.typemapper.CloudEventTypeGetter;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * The events a decider reads for a command, described with event classes and DCB tags instead of CloudEvent type
 * strings. A {@code DecisionBoundary} holds no converter. The application service that runs the decider turns it into
 * a {@link DcbCriteria} with {@link #toCriteria(CloudEventTypeGetter)}, passing the type getter of the converter it
 * writes the events with. The boundary names the type strings that getter returns. They are the strings the events are
 * stored under only when the getter returns the type the converter's conversion writes. A
 * {@code GenericCloudEventConverter} built with its two-argument constructor doesn't promise that, because its getter
 * is the simple class name whatever its conversion writes. Give such a converter the getter with its three-argument
 * constructor. A class selector's type predicate is exactly the string the getter returns at resolution, so that
 * selector doesn't match an event stored under another string. A getter result is kept as written, whitespace included,
 * and a blank one is refused with an {@link IllegalArgumentException} that names the event class and the string.
 * <p>
 * A boundary is one of these:
 * <ul>
 *     <li>an {@link EventSelector}, from {@link #events(Class, Class[])}, {@link #taggedWith(Tag, Tag...)} or
 *     {@link #taggedWithAnyOf(Tag, Tag...)}, which matches events of any of its classes that have all of its tags</li>
 *     <li>{@link #anyOf(DecisionBoundary, DecisionBoundary[])}, which matches an event that any of its alternatives
 *     matches</li>
 *     <li>{@link #of(DcbCriteria)}, a {@link DcbCriteria} written by hand, for example with type strings or excluded
 *     types</li>
 *     <li>{@link #all()}, every DCB event</li>
 * </ul>
 * <pre>{@code
 * DecisionBoundary<DomainEvent> boundary = DecisionBoundary.anyOf(
 *         DecisionBoundary.events(StudentEnrolledInCourse.class, StudentUnenrolledFromCourse.class).taggedWithAnyOf(course, student),
 *         DecisionBoundary.events(CourseDefined.class, CourseCancelled.class).taggedWith(course),
 *         DecisionBoundary.taggedWith(student));
 * }</pre>
 * A boundary that misses a type the decider's {@code evolve} handles reads less than the decider needs, and the append
 * condition doesn't check for a concurrent write of that type either. Nothing reports that mistake. A boundary of tags
 * alone can't make it.
 *
 * @param <E> the domain event type
 */
public sealed interface DecisionBoundary<E> permits DecisionBoundary.MatchAll, DecisionBoundary.AnyOf, DecisionBoundary.Criteria, EventSelector {

    /**
     * The {@link DcbCriteria} this boundary describes, with each event class replaced by the CloudEvent type
     * {@code typeGetter} gives for it. A sealed type or an enum is expanded the way {@link DcbCriteriaBuilder#type(Class)}
     * expands it, and a type whose concrete types can't all be found is refused with an
     * {@link IllegalArgumentException}. So is a type for which {@code typeGetter} gives a blank string. Any other string
     * the getter gives goes into the criteria as written, whitespace included. One call of
     * {@link #events(Class, Class[])} without {@code taggedWithAnyOf} gives one criterion that holds the type strings of
     * all its classes. {@code DcbSnapshotKeys.canonicalKey} follows the structure of the criteria, so criteria written
     * another way, such as an {@code anyOf} with one criterion per type, get another key.
     */
    DcbCriteria toCriteria(CloudEventTypeGetter<? super E> typeGetter);

    /**
     * A boundary matching every DCB event. As an append condition it's a whole-store lock, see {@link DcbCriteria#all()}.
     */
    static <E> DecisionBoundary<E> all() {
        return new MatchAll<>();
    }

    /**
     * A boundary that is the {@code criteria} written by hand, resolved to exactly that {@link DcbCriteria}.
     */
    static <E> DecisionBoundary<E> of(DcbCriteria criteria) {
        return new Criteria<>(criteria);
    }

    /**
     * A boundary matching events whose class is any of the supplied classes, or any of the concrete types a sealed
     * type or an enum among them expands into. Narrow it with {@link EventSelector#taggedWith(Tag, Tag...)} and
     * {@link EventSelector#taggedWithAnyOf(Tag, Tag...)}.
     * <p>
     * When you call a method on the result, Java infers {@code E} from the classes alone. To return the selector as a
     * {@code DecisionBoundary<DomainEvent>}, name the base type:
     * <pre>{@code
     * DecisionBoundary<DomainEvent> boundary = DecisionBoundary.<DomainEvent>events(CourseDefined.class).taggedWith(course);
     * }</pre>
     * An alternative inside {@link #anyOf(DecisionBoundary, DecisionBoundary[])} doesn't need it.
     */
    @SafeVarargs
    static <E> EventSelector<E> events(Class<? extends E> first, Class<? extends E>... rest) {
        return EventSelector.ofTypes(first, rest);
    }

    /**
     * A boundary matching events of any type that have all the supplied tags.
     * <p>
     * When you call a method on the result, Java infers {@code E} as {@code Object}, so name the base type, also for an
     * alternative inside {@link #anyOf(DecisionBoundary, DecisionBoundary[])}:
     * <pre>{@code
     * DecisionBoundary<DomainEvent> boundary = DecisionBoundary.<DomainEvent>taggedWith(tenant).taggedWithAnyOf(course, student);
     * }</pre>
     */
    static <E> EventSelector<E> taggedWith(Tag first, Tag... rest) {
        return EventSelector.ofTags(first, rest);
    }

    /**
     * A boundary matching events of any type that have any one of the supplied tags.
     * <p>
     * When you call a method on the result, Java infers {@code E} as {@code Object}, so name the base type, also for an
     * alternative inside {@link #anyOf(DecisionBoundary, DecisionBoundary[])}:
     * <pre>{@code
     * DecisionBoundary<DomainEvent> boundary = DecisionBoundary.<DomainEvent>taggedWithAnyOf(course, student).taggedWith(tenant);
     * }</pre>
     */
    static <E> EventSelector<E> taggedWithAnyOf(Tag first, Tag... rest) {
        return EventSelector.ofAnyOfTags(first, rest);
    }

    /**
     * A boundary matching an event that any of the supplied boundaries matches. The boundaries may be of subtypes of
     * {@code E}, so a selector of {@code CourseEvent} and one of {@code StudentEvent} combine into a
     * {@code DecisionBoundary<DomainEvent>}.
     */
    @SafeVarargs
    static <E> DecisionBoundary<E> anyOf(DecisionBoundary<? extends E> first, DecisionBoundary<? extends E>... rest) {
        requireNonNull(first, "First boundary cannot be null");
        requireNonNull(rest, "Additional boundaries cannot be null");
        List<DecisionBoundary<? extends E>> alternatives = new ArrayList<>(rest.length + 1);
        alternatives.add(first);
        alternatives.addAll(List.of(rest));
        return new AnyOf<>(alternatives);
    }

    /**
     * A boundary matching an event that any of the supplied boundaries matches.
     */
    static <E> DecisionBoundary<E> anyOf(Collection<? extends DecisionBoundary<? extends E>> alternatives) {
        return new AnyOf<>(List.copyOf(requireNonNull(alternatives, "Boundaries cannot be null")));
    }

    /**
     * Every DCB event. Built with {@link DecisionBoundary#all()}.
     */
    record MatchAll<E>() implements DecisionBoundary<E> {
        @Override
        public DcbCriteria toCriteria(CloudEventTypeGetter<? super E> typeGetter) {
            requireNonNull(typeGetter, "typeGetter cannot be null");
            return DcbCriteria.all();
        }
    }

    /**
     * An event that any of the {@code alternatives} matches. Built with {@link DecisionBoundary#anyOf}.
     */
    record AnyOf<E>(List<DecisionBoundary<? extends E>> alternatives) implements DecisionBoundary<E> {
        public AnyOf {
            requireNonNull(alternatives, "Boundaries cannot be null");
            alternatives.forEach(alternative -> requireNonNull(alternative, "Boundary cannot be null"));
            alternatives = List.copyOf(alternatives);
            if (alternatives.isEmpty()) {
                throw new IllegalArgumentException("anyOf needs at least one boundary. To read every event, use DecisionBoundary.all().");
            }
        }

        @Override
        public DcbCriteria toCriteria(CloudEventTypeGetter<? super E> typeGetter) {
            requireNonNull(typeGetter, "typeGetter cannot be null");
            List<DcbCriteria> criteria = new ArrayList<>(alternatives.size());
            for (DecisionBoundary<? extends E> alternative : alternatives) {
                criteria.add(alternative.toCriteria(typeGetter));
            }
            return DcbCriteria.anyOf(criteria);
        }
    }

    /**
     * A {@link DcbCriteria} written by hand. Built with {@link DecisionBoundary#of(DcbCriteria)}.
     */
    record Criteria<E>(DcbCriteria criteria) implements DecisionBoundary<E> {
        public Criteria {
            requireNonNull(criteria, "Criteria cannot be null");
        }

        @Override
        public DcbCriteria toCriteria(CloudEventTypeGetter<? super E> typeGetter) {
            requireNonNull(typeGetter, "typeGetter cannot be null");
            return criteria;
        }
    }
}
