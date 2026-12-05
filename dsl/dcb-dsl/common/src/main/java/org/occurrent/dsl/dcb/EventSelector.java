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
import org.occurrent.eventstore.api.dcb.DcbCriterion;
import org.occurrent.eventstore.api.dcb.Tag;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * A {@link DecisionBoundary} matching events whose class is any of {@code types} and that have all of {@code tags}
 * and, when {@code anyOfTags} isn't empty, any one of {@code anyOfTags}. An empty {@code types} matches events of any
 * type. Start one with {@link DecisionBoundary#events(Class, Class[])}, {@link DecisionBoundary#taggedWith(Tag, Tag...)}
 * or {@link DecisionBoundary#taggedWithAnyOf(Tag, Tag...)}.
 * <p>
 * A selector has at least one class or tag, since a boundary matching every event is {@link DecisionBoundary#all()}.
 * It has at most one any-of group. {@code taggedWithAnyOf(course, student)} matches an event with either tag, and a
 * second group would need every pair of tags from the two groups, which is better written out as separate selectors.
 *
 * @param types     the event classes, each expanded the way {@link DcbCriteriaBuilder#type(Class)} expands it
 * @param tags      the tags every matched event has
 * @param anyOfTags the tags a matched event has at least one of, or none
 * @param <E>       the domain event type
 */
public record EventSelector<E>(Set<Class<? extends E>> types, Set<Tag> tags, Set<Tag> anyOfTags) implements DecisionBoundary<E> {

    public EventSelector {
        types = orderedCopy(types, "Types cannot be null", "Type cannot be null");
        tags = orderedCopy(tags, "Tags cannot be null", "Tag cannot be null");
        anyOfTags = orderedCopy(anyOfTags, "Any-of tags cannot be null", "Tag cannot be null");
        if (types.isEmpty() && tags.isEmpty() && anyOfTags.isEmpty()) {
            throw new IllegalArgumentException("An event selector needs at least one event class or tag. To read every event, use DecisionBoundary.all().");
        }
    }

    /**
     * A copy of this selector that also requires all the supplied tags.
     */
    public EventSelector<E> taggedWith(Tag first, Tag... rest) {
        Set<Tag> combined = new LinkedHashSet<>(tags);
        combined.addAll(tagsOf(first, rest));
        return new EventSelector<>(types, combined, anyOfTags);
    }

    /**
     * A copy of this selector that also requires any one of the supplied tags. A selector has one such group, so a
     * second call is refused with an {@link IllegalStateException}.
     */
    public EventSelector<E> taggedWithAnyOf(Tag first, Tag... rest) {
        Set<Tag> group = tagsOf(first, rest);
        if (!anyOfTags.isEmpty()) {
            throw new IllegalStateException("This event selector already matches any one of " + anyOfTags + ", and a selector has one such group, so it " +
                    "can't also match any one of " + group + ". To match an event with any one of all these tags, put them in a single taggedWithAnyOf(..) " +
                    "call. To match an event with one tag from each group, write one selector per tag of the second group, each with " +
                    "taggedWith(tag).taggedWithAnyOf(..) of the first group, and combine the selectors with DecisionBoundary.anyOf(..). " +
                    "In Java, start a selector with taggedWith(tag) as DecisionBoundary.<DomainEvent>taggedWith(tag), with your base event type in place of " +
                    "DomainEvent, since Java infers the type of a call that another call follows from its arguments alone. A selector that starts from " +
                    "DecisionBoundary.events(..) doesn't need it inside anyOf(..).");
        }
        return new EventSelector<>(types, tags, group);
    }

    @Override
    public DcbCriteria toCriteria(CloudEventTypeGetter<? super E> typeGetter) {
        requireNonNull(typeGetter, "typeGetter cannot be null");
        if (types.isEmpty() && tags.isEmpty()) {
            Tag[] alternatives = anyOfTags.toArray(Tag[]::new);
            return DcbCriteria.tagsAnyOf(alternatives[0], Arrays.copyOfRange(alternatives, 1, alternatives.length));
        }
        Set<String> cloudEventTypes = types.isEmpty() ? Set.of() : new LinkedHashSet<>(DeclaredEventTypes.exactCloudEventTypesOf(types, typeGetter));
        DcbCriterion criterion = new DcbCriterion(cloudEventTypes, tags);
        return anyOfTags.isEmpty() ? criterion : criterion.tagsAnyOf(anyOfTags);
    }

    @SafeVarargs
    static <E> EventSelector<E> ofTypes(Class<? extends E> first, Class<? extends E>... rest) {
        requireNonNull(first, "First type cannot be null");
        requireNonNull(rest, "Additional types cannot be null");
        Set<Class<? extends E>> types = new LinkedHashSet<>(rest.length + 1);
        types.add(first);
        for (Class<? extends E> type : rest) {
            types.add(requireNonNull(type, "Type cannot be null"));
        }
        return new EventSelector<>(types, Set.of(), Set.of());
    }

    static <E> EventSelector<E> ofTags(Tag first, Tag... rest) {
        return new EventSelector<>(Set.of(), tagsOf(first, rest), Set.of());
    }

    static <E> EventSelector<E> ofAnyOfTags(Tag first, Tag... rest) {
        return new EventSelector<>(Set.of(), Set.of(), tagsOf(first, rest));
    }

    private static Set<Tag> tagsOf(Tag first, Tag[] rest) {
        requireNonNull(first, "First tag cannot be null");
        requireNonNull(rest, "Additional tags cannot be null");
        Set<Tag> tags = new LinkedHashSet<>(rest.length + 1);
        tags.add(first);
        for (Tag tag : rest) {
            tags.add(requireNonNull(tag, "Tag cannot be null"));
        }
        return tags;
    }

    private static <T> Set<T> orderedCopy(Collection<T> values, String collectionNullMessage, String elementNullMessage) {
        requireNonNull(values, collectionNullMessage);
        Set<T> copy = new LinkedHashSet<>(values.size());
        for (T value : values) {
            copy.add(requireNonNull(value, elementNullMessage));
        }
        return Collections.unmodifiableSet(copy);
    }
}
