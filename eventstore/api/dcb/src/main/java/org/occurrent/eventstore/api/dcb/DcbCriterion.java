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

package org.occurrent.eventstore.api.dcb;

import org.jspecify.annotations.NullMarked;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toUnmodifiableSet;

/**
 * One alternative inside a {@link DcbCriteria}, and itself a single-alternative criteria.
 * <p>
 * {@code types} match CloudEvent types as any-of. {@code tags} match DCB tags as
 * all-of. {@code excludedTypes} removes matching events whose CloudEvent type is
 * present in that set. A type matches an event's type exactly as written, whitespace included, and a blank type is
 * refused with an {@link IllegalArgumentException}.
 * <p>
 * Build it through {@link DcbCriteria#type(String)}, {@link DcbCriteria#types(String, String...)}, or
 * {@link DcbCriteria#tags(Tag, Tag...)} and refine it fluently, for example
 * {@code DcbCriteria.type("OrderPlaced").tags(Tag.of("order", "1"))}.
 */
@NullMarked
public record DcbCriterion(Set<String> types, Set<Tag> tags, Set<String> excludedTypes) implements DcbCriteria {

    public DcbCriterion(Set<String> types, Set<Tag> tags) {
        this(types, tags, Set.of());
    }

    public DcbCriterion {
        requireNonNull(types, "Types cannot be null");
        requireNonNull(tags, "Tags cannot be null");
        requireNonNull(excludedTypes, "Excluded types cannot be null");
        types = copyWithoutNulls(types, "Type cannot be null");
        excludedTypes = copyWithoutNulls(excludedTypes, "Excluded type cannot be null");
        refuseBlank(types, "Types");
        refuseBlank(excludedTypes, "Excluded types");
        // Canonicalize criterion tags the same way stored tags are canonicalized (dedup, sorted), so a criterion can
        // never carry a tag that no stored event could match.
        tags = DcbCloudEvents.canonicalizeTags(tags);
        if (types.isEmpty() && tags.isEmpty()) {
            throw new IllegalArgumentException("A criterion must contain at least one type or tag");
        }
        if (types.stream().anyMatch(excludedTypes::contains)) {
            throw new IllegalArgumentException("Types and excluded types cannot overlap");
        }
    }

    /**
     * Returns a copy of this criterion matching any of the supplied CloudEvent types (any-of).
     */
    public DcbCriterion types(String first, String... rest) {
        return new DcbCriterion(combine(first, rest), tags, excludedTypes);
    }

    /**
     * Returns a copy of this criterion matching any of the supplied CloudEvent types (any-of).
     */
    public DcbCriterion types(Collection<String> types) {
        return new DcbCriterion(copyWithoutNulls(types, "Type cannot be null"), tags, excludedTypes);
    }

    /**
     * Returns a copy of this criterion matching events containing all the supplied DCB tags (all-of).
     */
    public DcbCriterion tags(Tag first, Tag... rest) {
        return new DcbCriterion(types, combineTags(first, rest), excludedTypes);
    }

    /**
     * Returns a copy of this criterion matching events containing all the supplied DCB tags (all-of).
     */
    public DcbCriterion tags(Collection<Tag> tags) {
        return new DcbCriterion(types, copyTagsWithoutNulls(tags), excludedTypes);
    }

    /**
     * Returns criteria matching an event that matches this criterion and has any one of the supplied DCB tags. There
     * is one alternative per supplied tag, and each keeps this criterion's types, tags and excluded types and adds that
     * one tag. So {@code DcbCriteria.types("A", "B").tags(tenant).tagsAnyOf(course, student)} is the same criteria as
     * {@code DcbCriteria.anyOf(DcbCriteria.types("A", "B").tags(tenant, course), DcbCriteria.types("A", "B").tags(tenant, student))},
     * and it matches an {@code A} or a {@code B} tagged with the tenant and with the course or the student.
     * <p>
     * {@link #tags(Tag, Tag...)} replaces this criterion's tags, while {@code tagsAnyOf} adds to them. One tag gives a
     * single criterion, the one {@code tags} with that tag added gives, and a tag supplied twice gives one alternative.
     * <p>
     * Every alternative gets all of this criterion's types. It's the right shortcut only when each tag needs the same
     * types. When the events read by course and the events read by student differ, build one criterion per tag and
     * combine them with {@link DcbCriteria#anyOf(DcbCriteria, DcbCriteria...)}. Putting every type in one
     * {@code tagsAnyOf} matches pairs nobody asked for, such as a student event tagged with the course, and leaving one
     * out means it's neither read nor checked when appending.
     */
    public DcbCriteria tagsAnyOf(Tag first, Tag... rest) {
        requireNonNull(first, "First tag cannot be null");
        requireNonNull(rest, "Additional tags cannot be null");
        List<Tag> alternatives = new ArrayList<>(rest.length + 1);
        alternatives.add(first);
        for (Tag tag : rest) {
            alternatives.add(requireNonNull(tag, "Tag cannot be null"));
        }
        return withEachTagOf(alternatives);
    }

    /**
     * Returns criteria matching an event that matches this criterion and has any one of the supplied DCB tags, the
     * way {@link #tagsAnyOf(Tag, Tag...)} does.
     */
    public DcbCriteria tagsAnyOf(Collection<Tag> tags) {
        requireNonNull(tags, "Tags cannot be null");
        if (tags.isEmpty()) {
            throw new IllegalArgumentException("tagsAnyOf needs at least one tag");
        }
        return withEachTagOf(tags);
    }

    private DcbCriteria withEachTagOf(Collection<Tag> alternatives) {
        List<DcbCriterion> criteria = new ArrayList<>(alternatives.size());
        for (Tag alternative : new LinkedHashSet<>(alternatives)) {
            Set<Tag> withAlternative = new LinkedHashSet<>(tags);
            withAlternative.add(requireNonNull(alternative, "Tag cannot be null"));
            criteria.add(new DcbCriterion(types, withAlternative, excludedTypes));
        }
        return DcbCriteria.anyOf(criteria);
    }

    /**
     * Returns a copy of this criterion that excludes events whose CloudEvent type is any of the supplied types (none-of).
     */
    public DcbCriterion excludingTypes(String first, String... rest) {
        return new DcbCriterion(types, tags, combine(first, rest));
    }

    /**
     * Returns a copy of this criterion that excludes events whose CloudEvent type is any of the supplied types (none-of).
     */
    public DcbCriterion excludingTypes(Collection<String> excludedTypes) {
        return new DcbCriterion(types, tags, copyWithoutNulls(excludedTypes, "Excluded type cannot be null"));
    }

    private static Set<String> combine(String first, String[] additional) {
        requireNonNull(first, "Value cannot be null");
        requireNonNull(additional, "Additional values cannot be null");
        LinkedHashSet<String> values = new LinkedHashSet<>();
        values.add(first);
        for (String value : additional) {
            values.add(requireNonNull(value, "Value cannot be null"));
        }
        return Set.copyOf(values);
    }

    private static Set<Tag> combineTags(Tag first, Tag[] additional) {
        requireNonNull(first, "Tag cannot be null");
        requireNonNull(additional, "Additional tags cannot be null");
        LinkedHashSet<Tag> tags = new LinkedHashSet<>();
        tags.add(first);
        for (Tag tag : additional) {
            tags.add(requireNonNull(tag, "Tag cannot be null"));
        }
        return Set.copyOf(tags);
    }

    static Set<String> copyWithoutNulls(Collection<String> values, String nullMessage) {
        requireNonNull(values, "Values cannot be null");
        return values.stream()
                .map(value -> requireNonNull(value, nullMessage))
                .collect(toUnmodifiableSet());
    }

    static Set<Tag> copyTagsWithoutNulls(Collection<Tag> tags) {
        requireNonNull(tags, "Tags cannot be null");
        return tags.stream()
                .map(tag -> requireNonNull(tag, "Tag cannot be null"))
                .collect(toUnmodifiableSet());
    }

    // A store matches a type exactly and an append may write one with whitespace around it, so a type is kept as written
    private static void refuseBlank(Set<String> values, String name) {
        if (values.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException(name + " cannot contain blank values");
        }
    }
}
