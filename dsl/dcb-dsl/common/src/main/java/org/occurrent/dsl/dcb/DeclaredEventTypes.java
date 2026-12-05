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
import org.occurrent.filter.internal.EventTypeExpansion;

import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/**
 * The CloudEvent types a type getter gives for declared event classes, for {@link DcbCriteriaBuilder} and
 * {@link DecisionBoundary}. Both expand and refuse a declared type the same way, so the same classes give the same
 * type strings in either API.
 */
final class DeclaredEventTypes {

    private DeclaredEventTypes() {
    }

    /**
     * The CloudEvent type of each declared type and of every concrete type it expands into with
     * {@link EventTypeExpansion#expand}. A type whose concrete types can't all be found is refused with an
     * {@link IllegalArgumentException}.
     */
    static <E> List<String> cloudEventTypesOf(Set<Class<? extends E>> declaredTypes, CloudEventTypeGetter<? super E> typeGetter) {
        requireNonNull(typeGetter, "typeGetter cannot be null");
        return EventTypeExpansion.cloudEventTypes(declaredTypes, cloudEventTypeOf(typeGetter), DeclaredEventTypes::cannotBuildCriterionOn);
    }

    /**
     * Like {@link #cloudEventTypesOf}, for {@link DecisionBoundary}, and a getter result that {@code DcbCriterion} would
     * change is refused with an {@link IllegalArgumentException} naming the event class and the string. {@code DcbCriterion}
     * strips the type strings it is given, so a getter result with surrounding whitespace would give a criterion that
     * holds another string than the one the converter stores, and the boundary would miss the events it names.
     */
    static <E> List<String> exactCloudEventTypesOf(Set<Class<? extends E>> declaredTypes, CloudEventTypeGetter<? super E> typeGetter) {
        requireNonNull(typeGetter, "typeGetter cannot be null");
        List<Class<? extends E>> types = List.copyOf(EventTypeExpansion.<E>expand(declaredTypes, DeclaredEventTypes::cannotBuildCriterionOn));
        List<String> cloudEventTypes = EventTypeExpansion.cloudEventTypesOf(types, cloudEventTypeOf(typeGetter));
        for (int i = 0; i < types.size(); i++) {
            String cloudEventType = cloudEventTypes.get(i);
            if (cloudEventType == null || cloudEventType.isBlank() || !cloudEventType.equals(cloudEventType.strip())) {
                throw new IllegalArgumentException("The type getter gave \"" + cloudEventType + "\" for " + types.get(i).getName() + ", which a DecisionBoundary refuses " +
                        "because it is blank or has surrounding whitespace.");
            }
        }
        return cloudEventTypes;
    }

    // Goes through EventTypeExpansion.cloudEventTypesOf, so a getter failure for an interface or abstract root names the root
    @SuppressWarnings("unchecked")
    private static <E> Function<Class<?>, String> cloudEventTypeOf(CloudEventTypeGetter<? super E> typeGetter) {
        return type -> typeGetter.getCloudEventType((Class<? extends E>) type);
    }

    private static IllegalArgumentException cannotBuildCriterionOn(Class<?> eventType) {
        if (eventType.isArray()) {
            return new IllegalArgumentException(eventType.getTypeName() + " cannot be a declared event type, since this expansion does not support an array. " +
                    "An array class is already concrete, so there is no narrower type to name, and it is refused for " +
                    "consistency with the other declared shapes rather than because nothing can be an instance of one. " +
                    "Build the DcbCriterion yourself with DcbCriteria.type(String)/types(String, ...) if you do mean to " +
                    "match an array type, and use DecisionBoundary.of(..) to put it in a DecisionBoundary.");
        }
        if (eventType.isPrimitive()) {
            return new IllegalArgumentException(eventType.getTypeName() + " cannot be a declared event type, since no event is ever an instance of a primitive type. Declare the concrete event types instead.");
        }
        return new IllegalArgumentException("the concrete event types dispatch would accept for " + eventType.getName() + " cannot all be enumerated, so a criterion " +
                "derived from it would miss some of them. Declare the concrete event types instead, make " + eventType.getSimpleName() +
                " and every level below it final or sealed, or build the DcbCriterion yourself with the raw type string, " +
                "which is the way out when a CloudEventTypeMapper of your own maps the whole hierarchy onto a single " +
                "CloudEvent type string. DecisionBoundary.of(..) puts such a criterion in a DecisionBoundary.");
    }
}
