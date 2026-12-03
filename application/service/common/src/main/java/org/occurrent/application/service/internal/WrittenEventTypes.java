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

package org.occurrent.application.service.internal;

import io.cloudevents.CloudEvent;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Checks, before a DCB append writes anything, that a converter writes each domain event under the CloudEvent type it
 * gives for the event's class, and that no written type is blank or has whitespace around it. A DCB criterion built from
 * a class reads the type the converter gives for that class, so an event written under another type is missed by every
 * such read. A criterion refuses a blank type and a type with whitespace around it, so no criterion can name an event
 * written with one.
 */
public final class WrittenEventTypes {

    private WrittenEventTypes() {
    }

    /**
     * @param domainEvents     The domain events the converter was given
     * @param cloudEvents      The CloudEvents the converter returned for them, in the same order
     * @param cloudEventTypeOf The CloudEvent type the converter gives for the class of a domain event
     * @throws IllegalStateException when the converter returned a different number of CloudEvents, wrote a
     *                               CloudEvent under another type than the one it gives for its domain event's class,
     *                               or wrote a type that is blank or has whitespace around it
     */
    public static <E> void requireTypesTheConverterGives(List<E> domainEvents, List<CloudEvent> cloudEvents, Function<E, String> cloudEventTypeOf) {
        Objects.requireNonNull(domainEvents, "domainEvents cannot be null");
        Objects.requireNonNull(cloudEvents, "cloudEvents cannot be null");
        Objects.requireNonNull(cloudEventTypeOf, "cloudEventTypeOf cannot be null");
        if (domainEvents.size() != cloudEvents.size()) {
            throw new IllegalStateException("The CloudEventConverter returned %d CloudEvents for %d domain events. It must return one CloudEvent per domain event, in the same order."
                    .formatted(cloudEvents.size(), domainEvents.size()));
        }
        for (int i = 0; i < domainEvents.size(); i++) {
            E domainEvent = domainEvents.get(i);
            String converted = cloudEvents.get(i).getType();
            String given = cloudEventTypeOf.apply(domainEvent);
            if (!Objects.equals(converted, given)) {
                String simpleName = domainEvent.getClass().getSimpleName();
                throw new IllegalStateException(("The CloudEventConverter converted %s to the CloudEvent type \"%s\", but its getCloudEventType(%s.class) returns \"%s\", "
                        + "so a DCB criterion built from %s would never read the events written for it. Nothing was written. "
                        + "Make getCloudEventType return the type toCloudEvent writes. With a GenericCloudEventConverter, pass the CloudEventTypeGetter "
                        + "that toCloudEvent uses to its three-argument constructor.")
                        .formatted(domainEvent.getClass().getName(), converted, simpleName, given, simpleName));
            }
            // Mirrors DcbCriterion.refuseBlankOrPadded, which is private and refuses the same string, so keep the two together
            if (converted != null && converted.isBlank()) {
                throw new IllegalStateException(("The CloudEventConverter converted %s to the CloudEvent type \"%s\", which is blank. "
                        + "A DCB criterion refuses a blank type, so no criterion could read the event. Nothing was written. "
                        + "Make toCloudEvent and getCloudEventType return a type that is not blank.")
                        .formatted(domainEvent.getClass().getName(), converted));
            }
            if (converted != null && !converted.equals(converted.strip())) {
                throw new IllegalStateException(("The CloudEventConverter converted %s to the CloudEvent type \"%s\", which has whitespace around it. "
                        + "A DCB criterion matches an event's type exactly and refuses such a type, so no criterion could read the event. Nothing was written. "
                        + "Make toCloudEvent and getCloudEventType return the type without the whitespace.")
                        .formatted(domainEvent.getClass().getName(), converted));
            }
        }
    }
}
