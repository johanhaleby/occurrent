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

import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.typemapper.CloudEventTypeGetter;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbCriterion;

import static org.assertj.core.api.Assertions.assertThat;

class DecisionBoundaryTypesOnlyTest {

    record Opened(String id) {
    }

    record Closed(String id) {
    }

    private final CloudEventTypeGetter<Object> typeGetter = type -> type.getSimpleName();

    @Test
    void events_resolves_to_a_types_only_criterion() {
        DecisionBoundary<Object> boundary = DecisionBoundary.events(Opened.class, Closed.class);

        DcbCriteria criteria = boundary.toCriteria(typeGetter);

        assertThat(criteria).isEqualTo(DcbCriteria.types("Opened", "Closed"));
        assertThat(criteria).isInstanceOfSatisfying(DcbCriterion.class, criterion -> {
            assertThat(criterion.tags()).isEmpty();
            assertThat(criterion.excludedTypes()).isEmpty();
        });
    }

    @Test
    void a_single_event_class_resolves_to_a_single_type() {
        DecisionBoundary<Object> boundary = DecisionBoundary.events(Opened.class);

        assertThat(boundary.toCriteria(typeGetter)).isEqualTo(DcbCriteria.type("Opened"));
    }
}
