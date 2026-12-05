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

package org.occurrent.cloudevents;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.v1.CloudEventBuilder;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class EventMetadataTest {

    private static CloudEvent cloudEventOfType(String type) {
        return new CloudEventBuilder()
                .withId("id")
                .withSource(URI.create("urn:test"))
                .withType(type)
                .withExtension(new OccurrentCloudEventExtension("stream-1", 3))
                .build();
    }

    @Test
    void from_a_cloud_event_fills_the_cloud_event_type_with_the_type_of_the_event() {
        EventMetadata metadata = EventMetadata.from(cloudEventOfType("OrderPlaced"));

        assertThat(metadata.getCloudEventType()).isEqualTo("OrderPlaced");
    }

    @Test
    void the_constructor_leaves_the_cloud_event_type_null() {
        EventMetadata metadata = new EventMetadata(Map.of("streamid", "stream-1", "streamversion", 3L));

        assertThat(metadata.getCloudEventType()).isNull();
    }

    @Test
    void empty_leaves_the_cloud_event_type_null() {
        assertThat(EventMetadata.empty().getCloudEventType()).isNull();
    }

    @Test
    void the_cloud_event_type_is_not_part_of_the_data() {
        EventMetadata metadata = EventMetadata.from(cloudEventOfType("OrderPlaced"));

        assertThat(metadata.getData()).containsOnlyKeys("streamid", "streamversion").doesNotContainValue("OrderPlaced");
    }

    @Test
    void metadata_of_cloud_events_that_differ_only_in_type_are_equal_with_the_same_hash_code() {
        EventMetadata orderPlaced = EventMetadata.from(cloudEventOfType("OrderPlaced"));
        EventMetadata paymentReserved = EventMetadata.from(cloudEventOfType("PaymentReserved"));

        assertThat(orderPlaced).isEqualTo(paymentReserved).hasSameHashCodeAs(paymentReserved);
    }
}
