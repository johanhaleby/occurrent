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

package org.occurrent.application.service.reactor.dcb;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.generic.GenericCloudEventConverter;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayNameGeneration(ReplaceUnderscores.class)
class GenericDcbApplicationServiceCloudEventTypeTest {

    @Test
    void getCloudEventType_returns_what_the_default_cloud_event_converter_returns_for_the_class() {
        var applicationService = serviceWith(converterWithDefaultType());

        String type = applicationService.getCloudEventType(NameDefined.class);

        assertThat(type).isEqualTo("NameDefined");
    }

    @Test
    void getCloudEventType_returns_the_non_default_type_of_a_converter_that_is_given_a_type_getter() {
        CloudEventConverter<DomainEvent> converter = converterWithCustomType();
        var applicationService = serviceWith(converter);

        String type = applicationService.getCloudEventType(NameDefined.class);

        assertThat(type).isEqualTo("custom.NameDefined").isEqualTo(converter.toCloudEvent(new NameDefined("n")).getType());
    }

    @Test
    void getCloudEventType_refuses_a_null_class() {
        var applicationService = serviceWith(converterWithDefaultType());

        Throwable thrown = catchThrowable(() -> applicationService.getCloudEventType(null));

        assertThat(thrown).isInstanceOf(NullPointerException.class).hasMessageContaining("type cannot be null");
    }

    @Test
    void the_default_getCloudEventType_of_a_service_that_does_not_override_it_throws_UnsupportedOperationException_naming_the_service() {
        DcbApplicationService<DomainEvent> service = new NonForwardingService();

        Throwable thrown = catchThrowable(() -> service.getCloudEventType(NameDefined.class));

        assertThat(thrown)
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(NonForwardingService.class.getName())
                .hasMessageContaining(NameDefined.class.getName())
                .hasMessageContaining("forward getCloudEventType(Class)");
    }

    private static GenericDcbApplicationService<DomainEvent> serviceWith(CloudEventConverter<DomainEvent> converter) {
        return new GenericDcbApplicationService<>(new UnusedDcbEventStore(), converter, event -> Set.of());
    }

    private static CloudEventConverter<DomainEvent> converterWithDefaultType() {
        return new GenericCloudEventConverter<>(
                cloudEvent -> new NameDefined(cloudEvent.getType()),
                event -> cloudEventOfType(event.getClass().getSimpleName()));
    }

    private static CloudEventConverter<DomainEvent> converterWithCustomType() {
        return new GenericCloudEventConverter<>(
                cloudEvent -> new NameDefined(cloudEvent.getType()),
                event -> cloudEventOfType("custom." + event.getClass().getSimpleName()),
                type -> "custom." + type.getSimpleName());
    }

    private static CloudEvent cloudEventOfType(String type) {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType(type).build();
    }

    private interface DomainEvent {
    }

    private record NameDefined(String name) implements DomainEvent {
    }

    private static final class NonForwardingService implements DcbApplicationService<DomainEvent> {
        @Override
        public Mono<DcbAppendResult> execute(DcbCriteria criteria, DcbExecuteOptions<DomainEvent> options, Function<List<DomainEvent>, List<DomainEvent>> functionThatCallsDomainModel) {
            return Mono.empty();
        }
    }

    private static final class UnusedDcbEventStore implements DcbEventStore {
        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            return Mono.error(new IllegalStateException("not used"));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events) {
            return Mono.error(new IllegalStateException("not used"));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
            return Mono.error(new IllegalStateException("not used"));
        }
    }
}
