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

package org.occurrent.springboot.reactor;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.condition.Condition;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.annotation.Snapshot;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.snapshot.SnapshotView;
import org.occurrent.dsl.snapshot.reactor.ReactiveSnapshotStore;
import org.occurrent.subscription.api.reactor.Subscribable;
import org.mockito.Answers;
import org.occurrent.dsl.subscription.reactor.Subscriptions;
import org.occurrent.eventstore.api.reactor.EventStore;
import org.occurrent.springboot.common.OccurrentProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;

import java.net.URI;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;

/**
 * A {@code @Snapshot} factory method's derived filter goes through {@code EventTypeExpansion.deriveFilter} (ADR 126),
 * so a handler registered on a sealed event type reopened below its declared level is refused at context startup,
 * before the event store is looked up, the same way a saga or a subscription registration is refused.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SnapshotFilterExpansionTest {

    sealed interface ReopenedEvent permits ReopenedBase {
    }

    // Sealed above, plain abstract here, so nothing below this class can be found.
    abstract static non-sealed class ReopenedBase implements ReopenedEvent {
    }

    @Test
    void a_snapshot_registered_on_a_sealed_event_type_reopened_below_its_declared_level_fails_fast() {
        new ApplicationContextRunner()
                .withBean(OccurrentReactiveAnnotationBeanPostProcessor.class, OccurrentReactiveAnnotationBeanPostProcessor::new)
                .withUserConfiguration(ConverterConfiguration.class, StoreConfiguration.class, ReopenedSnapshotConfiguration.class)
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining(ReopenedEvent.class.getName());
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class ConverterConfiguration {
        @Bean
        CloudEventConverter<ReopenedEvent> cloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(ReopenedEvent domainEvent) {
                    return CloudEventBuilder.v1().withId("id").withSource(URI.create("urn:test")).withType(domainEvent.getClass().getSimpleName()).build();
                }

                @Override
                public ReopenedEvent toDomainEvent(CloudEvent cloudEvent) {
                    throw new UnsupportedOperationException("not needed for this test");
                }

                @Override
                public String getCloudEventType(Class<? extends ReopenedEvent> type) {
                    return type.getSimpleName();
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class StoreConfiguration {
        @SuppressWarnings("unchecked")
        @Bean
        ReactiveSnapshotStore<TestState> reactiveSnapshotStore() {
            return mock(ReactiveSnapshotStore.class);
        }

        // The bean post processor only scans for @Snapshot methods once at least one Subscribable bean exists, so an
        // application with no subscriptions of its own still needs one to reach the snapshot registrar at all.
        @Bean
        Subscribable subscribable() {
            return mock(Subscribable.class);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ReopenedSnapshotConfiguration {
        @Bean
        ReopenedSnapshot reopenedSnapshot() {
            return new ReopenedSnapshot();
        }
    }

    static class ReopenedSnapshot {
        @Snapshot(id = "reopened-snapshot")
        SnapshotView<TestState, ReopenedEvent> snapshot() {
            return SnapshotView.<TestState, ReopenedEvent>builder(new TestState())
                    .on(ReopenedEvent.class, (state, event) -> state)
                    .build();
        }
    }


    sealed interface PlacedOrPaid permits Placed, Paid {
    }

    record Placed() implements PlacedOrPaid {
    }

    record Paid() implements PlacedOrPaid {
    }

    @Test
    void a_snapshot_registered_on_a_sealed_event_type_subscribes_to_the_sealed_type_when_the_converter_maps_it() {
        runnerWith(new SimpleNameConverter()).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(subscribedFilter(context.getBean(Subscriptions.class), "sealed-snapshot"))
                    .isEqualTo(AgnosticSubscriptionFilter.filter(Filter.type(Condition.or(List.of(
                            Condition.eq("PlacedOrPaid"), Condition.eq("Placed"), Condition.eq("Paid"))))));
        });
    }

    @Test
    void a_snapshot_registered_on_a_sealed_event_type_fails_startup_naming_the_sealed_type_when_the_converter_throws_for_it() {
        runnerWith(new ThrowingForInterfacesConverter()).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure())
                    .hasStackTraceContaining("getCloudEventType threw for " + PlacedOrPaid.class.getName())
                    .rootCause().isInstanceOf(IllegalStateException.class).hasMessage("No CloudEvent type for " + PlacedOrPaid.class.getName());
        });
    }

    private static ApplicationContextRunner runnerWith(CloudEventConverter<PlacedOrPaid> converter) {
        return new ApplicationContextRunner()
                .withBean(OccurrentReactiveAnnotationBeanPostProcessor.class, OccurrentReactiveAnnotationBeanPostProcessor::new)
                .withBean("cloudEventConverter", CloudEventConverter.class, () -> converter)
                .withUserConfiguration(StoreConfiguration.class, SealedSnapshotConfiguration.class, SubscriptionsConfiguration.class);
    }

    private static Object subscribedFilter(Subscriptions<?> subscriptions, String id) {
        return mockingDetails(subscriptions).getInvocations().stream()
                .filter(invocation -> invocation.getMethod().getName().equals("subscribe") && id.equals(invocation.getRawArguments()[0]))
                .map(invocation -> invocation.getRawArguments()[1])
                .findFirst()
                .orElseThrow(() -> new AssertionError("No subscription was made under id " + id));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class SubscriptionsConfiguration {
        @SuppressWarnings("unchecked")
        @Bean
        Subscriptions<PlacedOrPaid> subscriptions() {
            return mock(Subscriptions.class, Answers.RETURNS_MOCKS);
        }

        @SuppressWarnings("unchecked")
        @Bean
        EventStore eventStore() {
            return mock(EventStore.class);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SealedSnapshotConfiguration {
        @Bean
        SealedSnapshot sealedSnapshot() {
            return new SealedSnapshot();
        }
    }

    static class SealedSnapshot {
        @Snapshot(id = "sealed-snapshot", startAt = org.occurrent.annotation.StartPosition.NOW)
        SnapshotView<TestState, PlacedOrPaid> snapshot() {
            return SnapshotView.<TestState, PlacedOrPaid>builder(new TestState())
                    .on(PlacedOrPaid.class, (state, event) -> state)
                    .build();
        }
    }

    /** Maps a type to its simple name. */
    static class SimpleNameConverter implements CloudEventConverter<PlacedOrPaid> {
        @Override
        public CloudEvent toCloudEvent(PlacedOrPaid domainEvent) {
            throw new UnsupportedOperationException("not needed for this test");
        }

        @Override
        public PlacedOrPaid toDomainEvent(CloudEvent cloudEvent) {
            throw new UnsupportedOperationException("not needed for this test");
        }

        @Override
        public String getCloudEventType(Class<? extends PlacedOrPaid> type) {
            return type.getSimpleName();
        }
    }

    /** Throws for an interface, the way a mapper keyed on concrete types does for a sealed supertype. */
    static class ThrowingForInterfacesConverter extends SimpleNameConverter {
        @Override
        public String getCloudEventType(Class<? extends PlacedOrPaid> type) {
            if (type.isInterface()) {
                throw new IllegalStateException("No CloudEvent type for " + type.getName());
            }
            return super.getCloudEventType(type);
        }
    }

    record TestState() {
    }
}
