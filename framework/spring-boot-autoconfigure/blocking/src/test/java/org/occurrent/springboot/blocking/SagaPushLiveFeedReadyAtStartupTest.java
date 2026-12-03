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

package org.occurrent.springboot.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.annotation.Saga;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.command.CommandDispatcher;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.internal.SagaInstancesRegistryImpl;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.started;

/**
 * A {@code @Saga(source = PUSH)} that catches up and waits for its catch-up. The catch-up replays nothing until
 * {@code liveFeedReady()} is called, so a feed nothing has called it on when the start runs, such as one a source
 * built after the refresh feeds, has the start run in the background with a warning, and a ready feed has it wait as
 * before.
 * <p>
 * Container-free, because a fake reader and the real push model are all this needs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SagaPushLiveFeedReadyAtStartupTest {

    @Test
    void a_waiting_push_saga_whose_feed_has_not_got_liveFeedReady_lets_the_context_start_with_one_warning_and_reacts_to_the_history_once_liveFeedReady_is_called() {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SagaSupportConfiguration.class, UnreadyFeedConfiguration.class, DefaultSagaConfiguration.class)) {
            assertThat(warnings.messages()).singleElement().asString().contains("'push-saga-default'", "liveFeedReady()");
            RecordingDispatcher dispatcher = context.getBean(RecordingDispatcher.class);
            assertThat(dispatcher.issued).as("commands before liveFeedReady()").isEmpty();

            // When
            context.getBean(PushSubscriptionModel.class).liveFeedReady();

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(dispatcher.issued).containsExactly(new ShipOrder("order-1")));
        }
    }

    @Test
    void a_waiting_push_saga_whose_feed_got_liveFeedReady_in_its_bean_method_reacts_to_the_history_before_the_context_has_started_and_warns_about_nothing() {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SagaSupportConfiguration.class, ReadyFeedConfiguration.class, DefaultSagaConfiguration.class)) {
            assertThat(context.getBean(RecordingDispatcher.class).issued).containsExactly(new ShipOrder("order-1"));
            assertThat(warnings.messages()).isEmpty();
        }
    }

    sealed interface OrderEvent {
        String eventId();

        String orderId();
    }

    record OrderPlaced(String eventId, String orderId) implements OrderEvent {
    }

    sealed interface OrderCommand {
    }

    record ShipOrder(String orderId) implements OrderCommand {
    }

    record OrderState(String orderId) {
    }

    static final class RecordingDispatcher implements CommandDispatcher<OrderCommand> {
        final CopyOnWriteArrayList<OrderCommand> issued = new CopyOnWriteArrayList<>();

        @Override
        public void dispatch(OrderCommand command) {
            issued.add(command);
        }
    }

    enum TestConverter implements CloudEventConverter<OrderEvent> {
        INSTANCE;

        @Override
        public CloudEvent toCloudEvent(OrderEvent domainEvent) {
            return CloudEventBuilder.v1()
                    .withId(domainEvent.eventId())
                    .withSource(URI.create("urn:test"))
                    .withType(domainEvent.getClass().getSimpleName())
                    .withSubject(domainEvent.orderId())
                    .build();
        }

        @Override
        public OrderEvent toDomainEvent(CloudEvent cloudEvent) {
            return new OrderPlaced(cloudEvent.getId(), Objects.requireNonNull(cloudEvent.getSubject()));
        }

        @Override
        public String getCloudEventType(Class<? extends OrderEvent> type) {
            return type.getSimpleName();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SagaSupportConfiguration {

        @Bean
        PushCatchupStatusImpl pushCatchupStatus() {
            return new PushCatchupStatusImpl();
        }

        @Bean
        CloudEventConverter<OrderEvent> cloudEventConverter() {
            return TestConverter.INSTANCE;
        }

        @Bean
        OccurrentProperties occurrentProperties() {
            return new OccurrentProperties();
        }

        @Bean
        SagaInstancesRegistryImpl sagaInstancesRegistry() {
            return new SagaInstancesRegistryImpl();
        }

        @Bean
        SagaStateStore<OrderState> sagaStateStore() {
            return SagaStateStore.inMemory();
        }

        @Bean
        RecordingDispatcher commandDispatcher() {
            return new RecordingDispatcher();
        }

        @Bean
        CheckpointStorage checkpointStorage() {
            return mock(CheckpointStorage.class);
        }

        @Bean
        PositionOrderedReader reader() {
            return new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Stream.of(CloudEventBuilder.v1(TestConverter.INSTANCE.toCloudEvent(new OrderPlaced("e1", "order-1")))
                            .withExtension(new OccurrentCloudEventExtension("order-1", 1L))
                            .build());
                }

                @Override
                public long currentPosition() {
                    return 1;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
        }
    }

    // Stands for a source built after the refresh, so nothing calls liveFeedReady() while the context refreshes
    @Configuration(proxyBeanMethods = false)
    static class UnreadyFeedConfiguration {
        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ReadyFeedConfiguration {
        @Bean
        PushSubscriptionModel pushModel() {
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            pushModel.liveFeedReady();
            return pushModel;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DefaultSagaConfiguration {
        @Bean
        DefaultSaga defaultSaga() {
            return new DefaultSaga();
        }
    }

    static class DefaultSaga {
        @Saga(id = "push-saga-default", source = Source.PUSH)
        org.occurrent.dsl.saga.Saga<OrderEvent, OrderState, OrderCommand> saga() {
            return org.occurrent.dsl.saga.Saga.<OrderEvent, OrderState, OrderCommand>builder(null)
                    .correlateAll(OrderEvent::orderId)
                    .startsOn(OrderPlaced.class)
                    .evolve(OrderPlaced.class, (state, event) -> new OrderState(event.orderId()))
                    .react(OrderPlaced.class, (state, event) -> List.of(SagaEffect.issue(new ShipOrder(event.orderId()))))
                    .build();
        }
    }
}
