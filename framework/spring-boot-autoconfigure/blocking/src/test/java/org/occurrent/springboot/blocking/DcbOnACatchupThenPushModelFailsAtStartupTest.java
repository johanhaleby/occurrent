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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.DcbSubscription;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Snapshot;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.dcb.DcbEventMetadata;
import org.occurrent.dsl.dcb.blocking.DcbSubscriptions;
import org.occurrent.dsl.projection.DcbProjection;
import org.occurrent.dsl.snapshot.DcbSnapshotView;
import org.occurrent.dsl.snapshot.SnapshotView;
import org.occurrent.dsl.snapshot.blocking.SnapshotStore;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnsupportedSubscriptionFilterException;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.ManualStartSubscriptionModel;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.blocking.competingconsumers.CompetingConsumerSubscriptionModel;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.countingInto;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.historyOf;

/**
 * A DCB subscription, projection or snapshot on a subscription model that wraps a {@code CatchupThenPushSubscriptionModel}
 * fails the context start, instead of starting a subscription that can never replay or receive an event. A wrapper
 * can put the subscribe off until the subscription is started or takes its lease, so the refusal has to come at
 * registration. Direct use of the catch-up model fails too, but on the subscribe itself.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DcbOnACatchupThenPushModelFailsAtStartupTest {

    @ParameterizedTest
    @EnumSource(Composition.class)
    void a_dcb_subscription_on_a_wrapper_around_a_catch_up_then_push_model_fails_the_context_start(Composition composition) {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(SupportConfiguration.class, DcbSubscriptionConfiguration.class)
                .withBean(SubscriptionModel.class, composition.model::get)
                .withBean(DcbSubscriptions.class, () -> dcbSubscriptionsOn(composition.model.get()))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(causesOf(context.getStartupFailure())).anyMatch(UnsupportedSubscriptionFilterException.class::isInstance);
                });
    }

    @ParameterizedTest
    @EnumSource(Annotated.class)
    void a_dcb_projection_or_snapshot_on_a_manual_start_model_around_a_catch_up_then_push_model_fails_the_context_start(Annotated annotated) {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(SupportConfiguration.class, annotated.configuration)
                .withBean(SubscriptionModel.class, Composition.MANUAL_START_AROUND_CATCH_UP.model::get)
                .withBean(DcbSubscriptions.class, () -> dcbSubscriptionsOn(Composition.MANUAL_START_AROUND_CATCH_UP.model.get()))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(causesOf(context.getStartupFailure())).anyMatch(UnsupportedSubscriptionFilterException.class::isInstance);
                });
    }

    @Test
    void a_dcb_subscription_on_a_catch_up_then_push_model_itself_fails_the_context_start() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(SupportConfiguration.class, DcbSubscriptionConfiguration.class)
                .withBean(SubscriptionModel.class, DcbOnACatchupThenPushModelFailsAtStartupTest::catchupModel)
                .withBean(DcbSubscriptions.class, () -> dcbSubscriptionsOn(catchupModel()))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(causesOf(context.getStartupFailure())).anyMatch(UnsupportedSubscriptionFilterException.class::isInstance);
                });
    }

    @Test
    void a_dcb_subscription_on_a_catch_up_then_push_model_subclass_that_wraps_another_catch_up_then_push_model_fails_the_context_start() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(SupportConfiguration.class, DcbSubscriptionConfiguration.class)
                .withBean(SubscriptionModel.class, CatchupThenPushModelThatWrapsAnother::new)
                .withBean(DcbSubscriptions.class, () -> dcbSubscriptionsOn(new CatchupThenPushModelThatWrapsAnother()))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(causesOf(context.getStartupFailure())).anyMatch(UnsupportedSubscriptionFilterException.class::isInstance);
                });
    }

    private static Stream<Throwable> causesOf(Throwable failure) {
        return Stream.iterate(failure, Objects::nonNull, Throwable::getCause);
    }

    private static DcbSubscriptions<TestEvent> dcbSubscriptionsOn(SubscriptionModel model) {
        return new DcbSubscriptions<>(model, converter());
    }

    private static CloudEventConverter<TestEvent> converter() {
        return new CloudEventConverter<>() {
            @Override
            public io.cloudevents.CloudEvent toCloudEvent(TestEvent domainEvent) {
                return LiveFeedReadyStartupFixture.cloudEvent(domainEvent.id());
            }

            @Override
            public TestEvent toDomainEvent(io.cloudevents.CloudEvent cloudEvent) {
                return new TestEvent(cloudEvent.getId());
            }

            @Override
            public String getCloudEventType(Class<? extends TestEvent> type) {
                return type.getSimpleName();
            }
        };
    }

    private static CatchupThenPushSubscriptionModel catchupModel() {
        return new CatchupThenPushSubscriptionModel(historyOf("history"), new PushSubscriptionModel(), null);
    }

    // Hands every subscribe to a ManualStartSubscriptionModel around the model it wraps, so a DCB subscription is refused
    // only when it is started, long after the startup
    static class CatchupThenPushModelThatWrapsAnother extends CatchupThenPushSubscriptionModel implements SubscriptionModelWrapper {
        private final CatchupThenPushSubscriptionModel wrapped = catchupModel();
        private final SubscriptionModel subscribesWhenStarted = ManualStartSubscriptionModel.stoppedByDefault(wrapped);

        CatchupThenPushModelThatWrapsAnother() {
            super(historyOf("history"), new PushSubscriptionModel(), null);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return subscribesWhenStarted.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return subscribesWhenStarted.subscribePaused(subscriptionId, filter, startAt, action);
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            return wrapped;
        }
    }

    enum Composition {
        MANUAL_START_AROUND_CATCH_UP(() -> ManualStartSubscriptionModel.stoppedByDefault(catchupModel())),
        COMPETING_CONSUMER_AROUND_MANUAL_START_AROUND_CATCH_UP(() -> new CompetingConsumerSubscriptionModel(
                ManualStartSubscriptionModel.stoppedByDefault(catchupModel()), mock(CompetingConsumerStrategy.class))),
        MANUAL_START_AROUND_COMPETING_CONSUMER_AROUND_CATCH_UP(() -> ManualStartSubscriptionModel.stoppedByDefault(
                new CompetingConsumerSubscriptionModel(catchupModel(), mock(CompetingConsumerStrategy.class))));

        final Supplier<SubscriptionModel> model;

        Composition(Supplier<SubscriptionModel> model) {
            this.model = model;
        }
    }

    enum Annotated {
        DCB_PROJECTION(DcbProjectionConfiguration.class),
        DCB_SNAPSHOT(DcbSnapshotConfiguration.class);

        final Class<?> configuration;

        Annotated(Class<?> configuration) {
            this.configuration = configuration;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DcbSubscriptionConfiguration {
        @Bean
        DcbSubscriber dcbSubscriber() {
            return new DcbSubscriber();
        }
    }

    static class DcbSubscriber {
        @DcbSubscription(id = "dcb-on-catch-up", eventTypes = TestEvent.class)
        void on(TestEvent event, DcbEventMetadata metadata) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DcbProjectionConfiguration {
        @Bean
        DcbProjectionHolder dcbProjectionHolder() {
            return new DcbProjectionHolder();
        }
    }

    static class DcbProjectionHolder {
        @Projection(id = "dcb-projection-on-catch-up")
        DcbProjection<Integer, TestEvent, String> projection() {
            return new DcbProjection<>(countingInto("k"), DcbCriteria.types("TestEvent"));
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DcbSnapshotConfiguration {
        @SuppressWarnings("unchecked")
        @Bean
        SnapshotStore<Integer> snapshotStore() {
            return mock(SnapshotStore.class);
        }

        @Bean
        DcbEventStore dcbEventStore() {
            return mock(DcbEventStore.class);
        }

        @Bean
        DcbSnapshotHolder dcbSnapshotHolder() {
            return new DcbSnapshotHolder();
        }
    }

    static class DcbSnapshotHolder {
        @Snapshot(id = "dcb-snapshot-on-catch-up")
        DcbSnapshotView<Integer, TestEvent> snapshot() {
            return new DcbSnapshotView<>(
                    SnapshotView.<Integer, TestEvent>builder(0).on(TestEvent.class, (state, event) -> state + 1).build(),
                    DcbCriteria.types("TestEvent"));
        }
    }
}
