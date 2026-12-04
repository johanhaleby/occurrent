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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.annotation.DcbSubscription;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.dcb.DcbEventMetadata;
import org.occurrent.dsl.dcb.blocking.DcbSubscriptions;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnsupportedSubscriptionFilterException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * A subscription model whose wrapper chain loops, because a wrapper reports itself or two wrappers report each other,
 * must not keep the context start going for good. The starter walks that chain when a DCB subscription registers, in
 * every startup mode, and when a subscription that waits for its catch-up asks whether the catch-up is ready. A loop
 * has no {@code CatchupThenPushSubscriptionModel}, so neither walk finds one and the start goes on to whatever it
 * does with such a model.
 * <p>
 * The context starts on a daemon thread of its own, so a start that never ends fails the test on the time bound
 * instead of hanging the build.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StartupOverWrappersThatWrapEachOtherTest {

    private static final Duration START_BOUND = Duration.ofSeconds(10);

    @ParameterizedTest
    @MethodSource("dcbSubscriptions")
    void a_dcb_subscription_on_wrappers_that_wrap_each_other_ends_the_context_start_without_refusing_the_subscription(Cycle cycle, Class<?> subscriber) {
        // Given
        SubscriptionModel model = cycle.model();

        // When
        Outcome outcome = startWithin(START_BOUND, subscriber, model, dcbSubscriptionsOn(model));

        // Then
        assertThat(outcome.startFinished()).as("the context start ended within %s over %s", START_BOUND, cycle).isTrue();
        assertThat(causesOf(outcome.failure())).as("causes of a failed start").noneMatch(UnsupportedSubscriptionFilterException.class::isInstance);
    }

    @ParameterizedTest
    @EnumSource(Cycle.class)
    void a_subscription_that_waits_for_its_catch_up_on_wrappers_that_wrap_each_other_ends_the_context_start(Cycle cycle) {
        // Given
        SubscriptionModel model = cycle.model();

        // When
        Outcome outcome = startWithin(START_BOUND, AgnosticSubscriberConfiguration.class, model, new Subscriptions<>(model, converter()));

        // Then
        assertThat(outcome.startFinished()).as("the context start ended within %s over %s", START_BOUND, cycle).isTrue();
    }

    static Stream<Arguments> dcbSubscriptions() {
        return Stream.of(Cycle.values()).flatMap(cycle -> Stream.of(
                Arguments.of(cycle, BackgroundDcbSubscriberConfiguration.class),
                Arguments.of(cycle, DefaultDcbSubscriberConfiguration.class)));
    }

    // The start runs on a daemon thread, so one that never ends leaves its thread behind and not a hung build
    private static Outcome startWithin(Duration bound, Class<?> subscriberConfiguration, SubscriptionModel model, Object subscriptions) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.register(SupportConfiguration.class, subscriberConfiguration);
        context.registerBean(SubscriptionModel.class, () -> model);
        registerSubscriptions(context, subscriptions);

        CompletableFuture<Void> refreshed = new CompletableFuture<>();
        Thread starting = new Thread(() -> {
            try {
                context.refresh();
                refreshed.complete(null);
            } catch (Throwable e) {
                refreshed.completeExceptionally(e);
            }
        }, "context-start");
        starting.setDaemon(true);
        starting.start();

        try {
            refreshed.get(bound.toMillis(), TimeUnit.MILLISECONDS);
            context.close();
            return new Outcome(true, null);
        } catch (TimeoutException e) {
            return new Outcome(false, null);
        } catch (ExecutionException e) {
            context.close();
            return new Outcome(true, e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return fail("Interrupted while waiting for the context to start", e);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void registerSubscriptions(AnnotationConfigApplicationContext context, Object subscriptions) {
        context.registerBean((Class) subscriptions.getClass(), () -> subscriptions);
    }

    private static DcbSubscriptions<TestEvent> dcbSubscriptionsOn(SubscriptionModel model) {
        return new DcbSubscriptions<>(model, converter());
    }

    private static CloudEventConverter<TestEvent> converter() {
        return new CloudEventConverter<>() {
            @Override
            public CloudEvent toCloudEvent(TestEvent domainEvent) {
                return LiveFeedReadyStartupFixture.cloudEvent(domainEvent.id());
            }

            @Override
            public TestEvent toDomainEvent(CloudEvent cloudEvent) {
                return new TestEvent(cloudEvent.getId());
            }

            @Override
            public String getCloudEventType(Class<? extends TestEvent> type) {
                return type.getSimpleName();
            }
        };
    }

    private static Stream<Throwable> causesOf(@Nullable Throwable failure) {
        return Stream.iterate(failure, Objects::nonNull, Throwable::getCause);
    }

    private record Outcome(boolean startFinished, @Nullable Throwable failure) {
    }

    enum Cycle {
        A_WRAPPER_THAT_REPORTS_ITSELF {
            @Override
            SubscriptionModel model() {
                CyclicWrapper wrapper = new CyclicWrapper();
                wrapper.wraps(wrapper);
                return wrapper;
            }
        },
        TWO_WRAPPERS_THAT_REPORT_EACH_OTHER {
            @Override
            SubscriptionModel model() {
                CyclicWrapper first = new CyclicWrapper();
                CyclicWrapper second = new CyclicWrapper();
                first.wraps(second);
                second.wraps(first);
                return first;
            }
        };

        abstract SubscriptionModel model();
    }

    @Configuration(proxyBeanMethods = false)
    static class BackgroundDcbSubscriberConfiguration {
        @Bean
        BackgroundDcbSubscriber subscriber() {
            return new BackgroundDcbSubscriber();
        }
    }

    static class BackgroundDcbSubscriber {
        @DcbSubscription(id = "dcb-background", eventTypes = TestEvent.class, startupMode = StartupMode.BACKGROUND)
        void on(TestEvent event, DcbEventMetadata metadata) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DefaultDcbSubscriberConfiguration {
        @Bean
        DefaultDcbSubscriber subscriber() {
            return new DefaultDcbSubscriber();
        }
    }

    static class DefaultDcbSubscriber {
        @DcbSubscription(id = "dcb-default", eventTypes = TestEvent.class)
        void on(TestEvent event, DcbEventMetadata metadata) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class AgnosticSubscriberConfiguration {
        @Bean
        AgnosticSubscriber subscriber() {
            return new AgnosticSubscriber();
        }
    }

    static class AgnosticSubscriber {
        @org.occurrent.annotation.Subscription(id = "agnostic-default", eventTypes = TestEvent.class)
        void on(TestEvent event) {
        }
    }

    // Reports whichever wrapper it was told to wrap, itself or another, and delegates to nothing but a started stub
    private static final class CyclicWrapper implements SubscriptionModel, SubscriptionModelWrapper {
        private volatile @Nullable SubscriptionModel wrapped;

        void wraps(SubscriptionModel wrapped) {
            this.wrapped = wrapped;
        }

        @Override
        public SubscriptionModel getWrappedSubscriptionModel() {
            SubscriptionModel model = wrapped;
            if (model == null) {
                throw new IllegalStateException("Nothing is wrapped");
            }
            return model;
        }

        // The default walks the wrapper chain without a cycle check, which this fixture must not take part in
        @Override
        public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
            return type.isInstance(this) ? Optional.of(type.cast(this)) : Optional.empty();
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }

        @Override
        public void stop() {
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return true;
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return false;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
        }

        @Override
        public void shutdown() {
        }
    }
}
