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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.started;

/**
 * A {@code @Subscription} that waits for its start, on a {@code CatchupThenPushSubscriptionModel} the application
 * declares itself, used as it is or behind a {@code SubscriptionModelWrapper}. The catch-up replays nothing until
 * {@code liveFeedReady()} is called on the push model it wraps, so a push model nothing has called it on when the start
 * runs has the start run in the background with a warning, and a ready one has it wait as before.
 * <p>
 * Container-free, because a fake reader and the real models are all this needs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SubscriptionOnCatchupThenPushModelLiveFeedReadyAtStartupTest {

    @ParameterizedTest
    @EnumSource(Model.class)
    void a_waiting_subscription_whose_push_model_has_not_got_liveFeedReady_lets_the_context_start_with_one_warning_and_catches_up_once_liveFeedReady_is_called(Model model) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, UnreadyPushModelConfiguration.class, CatchupModelConfiguration.class,
                     model.subscriptionsConfiguration, SubscriberConfiguration.class)) {
            assertThat(warnings.messages()).singleElement().asString().contains("'catching-up'", "liveFeedReady()");
            Subscriber subscriber = context.getBean(Subscriber.class);
            assertThat(subscriber.received).as("events before liveFeedReady()").isEmpty();

            // When
            context.getBean(PushSubscriptionModel.class).liveFeedReady();

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(subscriber.received).containsExactly("history"));
        }
    }

    @ParameterizedTest
    @EnumSource(Model.class)
    void a_waiting_subscription_whose_push_model_got_liveFeedReady_in_its_bean_method_catches_up_before_the_context_has_started_and_warns_about_nothing(Model model) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, ReadyPushModelConfiguration.class, CatchupModelConfiguration.class,
                     model.subscriptionsConfiguration, SubscriberConfiguration.class)) {
            assertThat(context.getBean(Subscriber.class).received).containsExactly("history");
            assertThat(warnings.messages()).isEmpty();
        }
    }

    enum Model {
        DECLARED(DeclaredModelSubscriptionsConfiguration.class),
        WRAPPED(WrappedModelSubscriptionsConfiguration.class);

        final Class<?> subscriptionsConfiguration;

        Model(Class<?> subscriptionsConfiguration) {
            this.subscriptionsConfiguration = subscriptionsConfiguration;
        }
    }

    // Stands for a source built after the refresh, so nothing calls liveFeedReady() while the context refreshes
    @Configuration(proxyBeanMethods = false)
    static class UnreadyPushModelConfiguration {
        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ReadyPushModelConfiguration {
        @Bean
        PushSubscriptionModel pushModel() {
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            pushModel.liveFeedReady();
            return pushModel;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CatchupModelConfiguration {
        // No marker, so it replays the history on every subscribe
        @Bean
        CatchupThenPushSubscriptionModel catchupModel(PositionOrderedReader reader, PushSubscriptionModel pushModel) {
            return new CatchupThenPushSubscriptionModel(reader, pushModel, null);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DeclaredModelSubscriptionsConfiguration {
        @Bean
        Subscriptions<TestEvent> subscriptions(CatchupThenPushSubscriptionModel catchupModel, CloudEventConverter<TestEvent> converter) {
            return new Subscriptions<>(catchupModel, converter);
        }
    }

    // The wrapper isn't a bean, so the context shuts the catch-up model down once
    @Configuration(proxyBeanMethods = false)
    static class WrappedModelSubscriptionsConfiguration {
        @Bean
        Subscriptions<TestEvent> subscriptions(CatchupThenPushSubscriptionModel catchupModel, CloudEventConverter<TestEvent> converter) {
            return new Subscriptions<>(wrapping(catchupModel), converter);
        }
    }

    private static SubscriptionModel wrapping(SubscriptionModel wrapped) {
        return (SubscriptionModel) Proxy.newProxyInstance(SubscriptionModel.class.getClassLoader(), new Class<?>[]{SubscriptionModel.class, SubscriptionModelWrapper.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getWrappedSubscriptionModel")) {
                        return wrapped;
                    }
                    try {
                        return method.invoke(wrapped, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class SubscriberConfiguration {
        @Bean
        Subscriber subscriber() {
            return new Subscriber();
        }
    }

    static class Subscriber {
        final List<String> received = new CopyOnWriteArrayList<>();

        @Subscription(id = "catching-up")
        void on(TestEvent event) {
            received.add(event.id());
        }
    }
}
