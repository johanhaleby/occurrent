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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.DcbSubscription;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.dcb.DcbEventMetadata;
import org.occurrent.dsl.dcb.blocking.DcbSubscriptions;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.api.blocking.ManualStartSubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.historyOf;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.started;

/**
 * A {@code @DcbSubscription} on a {@code ManualStartSubscriptionModel} around a {@code CatchupThenPushSubscriptionModel}
 * reaches the {@code BackgroundStartup.waitsForCatchUp} call of {@code SubscriptionAnnotationRegistrar}, because the
 * manual start model returns the subscription without subscribing on the catch-up model. A {@code DcbSubscriptions}
 * built on the catch-up model itself throws at startup instead, since that model refuses a DCB filter and any start
 * other than the default. Nothing has called {@code liveFeedReady()} on the push model, so the registrar doesn't wait
 * for the start and logs one warning that names the subscription.
 * <p>
 * Under {@code occurrent.subscription.mode = manual} the registrar doesn't wait at all, so it never asks.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DcbSubscriptionOnManualStartAroundCatchupThenPushModelLiveFeedReadyAtStartupTest {

    @ParameterizedTest
    @EnumSource(Kind.class)
    void a_dcb_subscription_that_waits_for_its_start_on_a_manual_start_model_around_a_catch_up_whose_push_model_has_not_got_live_feed_ready_lets_the_context_start_with_one_warning(Kind kind) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, ModelConfiguration.class, kind.configuration)) {
            assertThat(context.isActive()).as("context started").isTrue();
            assertThat(warnings.messages()).singleElement().asString().contains("@DcbSubscription", "'" + kind.id + "'", "liveFeedReady()");
        }
    }

    enum Kind {
        WAIT_UNTIL_STARTED_WITH_THE_DEFAULT_START("dcb-wait-until-started", WaitUntilStartedConfiguration.class),
        DEFAULT_STARTUP_MODE_WITH_THE_DEFAULT_START("dcb-default-startup-mode", DefaultStartupModeConfiguration.class);

        final String id;
        final Class<?> configuration;

        Kind(String id, Class<?> configuration) {
            this.id = id;
            this.configuration = configuration;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ModelConfiguration {

        // The push model stands for a source built after the refresh, so nothing calls liveFeedReady() on it while the context refreshes
        @Bean
        SubscriptionModel subscriptionModel() {
            CatchupThenPushSubscriptionModel catchupModel = new CatchupThenPushSubscriptionModel(historyOf("history"), new PushSubscriptionModel(), null);
            return ManualStartSubscriptionModel.stoppedByDefault(catchupModel);
        }

        @Bean
        DcbSubscriptions<TestEvent> dcbSubscriptions(SubscriptionModel subscriptionModel, CloudEventConverter<TestEvent> converter) {
            return new DcbSubscriptions<>(subscriptionModel, converter);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class WaitUntilStartedConfiguration {
        @Bean
        WaitUntilStartedSubscriber waitUntilStartedSubscriber() {
            return new WaitUntilStartedSubscriber();
        }
    }

    static class WaitUntilStartedSubscriber {
        @DcbSubscription(id = "dcb-wait-until-started", eventTypes = TestEvent.class, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event, DcbEventMetadata metadata) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DefaultStartupModeConfiguration {
        @Bean
        DefaultStartupModeSubscriber defaultStartupModeSubscriber() {
            return new DefaultStartupModeSubscriber();
        }
    }

    static class DefaultStartupModeSubscriber {
        @DcbSubscription(id = "dcb-default-startup-mode", eventTypes = TestEvent.class)
        void on(TestEvent event, DcbEventMetadata metadata) {
        }
    }
}
