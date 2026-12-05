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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.countingInto;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.started;

/**
 * A {@code @Projection(source = PUSH)} that catches up and waits for its catch-up, on a {@code PushSubscriptionModel}
 * or a {@code DomainEventFeed}. The catch-up replays nothing until {@code liveFeedReady()} is called, so a feed nothing
 * has called it on when the start runs, such as one a source built after the refresh feeds, has the start run in the
 * background with a warning, and a ready feed has it wait as before.
 * <p>
 * Container-free, because a fake reader and the real feeds are all this needs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ProjectionPushLiveFeedReadyAtStartupTest {

    @ParameterizedTest
    @EnumSource(Feed.class)
    void a_waiting_projection_whose_feed_has_not_got_liveFeedReady_lets_the_context_start_with_one_warning_and_catches_up_once_liveFeedReady_is_called(Feed feed) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, feed.unreadyConfiguration, feed.projectionConfiguration)) {
            assertThat(warnings.messages()).singleElement().asString().contains("'" + feed.projectionId + "'", "liveFeedReady()");
            ViewStateRepository<Integer, String> views = views(context);
            assertThat(views.findById("k")).as("state before liveFeedReady()").isEmpty();

            // When
            feed.liveFeedReady.accept(context);

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(views.findById("k")).contains(1));
        }
    }

    @ParameterizedTest
    @EnumSource(Feed.class)
    void a_waiting_projection_whose_feed_got_liveFeedReady_in_its_bean_method_folds_the_history_before_the_context_has_started_and_warns_about_nothing(Feed feed) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, feed.readyConfiguration, feed.projectionConfiguration)) {
            assertThat(views(context).findById("k")).as("state once the context has started").contains(1);
            assertThat(warnings.messages()).isEmpty();
        }
    }

    @Test
    void a_background_push_projection_whose_feed_has_not_got_liveFeedReady_lets_the_context_start_without_a_warning() {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext ignored = started(SupportConfiguration.class, UnreadyPushModelConfiguration.class, BackgroundProjectionConfiguration.class)) {
            assertThat(warnings.messages()).isEmpty();
        }
    }

    enum Feed {
        PUSH_SUBSCRIPTION_MODEL("push-default", UnreadyPushModelConfiguration.class, ReadyPushModelConfiguration.class, PushModelProjectionConfiguration.class,
                context -> context.getBean(PushSubscriptionModel.class).liveFeedReady()),
        DOMAIN_EVENT_FEED("domain-feed-push-default", UnreadyDomainEventFeedConfiguration.class, ReadyDomainEventFeedConfiguration.class, DomainEventFeedProjectionConfiguration.class,
                context -> context.getBean(DomainEventFeed.class).liveFeedReady());

        final String projectionId;
        final Class<?> unreadyConfiguration;
        final Class<?> readyConfiguration;
        final Class<?> projectionConfiguration;
        final Consumer<ApplicationContext> liveFeedReady;

        Feed(String projectionId, Class<?> unreadyConfiguration, Class<?> readyConfiguration, Class<?> projectionConfiguration, Consumer<ApplicationContext> liveFeedReady) {
            this.projectionId = projectionId;
            this.unreadyConfiguration = unreadyConfiguration;
            this.readyConfiguration = readyConfiguration;
            this.projectionConfiguration = projectionConfiguration;
            this.liveFeedReady = liveFeedReady;
        }
    }

    @SuppressWarnings("unchecked")
    private static ViewStateRepository<Integer, String> views(ApplicationContext context) {
        return context.getBean(ViewStateRepository.class);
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
    static class UnreadyDomainEventFeedConfiguration {
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<TestEvent> converter) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ReadyDomainEventFeedConfiguration {
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class PushModelProjectionConfiguration {
        @Bean
        PushModelProjection pushModelProjection() {
            return new PushModelProjection();
        }
    }

    static class PushModelProjection {
        @Projection(id = "push-default", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DomainEventFeedProjectionConfiguration {
        @Bean
        DomainEventFeedProjection domainEventFeedProjection() {
            return new DomainEventFeedProjection();
        }
    }

    static class DomainEventFeedProjection {
        @Projection(id = "domain-feed-push-default", source = Source.PUSH, subscriptionModelName = "domainEventFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class BackgroundProjectionConfiguration {
        @Bean
        BackgroundProjection backgroundProjection() {
            return new BackgroundProjection();
        }
    }

    static class BackgroundProjection {
        @Projection(id = "push-background", source = Source.PUSH, subscriptionModelName = "pushModel", startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }
}
