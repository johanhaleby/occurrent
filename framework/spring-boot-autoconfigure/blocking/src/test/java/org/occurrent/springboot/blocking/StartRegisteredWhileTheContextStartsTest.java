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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartPosition;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.cloudEvent;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.countingInto;
import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.started;

/**
 * A start registered while the context starts, by a replay that resolves a {@code @Lazy} bean or by a
 * {@code SmartLifecycle.start()}, runs at once on the thread that registers it. A live-only subscription a replay
 * registers is subscribed before the replay goes on, and a push projection whose feed has not got
 * {@code liveFeedReady()} catches up in the background with a warning instead of holding up the start for good.
 * <p>
 * Each {@code @Lazy} bean is declared as {@code Object}, so the startup scan, which predicts a {@code @Lazy} bean from
 * its declared type, can't see its annotations. They register when the container creates the bean instead.
 * <p>
 * Container-free, because a fake reader and the real feeds are all this needs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StartRegisteredWhileTheContextStartsTest {

    private static final AtomicReference<String> registeringThread = new AtomicReference<>();

    @BeforeEach
    void forget_the_registering_thread_of_the_test_before() {
        registeringThread.set(null);
    }

    @Test
    void a_live_only_subscription_a_replay_registers_on_the_thread_starting_the_context_gets_the_event_the_replay_writes_next() {
        try (ConfigurableApplicationContext context = started(SupportConfiguration.class, ReplayWritingToALiveOnlySubscriptionConfiguration.class)) {
            assertThat(registeringThread.get()).as("premise: the thread the replay registered the subscription on").isEqualTo("context-start");

            assertThat(context.getBean("liveSubscriber", LiveSubscriber.class).received).containsExactly("written-by-the-replay");
        }
    }

    @ParameterizedTest
    @EnumSource(Replay.class)
    void a_push_projection_a_replay_registers_whose_feed_has_not_got_liveFeedReady_lets_the_context_start_with_one_warning_and_catches_up_once_liveFeedReady_is_called(Replay replay) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, replay.configuration, UnreadySecondFeedConfiguration.class, LazySecondProjectionConfiguration.class)) {
            assertThat(registeringThread.get()).as("premise: the thread the replay registered the second projection on").isEqualTo(replay.thread);
            assertThat(warnings.messages()).singleElement().asString().contains("'push-second'", "liveFeedReady()");
            ViewStateRepository<Integer, String> views = views(context);
            assertThat(views.findById("first")).as("state of the projection that registered the other").contains(1);
            assertThat(views.findById("second")).as("state before liveFeedReady()").isEmpty();

            // When
            context.getBean("secondPushModel", PushSubscriptionModel.class).liveFeedReady();

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(views.findById("second")).contains(1));
        }
    }

    @ParameterizedTest
    @EnumSource(Replay.class)
    void a_push_projection_a_replay_registers_whose_feed_got_liveFeedReady_in_its_bean_method_folds_the_history_before_the_context_has_started_and_warns_about_nothing(Replay replay) {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, replay.configuration, ReadySecondFeedConfiguration.class, LazySecondProjectionConfiguration.class)) {
            ViewStateRepository<Integer, String> views = views(context);
            assertThat(views.findById("first")).as("state of the projection that registered the other").contains(1);
            assertThat(views.findById("second")).as("state of the projection registered while the first replayed").contains(1);
            assertThat(warnings.messages()).isEmpty();
        }
    }

    @Test
    void a_push_projection_a_SmartLifecycle_start_registers_whose_feed_has_not_got_liveFeedReady_lets_the_context_start_with_one_warning_and_catches_up_once_liveFeedReady_is_called() {
        try (StartupWarnings warnings = StartupWarnings.capture();
             ConfigurableApplicationContext context = started(SupportConfiguration.class, LifecycleRegisteringConfiguration.class, UnreadySecondFeedConfiguration.class, LazySecondProjectionConfiguration.class)) {
            assertThat(warnings.messages()).singleElement().asString().contains("'push-second'", "liveFeedReady()");
            ViewStateRepository<Integer, String> views = views(context);
            assertThat(views.findById("second")).as("state before liveFeedReady()").isEmpty();

            // When
            context.getBean("secondPushModel", PushSubscriptionModel.class).liveFeedReady();

            // Then
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(views.findById("second")).contains(1));
        }
    }

    enum Replay {
        // Replays on its own catch-up thread while the thread starting the context waits for it
        PUSH_SUBSCRIPTION_MODEL(PushReplayRegisteringConfiguration.class, "occurrent-push-catchup-push-first"),
        // Replays on the thread starting the context, from the start the scan held back
        DOMAIN_EVENT_FEED(DomainEventFeedReplayRegisteringConfiguration.class, "context-start");

        final Class<?> configuration;
        final String thread;

        Replay(Class<?> configuration, String thread) {
            this.configuration = configuration;
            this.thread = thread;
        }
    }

    @SuppressWarnings("unchecked")
    private static ViewStateRepository<Integer, String> views(ApplicationContext context) {
        return context.getBean(ViewStateRepository.class);
    }

    @Configuration(proxyBeanMethods = false)
    static class PushReplayRegisteringConfiguration {
        @Bean
        PushSubscriptionModel firstPushModel() {
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            pushModel.liveFeedReady();
            return pushModel;
        }

        @Bean
        PushReplayRegistering pushReplayRegistering(ApplicationContext context) {
            return new PushReplayRegistering(context);
        }
    }

    static class PushReplayRegistering {
        private final ApplicationContext context;

        PushReplayRegistering(ApplicationContext context) {
            this.context = context;
        }

        @Projection(id = "push-first", source = Source.PUSH, subscriptionModelName = "firstPushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return registeringTheSecondProjection(context);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DomainEventFeedReplayRegisteringConfiguration {
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        DomainEventFeedReplayRegistering domainEventFeedReplayRegistering(ApplicationContext context) {
            return new DomainEventFeedReplayRegistering(context);
        }
    }

    static class DomainEventFeedReplayRegistering {
        private final ApplicationContext context;

        DomainEventFeedReplayRegistering(ApplicationContext context) {
            this.context = context;
        }

        @Projection(id = "domain-first", source = Source.PUSH, subscriptionModelName = "domainEventFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return registeringTheSecondProjection(context);
        }
    }

    // Applying an event resolves a bean nothing else has needed yet, which registers its projection
    private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> registeringTheSecondProjection(ApplicationContext context) {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "first")
                .on(TestEvent.class, (state, event) -> {
                    registeringThread.set(Thread.currentThread().getName());
                    context.getBean("secondProjection");
                    return state + 1;
                })
                .build();
    }

    @Configuration(proxyBeanMethods = false)
    static class LifecycleRegisteringConfiguration {
        @Bean
        RegistersOnStart registersOnStart(ApplicationContext context) {
            return new RegistersOnStart(context);
        }
    }

    static class RegistersOnStart implements SmartLifecycle {
        private final ApplicationContext context;
        private volatile boolean running;

        RegistersOnStart(ApplicationContext context) {
            this.context = context;
        }

        @Override
        public void start() {
            context.getBean("secondProjection");
            running = true;
        }

        @Override
        public void stop() {
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }
    }

    // Stands for a source built after the refresh, so nothing calls liveFeedReady() while the context refreshes
    @Configuration(proxyBeanMethods = false)
    static class UnreadySecondFeedConfiguration {
        @Bean
        PushSubscriptionModel secondPushModel() {
            return new PushSubscriptionModel();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ReadySecondFeedConfiguration {
        @Bean
        PushSubscriptionModel secondPushModel() {
            PushSubscriptionModel pushModel = new PushSubscriptionModel();
            pushModel.liveFeedReady();
            return pushModel;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class LazySecondProjectionConfiguration {
        @Bean
        @Lazy
        Object secondProjection() {
            return new SecondProjection();
        }
    }

    static class SecondProjection {
        @Projection(id = "push-second", source = Source.PUSH, subscriptionModelName = "secondPushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("second");
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ReplayWritingToALiveOnlySubscriptionConfiguration {
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
        }

        // Live-only, so an event it is fed before the subscription is registered is dropped
        @Bean
        PushSubscriptionModel liveModel() {
            return new PushSubscriptionModel();
        }

        @Bean
        Subscriptions<TestEvent> subscriptions(PushSubscriptionModel liveModel, CloudEventConverter<TestEvent> converter) {
            return new Subscriptions<>(liveModel, converter);
        }

        @Bean
        ReplayWriting replayWriting(ApplicationContext context, PushSubscriptionModel liveModel) {
            return new ReplayWriting(context, liveModel);
        }

        @Bean
        @Lazy
        Object liveSubscriber() {
            return new LiveSubscriber();
        }
    }

    static class ReplayWriting {
        private final ApplicationContext context;
        private final PushSubscriptionModel liveModel;

        ReplayWriting(ApplicationContext context, PushSubscriptionModel liveModel) {
            this.context = context;
            this.liveModel = liveModel;
        }

        @Projection(id = "domain-writing", source = Source.PUSH, subscriptionModelName = "domainEventFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "writing")
                    .on(TestEvent.class, (state, event) -> {
                        registeringThread.set(Thread.currentThread().getName());
                        context.getBean("liveSubscriber");
                        liveModel.accept(cloudEvent("written-by-the-replay"));
                        return state + 1;
                    })
                    .build();
        }
    }

    static class LiveSubscriber {
        final List<String> received = new CopyOnWriteArrayList<>();

        @Subscription(id = "live-only", startAt = StartPosition.NOW)
        void on(TestEvent event) {
            received.add(event.id());
        }
    }
}
