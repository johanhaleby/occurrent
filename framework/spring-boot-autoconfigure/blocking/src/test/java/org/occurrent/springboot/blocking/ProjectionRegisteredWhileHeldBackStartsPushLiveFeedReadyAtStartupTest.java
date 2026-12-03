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
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.NestedExceptionUtils;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;

/**
 * A {@code DomainEventFeed} projection replays on the thread refreshing the context, from the held-back start. Applying
 * an event can resolve a {@code @Lazy} bean, which registers a second projection on that same thread. That second
 * projection is held back too, so when nothing has called {@code liveFeedReady()} on its push model, the startup fails
 * instead of waiting forever.
 * <p>
 * Container-free, because a fake reader and the real push models are all this needs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ProjectionRegisteredWhileHeldBackStartsPushLiveFeedReadyAtStartupTest {

    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(10);

    @Test
    void a_push_projection_registered_by_a_replay_whose_feed_never_gets_liveFeedReady_fails_the_startup_instead_of_waiting_for_it() {
        assertTimeoutPreemptively(STARTUP_TIMEOUT, () -> runnerWith(UnreadySecondFeedConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("@Projection 'push-second' can't start")
                    .hasMessageContaining("ManualStartPushSources.start(\"push-second\")");
        }), "the context start must fail fast, not wait for liveFeedReady()");
    }

    @Test
    void a_push_projection_registered_by_a_replay_whose_feed_got_liveFeedReady_in_its_bean_method_starts_and_folds_the_history() {
        assertTimeoutPreemptively(STARTUP_TIMEOUT, () -> runnerWith(ReadySecondFeedConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ViewStateRepository<Integer, String> store = context.getBean(ViewStateRepository.class);
            assertThat(store.findById("first")).as("[state of the projection that registered the other]").contains(1);
            assertThat(store.findById("second")).as("[state of the projection registered while the first replayed]").contains(1);
        }));
    }

    private ApplicationContextRunner runnerWith(Class<?> secondFeedConfiguration) {
        return new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(SupportConfiguration.class, FirstFeedConfiguration.class, secondFeedConfiguration, ProjectionsConfiguration.class);
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class SupportConfiguration {

        @Bean
        CheckpointStorage checkpointStorage() {
            return mock(CheckpointStorage.class);
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, (id, value) -> {
                store.put(id, value);
            });
        }

        @Bean
        PositionOrderedReader reader() {
            return new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Stream.of(cloudEvent("history"));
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

        @Bean
        CloudEventConverter<TestEvent> cloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(TestEvent domainEvent) {
                    return cloudEvent(domainEvent.id());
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
    }

    @Configuration(proxyBeanMethods = false)
    static class FirstFeedConfiguration {
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, PositionOrderedReader reader) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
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
    static class ProjectionsConfiguration {
        @Bean
        FirstProjection firstProjection(ApplicationContext context) {
            return new FirstProjection(context);
        }

        // Declared as Object so the startup scan, which predicts a @Lazy bean from its declared type, can't see the
        // annotation. It registers when the container creates the bean instead.
        @Bean
        @Lazy
        Object secondProjection() {
            return new SecondProjection();
        }
    }

    static class FirstProjection {
        private final ApplicationContext context;

        FirstProjection(ApplicationContext context) {
            this.context = context;
        }

        @Projection(id = "push-first", source = Source.PUSH, subscriptionModelName = "domainEventFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "first")
                    .on(TestEvent.class, (state, event) -> {
                        // Applying an event resolves a bean nothing else has needed yet, which registers its projection
                        context.getBean("secondProjection");
                        return state + 1;
                    })
                    .build();
        }
    }

    static class SecondProjection {
        @Projection(id = "push-second", source = Source.PUSH, subscriptionModelName = "secondPushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "second")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }
}
