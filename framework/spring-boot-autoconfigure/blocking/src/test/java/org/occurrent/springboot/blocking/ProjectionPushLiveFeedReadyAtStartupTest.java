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
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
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
 * A {@code @Projection(source = PUSH)} that catches up and doesn't run in the background waits for its catch-up while
 * the context refreshes, and that catch-up waits for {@code liveFeedReady()}. A source built after the refresh, in an
 * {@code ApplicationRunner} for example, can't be built while the refresh waits, so the start fails at once instead.
 * <p>
 * Container-free, because a fake reader and the real push model are all this needs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ProjectionPushLiveFeedReadyAtStartupTest {

    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(10);

    @Test
    void a_default_push_projection_whose_feed_never_gets_liveFeedReady_fails_the_startup_instead_of_waiting_for_it() {
        assertTimeoutPreemptively(STARTUP_TIMEOUT, () -> runnerWith(UnreadyFeedConfiguration.class, DefaultProjectionConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("@Projection 'push-default' can't start")
                    .hasMessageContaining("ManualStartPushSources.start(\"push-default\")")
                    .hasMessageContaining("startupMode = BACKGROUND");
        }), "the context start must fail fast, not wait for liveFeedReady()");
    }

    @Test
    void a_default_push_projection_whose_feed_got_liveFeedReady_in_its_bean_method_starts_and_folds_the_history() {
        assertTimeoutPreemptively(STARTUP_TIMEOUT, () -> runnerWith(ReadyFeedConfiguration.class, DefaultProjectionConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ViewStateRepository<Integer, String> store = context.getBean(ViewStateRepository.class);
            assertThat(store.findById("k")).contains(1);
        }));
    }

    @Test
    void a_background_push_projection_whose_feed_never_gets_liveFeedReady_still_lets_the_context_start() {
        assertTimeoutPreemptively(STARTUP_TIMEOUT, () -> runnerWith(UnreadyFeedConfiguration.class, BackgroundProjectionConfiguration.class).run(context ->
                assertThat(context).hasNotFailed()));
    }

    private ApplicationContextRunner runnerWith(Class<?> feedConfiguration, Class<?> projectionConfiguration) {
        return new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(SupportConfiguration.class, feedConfiguration, projectionConfiguration);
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
    static class DefaultProjectionConfiguration {
        @Bean
        DefaultProjection defaultProjection() {
            return new DefaultProjection();
        }
    }

    static class DefaultProjection {
        @Projection(id = "push-default", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countProjection();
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
        @Projection(id = "push-background", source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countProjection();
        }
    }

    private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> countProjection() {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "k")
                .on(TestEvent.class, (state, event) -> state + 1)
                .build();
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }
}
