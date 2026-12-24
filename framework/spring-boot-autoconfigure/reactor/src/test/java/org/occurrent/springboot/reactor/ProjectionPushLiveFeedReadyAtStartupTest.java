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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.reactor.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.Subscribable;
import org.occurrent.subscription.push.reactor.PushSubscriptionModel;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

@DisplayName("ProjectionPushLiveFeedReadyAtStartup")
@DisplayNameGeneration(ReplaceUnderscores.class)
// A start that waited for the catch-up would never return, since only the test body calls liveFeedReady()
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ProjectionPushLiveFeedReadyAtStartupTest {

    @ParameterizedTest
    @EnumSource(Feed.class)
    void a_projection_whose_feed_has_not_got_liveFeedReady_lets_the_context_start_and_catches_up_once_it_is_called(Feed feed) {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger logger = (Logger) LoggerFactory.getLogger(BackgroundStartup.class);
        logger.addAppender(appender);
        try {
            new ApplicationContextRunner()
                    .withBean(OccurrentReactiveAnnotationBeanPostProcessor.class, OccurrentReactiveAnnotationBeanPostProcessor::new)
                    .withUserConfiguration(SupportConfiguration.class, feed.configuration)
                    .run(context -> {
                        // Given
                        assertThat(context).hasNotFailed();
                        assertThat(warnings(appender)).singleElement().asString().contains("'" + feed.projectionId + "'", "liveFeedReady()");
                        @SuppressWarnings("unchecked")
                        ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
                        assertThat(views.findById("k")).as("state before liveFeedReady()").isEmpty();

                        // When
                        feed.liveFeedReady.accept(context);

                        // Then
                        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(views.findById("k")).contains(1));
                    });
        } finally {
            logger.detachAppender(appender);
        }
    }

    private static List<String> warnings(ListAppender<ILoggingEvent> appender) {
        // The appender appends while holding its own monitor, so the copy is taken under it
        synchronized (appender) {
            return appender.list.stream()
                    .filter(event -> event.getLevel() == Level.WARN)
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList();
        }
    }

    enum Feed {
        PUSH_SUBSCRIPTION_MODEL("push-unready", PushModelConfiguration.class,
                context -> context.getBean(PushSubscriptionModel.class).liveFeedReady()),
        DOMAIN_EVENT_FEED("domain-feed-unready", DomainEventFeedConfiguration.class,
                context -> context.getBean(DomainEventFeed.class).liveFeedReady());

        final String projectionId;
        final Class<?> configuration;
        final Consumer<ApplicationContext> liveFeedReady;

        Feed(String projectionId, Class<?> configuration, Consumer<ApplicationContext> liveFeedReady) {
            this.projectionId = projectionId;
            this.configuration = configuration;
            this.liveFeedReady = liveFeedReady;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class SupportConfiguration {

        @Bean
        PositionOrderedReader reader() {
            return new PositionOrderedReader() {
                @Override
                public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Flux.just(cloudEvent("history"));
                }

                @Override
                public Mono<Long> currentPosition() {
                    return Mono.just(1L);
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

        @Bean
        CheckpointStorage checkpointStorage() {
            return new CheckpointStorage() {
                @Override
                public Mono<Checkpoint> read(String subscriptionId) {
                    return Mono.empty();
                }

                @Override
                public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                    return Mono.just(checkpoint);
                }

                @Override
                public Mono<Long> writeVersion(String subscriptionId) {
                    return Mono.empty();
                }

                @Override
                public Mono<Void> delete(String subscriptionId) {
                    return Mono.empty();
                }
            };
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, (id, value) -> {
                store.put(id, value);
            });
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class PushModelConfiguration {
        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }

        @Bean
        PushModelProjection pushModelProjection() {
            return new PushModelProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DomainEventFeedConfiguration {
        // A DomainEventFeed is not a Subscribable, and without one the registrar skips its annotation scan
        @Bean
        Subscribable subscribable() {
            return mock(Subscribable.class);
        }

        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<TestEvent> converter) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        DomainEventFeedProjection domainEventFeedProjection() {
            return new DomainEventFeedProjection();
        }
    }

    static class PushModelProjection {
        @Projection(id = "push-unready", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countProjection();
        }
    }

    static class DomainEventFeedProjection {
        @Projection(id = "domain-feed-unready", source = Source.PUSH, subscriptionModelName = "domainEventFeed")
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
