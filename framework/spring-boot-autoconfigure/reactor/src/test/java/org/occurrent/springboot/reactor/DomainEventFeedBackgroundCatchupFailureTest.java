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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.reactor.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.PushCatchupStatus;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.api.reactor.Subscribable;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * The {@code DomainEventFeed} twin of {@code BackgroundCatchupFailureTest}: a background domain-push catch-up that
 * fails does not fail the context either, and the failure lands in {@link PushCatchupStatus} the same way.
 * {@code BackgroundCatchupFailureTest} only exercises the {@code PushSubscriptionModel} flavour, and the domain-feed
 * background path is separate code in {@code ProjectionAnnotationRegistrar} ({@code catchUpCollectedFeeds()}), so a
 * regression there would otherwise be uncovered.
 * <p>
 * Container-free: a fake reader whose replay errors, a mocked {@code Subscribable} (required only so annotation
 * processing does not skip early, since a {@code DomainEventFeed} is not itself a {@code Subscribable}), and the
 * real {@code DomainEventFeed}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DomainEventFeedBackgroundCatchupFailureTest {

    @Test
    void a_background_domain_feed_catch_up_that_fails_does_not_fail_the_context_and_the_failure_lands_in_background_catchup_failures() {
        new ApplicationContextRunner()
                .withBean(OccurrentReactiveAnnotationBeanPostProcessor.class, OccurrentReactiveAnnotationBeanPostProcessor::new)
                .withUserConfiguration(FailingDomainFeedConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
                    // No Awaitility dependency in this module: a manual poll matches the idiom this module's other
                    // async tests already use.
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!(status.of("domain-feed-push-background-failing-reactive") instanceof PushCatchupStatus.Failed) && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    assertThat(status.of("domain-feed-push-background-failing-reactive")).isInstanceOfSatisfying(PushCatchupStatus.Failed.class, failed ->
                            assertThat(failed.cause()).isInstanceOf(RuntimeException.class).hasMessage("replay boom"));
                    // A failed catch-up is not ready, which is the whole point of asking rather than checking a
                    // failure list for emptiness.
                    assertThat(status.isCaughtUp("domain-feed-push-background-failing-reactive")).isFalse();
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class FailingDomainFeedConfiguration {

        @Bean
        PushCatchupStatusImpl pushCatchupStatus() {
            return new PushCatchupStatusImpl();
        }

        // A DomainEventFeed is not itself a Subscribable, unlike PushSubscriptionModel, so without this bean
        // afterSingletonsInstantiated's early-return guard would skip annotation processing entirely.
        @Bean
        Subscribable subscribable() {
            return mock(Subscribable.class);
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, store::put);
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

        // Fails the replay outright, rather than parking it: this test is about where the failure ends up, not
        // about timing.
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter) {
            PositionOrderedReader reader = new PositionOrderedReader() {
                @Override
                public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Flux.error(new RuntimeException("replay boom"));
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
            var feed = new DomainEventFeed<>(reader, converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        FailingBackgroundProjection failingBackgroundProjection() {
            return new FailingBackgroundProjection();
        }
    }

    static class FailingBackgroundProjection {
        @Projection(id = "domain-feed-push-background-failing-reactive", source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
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
