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
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.PushCatchupStatus;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.occurrent.springboot.common.OccurrentProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code DomainEventFeed} twin of {@code BackgroundCatchupFailureTest}: a background domain-push catch-up that
 * fails does not fail the context either, and the failure lands in {@link PushCatchupStatus} the same way.
 * {@code BackgroundCatchupFailureTest} only exercises the {@code PushSubscriptionModel} flavour, and the domain-feed
 * background path is separate code in {@code ProjectionAnnotationRegistrar} ({@code runInBackground}, reached only
 * through {@code catchUpCollectedFeeds(..)}), so a regression there would otherwise be uncovered.
 * <p>
 * Container-free: a fake reader that throws, and the real {@code DomainEventFeed}. Unlike the reactive stack, the
 * blocking annotation post-processor scans every bean definition directly in {@code afterSingletonsInstantiated}
 * rather than gating on a {@code Subscribable} bean, so none is needed here.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DomainEventFeedBackgroundCatchupFailureTest {

    @Test
    void a_background_domain_feed_catch_up_that_fails_does_not_fail_the_context_and_the_failure_lands_in_background_catchup_failures() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(FailingDomainFeedConfiguration.class, FailingReaderConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
                    // No Awaitility dependency in this module: a manual poll matches the idiom this module's other
                    // async tests already use.
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!(status.of("domain-feed-push-background-failing") instanceof PushCatchupStatus.Failed) && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    assertThat(status.of("domain-feed-push-background-failing")).isInstanceOfSatisfying(PushCatchupStatus.Failed.class, failed ->
                            assertThat(failed.cause()).isInstanceOf(RuntimeException.class).hasMessage("replay boom"));
                    // A failed catch-up is not ready, which is the whole point of asking rather than checking a
                    // failure list for emptiness.
                    assertThat(status.isCaughtUp("domain-feed-push-background-failing")).isFalse();
                });
    }

    // The first two reads interrupt the thread and throw, as the MongoDB driver does when an interrupt reaches its
    // connection pool lock. The feed records no failure for that, so the registrar retries the catch-up with the
    // interrupt cleared, and the third read works.
    @Test
    void a_background_domain_feed_catch_up_that_fails_on_an_interrupt_is_retried_until_it_catches_up() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(FailingDomainFeedConfiguration.class, InterruptedReaderConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!status.isCaughtUp("domain-feed-push-background-failing") && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    assertThat(status.isCaughtUp("domain-feed-push-background-failing")).isTrue();
                    assertThat(context.getBean(InterruptedReaderConfiguration.class).reads).hasValue(3);
                });
    }

    // Every read interrupts the thread and throws. After 3 retries the failure is recorded, and since the feed recorded
    // none, it does not refuse events for good.
    @Test
    void a_background_domain_feed_catch_up_that_keeps_failing_on_an_interrupt_is_given_up_after_three_retries() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(FailingDomainFeedConfiguration.class, AlwaysInterruptedReaderConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!(status.of("domain-feed-push-background-failing") instanceof PushCatchupStatus.Failed) && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }
                    assertThat(status.of("domain-feed-push-background-failing")).isInstanceOfSatisfying(PushCatchupStatus.Failed.class, failed ->
                            assertThat(failed.cause()).hasMessage("read on an interrupted thread"));
                    assertThat(context.getBean(AlwaysInterruptedReaderConfiguration.class).reads).hasValue(4);
                    assertThat(context.getBean(DomainEventFeed.class).refusesPermanently()).isFalse();
                });
    }

    // The context closes while the retry waits. close() waits for the background catch-up to end, and the retry reads
    // the closing flag after its wait, so it gives up rather than replaying into a closing store.
    @Test
    void a_background_domain_feed_catch_up_that_waits_to_retry_after_an_interrupt_is_not_retried_once_the_context_closes() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(FailingDomainFeedConfiguration.class, AlwaysInterruptedReaderConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AtomicInteger reads = context.getBean(AlwaysInterruptedReaderConfiguration.class).reads;
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (reads.get() < 1 && System.nanoTime() < deadline) {
                        Thread.sleep(2);
                    }

                    context.close();

                    assertThat(reads).hasValue(1);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class FailingReaderConfiguration {
        // Fails the replay outright, rather than parking it: this test is about where the failure ends up, not
        // about timing.
        @Bean
        PositionOrderedReader failingReader() {
            return new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    throw new RuntimeException("replay boom");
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
    }

    @Configuration(proxyBeanMethods = false)
    static class InterruptedReaderConfiguration {
        final AtomicInteger reads = new AtomicInteger();

        @Bean
        PositionOrderedReader interruptedReader() {
            return new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    if (reads.incrementAndGet() <= 2) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("read on an interrupted thread");
                    }
                    return Stream.empty();
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class AlwaysInterruptedReaderConfiguration {
        final AtomicInteger reads = new AtomicInteger();

        @Bean
        PositionOrderedReader alwaysInterruptedReader() {
            return new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    reads.incrementAndGet();
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("read on an interrupted thread");
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class FailingDomainFeedConfiguration {

        @Bean
        PushCatchupStatusImpl pushCatchupStatus() {
            return new PushCatchupStatusImpl();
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

        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, PositionOrderedReader reader) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        FailingBackgroundProjection failingBackgroundProjection() {
            return new FailingBackgroundProjection();
        }
    }

    static class FailingBackgroundProjection {
        @Projection(id = "domain-feed-push-background-failing", source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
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
