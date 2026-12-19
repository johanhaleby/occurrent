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
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A manual start of a {@code BACKGROUND} projection from inside another feed's handler is queued until that handler
 * returns. If the context is closed while the handler is still running, {@code close()} must stop the queued start
 * all the same: a delivery waiting on the projection's feed returns instead of waiting for a start that never comes,
 * and the catch-up never reads the store once the handler is released.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedBackgroundStartQueuedBehindAnotherHandlerIsStoppedByCloseTest {

    private static final String ID = "background-start-queued-behind-another-handler";
    private static final long BOUND_SECONDS = 5;

    @Test
    void close_releases_a_delivery_waiting_on_a_background_projection_whose_start_is_queued_behind_a_parked_handler_and_the_start_never_reads_the_store() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(BackgroundDomainFeedConfiguration.class)
                .run(context -> {
                    // Given a start of the projection queued behind a handler that stays parked
                    assertThat(context).hasNotFailed();
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> projectionFeed = context.getBean(DomainEventFeed.class);
                    CountingReader reader = context.getBean(CountingReader.class);
                    @SuppressWarnings("unchecked")
                    CloudEventConverter<TestEvent> converter = context.getBean(CloudEventConverter.class);
                    projectionFeed.liveFeedReady();
                    CountDownLatch startRequested = new CountDownLatch(1);
                    CountDownLatch releaseHandler = new CountDownLatch(1);
                    DomainEventFeed<TestEvent> handlerFeed = new DomainEventFeed<>(reader, converter, TestEvent::id);
                    handlerFeed.register("handler", event -> {
                        context.getBean(ManualStartPushSources.class).start(ID);
                        startRequested.countDown();
                        awaitUnchecked(releaseHandler);
                    }, Filter.all());
                    handlerFeed.goLive("handler");
                    Running parkedHandler = runOnVirtualThread(() -> handlerFeed.acceptAndWait(new TestEvent("start")));
                    try {
                        awaitUnchecked(startRequested);
                        Running waitingDelivery = runOnVirtualThread(() -> projectionFeed.acceptAndWait(new TestEvent("waiting")));
                        await("the delivery to wait for the projection's start").atMost(BOUND_SECONDS, SECONDS)
                                .until(() -> waitingDelivery.thread().getState() == Thread.State.WAITING);

                        // When the context is closed while the handler is still parked
                        Running closing = runOnVirtualThread(context::close);

                        // Then close() returns, the waiting delivery returns with a failure and the start never reads the store
                        closing.result().get(BOUND_SECONDS, SECONDS);
                        assertThatThrownBy(() -> waitingDelivery.result().get(BOUND_SECONDS, SECONDS))
                                .as("delivery waiting on the projection's feed after close() returned")
                                .isInstanceOf(ExecutionException.class);
                        releaseHandler.countDown();
                        parkedHandler.result().get(BOUND_SECONDS, SECONDS);
                        assertThat(reader.reads.get()).as("reads of the event store after close() returned and the handler was released").isZero();
                    } finally {
                        releaseHandler.countDown();
                        projectionFeed.stopCatchUp();
                    }
                });
    }

    private static Running runOnVirtualThread(Runnable task) {
        FutureTask<Void> result = new FutureTask<>(task, null);
        return new Running(Thread.ofVirtual().start(result), result);
    }

    record Running(Thread thread, FutureTask<Void> result) {
    }

    private static void awaitUnchecked(CountDownLatch latch) {
        try {
            assertThat(latch.await(BOUND_SECONDS * 4, SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }

    static final class CountingReader implements PositionOrderedReader {
        final AtomicInteger reads = new AtomicInteger();

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            return List.of(cloudEvent("history")).stream();
        }

        @Override
        public long currentPosition() {
            reads.incrementAndGet();
            return 1;
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class BackgroundDomainFeedConfiguration {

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
        CountingReader reader() {
            return new CountingReader();
        }

        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, CountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        BackgroundProjection backgroundProjection() {
            return new BackgroundProjection();
        }
    }

    static class BackgroundProjection {
        @Projection(id = ID, source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }
}
