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
import org.occurrent.annotation.Catchup;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A catching-up domain feed projection whose reader closes the application context from inside {@code writesPosition()}
 * on the manual-start thread, and then answers true, must end up withdrawn. {@code close()} has finished by the time the
 * registration publishes the view on the feed, so a {@code liveFeedReady()} and {@code catchUpAll()} from the application
 * afterwards read nothing from the store of the closed context and leave the view empty.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedManualStartClosingTheContextFromItsReaderIsWithdrawnTest {

    private static final String ID = "manual-start-closing-from-reader";

    @Test
    void a_feed_registered_by_a_manual_start_whose_reader_closed_the_context_is_withdrawn() throws Exception {
        // Given
        AtomicReference<Throwable> startFailure = new AtomicReference<>();

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(CatchingUpDomainFeedConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    ClosingReader reader = context.getBean(ClosingReader.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    @SuppressWarnings("unchecked")
                    ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
                    assertThat(sources.pendingIds()).as("push sources withheld by manual mode").containsExactly(ID);

                    Thread startThread = new Thread(() -> {
                        try {
                            sources.start(ID);
                        } catch (Throwable t) {
                            startFailure.set(t);
                        }
                    }, "manual-start");
                    startThread.setDaemon(true);

                    // When start(id) asks the reader whether it writes positions, and the reader closes the context on that thread
                    reader.closeOnceOnThread(startThread, context::close);
                    startThread.start();
                    startThread.join(20_000);

                    assertThat(startThread.isAlive()).as("the start thread still running after 20 seconds").isFalse();
                    assertThat(reader.closedTheContext.get()).as("the reader reached writesPosition() on the start thread and closed the context").isTrue();
                    assertThat(startFailure.get()).as("failure of start(id)").isNull();
                    assertThat(reader.reads.get()).as("reads of the event store until the application asks for a catch-up").isZero();

                    // And the application, which owns the feed, asks for the catch-up after the context closed
                    feed.liveFeedReady();
                    feed.catchUpAll();

                    // Then the feed was withdrawn before it held the view, so the catch-up reads nothing and the view stays empty
                    assertThat(reader.reads.get()).as("reads of the event store after liveFeedReady() and catchUpAll() on a feed whose reader closed the context").isZero();
                    assertThat(views.findById("k")).as("view of a projection on a feed whose reader closed the context").isEmpty();
                });
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }

    // On the thread it was told about, the first writesPosition() call runs the given close action and then answers true.
    // The store holds two events, so a catch-up that runs reads them and the view would not stay empty.
    static final class ClosingReader implements PositionOrderedReader {
        final AtomicInteger reads = new AtomicInteger();
        final AtomicBoolean closedTheContext = new AtomicBoolean();
        private final AtomicReference<Thread> closeOn = new AtomicReference<>();
        private volatile Runnable close = () -> {
        };

        void closeOnceOnThread(Thread thread, Runnable close) {
            this.close = close;
            closeOn.set(thread);
        }

        @Override
        public boolean writesPosition() {
            if (Thread.currentThread() == closeOn.get() && closedTheContext.compareAndSet(false, true)) {
                close.run();
            }
            return true;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            return List.of(cloudEvent("history-1"), cloudEvent("history-2")).stream();
        }

        @Override
        public long currentPosition() {
            reads.incrementAndGet();
            return 2;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class CatchingUpDomainFeedConfiguration {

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
        ClosingReader reader() {
            return new ClosingReader();
        }

        // liveFeedReady() is deliberately not called here, the test calls it after close()
        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, ClosingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        CatchingUpProjection catchingUpProjection() {
            return new CatchingUpProjection();
        }
    }

    static class CatchingUpProjection {
        @Projection(id = ID, source = Source.PUSH, catchup = Catchup.FROM_EVENT_STORE)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }
}
