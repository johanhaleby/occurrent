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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * What the tests of a start whose catch-up waits for {@code liveFeedReady()} share. The context starts on a thread of
 * its own, so a start that waits for good fails the test on the startup assertion instead of hanging the build.
 */
final class LiveFeedReadyStartupFixture {

    static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(10);

    private LiveFeedReadyStartupFixture() {
    }

    // A start that never returns leaves its daemon thread parked, and the context with it
    static ConfigurableApplicationContext startedWithin(Duration timeout, Class<?>... configurations) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.register(configurations);
        ExecutorService starter = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().name("context-start").factory());
        try {
            Future<?> refreshed = starter.submit(context::refresh);
            assertThat(refreshed).as("the context start, which must not wait for liveFeedReady()").succeedsWithin(timeout);
        } finally {
            starter.shutdown();
        }
        return context;
    }

    static ConfigurableApplicationContext started(Class<?>... configurations) {
        return startedWithin(STARTUP_TIMEOUT, configurations);
    }

    static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    static PositionOrderedReader historyOf(String... ids) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Stream.of(ids).map(LiveFeedReadyStartupFixture::cloudEvent);
            }

            @Override
            public long currentPosition() {
                return ids.length;
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> countingInto(String key) {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> key)
                .on(TestEvent.class, (state, event) -> state + 1)
                .build();
    }

    record TestEvent(String id) {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class SupportConfiguration {

        // Answers no marker, so every catch-up replays the history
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
            return historyOf("history");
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

    /**
     * The warnings the starter logs for a start it runs in the background because its feed isn't live-feed-ready.
     */
    static final class StartupWarnings implements AutoCloseable {
        private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        private final Logger logger = (Logger) LoggerFactory.getLogger(BackgroundStartup.class);

        private StartupWarnings() {
            appender.start();
            logger.addAppender(appender);
        }

        static StartupWarnings capture() {
            return new StartupWarnings();
        }

        // The appender appends while holding its own monitor, so the copy is taken under it
        List<String> messages() {
            synchronized (appender) {
                return appender.list.stream()
                        .filter(event -> event.getLevel() == Level.WARN)
                        .map(ILoggingEvent::getFormattedMessage)
                        .toList();
            }
        }

        @Override
        public void close() {
            logger.detachAppender(appender);
            appender.stop();
        }
    }
}
