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
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.ReadCountingReader;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.TestEvent;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code @Projection(catchup = NONE)} on a domain event feed is registered by the starter, so {@code close()}
 * withdraws it as it withdraws a catching-up one. A catch-up asked for on the feed bean after {@code close()} then
 * returns at once, and does not replay the store into the view.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedWithoutCatchupIsWithdrawnOnCloseTest {

    @Test
    void a_catch_up_asked_for_after_close_on_a_projection_without_catch_up_does_not_replay_the_store_into_the_view() {
        // Given
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.registerBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new);
        context.register(WithoutCatchupConfiguration.class);
        context.refresh();
        try {
            @SuppressWarnings("unchecked")
            DomainEventFeed<TestEvent> feed = context.getBean(DomainEventFeed.class);
            ReadCountingReader reader = context.getBean(ReadCountingReader.class);
            AtomicInteger applied = context.getBean(AtomicInteger.class);
            feed.liveFeedReady();
            await("the projection to have gone live").atMost(20, SECONDS).until(feed::isReadyForLiveDelivery);
            assertThat(applied).as("events the view applied before close(), none since there is no catch-up").hasValue(0);
            context.close();
            int readsWhenClosed = reader.reads.get();

            // When
            feed.catchUpAll();

            // Then
            assertThat(applied).as("events the stored history put into the view after close()").hasValue(0);
            assertThat(reader.reads).as("reads of the event store after close()").hasValue(readsWhenClosed);
        } finally {
            context.close();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class WithoutCatchupConfiguration {

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, store::put);
        }

        @Bean
        AtomicInteger applied() {
            return new AtomicInteger();
        }

        @Bean
        CloudEventConverter<TestEvent> cloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(TestEvent domainEvent) {
                    return v1().withId(domainEvent.id()).withSource(java.net.URI.create("urn:test")).withType("TestEvent").build();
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
        ReadCountingReader reader() {
            return new ReadCountingReader();
        }

        // liveFeedReady() is deliberately not called here, the test calls it
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, ReadCountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        WithoutCatchupProjection withoutCatchupProjection(AtomicInteger applied) {
            return new WithoutCatchupProjection(applied);
        }
    }

    static class WithoutCatchupProjection {
        private final AtomicInteger applied;

        WithoutCatchupProjection(AtomicInteger applied) {
            this.applied = applied;
        }

        @Projection(id = "without-catch-up", source = Source.PUSH, catchup = Catchup.NONE)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> {
                        applied.incrementAndGet();
                        return state + 1;
                    })
                    .build();
        }
    }
}
