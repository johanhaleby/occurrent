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
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.TestEvent;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.PushCatchupStatus.Live;
import org.occurrent.springboot.common.PushCatchupStatus.NotStarted;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A manual {@code start(id)} of a catching-up {@code @Projection} on a domain event feed whose catch-up a
 * {@code stopCatchUp()} ends before the feed is live records the projection as not started, since nothing replays it
 * again until something starts it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedCatchUpStoppedBeforeLiveIsRecordedAsNotStartedTest {

    private static final String ID = "domainEventFeedCatchUpStoppedBeforeLiveIsRecordedAsNotStartedTest";

    // Red on 7080be4563: the stopped catch-up leaves the status at CatchingUp
    @Test
    void a_catch_up_a_stop_ends_before_the_feed_is_live_is_recorded_as_not_started() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(CatchingUpConfiguration.class)
                .run(context -> {
                    // Given
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    StoppingReader reader = context.getBean(StoppingReader.class);
                    reader.onFirstEventRead.set(feed::stopCatchUp);
                    feed.liveFeedReady();

                    // When the catch-up that start(id) runs is stopped while it replays
                    sources.start(ID);

                    // Then
                    assertAll(
                            () -> assertThat(reader.firstEventRead).as("the first event of the history read").isTrue(),
                            () -> assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery").isFalse(),
                            () -> assertThat(status.of(ID)).as("status of a projection whose catch-up a stop ended").isEqualTo(new NotStarted(ID)));
                });
    }

    @Test
    void a_catch_up_the_application_makes_after_the_stopped_one_takes_the_feed_live_and_is_reported_as_live() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(CatchingUpConfiguration.class)
                .run(context -> {
                    // Given the starter's catch-up stopped before the feed was live
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    StoppingReader reader = context.getBean(StoppingReader.class);
                    reader.onFirstEventRead.set(feed::stopCatchUp);
                    feed.liveFeedReady();
                    sources.start(ID);
                    assertThat(status.of(ID)).as("status before the application catches up").isEqualTo(new NotStarted(ID));
                    reader.onFirstEventRead.set(() -> {
                    });

                    // When the application catches the feed up outside any fold
                    feed.catchUp(ID);

                    // Then
                    assertAll(
                            () -> assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery").isTrue(),
                            () -> assertThat(status.of(ID)).as("status of a projection the application took live").isEqualTo(new Live(ID)),
                            () -> assertThat(status.isCaughtUp(ID)).as("projection caught up").isTrue());
                });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class CatchingUpConfiguration {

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
                    return v1().withId(domainEvent.id()).withSource(URI.create("urn:test")).withType("TestEvent").build();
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
        StoppingReader reader() {
            return new StoppingReader();
        }

        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, StoppingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        CatchingUpProjection projection() {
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

    // Runs the hook once the first event of the history is read, so the replay notices the stop at the second event
    static final class StoppingReader implements PositionOrderedReader {
        final AtomicReference<Runnable> onFirstEventRead = new AtomicReference<>(() -> {
        });
        volatile boolean firstEventRead;

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Stream.of("history-1", "history-2").map(StoppingReader::cloudEvent).peek(event -> {
                if (event.getId().equals("history-1")) {
                    firstEventRead = true;
                    onFirstEventRead.get().run();
                }
            });
        }

        @Override
        public long currentPosition() {
            return 2;
        }

        @Override
        public boolean writesPosition() {
            return true;
        }

        private static CloudEvent cloudEvent(String id) {
            return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
        }
    }
}
