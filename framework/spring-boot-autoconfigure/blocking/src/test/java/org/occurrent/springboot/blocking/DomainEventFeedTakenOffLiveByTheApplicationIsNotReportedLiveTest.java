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
import org.occurrent.springboot.common.PushCatchupStatus.Failed;
import org.occurrent.springboot.common.PushCatchupStatus.Live;
import org.occurrent.springboot.common.PushCatchupStatus.NotStarted;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A catching-up {@code @Projection} on a domain event feed is reported {@link Live} only while its feed is live, so a
 * {@code catchUp(id)} the application makes after the starter took the feed live is not reported live from what the
 * starter's catch-up did.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedTakenOffLiveByTheApplicationIsNotReportedLiveTest {

    private static final String ID = "domainEventFeedTakenOffLiveByTheApplicationIsNotReportedLiveTest";

    @Test
    void a_projection_whose_feed_the_application_catches_up_again_is_not_reported_live_while_that_catch_up_replays() {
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
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    HoldingReader reader = context.getBean(HoldingReader.class);
                    feed.liveFeedReady();
                    context.getBean(ManualStartPushSources.class).start(ID);
                    assertThat(status.of(ID)).as("status once the starter took the feed live").isEqualTo(new Live(ID));
                    CountDownLatch replaying = new CountDownLatch(1);
                    CountDownLatch releaseReplay = new CountDownLatch(1);
                    reader.onRead.set(() -> {
                        replaying.countDown();
                        awaitLatch(releaseReplay);
                    });

                    // When the application catches the feed up again
                    FutureTask<Void> catchUp = new FutureTask<>(() -> feed.catchUp(ID), null);
                    Thread catchingUp = new Thread(catchUp, "application-catch-up");
                    catchingUp.setDaemon(true);
                    catchingUp.start();
                    try {
                        awaitLatch(replaying);

                        // Then
                        assertAll(
                                () -> assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery while the application's catch-up replays").isFalse(),
                                () -> assertThat(status.of(ID)).as("status while the application's catch-up replays").isEqualTo(new NotStarted(ID)));
                    } finally {
                        releaseReplay.countDown();
                    }
                    assertThat(catchUp).as("the application's catch-up").succeedsWithin(Duration.ofSeconds(10));
                    assertThat(status.of(ID)).as("status once the application's catch-up took the feed live").isEqualTo(new Live(ID));
                });
    }

    @Test
    void a_projection_whose_feed_the_application_catches_up_again_is_reported_failed_once_that_catch_up_fails_for_good() {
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
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    HoldingReader reader = context.getBean(HoldingReader.class);
                    feed.liveFeedReady();
                    context.getBean(ManualStartPushSources.class).start(ID);
                    assertThat(status.of(ID)).as("status once the starter took the feed live").isEqualTo(new Live(ID));
                    reader.onRead.set(() -> {
                        throw new IllegalStateException("store unavailable");
                    });

                    // When the application catches the feed up again
                    Throwable failure = catchThrowable(() -> feed.catchUp(ID));

                    // Then
                    assertAll(
                            () -> assertThat(failure).as("failure of the application's catch-up").isNotNull(),
                            () -> assertThat(feed.refusesPermanently()).as("feed refuses every event for good").isTrue(),
                            () -> assertThat(status.of(ID)).as("status once the application's catch-up failed for good").isInstanceOf(Failed.class));
                });
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, SECONDS)) {
                throw new AssertionError("latch not released within 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for a latch", e);
        }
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
        HoldingReader reader() {
            return new HoldingReader();
        }

        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, HoldingReader reader) {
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

    // Runs the hook as the history is read
    static final class HoldingReader implements PositionOrderedReader {
        final AtomicReference<Runnable> onRead = new AtomicReference<>(() -> {
        });

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Stream.of("history-1").map(HoldingReader::cloudEvent).peek(event -> onRead.get().run());
        }

        @Override
        public long currentPosition() {
            return 1;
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
