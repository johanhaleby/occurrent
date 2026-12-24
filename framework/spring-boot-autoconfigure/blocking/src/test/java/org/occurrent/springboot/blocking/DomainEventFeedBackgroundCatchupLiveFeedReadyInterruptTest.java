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
import org.awaitility.core.ConditionFactory;
import org.mockito.Mockito;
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
import org.occurrent.springboot.common.PushCatchupStatus;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * A {@code startupMode = BACKGROUND} catch-up that is interrupted while it waits for
 * {@code DomainEventFeed.liveFeedReady()} throws, so the registrar retries it and, once the feed is ready, the
 * projection folds its history and is recorded live. Before, the interrupted catch-up returned normally, was recorded
 * live with nothing replayed, and was never retried. A catch-up stopped at the same wait returns normally without
 * going live, and is recorded not started.
 * <p>
 * The background thread waits before any store read, and nothing a test can supply runs on it ahead of the wait. The
 * test reaches it through the one call the registrar makes on that thread first, {@code recordCatchingUp(id)} on the
 * status bean. {@link PushCatchupStatusImpl} is final, so the bean is a Mockito spy that records the calling thread and
 * then does what the real method does.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest {

    private static final String ID = "domain-feed-push-background-interrupted";

    @Test
    void a_background_catch_up_interrupted_while_it_waits_for_live_feed_ready_is_retried_and_goes_live_with_its_history() {
        AtomicReference<Thread> catchUpThread = new AtomicReference<>();
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        Mockito.doAnswer(invocation -> {
            catchUpThread.set(Thread.currentThread());
            return invocation.callRealMethod();
        }).when(status).recordCatchingUp(anyString());

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, () -> status)
                .withUserConfiguration(WaitingDomainFeedConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    ReadCountingReader reader = context.getBean(ReadCountingReader.class);

                    polling("the background catch-up thread to start").until(() -> catchUpThread.get() != null);
                    Thread thread = catchUpThread.get();
                    polling("the catch-up to wait for liveFeedReady()").until(() -> isIn(thread, "awaitPass"));
                    assertThat(status.of(ID)).as("status while the catch-up waits").isInstanceOf(PushCatchupStatus.CatchingUp.class);

                    // When it is interrupted, the registrar waits to retry and the retry waits for the live feed again.
                    // The sleep is what tells the retry from the wait the interrupt has not reached yet. A thread that
                    // ended instead is a catch-up that was not retried, which the folded count below then fails on.
                    thread.interrupt();
                    polling("the registrar to wait before its retry, or the thread to end").until(() -> !thread.isAlive() || isIn(thread, "sleep"));
                    polling("the retried catch-up to wait for liveFeedReady(), or the thread to end").until(() -> !thread.isAlive() || isIn(thread, "awaitPass"));
                    assertThat(reader.reads.get()).as("reads of the event store before liveFeedReady()").isZero();

                    // When
                    feed.liveFeedReady();

                    // Then
                    polling("the projection to be recorded live").until(() -> status.of(ID) instanceof PushCatchupStatus.Live);
                    @SuppressWarnings("unchecked")
                    ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
                    assertThat(views.findById("k")).as("events the projection folded").contains(2);
                    assertThat(status.isCaughtUp(ID)).isTrue();
                });
    }

    @Test
    void a_first_catch_up_stopped_before_live_feed_ready_is_reported_not_started() {
        AtomicReference<Thread> catchUpThread = new AtomicReference<>();
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        Mockito.doAnswer(invocation -> {
            catchUpThread.set(Thread.currentThread());
            return invocation.callRealMethod();
        }).when(status).recordCatchingUp(anyString());

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, () -> status)
                .withUserConfiguration(WaitingDomainFeedConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    ReadCountingReader reader = context.getBean(ReadCountingReader.class);

                    polling("the background catch-up thread to start").until(() -> catchUpThread.get() != null);
                    Thread thread = catchUpThread.get();
                    polling("the catch-up to wait for liveFeedReady()").until(() -> isIn(thread, "awaitPass"));

                    // When
                    feed.stopCatchUp();
                    // The status is recorded before the thread ends
                    polling("the stopped catch-up thread to end").until(() -> !thread.isAlive());

                    // Then
                    assertThat(status.of(ID)).as("status after the catch-up was stopped").isInstanceOf(PushCatchupStatus.NotStarted.class);
                    assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery").isFalse();
                    assertThat(reader.reads.get()).as("reads of the event store").isZero();

                    // When the application releases the fence and retries the replay on this thread
                    feed.liveFeedReady();
                    feed.catchUpAll();

                    // Then
                    @SuppressWarnings("unchecked")
                    ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
                    assertThat(views.findById("k")).as("events the retried catch-up folded").contains(2);
                    assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery after the retry").isTrue();
                    assertThat(status.of(ID)).as("status after the retried catch-up").isInstanceOf(PushCatchupStatus.Live.class);
                });
    }

    // Polled every millisecond, since the registrar's wait before a retry is only 100 ms and a coarser poll can miss it
    private static ConditionFactory polling(String description) {
        return await(description).atMost(20, SECONDS).pollInterval(1, MILLISECONDS);
    }

    private static boolean isIn(Thread thread, String methodNameFragment) {
        return Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().contains(methodNameFragment));
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class WaitingDomainFeedConfiguration {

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
        ReadCountingReader reader() {
            return new ReadCountingReader();
        }

        // liveFeedReady() is deliberately not called here, the test calls it
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, ReadCountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        InterruptedProjection interruptedProjection() {
            return new InterruptedProjection();
        }
    }

    static class InterruptedProjection {
        @Projection(id = ID, source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    static final class ReadCountingReader implements PositionOrderedReader {
        final AtomicInteger reads = new AtomicInteger();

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

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }
}
