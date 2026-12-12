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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;
import org.occurrent.annotation.Catchup;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.ReadCountingReader;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.TestEvent;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.PushCatchupStatus.Failed;
import org.occurrent.springboot.common.PushCatchupStatus.Live;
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
import java.util.concurrent.atomic.AtomicReference;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.doAnswer;

/**
 * A manual {@code start(id)} of a {@code @Projection(catchup = NONE)} on a domain event feed, made from another feed's
 * fold, takes the feed live on a thread of the starter's own. A {@code stopCatchUp()} made after the start returned
 * keeps that thread from taking the feed live, also when the thread has not called {@code goLive(id)} yet.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedWithoutCatchupStartedFromAFoldThenStoppedStaysOffLiveTest {

    private static final String TRIGGER_ID = "domainEventFeedWithoutCatchupStartedFromAFoldThenStoppedStaysOffLiveTestTrigger";
    private static final String ID = "domainEventFeedWithoutCatchupStartedFromAFoldThenStoppedStaysOffLiveTest";
    private static final AtomicReference<Runnable> ON_TRIGGER_FOLD = new AtomicReference<>(() -> {
    });

    @AfterEach
    void forgetTheFoldHook() {
        ON_TRIGGER_FOLD.set(() -> {
        });
    }

    @Test
    void a_manual_feed_claims_its_id_before_start() {
        PushCatchupStatusImpl status = new PushCatchupStatusImpl();
        status.register(ID, () -> true, () -> true);

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, () -> status)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(WithoutCatchupConfiguration.class)
                .run(context -> assertThat(context.getStartupFailure()).isNotNull()
                        .hasStackTraceContaining("with id '" + ID + "' is already registered"));
    }

    @Test
    void a_failed_go_live_launch_throws_to_start_records_the_failure_and_leaves_close_nothing_to_wait_for() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(WithoutCatchupConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> trigger = context.getBean("triggerFeed", DomainEventFeed.class);
                    DomainEventFeed<?> feed = context.getBean("withoutCatchupFeed", DomainEventFeed.class);
                    sources.start(TRIGGER_ID);
                    RuntimeException failure = new IllegalStateException("cannot create thread");
                    InheritableThreadLocal<Boolean> failLaunch = new InheritableThreadLocal<>() {
                        @Override
                        protected Boolean childValue(Boolean parentValue) {
                            throw failure;
                        }
                    };
                    AtomicReference<Throwable> thrown = new AtomicReference<>();
                    ON_TRIGGER_FOLD.set(() -> {
                        failLaunch.set(true);
                        try {
                            thrown.set(catchThrowable(() -> sources.start(ID)));
                        } finally {
                            failLaunch.remove();
                        }
                    });

                    trigger.acceptAndWait(new TestEvent("trigger"));
                    var afterStart = status.of(ID);
                    long start = System.nanoTime();
                    context.close();
                    Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

                    assertAll(
                            () -> assertThat(thrown.get()).isSameAs(failure),
                            () -> assertThat(afterStart).isEqualTo(new Failed(ID, failure)),
                            () -> Mockito.verify(feed).stopCatchUp(),
                            () -> assertThat(elapsed).as("time spent closing").isLessThan(Duration.ofSeconds(2)));
                });
    }

    @Test
    void a_stop_made_after_a_start_from_a_fold_returned_keeps_the_starters_thread_from_taking_the_feed_live() throws Exception {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(WithoutCatchupConfiguration.class)
                .run(context -> {
                    // Given
                    assertThat(context).hasNotFailed();
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> triggerFeed = context.getBean("triggerFeed", DomainEventFeed.class);
                    DomainEventFeed<?> feed = context.getBean("withoutCatchupFeed", DomainEventFeed.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    sources.start(TRIGGER_ID);
                    CountDownLatch goLiveCalled = new CountDownLatch(1);
                    CountDownLatch releaseGoLive = new CountDownLatch(1);
                    AtomicReference<Thread> goingLive = new AtomicReference<>();
                    doAnswer(invocation -> {
                        if (goingLive.compareAndSet(null, Thread.currentThread())) {
                            goLiveCalled.countDown();
                            awaitLatch(releaseGoLive);
                        }
                        return invocation.callRealMethod();
                    }).when(feed).goLive(ID);
                    ON_TRIGGER_FOLD.set(() -> sources.start(ID));
                    try {
                        triggerFeed.acceptAndWait(new TestEvent("trigger"));
                        awaitLatch(goLiveCalled);

                        // When
                        feed.stopCatchUp();
                    } finally {
                        releaseGoLive.countDown();
                    }

                    // Then
                    goingLive.get().join(Duration.ofSeconds(10));
                    assertAll(
                            () -> assertThat(goingLive.get().isAlive()).as("starter's go-live thread alive").isFalse(),
                            () -> assertThat(goingLive.get()).as("thread that called goLive(id)").isNotSameAs(Thread.currentThread()),
                            () -> assertThat(feed.isReadyForLiveDelivery()).as("feed ready for live delivery after the stop").isFalse(),
                            () -> assertThat(status.of(ID)).as("status of a projection whose go-live a stop ended").isNotEqualTo(new Live(ID)));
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
    static class WithoutCatchupConfiguration {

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
        DomainEventFeed<TestEvent> triggerFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(new ReadCountingReader(), converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
        }

        // A spy, so the test can hold the starter's thread before it calls goLive(id)
        @Bean
        DomainEventFeed<TestEvent> withoutCatchupFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = Mockito.spy(new DomainEventFeed<>(new ReadCountingReader(), converter, TestEvent::id));
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        TriggerProjection triggerProjection() {
            return new TriggerProjection();
        }

        @Bean
        WithoutCatchupProjection withoutCatchupProjection() {
            return new WithoutCatchupProjection();
        }
    }

    static class TriggerProjection {
        @Projection(id = TRIGGER_ID, source = Source.PUSH, catchup = Catchup.NONE, subscriptionModelName = "triggerFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "trigger")
                    .on(TestEvent.class, (state, event) -> {
                        ON_TRIGGER_FOLD.get().run();
                        return state + 1;
                    })
                    .build();
        }
    }

    static class WithoutCatchupProjection {
        @Projection(id = ID, source = Source.PUSH, catchup = Catchup.NONE, subscriptionModelName = "withoutCatchupFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }
}
