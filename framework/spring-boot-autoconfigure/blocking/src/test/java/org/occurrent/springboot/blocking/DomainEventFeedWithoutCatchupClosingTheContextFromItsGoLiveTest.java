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
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.ReadCountingReader;
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.TestEvent;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.doAnswer;

/**
 * A manual {@code start(id)} of a {@code @Projection(catchup = NONE)} on a domain event feed takes the feed live on
 * the calling thread, and the go-live folds what the feed held. A fold there that closes the context does not wait for
 * that go-live, which returns only once the fold has, and {@code close()} still waits for the other catch-ups it
 * stopped.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedWithoutCatchupClosingTheContextFromItsGoLiveTest {

    private static final String ID = "domainEventFeedWithoutCatchupClosingTheContextFromItsGoLiveTest";
    private static final String OTHER_ID = "domainEventFeedWithoutCatchupClosingTheContextFromItsGoLiveTestOther";
    private static final AtomicReference<Runnable> ON_FOLD = new AtomicReference<>(() -> {
    });

    @AfterEach
    void forgetTheFoldHook() {
        ON_FOLD.set(() -> {
        });
    }

    // Red on 4ae743a27a: close() waited for the go-live running its own fold, so it spent the whole 5 second budget
    @Test
    void close_called_from_a_fold_of_the_go_live_a_manual_start_runs_returns_without_waiting_for_that_go_live_and_still_waits_for_the_stopped_catch_up_of_another_projection() {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(ClosingConfiguration.class)
                .run(context -> {
                    // Given
                    assertThat(context).hasNotFailed();
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> feed = context.getBean("withoutCatchupFeed", DomainEventFeed.class);
                    DomainEventFeed<?> otherFeed = context.getBean("otherFeed", DomainEventFeed.class);
                    HeldUntilReleasedReader otherReader = context.getBean(HeldUntilReleasedReader.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    AtomicBoolean otherCatchUpReturned = new AtomicBoolean();
                    doAnswer(invocation -> {
                        try {
                            return invocation.callRealMethod();
                        } finally {
                            otherCatchUpReturned.set(true);
                        }
                    }).when(otherFeed).catchUp(OTHER_ID);
                    Thread startingOther = new Thread(() -> sources.start(OTHER_ID), "starts-other");
                    startingOther.setDaemon(true);
                    startingOther.start();
                    awaitLatch(otherReader.readStarted);
                    doAnswer(invocation -> {
                        Thread feedingHeld = new Thread(() -> feed.acceptAndWait(new TestEvent("held")), "feeds-held");
                        feedingHeld.setDaemon(true);
                        feedingHeld.start();
                        awaitWaiting(feedingHeld);
                        return invocation.callRealMethod();
                    }).when(feed).goLive(ID);
                    AtomicReference<Duration> closeTook = new AtomicReference<>();
                    AtomicBoolean otherReturnedWhenClosed = new AtomicBoolean();
                    ON_FOLD.set(() -> {
                        otherReader.releaseOnceWaitedForBy(Thread.currentThread());
                        long start = System.nanoTime();
                        ((ConfigurableApplicationContext) context).close();
                        closeTook.set(Duration.ofNanos(System.nanoTime() - start));
                        otherReturnedWhenClosed.set(otherCatchUpReturned.get());
                    });

                    // When
                    sources.start(ID);

                    // Then
                    assertAll(
                            () -> assertThat(closeTook.get()).as("time close() took, called from the fold of the held event").isNotNull().isLessThan(Duration.ofSeconds(2)),
                            () -> assertThat(otherReturnedWhenClosed).as("the other projection's stopped catch-up returned when close() did").isTrue());
                });
    }

    private static void awaitWaiting(Thread thread) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError(thread.getName() + " not waiting within 10 seconds");
            }
            Thread.onSpinWait();
        }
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

    // Holds the catch-up's read through interrupts, so it ends only once the closing thread waits for its task
    static final class HeldUntilReleasedReader implements PositionOrderedReader {
        final CountDownLatch readStarted = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        void releaseOnceWaitedForBy(Thread closing) {
            Thread releasing = new Thread(() -> {
                long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                while (!waitsForATask(closing) && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
                release.countDown();
            }, "releases-other-read");
            releasing.setDaemon(true);
            releasing.start();
        }

        private static boolean waitsForATask(Thread thread) {
            return Arrays.stream(thread.getStackTrace()).anyMatch(frame ->
                    frame.getClassName().equals("java.util.concurrent.FutureTask") && frame.getMethodName().equals("awaitDone"));
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            readStarted.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    if (release.await(30, SECONDS)) {
                        break;
                    }
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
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
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ClosingConfiguration {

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
        HeldUntilReleasedReader heldUntilReleasedReader() {
            return new HeldUntilReleasedReader();
        }

        // Spies, so the test can feed the held event right before goLive(id) and see the other catch-up return
        @Bean
        DomainEventFeed<TestEvent> withoutCatchupFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = Mockito.spy(new DomainEventFeed<>(new ReadCountingReader(), converter, TestEvent::id));
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        DomainEventFeed<TestEvent> otherFeed(CloudEventConverter<TestEvent> converter, HeldUntilReleasedReader reader) {
            DomainEventFeed<TestEvent> feed = Mockito.spy(new DomainEventFeed<>(reader, converter, TestEvent::id));
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        WithoutCatchupProjection withoutCatchupProjection() {
            return new WithoutCatchupProjection();
        }

        @Bean
        OtherProjection otherProjection() {
            return new OtherProjection();
        }
    }

    static class WithoutCatchupProjection {
        @Projection(id = ID, source = Source.PUSH, catchup = Catchup.NONE, subscriptionModelName = "withoutCatchupFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> {
                        ON_FOLD.get().run();
                        return state + 1;
                    })
                    .build();
        }
    }

    static class OtherProjection {
        @Projection(id = OTHER_ID, source = Source.PUSH, catchup = Catchup.FROM_EVENT_STORE, subscriptionModelName = "otherFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }
}
