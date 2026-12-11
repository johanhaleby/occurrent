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
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartupMode;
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

import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The withdrawal a {@code close()} makes reaches every catch-up of the feeds the registrar registered a
 * {@code @Projection} on, and not one of a {@code DomainEventFeed} the application built itself. That feed belongs to
 * code of the application, which did not ask the registrar for its catch-up, so a catch-up that the projection's fold
 * calls on it replays its history and goes live after the close began.
 * <p>
 * The first feed's projection is held in its fold on a latch that ignores interrupts, and the test releases it once
 * {@code close()} waits for that catch-up, which it does only after it began. The fold then calls
 * {@code catchUpAll()} on a second feed that the test built and registered itself. Called from a fold, that call
 * returns once the catch-up is asked for, and the catch-up runs later on a thread of its own.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedCatchUpCalledByAFoldAfterCloseBeganOnAnotherFeedTest {

    private static final String HELD_ID = "held-in-its-fold";

    @Test
    void a_catch_up_that_the_fold_of_a_projection_calls_on_another_feed_after_close_began_replays_its_history_and_goes_live() throws InterruptedException {
        // Given a second feed, ready for its replay, with history in its store
        Calls calls = new Calls();
        ReadCountingReader otherReader = new ReadCountingReader();
        DomainEventFeed<TestEvent> otherFeed = new DomainEventFeed<>(otherReader, converter(), TestEvent::id);
        ViewStateRepository<Integer, String> otherViews = viewStateRepository();
        otherFeed.register("other", org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "other")
                .on(TestEvent.class, (state, event) -> state + 1)
                .build(), otherViews);
        otherFeed.liveFeedReady();
        calls.otherFeed = otherFeed;

        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.registerBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new);
        context.registerBean(Calls.class, () -> calls);
        context.register(HeldFeedConfiguration.class);
        context.refresh();
        Thread closer = new Thread(context::close, "closing-the-context");
        try {
            context.getBean(DomainEventFeed.class).liveFeedReady();
            assertThat(calls.foldEntered.await(20, SECONDS)).as("the registrar's catch-up reached its fold").isTrue();
            closer.start();
            // close() sets closing and stops every catch-up before it waits for the first, so a close that waits has begun
            await("close() to have begun and be waiting for the catch-up held in its fold").atMost(20, SECONDS)
                    .until(() -> Arrays.stream(closer.getStackTrace()).anyMatch(frame -> frame.getClassName().equals("java.util.concurrent.FutureTask")));

            // When
            calls.releaseFold.countDown();

            // Then
            assertThat(calls.otherCatchUpReturned.await(20, SECONDS)).as("the catch-up the fold called on the other feed returned").isTrue();
            assertThat(calls.otherCatchUpFailure.get()).as("failure of the catch-up on the other feed").isNull();
            // Returned once asked, the catch-up runs later on a thread of its own
            await("the other feed to go live").atMost(20, SECONDS).until(otherFeed::isReadyForLiveDelivery);
            assertThat(otherViews.findById("other")).as("events the other feed replayed into its view").contains(2);
            assertThat(otherReader.reads.get()).as("reads of the store of the other feed").isPositive();
            assertThat(otherFeed.isReadyForLiveDelivery()).as("other feed ready for live delivery").isTrue();
        } finally {
            calls.releaseFold.countDown();
            if (closer.isAlive() || closer.getState() != Thread.State.NEW) {
                closer.join(Duration.ofSeconds(30));
            }
            context.close();
        }
    }

    private static void awaitWithoutInterrupt(CountDownLatch latch) {
        while (latch.getCount() > 0) {
            try {
                latch.await();
            } catch (InterruptedException e) {
                // Held until released, whatever interrupts it
            }
        }
    }

    private static ViewStateRepository<Integer, String> viewStateRepository() {
        Map<String, Integer> store = new ConcurrentHashMap<>();
        return ViewStateRepository.create(store::get, store::put);
    }

    private static CloudEventConverter<TestEvent> converter() {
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

    private static CloudEvent cloudEvent(String id) {
        return v1().withId(id).withSource(java.net.URI.create("urn:test")).withType("TestEvent").build();
    }

    static final class Calls {
        final CountDownLatch foldEntered = new CountDownLatch(1);
        final CountDownLatch releaseFold = new CountDownLatch(1);
        final CountDownLatch otherCatchUpReturned = new CountDownLatch(1);
        final AtomicBoolean foldCalledTheOtherFeed = new AtomicBoolean();
        final AtomicReference<Throwable> otherCatchUpFailure = new AtomicReference<>();
        volatile DomainEventFeed<TestEvent> otherFeed;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class HeldFeedConfiguration {

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            return DomainEventFeedCatchUpCalledByAFoldAfterCloseBeganOnAnotherFeedTest.viewStateRepository();
        }

        @Bean
        CloudEventConverter<TestEvent> cloudEventConverter() {
            return converter();
        }

        @Bean
        ReadCountingReader reader() {
            return new ReadCountingReader();
        }

        // liveFeedReady() is deliberately not called here, the test calls it
        @Bean
        DomainEventFeed<TestEvent> heldFeed(CloudEventConverter<TestEvent> converter, ReadCountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        HeldProjection heldProjection(Calls calls) {
            return new HeldProjection(calls);
        }
    }

    static class HeldProjection {
        private final Calls calls;

        HeldProjection(Calls calls) {
            this.calls = calls;
        }

        @Projection(id = HELD_ID, source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "held")
                    .on(TestEvent.class, (state, event) -> {
                        if (calls.foldCalledTheOtherFeed.compareAndSet(false, true)) {
                            calls.foldEntered.countDown();
                            awaitWithoutInterrupt(calls.releaseFold);
                            try {
                                calls.otherFeed.catchUpAll();
                            } catch (Throwable e) {
                                calls.otherCatchUpFailure.set(e);
                            } finally {
                                calls.otherCatchUpReturned.countDown();
                            }
                        }
                        return state + 1;
                    })
                    .build();
        }
    }
}
