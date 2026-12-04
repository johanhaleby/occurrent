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
import org.occurrent.springboot.blocking.DomainEventFeedBackgroundCatchupLiveFeedReadyInterruptTest.WaitingDomainFeedConfiguration;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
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

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Once {@code close()} has begun, a catch-up of a feed the registrar registered a {@code @Projection} on returns at
 * once without reading the store, whoever calls it and on whatever thread. {@code close()} stops the catch-ups it runs
 * and waits at most 5 seconds for them, so a replay that starts after that stop would read a store the context is
 * shutting down.
 * <p>
 * The first case holds the projection's fold on a latch that ignores interrupts until {@code close()} waits for that
 * catch-up, which it does only after its stop. The fold then calls {@code catchUpAll()} on its own feed. The other
 * two call {@code catchUpAll()} from a thread of their own after {@code close()} has returned, on a feed that is ready
 * and on one that is not.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedCatchUpCalledAfterCloseOnTheRegisteredFeedTest {

    private static final Duration MUST_END_WITHIN = Duration.ofSeconds(10);

    @Test
    void a_catch_up_that_the_fold_calls_on_its_own_feed_after_close_stopped_it_returns_without_reading_the_store_and_the_context_closes() throws InterruptedException {
        // Given
        Calls calls = new Calls();
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.registerBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new);
        context.registerBean(Calls.class, () -> calls);
        context.register(OwnFeedConfiguration.class);
        context.refresh();
        @SuppressWarnings("unchecked")
        DomainEventFeed<TestEvent> feed = context.getBean(DomainEventFeed.class);
        ReadCountingReader reader = context.getBean(ReadCountingReader.class);
        calls.ownFeed = feed;
        Thread closer = new Thread(context::close, "closing-the-context");
        try {
            feed.liveFeedReady();
            assertThat(calls.foldEntered.await(20, SECONDS)).as("the registrar's catch-up reached its fold").isTrue();
            closer.start();
            // close() withdraws and stops every catch-up before it waits for the first, so a close that waits has stopped it
            await("close() to have stopped the catch-up held in its fold and be waiting for it").atMost(20, SECONDS)
                    .until(() -> Arrays.stream(closer.getStackTrace()).anyMatch(frame -> frame.getClassName().equals("java.util.concurrent.FutureTask")));
            int readsWhenStopped = reader.reads.get();

            // When
            calls.releaseFold.countDown();

            // Then
            closer.join(MUST_END_WITHIN);
            assertThat(closer.isAlive()).as("context still closing %s after the fold was released".formatted(MUST_END_WITHIN)).isFalse();
            Thread catchUpThread = calls.catchUpThread.get();
            catchUpThread.join(MUST_END_WITHIN);
            assertThat(catchUpThread.isAlive()).as("catch-up thread alive %s after the fold was released".formatted(MUST_END_WITHIN)).isFalse();
            assertThat(calls.ownCatchUpFailure.get()).as("failure of the catch-up the fold called on its own feed").isNull();
            assertThat(reader.reads.get()).as("reads of the event store after close() stopped the catch-up").isEqualTo(readsWhenStopped);
        } finally {
            calls.releaseFold.countDown();
            if (closer.getState() != Thread.State.NEW) {
                closer.join(Duration.ofSeconds(30));
            }
            context.close();
        }
    }

    @Test
    void a_catch_up_called_from_another_thread_after_close_returned_returns_at_once_without_reading_the_store_on_a_feed_that_is_ready() throws InterruptedException {
        catchUpAfterCloseReturned(true);
    }

    @Test
    void a_catch_up_called_from_another_thread_after_close_returned_returns_at_once_instead_of_waiting_for_live_feed_ready_on_a_feed_that_is_not_ready() throws InterruptedException {
        catchUpAfterCloseReturned(false);
    }

    private static void catchUpAfterCloseReturned(boolean liveFeedReady) throws InterruptedException {
        // Given
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.registerBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new);
        context.register(WaitingDomainFeedConfiguration.class);
        context.refresh();
        DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
        ReadCountingReader reader = context.getBean(ReadCountingReader.class);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller = Thread.ofPlatform().name("catching-up-after-close").unstarted(() -> {
            try {
                feed.catchUpAll();
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        try {
            if (liveFeedReady) {
                feed.liveFeedReady();
                await("the registrar's catch-up to have gone live").atMost(20, SECONDS).until(feed::isReadyForLiveDelivery);
            }
            context.close();
            int readsWhenClosed = reader.reads.get();

            // When
            caller.start();

            // Then
            caller.join(MUST_END_WITHIN);
            assertThat(caller.isAlive()).as("catchUpAll() still running %s after close() returned".formatted(MUST_END_WITHIN)).isFalse();
            assertThat(failure.get()).as("failure of catchUpAll() after close() returned").isNull();
            assertThat(reader.reads.get()).as("reads of the event store after close() returned").isEqualTo(readsWhenClosed);
        } finally {
            if (caller.isAlive()) {
                feed.stopCatchUp();
                caller.join(Duration.ofSeconds(30));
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

    private static CloudEvent cloudEvent(String id) {
        return v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    static final class Calls {
        final CountDownLatch foldEntered = new CountDownLatch(1);
        final CountDownLatch releaseFold = new CountDownLatch(1);
        final AtomicBoolean foldCalledItsOwnFeed = new AtomicBoolean();
        final AtomicReference<Thread> catchUpThread = new AtomicReference<>();
        final AtomicReference<Throwable> ownCatchUpFailure = new AtomicReference<>();
        volatile DomainEventFeed<TestEvent> ownFeed;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class OwnFeedConfiguration {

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
        DomainEventFeed<TestEvent> ownFeed(CloudEventConverter<TestEvent> converter, ReadCountingReader reader) {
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

        @Projection(id = "calls-its-own-feed", source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> {
                        if (calls.foldCalledItsOwnFeed.compareAndSet(false, true)) {
                            calls.catchUpThread.set(Thread.currentThread());
                            calls.foldEntered.countDown();
                            awaitWithoutInterrupt(calls.releaseFold);
                            try {
                                calls.ownFeed.catchUpAll();
                            } catch (Throwable e) {
                                calls.ownCatchUpFailure.set(e);
                            }
                        }
                        return state + 1;
                    })
                    .build();
        }
    }
}
