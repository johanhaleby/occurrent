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
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A manual {@code start(id)} of a {@code catchup = NONE} projection, called from the fold of a projection on another
 * {@code DomainEventFeed}, applies nothing to its view once the context's {@code close()} has returned.
 * <p>
 * Called from a fold, a {@code goLive(id)} on the started feed only asks, and the drain of what that feed buffered runs
 * once the fold has returned. The folding projection is fed on a thread the test owns, and its fold is held until
 * {@code close()} has returned, so that drain would come after the close.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedManualStartFromAnotherFeedsFoldAppliesNothingAfterCloseTest {

    private static final String FOLDING_ID = "starts-another-from-its-fold";
    private static final String STARTED_ID = "started-from-a-fold";
    private static final String STARTED_VIEW = "started";
    private static final long BOUND_SECONDS = 20;

    @Test
    void a_catchup_none_projection_started_from_the_fold_of_another_feed_applies_nothing_once_close_has_returned() throws Exception {
        Calls calls = new Calls();
        AtomicReference<Throwable> foldingFailure = new AtomicReference<>();
        AtomicReference<Throwable> feedingFailure = new AtomicReference<>();

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withBean(Calls.class, () -> calls)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(TwoDomainFeedsConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    PushCatchupStatusImpl status = context.getBean(PushCatchupStatusImpl.class);
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> foldingFeed = context.getBean("foldingFeed", DomainEventFeed.class);
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> startedFeed = context.getBean("startedFeed", DomainEventFeed.class);
                    calls.sources = sources;

                    // Given the folding projection live, and its fold holding after it started the other one
                    sources.start(FOLDING_ID);
                    assertThat(foldingFeed.isReadyForLiveDelivery()).as("folding feed live after its manual start").isTrue();
                    Thread folding = failureRecordingThread("feeding-the-folding-projection",
                            () -> foldingFeed.acceptAndWait(new TestEvent("folding-1")), foldingFailure);
                    Thread feeding = failureRecordingThread("feeding-the-started-projection",
                            () -> startedFeed.acceptAndWait(new TestEvent("started-1")), feedingFailure);
                    try {
                        folding.start();
                        assertThat(calls.startedFromTheFold.await(BOUND_SECONDS, SECONDS)).as("the fold started the other projection").isTrue();
                        assertThat(calls.startFailure.get()).as("failure of start(id) from the fold").isNull();
                        // Recorded live when the go-live is asked for, or once it has run, both before the close below
                        await("the started projection to be recorded live").atMost(Duration.ofSeconds(BOUND_SECONDS))
                                .until(() -> status.isCaughtUp(STARTED_ID));
                        // Applied at once when the started feed is live, else held in its buffer for the drain
                        feeding.start();
                        await("the event to be applied or held in the started feed's buffer").atMost(Duration.ofSeconds(BOUND_SECONDS))
                                .until(() -> calls.appliesToStarted.get() > 0 || waitsInAHandover(feeding));

                        // When
                        context.close();
                        calls.closed.set(true);
                    } finally {
                        calls.releaseFold.countDown();
                    }
                    // The feeding thread returns once its event is applied or refused, so joining it waits for a drain
                    folding.join(Duration.ofSeconds(BOUND_SECONDS));
                    feeding.join(Duration.ofSeconds(BOUND_SECONDS));

                    // Then
                    assertThat(calls.appliesToStartedAfterClose.get()).as("events applied to the started projection's view after close() returned").isZero();
                    assertThat(folding.isAlive()).as("folding thread still running after its fold was released").isFalse();
                    assertThat(feeding.isAlive()).as("feeding thread still running after close() returned").isFalse();
                    assertThat(foldingFailure.get()).as("failure of the folding projection's delivery").isNull();
                });
    }

    private static boolean waitsInAHandover(Thread thread) {
        Thread.State state = thread.getState();
        return (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING)
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getClassName().equals(BlockingHandover.class.getName()));
    }

    private static Thread failureRecordingThread(String name, Runnable work, AtomicReference<Throwable> failure) {
        Thread thread = new Thread(() -> {
            try {
                work.run();
            } catch (Throwable t) {
                failure.set(t);
            }
        }, name);
        thread.setDaemon(true);
        return thread;
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }

    static final class Calls {
        final CountDownLatch startedFromTheFold = new CountDownLatch(1);
        final CountDownLatch releaseFold = new CountDownLatch(1);
        final AtomicBoolean startCalled = new AtomicBoolean();
        final AtomicReference<Throwable> startFailure = new AtomicReference<>();
        final AtomicBoolean closed = new AtomicBoolean();
        final AtomicInteger appliesToStarted = new AtomicInteger();
        final AtomicInteger appliesToStartedAfterClose = new AtomicInteger();
        volatile ManualStartPushSources sources;

        void appliedToStarted() {
            appliesToStarted.incrementAndGet();
            if (closed.get()) {
                appliesToStartedAfterClose.incrementAndGet();
            }
        }
    }

    // Nothing is ever replayed, every projection here is catchup = NONE
    static final class EmptyReader implements PositionOrderedReader {
        @Override
        public boolean writesPosition() {
            return true;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Stream.empty();
        }

        @Override
        public long currentPosition() {
            return 0;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class TwoDomainFeedsConfiguration {

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository(Calls calls) {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, (id, state) -> {
                if (id.equals(STARTED_VIEW)) {
                    calls.appliedToStarted();
                }
                store.put(id, state);
            });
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
        EmptyReader reader() {
            return new EmptyReader();
        }

        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> foldingFeed(CloudEventConverter<TestEvent> converter, EmptyReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> startedFeed(CloudEventConverter<TestEvent> converter, EmptyReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        FoldingProjection foldingProjection(Calls calls) {
            return new FoldingProjection(calls);
        }

        @Bean
        StartedProjection startedProjection() {
            return new StartedProjection();
        }
    }

    static class FoldingProjection {
        private final Calls calls;

        FoldingProjection(Calls calls) {
            this.calls = calls;
        }

        @Projection(id = FOLDING_ID, source = Source.PUSH, catchup = Catchup.NONE, subscriptionModelName = "foldingFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "folding")
                    .on(TestEvent.class, (state, event) -> {
                        if (calls.startCalled.compareAndSet(false, true)) {
                            try {
                                calls.sources.start(STARTED_ID);
                            } catch (Throwable t) {
                                calls.startFailure.set(t);
                            }
                            calls.startedFromTheFold.countDown();
                            awaitBounded(calls.releaseFold);
                        }
                        return state + 1;
                    })
                    .build();
        }

        private static void awaitBounded(CountDownLatch latch) {
            try {
                latch.await(BOUND_SECONDS, SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static class StartedProjection {
        @Projection(id = STARTED_ID, source = Source.PUSH, catchup = Catchup.NONE, subscriptionModelName = "startedFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> STARTED_VIEW)
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }
}
