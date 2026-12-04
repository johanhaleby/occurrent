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
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A manual {@code start(id)} of a catching-up domain feed projection that is between its closing check and the point
 * where the registrar remembers the feed must hold {@code close()} back. Once {@code close()} has returned, the feed is
 * withdrawn, so a {@code liveFeedReady()} and {@code catchUpAll()} from the application read nothing and leave the view empty.
 * <p>
 * The start is held inside {@code DomainEventFeed.register(..)}, where the feed asks the reader whether it writes
 * positions. That is after the registrar's closing check and before it adds the feed to the ones {@code close()}
 * withdraws.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedManualStartRacingCloseIsWithdrawnTest {

    private static final String ID = "manual-start-racing-close";
    private static final long BOUND_SECONDS = 20;

    @Test
    void close_does_not_return_while_a_manual_start_sits_between_its_closing_check_and_its_registration_and_the_feed_is_then_withdrawn() throws Exception {
        // Given
        AtomicReference<Throwable> startFailure = new AtomicReference<>();
        AtomicReference<Throwable> closeFailure = new AtomicReference<>();
        CountDownLatch closeReturned = new CountDownLatch(1);

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(CatchingUpDomainFeedConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    HoldingReader reader = context.getBean(HoldingReader.class);
                    ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                    @SuppressWarnings("unchecked")
                    ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
                    assertThat(sources.pendingIds()).as("push sources withheld by manual mode").containsExactly(ID);

                    Thread startThread = new Thread(() -> {
                        try {
                            sources.start(ID);
                        } catch (Throwable t) {
                            startFailure.set(t);
                        }
                    }, "manual-start");
                    Thread closeThread = new Thread(() -> {
                        try {
                            context.close();
                        } catch (Throwable t) {
                            closeFailure.set(t);
                        } finally {
                            closeReturned.countDown();
                        }
                    }, "context-close");
                    startThread.setDaemon(true);
                    closeThread.setDaemon(true);

                    boolean closeReturnedWhileStartWasHeld;
                    try {
                        // When start(id) is held after its closing check, and the context is closed meanwhile
                        reader.holdNextWritesPositionOn(startThread);
                        startThread.start();
                        assertThat(reader.awaitHeld()).as("the start reaching the feed's registration, where it is held").isTrue();
                        closeThread.start();
                        closeReturnedWhileStartWasHeld = closeReturned.await(2, SECONDS);
                    } finally {
                        reader.release();
                    }
                    startThread.join(BOUND_SECONDS * 1000);
                    closeThread.join(BOUND_SECONDS * 1000);
                    assertThat(startThread.isAlive()).as("the start thread still running after the hold was released").isFalse();
                    assertThat(closeThread.isAlive()).as("the close thread still running after the hold was released").isFalse();
                    assertThat(startFailure.get()).as("failure of start(id)").isNull();
                    assertThat(closeFailure.get()).as("failure of the context's close()").isNull();

                    // Then
                    assertThat(closeReturnedWhileStartWasHeld)
                            .as("close() returned while a manual start(id) sat between its closing check and the registrar remembering its feed")
                            .isFalse();
                    assertThat(reader.reads.get()).as("reads of the event store until the application asks for a catch-up").isZero();

                    // When the application, which owns the feed, asks for the catch-up after the context closed
                    feed.liveFeedReady();
                    feed.catchUpAll();

                    // Then the feed was withdrawn by close(), so the catch-up reads nothing and the view stays empty
                    assertThat(reader.reads.get()).as("reads of the event store after liveFeedReady() and catchUpAll() on a feed close() withdrew").isZero();
                    assertThat(views.findById("k")).as("view of a projection on a feed close() withdrew").isEmpty();
                });
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }

    // Blocks the first writesPosition() call made on the thread it was told to hold, once, until release() is called.
    // The hold ends after 20 seconds, so a missed release cannot hang the test.
    static final class HoldingReader implements PositionOrderedReader {
        final AtomicInteger reads = new AtomicInteger();
        private final AtomicReference<Thread> holdOn = new AtomicReference<>();
        private final AtomicBoolean held = new AtomicBoolean();
        private final CountDownLatch reachedHold = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void holdNextWritesPositionOn(Thread thread) {
            holdOn.set(thread);
        }

        boolean awaitHeld() throws InterruptedException {
            return reachedHold.await(BOUND_SECONDS, SECONDS);
        }

        void release() {
            released.countDown();
        }

        @Override
        public boolean writesPosition() {
            if (Thread.currentThread() == holdOn.get() && held.compareAndSet(false, true)) {
                reachedHold.countDown();
                try {
                    released.await(BOUND_SECONDS, SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return true;
        }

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
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class CatchingUpDomainFeedConfiguration {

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
        HoldingReader reader() {
            return new HoldingReader();
        }

        // liveFeedReady() is deliberately not called here, the test calls it after close()
        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, HoldingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        CatchingUpProjection catchingUpProjection() {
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
}
