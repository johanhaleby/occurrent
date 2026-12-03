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
import org.mockito.Mockito;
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

import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * A {@code close()} that waits for one background domain-feed catch-up held in its fold for the whole shutdown timeout
 * still has to end another that asked its feed for the replay only after the first stop of the close. That catch-up
 * takes the stop count of its feed after the stop, so the stop doesn't reach it, and it waits for
 * {@code liveFeedReady()} on a feed that never gets it. Only a stop made after it asked ends it, so the close has to
 * stop it again while it waits for the first.
 * <p>
 * Two catch-ups are held, and neither hold is a wait the test relies on to time the assertion. The late one is held
 * between the registrar's {@code closing} check and its wait, in {@code recordCatchingUp(id)} through a Mockito spy of
 * the status bean, as {@link DomainEventFeedBackgroundCatchupCloseRaceTest} does. The test lets it go once the closing
 * thread waits for the first, which it does only after its first stop. The first is held in the fold of its
 * projection, on a latch that ignores interrupts, until the test ends.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedBackgroundCatchupCloseWhileAnotherIsHeldTest {

    private static final String HELD_ID = "held-in-its-fold";
    private static final String LATE_ID = "asks-after-the-first-stop";

    @Test
    void a_close_that_waits_the_whole_shutdown_timeout_for_a_catch_up_held_in_its_fold_still_ends_a_catch_up_that_asked_for_its_replay_after_the_first_stop() throws InterruptedException {
        // Given
        AtomicReference<Thread> heldThread = new AtomicReference<>();
        AtomicReference<Thread> lateThread = new AtomicReference<>();
        CountDownLatch releaseLate = new CountDownLatch(1);
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        Mockito.doAnswer(invocation -> {
            String id = invocation.getArgument(0);
            if (id.equals(HELD_ID)) {
                heldThread.set(Thread.currentThread());
            } else if (id.equals(LATE_ID)) {
                lateThread.set(Thread.currentThread());
                awaitWithoutInterrupt(releaseLate);
            }
            return invocation.callRealMethod();
        }).when(status).recordCatchingUp(anyString());

        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
        context.registerBean(PushCatchupStatusImpl.class, () -> status);
        context.register(TwoDomainFeedsConfiguration.class);
        context.refresh();
        Holds holds = context.getBean(Holds.class);
        try {
            await("both background catch-ups to start").atMost(20, SECONDS).until(() -> heldThread.get() != null && lateThread.get() != null);
            context.getBean("heldFeed", DomainEventFeed.class).liveFeedReady();
            assertThat(holds.foldEntered.await(20, SECONDS)).as("the first catch-up reached its fold").isTrue();
            Thread held = heldThread.get();
            Thread late = lateThread.get();
            Thread closer = new Thread(context::close, "closing-the-context");
            closer.start();
            // close() stops every catch-up before it waits for the first, so a close that waits has made the stop that came too early
            await("close() to have stopped the catch-ups and be waiting for the first").atMost(20, SECONDS)
                    .until(() -> Arrays.stream(closer.getStackTrace()).anyMatch(frame -> frame.getClassName().equals("java.util.concurrent.FutureTask")));

            // When
            releaseLate.countDown();
            closer.join(Duration.ofSeconds(30));

            // Then
            assertThat(closer.isAlive()).as("close() still running").isFalse();
            assertThat(held.isAlive()).as("catch-up held in its fold alive after close() returned").isTrue();
            late.join(Duration.ofSeconds(10));
            assertThat(late.isAlive()).as("catch-up that asked after the first stop alive after close() returned").isFalse();
        } finally {
            releaseLate.countDown();
            holds.releaseFold.countDown();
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

    static final class Holds {
        final CountDownLatch foldEntered = new CountDownLatch(1);
        final CountDownLatch releaseFold = new CountDownLatch(1);
    }

    // The held projection is declared first, so its catch-up is the one close() waits for first
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class TwoDomainFeedsConfiguration {

        @Bean
        Holds holds() {
            return new Holds();
        }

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

        // liveFeedReady() is deliberately not called on either feed here, the test calls it on the held one
        @Bean
        DomainEventFeed<TestEvent> heldFeed(CloudEventConverter<TestEvent> converter, ReadCountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        DomainEventFeed<TestEvent> lateFeed(CloudEventConverter<TestEvent> converter, ReadCountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }

        @Bean
        HeldProjection heldProjection(Holds holds) {
            return new HeldProjection(holds);
        }

        @Bean
        LateProjection lateProjection() {
            return new LateProjection();
        }
    }

    static class HeldProjection {
        private final Holds holds;

        HeldProjection(Holds holds) {
            this.holds = holds;
        }

        @Projection(id = HELD_ID, source = Source.PUSH, subscriptionModelName = "heldFeed", startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "held")
                    .on(TestEvent.class, (state, event) -> {
                        holds.foldEntered.countDown();
                        awaitWithoutInterrupt(holds.releaseFold);
                        return state + 1;
                    })
                    .build();
        }
    }

    static class LateProjection {
        @Projection(id = LATE_ID, source = Source.PUSH, subscriptionModelName = "lateFeed", startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "late")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }
}
