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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.Mockito;
import org.occurrent.annotation.Projection;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.annotation.Source;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.springboot.common.PushCatchupStatus;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyString;

/**
 * A {@code stopCatchUp()} on a feed whose catch-up waits for {@code liveFeedReady()} ends the catch-up with no replay
 * and without going live. The registrar records that as not started, since the projection has not caught up. Before, it
 * recorded the catch-up live, so a readiness probe routed traffic to an empty read model.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedBackgroundCatchupStopWhileWaitingTest {

    private static final String ID = "domain-feed-push-stopped-while-waiting";

    @Test
    void a_stop_catch_up_while_the_background_catch_up_waits_for_live_feed_ready_records_not_started_and_replays_nothing() {
        AtomicReference<Thread> catchUpThread = new AtomicReference<>();
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        Mockito.doAnswer(invocation -> {
            catchUpThread.set(Thread.currentThread());
            return invocation.callRealMethod();
        }).when(status).recordCatchingUp(anyString());

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, () -> status)
                .withUserConfiguration(StoppedWhileWaitingConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);

                    await("the background catch-up thread to start").atMost(10, SECONDS).until(() -> catchUpThread.get() != null);
                    Thread thread = catchUpThread.get();
                    await("the catch-up to wait for liveFeedReady()").atMost(10, SECONDS)
                            .until(() -> isIn(thread, "awaitOpen"));
                    assertThat(status.of(ID)).as("status while the catch-up waits").isInstanceOf(PushCatchupStatus.CatchingUp.class);

                    // When
                    feed.stopCatchUp();

                    // Then
                    await("the background catch-up thread to end").atMost(10, SECONDS).until(() -> !thread.isAlive());
                    assertThat(status.of(ID)).as("status after the catch-up was stopped").isInstanceOf(PushCatchupStatus.NotStarted.class);
                    assertThat(status.isCaughtUp(ID)).as("caught up after the catch-up was stopped").isFalse();

                    // When
                    feed.liveFeedReady();

                    // Then
                    @SuppressWarnings("unchecked")
                    ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
                    await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(12)).untilAsserted(() -> {
                        assertThat(status.of(ID)).as("status once the live feed is ready").isNotInstanceOf(PushCatchupStatus.Live.class);
                        assertThat(views.findById("k")).as("events the projection folded").isEmpty();
                    });
                });
    }

    @Test
    void a_catch_up_the_application_runs_on_the_feed_after_a_stopped_one_reads_live_and_folds_the_stored_events() {
        AtomicReference<Thread> catchUpThread = new AtomicReference<>();
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        Mockito.doAnswer(invocation -> {
            catchUpThread.set(Thread.currentThread());
            return invocation.callRealMethod();
        }).when(status).recordCatchingUp(anyString());

        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, () -> status)
                .withUserConfiguration(StoppedWhileWaitingConfiguration.class)
                .run(context -> {
                    // Given
                    assertThat(context).hasNotFailed();
                    DomainEventFeed<?> feed = context.getBean(DomainEventFeed.class);
                    await("the background catch-up thread to start").atMost(10, SECONDS).until(() -> catchUpThread.get() != null);
                    Thread thread = catchUpThread.get();
                    await("the catch-up to wait for liveFeedReady()").atMost(10, SECONDS)
                            .until(() -> isIn(thread, "awaitOpen"));
                    feed.stopCatchUp();
                    await("the background catch-up thread to end").atMost(10, SECONDS).until(() -> !thread.isAlive());
                    assertThat(status.of(ID)).as("status after the catch-up was stopped").isInstanceOf(PushCatchupStatus.NotStarted.class);

                    // When
                    feed.liveFeedReady();
                    feed.catchUp(ID);

                    // Then
                    assertThat(status.of(ID)).as("status after the application caught the feed up").isInstanceOf(PushCatchupStatus.Live.class);
                    assertThat(status.isCaughtUp(ID)).as("caught up after the application caught the feed up").isTrue();
                    @SuppressWarnings("unchecked")
                    ViewStateRepository<Integer, String> views = context.getBean(ViewStateRepository.class);
                    assertThat(views.findById("k")).as("events the projection folded").contains(1);
                });
    }

    private static boolean isIn(Thread thread, String methodNameFragment) {
        return Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().contains(methodNameFragment));
    }

    // liveFeedReady() is deliberately not called here, the test calls it
    @Configuration(proxyBeanMethods = false)
    @Import(LiveFeedReadyStartupFixture.SupportConfiguration.class)
    static class StoppedWhileWaitingConfiguration {

        @Bean
        DomainEventFeed<LiveFeedReadyStartupFixture.TestEvent> domainEventFeed(
                CloudEventConverter<LiveFeedReadyStartupFixture.TestEvent> converter,
                PositionOrderedReader reader) {
            return new DomainEventFeed<>(reader, converter, LiveFeedReadyStartupFixture.TestEvent::id);
        }

        @Bean
        WaitingProjection waitingProjection() {
            return new WaitingProjection();
        }
    }

    static class WaitingProjection {
        @Projection(id = ID, source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, LiveFeedReadyStartupFixture.TestEvent, String> projection() {
            return LiveFeedReadyStartupFixture.countingInto("k");
        }
    }
}
