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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.annotation.Catchup;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.PushCatchupStatus;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * The {@code DomainEventFeed} twin of {@code ProjectionPushStartupModeTest}: a domain-push catch-up also replays the
 * whole event store, so {@code startupMode = BACKGROUND} has to keep that off the startup path here too, not only for
 * a {@code PushSubscriptionModel} feed. The replay is parked so the two outcomes are distinguishable: with
 * {@code BACKGROUND} the context refreshes while the replay is still parked, and without it the refresh waits.
 * <p>
 * Container-free, because a fake reader and the real {@code DomainEventFeed} are all this needs.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DomainEventFeedProjectionPushStartupModeTest {
    private static final String LIVE_ONLY_ID = "domain-feed-push-live-only";

    // Held by the feed bean so the test can park a replay and release it. Static because the Spring context builds
    // the beans, and reset per test.
    private static final CountDownLatch[] REPLAY_REACHED = {new CountDownLatch(1)};
    private static final CountDownLatch[] RELEASE_REPLAY = {new CountDownLatch(1)};
    // Stamped on the one history event, the way a store stamps the append its write created, so a projection wired to
    // record appends has something to record.
    private static final AppendId HISTORY_APPEND = AppendId.mint();

    private ApplicationContextRunner runnerWith(Class<?> projectionConfiguration) {
        REPLAY_REACHED[0] = new CountDownLatch(1);
        RELEASE_REPLAY[0] = new CountDownLatch(1);
        return new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withUserConfiguration(DomainFeedConfiguration.class, projectionConfiguration);
    }

    // A pull feed drives its own replay, so nothing registers it for catch-up boundaries, and before this it was
    // left out of the poll along with them. The clear its replay owes can still fail, and a feed that then goes
    // quiet has nothing else to retry it, so a membership the rebuild discarded would survive.
    @Test
    void a_recording_domain_feed_projection_that_catches_up_is_registered_with_the_clear_poll() {
        FailingOnceClearStore store = new FailingOnceClearStore();
        AppendId beforeTheRebuild = AppendId.mint();
        store.recordApplied("domain-feed-push-recording", beforeTheRebuild);

        runnerWith(RecordingProjectionConfiguration.class)
                .withBean(AppliedAppendStore.class, () -> store)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(REPLAY_REACHED[0].await(5, TimeUnit.SECONDS)).isTrue();
                    RELEASE_REPLAY[0].countDown();

                    // Every clear the replay itself runs fails, both the one a history delivery attempts and the one
                    // replayCompleted retries, so by the time the store is allowed to succeed the replay is over and
                    // this feed has nothing left to deliver. Only a poll tick can clear it from here.
                    long replayDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (store.clearAttempts() < 2 && System.nanoTime() < replayDeadline) {
                        Thread.sleep(20);
                    }
                    assertThat(store.clearAttempts())
                            .as("the replay ran its own clear attempts and they failed")
                            .isGreaterThanOrEqualTo(2);
                    store.allowClear();

                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (store.hasApplied("domain-feed-push-recording", beforeTheRebuild) && System.nanoTime() < deadline) {
                        Thread.sleep(20);
                    }

                    assertThat(store.hasApplied("domain-feed-push-recording", beforeTheRebuild))
                            .as("a poll tick retried the clear the feed replay left failing")
                            .isFalse();
                });
    }

    // The whole path from a broker source down. The replay applies the event, the source offers the concurrent copy of
    // it, the copy is de-duplicated against the replay rather than applied twice, and the append is recorded anyway. A
    // recording projection whose only delivery of an append is one the replay already made used to apply the event and
    // record nothing, so waitUntilApplied on that append ran to its timeout.
    @Test
    void a_live_copy_of_an_event_the_replay_applied_is_recorded_as_applied() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();

        runnerWith(RecordingProjectionConfiguration.class)
                .withBean(AppliedAppendStore.class, () -> store)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(REPLAY_REACHED[0].await(5, TimeUnit.SECONDS)).isTrue();

                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> feed = context.getBean(DomainEventFeed.class);
                    // Offered while the replay still holds the event, so the source is told to offer it again rather
                    // than acknowledge it.
                    assertThat(feed.acceptOrDeferCloudEvent(historyEvent()))
                            .as("the copy offered during the replay")
                            .isEqualTo(RoutingOutcome.DEFERRED);

                    RELEASE_REPLAY[0].countDown();

                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    RoutingOutcome outcome = feed.acceptOrDeferCloudEvent(historyEvent());
                    while (outcome != RoutingOutcome.DELIVERED && System.nanoTime() < deadline) {
                        Thread.sleep(20);
                        outcome = feed.acceptOrDeferCloudEvent(historyEvent());
                    }

                    assertThat(outcome).as("the copy offered again once the feed is live").isEqualTo(RoutingOutcome.DELIVERED);
                    @SuppressWarnings("unchecked")
                    ViewStateRepository<Integer, String> viewStore = context.getBean(ViewStateRepository.class);
                    assertThat(viewStore.findById("k")).as("applied once, by the replay").contains(1);
                    assertThat(store.hasApplied("domain-feed-push-recording", HISTORY_APPEND))
                            .as("the append the replay applied is recorded")
                            .isTrue();
                });
    }

    // Fails every clear until the test allows one, the way a store that is unavailable for a while does, so what
    // eventually clears is whatever the projection was registered with rather than the replay itself.
    static final class FailingOnceClearStore implements AppliedAppendStore {
        private final AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        private final AtomicInteger clearAttempts = new AtomicInteger();
        private final AtomicBoolean clearAllowed = new AtomicBoolean(false);

        int clearAttempts() {
            return clearAttempts.get();
        }

        void allowClear() {
            clearAllowed.set(true);
        }

        @Override
        public void recordApplied(String projectionId, AppendId appendId) {
            delegate.recordApplied(projectionId, appendId);
        }

        @Override
        public boolean hasApplied(String projectionId, AppendId appendId) {
            return delegate.hasApplied(projectionId, appendId);
        }

        @Override
        public void clear(String projectionId) {
            clearAttempts.incrementAndGet();
            if (!clearAllowed.get()) {
                throw new RuntimeException("the store is unavailable");
            }
            delegate.clear(projectionId);
        }
    }

    @Test
    void a_background_domain_feed_projection_lets_the_context_refresh_while_its_replay_is_still_running() {
        runnerWith(BackgroundProjectionConfiguration.class).run(context -> {
            // Refreshed with the replay still parked, which is the whole feature: without it this line is not reached
            // until the replay finishes.
            assertThat(context).hasNotFailed();
            assertThat(REPLAY_REACHED[0].await(5, TimeUnit.SECONDS)).isTrue();

            RELEASE_REPLAY[0].countDown();

            @SuppressWarnings("unchecked")
            ViewStateRepository<Integer, String> store = context.getBean(ViewStateRepository.class);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (store.findById("k").isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(store.findById("k")).contains(1);
        });
    }

    @Test
    void the_default_startup_mode_holds_the_context_refresh_until_the_history_is_folded() throws Exception {
        ApplicationContextRunner runner = runnerWith(DefaultProjectionConfiguration.class);
        AtomicBoolean refreshReturned = new AtomicBoolean(false);
        CountDownLatch refreshFinished = new CountDownLatch(1);
        // The refresh has to run somewhere this thread can watch, because with the default it is supposed to block.
        Thread.ofVirtual().start(() -> {
            runner.run(context -> {
                assertThat(context).hasNotFailed();
                @SuppressWarnings("unchecked")
                ViewStateRepository<Integer, String> store = context.getBean(ViewStateRepository.class);
                assertThat(store.findById("k")).contains(1);
            });
            refreshReturned.set(true);
            refreshFinished.countDown();
        });

        // The replay is parked inside the fold, so a refresh that honours the default cannot have returned. This is
        // what fails if DEFAULT ever starts meaning BACKGROUND, and it fails every time rather than losing a race.
        assertThat(REPLAY_REACHED[0].await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(refreshReturned).isFalse();

        RELEASE_REPLAY[0].countDown();
        assertThat(refreshFinished.await(10, TimeUnit.SECONDS)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_manual_domain_feed_started_from_another_feed_only_reports_live_after_activation(boolean catchesUp) {
        Class<?> configuration = catchesUp ? DefaultProjectionConfiguration.class : LiveOnlyProjectionConfiguration.class;
        String id = catchesUp ? "domain-feed-push-default" : LIVE_ONLY_ID;
        manualRunnerWith(configuration)
                .run(context -> {
                    try {
                        assertThat(context).hasNotFailed();
                        PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
                        ManualStartPushSources sources = context.getBean(ManualStartPushSources.class);
                        @SuppressWarnings("unchecked")
                        CloudEventConverter<TestEvent> converter = context.getBean(CloudEventConverter.class);
                        DomainEventFeed<TestEvent> caller = new DomainEventFeed<>(DomainFeedConfiguration.reader(), converter, TestEvent::id);
                        caller.register("caller", event -> {
                            assertThat(sources.startAll()).containsExactly(id);
                            assertThat(status.of(id)).isInstanceOf(PushCatchupStatus.Unknown.class);
                            assertThat(REPLAY_REACHED[0].getCount()).isOne();
                        }, Filter.all());
                        caller.goLive("caller");
                        caller.acceptAndWait(new TestEvent("start"));

                        if (catchesUp) {
                            assertThat(REPLAY_REACHED[0].await(5, TimeUnit.SECONDS)).isTrue();
                            assertThat(status.of(id)).isInstanceOf(PushCatchupStatus.CatchingUp.class);
                            RELEASE_REPLAY[0].countDown();
                        }
                        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                                assertThat(status.of(id)).isInstanceOf(PushCatchupStatus.Live.class));
                    } finally {
                        RELEASE_REPLAY[0].countDown();
                    }
                });
    }

    @Test
    void closing_while_live_only_start_is_queued_refuses_buffered_events_and_never_activates() {
        manualRunnerWith(LiveOnlyProjectionConfiguration.class).run(context -> {
            DomainEventFeed<TestEvent> target = domainFeed(context.getBean(DomainEventFeed.class));
            ViewStateRepository<?, String> view = viewRepository(context.getBean(ViewStateRepository.class));
            PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
            CountDownLatch startQueued = new CountDownLatch(1);
            CountDownLatch releaseCallback = new CountDownLatch(1);
            CountDownLatch queueDrained = new CountDownLatch(1);
            DomainEventFeed<TestEvent> caller = caller(context.getBean(DomainFeedConfiguration.class).cloudEventConverter(), () -> {
                context.getBean(ManualStartPushSources.class).start(LIVE_ONLY_ID);
                assertThat(BlockingHandover.deferActivation(target, queueDrained::countDown)).isTrue();
                startQueued.countDown();
                awaitLatch(releaseCallback);
            });
            FutureTask<Void> calling = start(() -> caller.acceptAndWait(new TestEvent("start")));
            try {
                awaitLatch(startQueued);
                FutureTask<Void> buffered = buffer(target, "waiting");
                context.close();
                assertThatThrownBy(() -> buffered.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(BlockingHandover.PreDispatchRefusalException.class);
                releaseCallback.countDown();
                calling.get(5, TimeUnit.SECONDS);
                awaitLatch(queueDrained);

                assertThat(view.findById("k")).isEmpty();
                assertThat(target.isReadyForLiveDelivery()).isFalse();
                assertThat(status.of(LIVE_ONLY_ID)).isInstanceOf(PushCatchupStatus.Unknown.class);
            } finally {
                releaseCallback.countDown();
            }
        });
    }

    @Test
    void closing_during_live_only_activation_joins_the_running_fold_and_refuses_the_next_buffered_event() {
        CountDownLatch enteredFold = new CountDownLatch(1);
        CountDownLatch releaseFold = new CountDownLatch(1);
        AtomicInteger applied = new AtomicInteger();
        MaterializedView<TestEvent> holdingView = event -> {
            enteredFold.countDown();
            awaitLatch(releaseFold);
            applied.incrementAndGet();
        };
        manualRunnerWith(LiveOnlyProjectionConfiguration.class)
                .withBean(MaterializedView.class, () -> holdingView)
                .run(context -> {
                    DomainEventFeed<TestEvent> target = domainFeed(context.getBean(DomainEventFeed.class));
                    PushCatchupStatus status = context.getBean(PushCatchupStatus.class);
                    CountDownLatch startQueued = new CountDownLatch(1);
                    CountDownLatch releaseCallback = new CountDownLatch(1);
                    CountDownLatch queueDrained = new CountDownLatch(1);
                    DomainEventFeed<TestEvent> caller = caller(context.getBean(DomainFeedConfiguration.class).cloudEventConverter(), () -> {
                        context.getBean(ManualStartPushSources.class).start(LIVE_ONLY_ID);
                        assertThat(BlockingHandover.deferActivation(target, queueDrained::countDown)).isTrue();
                        startQueued.countDown();
                        awaitLatch(releaseCallback);
                    });
                    FutureTask<Void> calling = start(() -> caller.acceptAndWait(new TestEvent("start")));
                    try {
                        awaitLatch(startQueued);
                        FutureTask<Void> first = buffer(target, "first");
                        FutureTask<Void> second = buffer(target, "second");
                        releaseCallback.countDown();
                        calling.get(5, TimeUnit.SECONDS);
                        awaitLatch(enteredFold);
                        FutureTask<Void> closed = new FutureTask<>(context::close, null);
                        Thread closer = Thread.ofVirtual().start(closed);
                        await().atMost(5, TimeUnit.SECONDS).until(() -> Arrays.stream(closer.getStackTrace())
                                .anyMatch(frame -> frame.getClassName().equals(FutureTask.class.getName()) && frame.getMethodName().equals("get")));
                        assertThat(closed.isDone()).isFalse();
                        releaseFold.countDown();

                        first.get(5, TimeUnit.SECONDS);
                        assertThatThrownBy(() -> second.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                                .hasCauseInstanceOf(BlockingHandover.PreDispatchRefusalException.class);
                        closed.get(5, TimeUnit.SECONDS);
                        awaitLatch(queueDrained);
                        assertThat(applied).hasValue(1);
                        assertThat(target.isReadyForLiveDelivery()).isFalse();
                        assertThat(status.of(LIVE_ONLY_ID)).isInstanceOf(PushCatchupStatus.Unknown.class);
                    } finally {
                        releaseCallback.countDown();
                        releaseFold.countDown();
                    }
                });
    }

    private ApplicationContextRunner manualRunnerWith(Class<?> configuration) {
        return runnerWith(configuration)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new);
    }

    private static DomainEventFeed<TestEvent> caller(CloudEventConverter<TestEvent> converter, Runnable callback) {
        DomainEventFeed<TestEvent> caller = new DomainEventFeed<>(DomainFeedConfiguration.reader(), converter, TestEvent::id);
        caller.register("caller", event -> callback.run(), Filter.all());
        caller.goLive("caller");
        return caller;
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<TestEvent> domainFeed(DomainEventFeed<?> feed) {
        return (DomainEventFeed<TestEvent>) feed;
    }

    @SuppressWarnings("unchecked")
    private static ViewStateRepository<?, String> viewRepository(ViewStateRepository<?, ?> view) {
        return (ViewStateRepository<?, String>) view;
    }

    private static FutureTask<Void> start(Runnable task) {
        FutureTask<Void> result = new FutureTask<>(task, null);
        Thread.ofVirtual().start(result);
        return result;
    }

    private static FutureTask<Void> buffer(DomainEventFeed<TestEvent> target, String id) {
        FutureTask<Void> result = new FutureTask<>(() -> target.acceptAndWait(new TestEvent(id)), null);
        Thread waiter = Thread.ofVirtual().start(result);
        await().atMost(5, TimeUnit.SECONDS).until(() -> waiter.getState() == Thread.State.WAITING);
        return result;
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class DomainFeedConfiguration {

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, (id, value) -> {
                store.put(id, value);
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

        // Parks on the way into the single replayed event, so a test can observe whether the context refreshed
        // without waiting for it.
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader(), converter, TestEvent::id);
            feed.liveFeedReady();
            return feed;
        }

        private static PositionOrderedReader reader() {
            return new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Stream.of(historyEvent()).peek(ignored -> {
                        REPLAY_REACHED[0].countDown();
                        try {
                            if (!RELEASE_REPLAY[0].await(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Timed out waiting to be released");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    });
                }

                @Override
                public long currentPosition() {
                    return 1;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class BackgroundProjectionConfiguration {
        @Bean
        BackgroundProjection backgroundProjection() {
            return new BackgroundProjection();
        }
    }

    static class BackgroundProjection {
        @Projection(id = "domain-feed-push-background", source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class RecordingProjectionConfiguration {
        @Bean
        RecordingProjection recordingProjection() {
            return new RecordingProjection();
        }
    }

    static class RecordingProjection {
        @Projection(id = "domain-feed-push-recording", source = Source.PUSH, startupMode = StartupMode.BACKGROUND,
                recordAppliedAppends = true)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DefaultProjectionConfiguration {
        @Bean
        DefaultProjection defaultProjection() {
            return new DefaultProjection();
        }
    }

    static class DefaultProjection {
        @Projection(id = "domain-feed-push-default", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class LiveOnlyProjectionConfiguration {
        @Bean
        LiveOnlyProjection liveOnlyProjection() {
            return new LiveOnlyProjection();
        }
    }

    static class LiveOnlyProjection {
        @Projection(id = LIVE_ONLY_ID, source = Source.PUSH, catchup = Catchup.NONE)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countProjection();
        }
    }

    private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> countProjection() {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "k")
                .on(TestEvent.class, (state, event) -> state + 1)
                .build();
    }

    // The single history event, stamped with the append it came from, built fresh each call because the replay and a
    // source offering the concurrent copy both need it.
    private static CloudEvent historyEvent() {
        return OccurrentCloudEventExtension.withAppendId(cloudEvent("history"), HISTORY_APPEND.value().toString());
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }
}
