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
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.blocking.ProjectionAnnotationRegistrar.Handoff;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * While a start of a projection's feed is handed over, {@code close()} must still be able to find an entry it stops.
 * A delivery waiting on the feed is released only by that stop, so an entry removed before its feed is stopped
 * keeps the delivery waiting for a start that never comes.
 * <p>
 * Each test holds one thread at a handoff point of the registrar, runs {@code close()} on another thread and checks
 * that the waiting delivery returns while the held thread is still held. The store is never read.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DomainEventFeedStartHandoffKeepsEntryVisibleToCloseTest {

    private static final String ID = "start-handoff-keeps-entry-visible-to-close";
    private static final long BOUND_SECONDS = 5;
    private static final String START_THREAD = "handoff-start";
    private static final String CLOSE_THREAD = "handoff-close";
    // The name BlockingHandover gives the thread that runs an activation queued from a handler.
    private static final String ACTIVATION_THREAD = "occurrent-feed-activation";

    @Test
    void close_stops_a_start_queued_behind_a_handler_that_is_about_to_stop_it_itself_after_seeing_closing() {
        run(BackgroundProjection.class, fixture -> {
            // Given the start thread held after it queued its start, and close() held before it drains
            Pause startQueued = new Pause(Handoff.START_QUEUED, START_THREAD);
            Pause beforeStop = new Pause(Handoff.ENTRY_BEFORE_STOP, START_THREAD);
            Pause beforeDrain = new Pause(Handoff.CLOSE_BEFORE_DRAIN, CLOSE_THREAD);
            Pauses pauses = fixture.install(startQueued, beforeStop, beforeDrain);
            try {
                Running start = fixture.startFromHandler(() -> {
                });
                startQueued.awaitReached();
                Running delivery = fixture.deliverWaitingOnProjection();
                Running closing = fixture.closeOnVirtualThread();
                beforeDrain.awaitReached();
                assertStillWaiting(delivery, "while close() has not drained");

                // When the start thread sees closing and is held right before it stops its entry, and close() drains
                startQueued.release();
                beforeStop.awaitReached();
                beforeDrain.release();

                // Then close() has stopped the entry and released the delivery while the start thread is still held
                assertReleased(delivery, "while the start thread was held before it stopped its entry");
                assertStillHeld(start, "the start thread");
                beforeStop.release();
                start.result().get(BOUND_SECONDS, SECONDS);
                closing.result().get(BOUND_SECONDS, SECONDS);
                assertNoReads(fixture);
            } finally {
                pauses.releaseAll();
            }
        });
    }

    @Test
    void close_stops_a_queued_activation_that_sees_closing_and_is_about_to_stop_it_itself() {
        run(BackgroundProjection.class, fixture -> {
            // Given a start queued behind a handler that stays parked, and close() held before it drains
            Pause beforeStop = new Pause(Handoff.ENTRY_BEFORE_STOP, ACTIVATION_THREAD);
            Pause beforeDrain = new Pause(Handoff.CLOSE_BEFORE_DRAIN, CLOSE_THREAD);
            Pauses pauses = fixture.install(beforeStop, beforeDrain);
            CountDownLatch startRequested = new CountDownLatch(1);
            CountDownLatch releaseHandler = new CountDownLatch(1);
            try {
                Running start = fixture.startFromHandler(() -> {
                    startRequested.countDown();
                    awaitUnchecked(releaseHandler);
                });
                awaitUnchecked(startRequested);
                Running delivery = fixture.deliverWaitingOnProjection();
                Running closing = fixture.closeOnVirtualThread();
                beforeDrain.awaitReached();
                assertStillWaiting(delivery, "while close() has not drained");

                // When the handler returns, its activation sees closing and is held right before it stops its entry
                releaseHandler.countDown();
                beforeStop.awaitReached();
                beforeDrain.release();

                // Then close() has stopped the entry and released the delivery while the activation is still held
                assertReleased(delivery, "while the activation was held before it stopped its entry");
                beforeStop.release();
                start.result().get(BOUND_SECONDS, SECONDS);
                closing.result().get(BOUND_SECONDS, SECONDS);
                assertNoReads(fixture);
            } finally {
                releaseHandler.countDown();
                pauses.releaseAll();
            }
        });
    }

    @Test
    void close_stops_the_queued_entry_of_a_start_that_has_not_yet_registered_the_work_replacing_it() {
        run(BackgroundProjection.class, fixture -> {
            // Given the start thread held after the queued entry was handed over and before its replacement exists
            Pause beforeReplacement = new Pause(Handoff.START_BEFORE_REPLACEMENT, START_THREAD);
            Pauses pauses = fixture.install(beforeReplacement);
            try {
                Running start = fixture.startFromTestThread();
                beforeReplacement.awaitReached();
                Running delivery = fixture.deliverWaitingOnProjection();

                // When close() runs to completion while the start thread is held
                Running closing = fixture.closeOnVirtualThread();

                // Then the delivery is released and close() returns while the start thread is still held
                assertReleased(delivery, "while the start thread was held before it registered its replacement");
                closing.result().get(BOUND_SECONDS, SECONDS);
                assertStillHeld(start, "the start thread");

                // And the start thread returns without a replay once it is released
                beforeReplacement.release();
                start.result().get(BOUND_SECONDS, SECONDS);
                assertNoReads(fixture);
            } finally {
                pauses.releaseAll();
            }
        });
    }

    @Test
    void close_stops_the_feed_of_a_start_held_after_it_registered_the_feed_and_before_it_started_anything() {
        run(BackgroundProjection.class, fixture -> {
            // Given the start thread held right after the feed was registered, so the feed buffers
            Pause feedRegistered = new Pause(Handoff.FEED_REGISTERED, START_THREAD);
            Pauses pauses = fixture.install(feedRegistered);
            try {
                Running start = fixture.startFromTestThread();
                feedRegistered.awaitReached();
                Running delivery = fixture.deliverWaitingOnProjection();

                // When close() runs to completion while the start thread is held
                Running closing = fixture.closeOnVirtualThread();

                // Then the delivery is released and close() returns while the start thread is still held
                assertReleased(delivery, "while the start thread was held after registering the feed");
                closing.result().get(BOUND_SECONDS, SECONDS);
                assertStillHeld(start, "the start thread");

                // And the start thread returns without a replay once it is released
                feedRegistered.release();
                start.result().get(BOUND_SECONDS, SECONDS);
                assertNoReads(fixture);
            } finally {
                pauses.releaseAll();
            }
        });
    }

    @Test
    void close_stops_the_background_entry_of_a_start_that_sees_closing_and_is_about_to_stop_it_itself() {
        closeStopsTheReplacementEntryOfAStartThatSeesClosing(BackgroundProjection.class);
    }

    @Test
    void close_stops_the_entry_of_a_start_waiting_on_the_caller_that_sees_closing_and_is_about_to_stop_it_itself() {
        closeStopsTheReplacementEntryOfAStartThatSeesClosing(WaitUntilStartedProjection.class);
    }

    @Test
    void close_before_a_catching_up_start_publishes_its_registration_stops_it_as_it_is_published() {
        run(BackgroundProjection.class, fixture -> {
            // Given the start thread held right before the feed publishes its registration
            Pause beforePublication = new Pause(Handoff.BEFORE_PUBLICATION, START_THREAD);
            Pause feedRegistered = new Pause(Handoff.FEED_REGISTERED, START_THREAD);
            Pauses pauses = fixture.install(beforePublication, feedRegistered);
            try {
                Running start = fixture.startFromTestThread();
                beforePublication.awaitReached();

                // When close() runs to completion, and the start thread is then released
                fixture.closeOnVirtualThread().result().get(BOUND_SECONDS, SECONDS);
                beforePublication.release();
                await("the start thread to return or to be held after it published the registration").atMost(BOUND_SECONDS, SECONDS)
                        .until(() -> start.result().isDone() || feedRegistered.hasReached());

                // Then a delivery returns while the start thread is still held after the publication
                Running delivery = fixture.deliver();
                assertRefusedAsStopped(delivery, "while the start thread was held after the publication");
                assertThat(feedRegistered.hasReached()).as("the start thread was held after the publication").isTrue();
                assertStillHeld(start, "the start thread");
                feedRegistered.release();
                start.result().get(BOUND_SECONDS, SECONDS);

                // And the registration is published and stopped, so the application can still go on with the feed
                assertThat(fixture.projectionFeed().hasProjection()).as("the feed holds the published registration").isTrue();
                assertThatCode(() -> {
                    fixture.projectionFeed().liveFeedReady();
                    fixture.projectionFeed().catchUpAll();
                }).as("the application going on with the feed").doesNotThrowAnyException();
                assertNoReads(fixture);
            } finally {
                pauses.releaseAll();
            }
        });
    }

    @Test
    void close_held_right_after_its_transition_does_not_let_a_catching_up_registration_published_after_closing_was_set_replay() {
        aRegistrationPublishedAfterClosingWasSetDoesNotReplayWhileCloseIsHeld(BackgroundProjection.class);
    }

    @Test
    void close_held_right_after_its_transition_does_not_let_a_live_only_registration_published_after_closing_was_set_replay() {
        aRegistrationPublishedAfterClosingWasSetDoesNotReplayWhileCloseIsHeld(LiveOnlyProjection.class);
    }

    @Test
    void close_held_right_after_its_transition_does_not_let_a_catching_up_registration_published_before_closing_was_set_replay() {
        aRegistrationPublishedBeforeClosingWasSetDoesNotReplayWhileCloseIsHeld(BackgroundProjection.class);
    }

    @Test
    void close_held_right_after_its_transition_does_not_let_a_live_only_registration_published_before_closing_was_set_replay() {
        aRegistrationPublishedBeforeClosingWasSetDoesNotReplayWhileCloseIsHeld(LiveOnlyProjection.class);
    }

    @Test
    void close_withdraws_the_key_of_a_live_only_registration_whose_start_already_finished() {
        run(LiveOnlyProjection.class, fixture -> {
            // Given a live-only projection whose start has finished
            Running start = fixture.startFromTestThread();
            start.result().get(BOUND_SECONDS, SECONDS);
            // Given the start has finished without reading the store
            assertNoReads(fixture);

            // When close() has run to completion
            fixture.closeOnVirtualThread().result().get(BOUND_SECONDS, SECONDS);

            // Then the application going on with the feed replays nothing
            Running goingOn = runOnVirtualThread("handoff-application", () -> {
                fixture.projectionFeed().liveFeedReady();
                fixture.projectionFeed().catchUpAll();
            });
            goingOn.result().get(BOUND_SECONDS, SECONDS);
            assertNoReads(fixture);
        });
    }

    private void aRegistrationPublishedAfterClosingWasSetDoesNotReplayWhileCloseIsHeld(Class<?> projectionType) {
        run(projectionType, fixture -> {
            // Given the start thread held right before the feed publishes its registration
            Pause beforePublication = new Pause(Handoff.BEFORE_PUBLICATION, START_THREAD);
            Pause afterTransition = new Pause(Handoff.CLOSE_AFTER_TRANSITION, CLOSE_THREAD);
            Pause feedRegistered = new Pause(Handoff.FEED_REGISTERED, START_THREAD);
            Pauses pauses = fixture.install(beforePublication, afterTransition, feedRegistered);
            try {
                Running start = fixture.startFromTestThread();
                beforePublication.awaitReached();

                // And close() held right after it set closing and withdrew the registrations it holds
                Running closing = fixture.closeOnVirtualThread();
                afterTransition.awaitReached();

                // When the start thread is released and the feed has published its registration
                beforePublication.release();
                await("the start thread to return or to be held after it published the registration").atMost(BOUND_SECONDS, SECONDS)
                        .until(() -> start.result().isDone() || feedRegistered.hasReached());

                // Then the application going on with the feed replays nothing while close() is still held
                goOnWithTheFeedWhileCloseIsHeld(fixture, closing);

                // And close() and the start thread return once they are released
                afterTransition.release();
                closing.result().get(BOUND_SECONDS, SECONDS);
                feedRegistered.release();
                start.result().get(BOUND_SECONDS, SECONDS);
                assertNoReads(fixture);
            } finally {
                pauses.releaseAll();
            }
        });
    }

    private void aRegistrationPublishedBeforeClosingWasSetDoesNotReplayWhileCloseIsHeld(Class<?> projectionType) {
        run(projectionType, fixture -> {
            // Given the start thread held right after the feed published its registration, with closing not set
            Pause feedRegistered = new Pause(Handoff.FEED_REGISTERED, START_THREAD);
            Pause afterTransition = new Pause(Handoff.CLOSE_AFTER_TRANSITION, CLOSE_THREAD);
            Pauses pauses = fixture.install(feedRegistered, afterTransition);
            try {
                Running start = fixture.startFromTestThread();
                feedRegistered.awaitReached();

                // And close() held right after it set closing and withdrew the registration it holds
                Running closing = fixture.closeOnVirtualThread();
                afterTransition.awaitReached();

                // When the application goes on with the feed, then it replays nothing while close() is still held
                goOnWithTheFeedWhileCloseIsHeld(fixture, closing);

                // And close() and the start thread return once they are released
                afterTransition.release();
                closing.result().get(BOUND_SECONDS, SECONDS);
                feedRegistered.release();
                start.result().get(BOUND_SECONDS, SECONDS);
                assertNoReads(fixture);
            } finally {
                pauses.releaseAll();
            }
        });
    }

    private void goOnWithTheFeedWhileCloseIsHeld(Fixture fixture, Running closing) throws Exception {
        Running goingOn = runOnVirtualThread("handoff-application", () -> {
            fixture.projectionFeed().liveFeedReady();
            fixture.projectionFeed().catchUpAll();
        });
        goingOn.result().get(BOUND_SECONDS, SECONDS);
        assertNoReads(fixture);
        assertStillHeld(closing, "close()");
    }

    private void closeStopsTheReplacementEntryOfAStartThatSeesClosing(Class<?> projectionType) {
        run(projectionType, fixture -> {
            // Given the start thread held before its replacement exists, and close() held before it drains
            Pause beforeReplacement = new Pause(Handoff.START_BEFORE_REPLACEMENT, START_THREAD);
            Pause beforeStop = new Pause(Handoff.ENTRY_BEFORE_STOP, START_THREAD);
            Pause beforeDrain = new Pause(Handoff.CLOSE_BEFORE_DRAIN, CLOSE_THREAD);
            Pauses pauses = fixture.install(beforeReplacement, beforeStop, beforeDrain);
            try {
                Running start = fixture.startFromTestThread();
                beforeReplacement.awaitReached();
                Running delivery = fixture.deliverWaitingOnProjection();
                Running closing = fixture.closeOnVirtualThread();
                beforeDrain.awaitReached();
                assertStillWaiting(delivery, "while close() has not drained");

                // When the start thread registers its replacement, sees closing and is held right before it stops it
                beforeReplacement.release();
                beforeStop.awaitReached();
                beforeDrain.release();

                // Then close() has stopped the replacement and released the delivery while the start thread is still held
                assertReleased(delivery, "while the start thread was held before it stopped its replacement");
                assertStillHeld(start, "the start thread");

                // And both finish once the start thread is released, without a replay
                beforeStop.release();
                start.result().get(BOUND_SECONDS, SECONDS);
                closing.result().get(BOUND_SECONDS, SECONDS);
                assertNoReads(fixture);
            } finally {
                pauses.releaseAll();
            }
        });
    }

    private static void assertStillWaiting(Running delivery, String when) {
        assertThat(delivery.result().isDone()).as("delivery waiting on the projection's feed %s", when).isFalse();
    }

    private static void assertReleased(Running delivery, String when) {
        assertThatThrownBy(() -> delivery.result().get(BOUND_SECONDS, SECONDS))
                .as("delivery waiting on the projection's feed, released with a failure %s", when)
                .isInstanceOf(ExecutionException.class);
    }

    private static void assertRefusedAsStopped(Running delivery, String when) {
        assertThatThrownBy(() -> delivery.result().get(BOUND_SECONDS, SECONDS))
                .as("delivery to a stopped feed, refused %s", when)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasMessageContaining("was stopped before it went live");
    }

    private static void assertStillHeld(Running held, String what) {
        assertThat(held.result().isDone()).as("%s is still held", what).isFalse();
    }

    private static void assertNoReads(Fixture fixture) {
        assertThat(fixture.reader().reads.get()).as("reads of the event store").isZero();
    }

    private void run(Class<?> projectionType, Scenario scenario) {
        new ApplicationContextRunner()
                .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new)
                .withBean(PushCatchupStatusImpl.class, PushCatchupStatusImpl::new)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withBean(projectionType)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(DomainFeedConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> projectionFeed = context.getBean(DomainEventFeed.class);
                    @SuppressWarnings("unchecked")
                    CloudEventConverter<TestEvent> converter = context.getBean(CloudEventConverter.class);
                    projectionFeed.liveFeedReady();
                    Fixture fixture = new Fixture(context, projectionFeed, context.getBean(CountingReader.class), converter,
                            context.getBean(OccurrentBlockingAnnotationBeanPostProcessor.class).projectionRegistrarForTest());
                    try {
                        scenario.run(fixture);
                    } finally {
                        projectionFeed.stopCatchUp();
                    }
                });
    }

    @FunctionalInterface
    private interface Scenario {
        void run(Fixture fixture) throws Exception;
    }

    private record Fixture(AssertableApplicationContext context, DomainEventFeed<TestEvent> projectionFeed, CountingReader reader,
                           CloudEventConverter<TestEvent> converter, ProjectionAnnotationRegistrar registrar) {

        Pauses install(Pause... pauses) {
            Pauses installed = new Pauses(pauses);
            registrar.handoffTestHook = installed;
            return installed;
        }

        // A start requested from inside another feed's handler, so the activation is queued until the handler returns.
        Running startFromHandler(Runnable afterStart) {
            DomainEventFeed<TestEvent> handlerFeed = new DomainEventFeed<>(reader, converter, TestEvent::id);
            handlerFeed.register("handler", event -> {
                context.getBean(ManualStartPushSources.class).start(ID);
                afterStart.run();
            }, Filter.all());
            handlerFeed.goLive("handler");
            return runOnVirtualThread(START_THREAD, () -> handlerFeed.acceptAndWait(new TestEvent("start")));
        }

        // A start requested with no handler active, so it is not deferred.
        Running startFromTestThread() {
            return runOnVirtualThread(START_THREAD, () -> context.getBean(ManualStartPushSources.class).start(ID));
        }

        Running deliver() {
            return runOnVirtualThread("handoff-delivery", () -> projectionFeed.acceptAndWait(new TestEvent("delivered")));
        }

        Running deliverWaitingOnProjection() {
            Running delivery = runOnVirtualThread("handoff-delivery", () -> projectionFeed.acceptAndWait(new TestEvent("waiting")));
            await("the delivery to wait for the projection's start").atMost(BOUND_SECONDS, SECONDS)
                    .until(() -> delivery.thread().getState() == Thread.State.WAITING);
            return delivery;
        }

        Running closeOnVirtualThread() {
            return runOnVirtualThread(CLOSE_THREAD, context::close);
        }
    }

    // Holds the first thread with the given name that reaches the given handoff until it is released.
    private static final class Pause {
        private final Handoff point;
        private final String threadName;
        private final AtomicBoolean taken = new AtomicBoolean();
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        Pause(Handoff point, String threadName) {
            this.point = point;
            this.threadName = threadName;
        }

        void onHandoff(Handoff handoff) {
            if (handoff == point && Thread.currentThread().getName().equals(threadName) && taken.compareAndSet(false, true)) {
                reached.countDown();
                awaitUnchecked(released);
            }
        }

        void awaitReached() {
            awaitUnchecked(reached);
        }

        boolean hasReached() {
            return reached.getCount() == 0;
        }

        void release() {
            released.countDown();
        }
    }

    private static final class Pauses implements Consumer<Handoff> {
        private final List<Pause> pauses;

        Pauses(Pause... pauses) {
            this.pauses = List.of(pauses);
        }

        @Override
        public void accept(Handoff handoff) {
            pauses.forEach(pause -> pause.onHandoff(handoff));
        }

        void releaseAll() {
            pauses.forEach(Pause::release);
        }
    }

    private static Running runOnVirtualThread(String name, Runnable task) {
        FutureTask<Void> result = new FutureTask<>(task, null);
        return new Running(Thread.ofVirtual().name(name).start(result), result);
    }

    record Running(Thread thread, FutureTask<Void> result) {
    }

    private static void awaitUnchecked(CountDownLatch latch) {
        try {
            assertThat(latch.await(BOUND_SECONDS * 4, SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("TestEvent").build();
    }

    record TestEvent(String id) {
    }

    static final class CountingReader implements PositionOrderedReader {
        final AtomicInteger reads = new AtomicInteger();

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            reads.incrementAndGet();
            return List.of(cloudEvent("history")).stream();
        }

        @Override
        public long currentPosition() {
            reads.incrementAndGet();
            return 1;
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class DomainFeedConfiguration {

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
        CountingReader reader() {
            return new CountingReader();
        }

        @Bean(destroyMethod = "")
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter, CountingReader reader) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }
    }

    static class BackgroundProjection {
        @Projection(id = ID, source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return counting();
        }
    }

    static class LiveOnlyProjection {
        @Projection(id = ID, source = Source.PUSH, catchup = Catchup.NONE)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return counting();
        }
    }

    static class WaitUntilStartedProjection {
        @Projection(id = ID, source = Source.PUSH, startupMode = StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return counting();
        }
    }

    private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> counting() {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "k")
                .on(TestEvent.class, (state, event) -> state + 1)
                .build();
    }
}
