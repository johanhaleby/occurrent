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

package org.occurrent.subscription.push.reactor;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * {@code resumeSubscription(id)} after a {@code stop()}, with no {@code start(true)} in between, has to run the catch-up
 * that the stop interrupted or that never began.
 */
@NullMarked
@DisplayName("Resuming a reactor push catch-up on a stopped model")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelResumedWhileStoppedTest {

    private static final Duration SOON = Duration.ofSeconds(5);

    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final PushSubscriptionModel feed = ReadyFeeds.pushModel();
    private final ReaderWithAnUnwind store = new ReaderWithAnUnwind();
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final CountDownLatch handling = new CountDownLatch(1);
    private final CountDownLatch releaseHandler = new CountDownLatch(1);

    CatchupThenPushSubscriptionModelResumedWhileStoppedTest() {
        store.events.append(List.of(cloudEvent("1"), cloudEvent("2"), cloudEvent("3")));
    }

    @AfterEach
    void release() {
        releaseHandler.countDown();
        store.releaseUnwind.countDown();
        model.shutdown();
    }

    @Test
    void the_replay_a_stop_interrupted_runs_again_when_the_subscription_is_resumed() throws Exception {
        // Given
        stopDuringTheReplay();
        releaseHandler.countDown();
        awaitTheReplayHasEnded();
        handled.clear();

        // When
        model.resumeSubscription("sub").waitUntilStarted().block(SOON);

        // Then
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "2", "3", "live");
    }

    @Test
    void a_subscription_made_on_a_stopped_model_replays_its_history_when_it_is_resumed() {
        // Given
        subscribeOnTheStoppedModel(recordInto(handled));
        assertThat(model.isPaused("sub")).isTrue();
        assertThat(handled).isEmpty();

        // When
        model.resumeSubscription("sub").waitUntilStarted().block(SOON);

        // Then
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "2", "3", "live");
    }

    @Test
    void a_resume_on_a_thread_that_may_not_block_replays_the_history_on_one_that_may() {
        // Given
        Set<Boolean> handledWhereBlockingIsRefused = ConcurrentHashMap.newKeySet();
        subscribeOnTheStoppedModel(event -> Mono.fromRunnable(() -> {
            handledWhereBlockingIsRefused.add(Schedulers.isInNonBlockingThread());
            handled.add(event.getId());
        }));

        // When
        Mono.fromCallable(() -> {
            assertThat(Schedulers.isInNonBlockingThread()).isTrue();
            return model.resumeSubscription("sub");
        }).subscribeOn(Schedulers.parallel()).flatMap(Subscription::waitUntilStarted).block(SOON);

        // Then
        assertThat(handled).containsExactly("1", "2", "3");
        assertThat(handledWhereBlockingIsRefused).containsExactly(false);
    }

    @Test
    void a_resume_before_the_stopped_replay_has_ended_overtakes_the_stop() throws Exception {
        // Given
        stopDuringTheReplay();

        // When
        model.resumeSubscription("sub");
        releaseHandler.countDown();

        // Then
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "2", "3", "live");
    }

    @Test
    void a_resume_before_the_stopped_replay_has_ended_also_calls_off_a_pause_made_before_the_stop() throws Exception {
        // Given
        subscribeParkedOnTheFirstEvent();
        model.pauseSubscription("sub");
        model.stop();

        // When
        model.resumeSubscription("sub");
        releaseHandler.countDown();

        // Then
        assertThatItCaughtUpAndIsLive();
        assertThat(model.isPaused("sub")).isFalse();
    }

    @Test
    void a_resume_while_the_stopped_replay_unwinds_replays_the_history_again() throws Exception {
        assertThatTheHistoryIsReplayedAgainWhenResumedWhileTheStoppedReplayUnwinds(() -> {
        }, () -> model.resumeSubscription("sub"));
    }

    @Test
    void a_resume_while_the_stopped_replay_unwinds_replays_the_history_again_after_a_pause_made_before_the_stop() throws Exception {
        assertThatTheHistoryIsReplayedAgainWhenResumedWhileTheStoppedReplayUnwinds(() -> model.pauseSubscription("sub"), () -> model.resumeSubscription("sub"));
        assertThat(model.isPaused("sub")).isFalse();
    }

    @Test
    void a_resume_after_a_start_without_resuming_while_the_stopped_replay_unwinds_replays_the_history_again() throws Exception {
        assertThatTheHistoryIsReplayedAgainWhenResumedWhileTheStoppedReplayUnwinds(() -> {
        }, () -> {
            model.start(false);
            model.resumeSubscription("sub");
        });
    }

    @Test
    void a_start_without_resuming_after_a_resume_while_the_stopped_replay_unwinds_still_replays_the_history_again() throws Exception {
        assertThatTheHistoryIsReplayedAgainWhenResumedWhileTheStoppedReplayUnwinds(() -> {
        }, () -> {
            model.resumeSubscription("sub");
            model.start(false);
        });
    }

    // The stopped replay has already decided to end, so clearing the stop can no longer let it carry on
    private void assertThatTheHistoryIsReplayedAgainWhenResumedWhileTheStoppedReplayUnwinds(Runnable beforeTheStop, Runnable resume) throws InterruptedException {
        // Given
        subscribeParkedOnTheFirstEvent();
        beforeTheStop.run();
        store.parksTheUnwind = true;
        model.stop();
        releaseHandler.countDown();
        assertThat(store.unwinding.await(5, SECONDS)).isTrue();

        // When
        resume.run();
        store.parksTheUnwind = false;
        store.releaseUnwind.countDown();

        // Then
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "1", "2", "3", "live");
    }

    @Test
    void a_stop_after_a_resume_while_the_stopped_replay_unwinds_leaves_it_stopped() throws Exception {
        // Given
        subscribeParkedOnTheFirstEvent();
        store.parksTheUnwind = true;
        model.stop();
        releaseHandler.countDown();
        assertThat(store.unwinding.await(5, SECONDS)).isTrue();

        // When
        model.resumeSubscription("sub");
        model.stop();
        model.start(false);
        store.parksTheUnwind = false;
        store.releaseUnwind.countDown();

        // Then
        await().during(Duration.ofMillis(300)).atMost(SOON).untilAsserted(() -> assertThat(model.isCatchingUp("sub")).isFalse());
        assertThat(model.isPaused("sub")).isTrue();
        assertThat(handled).containsExactly("1");
    }

    @Test
    void a_subscription_made_after_a_caught_up_one_was_resumed_on_the_stopped_model_replays_its_history() {
        // Given
        model.subscribe("first", null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()).waitUntilStarted().block(SOON);
        await().atMost(SOON).until(() -> !model.isCatchingUp("first"));
        model.stop();
        model.resumeSubscription("first");
        model.cancelSubscription("first").block(SOON);

        // When
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), recordInto(handled)).waitUntilStarted().block(SOON);

        // Then
        assertThat(handled).containsExactly("1", "2", "3");
    }

    @Test
    void a_resume_the_live_feed_refuses_leaves_the_model_stopped() throws Exception {
        // Given
        stopDuringTheReplay();
        releaseHandler.countDown();
        awaitTheReplayHasEnded();
        handled.clear();

        // When
        Throwable thrown = catchThrowable(() -> model.resumeSubscription("unknown"));

        // Then
        assertThat(thrown).isInstanceOf(UnknownSubscriptionException.class);
        assertThat(model.isRunning()).isFalse();
        assertThat(model.isPaused("sub")).isTrue();
        assertThat(handled).isEmpty();

        model.cancelSubscription("sub").block(SOON);
        model.subscribe("next", null, StartAt.subscriptionModelDefault(), recordInto(handled)).waitUntilStarted().block(SOON);
        assertThat(handled).as("handled by a subscription made on the model that is still stopped").isEmpty();
    }

    @Test
    void a_stop_after_the_resume_interrupts_the_replay_again_until_a_start_resumes_every_subscription() throws Exception {
        assertThatAStopAfterTheResumeInterruptsTheReplayUntil(() -> model.start(true));
    }

    @Test
    void a_stop_after_the_resume_interrupts_the_replay_again_until_a_resume_after_a_start_without_resuming() throws Exception {
        assertThatAStopAfterTheResumeInterruptsTheReplayUntil(() -> {
            model.start(false);
            model.resumeSubscription("sub");
        });
    }

    @Test
    void a_stop_after_the_resume_interrupts_the_replay_again_until_another_resume() throws Exception {
        assertThatAStopAfterTheResumeInterruptsTheReplayUntil(() -> model.resumeSubscription("sub"));
    }

    private void assertThatAStopAfterTheResumeInterruptsTheReplayUntil(Runnable bringBack) throws InterruptedException {
        // Given
        subscribeOnTheStoppedModel(parkOnTheFirstEvent());
        Subscription resumed = model.resumeSubscription("sub");
        assertThat(handling.await(5, SECONDS)).isTrue();

        // When
        model.stop();
        releaseHandler.countDown();

        // Then
        resumed.waitUntilStarted().block(SOON);
        assertThat(handled).containsExactly("1");
        assertThat(markerStored()).isFalse();
        assertThat(model.isPaused("sub")).isTrue();

        bringBack.run();
        assertThatItCaughtUpAndIsLive();
    }

    @Test
    void a_shutdown_ends_the_replay_a_resume_started() throws Exception {
        // Given
        subscribeOnTheStoppedModel(parkOnTheFirstEvent());
        Subscription resumed = model.resumeSubscription("sub");
        assertThat(handling.await(5, SECONDS)).isTrue();

        // When
        Thread shutdown = Thread.ofVirtual().start(model::shutdown);
        await().during(Duration.ofMillis(200)).until(shutdown::isAlive);
        releaseHandler.countDown();
        assertThat(shutdown.join(SOON)).isTrue();

        // Then
        resumed.waitUntilStarted().block(SOON);
        assertThat(handled).containsExactly("1");
        assertThat(markerStored()).isFalse();
    }

    @RepeatedTest(50)
    void of_two_resumes_at_once_one_runs_the_replay_and_the_other_is_refused() throws Exception {
        // Given
        // Waits for the stopped replay to end, since two resumes made before that can both be accepted
        subscribeOnTheStoppedModel(recordInto(handled));
        List<Throwable> refused = new CopyOnWriteArrayList<>();

        // When
        allAtOnce(Stream.<Runnable>generate(() -> () -> model.resumeSubscription("sub")).limit(2).toList(), refused);

        // Then
        assertThat(refused).singleElement().isInstanceOf(SubscriptionAlreadyRunningException.class);
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "2", "3", "live");
    }

    // Whatever order the calls take, a subscription that isn't paused afterwards gets caught up and live, a start(true)
    // brings back one that is, and no two replays ran the handler at once. A stop that lands after the last replayed
    // event leaves no marker, see stop(), so this asks for none.
    @RepeatedTest(200)
    void a_resume_that_races_a_stop_and_a_start_never_leaves_the_subscription_stuck() throws Exception {
        // Given
        AtomicInteger running = new AtomicInteger();
        Set<Integer> handlersAtOnce = ConcurrentHashMap.newKeySet();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), event -> Mono.fromRunnable(() -> {
            handlersAtOnce.add(running.incrementAndGet());
            Thread.yield();
            handled.add(event.getId());
            running.decrementAndGet();
        }));
        model.stop();

        // When
        allAtOnce(List.of(() -> model.resumeSubscription("sub"), model::stop, () -> model.start(false), () -> model.start(true)), new CopyOnWriteArrayList<>());
        if (!model.isPaused("sub")) {
            assertThatItIsLive();
        }
        model.start(true);

        // Then
        assertThatItIsLive();
        assertThat(handlersAtOnce).containsExactly(1);
    }

    // No start(..) runs here, so only the resume can bring the replay back, wherever it lands in the replay's end
    @RepeatedTest(200)
    void a_resume_that_races_the_end_of_the_stopped_replay_always_brings_the_subscription_back() throws Exception {
        // Given
        stopDuringTheReplay();

        // When
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        allAtOnce(List.of(() -> model.resumeSubscription("sub"), releaseHandler::countDown), failures);

        // Then
        assertThat(failures).isEmpty();
        assertThatItIsLive();
    }

    private static void allAtOnce(List<Runnable> calls, List<Throwable> failures) throws Exception {
        CyclicBarrier together = new CyclicBarrier(calls.size());
        List<Thread> threads = calls.stream().map(call -> Thread.ofPlatform().start(() -> {
            try {
                together.await();
                call.run();
            } catch (Throwable e) {
                failures.add(e);
            }
        })).toList();
        for (Thread thread : threads) {
            assertThat(thread.join(SOON)).isTrue();
        }
    }

    // Returns once the replay the subscribe launched has ended at the stop
    private void subscribeOnTheStoppedModel(Function<CloudEvent, Mono<Void>> handler) {
        model.stop();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted().block(SOON);
        awaitTheReplayHasEnded();
    }

    private void stopDuringTheReplay() throws InterruptedException {
        subscribeParkedOnTheFirstEvent();
        model.stop();
    }

    private void subscribeParkedOnTheFirstEvent() throws InterruptedException {
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), parkOnTheFirstEvent());
        assertThat(handling.await(5, SECONDS)).isTrue();
    }

    private void awaitTheReplayHasEnded() {
        await().atMost(SOON).until(() -> !model.isCatchingUp("sub"));
    }

    private Function<CloudEvent, Mono<Void>> parkOnTheFirstEvent() {
        return handledBy(event -> {
            handled.add(event.getId());
            handling.countDown();
            awaitLatch(releaseHandler);
        });
    }

    private static Function<CloudEvent, Mono<Void>> recordInto(List<String> handled) {
        return handledBy(event -> handled.add(event.getId()));
    }

    private static Function<CloudEvent, Mono<Void>> handledBy(Consumer<CloudEvent> handler) {
        return event -> Mono.fromRunnable(() -> handler.accept(event));
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private boolean markerStored() {
        return Boolean.TRUE.equals(marker.read("sub").hasElement().block(SOON));
    }

    private void assertThatItCaughtUpAndIsLive() {
        assertThatItIsLive();
        assertThat(markerStored()).as("marker stored").isTrue();
    }

    private void assertThatItIsLive() {
        await().atMost(SOON).untilAsserted(() -> {
            assertThat(model.isCatchingUp("sub")).as("catching up").isFalse();
            assertThat(feed.acceptOrDefer(cloudEvent("live")).block(SOON)).isEqualTo(RoutingOutcome.DELIVERED);
        });
        assertThat(model.isRunning("sub")).isTrue();
        assertThat(handled).contains("1", "2", "3", "live");
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Created")
                .build();
    }

    // Can hold a stopped replay after it decided to end and before the model hears that it did
    private static final class ReaderWithAnUnwind implements PositionOrderedReader {
        private final InMemoryReactivePositionOrderedReader events = new InMemoryReactivePositionOrderedReader();
        private final CountDownLatch unwinding = new CountDownLatch(1);
        private final CountDownLatch releaseUnwind = new CountDownLatch(1);
        private volatile boolean parksTheUnwind = false;

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            // Hidden, or the operators are fused and the replay's end doesn't cancel the read
            return events.readInPositionOrder(filter, range).hide().doOnCancel(() -> {
                if (parksTheUnwind) {
                    unwinding.countDown();
                    awaitLatch(releaseUnwind);
                }
            });
        }

        @Override
        public Mono<Long> currentPosition() {
            return events.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return events.writesPosition();
        }
    }
}
