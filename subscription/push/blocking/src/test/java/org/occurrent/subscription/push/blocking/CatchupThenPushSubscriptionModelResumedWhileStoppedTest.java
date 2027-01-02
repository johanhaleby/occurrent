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

package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.ManualStartSubscriptionModel;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * {@code resumeSubscription(id)} after a {@code stop()}, with no {@code start(..)} in between, has to run the catch-up
 * that the stop interrupted or that never began.
 */
@DisplayName("Resuming a push catch-up on a stopped model")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelResumedWhileStoppedTest {

    private static final Duration SOON = Duration.ofSeconds(5);

    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private final PushSubscriptionModel feed = new PushSubscriptionModel();
    // The store's listener doesn't feed the push model, so the model isn't paired with it and takes live events as from a broker
    private final InMemoryEventStore store = new InMemoryEventStore();
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final CountDownLatch handling = new CountDownLatch(1);
    private final CountDownLatch releaseHandler = new CountDownLatch(1);

    CatchupThenPushSubscriptionModelResumedWhileStoppedTest() {
        feed.liveFeedReady();
        store.write("s1", List.of(cloudEvent("1"), cloudEvent("2"), cloudEvent("3")));
    }

    @AfterEach
    void release() {
        releaseHandler.countDown();
        model.shutdown();
    }

    @Test
    void the_replay_a_stop_interrupted_runs_again_when_the_subscription_is_resumed() throws Exception {
        // Given
        stopDuringTheReplay();
        releaseHandler.countDown();
        await().atMost(SOON).until(() -> !model.isCatchingUp("sub"));
        handled.clear();

        // When
        boolean started = model.resumeSubscription("sub").waitUntilStarted(SOON);

        // Then
        assertThat(started).isTrue();
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "2", "3", "live");
    }

    @Test
    void a_subscription_made_on_a_stopped_model_replays_its_history_when_it_is_resumed() {
        // Given
        model.stop();
        assertThat(model.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted(SOON)).isFalse();
        assertThat(model.isPaused("sub")).isTrue();
        assertThat(handled).isEmpty();

        // When
        boolean started = model.resumeSubscription("sub").waitUntilStarted(SOON);

        // Then
        assertThat(started).isTrue();
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "2", "3", "live");
    }

    @Test
    void a_subscription_made_on_a_stopped_manual_start_model_in_front_replays_its_history_when_it_is_resumed() {
        // Given
        ManualStartSubscriptionModel manual = ManualStartSubscriptionModel.stoppedByDefault(model);
        manual.start(true);
        manual.stop();
        manual.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // When
        boolean started = manual.resumeSubscription("sub").waitUntilStarted(SOON);

        // Then
        assertThat(started).isTrue();
        assertThat(manual.isRunning()).isTrue();
        assertThatItCaughtUpAndIsLive();
        assertThat(handled).containsExactly("1", "2", "3", "live");
    }

    @Test
    void a_replay_interrupted_through_a_manual_start_model_in_front_runs_again_when_it_is_resumed() throws Exception {
        // Given
        ManualStartSubscriptionModel manual = ManualStartSubscriptionModel.stoppedByDefault(model);
        manual.start(true);
        manual.subscribe("sub", null, StartAt.subscriptionModelDefault(), this::parkOnTheFirstEvent);
        assertThat(handling.await(5, SECONDS)).isTrue();
        manual.stop();
        releaseHandler.countDown();
        await().atMost(SOON).until(() -> !model.isCatchingUp("sub"));

        // When
        boolean started = manual.resumeSubscription("sub").waitUntilStarted(SOON);

        // Then
        assertThat(started).isTrue();
        assertThatItCaughtUpAndIsLive();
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
        assertThat(handled).contains("1", "2", "3");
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
    void a_subscription_made_after_a_caught_up_one_was_resumed_on_the_stopped_model_replays_its_history() {
        // Given
        assertThat(model.subscribe("first", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted(SOON)).isTrue();
        model.stop();
        model.resumeSubscription("first");
        model.cancelSubscription("first");

        // When
        Subscription second = model.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // Then
        assertThat(second.waitUntilStarted(SOON)).isTrue();
        assertThat(handled).containsExactly("1", "2", "3");
    }

    @Test
    void a_resume_the_live_feed_refuses_leaves_the_model_stopped() throws Exception {
        // Given
        stopDuringTheReplay();
        releaseHandler.countDown();
        await().atMost(SOON).until(() -> !model.isCatchingUp("sub"));
        handled.clear();

        // When
        Throwable thrown = catchThrowable(() -> model.resumeSubscription("unknown"));

        // Then
        assertThat(thrown).isInstanceOf(UnknownSubscriptionException.class);
        assertThat(model.isRunning()).isFalse();
        assertThat(model.isPaused("sub")).isTrue();
        assertThat(handled).isEmpty();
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
        model.stop();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), this::parkOnTheFirstEvent);
        Subscription resumed = model.resumeSubscription("sub");
        assertThat(handling.await(5, SECONDS)).isTrue();

        // When
        model.stop();
        releaseHandler.countDown();

        // Then
        assertThat(resumed.waitUntilStarted(SOON)).isFalse();
        assertThat(handled).containsExactly("1");
        assertThat(marker.exists("sub")).isFalse();
        assertThat(model.isPaused("sub")).isTrue();

        bringBack.run();
        assertThatItCaughtUpAndIsLive();
    }

    @Test
    void a_shutdown_ends_the_replay_a_resume_started() throws Exception {
        // Given
        model.stop();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), this::parkOnTheFirstEvent);
        Subscription resumed = model.resumeSubscription("sub");
        assertThat(handling.await(5, SECONDS)).isTrue();

        // When
        Thread shutdown = Thread.ofVirtual().start(model::shutdown);
        await().during(Duration.ofMillis(200)).until(shutdown::isAlive);
        releaseHandler.countDown();
        assertThat(shutdown.join(SOON)).isTrue();

        // Then
        assertThat(resumed.waitUntilStarted(SOON)).isFalse();
        assertThat(handled).containsExactly("1");
        assertThat(marker.exists("sub")).isFalse();
    }

    @RepeatedTest(50)
    void of_two_resumes_at_once_one_runs_the_replay_and_the_other_is_refused() throws Exception {
        // Given
        model.stop();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));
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
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> {
            handlersAtOnce.add(running.incrementAndGet());
            Thread.yield();
            handled.add(e.getId());
            running.decrementAndGet();
        });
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

    private void stopDuringTheReplay() throws InterruptedException {
        subscribeParkedOnTheFirstEvent();
        model.stop();
    }

    private void subscribeParkedOnTheFirstEvent() throws InterruptedException {
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), this::parkOnTheFirstEvent);
        assertThat(handling.await(5, SECONDS)).isTrue();
    }

    private void parkOnTheFirstEvent(CloudEvent event) {
        handled.add(event.getId());
        handling.countDown();
        try {
            releaseHandler.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private void assertThatItCaughtUpAndIsLive() {
        assertThatItIsLive();
        assertThat(marker.exists("sub")).as("marker stored").isTrue();
    }

    private void assertThatItIsLive() {
        await().atMost(SOON).untilAsserted(() -> {
            assertThat(model.isCatchingUp("sub")).as("catching up").isFalse();
            assertThat(feed.acceptOrDefer(cloudEvent("live"))).isEqualTo(RoutingOutcome.DELIVERED);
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
}
