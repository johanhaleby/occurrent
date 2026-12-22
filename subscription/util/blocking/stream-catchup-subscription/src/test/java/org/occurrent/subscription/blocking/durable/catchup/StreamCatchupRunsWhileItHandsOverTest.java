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

package org.occurrent.subscription.blocking.durable.catchup;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A subscription whose history replay has ended stays running and not paused while the wrapped model's
 * {@code subscribe(..)} has not yet registered it, and reads as it should once a failure, a pause, a cancel, a stop or
 * a shutdown has ended that.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class StreamCatchupRunsWhileItHandsOverTest {

    private static final String X = "x";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Consumer<CloudEvent> IGNORE = event -> {
    };

    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch mayReturn = new CountDownLatch(1);
    private final CountDownLatch registeredAsPaused = new CountDownLatch(1);
    private final CountDownLatch registeredMayReturn = new CountDownLatch(1);
    // Set before mayReturn is released, the held wrapped subscribe then throws it
    private volatile @Nullable RuntimeException thrownByTheWrappedSubscribe;
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel live;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_whose_wrapped_subscribe_of_x_is_held() {
        inMemory = new InMemorySubscriptionModel();
        live = new HookedSubscriptionModel(inMemory);
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
        live.beforeSubscribe = id -> {
            if (X.equals(id)) {
                entered.countDown();
                HookedSubscriptionModel.awaitLatch(mayReturn);
                RuntimeException failure = thrownByTheWrappedSubscribe;
                if (failure != null) {
                    throw failure;
                }
            }
        };
    }

    @AfterEach
    void shut_down() throws Exception {
        mayReturn.countDown();
        registeredMayReturn.countDown();
        registeredAsPaused.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_resumed_paused_subscribe_is_running_and_not_paused_while_the_wrapped_model_has_not_registered_it() throws Exception {
        // Given a subscribe made paused
        model.subscribePaused(X, null, StartAtTime.beginningOfTime(), IGNORE);

        // When a resume of it has returned and the handover is held inside the wrapped subscribe
        Subscription subscription = model.resumeSubscription(X);

        // Then it is running and not paused, both during the handover and after it
        assertRunningAndNotPausedDuringAndAfterTheHandover(subscription);
    }

    @Test
    void a_subscribe_is_running_and_not_paused_while_the_wrapped_model_has_not_registered_it() throws Exception {
        // When a subscribe's handover is held inside the wrapped subscribe
        Subscription subscription = model.subscribe(X, null, StartAtTime.beginningOfTime(), IGNORE);

        // Then it is running and not paused, both during the handover and after it
        assertRunningAndNotPausedDuringAndAfterTheHandover(subscription);
    }

    @Test
    void a_subscribe_is_neither_running_nor_paused_once_the_wrapped_subscribe_has_thrown() throws Exception {
        // Given a subscribe whose handover is held inside the wrapped subscribe
        Subscription subscription = model.subscribe(X, null, StartAtTime.beginningOfTime(), IGNORE);
        awaitTheHandover();

        // When the wrapped subscribe throws
        RuntimeException failure = new IllegalStateException("the wrapped subscribe failed");
        thrownByTheWrappedSubscribe = failure;
        mayReturn.countDown();

        // Then the handle fails with it and the subscription is gone
        assertThatThrownBy(() -> subscription.waitUntilStarted(WAIT)).as("what waitUntilStarted threw").isSameAs(failure);
        assertThat(model.isRunning(X)).as("isRunning(x) after the handover failed").isFalse();
        assertThat(model.isPaused(X)).as("isPaused(x) after the handover failed").isFalse();
    }

    @Test
    void a_pause_made_while_the_wrapped_subscribe_is_held_leaves_the_subscription_paused() throws Exception {
        // Given
        model.subscribe(X, null, StartAtTime.beginningOfTime(), IGNORE);
        awaitTheHandover();

        // When
        callFromAnotherThreadWhileTheWrappedSubscribeIsHeld("pause", () -> model.pauseSubscription(X));

        // Then
        assertThat(model.isPaused(X)).as("isPaused(x) after the pause returned").isTrue();
        assertThat(model.isRunning(X)).as("isRunning(x) after the pause returned").isFalse();
    }

    @Test
    void a_cancel_made_while_the_wrapped_subscribe_is_held_leaves_the_subscription_neither_running_nor_paused() throws Exception {
        // Given
        model.subscribe(X, null, StartAtTime.beginningOfTime(), IGNORE);
        awaitTheHandover();

        // When
        callFromAnotherThreadWhileTheWrappedSubscribeIsHeld("cancel", () -> model.cancelSubscription(X));

        // Then
        assertThat(model.isRunning(X)).as("isRunning(x) after the cancel returned").isFalse();
        assertThat(model.isPaused(X)).as("isPaused(x) after the cancel returned").isFalse();
    }

    @Test
    void a_stop_made_while_the_wrapped_subscribe_is_held_leaves_the_subscription_not_running() throws Exception {
        // Given
        model.subscribe(X, null, StartAtTime.beginningOfTime(), IGNORE);
        awaitTheHandover();

        // When
        callFromAnotherThreadWhileTheWrappedSubscribeIsHeld("stop", model::stop);

        // Then
        assertThat(model.isRunning(X)).as("isRunning(x) after the stop returned").isFalse();
    }

    @Test
    void a_shutdown_under_way_reads_the_subscription_as_not_running_while_the_wrapped_subscribe_is_still_held() throws Exception {
        // Given
        model.subscribe(X, null, StartAtTime.beginningOfTime(), IGNORE);
        awaitTheHandover();
        CountDownLatch wrappedShutdownEntered = new CountDownLatch(1);
        live.beforeShutdown = wrappedShutdownEntered::countDown;

        // When a shutdown made on another thread has reached the wrapped model
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-under-test"));
        assertThat(wrappedShutdownEntered.await(20, TimeUnit.SECONDS)).as("whether the shutdown reached the wrapped model while the subscribe is held").isTrue();

        // Then
        assertThat(mayReturn.getCount()).as("whether the wrapped subscribe is still held").isEqualTo(1);
        assertThat(model.isRunning(X)).as("isRunning(x) once the shutdown has begun").isFalse();

        mayReturn.countDown();
        shutdown.get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_subscription_the_wrapped_model_has_registered_as_paused_is_not_running_while_its_subscribe_is_still_held() throws Exception {
        // Given a wrapped subscribe that registers x, sees it paused and then does not return
        live.beforeSubscribe = id -> {
        };
        live.afterSubscribe = id -> {
            if (X.equals(id)) {
                inMemory.pauseSubscription(X);
                registeredAsPaused.countDown();
                HookedSubscriptionModel.awaitLatch(registeredMayReturn);
            }
        };
        Subscription subscription = model.subscribe(X, null, StartAtTime.beginningOfTime(), IGNORE);
        assertThat(registeredAsPaused.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("whether the wrapped model registered x as paused").isTrue();

        // Then it reads as paused and not running
        assertThat(model.isPaused(X)).as("isPaused(x) while registered as paused and the subscribe is held").isTrue();
        assertThat(model.isRunning(X)).as("isRunning(x) while registered as paused and the subscribe is held").isFalse();

        // And as running once the wrapped model has resumed it, still held
        inMemory.resumeSubscription(X);
        assertThat(model.isRunning(X)).as("isRunning(x) once resumed and the subscribe is held").isTrue();
        assertThat(model.isPaused(X)).as("isPaused(x) once resumed and the subscribe is held").isFalse();

        // And after the handover
        registeredMayReturn.countDown();
        assertThat(subscription.waitUntilStarted(WAIT)).as("whether x started once the wrapped subscribe was released").isTrue();
        assertThat(model.isRunning(X)).as("isRunning(x) after the handover").isTrue();
        assertThat(model.isPaused(X)).as("isPaused(x) after the handover").isFalse();
    }

    private void awaitTheHandover() throws InterruptedException {
        assertThat(entered.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("whether the handover entered the wrapped subscribe").isTrue();
    }

    // A call that waits for the handover has not returned within a second, one that does not has. The wrapped subscribe
    // is held until the first, so the test ends either way and never depends on the call blocking
    private void callFromAnotherThreadWhileTheWrappedSubscribeIsHeld(String name, Runnable call) throws Exception {
        CompletableFuture<Void> made = CompletableFuture.runAsync(call, daemonExecutor(name + "-under-test"));
        try {
            made.get(1, TimeUnit.SECONDS);
        } catch (TimeoutException ignored) {
            // The call is waiting for the handover
        }
        mayReturn.countDown();
        made.get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private void assertRunningAndNotPausedDuringAndAfterTheHandover(Subscription subscription) throws InterruptedException {
        awaitTheHandover();

        assertThat(model.isRunning(X)).as("isRunning(x) while the wrapped subscribe is held").isTrue();
        assertThat(model.isPaused(X)).as("isPaused(x) while the wrapped subscribe is held").isFalse();
        assertThat(model.isCatchingUp(X)).as("isCatchingUp(x) while the wrapped subscribe is held").isFalse();

        mayReturn.countDown();
        assertThat(subscription.waitUntilStarted(WAIT)).as("whether x started once the wrapped subscribe was released").isTrue();

        assertThat(model.isRunning(X)).as("isRunning(x) after the handover").isTrue();
        assertThat(model.isPaused(X)).as("isPaused(x) after the handover").isFalse();
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
