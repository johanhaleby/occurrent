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
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A {@code resumeSubscription(id)} that the {@link CatchupListener} of another subscription makes waits for the claim of
 * the resumed subscription. When another call holds that claim for longer than a call waits, the resume gives up and
 * throws, as its javadoc promises. On a running model there is nothing for the give-up to start, so it must not then
 * wait for the handover lock the call that kept the claim holds, or the listener, and the subscribe whose replay told
 * it, hang for as long as that call does.
 */
@DisplayName("StreamCatchupResumeFromAListenerGivesUpOnTheClaimOfARunningModel")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class StreamCatchupResumeFromAListenerGivesUpOnTheClaimOfARunningModelTest {

    private static final String X = "x";
    private static final String Y = "y";

    private final List<CloudEvent> receivedByX = new CopyOnWriteArrayList<>();
    private final CountDownLatch holdThePauseOfY = new CountDownLatch(1);
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private HookedSubscriptionModel liveDelegate;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_running_model_over_a_live_delegate_that_can_hold_a_pause() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        liveDelegate = new HookedSubscriptionModel(inMemory);
        model = new StreamCatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_the_pause_and_shut_down() {
        holdThePauseOfY.countDown();
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model"));
        try {
            shutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs or throws is left alone, the assertions of the test have already reported it
        }
    }

    @Test
    void a_resume_of_y_from_the_listener_of_the_replay_of_x_gives_up_after_the_claim_wait_while_a_pause_of_y_held_up_in_the_live_delegate_keeps_the_claim() throws Exception {
        // Given a running y whose pause is held up inside the live delegate, holding the claim and the handover lock of y
        Subscription subscribedY = model.subscribe(Y, StartAt.now(), event -> {
        });
        assertThat(subscribedY.waitUntilStarted(Duration.ofSeconds(10))).as("whether y started").isTrue();
        CompletableFuture<Void> pauseEntered = new CompletableFuture<>();
        liveDelegate.beforePause = id -> {
            if (id.equals(Y)) {
                pauseEntered.complete(null);
                awaitQuietly(holdThePauseOfY, 60);
            }
        };
        CompletableFuture<Void> pauseOfY = onAnotherThread("pause-of-y", () -> model.pauseSubscription(Y));
        assertThat(pauseEntered).as("whether the pause of y reached the live delegate").succeedsWithin(10, TimeUnit.SECONDS);
        // And a listener for x that resumes y once the replay of x has started
        AtomicBoolean listenerActed = new AtomicBoolean();
        CompletableFuture<Subscription> resumeFromTheListener = new CompletableFuture<>();
        model.listenForCatchup(X, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (listenerActed.compareAndSet(false, true)) {
                    try {
                        resumeFromTheListener.complete(model.resumeSubscription(Y));
                    } catch (RuntimeException e) {
                        resumeFromTheListener.completeExceptionally(e);
                    }
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        eventStore.write("stream", List.of(anEvent()));

        // When x subscribes from the beginning of time, so its replay tells the listener
        CompletableFuture<Void> subscribeOfX = onAnotherThread("subscribe-of-x", () -> model.subscribe(X, StartAtTime.beginningOfTime(), receivedByX::add));

        // Then the resume from the listener gives up once the claim wait ends, saying nothing was changed
        awaitQuietly(resumeFromTheListener, AbstractCatchupSubscriptionModel.LIFECYCLE_WAIT.plusSeconds(5));
        assertThat(resumeFromTheListener).as("whether the resume of y from the listener of x returned or threw within five seconds of the claim wait")
                .isDone();
        assertThat(resumeFromTheListener).as("the resume of y from the listener of x, which waits for the claim the pause of y keeps")
                .failsWithin(1, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(IllegalStateException.class)
                .withMessageContaining(Y)
                .withMessageContaining(AbstractCatchupSubscriptionModel.NOTHING_CHANGED);
        // And the subscribe and the replay of x go on while the pause of y is still held up
        assertThat(subscribeOfX).as("the subscribe of x whose replay told the listener").succeedsWithin(10, TimeUnit.SECONDS);
        eventually(10,() -> assertThat(receivedByX).as("what reached the action of x once its listener returned").hasSize(1));
        assertThat(pauseOfY).as("the pause of y held up in the live delegate").isNotDone();
        // And once the live delegate lets the pause go, y is paused on a model that still runs
        holdThePauseOfY.countDown();
        assertThat(pauseOfY).as("the pause of y once the live delegate let it go").succeedsWithin(10, TimeUnit.SECONDS);
        assertAll(
                () -> assertThat(model.isPaused(Y)).as("whether y is paused").isTrue(),
                () -> assertThat(model.isRunning()).as("whether the model runs").isTrue(),
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty()
        );
    }

    // Bounded, so a call held up by the test lets the test go on and the assertions report what it did
    private static void awaitQuietly(CountDownLatch latch, long seconds) {
        try {
            latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void awaitQuietly(CompletableFuture<?> future, Duration timeout) {
        try {
            future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (TimeoutException | ExecutionException ignored) {
            // Reported by the assertions on the future
        }
    }

    private static CloudEvent anEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static void eventually(long seconds, Runnable assertion) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).untilAsserted(assertion::run);
        } catch (ConditionTimeoutException e) {
            // Awaitility wraps the last failed assertion, which is the one to report
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
