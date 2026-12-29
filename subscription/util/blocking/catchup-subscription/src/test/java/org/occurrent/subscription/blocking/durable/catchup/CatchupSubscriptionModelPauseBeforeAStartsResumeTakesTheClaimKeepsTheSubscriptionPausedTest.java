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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code pauseSubscription(x)} that returned after a {@code start(true)} found x with no new pause, and before the
 * start took the claim of x to resume it, keeps x paused once the start returns. The live delegate offers no prepared
 * resume, so the start resumes x as read.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelPauseBeforeAStartsResumeTakesTheClaimKeepsTheSubscriptionPausedTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 15;

    private final List<String> idsDeliveredToX = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_offers_no_prepared_resume() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(new CheckpointAwareInMemorySubscriptionModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void shut_down_without_waiting_for_a_call_that_never_returned() {
        shutDownOnADaemonThread(model::shutdown);
        shutDownOnADaemonThread(inMemory::shutdown);
    }

    @Test
    void a_pause_of_x_that_returned_before_the_start_claimed_its_resume_leaves_x_paused_and_x_gets_no_later_event() throws Exception {
        // Given x is paused through the model, the live delegate holds it paused, and the model is stopped
        model.subscribe(X, null, StartAt.now(), event -> idsDeliveredToX.add(event.getId()));
        model.pauseSubscription(X);
        model.stop();
        assertThat(inMemory.isPaused(X)).as("whether the live delegate holds x paused").isTrue();

        // And between the start's pause check of x and its claim of x, x is resumed on the live delegate and paused again through the model
        AtomicBoolean enteredTheGap = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> pauseInTheGapThrew = new AtomicReference<>();
        childThatRunsTheStartsResumes().runBeforeAStartClaimsAResume(() -> {
            if (enteredTheGap.compareAndSet(false, true)) {
                try {
                    CompletableFuture.runAsync(() -> {
                        inMemory.resumeSubscription(X);
                        model.pauseSubscription(X);
                    }, daemonExecutor("pause-of-x-in-the-gap")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    pauseInTheGapThrew.set(e);
                }
            }
        });

        // When a start(true) resumes what the live delegate holds paused
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);

        // Then
        assertThat(enteredTheGap).as("whether the start reached its claim of the resume of x").isTrue();
        assertThat(pauseInTheGapThrew.get()).as("what the pause of x made before the start's claim threw").isNull();
        assertThat(model.isPaused(X)).as("whether x is paused once the start returned").isTrue();
        assertThat(inMemory.isPaused(X)).as("whether the live delegate holds x paused once the start returned").isTrue();
        String writtenAfterTheStart = write();
        // Gives a delivery to x 500 ms to arrive
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);
        assertThat(idsDeliveredToX).as("what x was delivered after the start returned").doesNotContain(writtenAfterTheStart);
    }

    // The child that makes the StartResumes of this model, and so runs its hook before a claim
    private AbstractCatchupSubscriptionModel childThatRunsTheStartsResumes() throws Exception {
        Method anyCatchupModel = CatchupSubscriptionModel.class.getDeclaredMethod("anyCatchupModel");
        anyCatchupModel.setAccessible(true);
        return (AbstractCatchupSubscriptionModel) anyCatchupModel.invoke(model);
    }

    private String write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static void shutDownOnADaemonThread(Runnable shutdown) {
        try {
            CompletableFuture.runAsync(shutdown, daemonExecutor("shutdown")).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            // A call that never returned holds the lock, and the daemon threads end with the test JVM
        }
    }

    // Passes on to the in-memory model and reports a checkpoint, which the catch-up model requires
    private record CheckpointAwareInMemorySubscriptionModel(InMemorySubscriptionModel delegate) implements CheckpointAwareSubscriptionModel {

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }
}
