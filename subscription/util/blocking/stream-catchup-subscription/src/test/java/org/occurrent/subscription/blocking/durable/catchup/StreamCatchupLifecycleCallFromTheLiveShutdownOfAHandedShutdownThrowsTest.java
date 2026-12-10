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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.GateOnlyStartSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.InstanceOfAssertFactories.THROWABLE;

/**
 * A {@code shutdown()} made in an action runs on the lifecycle thread, and while a start holds the model lock inside the
 * live delegate's {@code start(..)} it runs the live delegate's {@code shutdown()} there without the lock. A lifecycle
 * call the live delegate's {@code shutdown()} makes on that thread would queue behind the very shutdown that waits for
 * it, so it throws {@link IllegalStateException} at once instead of hanging the lifecycle thread for good.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupLifecycleCallFromTheLiveShutdownOfAHandedShutdownThrowsTest {

    private static final String ID = "subscription";
    private static final Duration A_CALL_THAT_DOES_NOT_WAIT_FOR_ITS_OWN_THREAD = Duration.ofSeconds(5);

    enum Call {
        STOP("stop()") {
            @Override
            void on(StreamCatchupSubscriptionModel model) {
                model.stop();
            }
        },
        START("start(false)") {
            @Override
            void on(StreamCatchupSubscriptionModel model) {
                model.start(false);
            }
        },
        STOP_REPLAY("stopReplay()") {
            @Override
            void on(StreamCatchupSubscriptionModel model) {
                model.stopReplay();
            }
        },
        RESUME_REPLAY("resumeReplay()") {
            @Override
            void on(StreamCatchupSubscriptionModel model) {
                model.resumeReplay();
            }
        },
        RESUME_SUBSCRIPTION("resumeSubscription(id)") {
            @Override
            void on(StreamCatchupSubscriptionModel model) {
                model.resumeSubscription(ID);
            }
        };

        final String described;

        Call(String described) {
            this.described = described;
        }

        abstract void on(StreamCatchupSubscriptionModel model);
    }

    private StartsOnceShutDownSubscriptionModel live;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_stopped_model_over_a_live_delegate_whose_start_returns_only_once_it_is_shut_down() {
        live = new StartsOnceShutDownSubscriptionModel();
        model = new StreamCatchupSubscriptionModel(live, new InMemoryEventStore().withoutStreamPosition(), new CatchupSubscriptionModelConfig(100));
        model.subscribe(ID, null, StartAt.now(), event -> model.shutdown());
        model.stop();
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        live.release();
        CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(20, TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @EnumSource(Call.class)
    @Timeout(40)
    void a_lifecycle_call_from_the_live_shutdown_a_handed_shutdown_runs_without_the_lock_throws_on_the_lifecycle_thread_instead_of_waiting_for_it(Call call) throws Exception {
        // Given a start is inside the live delegate's start, and the live delegate's shutdown makes the call
        CompletableFuture<@Nullable Throwable> thrownByTheCall = new CompletableFuture<>();
        CompletableFuture<String> threadOfTheCall = new CompletableFuture<>();
        live.duringShutdown = () -> {
            threadOfTheCall.complete(Thread.currentThread().getName());
            thrownByTheCall.complete(catchThrowable(() -> call.on(model)));
        };
        live.holdTheNextStart();
        CompletableFuture.runAsync(() -> model.start(false), daemonExecutor("start-under-test"));
        assertThat(live.startEntered.await(5, TimeUnit.SECONDS)).as("whether the start is inside the live delegate's start").isTrue();

        // When an action shuts the model down, so the shutdown is handed to the lifecycle thread
        CompletableFuture.runAsync(() -> live.callTheKeptAction(ID), daemonExecutor("live-call"));

        // Then the call from the live delegate's shutdown runs on the lifecycle thread and throws there without waiting for it
        assertThat(threadOfTheCall).as("the thread the live delegate's shutdown made the " + call.described + " on").succeedsWithin(A_CALL_THAT_DOES_NOT_WAIT_FOR_ITS_OWN_THREAD)
                .asString().startsWith("occurrent-catchup-lifecycle");
        assertThat(thrownByTheCall).as("what the " + call.described + " from the live delegate's shutdown on the lifecycle thread threw").succeedsWithin(A_CALL_THAT_DOES_NOT_WAIT_FOR_ITS_OWN_THREAD)
                .isInstanceOf(IllegalStateException.class)
                .asInstanceOf(THROWABLE)
                .hasMessageContaining("from the thread that runs the calls handed over from an action outside the model lock")
                .hasMessageContaining("Nothing was changed.");
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // Keeps the action it was given and calls it when told to. A start it was told to hold returns only once its
    // shutdown() has been called, as the MongoDB change-stream model's does while it waits for its stream to start
    private static final class StartsOnceShutDownSubscriptionModel implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        private final Map<String, Consumer<CloudEvent>> kept = new ConcurrentHashMap<>();
        private final Set<String> running = ConcurrentHashMap.newKeySet();
        private final CountDownLatch shutdownCalled = new CountDownLatch(1);
        final CountDownLatch startEntered = new CountDownLatch(1);
        private volatile boolean holdsTheNextStart;
        private volatile boolean runs = true;
        volatile Runnable duringShutdown = () -> {
        };

        void holdTheNextStart() {
            holdsTheNextStart = true;
        }

        // Ends a held start that nothing else ended, which a test does in a finally
        void release() {
            shutdownCalled.countDown();
        }

        void callTheKeptAction(String subscriptionId) {
            CloudEvent event = CloudEventBuilder.v1().withId("live1").withSource(URI.create("urn:test")).withType("Tested").build();
            kept.get(subscriptionId).accept(event);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            kept.put(subscriptionId, action);
            running.add(subscriptionId);
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("live start read now");
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public void stop() {
            runs = false;
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            if (holdsTheNextStart) {
                holdsTheNextStart = false;
                startEntered.countDown();
                HookedSubscriptionModel.awaitLatch(shutdownCalled);
            }
            runs = true;
        }

        @Override
        public void startGateOnly() {
            if (holdsTheNextStart) {
                holdsTheNextStart = false;
                startEntered.countDown();
                HookedSubscriptionModel.awaitLatch(shutdownCalled);
            }
            runs = true;
        }

        @Override
        public boolean isRunning() {
            return runs;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return running.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return false;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return subscribe(subscriptionId, null, StartAt.now(), kept.get(subscriptionId));
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            running.remove(subscriptionId);
        }

        @Override
        public void shutdown() {
            shutdownCalled.countDown();
            Runnable during = duringShutdown;
            duringShutdown = () -> {
            };
            during.run();
            runs = false;
        }
    }
}
