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
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code start(true)} reads the checkpoint of each subscription the live delegate holds paused after its turn, on a
 * thread of that subscription's own, and a start nested inside the live delegate's {@code start(..)} leaves those reads
 * until the model lock is free. A checkpoint storage that doesn't answer for one subscription so holds up that
 * subscription's resume alone, and no lock. A {@code shutdown()} from another thread must then return at once, without
 * throwing, and shut the live delegate down, and the read that answers afterwards must change nothing.
 * <p>
 * Each test asserts with a bounded wait on a shutdown run off the test thread, so a shutdown that never returns fails on
 * its assertion rather than on a timeout.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupShutdownBehindANestedStartWaitingForAStorageTest {

    private static final List<String> IDS = List.of("first", "second");
    private static final String NOT_ANSWERED_FOR = "second";

    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel wrapped;
    private AnswersNothingForOneSubscription storage;
    private StreamCatchupSubscriptionModel model;
    private final AtomicBoolean acted = new AtomicBoolean();
    private final AtomicReference<@Nullable Throwable> shutdownThrew = new AtomicReference<>();
    private final CountDownLatch shutdownReturned = new CountDownLatch(1);
    private final CountDownLatch outerStartReturned = new CountDownLatch(1);
    private final CountDownLatch functionReturned = new CountDownLatch(1);
    private final List<String> subscribedInTheLiveDelegate = new CopyOnWriteArrayList<>();
    private volatile long shutdownTookNanos;

    @BeforeEach
    void create_a_model_over_a_wrapped_model_with_a_checkpoint_storage_that_answers_nothing_for_one_subscription() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedSubscriptionModel(inMemory);
        wrapped.beforeSubscribe = subscribedInTheLiveDelegate::add;
        storage = new AnswersNothingForOneSubscription();
        model = new StreamCatchupSubscriptionModel(wrapped, new InMemoryEventStore(inMemory).withoutStreamPosition(),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
    }

    @AfterEach
    void let_the_storage_answer_and_shut_down_without_waiting_for_a_start_that_never_returned() {
        storage.answer();
        shutDownOnADaemonThread(model::shutdown);
        shutDownOnADaemonThread(inMemory::shutdown);
    }

    @Test
    @Timeout(60)
    void a_shutdown_while_a_resume_reads_a_checkpoint_that_does_not_return_returns_at_once_after_a_start_at_function_whose_stop_threw_and_whose_start_ran_on_a_thread_of_its_own() throws Exception {
        // Given two paused subscriptions in a stopped model, the first of which has a function that stops the model and starts it
        AtomicReference<@Nullable Throwable> stopThrew = new AtomicReference<>();
        AtomicReference<@Nullable Throwable> nestedStartThrew = new AtomicReference<>();
        AtomicReference<@Nullable String> nestedStartRanOn = new AtomicReference<>();
        CountDownLatch nestedStartReachedTheWrappedStart = new CountDownLatch(1);
        givenTwoPausedSubscriptionsInAStoppedModel(() -> {
            if (acted.compareAndSet(false, true)) {
                try {
                    model.stop();
                } catch (Throwable e) {
                    stopThrew.set(e);
                }
                wrapped.beforeStart = () -> {
                    nestedStartRanOn.set(Thread.currentThread().getName());
                    nestedStartReachedTheWrappedStart.countDown();
                };
                try {
                    model.start(true);
                } catch (Throwable e) {
                    nestedStartThrew.set(e);
                } finally {
                    functionReturned.countDown();
                }
            }
        });
        startOffTheTestThread();
        assertThat(storage.readEntered.await(15, TimeUnit.SECONDS)).as("whether a resume waits for the checkpoint of " + NOT_ANSWERED_FOR).isTrue();
        assertThat(functionReturned.await(15, TimeUnit.SECONDS)).as("whether the function's stop and start returned").isTrue();
        assertThat(nestedStartReachedTheWrappedStart.await(15, TimeUnit.SECONDS)).as("whether the start from the function reached the wrapped start").isTrue();

        // When
        shutDownOffTheTestThread();

        // Then the function's stop threw, since the resume asks it under the subscription's claim, and its start returned
        // at once and ran on a thread of its own
        assertThat(acted).as("whether the start asked the function").isTrue();
        assertThat(stopThrew.get()).as("what the stop from the function threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("in the middle of a call for one of its subscriptions");
        assertThat(nestedStartThrew.get()).as("what the start from the function threw").isNull();
        assertThat(nestedStartRanOn.get()).as("the thread the start from the function ran on").isEqualTo("occurrent-catchup-start-from-a-subscription-call");
        assertTheShutdownReturnedAtOnceShutTheLiveDelegateDownAndTheReadChangesNothingOnceItAnswers();
    }

    @Test
    @Timeout(60)
    void a_shutdown_while_the_resume_left_by_a_start_nested_in_the_start_of_the_live_delegate_reads_a_checkpoint_that_does_not_return_returns_at_once() throws Exception {
        // Given two paused subscriptions in a stopped model, and a live delegate whose start starts the model
        givenTwoPausedSubscriptionsInAStoppedModel(() -> {
        });
        AtomicReference<@Nullable Throwable> nestedStartThrew = new AtomicReference<>();
        CountDownLatch nestedStartReturned = new CountDownLatch(1);
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                try {
                    model.start(true);
                } catch (Throwable e) {
                    nestedStartThrew.set(e);
                } finally {
                    nestedStartReturned.countDown();
                }
            }
        };
        startOffTheTestThread();
        assertThat(storage.readEntered.await(15, TimeUnit.SECONDS)).as("whether a resume waits for the checkpoint of " + NOT_ANSWERED_FOR).isTrue();

        // When
        shutDownOffTheTestThread();

        // Then
        assertThat(nestedStartReturned.await(15, TimeUnit.SECONDS)).as("whether the nested start returned").isTrue();
        assertThat(nestedStartThrew.get()).as("what the nested start threw").isNull();
        assertTheShutdownReturnedAtOnceShutTheLiveDelegateDownAndTheReadChangesNothingOnceItAnswers();
    }

    private void givenTwoPausedSubscriptionsInAStoppedModel(Runnable onAskedByTheStart) {
        AtomicBoolean armed = new AtomicBoolean();
        for (String id : IDS) {
            model.subscribe(id, null, StartAt.dynamic(() -> {
                if (armed.get() && id.equals("first")) {
                    onAskedByTheStart.run();
                }
                return null;
            }), event -> {
            });
            model.pauseSubscription(id);
            assertThat(model.isPaused(id)).as("whether " + id + " is paused before the start").isTrue();
        }
        model.stop();
        storage.doesNotAnswerForTheSecondSubscription();
        armed.set(true);
    }

    private void startOffTheTestThread() {
        CompletableFuture.runAsync(() -> {
            try {
                model.start(true);
            } catch (Throwable e) {
                // What the start throws once the storage answers after the shutdown isn't what these tests are about
            } finally {
                outerStartReturned.countDown();
            }
        }, daemonExecutor("outer-start"));
    }

    private void shutDownOffTheTestThread() {
        CompletableFuture.runAsync(() -> {
            long before = System.nanoTime();
            try {
                model.shutdown();
            } catch (Throwable e) {
                shutdownThrew.set(e);
            } finally {
                shutdownTookNanos = System.nanoTime() - before;
                shutdownReturned.countDown();
            }
        }, daemonExecutor("shutdown-under-test"));
    }

    private void assertTheShutdownReturnedAtOnceShutTheLiveDelegateDownAndTheReadChangesNothingOnceItAnswers() throws InterruptedException {
        assertThat(shutdownReturned.await(25, TimeUnit.SECONDS)).as("whether shutdown() returned while a resume waited for a checkpoint storage that doesn't answer").isTrue();
        assertThat(shutdownThrew.get()).as("what shutdown() threw").isNull();
        // A shutdown that waited for the resume and gave up would have taken the whole wait
        assertThat(Duration.ofNanos(shutdownTookNanos)).as("how long shutdown() took").isLessThan(AbstractCatchupSubscriptionModel.LIFECYCLE_WAIT);
        assertThat(wrapped.shutdowns.get()).as("the shutdowns of the live delegate").isPositive();
        List<String> resumedAtTheShutdown = List.copyOf(wrapped.resumed);
        List<String> subscribedAtTheShutdown = List.copyOf(subscribedInTheLiveDelegate);

        storage.answer();

        assertThat(outerStartReturned.await(15, TimeUnit.SECONDS)).as("whether the start returned once the storage answered").isTrue();
        assertThat(wrapped.resumed).as("the resumes the live delegate got, of which none after the shutdown").isEqualTo(resumedAtTheShutdown);
        assertThat(subscribedInTheLiveDelegate).as("the subscribes the live delegate got, of which none after the shutdown").isEqualTo(subscribedAtTheShutdown);
        assertThat(model.isRunning(NOT_ANSWERED_FOR)).as("whether " + NOT_ANSWERED_FOR + " runs once its read answered after the shutdown").isFalse();
    }

    // Reads of the checkpoint of one subscription wait until the test lets them answer, once the test has armed the storage
    private static final class AnswersNothingForOneSubscription extends InMemoryCheckpointStorage {
        private final CountDownLatch readEntered = new CountDownLatch(1);
        private final CountDownLatch answers = new CountDownLatch(1);
        private volatile boolean waits;

        void doesNotAnswerForTheSecondSubscription() {
            waits = true;
        }

        void answer() {
            answers.countDown();
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            if (waits && NOT_ANSWERED_FOR.equals(subscriptionId)) {
                readEntered.countDown();
                try {
                    answers.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(subscriptionId);
        }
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
            // A start that never returned holds the lock, and the daemon threads end with the test JVM
        }
    }
}
