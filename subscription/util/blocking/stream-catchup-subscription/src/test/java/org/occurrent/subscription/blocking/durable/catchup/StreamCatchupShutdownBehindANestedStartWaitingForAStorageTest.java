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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A shutdown completes while a nested start's checkpoint read is still blocked.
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

    @BeforeEach
    void create_a_model_over_a_wrapped_model_with_a_checkpoint_storage_that_answers_nothing_for_one_subscription() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedSubscriptionModel(inMemory);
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
    void a_shutdown_completes_while_a_start_nested_in_a_start_at_function_has_a_blocked_checkpoint_read() throws Exception {
        // Given two paused subscriptions in a stopped model, the first of which has a function that stops the model and starts it
        givenTwoPausedSubscriptionsInAStoppedModel(() -> {
            if (acted.compareAndSet(false, true)) {
                model.stop();
                storage.doesNotAnswerForTheSecondSubscription();
                model.start(true);
            }
        });
        assertShutdownCompletesWhileCheckpointIsBlocked();
    }

    @Test
    @Timeout(60)
    void a_shutdown_completes_while_a_start_nested_in_the_live_delegate_has_a_blocked_checkpoint_read() throws Exception {
        // Given two paused subscriptions in a stopped model, and a live delegate whose start starts the model and waits for its blocked read
        givenTwoPausedSubscriptionsInAStoppedModel(() -> {
        });
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                storage.doesNotAnswerForTheSecondSubscription();
                model.start(true);
                // The nested start reads on a thread of its own, and an outer start that resumes the second subscription first leaves it nothing to read
                storage.awaitTheBlockedRead();
            }
        };
        assertShutdownCompletesWhileCheckpointIsBlocked();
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
        armed.set(true);
    }

    private void assertShutdownCompletesWhileCheckpointIsBlocked() throws InterruptedException {
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("outer-start"));
        // No bound of its own, since a slow runner can take long to reach the read and @Timeout ends a hung start
        while (!storage.readEntered.await(100, TimeUnit.MILLISECONDS) && !start.isDone()) {
        }
        if (start.isDone()) {
            // Throws what the start threw
            start.join();
        }
        assertThat(storage.readEntered.getCount()).as("the nested start reads the blocked checkpoint").isZero();

        assertThat(CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-under-test")))
                .as("shutdown completes while the checkpoint is still blocked").succeedsWithin(Duration.ofSeconds(5));
        assertThat(start).as("start returns after shutdown while the checkpoint is still blocked").succeedsWithin(Duration.ofSeconds(5));
        assertThat(wrapped.shutdowns.get()).as("the shutdowns of the live delegate").isPositive();
        assertThat(inMemory.subscriptionIds()).isEmpty();
    }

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

        // Bounded below @Timeout, so a read that never comes fails on the assertion instead
        void awaitTheBlockedRead() {
            try {
                readEntered.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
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
