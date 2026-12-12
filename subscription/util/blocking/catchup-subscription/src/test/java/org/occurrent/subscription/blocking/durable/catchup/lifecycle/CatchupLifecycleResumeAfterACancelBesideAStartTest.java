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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * Two histories the lifecycle properties found, kept as fixed tests. Each is a cancel and then a resume of one id
 * beside a {@code start(true)} on another thread, where the resume threw
 * {@link org.occurrent.subscription.SubscriptionAlreadyRunningException} after the cancel, an outcome no serial order of
 * the calls gives. Each forces the interleaving the properties found. The start lists the id while its cancel is held in
 * the live model, and the live start of that start releases the cancel and waits for it to return, so the cancel
 * returns inside the start's turn. The id is resumed then, while a resume the start would owe it is held, and the
 * resume finds the id unknown, as in every serial order of the calls.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupLifecycleResumeAfterACancelBesideAStartTest {

    private static final String A = "a";
    private static final String B = "b";
    private static final long BOUND_SECONDS = 10;
    private static final String OWED_RESUME_THREAD_PREFIX = "occurrent-catchup-start-resume";

    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
    private SubscriptionModel model;

    static Stream<Arguments> models() {
        BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> stream = (live, history) -> new StreamCatchupSubscriptionModel(live, history, new CatchupSubscriptionModelConfig(1000));
        BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> dispatcher = CatchupSubscriptionModel::new;
        return Stream.of(Arguments.of("stream", stream), Arguments.of("dispatcher", dispatcher));
    }

    @AfterEach
    void shut_down() throws Exception {
        if (model != null) {
            CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void subscribe_cancel_and_resume_of_a_beside_subscribe_of_b_and_a_start_true_end_equal_to_some_serial_order(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) throws Exception {
        // Given the history of seed 8519733926413804097 of mixed_calls_without_pause_end_equal_to_some_serial_order, with a and b subscribed
        model = modelOver.apply(live, history);
        model.subscribe(A, null, StartAt.now(), event -> {
        });
        model.subscribe(B, null, StartAt.now(), event -> {
        });

        // When the cancel of a returns inside the turn of a start(true), and a is resumed after it
        Throwable resumeThrew = cancelInsideTheTurnOfAStartAndThenResume(A);

        // Then the resume finds a unknown, as every serial order of the calls gives, a neither runs nor is paused, and b runs
        assertThat(resumeThrew).as("what the resume of a made after its cancel returned threw").isInstanceOf(UnknownSubscriptionException.class);
        assertThat(model.isRunning(A)).as("whether a runs").isFalse();
        assertThat(model.isPaused(A)).as("whether a is paused").isFalse();
        assertThat(model.isRunning(B)).as("whether b runs").isTrue();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("models")
    void subscribe_of_b_and_a_start_true_beside_a_cancel_and_a_resume_of_b_end_equal_to_some_serial_order(String name, BiFunction<ControllableLiveModel, GatedHistory, SubscriptionModel> modelOver) throws Exception {
        // Given the shrunk history of seed 5139126408642855427 of mixed_calls_without_pause_nor_a_stop_together_with_a_start_or_a_resume_nor_a_start_true_that_throws_after_it_took_effect_end_equal_to_some_serial_order, with b subscribed
        model = modelOver.apply(live, history);
        model.subscribe(B, null, StartAt.now(), event -> {
        });

        // When the cancel of b returns inside the turn of a start(true), and b is resumed after it
        Throwable resumeThrew = cancelInsideTheTurnOfAStartAndThenResume(B);

        // Then the resume finds b unknown, as every serial order of the calls gives, and b neither runs nor is paused
        assertThat(resumeThrew).as("what the resume of b made after its cancel returned threw").isInstanceOf(UnknownSubscriptionException.class);
        assertThat(model.isRunning(B)).as("whether b runs").isFalse();
        assertThat(model.isPaused(B)).as("whether b is paused").isFalse();
    }

    // The cancel of id is held in the live model until the live start of a start(true), which waits there for the cancel
    // to return. A resume the start owes id after its turn is held where it first asks what the live model can do, so id
    // is resumed while the start still owes it that resume. Answers what the resume of id threw
    private Throwable cancelInsideTheTurnOfAStartAndThenResume(String id) throws Exception {
        CountDownLatch cancelInTheLiveModel = new CountDownLatch(1);
        CountDownLatch releaseTheCancel = new CountDownLatch(1);
        CountDownLatch cancelReturned = new CountDownLatch(1);
        CompletableFuture<Boolean> cancelReturnedInTheStartTurn = new CompletableFuture<>();
        CountDownLatch owedResumeHeld = new CountDownLatch(1);
        CountDownLatch releaseTheOwedResume = new CountDownLatch(1);
        AtomicBoolean holdTheOwedResume = new AtomicBoolean(true);
        live.beforeCancel = cancelled -> {
            if (id.equals(cancelled)) {
                cancelInTheLiveModel.countDown();
                awaitLatch(releaseTheCancel);
            }
        };
        live.afterTheStartWithoutResuming = () -> {
            releaseTheCancel.countDown();
            cancelReturnedInTheStartTurn.complete(awaitLatch(cancelReturned));
        };
        live.beforeCapability = type -> {
            if (Thread.currentThread().getName().startsWith(OWED_RESUME_THREAD_PREFIX) && holdTheOwedResume.compareAndSet(true, false)) {
                owedResumeHeld.countDown();
                awaitLatch(releaseTheOwedResume);
            }
        };
        CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> {
            model.cancelSubscription(id);
            cancelReturned.countDown();
        }, daemonExecutor("cancel-of-" + id));
        assertThat(cancelInTheLiveModel.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the cancel of %s reached the live model", id).isTrue();
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-true"));
        assertThat(cancel).as("the cancel of %s", id).succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(cancelReturnedInTheStartTurn).as("whether the cancel of %s returned inside the start's turn", id).succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS).isEqualTo(true);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).until(() -> owedResumeHeld.getCount() == 0 || start.isDone());

        Throwable resumeThrew = catchThrowable(() -> model.resumeSubscription(id));
        releaseTheOwedResume.countDown();
        assertThat(start).as("the start(true) whose turn the cancel of %s returned in", id).succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        return resumeThrew;
    }

    private static boolean awaitLatch(CountDownLatch latch) {
        try {
            return latch.await(BOUND_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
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
