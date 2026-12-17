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
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.api.blocking.Subscription;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Deterministic unit tests for {@link CatchupSubscription#waitUntilStarted(Duration)}, driving the
 * {@link Future} directly rather than through a real replay, since what matters here is exactly how each way the
 * future can resolve is translated into this class's own answer.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupSubscriptionTest {

    @Test
    void returns_the_delegates_own_answer_rather_than_a_hardcoded_true() {
        // The delegate itself reports false, for example a CancelledSubscription or another subscription whose own
        // start did not complete. The old behaviour hardcoded true once the future resolved at all, and this returns
        // whatever the delegate says.
        Future<Subscription> future = CompletableFuture.completedFuture(new FixedAnswerSubscription("delegated", false));

        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(5));

        assertThat(started).isFalse();
    }

    @Test
    void returns_true_when_the_delegate_answers_true() {
        Future<Subscription> future = CompletableFuture.completedFuture(new FixedAnswerSubscription("delegated", true));

        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(5));

        assertThat(started).isTrue();
    }

    @Test
    void a_future_that_does_not_resolve_within_the_timeout_answers_false() {
        Future<Subscription> future = new CompletableFuture<>(); // Never completes.

        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofMillis(50));

        assertThat(started).isFalse();
    }

    @Test
    void a_cancelled_replay_answers_false_rather_than_throwing() {
        // Same answer as CancelledSubscription. The replay was cancelled, so it never started and nothing will
        // start it, which is not a failure to report. CancellationException is a RuntimeException, so without an
        // explicit catch it would otherwise escape as a thrown exception instead of a false answer.
        CompletableFuture<Subscription> future = new CompletableFuture<>();
        future.cancel(false);

        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(5));

        assertThat(started).isFalse();
    }

    @Test
    void a_runtime_exception_from_a_failed_replay_is_rethrown_as_is() {
        IllegalStateException replayFailure = new IllegalStateException("replay blew up");
        CompletableFuture<Subscription> future = new CompletableFuture<>();
        future.completeExceptionally(replayFailure);

        Throwable thrown = catchThrowable(() -> new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(5)));

        assertThat(thrown).isSameAs(replayFailure);
    }

    @Test
    void an_error_from_a_failed_replay_is_rethrown_as_is() {
        OutOfMemoryError replayFailure = new OutOfMemoryError("replay blew up");
        CompletableFuture<Subscription> future = new CompletableFuture<>();
        future.completeExceptionally(replayFailure);

        Throwable thrown = catchThrowable(() -> new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(5)));

        assertThat(thrown).isSameAs(replayFailure);
    }

    @Test
    void a_checked_exception_from_a_failed_replay_is_wrapped_so_a_caller_that_discards_the_return_value_still_learns_about_it() {
        Exception checkedFailure = new java.io.IOException("could not read the stream");
        CompletableFuture<Subscription> future = new CompletableFuture<>();
        future.completeExceptionally(checkedFailure);

        Throwable thrown = catchThrowable(() -> new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(5)));

        assertThat(thrown)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("The catch-up for subscription 'sub' failed")
                .cause().isSameAs(checkedFailure);
    }

    @Test
    void the_delegate_gets_what_is_left_of_the_callers_budget_rather_than_the_whole_of_it() {
        // A replay that spends part of the budget leaves the rest for the delegate. Handing over the full timeout
        // again would let one call wait for nearly twice what the caller asked for, and a caller that overshot would
        // otherwise pass the delegate a negative duration, which nothing promises to tolerate.
        RecordingSubscription delegate = new RecordingSubscription("delegated");
        CompletableFuture<Subscription> future = new CompletableFuture<>();
        CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS).execute(() -> future.complete(delegate));

        new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(5));

        assertThat(delegate.received)
                .as("the delegate waits out the remainder of the budget, not the whole of it again")
                .isNotNull()
                .isLessThan(Duration.ofSeconds(5))
                .isGreaterThan(Duration.ZERO);
    }

    @Test
    void a_started_subscription_answers_true_to_a_zero_timeout_even_when_the_clock_ticks_while_waiting_for_the_replay() {
        Future<Subscription> future = new TicksBeforeHandingOver(new FixedAnswerSubscription("delegated", true));

        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ZERO);

        assertThat(started)
                .as("a subscription that has started answers true to being asked, however little time the caller gave")
                .isTrue();
    }

    @Test
    void a_started_subscription_answers_true_to_a_timeout_under_a_millisecond_even_when_the_clock_ticks_while_waiting_for_the_replay() {
        Future<Subscription> future = new TicksBeforeHandingOver(new FixedAnswerSubscription("delegated", true));

        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofNanos(500_000));

        assertThat(started)
                .as("the replay took less than the caller gave, so the caller's time has not run out and the subscription is asked")
                .isTrue();
    }

    @Test
    void a_delegate_that_started_just_after_a_false_answered_within_the_callers_timeout_answers_true() {
        // As SpringMongoSubscription can answer false at once after a clock tick, though it starts a moment later
        Duration timeout = Duration.ofNanos(1_500_000);
        TicksBeforeHandingOver future = new TicksBeforeHandingOver(new FalseAtOnceThenStarted("delegated"));
        long startedAt = System.nanoTime();

        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(timeout);

        long replayTook = future.handedOverAt - startedAt;
        assumeTrue(replayTook < timeout.toNanos() - TimeUnit.MICROSECONDS.toNanos(250),
                "the replay must leave the caller's timeout room for a second ask, but took " + Duration.ofNanos(replayTook));
        assertThat(started)
                .as("the false came back before the caller's time ran out, so the subscription is asked again")
                .isTrue();
    }

    @Test
    void waiting_without_a_timeout_returns_when_the_handle_wont_start_though_the_delegate_takes_its_whole_wait_to_say_false() {
        Future<Subscription> future = CompletableFuture.completedFuture(new SleepsItsWholeWaitThenFalse());
        CatchupSubscription handle = new CatchupSubscription("sub", future, () -> true);

        assertTimeoutPreemptively(Duration.ofSeconds(2), () -> handle.waitUntilStarted());
    }

    @Test
    void waiting_with_a_timeout_answers_false_well_before_it_when_the_handle_wont_start_though_the_delegate_takes_its_whole_wait_to_say_false() {
        Future<Subscription> future = CompletableFuture.completedFuture(new SleepsItsWholeWaitThenFalse());
        CatchupSubscription handle = new CatchupSubscription("sub", future, () -> true);

        long startedAt = System.nanoTime();
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(2));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        assertThat(started).isFalse();
        assertThat(elapsed).isLessThan(Duration.ofSeconds(1));
    }

    @Test
    void waiting_with_a_timeout_answers_false_well_before_it_when_the_handle_wont_start_while_the_replay_never_returns() {
        // Given
        CatchupSubscription handle = new CatchupSubscription("sub", new CompletableFuture<>(), turnsTrueAfter(Duration.ofMillis(200)));

        // When
        long startedAt = System.nanoTime();
        boolean started = handle.waitUntilStarted(Duration.ofSeconds(10));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        // Then
        assertAll(
                () -> assertThat(started).as("whether the handle of a replay that won't start answers started").isFalse(),
                () -> assertThat(elapsed).as("how long the wait took").isLessThan(Duration.ofSeconds(2))
        );
    }

    @Test
    void waiting_without_a_timeout_returns_when_the_handle_wont_start_while_the_replay_never_returns() {
        CatchupSubscription handle = new CatchupSubscription("sub", new CompletableFuture<>(), turnsTrueAfter(Duration.ofMillis(200)));

        assertTimeoutPreemptively(Duration.ofSeconds(2), () -> handle.waitUntilStarted());
    }

    @Test
    void a_replay_that_returns_a_started_subscription_after_more_than_one_slice_answers_true() {
        // Given
        CompletableFuture<Subscription> future = new CompletableFuture<>();
        CompletableFuture.delayedExecutor(3 * CatchupSubscription.LONGEST_ASK_NANOS, TimeUnit.NANOSECONDS)
                .execute(() -> future.complete(new FixedAnswerSubscription("delegated", true)));

        // When
        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ofSeconds(10));

        // Then
        assertThat(started).as("whether a slow replay that can still start answers started once it returns").isTrue();
    }

    @Test
    void a_replay_that_returns_a_started_subscription_just_as_a_slice_runs_out_answers_true_though_the_handle_wont_start() {
        // Given
        Future<Subscription> future = new CompletesJustBeforeFirstSliceRunsOut(new FixedAnswerSubscription("delegated", true));

        // When
        boolean started = new CatchupSubscription("sub", future, () -> true).waitUntilStarted(Duration.ofSeconds(5));

        // Then
        assertThat(started).as("whether a subscription that started answers started although a shutdown made the handle wont-start").isTrue();
    }

    @Test
    void a_replay_that_returns_a_started_subscription_only_after_the_deadline_passed_answers_false() {
        // Given
        Future<Subscription> future = new CompletesJustBeforeFirstSliceRunsOut(new FixedAnswerSubscription("delegated", true));

        // When
        boolean started = new CatchupSubscription("sub", future, () -> false).waitUntilStarted(Duration.ZERO);

        // Then
        assertThat(started).as("whether a replay that returned after the deadline passed answers started").isFalse();
    }

    @Test
    void a_pending_replay_that_handed_over_a_started_subscription_answers_true_though_the_handle_wont_start() {
        // Given
        CatchupSubscription.ReplayResult replay = new CatchupSubscription.ReplayResult();
        replay.handedOver(new FixedAnswerSubscription("delegated", true));

        // When
        boolean started = new CatchupSubscription("sub", replay, () -> true).waitUntilStarted(Duration.ofSeconds(5));

        // Then
        assertThat(started).as("whether a subscription the replay handed over before a cancel and that started answers started").isTrue();
    }

    @Test
    void a_pending_replay_that_handed_over_a_subscription_that_has_not_started_answers_false_well_before_the_timeout_when_the_handle_wont_start() {
        // Given
        CatchupSubscription.ReplayResult replay = new CatchupSubscription.ReplayResult();
        replay.handedOver(new FixedAnswerSubscription("delegated", false));

        // When
        long startedAt = System.nanoTime();
        boolean started = new CatchupSubscription("sub", replay, () -> true).waitUntilStarted(Duration.ofSeconds(10));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startedAt);

        // Then
        assertAll(
                () -> assertThat(started).as("whether a handed over subscription that hasn't started answers started").isFalse(),
                () -> assertThat(elapsed).as("how long the wait took").isLessThan(Duration.ofSeconds(2))
        );
    }

    @Test
    void a_cancelled_subscription_asked_with_under_the_shortest_trusted_wait_left_answers_wont_start_rather_than_spinning_to_the_deadline() {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(2);

        CatchupSubscription.StartAnswer answer = CatchupSubscription.askUntil(new CancelledSubscription("sub"), deadline, () -> false).answer();

        assertThat(answer).isEqualTo(CatchupSubscription.StartAnswer.WONT_START);
    }

    // Stands for wontStart of a subscription a cancel forgets after delay
    private static BooleanSupplier turnsTrueAfter(Duration delay) {
        AtomicBoolean wontStart = new AtomicBoolean();
        CompletableFuture.delayedExecutor(delay.toNanos(), TimeUnit.NANOSECONDS).execute(() -> wontStart.set(true));
        return wontStart::get;
    }

    // Answers false only after sleeping the whole wait it was given
    private record SleepsItsWholeWaitThenFalse() implements Subscription {
        @Override
        public String id() {
            return "delegated";
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            try {
                TimeUnit.NANOSECONDS.sleep(timeout.toNanos());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    // Stands for the Subscription a real replay hands over to once it completes, for example the wrapped model's own
    // subscription or a CancelledSubscription. CatchupSubscription.waitUntilStarted must forward this answer rather
    // than assume it.
    private record FixedAnswerSubscription(String id, boolean answer) implements Subscription {
        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return answer;
        }
    }

    // Records the budget it was handed, so a test can check what is left over after the replay rather than only what
    // the answer was.
    private static final class RecordingSubscription implements Subscription {
        private final String id;
        private volatile @Nullable Duration received;

        private RecordingSubscription(String id) {
            this.id = id;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            received = timeout;
            return true;
        }
    }

    // Answers false at once the first time it is asked and has started from then on
    private static final class FalseAtOnceThenStarted implements Subscription {
        private final String id;
        private final AtomicBoolean asked = new AtomicBoolean();

        private FalseAtOnceThenStarted(String id) {
            this.id = id;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return asked.getAndSet(true);
        }
    }

    // Its first timed get completes with the delegate and then times out, as a replay returning just as the slice ran out
    private static final class CompletesJustBeforeFirstSliceRunsOut extends CompletableFuture<Subscription> {
        private final Subscription delegate;
        private final AtomicBoolean timedOut = new AtomicBoolean();

        private CompletesJustBeforeFirstSliceRunsOut(Subscription delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
            if (!timedOut.getAndSet(true)) {
                complete(delegate);
                throw new TimeoutException();
            }
            return super.get(timeout, unit);
        }
    }

    // Already completed, but its get spins until the millisecond clock has ticked, then hands out the delegate
    private static final class TicksBeforeHandingOver extends CompletableFuture<Subscription> {
        private final Subscription delegate;
        private volatile long handedOverAt;

        private TicksBeforeHandingOver(Subscription delegate) {
            this.delegate = delegate;
            complete(delegate);
        }

        @Override
        public Subscription get(long timeout, TimeUnit unit) {
            long enteredAt = System.currentTimeMillis();
            while (System.currentTimeMillis() <= enteredAt) {
                Thread.onSpinWait();
            }
            handedOverAt = System.nanoTime();
            return delegate;
        }
    }
}
