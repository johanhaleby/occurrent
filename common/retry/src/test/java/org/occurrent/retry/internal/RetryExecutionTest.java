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

package org.occurrent.retry.internal;

import org.junit.jupiter.api.Test;
import org.occurrent.retry.AfterRetryInfo;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.retry.RetryStrategy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Proves that {@link RetryExecution} observes a shutdown signaled through its shutdown predicate while a backoff
 * is sleeping, not only right before the sleep starts. Uses a fake {@link RetryExecution.Sleeper} so the sleep
 * never actually runs on the wall clock: the test asserts on how many poll-sized chunks were slept before the
 * loop stopped, which is deterministic, rather than on how fast the test happened to run.
 */
class RetryExecutionTest {

    private static final long POLL_INTERVAL_MILLIS = 50;

    @Test
    void shutdown_requested_partway_through_a_long_backoff_stops_the_loop_without_a_further_attempt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        AtomicInteger sleptChunks = new AtomicInteger();

        // A fake sleeper that never actually sleeps, but requests shutdown after the third poll-sized chunk,
        // partway through a backoff that is many chunks long.
        RetryExecution.Sleeper sleeper = millis -> {
            sleptChunks.incrementAndGet();
            if (sleptChunks.get() == 3) {
                shutdownRequested.set(true);
            }
        };

        RetryStrategy retryStrategy = RetryStrategy.fixed(20 * POLL_INTERVAL_MILLIS).maxAttempts(1000);
        Runnable failingAction = () -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("always fails");
        };

        Runnable retrying = RetryExecution.executeWithRetry(failingAction, __ -> !shutdownRequested.get(), retryStrategy, sleeper);

        assertThatThrownBy(retrying::run).isInstanceOf(IllegalStateException.class).hasMessage("always fails");

        // Only the first attempt ran: shutdown was observed while the backoff after it was still sleeping, so no
        // second attempt was made.
        assertThat(attempts).hasValue(1);
        // Only 3 of the 20 possible chunks were slept: the bound on shutdown latency is the poll interval, not the
        // remaining backoff duration.
        assertThat(sleptChunks).hasValue(3);
    }

    @Test
    void backoff_runs_to_completion_and_the_next_attempt_happens_when_shutdown_is_never_requested() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger sleptChunks = new AtomicInteger();

        RetryExecution.Sleeper sleeper = millis -> sleptChunks.incrementAndGet();

        RetryStrategy retryStrategy = RetryStrategy.fixed(3 * POLL_INTERVAL_MILLIS).maxAttempts(2);
        Runnable failingAction = () -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("always fails");
        };

        Runnable retrying = RetryExecution.executeWithRetry(failingAction, __ -> true, retryStrategy, sleeper);

        assertThatThrownBy(retrying::run).isInstanceOf(IllegalStateException.class);

        assertThat(attempts).hasValue(2);
        assertThat(sleptChunks).hasValue(3);
    }

    @Test
    void the_retry_predicate_is_invoked_at_most_once_per_attempt_never_once_per_poll() {
        AtomicInteger retryPredicateInvocations = new AtomicInteger();
        AtomicInteger sleptChunks = new AtomicInteger();

        RetryExecution.Sleeper sleeper = millis -> sleptChunks.incrementAndGet();

        RetryStrategy retryStrategy = RetryStrategy.fixed(20 * POLL_INTERVAL_MILLIS)
                .maxAttempts(2)
                .retryIf(e -> {
                    retryPredicateInvocations.incrementAndGet();
                    return true;
                });
        Runnable failingAction = () -> {
            throw new IllegalStateException("always fails");
        };

        Runnable retrying = RetryExecution.executeWithRetry(failingAction, __ -> true, retryStrategy, sleeper);

        assertThatThrownBy(retrying::run).isInstanceOf(IllegalStateException.class);

        // The backoff was polled 20 times, but the caller's own retry predicate is a separate, potentially
        // stateful thing: it must be asked once per failed attempt, the same as before this fix, not once per poll.
        assertThat(sleptChunks).hasValue(20);
        assertThat(retryPredicateInvocations).hasValue(1);
    }

    @Test
    void the_retry_predicate_is_never_invoked_when_shutdown_is_already_active_on_entry() {
        AtomicInteger retryPredicateInvocations = new AtomicInteger();
        AtomicInteger attempts = new AtomicInteger();

        RetryExecution.Sleeper sleeper = millis -> {
            throw new AssertionError("should never sleep: shutdown was already active on the first attempt");
        };

        RetryStrategy retryStrategy = RetryStrategy.fixed(20 * POLL_INTERVAL_MILLIS)
                .maxAttempts(1000)
                .retryIf(e -> {
                    retryPredicateInvocations.incrementAndGet();
                    return true;
                });
        Runnable failingAction = () -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("always fails");
        };

        // Predicate.and short-circuits: applyShutdownPredicate combines the shutdown predicate and retryIf as
        // shutdownPredicate.and(retryPredicate), so a shutdown predicate that already answers stop never reaches
        // retryIf at all for that attempt. "At most once per attempt" includes this zero-invocation case, this is
        // not a defect this unit introduced or is fixing, only a boundary the claim above must not overstate.
        Runnable retrying = RetryExecution.executeWithRetry(failingAction, __ -> false, retryStrategy, sleeper);

        assertThatThrownBy(retrying::run).isInstanceOf(IllegalStateException.class);

        assertThat(attempts).hasValue(1);
        assertThat(retryPredicateInvocations).hasValue(0);
    }

    @Test
    void the_after_retry_listener_fires_only_once_for_an_attempt_that_shutdown_interrupts_mid_backoff() {
        AtomicInteger afterRetryInvocations = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        AtomicInteger sleptChunks = new AtomicInteger();
        int chunksPerBackoff = 20;

        // The first attempt's backoff (20 chunks) runs to completion undisturbed. Shutdown is only requested on
        // the first chunk of the second attempt's backoff, once that attempt's own after-retry call has already
        // fired, so this proves shutdown does not cause a second, duplicate after-retry call for that attempt.
        RetryExecution.Sleeper sleeper = millis -> {
            if (sleptChunks.incrementAndGet() > chunksPerBackoff) {
                shutdownRequested.set(true);
            }
        };

        RetryStrategy retryStrategy = RetryStrategy.fixed(chunksPerBackoff * POLL_INTERVAL_MILLIS)
                .maxAttempts(1000)
                .onAfterRetry(__ -> afterRetryInvocations.incrementAndGet());
        Runnable failingAction = () -> {
            throw new IllegalStateException("always fails");
        };

        Runnable retrying = RetryExecution.executeWithRetry(failingAction, __ -> !shutdownRequested.get(), retryStrategy, sleeper);

        assertThatThrownBy(retrying::run).isInstanceOf(IllegalStateException.class);

        // The listener already reported the second attempt as failed-and-retrying right before its backoff
        // started. Shutdown cutting that backoff short must not report the same attempt a second time.
        assertThat(afterRetryInvocations).hasValue(1);
    }

    @Test
    void an_interrupted_backoff_sleep_restores_the_interrupt_status_instead_of_swallowing_it() {
        RetryExecution.Sleeper sleeper = millis -> {
            throw new InterruptedException("interrupted mid-backoff");
        };

        RetryStrategy retryStrategy = RetryStrategy.fixed(POLL_INTERVAL_MILLIS).maxAttempts(1000);
        Runnable failingAction = () -> {
            throw new IllegalStateException("always fails");
        };

        Runnable retrying = RetryExecution.executeWithRetry(failingAction, __ -> true, retryStrategy, sleeper);

        try {
            assertThatThrownBy(retrying::run).isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalStateException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            // Clear the flag we just asserted on so it doesn't leak into whatever runs next on this thread.
            Thread.interrupted();
        }
    }

    @Test
    void an_interrupt_that_lands_between_two_backoff_chunks_ends_the_retry_like_an_interrupted_sleep() {
        AtomicInteger attempts = new AtomicInteger();
        IllegalStateException failure = new IllegalStateException("always fails");
        // The chunk returns normally with the flag set, so the next poll of the predicate is what sees the interrupt.
        RetryExecution.Sleeper sleeper = millis -> Thread.currentThread().interrupt();

        RetryStrategy retryStrategy = RetryStrategy.fixed(20 * POLL_INTERVAL_MILLIS).maxAttempts(1000);
        Runnable failingAction = () -> {
            attempts.incrementAndGet();
            throw failure;
        };

        Runnable retrying = RetryExecution.executeWithRetry(failingAction, __ -> !Thread.currentThread().isInterrupted(), retryStrategy, sleeper);

        try {
            assertThatThrownBy(retrying::run).isExactlyInstanceOf(RuntimeException.class).cause().isSameAs(failure);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(attempts).hasValue(1);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void a_shutdown_answered_by_a_poll_that_also_sets_the_interrupt_status_still_applies_the_error_mapper() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean running = new AtomicBoolean(true);
        List<IllegalStateException> failures = new ArrayList<>();
        RetryExecution.Sleeper sleeper = millis -> running.set(false);

        RetryStrategy retryStrategy = RetryStrategy.fixed(20 * POLL_INTERVAL_MILLIS).maxAttempts(1000)
                .mapError(e -> new IllegalArgumentException("mapped", e));

        // The predicate only reads the lifecycle flag. The interrupt is set during the poll, after the retry has
        // already checked the interrupt status for this chunk.
        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> {
            boolean answer = running.get();
            if (!answer) {
                Thread.currentThread().interrupt();
            }
            return answer;
        }, retryStrategy, sleeper);

        try {
            assertThatThrownBy(retrying::run)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("mapped")
                    .hasCauseReference(failures.get(0));
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(attempts).hasValue(1);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void an_interrupt_that_lands_during_the_last_poll_of_a_backoff_ends_the_retry_without_a_further_attempt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger sleptChunks = new AtomicInteger();
        AtomicBoolean running = new AtomicBoolean(true);
        List<IllegalStateException> failures = new ArrayList<>();
        int chunksPerBackoff = 3;
        RetryExecution.Sleeper sleeper = millis -> sleptChunks.incrementAndGet();

        RetryStrategy retryStrategy = RetryStrategy.fixed(chunksPerBackoff * POLL_INTERVAL_MILLIS).maxAttempts(1000)
                .mapError(e -> new IllegalArgumentException("mapped", e));

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> {
            boolean answer = running.get();
            // The flag has been read, so the last poll still answers true although the interrupt lands during it
            if (sleptChunks.get() == chunksPerBackoff) {
                Thread.currentThread().interrupt();
            }
            return answer;
        }, retryStrategy, sleeper);

        try {
            assertThatThrownBy(retrying::run)
                    .isExactlyInstanceOf(RuntimeException.class)
                    .cause().isSameAs(failures.get(0));
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(attempts).as("attempts made").hasValue(1);
            assertThat(sleptChunks).hasValue(chunksPerBackoff);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void an_attempt_the_function_does_not_make_ends_the_retry_without_telling_the_retry_strategy() {
        List<String> told = new ArrayList<>();
        AtomicInteger calls = new AtomicInteger();
        RetryStrategy retryStrategy = RetryStrategy.fixed(1).maxAttempts(5)
                .retryIf(e -> told.add("retryIf " + e.getMessage()))
                .mapError(e -> {
                    told.add("mapError " + e.getMessage());
                    return e;
                })
                .onError((info, e) -> told.add("onError " + e.getMessage()))
                .onRetryableError((info, e) -> told.add("onRetryableError " + e.getMessage()))
                .onBeforeRetry((info, e) -> told.add("onBeforeRetry " + e.getMessage()))
                .onAfterRetry((info, e) -> told.add("onAfterRetry " + e.getMessage()));
        Runnable function = () -> {
            if (calls.incrementAndGet() == 1) {
                throw new IllegalStateException("failed");
            }
            throw new AttemptNotMade("not made");
        };

        Runnable retrying = RetryExecution.executeWithRetry(function, __ -> true, retryStrategy, millis -> {
        });

        assertThatThrownBy(retrying::run).isInstanceOf(AttemptNotMade.class).hasMessage("not made");
        assertThat(calls).as("calls of the function").hasValue(2);
        assertThat(told).as("what the retry strategy was told").containsExactly("retryIf failed", "onError failed", "onRetryableError failed", "onBeforeRetry failed");
    }

    @Test
    void shutdown_requested_in_the_before_retry_listener_with_zero_backoff_starts_no_further_attempt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        List<IllegalStateException> failures = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .onBeforeRetry((info, e) -> shutdownRequested.set(true));

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> !shutdownRequested.get(), retryStrategy, noSleep());

        assertThatThrownBy(retrying::run).isSameAs(failures.get(0));
        assertThat(attempts).as("attempts made").hasValue(1);
        assertThat(failures).as("failures raised").hasSize(1);
    }

    @Test
    void shutdown_requested_in_the_error_listener_with_zero_backoff_starts_no_further_attempt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        List<IllegalStateException> failures = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .onError((info, e) -> shutdownRequested.set(true));

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> !shutdownRequested.get(), retryStrategy, noSleep());

        assertThatThrownBy(retrying::run).isSameAs(failures.get(0));
        assertThat(attempts).as("attempts made").hasValue(1);
    }

    @Test
    void shutdown_requested_in_the_after_retry_listener_with_zero_backoff_starts_no_further_attempt_and_throws_the_previous_failure() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        List<IllegalStateException> failures = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .onAfterRetry((info, e) -> shutdownRequested.set(true));

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> !shutdownRequested.get(), retryStrategy, noSleep());

        // The first failure is a plain failure, the second is the first failure of a retry attempt, which is
        // where the after-retry listener runs and requests shutdown.
        assertThatThrownBy(retrying::run).isSameAs(failures.get(1));
        assertThat(attempts).as("attempts made").hasValue(2);
    }

    @Test
    void shutdown_requested_in_the_before_retry_listener_after_a_backoff_has_been_slept_starts_no_further_attempt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger sleptChunks = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        List<IllegalStateException> failures = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.fixed(2 * POLL_INTERVAL_MILLIS).maxAttempts(5)
                .onBeforeRetry((info, e) -> shutdownRequested.set(true));

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> !shutdownRequested.get(), retryStrategy, millis -> sleptChunks.incrementAndGet());

        assertThatThrownBy(retrying::run).isSameAs(failures.get(0));
        assertThat(sleptChunks).as("backoff chunks slept, the full backoff ran before shutdown was requested").hasValue(2);
        assertThat(attempts).as("attempts made").hasValue(1);
    }

    @Test
    void the_error_mapper_is_applied_to_the_previous_failure_when_shutdown_stops_the_loop_before_a_further_attempt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        List<IllegalStateException> failures = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .mapError(e -> new IllegalArgumentException("mapped", e))
                .onBeforeRetry((info, e) -> shutdownRequested.set(true));

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> !shutdownRequested.get(), retryStrategy, noSleep());

        assertThatThrownBy(retrying::run)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("mapped")
                .hasCauseReference(failures.get(0));
        assertThat(attempts).as("attempts made").hasValue(1);
    }

    @Test
    void the_after_retry_listener_reports_the_previous_failure_once_and_the_error_listener_is_not_called_again_when_shutdown_stops_the_loop_before_a_further_attempt() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean shutdownRequested = new AtomicBoolean(false);
        List<IllegalStateException> failures = new ArrayList<>();
        List<AfterRetryInfo> afterRetry = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .onError((info, e) -> errors.add(e))
                .onBeforeRetry((info, e) -> shutdownRequested.set(true))
                .onAfterRetry((info, e) -> afterRetry.add(info));

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> !shutdownRequested.get(), retryStrategy, noSleep());

        assertThatThrownBy(retrying::run).isSameAs(failures.get(0));
        assertThat(errors).as("errors reported to the error listener").hasSize(1).containsExactly(failures.get(0));
        assertThat(afterRetry).as("after-retry notifications").hasSize(1);
        assertThat(afterRetry.get(0).getResultOfRetryAttempt())
                .isInstanceOfSatisfying(AfterRetryInfo.ResultOfRetryAttempt.Failed.class, failed -> assertThat(failed.error()).isSameAs(failures.get(0)));
    }

    @Test
    void a_further_attempt_is_made_when_shutdown_is_never_requested_and_the_before_retry_listener_runs() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger beforeRetryInvocations = new AtomicInteger();
        List<IllegalStateException> failures = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(2)
                .onBeforeRetry((info, e) -> beforeRetryInvocations.incrementAndGet());

        Runnable retrying = RetryExecution.executeWithRetry(failingAction(attempts, failures), __ -> true, retryStrategy, noSleep());

        assertThatThrownBy(retrying::run).isSameAs(failures.get(1));
        assertThat(attempts).as("attempts made").hasValue(2);
        assertThat(beforeRetryInvocations).hasValue(1);
    }

    private static Runnable failingAction(AtomicInteger attempts, List<IllegalStateException> failures) {
        return () -> {
            IllegalStateException failure = new IllegalStateException("failure " + attempts.incrementAndGet());
            failures.add(failure);
            throw failure;
        };
    }

    private static RetryExecution.Sleeper noSleep() {
        return millis -> {
        };
    }

    @Test
    void a_success_is_returned_once_even_when_the_after_retry_listener_throws_when_told_of_it() {
        AtomicInteger calls = new AtomicInteger();
        IllegalStateException hookFailure = new IllegalStateException("after-retry listener failed");
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .onAfterRetry((info, e) -> {
                    throw hookFailure;
                });

        RetryExecution.Outcome<String> outcome = RetryExecution.executeReportingOutcome(__ -> {
            if (calls.incrementAndGet() == 1) {
                throw new IllegalStateException("failed");
            }
            return "value";
        }, () -> true, retryStrategy, noSleep());

        assertThat(calls).as("calls of the action").hasValue(2);
        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.Returned<>("value", hookFailure));
    }

    @Test
    void an_attempt_not_made_thrown_by_the_retry_predicate_gives_up_instead_of_withdrawing() {
        AtomicInteger calls = new AtomicInteger();
        AttemptNotMade fromPredicate = new AttemptNotMade("thrown by the retry predicate");
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .retryIf(e -> {
                    throw fromPredicate;
                });

        RetryExecution.Outcome<String> outcome = RetryExecution.executeReportingOutcome(__ -> {
            calls.incrementAndGet();
            throw new IllegalStateException("failed");
        }, () -> true, retryStrategy, noSleep());

        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.GaveUp<>(fromPredicate));
        assertThat(calls).as("calls of the action").hasValue(1);
    }

    @Test
    void an_attempt_not_made_thrown_by_the_before_retry_listener_gives_up_instead_of_withdrawing() {
        AtomicInteger calls = new AtomicInteger();
        AttemptNotMade fromListener = new AttemptNotMade("thrown by the before-retry listener");
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .onBeforeRetry((info, e) -> {
                    throw fromListener;
                });

        RetryExecution.Outcome<String> outcome = RetryExecution.executeReportingOutcome(__ -> {
            calls.incrementAndGet();
            throw new IllegalStateException("failed");
        }, () -> true, retryStrategy, noSleep());

        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.GaveUp<>(fromListener));
        assertThat(calls).as("calls of the action").hasValue(1);
    }

    @Test
    void an_attempt_not_made_thrown_by_the_action_withdraws_although_attempts_remain() {
        AtomicInteger calls = new AtomicInteger();
        AttemptNotMade fromAction = new AttemptNotMade("not made");
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5);

        RetryExecution.Outcome<String> outcome = RetryExecution.executeReportingOutcome(__ -> {
            calls.incrementAndGet();
            throw fromAction;
        }, () -> true, retryStrategy, noSleep());

        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.Withdrawn<>(fromAction));
        assertThat(calls).as("calls of the action").hasValue(1);
    }

    @Test
    void an_action_that_is_not_wanted_is_never_called_when_retries_are_disabled() {
        AtomicInteger calls = new AtomicInteger();

        RetryExecution.Outcome<Integer> outcome = RetryExecution.executeReportingOutcome(__ -> calls.incrementAndGet(), () -> false, RetryStrategy.none(), noSleep());

        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.Stopped<>());
        assertThat(calls).as("calls of the action").hasValue(0);
    }

    @Test
    void an_action_that_is_not_wanted_is_never_called_by_a_retrying_strategy() {
        AtomicInteger calls = new AtomicInteger();

        RetryExecution.Outcome<Integer> outcome = RetryExecution.executeReportingOutcome(__ -> calls.incrementAndGet(), () -> false, RetryStrategy.retry().maxAttempts(5), noSleep());

        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.Stopped<>());
        assertThat(calls).as("calls of the action").hasValue(0);
    }

    @Test
    void an_action_no_longer_wanted_after_the_before_retry_listener_is_not_called_again() {
        AtomicInteger calls = new AtomicInteger();
        AtomicBoolean wanted = new AtomicBoolean(true);
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(5)
                .onBeforeRetry((info, e) -> wanted.set(false));

        RetryExecution.Outcome<String> outcome = RetryExecution.executeReportingOutcome(__ -> {
            calls.incrementAndGet();
            throw new IllegalStateException("failed");
        }, wanted::get, retryStrategy, noSleep());

        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.Stopped<>());
        assertThat(calls).as("calls of the action").hasValue(1);
    }

    @Test
    void an_exhausted_run_gives_up_with_what_the_error_mapper_made_of_the_last_failure() {
        List<IllegalStateException> failures = new ArrayList<>();
        IllegalArgumentException mapped = new IllegalArgumentException("mapped");
        List<Throwable> handedToMapper = new ArrayList<>();
        RetryStrategy retryStrategy = RetryStrategy.retry().maxAttempts(3)
                .mapError(e -> {
                    handedToMapper.add(e);
                    return mapped;
                });

        RetryExecution.Outcome<String> outcome = RetryExecution.executeReportingOutcome(__ -> {
            IllegalStateException failure = new IllegalStateException("failure " + (failures.size() + 1));
            failures.add(failure);
            throw failure;
        }, () -> true, retryStrategy, noSleep());

        assertThat(outcome).isEqualTo(new RetryExecution.Outcome.GaveUp<>(mapped));
        assertThat(failures).as("failures raised").hasSize(3);
        assertThat(handedToMapper).as("what the error mapper was handed").containsExactly(failures.get(2));
    }
}
