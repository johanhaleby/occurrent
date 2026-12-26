/*
 * Copyright 2021 Johan Haleby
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

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.occurrent.retry.AfterRetryInfo.ResultOfRetryAttempt;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.MaxAttempts;
import org.occurrent.retry.RetryInfo;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.retry.RetryStrategy.DontRetry;

import java.time.Duration;
import java.util.Iterator;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Internal class for executing functions with retry capability. Never use this class directly from your own code!
 */
public class RetryExecution {

    /**
     * How often, in milliseconds, a backoff sleep re-checks the shutdown predicate. A shutdown signaled during the
     * sleep is therefore caught at the next check, not only once the full remaining backoff has elapsed, no matter
     * how long that remaining backoff is. This is a polling cadence, not a hard deadline. A single {@link Sleeper}
     * call can itself run longer than requested under ordinary scheduling delay.
     */
    private static final long SHUTDOWN_POLL_INTERVAL_MILLIS = 50;

    /**
     * Lets a test replace the backoff sleep with a fake one. Production code always uses {@link #DEFAULT_SLEEPER}.
     */
    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    private static final Sleeper DEFAULT_SLEEPER = TimeUnit.MILLISECONDS::sleep;

    private static RetryInfo firstAttemptRetryInfo() {
        return new RetryInfoImpl(1, 0, new MaxAttempts.Limit(1), Duration.ZERO);
    }

    /**
     * Same as {@link #executeWithRetry(Function, Predicate, RetryStrategy)}, for a {@code Supplier} that ignores
     * {@link RetryInfo}.
     *
     * @param shutdownPredicate Tested repeatedly while a backoff is in progress. See
     *                          {@link #executeWithRetry(Function, Predicate, RetryStrategy)} for the full contract.
     */
    public static <T1 extends @Nullable Object> Supplier<T1> executeWithRetry(@NonNull Supplier<T1> supplier, @NonNull Predicate<Throwable> shutdownPredicate, @NonNull RetryStrategy retryStrategy) {
        return () -> executeWithRetry((Function<RetryInfo, T1>) __ -> supplier.get(), shutdownPredicate, retryStrategy).apply(firstAttemptRetryInfo());
    }

    /**
     * Executes {@code function} with the retry behaviour configured by {@code retryStrategy}.
     * <p>
     * {@code shutdownPredicate} is not only tested once an attempt fails. While a failed attempt's backoff is
     * being waited out, the predicate is polled again every {@value #SHUTDOWN_POLL_INTERVAL_MILLIS}ms, so a
     * shutdown signaled partway through a long backoff is caught at the next poll rather than only once the
     * full backoff has elapsed. This polling only happens for a failed attempt that still has attempts left
     * to retry. The final, exhausted attempt's failure never invokes the predicate, and neither does any
     * failure when {@code retryStrategy} is {@link RetryStrategy.DontRetry}, since no retry loop runs at all.
     * Wherever it does run, a single attempt can invoke the predicate many times rather than once, so it must
     * be a pure read with no side effects.
     *
     * @param function          The function to execute, given retry information about the current attempt
     * @param shutdownPredicate Tested repeatedly while a backoff is in progress, for a failed attempt that has
     *                          not exhausted the configured retries, to decide whether the retry loop should
     *                          stop instead of retrying further. Must be free of side effects, since it can be
     *                          invoked several times for a single attempt.
     * @param retryStrategy     The retry strategy controlling attempts, backoff, and the retry-on-error predicate
     * @return A function that runs {@code function} with the configured retry behaviour applied
     */
    public static <T1 extends @Nullable Object> Function<RetryInfo, T1> executeWithRetry(@NonNull Function<RetryInfo, T1> function, @NonNull Predicate<Throwable> shutdownPredicate, @NonNull RetryStrategy retryStrategy) {
        if (retryStrategy instanceof DontRetry) {
            return function;
        }
        RetryImpl retry = applyShutdownPredicate(shutdownPredicate, retryStrategy);
        return executeWithRetry(function, retry, convertToDelayStream(retry.backoff), shutdownPredicate, DEFAULT_SLEEPER);
    }

    /**
     * Same as {@link #executeWithRetry(Function, Predicate, RetryStrategy)}, for a {@code Runnable}.
     *
     * @param shutdownPredicate Tested repeatedly while a backoff is in progress. See
     *                          {@link #executeWithRetry(Function, Predicate, RetryStrategy)} for the full contract.
     */
    public static Runnable executeWithRetry(Runnable runnable, Predicate<Throwable> shutdownPredicate, RetryStrategy retryStrategy) {
        if (retryStrategy instanceof DontRetry) {
            return runnable;
        }
        RetryImpl retry = applyShutdownPredicate(shutdownPredicate, retryStrategy);
        return executeWithRetry(runnable, retry, convertToDelayStream(retry.backoff), shutdownPredicate, DEFAULT_SLEEPER);
    }

    /**
     * Same as {@link #executeWithRetry(Function, Predicate, RetryStrategy)}, for a {@code Consumer}.
     *
     * @param shutdownPredicate Tested repeatedly while a backoff is in progress. See
     *                          {@link #executeWithRetry(Function, Predicate, RetryStrategy)} for the full contract.
     */
    public static <T1> Consumer<T1> executeWithRetry(Consumer<T1> fn, Predicate<Throwable> shutdownPredicate, RetryStrategy retryStrategy) {
        if (retryStrategy instanceof DontRetry) {
            return fn;
        }
        RetryImpl retry = applyShutdownPredicate(shutdownPredicate, retryStrategy);
        return executeWithRetry(fn, retry, convertToDelayStream(retry.backoff), shutdownPredicate, DEFAULT_SLEEPER);
    }

    /**
     * What one run of {@link #executeReportingOutcome(Function, BooleanSupplier, RetryStrategy)} came to.
     */
    public sealed interface Outcome<T extends @Nullable Object> {
        /**
         * The action returned {@code value}. {@code afterRetryHookFailure} is what the after-retry listener threw when
         * it was told of that success, or {@code null}. The action is not called again in either case.
         */
        record Returned<T extends @Nullable Object>(T value, @Nullable Throwable afterRetryHookFailure) implements Outcome<T> {
        }

        /**
         * The action itself threw {@link AttemptNotMade}.
         */
        record Withdrawn<T extends @Nullable Object>(AttemptNotMade withdrawal) implements Outcome<T> {
        }

        /**
         * The action failed and is not retried again, or a callback of the retry strategy threw. {@code cause} is the
         * action's failure after the error mapper, or what the callback threw, an {@link AttemptNotMade} included.
         */
        record GaveUp<T extends @Nullable Object>(Throwable cause) implements Outcome<T> {
        }

        /**
         * {@code stillWanted} answered {@code false}, so the action was not called again.
         */
        record Stopped<T extends @Nullable Object>() implements Outcome<T> {
        }
    }

    /**
     * Runs {@code action} with the retry behaviour configured by {@code retryStrategy} and returns what it came to
     * instead of throwing. It differs from {@link #executeWithRetry(Function, Predicate, RetryStrategy)} in three ways:
     * <ul>
     *     <li>{@code stillWanted} is tested immediately before every call of {@code action}, the first one included and
     *     under {@link DontRetry} too. While a backoff is waited out it is polled like a shutdown predicate.</li>
     *     <li>Only an {@link AttemptNotMade} that {@code action} throws is {@link Outcome.Withdrawn}. One thrown by the
     *     retry predicate, a listener or the error mapper is {@link Outcome.GaveUp}.</li>
     *     <li>A success is final. An after-retry listener that throws when it is told of the success is reported in
     *     {@link Outcome.Returned}, and {@code action} is not called again.</li>
     * </ul>
     *
     * @param stillWanted Must be free of side effects, since it can be tested several times for one attempt.
     */
    public static <T extends @Nullable Object> Outcome<T> executeReportingOutcome(@NonNull Function<RetryInfo, T> action, @NonNull BooleanSupplier stillWanted, @NonNull RetryStrategy retryStrategy) {
        return executeReportingOutcome(action, stillWanted, retryStrategy, DEFAULT_SLEEPER);
    }

    static <T extends @Nullable Object> Outcome<T> executeReportingOutcome(Function<RetryInfo, T> action, BooleanSupplier stillWanted, RetryStrategy retryStrategy, Sleeper sleeper) {
        if (retryStrategy instanceof DontRetry) {
            if (!stillWanted.getAsBoolean()) {
                return new Outcome.Stopped<>();
            }
            try {
                return new Outcome.Returned<>(action.apply(firstAttemptRetryInfo()), null);
            } catch (AttemptNotMade withdrawal) {
                return new Outcome.Withdrawn<>(withdrawal);
            } catch (Throwable e) {
                return new Outcome.GaveUp<>(e);
            }
        }
        RetryImpl retry = (RetryImpl) retryStrategy;
        Predicate<Throwable> shutdownPredicate = __ -> stillWanted.getAsBoolean();
        Iterator<Long> delay = convertToDelayStream(retry.backoff);
        int currentAttempt = 1;
        Throwable lastErr = null;
        Duration prevBackoff = Duration.ZERO;

        for (; ; ) {
            var nextRetryInfo = evolveRetryInfo(retry, delay, currentAttempt);
            var retryInfo = nextRetryInfo.withBackoff(prevBackoff);
            boolean isRetryAttempt = lastErr != null;

            try {
                if (isRetryAttempt) {
                    retry.onBeforeRetryListener.accept(new BeforeRetryInfoImpl(retryInfo), lastErr);
                }
                if (!stillWanted.getAsBoolean()) {
                    if (isRetryAttempt) {
                        retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfo, new ResultOfRetryAttempt.Failed(lastErr), null), lastErr);
                    }
                    return new Outcome.Stopped<>();
                }
            } catch (Throwable policyFailure) {
                return new Outcome.GaveUp<>(policyFailure);
            }

            T result;
            try {
                result = action.apply(retryInfo);
            } catch (AttemptNotMade withdrawal) {
                return new Outcome.Withdrawn<>(withdrawal);
            } catch (Throwable e) {
                var currentBackoff = nextRetryInfo.getBackoff();
                try {
                    boolean exhausted = isExhausted(currentAttempt, retry.maxAttempts);
                    boolean stopped = !exhausted && !stillWanted.getAsBoolean();
                    boolean shouldRetryAgain = !exhausted && !stopped && retry.retryPredicate.test(e);
                    retry.errorListener.accept(new ErrorInfoImpl(retryInfo, shouldRetryAgain ? currentBackoff : null, shouldRetryAgain), e);
                    if (!shouldRetryAgain) {
                        if (isRetryAttempt) {
                            retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfo, new ResultOfRetryAttempt.Failed(e), null), lastErr);
                        }
                        return stopped ? new Outcome.Stopped<>() : new Outcome.GaveUp<>(retry.errorMapper.apply(e));
                    }
                    retry.onRetryableErrorListener.accept(new RetryableErrorInfoImpl(retryInfo, currentBackoff), e);
                    if (isRetryAttempt) {
                        retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfo, new ResultOfRetryAttempt.Failed(e), currentBackoff), lastErr);
                    }
                    long backoffMillis = currentBackoff.toMillis();
                    if (backoffMillis > 0 && !sleepObservingShutdown(sleeper, backoffMillis, shutdownPredicate, e)) {
                        return new Outcome.Stopped<>();
                    }
                } catch (Throwable policyFailure) {
                    return new Outcome.GaveUp<>(policyFailure);
                }
                currentAttempt++;
                lastErr = e;
                prevBackoff = currentBackoff;
                continue;
            }

            if (isRetryAttempt) {
                try {
                    retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfo, new ResultOfRetryAttempt.Success(), null), lastErr);
                } catch (Throwable hookFailure) {
                    return new Outcome.Returned<>(result, hookFailure);
                }
            }
            return new Outcome.Returned<>(result, null);
        }
    }

    /**
     * Same as the {@code Runnable} overload above, for test use only, but lets a test swap in a fake backoff sleep
     * so a mid-sleep shutdown can be proven deterministically instead of racing a wall-clock sleep.
     */
    static Runnable executeWithRetry(Runnable runnable, Predicate<Throwable> shutdownPredicate, RetryStrategy retryStrategy, Sleeper sleeper) {
        if (retryStrategy instanceof DontRetry) {
            return runnable;
        }
        RetryImpl retry = applyShutdownPredicate(shutdownPredicate, retryStrategy);
        return executeWithRetry(runnable, retry, convertToDelayStream(retry.backoff), shutdownPredicate, sleeper);
    }

    private static RetryImpl applyShutdownPredicate(Predicate<Throwable> shutdownPredicate, RetryStrategy retryStrategy) {
        RetryImpl retry = (RetryImpl) retryStrategy;
        return retry.retryIf(shutdownPredicate.and(retry.retryPredicate));
    }

    private static Runnable executeWithRetry(Runnable runnable, RetryImpl retry, Iterator<Long> delay, Predicate<Throwable> shutdownPredicate, Sleeper sleeper) {
        return () -> executeWithRetry(__ -> {
            runnable.run();
            return null;
        }, retry, delay, shutdownPredicate, sleeper).apply(firstAttemptRetryInfo());
    }

    private static <T1> Consumer<T1> executeWithRetry(@NonNull Consumer<T1> fn, @NonNull RetryImpl retry, @NonNull Iterator<Long> delay, Predicate<Throwable> shutdownPredicate, Sleeper sleeper) {
        return t1 -> executeWithRetry(retryInfo -> {
            fn.accept(t1);
            return null;
        }, retry, delay, shutdownPredicate, sleeper).apply(firstAttemptRetryInfo());
    }

    private static <T1 extends @Nullable Object> Function<RetryInfo, T1> executeWithRetry(
            Function<RetryInfo, T1> fn,
            RetryImpl retry,
            Iterator<Long> delay,
            Predicate<Throwable> shutdownPredicate,
            Sleeper sleeper
    ) {
        return (ignored) -> {
            int currentAttempt = 1;
            Throwable lastErr = null;
            Duration prevBackoff = Duration.ZERO;

            for (; ; ) {
                var nextRetryInfo = evolveRetryInfo(retry, delay, currentAttempt);
                var retryInfoWithPrevBackoff = nextRetryInfo.withBackoff(prevBackoff);
                boolean isRetryAttempt = lastErr != null;

                if (isRetryAttempt) {
                    retry.onBeforeRetryListener.accept(new BeforeRetryInfoImpl(retryInfoWithPrevBackoff), lastErr);

                    // Shutdown can come after the test that let this retry through, in a listener or when there is
                    // no backoff to poll it in. Tested again so that no attempt starts after it answered stop. Only
                    // the caller's shutdown predicate is tested, so the retry predicate is still asked once per
                    // attempt. The attempt that never runs is reported as failed with the previous failure.
                    if (!shutdownPredicate.test(lastErr)) {
                        retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfoWithPrevBackoff, new ResultOfRetryAttempt.Failed(lastErr), null), lastErr);
                        return SafeExceptionRethrower.safeRethrow(retry.errorMapper.apply(lastErr));
                    }
                }

                try {
                    T1 result = fn.apply(retryInfoWithPrevBackoff);
                    if (isRetryAttempt) {
                        retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfoWithPrevBackoff, new ResultOfRetryAttempt.Success(), null), lastErr);
                    }
                    return result;
                } catch (AttemptNotMade e) {
                    throw e;
                } catch (Throwable e) {
                    var currentBackoff = nextRetryInfo.getBackoff();
                    boolean shouldRetryAgain = !isExhausted(currentAttempt, retry.maxAttempts) && retry.retryPredicate.test(e);

                    retry.errorListener.accept(new ErrorInfoImpl(retryInfoWithPrevBackoff, shouldRetryAgain ? currentBackoff : null, shouldRetryAgain), e);

                    if (!shouldRetryAgain) {
                        if (isRetryAttempt) {
                            retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfoWithPrevBackoff, new ResultOfRetryAttempt.Failed(e), null), lastErr);
                        }
                        return SafeExceptionRethrower.safeRethrow(retry.errorMapper.apply(e));
                    }
                    retry.onRetryableErrorListener.accept(new RetryableErrorInfoImpl(retryInfoWithPrevBackoff, currentBackoff), e);

                    if (isRetryAttempt) {
                        retry.onAfterRetryListener.accept(new AfterRetryInfoImpl(retryInfoWithPrevBackoff, new ResultOfRetryAttempt.Failed(e), currentBackoff), lastErr);
                    }

                    long backoffMillis = currentBackoff.toMillis();
                    if (backoffMillis > 0 && !sleepObservingShutdown(sleeper, backoffMillis, shutdownPredicate, e)) {
                        // Shutdown was observed partway through the backoff: stop now instead of sleeping out the
                        // rest of a backoff nobody wants. The after-retry listener already fired above for this
                        // attempt, so it is not fired again here.
                        return SafeExceptionRethrower.safeRethrow(retry.errorMapper.apply(e));
                    }

                    // advance state and continue
                    currentAttempt++;
                    lastErr = e;
                    prevBackoff = currentBackoff;
                }
            }
        };
    }

    /**
     * Sleeps up to {@code totalMillis}, polling the caller's own {@code shutdownPredicate} (not the combined
     * retry-and-shutdown predicate {@code retry.retryPredicate} holds) every {@link #SHUTDOWN_POLL_INTERVAL_MILLIS},
     * so a shutdown signaled during the sleep is caught at the next poll instead of only once the full backoff has
     * elapsed. Testing only the raw shutdown predicate here, rather than the combined one, means the caller's retry
     * predicate is never invoked more than once per attempt, as before this method existed, and never once per poll
     * (it can still be skipped entirely for an attempt where the shutdown predicate itself already answers stop,
     * since {@code applyShutdownPredicate} combines the two with {@code Predicate.and}, which short-circuits).
     * Returns {@code false} the moment shutdown is observed, leaving any remaining backoff unslept, or {@code true}
     * once the full duration has elapsed without shutdown being observed.
     * <p>
     * An interrupted sleep restores the thread's interrupt status before rethrowing, so a caller's own interrupt
     * handling (e.g. an executor shutting down its worker threads) is preserved rather than swallowed here. An
     * interrupt found after a chunk, before the predicate is polled or after the last poll, ends the retry with the
     * same exception as an interrupted sleep. When no interrupt was found before a poll and the predicate answers
     * stop, this returns {@code false}, whatever the interrupt status is by then.
     */
    private static boolean sleepObservingShutdown(Sleeper sleeper, long totalMillis, Predicate<Throwable> shutdownPredicate, Throwable lastError) {
        long remainingMillis = totalMillis;
        while (remainingMillis > 0) {
            long chunkMillis = Math.min(SHUTDOWN_POLL_INTERVAL_MILLIS, remainingMillis);
            try {
                sleeper.sleep(chunkMillis);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(lastError);
            }
            remainingMillis -= chunkMillis;
            // Checked before the predicate is asked, so that an interrupt between two chunks is not read as a shutdown
            // by a predicate that looks at the interrupt status
            throwIfInterrupted(lastError);
            if (!shutdownPredicate.test(lastError)) {
                return false;
            }
        }
        // An interrupt can arrive during the last poll, after the predicate has read its state
        throwIfInterrupted(lastError);
        return true;
    }

    private static void throwIfInterrupted(Throwable lastError) {
        if (Thread.currentThread().isInterrupted()) {
            throw new RuntimeException(lastError);
        }
    }

    private static RetryInfoImpl evolveRetryInfo(RetryImpl retry, Iterator<Long> delay, int attempt) {
        long backoffMillis = delay.next();
        Duration backoffDuration = backoffMillis == 0 ? Duration.ZERO : Duration.ofMillis(backoffMillis);
        return new RetryInfoImpl(attempt, attempt - 1, retry.maxAttempts, backoffDuration);
    }

    private static boolean isExhausted(int attempt, MaxAttempts maxAttempts) {
        if (maxAttempts instanceof MaxAttempts.Infinite) {
            return false;
        }
        return attempt >= ((MaxAttempts.Limit) maxAttempts).limit();
    }

    private static Iterator<Long> convertToDelayStream(Backoff backoff) {
        final Stream<Long> delay;
        if (backoff instanceof Backoff.None) {
            delay = Stream.iterate(0L, __ -> 0L);
        } else if (backoff instanceof Backoff.Fixed) {
            long millis = ((Backoff.Fixed) backoff).millis;
            delay = Stream.iterate(millis, __ -> millis);
        } else if (backoff instanceof Backoff.Exponential strategy) {
            long initialMillis = strategy.initial.toMillis();
            long maxMillis = strategy.max.toMillis();
            double multiplier = strategy.multiplier;
            delay = Stream.iterate(initialMillis, current -> Math.min(maxMillis, Math.round(current * multiplier)));
        } else {
            throw new IllegalStateException("Invalid retry strategy: " + backoff.getClass().getName());
        }
        return delay.iterator();
    }
}
