/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.retry;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.retry.internal.RetryImpl;

import java.time.Duration;
import java.util.Objects;
import java.util.function.*;

import static org.occurrent.retry.internal.RetryExecution.executeWithRetry;

/**
 * Retry strategy to use if the action throws an exception.
 * <p>
 * A {@code RetryStrategy} is thread-safe and immutable, so you can change the settings at any time without impacting the original instance.
 * For example this is perfectly valid:
 * <p>
 * <pre>
 * RetryStrategy retryStrategy = RetryStrategy.retry().fixed(200).maxAttempts(5);
 * // 200 ms fixed delay
 * retryStrategy.execute(() -> Something.something());
 * // 600 ms fixed delay
 * retryStrategy.backoff(fixed(600)).execute(() -> SomethingElse.somethingElse());
 * // 200 ms fixed delay
 * retryStrategy.execute(() -> Thing.thing());
 * </pre>
 * </p>
 */
public interface RetryStrategy {
    /**
     * Create a retry strategy that performs retries if exceptions are caught.
     *
     * @return {@link RetryImpl}
     * @see RetryImpl
     */
    @NonNull
    static Retry retry() {
        return new RetryImpl();
    }

    /**
     * Create a retry strategy that doesn't perform retries (i.e. retries are disabled).
     *
     * @return {@link DontRetry}
     * @see DontRetry
     */
    @NonNull
    static DontRetry none() {
        return DontRetry.INSTANCE;
    }

    /**
     * Shortcut to create a retry strategy with exponential backoff. This is the same as doing:
     *
     * <pre>
     * RetryStrategy.retry().backoff(Backoff.exponential(..));
     * </pre>
     *
     * @param initial    The initial wait time before retrying the first time
     * @param max        Max wait time
     * @param multiplier Multiplier between retries
     * @return A retry strategy with exponential backoff
     */
    @NullMarked
    static Retry exponentialBackoff(Duration initial, Duration max, double multiplier) {
        return RetryStrategy.retry().backoff(Backoff.exponential(initial, max, multiplier));
    }

    /**
     * Shortcut to create a retry strategy with fixed backoff. This is the same as doing:
     *
     * <pre>
     * RetryStrategy.retry().backoff(Backoff.fixed(..));
     * </pre>
     *
     * @param duration The duration to wait before retry
     * @return A retry strategy with fixed backoff
     */
    @NullMarked
    static Retry fixed(Duration duration) {
        return RetryStrategy.retry().backoff(Backoff.fixed(duration));
    }

    /**
     * Shortcut to create a retry strategy with fixed backoff. This is the same as doing:
     *
     * <pre>
     * RetryStrategy.retry().backoff(Backoff.fixed(..));
     * </pre>
     *
     * @param millis The number of millis to wait before retry
     * @return A retry strategy with fixed backoff
     */
    @NullMarked
    static Retry fixed(long millis) {
        return RetryStrategy.retry().backoff(Backoff.fixed(millis));
    }

    /**
     * Execute a {@link Function} with the configured retry settings.
     * Rethrows the exception from the function if retry strategy is exhausted.
     *
     * @param function A function that takes {@link RetryInfo} and returns the result
     * @return The result of the function, if successful.
     */
    default <T extends @Nullable Object> T execute(Function<RetryInfo, T> function) {
        Objects.requireNonNull(function, Function.class.getSimpleName() + " cannot be null");
        return executeWithRetry(function, __ -> true, this).apply(firstAttemptRetryInfo());
    }

    /**
     * Execute a {@link Function} with the configured retry settings, and stop retrying once
     * {@code shutdownPredicate} answers {@code false}.
     * <p>
     * The predicate is read before every retry, and read again at a short interval while a backoff is being slept
     * out, so a component that is closing down stops at the next read instead of waiting out the rest of the backoff
     * first.
     * Pass the component's own lifecycle flag, {@code __ -> running} for example, and keep the predicate free of
     * side effects, because a single attempt can read it many times. A {@link #none()} strategy never retries, so
     * it never reads the predicate either.
     * <p>
     * This is the overload to use for a lifecycle flag. Putting the same flag in {@link Retry#retryIf(Predicate)}
     * instead stops the loop only between attempts, never during a backoff.
     * <p>
     * One limitation. A {@code RetryStrategy} you implement yourself, rather than one built from {@link #retry()}
     * or {@link #none()}, runs a retry loop this module cannot reach into, so the predicate is ignored and the
     * action runs exactly as {@link #execute(Function)} would run it. A component that needs a shutdown to stop
     * its retries should say so when it is given such a strategy.
     *
     * @param function          A function that takes {@link RetryInfo} and returns the result
     * @param shutdownPredicate {@code true} while retrying is still wanted, {@code false} to stop and rethrow the
     *                          exception from the last attempt
     * @return The result of the function, if successful.
     */
    default <T extends @Nullable Object> T execute(Function<RetryInfo, T> function, Predicate<Throwable> shutdownPredicate) {
        Objects.requireNonNull(function, Function.class.getSimpleName() + " cannot be null");
        Objects.requireNonNull(shutdownPredicate, "Shutdown predicate cannot be null");
        if (!canObserveShutdown(this)) {
            return execute(function);
        }
        return executeWithRetry(function, shutdownPredicate, this).apply(firstAttemptRetryInfo());
    }

    /**
     * Whether {@code retryStrategy} is one this module drives itself, and can therefore be given a shutdown
     * predicate. The retry loop reads a {@link RetryImpl}'s own settings to run it, so a {@code RetryStrategy}
     * implemented elsewhere runs a loop nothing here can reach into.
     */
    private static boolean canObserveShutdown(RetryStrategy retryStrategy) {
        return retryStrategy instanceof RetryImpl || retryStrategy instanceof DontRetry;
    }

    private static RetryInfo firstAttemptRetryInfo() {
        return new RetryInfo() {
            @Override
            public int getRetryCount() {
                return 0;
            }

            @Override
            public int getAttemptNumber() {
                return 1;
            }

            @Override
            public int getMaxAttempts() {
                return 1;
            }

            @Override
            public int getAttemptsLeft() {
                return 1;
            }

            @Override
            public boolean isInfiniteRetriesLeft() {
                return false;
            }

            @Override
            public Duration getBackoff() {
                return Duration.ZERO;
            }

            @Override
            public boolean isLastAttempt() {
                return true;
            }

            @Override
            public boolean isFirstAttempt() {
                return true;
            }
        };
    }

    /**
     * Execute a {@link Supplier} with the configured retry settings.
     * Rethrows the exception from the supplier if retry strategy is exhausted.
     *
     * @param supplier The supplier to execute
     * @return The result of the supplier, if successful.
     */
    default <T extends @Nullable Object> T execute(Supplier<T> supplier) {
        Objects.requireNonNull(supplier, Supplier.class.getSimpleName() + " cannot be null");
        return executeWithRetry(supplier, __ -> true, this).get();
    }

    /**
     * Execute a {@link Supplier} with the configured retry settings, and stop retrying once
     * {@code shutdownPredicate} answers {@code false}.
     *
     * @param supplier          The supplier to execute
     * @param shutdownPredicate {@code true} while retrying is still wanted, {@code false} to stop and rethrow the
     *                          exception from the last attempt
     * @return The result of the supplier, if successful.
     * @see #execute(Function, Predicate)
     */
    default <T extends @Nullable Object> T execute(Supplier<T> supplier, Predicate<Throwable> shutdownPredicate) {
        Objects.requireNonNull(supplier, Supplier.class.getSimpleName() + " cannot be null");
        Objects.requireNonNull(shutdownPredicate, "Shutdown predicate cannot be null");
        if (!canObserveShutdown(this)) {
            return execute(supplier);
        }
        return executeWithRetry(supplier, shutdownPredicate, this).get();
    }

    /**
     * Execute a {@link Runnable} with the configured retry settings.
     * Rethrows the exception from the runnable if retry strategy is exhausted.
     *
     * @param runnable The runnable to execute
     */
    default void execute(Runnable runnable) {
        Objects.requireNonNull(runnable, Runnable.class.getSimpleName() + " cannot be null");
        executeWithRetry(runnable, __ -> true, this).run();
    }

    /**
     * Execute a {@link Runnable} with the configured retry settings, and stop retrying once
     * {@code shutdownPredicate} answers {@code false}.
     *
     * @param runnable          The runnable to execute
     * @param shutdownPredicate {@code true} while retrying is still wanted, {@code false} to stop and rethrow the
     *                          exception from the last attempt
     * @see #execute(Function, Predicate)
     */
    default void execute(Runnable runnable, Predicate<Throwable> shutdownPredicate) {
        Objects.requireNonNull(runnable, Runnable.class.getSimpleName() + " cannot be null");
        Objects.requireNonNull(shutdownPredicate, "Shutdown predicate cannot be null");
        if (!canObserveShutdown(this)) {
            execute(runnable);
            return;
        }
        executeWithRetry(runnable, shutdownPredicate, this).run();
    }

    /**
     * A retry strategy that doesn't retry at all. Just rethrows the exception.
     */
    final class DontRetry implements RetryStrategy {
        private static final DontRetry INSTANCE = new DontRetry();

        private DontRetry() {
        }

        @Override
        public String toString() {
            return DontRetry.class.getSimpleName();
        }
    }

    @NullMarked
    interface Retry extends RetryStrategy {
        /**
         * Configure the backoff settings for the retry strategy.
         *
         * @param backoff The backoff to use.
         * @return A new instance of {@link Retry} with the backoff settings applied.
         * @see Backoff
         */
        Retry backoff(Backoff backoff);

        /**
         * Retry an infinite number of times (this is default).
         *
         * @return A new instance of {@link Retry} with infinite number of retry attempts.
         * @see #maxAttempts(int)
         */
        Retry infiniteAttempts();

        /**
         * Specify the max number of attempts the runnable/supplier should be invoked before failing.
         *
         * @return A new instance of {@link Retry} with the max number of attempts configured.
         */
        Retry maxAttempts(int maxAttempts);

        /**
         * Only retry if the specified predicate is {@code true}. Will override previous retry predicate.
         *
         * @return A new instance of {@link Retry} with the given retry predicate
         */
        Retry retryIf(Predicate<Throwable> retryPredicate);

        /**
         * Allows you to specify a retry predicate by basing it on the current retry predicate.
         *
         * @return A new instance of {@link Retry} with the given retry predicate
         */
        Retry mapRetryPredicate(Function<Predicate<Throwable>, Predicate<Throwable>> retryPredicateFn);

        /**
         * Maps any thrown throwable to another throwable
         *
         * @param errorMapper The function that maps throwable to another throwable
         * @return A new instance of {@link Retry} with the given retry predicate
         */
        Retry mapError(Function<Throwable, Throwable> errorMapper);

        /**
         * Maps a throwable that is an <i>instance of</i> {@code E}.
         *
         * @param <E>    The type of throwable that should trigger the {@code mapper} function
         * @param type   The type of the throwable
         * @param mapper The mapper function that will be invoked if an exception is thrown by an {@code execute} function that is instance of {@code type}
         * @return A new instance of {@link Retry} with the given retry predicate
         */
        <E extends Throwable> Retry mapError(Class<E> type, Function<? super E, ? extends Throwable> mapper);

        /**
         * Add an error listener that will be invoked for every error (throwable) that happens during the execution.
         * You can use {@link ErrorInfo#isRetryable()} to check if the error matches what's specified by the {@link #retryIf(Predicate)},
         * or if number of retries have been exhausted.
         *
         * @param errorListener The consumer to invoke
         * @return A new instance of {@link Retry} with the given error listener
         */
        Retry onError(BiConsumer<ErrorInfo, Throwable> errorListener);

        /**
         * Add an error listener that will be invoked for every error (throwable) that happens during the execution.
         *
         * @param errorListener The consumer to invoke
         * @return A new instance of {@link Retry} with the given error listener
         * @see #onError(BiConsumer)
         */
        Retry onError(Consumer<Throwable> errorListener);

        /**
         * Add a so called retryable error listener that will be invoked for error (throwable's) that are retryable, i.e. those that match the {@code retry predicate}
         * defined in {@link #retryIf(Predicate)}. If such a predicate is not specified, it'll behave the same way as {@link #onError(Consumer)}.
         *
         * @param retryableErrorListener The consumer to invoke
         * @return A new instance of {@link Retry} with the given retryable error listener
         * @see #onError(BiConsumer)
         */
        Retry onRetryableError(Consumer<Throwable> retryableErrorListener);

        /**
         * Add a so called retryable error listener that will be invoked for error (throwable's) that are retryable, i.e. those that match the {@code retry predicate}
         * defined in {@link #retryIf(Predicate)}. If such a predicate is not specified, it'll behave the same way as {@link #onError(BiConsumer)}.
         *
         * @param retryableErrorListener The consumer to invoke
         * @return A new instance of {@link Retry} with the given retryable error listener
         * @see #onError(BiConsumer)
         */
        Retry onRetryableError(BiConsumer<RetryableErrorInfo, Throwable> retryableErrorListener);

        /**
         * Specify a listener that accepts retry information ({@link BeforeRetryInfo}) as well the exception that caused the {@code RetryStrategy} to retry.
         * The listener will be invoked <i>before</i> each retry takes place.
         *
         * @param onBeforeRetryListener The bi-consumer to invoke
         * @return A new instance of {@link Retry} with the given onBeforeRetryListener
         */
        Retry onBeforeRetry(BiConsumer<BeforeRetryInfo, Throwable> onBeforeRetryListener);

        /**
         * Specify a listener that will be invoked <i>before</i> each retry takes place.
         *
         * @param onBeforeRetryListener The bi-consumer to invoke
         * @return A new instance of {@link Retry} with the given onBeforeRetryListener
         * @see #onBeforeRetry(BiConsumer)
         */
        Retry onBeforeRetry(Consumer<Throwable> onBeforeRetryListener);

        /**
         * Specify a listener that accepts retry information ({@link AfterRetryInfo}) as well the exception that caused the {@code RetryStrategy} to retry.
         * The listener will be invoked <i>after</i> each retry attempt. When the shutdown predicate passed to {@code execute}
         * answers {@code false} after {@code onBeforeRetry} ran, the attempt is not made. The listener is then invoked once
         * for it without running the attempt, with a failed result that holds the failure of the attempt before it.
         *
         * @param onAfterRetryListener The bi-consumer to invoke
         * @return A new instance of {@link Retry} with the given onAfterRetryListener
         */
        Retry onAfterRetry(BiConsumer<AfterRetryInfo, Throwable> onAfterRetryListener);

        /**
         * Specify a listener that will be invoked <i>after</i> each retry attempt.
         *
         * @param onAfterRetryListener The consumer to invoke
         * @return A new instance of {@link Retry} with the given onAfterRetryListener
         * @see #onAfterRetry(BiConsumer)
         */
        Retry onAfterRetry(Consumer<Throwable> onAfterRetryListener);
    }
}
