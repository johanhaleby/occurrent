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

package org.occurrent.broker.rabbitmq.blocking.internal;

import com.rabbitmq.client.Channel;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * What {@link RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} share when they close. Public only
 * because the two sources live in different packages. Not part of the supported API.
 */
public final class RabbitMqTeardown {

    // Half of the longest span nanoTime differences can express, so adding it to System.nanoTime() never wraps past
    // the point where a deadline comparison by subtraction stops working.
    private static final long LONGEST_TIMEOUT_NANOS = Long.MAX_VALUE / 2;
    private static final Duration LONGEST_TIMEOUT = Duration.ofNanos(LONGEST_TIMEOUT_NANOS);
    // Long enough for a broker that answers to close a channel, so a handler that used up the close deadline does not
    // also leave the channel open when close() returns
    private static final long CHANNEL_CLOSE_GRACE_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final @Nullable Throwable primary;
    private @Nullable Throwable firstFailure;

    /**
     * @param primary The failure already on its way out of the method that tears down, or {@code null} when there is
     *                none. A step that fails is added to it as suppressed, so it is the one the caller sees.
     */
    public RabbitMqTeardown(@Nullable Throwable primary) {
        this.primary = primary;
    }

    /**
     * Runs {@code step}, and every step after it, whatever happens. Whatever it throws, a checked exception thrown
     * from Kotlin included, is added as suppressed to the primary failure, or to the first failed step when there is
     * no primary one. After an {@link InterruptedException} the interrupt status of the thread is set again, so the
     * steps after it, and the caller, see that the thread was asked to stop.
     */
    public RabbitMqTeardown run(Runnable step) {
        try {
            step.run();
        } catch (Throwable failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (primary != null) {
                attachSuppressed(primary, failure);
            } else if (firstFailure == null) {
                firstFailure = failure;
            } else {
                attachSuppressed(firstFailure, failure);
            }
        }
        return this;
    }

    /**
     * Throws the first failed step when there was no primary failure, otherwise nothing. A checked exception is
     * thrown as it is, undeclared, the way the step threw it.
     */
    public void finish() {
        if (firstFailure != null) {
            throw RabbitMqTeardown.<RuntimeException>sneakyThrow(firstFailure);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> T sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }

    /**
     * Adds {@code secondary} to {@code primary} as suppressed, unless it is {@code primary}, is already suppressed by
     * it, or is in its chain of causes. {@link Throwable#addSuppressed(Throwable)} refuses the first of those.
     */
    public static void attachSuppressed(Throwable primary, Throwable secondary) {
        if (primary == secondary) {
            return;
        }
        for (Throwable suppressed : primary.getSuppressed()) {
            if (suppressed == secondary) {
                return;
            }
        }
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = primary.getCause(); cause != null && seen.add(cause); cause = cause.getCause()) {
            if (cause == secondary) {
                return;
            }
        }
        primary.addSuppressed(secondary);
    }

    /**
     * {@code timeout} in nanoseconds, or the longest span a deadline can be set that far ahead, about 146 years, when
     * {@code timeout} is longer than that. {@link Duration#toNanos()} throws instead.
     */
    public static long timeoutNanos(Duration timeout) {
        return timeout.compareTo(LONGEST_TIMEOUT) > 0 ? LONGEST_TIMEOUT_NANOS : timeout.toNanos();
    }

    /**
     * Closes {@code channel} on a new daemon thread named {@code threadName} and waits for it until
     * {@code deadlineNanos}, or for one second when less than that is left. {@link Channel#close()} waits for the
     * broker's reply for up to the channel RPC timeout, ten minutes by default, and a broker under a memory alarm
     * never sends it.
     * <p>
     * A close still waiting when this returns goes on on that thread until the broker answers or the RPC timeout
     * ends it, and the thread then ends. Nothing else is left behind.
     *
     * @return {@code true} when the close finished in time, {@code false} when it is still waiting or the calling
     * thread was interrupted, whose interrupt status is then set again.
     * @throws IOException      What the close threw, when it finished in time.
     * @throws TimeoutException What the close threw, when it finished in time.
     */
    public static boolean closeChannelBefore(Channel channel, long deadlineNanos, String threadName) throws IOException, TimeoutException {
        FutureTask<@Nullable Void> close = new FutureTask<>(() -> {
            channel.close();
            return null;
        });
        Thread closing = new Thread(close, threadName);
        closing.setDaemon(true);
        closing.start();
        long waitNanos = Math.max(deadlineNanos - System.nanoTime(), CHANNEL_CLOSE_GRACE_NANOS);
        try {
            close.get(waitNanos, TimeUnit.NANOSECONDS);
            return true;
        } catch (TimeoutException stillClosing) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException e) {
            throw RabbitMqTeardown.<RuntimeException>sneakyThrow(e.getCause());
        }
    }
}
