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
import com.rabbitmq.client.ShutdownSignalException;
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
import java.util.function.Consumer;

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
    private static final long BACKGROUND_GRACE_NANOS = TimeUnit.SECONDS.toNanos(1);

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
     * Closes {@code channel}, unless the broker closed it with a channel-level close, after a channel error say. The
     * broker frees that channel number at once, so another channel can have opened with it, and the client's
     * {@code AutorecoveringChannel.close()} unregisters whatever channel holds the number from its recovery registry,
     * even when the close throws. That channel would then not be recovered after the next connection loss. The client
     * keeps the first close reason a channel gets, so the decision holds after the connection later drops too. A channel
     * closed by a connection loss, or by this application, is still closed, since no other channel can have taken its
     * number then. The skipped channel stays in the registry until the connection is closed.
     */
    public static void closeUnlessBrokerClosed(Channel channel) throws IOException, TimeoutException {
        ShutdownSignalException reason = channel.getCloseReason();
        if (reason != null && !reason.isHardError() && !reason.isInitiatedByApplication()) {
            return;
        }
        channel.close();
    }

    /**
     * {@code timeout} in nanoseconds, or the longest span a deadline can be set that far ahead, about 146 years, when
     * {@code timeout} is longer than that. {@link Duration#toNanos()} throws instead.
     */
    public static long timeoutNanos(Duration timeout) {
        return timeout.compareTo(LONGEST_TIMEOUT) > 0 ? LONGEST_TIMEOUT_NANOS : timeout.toNanos();
    }

    /**
     * How long to wait for a {@link BackgroundStep} that starts now: until {@code deadlineNanos}, or one second from
     * now when less than that is left. Computed once, so steps waited for one after the other share the same end.
     */
    public static long backgroundWaitEnd(long deadlineNanos) {
        long graceEnd = System.nanoTime() + BACKGROUND_GRACE_NANOS;
        return deadlineNanos - graceEnd > 0 ? deadlineNanos : graceEnd;
    }

    /**
     * A teardown step that waits for the broker, such as {@code Channel.close()}. It waits
     * for the broker's reply for up to the channel RPC timeout, ten minutes by default, and a broker under a memory
     * alarm never sends it.
     */
    @FunctionalInterface
    public interface BlockingStep {
        void run() throws Exception;
    }

    /**
     * Runs one {@link BlockingStep} on a daemon thread of its own, once, however many callers ask for it, and lets
     * each caller wait for it only until a deadline. A step still waiting for the broker when its callers have stopped
     * waiting goes on on that thread until the broker answers or the RPC timeout ends it, and the thread then ends.
     */
    public static final class BackgroundStep {
        private final String threadName;
        private final Consumer<Throwable> failureNoCallerSaw;
        // All guarded by this, so who is waiting, whether the step ended and who took its outcome change together
        private @Nullable FutureTask<@Nullable Void> run;
        private int callersWaiting;
        private boolean ended;
        private boolean outcomeTaken;

        /**
         * @param threadName         The name of the thread the step runs on.
         * @param failureNoCallerSaw Gets what the step threw when it ends after every caller stopped waiting for it,
         *                           on the step's own thread or on the last caller's.
         */
        public BackgroundStep(String threadName, Consumer<Throwable> failureNoCallerSaw) {
            this.threadName = threadName;
            this.failureNoCallerSaw = failureNoCallerSaw;
        }

        /**
         * Starts {@code step} the first time this is called, and waits for it until {@code waitEndNanos}. A later
         * call starts nothing and waits for the step already started, whichever step it passes, so a second close
         * never runs alongside the first.
         *
         * @return {@code true} when the step has finished, {@code false} when it is still running or the calling thread
         * was interrupted, whose interrupt status is then set again.
         * Throws what the step threw, as it is and undeclared, to the one caller that first sees it finish.
         */
        public boolean runUntil(BlockingStep step, long waitEndNanos) {
            FutureTask<@Nullable Void> task;
            synchronized (this) {
                callersWaiting++;
                if (run == null) {
                    run = new FutureTask<>(() -> {
                        step.run();
                        return null;
                    });
                    start(run);
                }
                task = run;
            }
            try {
                task.get(Math.max(0, waitEndNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (TimeoutException | InterruptedException e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                // The step may have ended after the wait and before this caller left, when its thread saw it waiting
                if (leave(false)) {
                    passOnFailureNoCallerSaw(task);
                }
                return false;
            } catch (ExecutionException e) {
                if (leave(true)) {
                    throw RabbitMqTeardown.<RuntimeException>sneakyThrow(e.getCause());
                }
                return true;
            }
            leave(true);
            return true;
        }

        // Whether this caller takes the outcome. One that saw the step end takes it if no one has, and one that gave
        // up takes it only when it is the last caller to leave a step that has already ended.
        private synchronized boolean leave(boolean sawItEnd) {
            callersWaiting--;
            if (outcomeTaken || !(sawItEnd || (callersWaiting == 0 && ended))) {
                return false;
            }
            outcomeTaken = true;
            return true;
        }

        private void start(FutureTask<@Nullable Void> task) {
            Thread thread = new Thread(() -> {
                task.run();
                boolean noCallerWaits;
                synchronized (this) {
                    ended = true;
                    noCallerWaits = callersWaiting == 0 && !outcomeTaken;
                    outcomeTaken |= noCallerWaits;
                }
                if (noCallerWaits) {
                    passOnFailureNoCallerSaw(task);
                }
            }, threadName);
            thread.setDaemon(true);
            thread.start();
        }

        // Only once the step's thread is past task.run(), so get() returns at once
        private void passOnFailureNoCallerSaw(FutureTask<@Nullable Void> task) {
            try {
                task.get();
            } catch (ExecutionException e) {
                failureNoCallerSaw.accept(e.getCause());
            } catch (InterruptedException e) {
                // Not reached, the task has ended
                Thread.currentThread().interrupt();
            }
        }
    }
}
