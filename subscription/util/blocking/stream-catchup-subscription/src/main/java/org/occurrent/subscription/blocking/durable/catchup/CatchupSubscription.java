/*
 *
 *  Copyright 2024 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.subscription.blocking.durable.catchup;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.ForwardingSubscription;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

/**
 * A {@link Subscription} whose start is running asynchronously (the catch-up replay). Public so both the stream and
 * DCB catch-up models can hand back the same kind of handle while the replay runs on a background thread.
 * {@code wontStart} turns true once a cancel, a shutdown or another subscribe of the id means the subscription won't
 * start, so a wait answers {@code false} after the next answer of the subscription it waits for, however long that
 * subscription took to answer, and within {@link #LONGEST_ASK_NANOS} while the replay hasn't returned it yet. A wait
 * still asks a subscription the replay handed over before that, so one that has started answers {@code true}. Once the
 * caller's deadline has passed, a wait answers {@code false} unless it has seen the subscription start.
 */
@NullMarked
record CatchupSubscription(String id, Future<Subscription> delegatedSubscription, BooleanSupplier wontStart) implements Subscription, ForwardingSubscription {

    // The longest wait a subscription is asked for at a time, so a wait it cuts short loses at most a millisecond and
    // a clock tick
    static final long LONGEST_ASK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    // The shortest wait whose early false means the subscription won't start. A subscription that runs out of time
    // answers less than 2 ms early, because DurationToTimeoutConverter drops what is under a whole millisecond and
    // SpringMongoSubscription's System.currentTimeMillis can tick between its two reads. From 4 ms on, that is under
    // half the wait
    static final long SHORTEST_WAIT_TRUSTED_NANOS = TimeUnit.MILLISECONDS.toNanos(4);
    // Longer than any wait that ends, so a wait at least this long never ends on its own
    private static final long FOREVER_NANOS = Long.MAX_VALUE / 2;

    // What a subscription answered when asked whether it started by a deadline
    enum StartAnswer {
        STARTED, WONT_START, NOT_STARTED_BY_DEADLINE
    }

    // A StartAnswer and the System.nanoTime the call that gave it counts as answered at, which is when that call
    // returned or the end of the wait it was given, whichever is earlier. A call that saw the start counts by the
    // caller's deadline when it was made by then, however late its answer arrives
    record Asked(StartAnswer answer, long answeredAt) {
    }

    @Override
    public boolean waitUntilStarted(Duration timeout) {
        final long timeStarted = System.nanoTime();
        final long timeoutNanos = nanosOf(timeout);
        final Subscription subscription;
        try {
            subscription = replayed(timeStarted + timeoutNanos, timeoutNanos < FOREVER_NANOS);
        } catch (TimeoutException e) {
            return false;
        } catch (CancellationException e) {
            // Same answer as CancelledSubscription. This replay was cancelled, so it never started and nothing will
            // start it, and that is not a failure to report.
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException e) {
            // Thrown rather than reported as false, so a caller that discards the return value still finds out that
            // its read model was never filled. The push catch-up handle answers the same way.
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            } else if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("The catch-up for subscription '" + id + "' failed", cause);
        }
        if (timeoutNanos < FOREVER_NANOS) {
            return askUntil(subscription, timeStarted + timeoutNanos, wontStart).answer() == StartAnswer.STARTED;
        }
        StartAnswer answer;
        do {
            answer = askUntil(subscription, System.nanoTime() + LONGEST_ASK_NANOS, wontStart).answer();
        } while (answer == StartAnswer.NOT_STARTED_BY_DEADLINE);
        return answer == StartAnswer.STARTED;
    }

    // The handle the replay returned, or the one its handover gave the live delegate while the replay is still pending
    @Override
    public Optional<Subscription> forwardedTo() {
        if (delegatedSubscription.state() == Future.State.SUCCESS) {
            return Optional.of(delegatedSubscription.resultNow());
        }
        return delegatedSubscription instanceof ReplayResult replay ? Optional.ofNullable(replay.handedOver) : Optional.empty();
    }

    // Waits for the replay a slice at a time, since a cancel can return while the replay is still in the action, and
    // throws TimeoutException once the deadline, when it has one, has passed. Once wontStart is true it throws while the
    // replay is still pending and hasn't begun to hand over, and otherwise answers with what the replay returned or
    // hands over, since that subscription can have started before the cancel, the shutdown or the other subscribe
    private Subscription replayed(long deadline, boolean hasDeadline) throws InterruptedException, ExecutionException, TimeoutException {
        while (true) {
            long left = hasDeadline ? Math.max(0, deadline - System.nanoTime()) : LONGEST_ASK_NANOS;
            try {
                return delegatedSubscription.get(Math.min(LONGEST_ASK_NANOS, left), TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                if (hasDeadline && deadline - System.nanoTime() <= 0) {
                    throw e;
                }
                if (wontStart.getAsBoolean() && !delegatedSubscription.isDone()) {
                    Subscription handedOver = delegatedSubscription instanceof ReplayResult replay ? replay.handedOver : null;
                    if (handedOver == null) {
                        throw e;
                    }
                    return handedOver;
                }
            }
        }
    }

    /**
     * What a replay returns, which also holds the handle its handover returns. The handover sets it under its lock
     * before it gives the live delegate the subscription, since the live delegate can start it before that call
     * returns and a shutdown doesn't wait for the lock. A handle that finds the subscription forgotten while the replay
     * is still pending asks that handle, which answers whether the live delegate started the subscription.
     */
    static final class ReplayResult extends CompletableFuture<Subscription> {
        private volatile @Nullable Subscription handedOver;

        void handedOver(Subscription handle) {
            handedOver = handle;
        }
    }

    // Asks the subscription at least once, so one that started answers true to a deadline that has passed, and again
    // until the deadline unless it won't start. It won't once wontStart is true or it is a CancelledSubscription, and
    // otherwise when it answers false early enough
    static Asked askUntil(Subscription subscription, long deadline, BooleanSupplier wontStart) {
        while (true) {
            long asked = System.nanoTime();
            long left = Math.max(0, Math.min(LONGEST_ASK_NANOS, deadline - asked));
            boolean started = subscription.waitUntilStarted(Duration.ofNanos(left));
            long answered = System.nanoTime();
            long answeredAt = answered - (asked + left) > 0 ? asked + left : answered;
            if (started) {
                return new Asked(StartAnswer.STARTED, answeredAt);
            }
            if (subscription instanceof CancelledSubscription || wontStart.getAsBoolean()
                    || left >= SHORTEST_WAIT_TRUSTED_NANOS && answered - asked < left / 2) {
                return new Asked(StartAnswer.WONT_START, answeredAt);
            }
            if (answered - deadline >= 0) {
                return new Asked(StartAnswer.NOT_STARTED_BY_DEADLINE, answeredAt);
            }
        }
    }

    // Equal by the id and the replay it waits for, since each handle of that replay gets its own wontStart
    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof CatchupSubscription that && id.equals(that.id) && delegatedSubscription.equals(that.delegatedSubscription);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, delegatedSubscription);
    }

    private static long nanosOf(Duration timeout) {
        if (timeout.isNegative()) {
            return 0;
        }
        try {
            return timeout.toNanos();
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE;
        }
    }
}
