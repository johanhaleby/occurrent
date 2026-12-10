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

package org.occurrent.dsl.projection;

import org.jspecify.annotations.NullMarked;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.retry.Backoff;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static java.util.Objects.requireNonNull;

/**
 * Records which appends a projection has applied, and lets a caller wait until the projection has applied a
 * particular append, for example one returned by the write the caller just made.
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>)
 * <p>
 * The recorded state is membership in a set, not a position on a line. Answering "has this projection applied this
 * append" needs no assumption about the order events arrive in and no notion of a completed prefix, both of which
 * the withdrawn position-based design (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0111-a-projection-records-the-position-it-has-applied.md">ADR 111</a>)
 * depended on and ADR 122 refuted.
 * <p>
 * This is the store a projection records into and a caller reads from. A projection records into it by calling
 * {@link #recordApplied(String, AppendId)} itself, or through the {@code @Projection(recordAppliedAppends = true)}
 * opt-in and its recording wrapper in the blocking and reactor projection DSLs. Reading is a plain call to
 * {@link #hasApplied(String, AppendId)} or {@link #waitUntilApplied(String, AppendId, Duration)}.
 * <p>
 * A projection records an append after the first event of that append it applies successfully and that has an
 * append id, not after every event the append wrote. An update that throws records nothing, and neither does one the
 * wrapped view reports it skipped. So an append whose events reach this projection across several deliveries can
 * have {@link #hasApplied(String, AppendId)} and {@link #waitUntilApplied(String, AppendId, Duration)} both answer
 * {@code true} while some of those deliveries are still unapplied. In the ordinary case the rest follow in however
 * long the same node needs to work through the append's remaining events. What happens instead when that node stops
 * part way depends on the subscription model this store's caller runs, which is nothing this interface can promise.
 * A competing-consumer deployment lets another node take the subscription once the lease expires, 20 seconds by
 * default, which needs a healthy node there to take it. Where there is none, whether that is a single-node
 * deployment or every node being down, the rest wait until one runs again. While the subscription is paused or
 * stopped, nothing applies them either way until someone starts it again. ADR 132 decision
 * 10 says why recording on the append's last event instead cannot work, since Occurrent pushes subscription filters
 * server-side, so a projection that does not handle that last event never sees it and the wait would never finish.
 */
@NullMarked
public interface AppliedAppendStore {

    /**
     * The pace {@link #waitUntilApplied(String, AppendId, Duration)} polls at, 25 ms doubling up to 250 ms. The
     * first poll stays fast so a projection that has already applied the append answers immediately, and the
     * interval grows the longer the wait runs, which is exactly when the extra polling would cost the store the
     * most.
     */
    Backoff DEFAULT_POLL_BACKOFF = Backoff.exponential(Duration.ofMillis(25), Duration.ofMillis(250), 2.0);

    /**
     * Records that {@code projectionId} has applied {@code appendId}. Recording the same append twice for the same
     * projection is a no-op the second time, so a caller does not need to check {@link #hasApplied(String, AppendId)}
     * first.
     */
    void recordApplied(String projectionId, AppendId appendId);

    /**
     * Whether {@code projectionId} has recorded {@code appendId}, and that record has not since been cleared.
     */
    boolean hasApplied(String projectionId, AppendId appendId);

    /**
     * Deletes every append recorded for {@code projectionId}. A projection whose read model is rebuilt from
     * scratch must not answer for appends recorded by whatever it was before the rebuild, and this is what removes
     * them.
     * <p>
     * Calling this directly, rather than through a replay a recorder observed itself, leaves that recorder's own
     * one-append dedup memory unaware the store changed underneath it. The next delivery of whichever append it last
     * recorded is skipped as an assumed repeat, and a wait for that specific append then times out rather than
     * seeing it recorded again, until a delivery of a different append updates that memory. The safe direction to
     * get wrong, since the failure is a wait that gives up rather than a record that should not exist.
     */
    void clear(String projectionId);

    /**
     * Rejects a {@code backoff} a wait loop cannot use as documented. This rejects {@link Backoff#none()}, an
     * exponential backoff whose initial or max interval is zero or negative, or whose multiplier is below 1.0 (this
     * also catches {@code NaN}, since every comparison against {@code NaN} except {@code !=} is false) and so
     * shrinks the interval back to zero after enough polls, becoming a busy loop against the store. It also rejects
     * an exponential backoff whose initial interval exceeds its max, which is not a busy loop but breaks the "first
     * poll stays fast" contract {@link #DEFAULT_POLL_BACKOFF} documents, since the wait loop's first sleep is
     * {@code initial} unchanged and an initial larger than max would suppress re-checking well past what max is
     * supposed to cap it at. Shared by this interface's own wait loop and by every store's override, so the rule is
     * enforced once rather than repeated per implementation.
     */
    static void rejectBusyLoopBackoff(Backoff backoff) {
        if (backoff instanceof Backoff.None) {
            throw new IllegalArgumentException("backoff cannot be Backoff.none(), a wait polls the store and needs a delay between polls. Use Backoff.fixed(..) or Backoff.exponential(..).");
        }
        if (backoff instanceof Backoff.Exponential exponential
                && (exponential.initial.isZero() || exponential.initial.isNegative()
                || exponential.max.isZero() || exponential.max.isNegative()
                || !(exponential.multiplier >= 1.0))) {
            throw new IllegalArgumentException("backoff's initial and max intervals must be positive and its multiplier must be at least 1.0, an interval that never grows past zero is a busy loop on the store.");
        }
        if (backoff instanceof Backoff.Exponential exponential && exponential.initial.compareTo(exponential.max) > 0) {
            throw new IllegalArgumentException("backoff's initial interval cannot exceed its max interval, the first poll would then sleep longer than the max this backoff is supposed to cap every poll at.");
        }
    }

    /**
     * As {@link #waitUntilApplied(String, AppendId, Duration, Backoff)}, pacing the polls with
     * {@link #DEFAULT_POLL_BACKOFF}. An implementation the application has configured a different pace for
     * overrides this to supply its own {@link Backoff}, which is how the Spring properties under
     * {@code occurrent.projection.applied-append} reach a caller that never names one.
     */
    default boolean waitUntilApplied(String projectionId, AppendId appendId, Duration timeout) {
        return waitUntilApplied(projectionId, appendId, timeout, DEFAULT_POLL_BACKOFF);
    }

    /**
     * Blocks until {@code projectionId} has applied {@code appendId}, or {@code timeout} elapses. Returns
     * {@code true} once applied, and {@code false} on timeout, on interrupt, or if {@link #hasApplied(String, AppendId)}
     * keeps throwing, never throwing itself for any of those, the same shape {@code Subscription.waitUntilStarted(Duration)}
     * uses for a blocking wait elsewhere in this library. An interrupt restores the thread's interrupt flag before
     * returning, so a caller that needs to tell the cases apart can check {@link Thread#isInterrupted()} itself.
     * <p>
     * This is a plain read-and-sleep loop, since the record lives in a store this method cannot subscribe to for a
     * push notification. An implementation backed by a store that can push a change is free to override this method.
     * <p>
     * An {@code appendId} the projection never handles, because none of its events match the projection's selector,
     * is never recorded, and the wait times out. That is the correct answer rather than a defect, since a
     * projection that never applies the append has no effect for the caller to read.
     * <p>
     * {@code true} means the projection has applied the first event of {@code appendId} that it handles, and not
     * necessarily every event of it. See this interface's own documentation for when the rest follow.
     * <p>
     * {@code backoff} paces the polls only, not a retry policy for the store. A poll whose
     * {@link #hasApplied(String, AppendId)} throws counts as not yet applied, so a store failure keeps the wait
     * polling toward its deadline rather than ending it, the same absorb-and-poll behavior the Mongo stores
     * establish with their own {@code RetryStrategy}.
     * <p>
     * That absorb-and-poll behavior is for a store failure, an outage {@link #hasApplied(String, AppendId)} cannot
     * see past. It is not for {@link #hasApplied(String, AppendId)} being unable to run on the calling thread at
     * all, which no answer this loop could sleep towards would fix, since the same thread asks again on every poll.
     * An implementation whose read needs a particular thread, the reactive Mongo store's {@code block()} above a
     * Netty event loop being the one in this codebase, checks for that and reports it cannot be answered here,
     * before this loop would otherwise absorb it as a false negative and sleep the calling thread to a deadline
     * regardless. Overriding {@link #waitUntilApplied(String, AppendId, Duration, Backoff)} rather than changing
     * {@link #hasApplied(String, AppendId)} is what lets that report happen before the first sleep. This default
     * loop's own {@code catch} runs after the first read has already answered.
     * <p>
     * A wait always reads at least once before it honours {@code timeout}, so a timeout of zero, or one a caller
     * computed from a budget that has already run out, still asks the store rather than answering {@code false}
     * without looking. That much every implementation owes.
     * <p>
     * What an implementation does with a read slower than the time left is its own choice, and the three in this
     * repository choose differently. This default loop checks the deadline between polls and never during one, so
     * it returns after {@code timeout} plus however long the {@link #hasApplied(String, AppendId)} already running
     * takes to answer, which for {@link #inMemory()} is a map lookup and no difference at all. The blocking Mongo
     * store does the same, because it cannot cancel a read it has started. The reactive Mongo store can cancel one,
     * and does, so it returns within {@code timeout} and answers {@code false} for an append it would have found
     * had it waited longer. Neither answer is free, and a caller who needs the answer more than the deadline reads
     * {@link #hasApplied(String, AppendId)} directly, which has no deadline to cut it short.
     * <p>
     * The read this method must make is the exception to all of that, on every implementation, because a
     * {@code timeout} of zero or one that has already elapsed leaves no remaining time to cut it short with. It
     * runs with the same absence of a deadline {@link #hasApplied(String, AppendId)} runs with, so it ends when the
     * store's client gives up, and against a connection that has stopped responding with no client timeout
     * configured it does not end. Limiting the wall clock is the client's job on that path, and only the client's.
     *
     * @param appendId the append to wait for, never {@code null}. An append that persisted no events has no
     *                 identity to wait for in the first place, see {@code WriteResult}/{@code DcbAppendResult}.
     * @param timeout  how long to wait before giving up.
     * @param backoff  how the interval between polls grows. {@link Backoff#none()} is rejected, since a wait with no
     *                 delay between polls is a busy loop on the store.
     */
    default boolean waitUntilApplied(String projectionId, AppendId appendId, Duration timeout, Backoff backoff) {
        requireNonNull(projectionId, "projectionId cannot be null");
        requireNonNull(appendId, "appendId cannot be null");
        requireNonNull(timeout, "timeout cannot be null");
        requireNonNull(backoff, "backoff cannot be null");
        rejectBusyLoopBackoff(backoff);
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        long intervalNanos = switch (backoff) {
            case Backoff.Fixed fixed -> Duration.ofMillis(fixed.millis).toNanos();
            case Backoff.Exponential exponential -> exponential.initial.toNanos();
            case Backoff.None ignored -> throw new IllegalStateException("unreachable, rejected above");
        };
        while (true) {
            boolean applied;
            try {
                applied = hasApplied(projectionId, appendId);
            } catch (RuntimeException e) {
                applied = false;
            }
            if (applied) {
                return true;
            }
            long remainingNanos = deadlineNanos - System.nanoTime();
            if (remainingNanos <= 0) {
                return false;
            }
            // Nanosecond precision rather than toMillis(), which would truncate a sub-millisecond interval or
            // remaining time to Thread.sleep(0), never actually sleeping and spinning the loop instead.
            long sleepNanos = Math.min(intervalNanos, remainingNanos);
            try {
                Thread.sleep(sleepNanos / 1_000_000, (int) (sleepNanos % 1_000_000));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            if (backoff instanceof Backoff.Exponential exponential) {
                intervalNanos = Math.min((long) (intervalNanos * exponential.multiplier), exponential.max.toNanos());
            }
        }
    }

    /**
     * How many recorded appends {@link #inMemory()} keeps per projection, 10,000. Also how many appends the recording
     * wrapper keeps in memory while it can't write them, before it drops the oldest, and far more than a wait measured
     * in seconds can still be looking for.
     */
    int DEFAULT_IN_MEMORY_MAX_RECORDED_APPENDS_PER_PROJECTION = 10_000;

    /**
     * An {@code AppliedAppendStore} backed by a plain map, for tests and single-process applications with no store
     * of their own to persist the recorded appends in. Keeps
     * {@value #DEFAULT_IN_MEMORY_MAX_RECORDED_APPENDS_PER_PROJECTION} recorded appends per projection, see
     * {@link #inMemory(int)} to choose a different number. Recorded appends do not survive a restart.
     */
    static AppliedAppendStore inMemory() {
        return inMemory(DEFAULT_IN_MEMORY_MAX_RECORDED_APPENDS_PER_PROJECTION);
    }

    /**
     * As {@link #inMemory()}, keeping {@code maxRecordedAppendsPerProjection} recorded appends per projection.
     * Recording one more than that evicts the projection's oldest recorded append, and a wait for an evicted append
     * times out, the same answer the Mongo stores give for a record their TTL index has expired.
     * <p>
     * Nothing limits how many projections the store holds appends for, since a projection id comes from the
     * application's own configuration rather than from anything it records.
     *
     * @param maxRecordedAppendsPerProjection how many appends each projection keeps, at least 1.
     */
    static AppliedAppendStore inMemory(int maxRecordedAppendsPerProjection) {
        if (maxRecordedAppendsPerProjection < 1) {
            throw new IllegalArgumentException("maxRecordedAppendsPerProjection must be at least 1, a store that keeps no append at all answers false for one it was just told about.");
        }
        return new AppliedAppendStore() {
            private final Map<String, Set<AppendId>> applied = new ConcurrentHashMap<>();

            // Insertion-ordered rather than access-ordered, so a read never lets a newer append outlive an older
            // one. Evicting oldest first is what the Mongo stores' TTL index does.
            private Set<AppendId> boundedSet() {
                Map<AppendId, Boolean> bounded = new LinkedHashMap<>() {
                    @Override
                    protected boolean removeEldestEntry(Map.Entry<AppendId, Boolean> eldest) {
                        return size() > maxRecordedAppendsPerProjection;
                    }
                };
                return Collections.newSetFromMap(Collections.synchronizedMap(bounded));
            }

            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                requireNonNull(projectionId, "projectionId cannot be null");
                requireNonNull(appendId, "appendId cannot be null");
                applied.computeIfAbsent(projectionId, __ -> boundedSet()).add(appendId);
            }

            @Override
            public boolean hasApplied(String projectionId, AppendId appendId) {
                requireNonNull(projectionId, "projectionId cannot be null");
                requireNonNull(appendId, "appendId cannot be null");
                Set<AppendId> appendIds = applied.get(projectionId);
                return appendIds != null && appendIds.contains(appendId);
            }

            @Override
            public void clear(String projectionId) {
                requireNonNull(projectionId, "projectionId cannot be null");
                applied.remove(projectionId);
            }
        };
    }
}
