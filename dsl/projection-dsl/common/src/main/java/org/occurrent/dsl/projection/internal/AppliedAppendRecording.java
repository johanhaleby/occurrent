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

package org.occurrent.dsl.projection.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static java.util.Objects.requireNonNull;

/**
 * The stack-free state machine both recording wrappers ({@code RecordingMaterializedView} in the blocking DSL,
 * {@code RecordingReactiveUpdate} in the reactor DSL) delegate to
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>).
 * Package-private-shaped state, exposed as a public helper so both stack-specific modules can reuse it without a
 * third copy of the same rules.
 * <p>
 * All I/O this class performs ({@link AppliedAppendStore#clear(String)} and {@link AppliedAppendStore#recordApplied(String, org.occurrent.eventstore.api.AppendId)})
 * runs on whichever thread the caller invokes it from. It performs no scheduling or thread-hopping of its own, so the
 * reactor wrapper hops to a blocking-safe scheduler on the two paths that return a {@code Mono} it can hop inside,
 * which are its {@code apply} and its {@code Mono} replay completion. Three of its callbacks return {@code void} or
 * {@code boolean} and hop nowhere, so {@link #recordIfReady(EventMetadata)} reached through
 * {@code alreadyDeliveredByReplay(CloudEvent)}, and {@link #retryPendingClear()} and {@link #pollForClear()} reached
 * through the {@code AppliedAppendRecorder} hooks, all run on whichever thread called them. Occurrent's own catch-up
 * model calls the first from a blocking-safe thread already, and a composition of your own has to do the same.
 * <p>
 * {@link #catchupStarted(Object)} and {@link #historyRead(Object)} are deliberately I/O-free, so a reactive
 * lifecycle signal that is never awaited can call them inline without blocking.
 * {@link #cannotPossiblyRecord(EventMetadata)} is I/O-free too, and is what a reactive caller asks before deciding
 * whether the hop is needed at all.
 */
@NullMarked
public final class AppliedAppendRecording {

    private static final Logger log = LoggerFactory.getLogger(AppliedAppendRecording.class);

    private final String projectionId;
    private final AppliedAppendStore store;

    // Guards every check-and-write against a concurrent clear attempt, from whichever of readiness check, record,
    // or clear runs first: without one lock spanning both halves, a live delivery that read "ready" just before a
    // poll-driven clear could still write its append back in immediately after that clear finished, reinstating a
    // record the clear was supposed to remove. Reentrant, so a method already holding it can still call another
    // that also declares it, on the same thread. A ReentrantLock rather than a monitor so cannotPossiblyRecord can
    // tryLock from any thread, including one it must never block, instead of risking a wait for a lock this same
    // class holds across a store call.
    // Fair, so a delivery waiting for it gets the lock before the poll takes it again for its next write.
    private final ReentrantLock clearLock = new ReentrantLock(true);
    private volatile boolean pendingClear = false;
    // Tracks whether the current run of clear failures has already logged once at ERROR, so a clear stuck failing
    // for a while logs loudly exactly once and DEBUG on every retry after that, per ADR 132 decision 7.
    private volatile boolean clearFailureLogged = false;
    // One-slot dedup: a single append usually delivers several events and only the first needs a write. Reset
    // whenever a clear succeeds, since the store no longer has anything recorded to deduplicate against.
    private volatile @Nullable AppendId lastRecorded = null;
    // The catch-up this recorder currently belongs to and whether its history is still being read, as one value so
    // a reader can never see one without the other. The episode is compared by identity, so a signal from a catch-up
    // that has since lost its subscription is told apart from one from the catch-up that took it over.
    //
    // Both signals write only this, never the store and never clearLock, because they run on the thread that drives
    // the catch-up. Taking clearLock there would block a replay behind a store call, since clearLock is held across
    // store.clear and store.recordApplied.
    //
    // It also holds the appends the replay applied an event of, since that set belongs to one catch-up and a new
    // one has to start from nothing. And whether the history read has reached the first event the model gave up,
    // since the replay is the only delivery that event and everything after it get, so they're recorded while the
    // history is still being read.
    private record Catchup(Object episode, boolean readingHistory, RecentAppends appliedByReplay, boolean pastGivenUp) {
    }

    // The appends a replay applied an event of, bounded, and ordered by when each was last used rather than by when it
    // was first added. An append with several events is applied again while a live copy of an earlier one of them can
    // still be suppressed, so first-added order would forget it while the handover still remembers those events.
    private static final class RecentAppends {
        private final int capacity;
        private final LinkedHashMap<AppendId, Boolean> appends = new LinkedHashMap<>(16, 0.75f, true);

        private RecentAppends(int capacity) {
            this.capacity = capacity;
        }

        private synchronized void add(AppendId appendId) {
            appends.put(appendId, Boolean.TRUE);
            if (appends.size() > capacity) {
                Iterator<AppendId> oldest = appends.keySet().iterator();
                oldest.next();
                oldest.remove();
            }
        }

        // containsKey rather than get, so asking about an append does not count as using it. A suppression can be
        // reported while the replay is still reading its history, and a question about one append would otherwise
        // make another the oldest and have it forgotten while a copy of its events can still be suppressed.
        private synchronized boolean contains(AppendId appendId) {
            return appends.containsKey(appendId);
        }
    }

    // Matches the handover's default replay cache, which holds one entry per event rather than per append, so at that
    // default no append is forgotten while a live copy of one of its events can still be suppressed.
    private static final int MAX_APPLIED_BY_REPLAY = CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE;

    private final AtomicReference<@Nullable Catchup> catchup = new AtomicReference<>();
    // The catch-up whose clear and buffer drop have already been done. Read and written only under clearLock, which
    // is what lets the signals stay off that lock: they announce, and the next locked call reacts.
    private @Nullable Object reactedTo = null;
    // The appends the view applied that aren't written yet, in the order they were applied, because the clear was
    // still owed or a write failed. Recording one while a clear is owed would only give the clear something more to
    // delete, and after a failed write a delivery adds to this rather than calling a store that just failed. A delivery
    // writes them in order up to its own, one store call per lock hold, and the poll writes the rest one at a time in
    // order. The next catch-up drops them, since it rebuilds the read model they describe.
    //
    // Bounded, because a store that stays down has no other limit and this lives in the application's heap. An
    // append dropped from here is never recorded, so a wait for it times out, the answer it gets for a record the
    // store has expired.
    private final LinkedHashSet<AppendId> notWritten = new LinkedHashSet<>();
    private boolean notWrittenOverflowLogged = false;
    // Set when a write failed, so a delivery adds to notWritten without writing and only the poll retries, instead of
    // every delivered event making its own store call while the store is down.
    private boolean writeFailed = false;
    private boolean writeFailureLogged = false;

    // One append id per append, so a reconciliation of a hundred thousand events costs far fewer entries than that.
    // The number of recorded appends the in-memory store keeps per projection, so the appends dropped from here are
    // ones that store would have evicted anyway.
    static final int MAX_NOT_WRITTEN = AppliedAppendStore.DEFAULT_IN_MEMORY_MAX_RECORDED_APPENDS_PER_PROJECTION;

    public AppliedAppendRecording(String projectionId, AppliedAppendStore store) {
        this.projectionId = requireNonNull(projectionId, "projectionId cannot be null");
        this.store = requireNonNull(store, "store cannot be null");
    }

    /**
     * Answers whether {@link #recordIfReady(EventMetadata)} is certain to make no {@link AppliedAppendStore} call
     * for {@code metadata} right now, so a caller that would otherwise hop to a blocking-safe thread only to call
     * it can skip that hop instead. Runs the exact same decision {@link #recordIfReady(EventMetadata)} makes, under
     * the same {@code clearLock}, so its answer is that decision rather than a guess at it built from unsynchronized
     * reads of {@link #catchup}, {@link #pendingClear} and {@link #lastRecorded} a catch-up could interleave with,
     * skipping an append whose store record that catch-up had already made stale.
     * <p>
     * {@link #catchupStarted(Object)} and {@link #historyRead(Object)} still never take {@code clearLock}, on
     * purpose, so a catch-up can be announced while this method holds the lock and is partway through deciding,
     * before {@link #reactToAnyNewCatchupAndReturnWhatItSaw()} or anything else here ever sees it. Every path that
     * would otherwise answer {@code true} re-reads {@link #catchup} once more immediately before returning and
     * compares it by identity to what {@link #reactToAnyNewCatchupAndReturnWhatItSaw()} saw, so a catch-up landing
     * mid-decision is caught rather than silently believed. Answering {@code false} instead costs nothing beyond a
     * hop {@link #recordIfReady(EventMetadata)} would also have made a decision on, never a lost record.
     * <p>
     * Safe to call from any thread, including one that must never block, because it only ever
     * {@link ReentrantLock#tryLock()}s {@code clearLock} rather than waiting for it, answering {@code false} at
     * once when the lock is already held. Any of {@link #recordIfReady(EventMetadata)}, {@link #retryPendingClear()},
     * {@link #pollForClear()} or a concurrent call to this method itself can be the one holding it, for as long as
     * that call's own locked section takes, whether or not it happens to be in the middle of a real
     * {@link AppliedAppendStore#clear(String)} or {@link AppliedAppendStore#recordApplied(String, AppendId)} call
     * right then. Waiting for it here would block whatever thread called this method for exactly as long, so it
     * answers {@code false} instead.
     */
    public boolean cannotPossiblyRecord(EventMetadata metadata) {
        requireNonNull(metadata, "metadata cannot be null");
        if (!clearLock.tryLock()) {
            return false;
        }
        try {
            Catchup seen = reactToAnyNewCatchupAndReturnWhatItSaw();
            boolean wouldSkip;
            if (seen != null && seen.readingHistory()) {
                wouldSkip = !pendingClear && !seen.pastGivenUp();
            } else if (pendingClear || !notWritten.isEmpty()) {
                wouldSkip = false;
            } else {
                AppendId appendId;
                try {
                    appendId = AppendId.from(metadata).orElse(null);
                } catch (IllegalArgumentException e) {
                    appendId = null;
                }
                wouldSkip = appendId == null || appendId.equals(lastRecorded);
            }
            return wouldSkip && catchup.get() == seen;
        } finally {
            clearLock.unlock();
        }
    }

    /**
     * Records {@code metadata}'s append id if the projection is ready to record right now, atomically with a
     * concurrent clear, so a write already about to happen when a clear runs can never land after it and reinstate
     * what the clear just removed. Not recording is never an error.
     * <p>
     * What happens depends on what the model last said. Between {@link #catchupStarted(Object)} and
     * {@link #historyRead(Object)} nothing is recorded, and the clear a catch-up implies is attempted once rather
     * than once per delivery. After that boundary, and when no catch-up is running at all, the append is recorded,
     * because a catch-up delivering events written since it started is the only delivery some of them get.
     * <p>
     * The one exception during the history is {@link #givenUpEventReached(Object)}. From there on each append is
     * recorded as the replay applies it, once the clear the catch-up owes has succeeded.
     * <p>
     * Never throws for a failed store call. An append that can't be written yet is kept in memory, in the order it was
     * applied, and {@link #pollForClear()} writes it. That's an append applied while the clear is still owed, since
     * writing it then would only give the clear something more to delete, and every append applied from a failed
     * write on, since a delivery makes no store call for them until the poll has written one. Once the store answers, a
     * delivery that returns has written its own append, behind any older ones that were kept, in the order they were
     * applied. It takes the lock afresh for each write, so a poll tick waits for at most one of them and no call holds
     * the lock across more than one store call. Up to
     * {@value #MAX_NOT_WRITTEN} appends are kept, and past that the oldest are dropped with a warning. A new catch-up
     * drops them all. An append with no identifier (it predates this feature, or arrived through a push feed whose
     * producer supplied none), a malformed one, or a repeat of the one just recorded for this instance, is skipped
     * quietly in every phase.
     * <p>
     * May block on {@link AppliedAppendStore#clear(String)} or {@link AppliedAppendStore#recordApplied}, so a
     * reactive caller must already be off the event loop.
     */
    public void recordIfReady(EventMetadata metadata) {
        requireNonNull(metadata, "metadata cannot be null");
        AppendId waiting = recordOrKeep(metadata);
        // Each pass takes the lock afresh and writes one append, so a poll tick waiting for the lock gets it between
        // two of this delivery's writes instead of waiting for all of them.
        while (waiting != null && writeOldestNotWrittenUnlessOwnIsGone(waiting)) {
            // keeps writing
        }
    }

    // The first locked section of a delivery. Answers the append this delivery still has to see written, or null when
    // it has none or already has nothing left to wait for.
    private @Nullable AppendId recordOrKeep(EventMetadata metadata) {
        clearLock.lock();
        try {
            Catchup seen = reactToAnyNewCatchupAndReturnWhatItSaw();
            if (seen != null && seen.readingHistory()) {
                // The clear this catch-up owes, and nothing else. A history of N events clears once rather than
                // running N deleteMany calls, because a clear that succeeds is no longer owed.
                if (pendingClear) {
                    attemptClear();
                }
                if (!seen.pastGivenUp()) {
                    return null;
                }
            } else if (pendingClear) {
                attemptClear();
            }
            AppendId own = keep(metadata);
            writeNotWrittenOnDelivery();
            return own != null && notWritten.contains(own) ? own : null;
        } finally {
            clearLock.unlock();
        }
    }

    // Writes the next oldest kept append, behind the lock a poll tick may be waiting for, and answers whether the
    // delivery's own append is still kept after it and more is to be done. Stops at once when a clear is owed, a write
    // has failed, or a catch-up moved on and dropped what was kept, since none of those is a delivery's to retry.
    private boolean writeOldestNotWrittenUnlessOwnIsGone(AppendId own) {
        clearLock.lock();
        try {
            reactToAnyNewCatchupAndReturnWhatItSaw();
            if (pendingClear || writeFailed || !notWritten.contains(own)) {
                return false;
            }
            writeOldestNotWritten();
            return !writeFailed && notWritten.contains(own);
        } finally {
            clearLock.unlock();
        }
    }

    /**
     * Picks up whatever the signals announced since the last locked call, and answers whether the history is still
     * being read. A catch-up not yet reacted to owes a clear and invalidates what a previous one was holding, which
     * is done here rather than in {@link #catchupStarted(Object)} so that call never waits for this lock.
     * <p>
     * Assumes clearLock is already held by the caller.
     */
    private boolean reactToAnyNewCatchup() {
        Catchup current = reactToAnyNewCatchupAndReturnWhatItSaw();
        return current != null && current.readingHistory();
    }

    // Same as reactToAnyNewCatchup(), returning the Catchup it read rather than only whether its history is
    // still being read, so a caller can later confirm nothing this class does without the lock, catchupStarted or
    // historyRead, moved catchup on since. Assumes clearLock is already held by the caller.
    private @Nullable Catchup reactToAnyNewCatchupAndReturnWhatItSaw() {
        Catchup current = catchup.get();
        if (current == null) {
            return null;
        }
        if (current.episode() != reactedTo) {
            reactedTo = current.episode();
            pendingClear = true;
            // The store still holds what the last record wrote until the clear succeeds, and that clear can fail. An
            // append applied meanwhile has to be kept even when it is that one, since the clear deletes it afterwards.
            lastRecorded = null;
            // What a previous catch-up was holding describes a read model this one is rebuilding.
            notWritten.clear();
            notWrittenOverflowLogged = false;
            writeFailed = false;
            writeFailureLogged = false;
        }
        return current;
    }

    // Assumes clearLock is already held by the caller. Kept first and written after, so the writes keep the order the
    // appends were applied in, behind any append that is still waiting.
    // Answers the append that now waits to be written, or null when there is none to wait for.
    private @Nullable AppendId keep(EventMetadata metadata) {
        AppendId appendId;
        try {
            appendId = AppendId.from(metadata).orElse(null);
        } catch (IllegalArgumentException e) {
            log.debug("Projection '{}' handled an event whose appendid extension is not a valid UUID, skipping recording for it.", projectionId, e);
            return null;
        }
        if (appendId == null) {
            log.debug("Projection '{}' handled an event with no appendid extension, skipping recording for it. Either the event " +
                    "predates this feature, or it arrived on a path that never stamped one (a push feed whose producer supplied " +
                    "no appendid, or a metadata-less fold).", projectionId);
            return null;
        }
        if (appendId.equals(lastRecorded)) {
            return null;
        }
        if (!notWritten.add(appendId) || notWritten.size() <= MAX_NOT_WRITTEN) {
            return appendId;
        }
        Iterator<AppendId> oldest = notWritten.iterator();
        oldest.next();
        oldest.remove();
        if (notWrittenOverflowLogged) {
            log.debug("Projection '{}' dropped the oldest of the {} appends it applied and hasn't recorded yet.", projectionId, MAX_NOT_WRITTEN);
        } else {
            log.warn("Projection '{}' has {} appends it applied and hasn't recorded yet, because its applied-append store keeps failing, so the oldest are being dropped. A wait for a dropped append times out.", projectionId, MAX_NOT_WRITTEN);
            notWrittenOverflowLogged = true;
        }
        return appendId;
    }

    // Assumes clearLock is already held by the caller. Makes no store call once a write failed, so a delivery never
    // waits on a store that just failed, and the poll is the one that retries. Writes at most the oldest kept append,
    // and recordIfReady writes the rest up to its own one at a time, so no call holds the lock across more than one.
    private void writeNotWrittenOnDelivery() {
        if (!writeFailed) {
            writeOldestNotWritten();
        }
    }

    // Assumes clearLock is already held by the caller. Writes the oldest kept append, which keeps the order they were
    // applied in, and removes it once it's written. Makes at most one store call, so the lock is never held across more
    // than one. Logs a failure rather than throwing it, so neither a delivery nor a poll tick fails for it, and keeps
    // the failed append and the rest for the next call. Answers whether a write succeeded and more appends wait.
    private boolean writeOldestNotWritten() {
        if (pendingClear) {
            return false;
        }
        Iterator<AppendId> waiting = notWritten.iterator();
        while (waiting.hasNext()) {
            AppendId appendId = waiting.next();
            if (appendId.equals(lastRecorded)) {
                waiting.remove();
                continue;
            }
            try {
                store.recordApplied(projectionId, appendId);
            } catch (Exception e) {
                // Exception rather than RuntimeException, for the reason attemptClear gives
                writeFailed = true;
                if (writeFailureLogged) {
                    log.debug("Projection '{}' still can't record the appends it applied.", projectionId, e);
                } else {
                    log.warn("Projection '{}' couldn't record an append it applied. It keeps that append and the ones applied after it, and its recording poll writes them once the store answers. A wait for one of them answers true once it's written.", projectionId, e);
                    writeFailureLogged = true;
                }
                return false;
            }
            lastRecorded = appendId;
            waiting.remove();
            writeFailed = false;
            writeFailureLogged = false;
            return !notWritten.isEmpty();
        }
        writeFailed = false;
        writeFailureLogged = false;
        return false;
    }

    /**
     * A catch-up has begun. Marks the clear it implies as owed, drops what a previous catch-up was still holding, and
     * suppresses recording until {@link #historyRead(Object)} for this same {@code episode}.
     * <p>
     * Deliberately performs no store call. It is sent before the catch-up delivers anything, from the thread that
     * registers the catch-up or, in the reactor {@code CatchupThenPushSubscriptionModel}, from the pipeline about to
     * start the replay, and blocking either on a store round trip would hold up the subscription itself. The clear
     * happens on the next call that can afford it, a delivery or a poll tick.
     */
    public void catchupStarted(Object episode) {
        requireNonNull(episode, "episode cannot be null");
        catchup.set(new Catchup(episode, true, new RecentAppends(MAX_APPLIED_BY_REPLAY), false));
    }

    /**
     * The history {@code episode} set out to read has been read, so what follows was written since it started and is
     * recorded. Ignored for any other catch-up, which is what stops one that has lost its subscription from moving
     * its replacement past a history the replacement has not read.
     * <p>
     * Performs no store call, for the same reason {@link #catchupStarted(Object)} does not.
     */
    public void historyRead(Object episode) {
        requireNonNull(episode, "episode cannot be null");
        Catchup current = catchup.get();
        if (current != null && current.episode() == episode && current.readingHistory()) {
            // Compared and swapped rather than written, so a catch-up that started while this call was in flight is
            // not moved past a history it has not read.
            catchup.compareAndSet(current, new Catchup(episode, false, current.appliedByReplay(), current.pastGivenUp()));
        }
    }

    /**
     * As {@link #historyRead(Object)}, for a history read that was stopped before it finished. Also forgets which
     * appends the replay applied, because a view that buffers during a replay discards that buffer when the replay
     * is stopped, so none of those appends is known to be in the read model.
     */
    public void historyAbandoned(Object episode) {
        requireNonNull(episode, "episode cannot be null");
        Catchup current = catchup.get();
        if (current != null && current.episode() == episode && current.readingHistory()) {
            catchup.compareAndSet(current, new Catchup(episode, false, new RecentAppends(MAX_APPLIED_BY_REPLAY), false));
        }
    }

    /**
     * The projection applied the event {@code metadata} describes. While a catch-up is reading its history, this
     * remembers the event's append, so {@link #appliedByReplay(EventMetadata)} can later tell a live copy of an event
     * the replay applied from one the replay only delivered. Performs no store call.
     */
    public void applied(EventMetadata metadata) {
        requireNonNull(metadata, "metadata cannot be null");
        Catchup current = catchup.get();
        if (current == null || !current.readingHistory()) {
            return;
        }
        AppendId appendId = appendIdOrNull(metadata);
        if (appendId != null) {
            current.appliedByReplay().add(appendId);
        }
    }

    /**
     * The history read of {@code episode} is about to deliver the first event the model gave up, so from here each
     * append is recorded as the replay applies it, through {@link #recordIfReady(EventMetadata)}, once the clear this
     * catch-up owes has succeeded. Ignored for any other catch-up and once the history is read. Performs no store
     * call.
     */
    public void givenUpEventReached(Object episode) {
        requireNonNull(episode, "episode cannot be null");
        Catchup current = catchup.get();
        if (current != null && current.episode() == episode && current.readingHistory() && !current.pastGivenUp()) {
            catchup.compareAndSet(current, new Catchup(episode, true, current.appliedByReplay(), true));
        }
    }

    /**
     * The history read of {@code episode} failed and is read again from the beginning. The new read records nothing
     * until it reaches the first given-up event again, since the events before it had a delivery of their own. Keeps
     * what the failed read applied and kept, since the view applied it. Ignored for any other catch-up and once the
     * history is read. Performs no store call.
     */
    public void historyReadRetried(Object episode) {
        requireNonNull(episode, "episode cannot be null");
        Catchup current = catchup.get();
        if (current != null && current.episode() == episode && current.readingHistory() && current.pastGivenUp()) {
            catchup.compareAndSet(current, new Catchup(episode, true, current.appliedByReplay(), false));
        }
    }

    /**
     * Whether the current catch-up's replay applied an event of the append {@code metadata} names. A live copy the
     * replay already delivered records its append only when this answers {@code true}, because a delivered event is
     * not necessarily an applied one, for example when {@code Projection.id} returns {@code null} for it.
     * <p>
     * Up to ten thousand appends are remembered per catch-up, and past that the oldest are forgotten, so a wait for
     * one of those times out rather than answering {@code true}. They are also forgotten when a new catch-up starts,
     * and by {@link #historyAbandoned(Object)}. Performs no store call.
     */
    public boolean appliedByReplay(EventMetadata metadata) {
        requireNonNull(metadata, "metadata cannot be null");
        Catchup current = catchup.get();
        AppendId appendId = appendIdOrNull(metadata);
        return current != null && appendId != null && current.appliedByReplay().contains(appendId);
    }

    private static @Nullable AppendId appendIdOrNull(EventMetadata metadata) {
        try {
            return AppendId.from(metadata).orElse(null);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * The one hook {@code AppliedAppendRecorder.retryPendingClear()} forwards to. Retries a clear already marked as
     * owed, and does nothing if none is. Lets a poll tick retry a clear a catch-up left failing, since a catch-up
     * having moved on is not the same as the clear it owed having succeeded.
     * <p>
     * Writes nothing that is waiting for that clear even when it succeeds here. {@link #pollForClear()} writes them,
     * and a delivery writes them up to its own unless a write has failed since.
     */
    public void retryPendingClear() {
        clearLock.lock();
        try {
            reactToAnyNewCatchup();
            if (pendingClear) {
                attemptClear();
            }
        } finally {
            clearLock.unlock();
        }
    }

    /**
     * What {@code AppliedAppendRecorder.pollForClear()} forwards to. Retries an owed clear, writes the appends kept
     * because the clear was owed or a write failed, in the order they were applied, and reports whether a clear is
     * still owed so the poll can pace on that.
     * <p>
     * This is what keeps a clear moving for a projection that has gone quiet. Without it, a clear that failed while
     * a catch-up ran would only be retried by the next delivery, and a projection that receives none would never
     * record again. It's also the only call that retries a failed write, since a delivery makes no store call for
     * the kept appends once one has failed. A failure is logged and not thrown.
     * <p>
     * Takes the lock once per store call and releases it between two, so a delivery waits for at most one call the poll
     * makes. After a write that succeeded it makes the next one at once, and after one that failed it stops.
     * <p>
     * Answers {@code false} while kept appends wait only on a failed write, so a store that keeps failing is retried
     * at the poll's slowest pace rather than its fastest.
     */
    public boolean pollForClear() {
        while (true) {
            clearLock.lock();
            try {
                reactToAnyNewCatchup();
                boolean again;
                if (pendingClear) {
                    attemptClear();
                    if (pendingClear) {
                        return true;
                    }
                    again = !notWritten.isEmpty();
                } else {
                    again = writeOldestNotWritten();
                }
                if (!again) {
                    // Not true for appends a failed write left behind, so a store that keeps failing is retried at the
                    // poll's slowest pace rather than its fastest
                    return pendingClear;
                }
            } finally {
                clearLock.unlock();
            }
            // Released between two store calls, so a delivery waits for at most one of them. The next call is made at
            // once after a success, and a failure ends the tick above.
        }
    }

    // Assumes clearLock is already held by the caller.
    private void attemptClear() {
        if (!pendingClear) {
            return;
        }
        try {
            store.clear(projectionId);
            pendingClear = false;
            lastRecorded = null;
            clearFailureLogged = false;
        } catch (Exception e) {
            // Exception rather than RuntimeException, because a store written in Kotlin can throw a checked exception
            // from clear() without declaring it, and one that got past here failed the delivery or the replay that
            // ran this instead of leaving recording off. An Error still propagates, rather than being logged once and
            // then swallowed on every later delivery.
            if (clearFailureLogged) {
                log.debug("Projection '{}' retried clearing its previously recorded appends and it is still failing. Recording stays off until a clear succeeds.", projectionId, e);
            } else {
                log.error("Projection '{}' observed a replay and could not clear its previously recorded appends. Recording stays off, and a wait for an append recorded before this replay may keep answering true about a read model this rebuild is discarding, until a clear succeeds.", projectionId, e);
                clearFailureLogged = true;
            }
        }
    }
}
