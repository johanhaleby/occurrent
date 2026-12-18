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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.Optional;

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
    private final ReentrantLock clearLock = new ReentrantLock();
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
    // one has to start from nothing.
    private record Catchup(Object episode, boolean readingHistory, RecentAppends appliedByReplay) {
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
    // Appends the projection applied and has not written yet, for one of two reasons. One was handled during a
    // reconciliation while a clear was owed, and recording it then would be pointless, since the pending clear deletes
    // every record for this projection. The other is an append whose recordApplied threw, which nothing else would
    // write again when it was the last event of its append and no caller offers that event again (#1603). Both are
    // written by the next locked call that owes no clear, a poll tick included.
    // Bounded because a store that keeps failing has no other limit, and an append evicted from here is never
    // recorded, unlike an id evicted from a delivery dedup cache.
    private final LinkedHashSet<AppendId> awaitingWrite = new LinkedHashSet<>();
    private boolean awaitingWriteOverflowLogged = false;
    // As clearFailureLogged, for a poll tick that could not write what waits.
    private boolean writeFailureLogged = false;

    // Holds one append id per append, so a reconciliation of a hundred thousand events costs far fewer entries than
    // that. Chosen to be large enough that reaching it means the store has been failing for a long time.
    private static final int MAX_AWAITING_WRITE = 1000;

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
                wouldSkip = !pendingClear;
            } else if (pendingClear || !awaitingWrite.isEmpty()) {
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
     * An append handled during a reconciliation while a clear is still owed waits until that clear lands, since
     * recording it any earlier would only give the pending clear something more to delete. An append whose
     * {@link AppliedAppendStore#recordApplied} throws waits too, and this call still throws, so a caller that can offer
     * the event again does. The next call here, or the next {@link #pollForClear()}, writes what waits, and this call
     * logs rather than throws when one of those earlier writes fails, so it throws only for its own append. Up to a
     * thousand appends wait. Past that, an append other than this call's own whose write the store refused during this
     * call is dropped with a warning. While a clear is owed, which means the store refused the clear this call
     * attempted, the oldest appends other than this call's own are dropped instead, since the clear would delete them
     * if they were written. A store call that throws an {@link Error} propagates it and can leave a thousand and one
     * appends waiting, and the next delivery then drops the oldest before it adds its own. So at most a thousand wait
     * after every drain or admission that ends without an Error. {@link #cannotPossiblyRecord(EventMetadata)} and
     * {@link #retryPendingClear()} neither drain nor admit, so they can return with the thousand and first still waiting
     * until the next drain or admission. This call throws an
     * Exception only when its own append's write threw, so it does not throw while a clear
     * is owed or while the history is being read. An append with no identifier (it
     * predates this feature, or arrived through a push feed whose producer supplied none), a malformed one, or a repeat
     * of the one just recorded for this instance, is skipped quietly in every phase.
     * <p>
     * May block on {@link AppliedAppendStore#clear(String)} or {@link AppliedAppendStore#recordApplied}, so a
     * reactive caller must already be off the event loop.
     */
    public void recordIfReady(EventMetadata metadata) {
        requireNonNull(metadata, "metadata cannot be null");
        clearLock.lock();
        try {
            Catchup seen = reactToAnyNewCatchupAndReturnWhatItSaw();
            if (seen != null && seen.readingHistory()) {
                // The clear this catch-up owes, and nothing else. A history of N events clears once rather than
                // running N deleteMany calls, because a clear that succeeds is no longer owed.
                if (pendingClear) {
                    attemptClear();
                }
                return;
            }
            // Held before any store call, so whatever that call does, a throw included, this append is either
            // written or still waiting afterwards.
            AppendId own = appendIdToRecord(metadata);
            if (own != null && !own.equals(lastRecorded)) {
                makeRoomForOneMore(own);
                awaitingWrite.add(own);
            } else {
                own = null;
            }
            if (pendingClear) {
                attemptClear();
            }
            Exception ownFailure = writeAwaiting(own, seen);
            if (ownFailure != null) {
                if (catchup.get() != seen) {
                    // A catch-up started while the write was in flight, and its clear deletes what this append
                    // would have recorded, so its caller has nothing left to retry
                    log.debug("Projection '{}' could not record an append while a catch-up started, and that catch-up rebuilds it.", projectionId, ownFailure);
                    return;
                }
                throw AppliedAppendRecording.<RuntimeException>sneakyThrow(ownFailure);
            }
        } finally {
            clearLock.unlock();
        }
    }

    /**
     * Writes what waits, in no order a caller can rely on, gated on the buffer rather than on whichever call happened
     * to run the clear that succeeded. A clear can succeed inside the history branch of a poll tick, which writes
     * nothing, and a write placed inside a {@code pendingClear} guard would then never run again because no clear is
     * owed any more. Runs under the same lock acquisition as the delivery it precedes, so nothing interleaves between
     * the clear and these writes.
     * <p>
     * {@link #catchupStarted(Object)} takes no lock, so a catch-up can start while a write here is in flight. Before
     * each store call this checks that the catch-up is still the one {@code seen}, and stops when it is not. What it did
     * not write is dropped by the next locked call, which reacts to that catch-up. The one write already past that
     * check when the catch-up starts still runs, during the new history read. When it returns, the store holds a
     * receipt for the read model the catch-up is rebuilding until the clear that catch-up owes deletes it, so a
     * {@code waitUntilApplied} in between can answer {@code true} before the rebuilt read model has applied that append.
     * Any single write in flight when a catch-up starts does the same, since {@link #catchupStarted(Object)} waits for
     * none, and that was already so before this buffer existed. Nothing in Occurrent reads receipts to decide what a
     * replay applies, so a replay never skips an append because of one.
     * <p>
     * This is the only place that writes an append or drops one for the cap, and it removes an append only after the
     * store call about it has finished. A write that returned removes it. A write that threw an Exception moves it to
     * the back, or drops it while the buffer is over the cap, so only an append the store refused in this call is ever
     * dropped. An Error propagates from the store call that threw it, and nothing changes after that call.
     * <p>
     * {@code own} is tried last, and its Exception ends the call. Before it, after the first refusal, only the appends
     * needed to bring the buffer back under the cap are tried, so a store that is down costs at most two failed writes
     * per call when the buffer is not over the cap. {@code own} is never
     * dropped, because a caller that gets its failure thrown is owed the chance to see it written later. While a clear
     * is owed nothing is written, since the clear would delete it, and the clear this call just attempted and the
     * store refused stands in for the refusal, so the oldest appends other than {@code own} are dropped to the cap.
     * <p>
     * Assumes clearLock is already held by the caller.
     *
     * @param own  the append of the delivery calling this, which is in the buffer, or {@code null} for a poll
     * @param seen the catch-up the caller's locked call reacted to, or {@code null} when there was none
     * @return the exception of {@code own}'s write when it threw, or {@code null} when {@code own} was not refused.
     * A failure of another append is logged here instead.
     */
    private @Nullable Exception writeAwaiting(@Nullable AppendId own, @Nullable Catchup seen) {
        if (pendingClear) {
            dropOverCap(own);
            return null;
        }
        Exception ownFailure = null;
        Exception otherFailure = null;
        // own last, so the work that brings the buffer back under the cap is done before it, and its Exception ends
        // the drain rather than being followed by a store call whose Error would hide it
        List<AppendId> order = new ArrayList<>(awaitingWrite);
        if (own != null && order.remove(own)) {
            order.add(own);
        }
        for (AppendId appendId : order) {
            if (catchup.get() != seen) {
                // That catch-up drops what waits anyway, so this only keeps the bound
                dropOverCap(own);
                break;
            }
            boolean overCap = awaitingWrite.size() > MAX_AWAITING_WRITE;
            boolean refusedAlready = ownFailure != null || otherFailure != null;
            if (refusedAlready && !overCap && !appendId.equals(own)) {
                continue;
            }
            try {
                store.recordApplied(projectionId, appendId);
            } catch (Exception e) {
                // Exception rather than RuntimeException for the reason attemptClear gives
                if (appendId.equals(own)) {
                    ownFailure = e;
                    break;
                }
                if (otherFailure == null) {
                    otherFailure = e;
                }
                awaitingWrite.remove(appendId);
                if (awaitingWrite.size() >= MAX_AWAITING_WRITE) {
                    warnDropped();
                } else {
                    awaitingWrite.add(appendId);
                }
                continue;
            }
            awaitingWrite.remove(appendId);
            lastRecorded = appendId;
        }
        if (otherFailure != null) {
            logWriteFailure(otherFailure);
        }
        if (awaitingWrite.isEmpty()) {
            awaitingWriteOverflowLogged = false;
            writeFailureLogged = false;
        }
        return ownFailure;
    }

    // Assumes clearLock is already held by the caller. Only called while a clear is owed and after this call attempted
    // it, or once a catch-up started during this call, so every append it drops is one that clear deletes anyway.
    private void dropOverCap(@Nullable AppendId own) {
        Iterator<AppendId> oldest = awaitingWrite.iterator();
        while (awaitingWrite.size() > MAX_AWAITING_WRITE && oldest.hasNext()) {
            if (!oldest.next().equals(own)) {
                oldest.remove();
                warnDropped();
            }
        }
    }

    // Assumes clearLock is already held by the caller. A call that ended on an Error can leave the buffer one over the
    // cap, since the Error left no refused append to drop. Dropping the oldest here, before this append is added, keeps
    // the buffer at no more than one over the cap whatever the store throws next.
    private void makeRoomForOneMore(AppendId own) {
        if (awaitingWrite.contains(own)) {
            return;
        }
        Iterator<AppendId> oldest = awaitingWrite.iterator();
        while (awaitingWrite.size() > MAX_AWAITING_WRITE && oldest.hasNext()) {
            oldest.next();
            oldest.remove();
            warnDropped();
        }
    }

    // Assumes clearLock is already held by the caller.
    private void warnDropped() {
        if (!awaitingWriteOverflowLogged) {
            log.warn("Projection '{}' has {} appends waiting to be recorded while its applied-append store keeps failing, so the oldest are being dropped. A wait for a dropped append answers false until it times out.", projectionId, MAX_AWAITING_WRITE);
            awaitingWriteOverflowLogged = true;
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> T sneakyThrow(Throwable t) throws T {
        throw (T) t;
    }

    // Assumes clearLock is already held by the caller.
    private void logWriteFailure(Exception e) {
        if (writeFailureLogged) {
            log.debug("Projection '{}' retried recording {} appends it applied and it is still failing.", projectionId, awaitingWrite.size(), e);
        } else {
            log.error("Projection '{}' could not record {} appends it applied. A wait for one of them times out unless a later poll or delivery records it first.", projectionId, awaitingWrite.size(), e);
            writeFailureLogged = true;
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
            // The append last recorded is one the owed clear deletes, so a delivery of it is held again rather than
            // skipped as a repeat.
            lastRecorded = null;
            // What a previous catch-up was holding describes a read model this one is rebuilding.
            dropAwaitingWrite();
        }
        return current;
    }

    // Assumes clearLock is already held by the caller.
    private void dropAwaitingWrite() {
        awaitingWrite.clear();
        awaitingWriteOverflowLogged = false;
    }

    private @Nullable AppendId appendIdToRecord(EventMetadata metadata) {
        Optional<AppendId> appendId;
        try {
            appendId = AppendId.from(metadata);
        } catch (IllegalArgumentException e) {
            log.debug("Projection '{}' handled an event whose appendid extension is not a valid UUID, skipping recording for it.", projectionId, e);
            return null;
        }
        if (appendId.isEmpty()) {
            log.debug("Projection '{}' handled an event with no appendid extension, skipping recording for it. Either the event " +
                    "predates this feature, or it arrived on a path that never stamped one (a push feed whose producer supplied " +
                    "no appendid, or a metadata-less fold).", projectionId);
            return null;
        }
        return appendId.get();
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
        catchup.set(new Catchup(episode, true, new RecentAppends(MAX_APPLIED_BY_REPLAY)));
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
            catchup.compareAndSet(current, new Catchup(episode, false, current.appliedByReplay()));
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
            catchup.compareAndSet(current, new Catchup(episode, false, new RecentAppends(MAX_APPLIED_BY_REPLAY)));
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
     * Writes nothing that is waiting for that clear even when it succeeds here. This hook is not told which catch-up
     * the projection is in, so it cannot tell a wait that belongs to the current one from a wait a lost signal left
     * behind. {@link #recordIfReady(EventMetadata)} and {@link #pollForClear()} both know, and write them.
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
     * The one hook {@code AppliedAppendRecorder.pollForClear()} forwards to: retry an owed clear, write whatever was
     * waiting for it or for a write that threw, and report whether either is still owed so the poll can pace on that.
     * <p>
     * This is what keeps a clear moving for a projection that has gone quiet. Without it, a clear that failed while
     * a catch-up ran would only be retried by the next delivery, and a projection that receives none would never
     * record again. The same holds for an append whose write threw when it was the last event of its append and
     * nobody offers that event again, such as one a blocking catch-up held for a writer that did not wait (#1603).
     * <p>
     * A write that throws here is logged, at ERROR the first time and at DEBUG while it keeps failing, and answers
     * {@code true}, since the append is still waiting.
     */
    public boolean pollForClear() {
        clearLock.lock();
        try {
            Catchup seen = reactToAnyNewCatchupAndReturnWhatItSaw();
            if (pendingClear) {
                attemptClear();
            }
            // Nothing is ever waiting while the history is being read, since a catch-up start drops what the
            // previous one held and a delivery during the history read buffers nothing.
            writeAwaiting(null, seen);
            return pendingClear || !awaitingWrite.isEmpty();
        } finally {
            clearLock.unlock();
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
