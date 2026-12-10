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
    // one has to start from nothing. And, once the history read reached the first event the model gave up, the
    // appends applied from there, which are written once the history is read.
    private record Catchup(Object episode, boolean readingHistory, RecentAppends appliedByReplay,
                           @Nullable AppendsSinceGivenUp sinceGivenUp) {
    }

    // The appends applied since the history read reached the first given-up event, in the order they were applied.
    // Bounded like appliedByReplay, and past that the oldest are forgotten, since a wait is more likely for an append
    // written recently.
    private static final class AppendsSinceGivenUp {
        private final LinkedHashSet<AppendId> appends = new LinkedHashSet<>();
        private boolean overflowed = false;

        private synchronized void add(AppendId appendId) {
            if (appends.contains(appendId)) {
                return;
            }
            if (appends.size() >= MAX_APPLIED_BY_REPLAY) {
                Iterator<AppendId> oldest = appends.iterator();
                oldest.next();
                oldest.remove();
                overflowed = true;
            }
            appends.add(appendId);
        }

        private synchronized List<AppendId> all() {
            return List.copyOf(appends);
        }

        private synchronized boolean overflowed() {
            return overflowed;
        }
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
    // Appends handled during a reconciliation while a clear was owed. Recording them then would be pointless, since
    // the pending clear deletes every record for this projection, so they wait here and are written once it lands.
    // Bounded because a reconciliation under a clear that keeps failing has no other limit, and an append evicted
    // from here is never recorded, unlike an id evicted from a delivery dedup cache.
    private final LinkedHashSet<AppendId> awaitingClear = new LinkedHashSet<>();
    private boolean awaitingClearOverflowLogged = false;
    // The appends a catch-up kept from the first given-up event on, once its history is read, until each is written.
    // When a write fails, the rest stay here for the next delivery or poll to write. Holds only what one catch-up
    // kept, and the next catch-up drops it, since it rebuilds the read model these appends describe.
    private final LinkedHashSet<AppendId> givenUpNotWritten = new LinkedHashSet<>();

    // Holds one append id per append, so a reconciliation of a hundred thousand events costs far fewer entries than
    // that. Chosen to be large enough that reaching it means a clear has been failing for a long time.
    private static final int MAX_AWAITING_CLEAR = 1000;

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
            } else if (pendingClear || !awaitingClear.isEmpty() || !givenUpNotWritten.isEmpty()) {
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
     * recording it any earlier would only give the pending clear something more to delete. Up to a thousand such
     * appends wait, and past that the oldest are dropped with a warning. An append with no identifier (it predates
     * this feature, or arrived through a push feed whose producer supplied none), a malformed one, or a repeat of the
     * one just recorded for this instance, is skipped quietly in every phase.
     * <p>
     * May block on {@link AppliedAppendStore#clear(String)} or {@link AppliedAppendStore#recordApplied}, so a
     * reactive caller must already be off the event loop.
     */
    public void recordIfReady(EventMetadata metadata) {
        requireNonNull(metadata, "metadata cannot be null");
        clearLock.lock();
        try {
            if (reactToAnyNewCatchup()) {
                // The clear this catch-up owes, and nothing else. A history of N events clears once rather than
                // running N deleteMany calls, because a clear that succeeds is no longer owed.
                if (pendingClear) {
                    attemptClear();
                }
                return;
            }
            if (pendingClear) {
                attemptClear();
            }
            flushAwaitingClear();
            writeGivenUpNotWritten();
            if (pendingClear) {
                bufferUntilClear(metadata);
                return;
            }
            doRecord(metadata);
        } finally {
            clearLock.unlock();
        }
    }

    /**
     * Writes what the pending clear held back, gated on the buffer rather than on whichever call happened to run the
     * clear that succeeded. A clear can succeed inside the history branch of a poll tick, which flushes nothing, and
     * a flush placed inside a {@code pendingClear} guard would then never run again because no clear is owed any
     * more. Runs under the same lock acquisition as the delivery it precedes, so nothing interleaves between the
     * clear and these writes.
     */
    private void flushAwaitingClear() {
        if (pendingClear || awaitingClear.isEmpty()) {
            return;
        }
        for (AppendId appendId : awaitingClear) {
            store.recordApplied(projectionId, appendId);
            lastRecorded = appendId;
        }
        dropAwaitingClear();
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
            // What a previous catch-up was holding describes a read model this one is rebuilding.
            dropAwaitingClear();
            givenUpNotWritten.clear();
        }
        return current;
    }

    // Assumes clearLock is already held by the caller.
    private void dropAwaitingClear() {
        awaitingClear.clear();
        awaitingClearOverflowLogged = false;
    }

    // Assumes clearLock is already held by the caller. Only reached when a clear is owed and the history is not
    // being read, so what is held here is always an append this projection applied and would otherwise lose: the
    // pending clear would delete it if it were written now, and nothing would write it again afterwards.
    private void bufferUntilClear(EventMetadata metadata) {
        AppendId appendId;
        try {
            appendId = AppendId.from(metadata).orElse(null);
        } catch (IllegalArgumentException e) {
            return;
        }
        if (appendId == null || awaitingClear.contains(appendId)) {
            return;
        }
        if (awaitingClear.size() >= MAX_AWAITING_CLEAR) {
            if (!awaitingClearOverflowLogged) {
                log.warn("Projection '{}' has {} appends waiting for a clear that keeps failing, so the oldest are being dropped. A wait for a dropped append answers false until it times out.", projectionId, MAX_AWAITING_CLEAR);
                awaitingClearOverflowLogged = true;
            }
            Iterator<AppendId> oldest = awaitingClear.iterator();
            oldest.next();
            oldest.remove();
        }
        awaitingClear.add(appendId);
    }

    private void doRecord(EventMetadata metadata) {
        Optional<AppendId> appendId;
        try {
            appendId = AppendId.from(metadata);
        } catch (IllegalArgumentException e) {
            log.debug("Projection '{}' handled an event whose appendid extension is not a valid UUID, skipping recording for it.", projectionId, e);
            return;
        }
        if (appendId.isEmpty()) {
            log.debug("Projection '{}' handled an event with no appendid extension, skipping recording for it. Either the event " +
                    "predates this feature, or it arrived on a path that never stamped one (a push feed whose producer supplied " +
                    "no appendid, or a metadata-less fold).", projectionId);
            return;
        }
        record(appendId.get());
    }

    // Assumes clearLock is already held by the caller.
    private void record(AppendId appendId) {
        if (appendId.equals(lastRecorded)) {
            return;
        }
        store.recordApplied(projectionId, appendId);
        lastRecorded = appendId;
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
        catchup.set(new Catchup(episode, true, new RecentAppends(MAX_APPLIED_BY_REPLAY), null));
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
            catchup.compareAndSet(current, new Catchup(episode, false, current.appliedByReplay(), current.sinceGivenUp()));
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
            catchup.compareAndSet(current, new Catchup(episode, false, new RecentAppends(MAX_APPLIED_BY_REPLAY), null));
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
            AppendsSinceGivenUp sinceGivenUp = current.sinceGivenUp();
            if (sinceGivenUp != null) {
                sinceGivenUp.add(appendId);
            }
        }
    }

    /**
     * The history read of {@code episode} is about to deliver the first event the model gave up, so every append
     * {@link #applied(EventMetadata)} is told of from here is kept, and written by
     * {@link #recordAppliedSinceGivenUp(Object)} once the history is read. Ignored for any other catch-up and once the
     * history is read. A second call for the same history read starts again from nothing, since a model that replays
     * again under the same catch-up reaches the event again. Performs no store call.
     */
    public void givenUpEventReached(Object episode) {
        requireNonNull(episode, "episode cannot be null");
        Catchup current = catchup.get();
        if (current != null && current.episode() == episode && current.readingHistory()) {
            catchup.compareAndSet(current, new Catchup(episode, true, current.appliedByReplay(), new AppendsSinceGivenUp()));
        }
    }

    /**
     * Writes the appends kept since {@link #givenUpEventReached(Object)}, once {@link #historyRead(Object)} has been
     * sent for {@code episode}, and only once. Does nothing for any other catch-up, and nothing when none were kept, in
     * which case it takes no lock either. The writes follow the same rules as {@link #recordIfReady(EventMetadata)}
     * after the history, so while a clear is owed they wait for it.
     * <p>
     * May block on {@link AppliedAppendStore#clear(String)} or {@link AppliedAppendStore#recordApplied}, and a failure
     * escapes. The appends not written yet are kept, and {@link #recordIfReady(EventMetadata)} and
     * {@link #pollForClear()} write them, until a later catch-up starts.
     */
    public void recordAppliedSinceGivenUp(Object episode) {
        requireNonNull(episode, "episode cannot be null");
        if (!holdsAppendsSinceGivenUp(catchup.get(), episode)) {
            return;
        }
        clearLock.lock();
        try {
            Catchup current = reactToAnyNewCatchupAndReturnWhatItSaw();
            if (!holdsAppendsSinceGivenUp(current, episode)
                    || !catchup.compareAndSet(current, new Catchup(episode, false, current.appliedByReplay(), null))) {
                return;
            }
            AppendsSinceGivenUp sinceGivenUp = requireNonNull(current.sinceGivenUp());
            if (sinceGivenUp.overflowed()) {
                log.warn("Projection '{}' applied more than {} appends after the first event its subscription gave up while stopped or paused, so the oldest of them are not recorded. A wait for one of those answers false until it times out.", projectionId, MAX_APPLIED_BY_REPLAY);
            }
            givenUpNotWritten.addAll(sinceGivenUp.all());
            if (pendingClear) {
                attemptClear();
            }
            flushAwaitingClear();
            writeGivenUpNotWritten();
        } finally {
            clearLock.unlock();
        }
    }

    // Assumes clearLock is already held by the caller. Removes each append once it's written, so after a failure the
    // failed one and the rest stay for the next call.
    private void writeGivenUpNotWritten() {
        if (pendingClear) {
            return;
        }
        Iterator<AppendId> notWritten = givenUpNotWritten.iterator();
        while (notWritten.hasNext()) {
            record(notWritten.next());
            notWritten.remove();
        }
    }

    private static boolean holdsAppendsSinceGivenUp(@Nullable Catchup current, Object episode) {
        return current != null && current.episode() == episode && !current.readingHistory() && current.sinceGivenUp() != null;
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
     * waiting for it, and report whether one is still owed so the poll can pace on that.
     * <p>
     * This is what keeps a clear moving for a projection that has gone quiet. Without it, a clear that failed while
     * a catch-up ran would only be retried by the next delivery, and a projection that receives none would never
     * record again.
     * <p>
     * It also writes the appends {@link #recordAppliedSinceGivenUp(Object)} couldn't write, and answers
     * {@code true} while some are still not written. A failure to write them is logged at debug and not thrown.
     */
    public boolean pollForClear() {
        clearLock.lock();
        try {
            reactToAnyNewCatchup();
            if (pendingClear) {
                attemptClear();
            }
            // Nothing is ever waiting while the history is being read, since a catch-up start drops what the
            // previous one held and a delivery during the history read buffers nothing.
            flushAwaitingClear();
            try {
                writeGivenUpNotWritten();
            } catch (Exception e) {
                log.debug("Projection '{}' could not record the appends it applied since the first event its subscription gave up, and tries again on the next poll.", projectionId, e);
            }
            return pendingClear || !givenUpNotWritten.isEmpty();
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
