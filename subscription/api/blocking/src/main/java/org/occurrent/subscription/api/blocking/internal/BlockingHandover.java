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

package org.occurrent.subscription.api.blocking.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.internal.BoundedIdCache;
import org.occurrent.subscription.internal.HandoverMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * The shared blocking catch-up-then-live coordination: register the live feed first (buffering), replay a source's
 * history in position order, drain the buffer and go live, then mark the catch-up complete. Extracted from (and
 * mirrors exactly) the blocking projection feed and the blocking push subscription model, which each supply their
 * own delivery, de-dup key, and {@link Source} of history and completion-marker.
 * <p>
 * {@code T} is the payload type, one for both phases. The caller decides what a payload carries, so where a replayed
 * payload has metadata a live one may not, that difference lives in the payload rather than in this engine's signature.
 * <p>
 * The supplied {@code deliver} is always invoked outside this engine's monitor: for the replay fold, for the buffer
 * drain, and for a live {@link #accept(Object)}. Only the dedup-key reservation that decides whether a given payload
 * is delivered at all happens under the lock. The dedup key function runs outside it as well, on the thread that feeds
 * a live payload as the payload arrives and on the replay's thread for a replayed one. This means a caller that feeds this engine from more than one thread
 * once it is live (a listener container with concurrency &gt; 1, say) gets genuinely concurrent {@code deliver} calls
 * rather than calls queued behind one global lock, so {@code deliver} must tolerate concurrent invocation and cannot
 * rely on this engine to serialize it (<a href="https://github.com/johanhaleby/occurrent/issues/588">#588</a>).
 * <p>
 * De-dup is two caches, not one. The replay records what it delivered in one, a live delivery records what it
 * delivered in the other, and every check reads both, so a payload is delivered once either way. What the two
 * caches decide is what happens to the copy that is not delivered. One the replay already delivered reaches
 * {@link Source#alreadyDeliveredByReplay(Object)}, because the replay ran inside the source's history phase and a
 * source that writes something down per delivery has written nothing down for it yet. One an earlier live delivery
 * already handled reaches nothing, because that delivery did all of it
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md">ADR 137</a>).
 * <p>
 * {@link #accept(Object)} reports a live payload handled only once {@code deliver} has applied it, or had already
 * applied it. One fed while a replay runs, or before one has started, waits in the buffer, and the call waits with it
 * until the drain applies it. One fed from inside the own code of any blocking handover while this handover is not
 * live is refused instead, since that code can be what this handover's catch-up waits for. A replay stopped before the handover went live, a failed catch-up or an interrupt ends the wait with an
 * exception, so a caller that acknowledges on return never acknowledges a payload that is only held in memory. A
 * replay stopped on a handover that was already live drains the buffer instead, and the wait ends normally.
 * {@link #acceptReportingDelivery(Object)} does not wait for the replay, and reports a buffered payload handled before
 * the drain applies it. It is for the write path of an in-memory store the replay reads, which its javadoc covers.
 * <p>
 * One drain runs at a time. It delivers the buffer in rounds, and the handover goes live only once a round finds the
 * buffer empty. A payload fed while the drain runs waits on the calling thread for the drain to end, so the buffer
 * empties however fast payloads come. One fed through {@link #acceptReportingDelivery(Object)} from inside the own
 * code of a blocking handover, a fold the drain runs among them, cannot wait for it and waits in the buffer behind
 * every payload the drain already took. So {@code deliver} sees the payloads held when the drain started in the
 * order they were fed, and ahead of every payload fed while it runs. Among those, one fed from inside a handover's
 * own code reaches {@code deliver} ahead of one that waited, even when the one that waited was fed first.
 * <p>
 * A handover that {@link CatchUpWanted#withdraw(Object)} closes admits no fold once that call has returned, in any
 * order of the withdrawal, a stop, a cancel, a live payload and a call to {@link #accept(Object)}, with two
 * exceptions. A replay that has asked {@link Source#keepReplaying()} for the last time and has not called
 * {@link Source#replayCompleted()} yet still has the view flush what it buffered, since {@code replayCompleted()}
 * reads no withdrawal. A payload fed before {@link CatchUpWanted#closesOnWithdrawal(Object, BlockingHandover)} has
 * tied this handover to its registration is admitted too, since the withdrawal has not reached the handover yet. A
 * fold admitted before the withdrawal may still finish, and the withdrawal waits for none. Every payload a caller
 * waits on in {@link #accept(Object)} is answered when the withdrawal runs, except one whose
 * {@link Source#alreadyDeliveredByReplay(Object)} call a drain has started. That drain answers it once the call
 * returns, and as refused when an interrupt ended the call, so the call runs once for that payload. The withdrawal
 * answers one as applied only when the replay applied its key and that replay's
 * {@link Source#replayCompleted()} has returned, and as not applied otherwise, so that call throws and the caller
 * offers it again.
 */
@NullMarked
public final class BlockingHandover<T, K> {

    /**
     * The replay side of a handover: whether the catch-up already ran, the position-ordered replay stream, and how to
     * record that the catch-up completed.
     */
    public interface Source<T> {
        /** Whether a prior catch-up already completed, so this one should skip straight to going live. */
        boolean isAlreadyCaughtUp();

        /** The history to replay, in position order, from the beginning. Closed by the engine after use. */
        Stream<T> replay();

        /**
         * Record that the catch-up completed. Called after the replay has been consumed and the live buffer has been
         * drained, so an implementation that reads "the current head" reads it <em>after</em> the replay, not before.
         * Called only once {@link #keepReplaying()} has answered {@code true} after the last replayed payload and
         * {@link #replayCompleted()} has returned. A stop or an interrupt that ends the drain after that still has it
         * called, since a replay-aware view can have written the history in {@link #replayCompleted()}, and the next
         * catch-up has to start after that history rather than fold it again. A drain that throws leaves it uncalled,
         * also when a stop that came after the catch-up was asked for has it end as stopped.
         */
        void markCaughtUp();

        /**
         * Whether the catch-up should keep going. The replay asks it once per payload before it is folded, and once
         * more after the last one. The drain after it asks it before each buffered payload it delivers, and once more
         * right before the handover goes live. A catch-up with nothing to replay
         * asks it in its drain the same way. Return {@code false} to stop one already in flight, because the model was
         * stopped or is shutting down, or because whatever identifies this attempt (a subscription id, say) has since
         * been reassigned to a different one. A catch-up called directly also asks it each time it wakes while it waits
         * for another catch-up or for a live delivery to end, and {@code false} ends that wait.
         * <p>
         * The last of those calls, and every call made while a catch-up waits, are made while this engine holds its
         * monitor, so no live payload can buffer between the answer and going live. It must not block and must not
         * call into this handover.
         * <p>
         * A stop is not a failure, so no failure is recorded, the handover stays usable and
         * {@link BlockingHandover#catchUp} returns {@code false}. A stop during the replay, up to the check after its
         * last payload, leaves {@link #markCaughtUp()} uncalled, so the next catch-up replays the whole history. A stop
         * noticed after {@link #replayCompleted()} has returned, in that call or in the drain after it, still has
         * {@link #markCaughtUp()} called, since a view can have written the history there.
         * <p>
         * What the stop does with the live payloads depends on where the handover stood when the catch-up started. One
         * that had not gone live delivers no further buffered payload and does not go live. Every payload a caller is
         * waiting on in {@link BlockingHandover#accept(Object)} is answered as not applied, so that call throws. Live
         * payloads arriving after the stop are not buffered, so {@link BlockingHandover#accept(Object)} throws for them
         * too and {@link BlockingHandover#acceptReportingDelivery(Object)} returns {@code false}. A payload
         * {@link BlockingHandover#acceptReportingDelivery(Object)} buffered before the stop and not yet delivered stays
         * in the buffer, in its place, for the next catch-up. One that was already live delivers the rest of what it
         * buffered and goes on delivering, see {@link BlockingHandover#catchUp}. The check after the last replayed
         * payload exists because the per-payload one only ever runs before a fold, never after the last one. An
         * attempt whose ownership lapses while that last fold is still running would otherwise reach
         * {@link #markCaughtUp()} for a history its current owner never actually folded.
         */
        default boolean keepReplaying() {
            return true;
        }

        /**
         * The replay is about to start delivering events. Called once, before {@link #replay()} is called, and only
         * when a replay actually runs (not on a restart that skips straight to
         * {@link #isAlreadyCaughtUp()}). The default does nothing, so a source with no replay-aware view pays nothing
         * for this hook (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0110-a-replay-tells-the-view-where-it-begins-and-ends.md">ADR 110</a>).
         * <p>
         * A catch-up that code run here asks for on another handover gets a thread of its own before {@link #replay()}
         * is called, so call a view's own callbacks here rather than in {@link #replay()}, where a store that stalls
         * before the history opens would hold that catch-up up.
         */
        default void replayStarted() {
        }

        /**
         * The replay finished folding every event. Called after the last {@link #replay()} item has been folded and
         * before the live buffer is drained, so anything a replay-aware view buffered is durable before a drained live
         * payload is folded and before {@link #markCaughtUp()} runs.
         */
        default void replayCompleted() {
        }

        /**
         * The replay was stopped before it finished, that is, {@link #keepReplaying()} returned {@code false}. Called
         * instead of {@link #replayCompleted()}, so anything buffered since {@link #replayStarted()} is discarded
         * rather than written, the same discard-on-stop contract {@link #keepReplaying()} documents. Must not throw.
         * <p>
         * Before this call the engine forgets every de-dup key the replay delivered, so a later live copy of one of
         * those payloads is delivered rather than suppressed. A source that wrote the payload through receives it
         * twice, which at-least-once delivery allows, and one that discarded it receives it again.
         * <p>
         * Also called after a {@link #replayStarted()} that threw, which can have got part way, so this has to work
         * whatever that call left behind.
         */
        default void replayAbandoned() {
        }

        /**
         * The history this catch-up was going to read has been read, and the live payloads buffered while it ran are
         * about to be delivered. Called immediately before every drain, including the one for a source that was
         * already caught up and replayed nothing, which is what makes it different from {@link #replayCompleted()}.
         * <p>
         * A buffered payload is delivered exactly once and never again, so a source that reports its own catch-up
         * phase has to stop calling this part of the work a replay before the drain rather than after it
         * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>,
         * decision 6). The default does nothing.
         */
        default void historyDone() {
        }

        /**
         * A live payload arrived whose de-dup key the replay already delivered, so this engine did not deliver it a
         * second time. Called once per such payload, outside this engine's monitor, on whichever thread fed the
         * payload, the drain thread for one that buffered during the replay and the caller's own thread for one
         * that arrived after the handover went live.
         * <p>
         * The replay delivered the payload, and it is delivered once either way, so nothing here should deliver it
         * again. This hook exists for a recording projection, which writes down the append a payload came from once
         * it has applied it. It writes nothing during the replay, which runs inside the history phase
         * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>,
         * decision 6), and the live copy is never delivered
         * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md">ADR 137</a>),
         * so without this call neither delivery writes the append down. Delivered is not applied, since a projection
         * can skip an event, so a source that records has to check that its replay applied an event of that append.
         * <p>
         * A payload the replay never delivered, one suppressed because an earlier live delivery already handled it,
         * does not come here. That earlier delivery ran everything a delivery runs, so there is nothing left owing.
         * <p>
         * Can be called again for a further copy of the same payload. The default does nothing.
         * <p>
         * A throw changes the answer for that payload alone. For one held during the replay, a caller waiting on it
         * in {@link BlockingHandover#accept(Object)} gets a {@link PreDispatchRefusalException} with the throw as its
         * cause, and offers it again. A throw for one fed through
         * {@link BlockingHandover#acceptReportingDelivery(Object)} is logged as a warning. Either way the drain
         * delivers the rest of what it held, and the catch-up goes on and records no failure. For a payload fed after
         * the handover went live, the throw reaches the call that fed it.
         *
         * @param payload The live payload that was not delivered.
         */
        default void alreadyDeliveredByReplay(T payload) {
        }
    }

    /**
     * Thrown by {@link #acceptReportingDelivery(Object)} and {@link #acceptIfLive(Object)} for a refusal decided
     * before any dispatch was attempted, a permanently failed catch-up, a full live buffer, or a {@code dedupId}
     * function that threw or returned {@code null} for the payload, none of them a delivery. Also
     * thrown to a caller waiting for the drain to apply its payload when the catch-up fails, when the caller is
     * interrupted, or when {@link Source#alreadyDeliveredByReplay(Object)} threw for a payload the replay applied, to
     * one that fed the payload from inside the own deliveries or callbacks of this or any other blocking handover
     * while this handover was not live, and by {@link #accept(Object)}
     * for every payload {@link #acceptReportingDelivery(Object)} would report {@code false} for. None of those
     * payloads was reported handled, so the caller offers it again.
     * Distinct from any other {@link IllegalStateException} either method can throw, in particular one a delivered
     * payload's own handler throws, so a caller that needs to tell those apart can catch this type specifically
     * instead of classifying every {@link IllegalStateException} alike. A handler can still let one of these escape
     * from a call it made itself, and {@link #refusedCallTo(BlockingHandover)} tells that apart from a refusal of the
     * caller's own call.
     */
    public static final class PreDispatchRefusalException extends IllegalStateException {
        private final BlockingHandover<?, ?> owner;
        // Set where it comes out of a handler call that a live accept or a drain ran, or out of an alreadyDeliveredByReplay call
        // that a live accept ran. Read further up the same thread's stack
        private boolean leftOwnCode;
        // Set on a refusal for a failure the owner had already decided, see refusedForDecidedFailure(..)
        private boolean forDecidedFailure;

        PreDispatchRefusalException(BlockingHandover<?, ?> owner, String message) {
            super(message);
            this.owner = owner;
        }

        PreDispatchRefusalException(BlockingHandover<?, ?> owner, String message, Throwable cause) {
            super(message, cause);
            this.owner = owner;
        }

        /**
         * Whether {@code handover} is the engine that threw this. A handler that reenters a second handover lets
         * that one's refusal escape unwrapped through the first, so catching the type does not say which engine
         * refused. A handler can also feed a payload back into its own engine and let that refusal escape, so a
         * caller that means "my own engine refused my call" uses {@link #refusedCallTo(BlockingHandover)} instead.
         *
         * @param handover The engine to compare against.
         */
        public boolean thrownBy(BlockingHandover<?, ?> handover) {
            return owner == handover;
        }

        /**
         * Whether {@code handover} refused the call this came out of, before it ran a handler for that call's
         * payload. {@code false} when another handover threw it. Also {@code false} once it has come out of a
         * handler that {@link #accept(Object)}, {@link #acceptReportingDelivery(Object)}, {@link #acceptIfLive(Object)}
         * or a drain ran on the calling thread, or out of a {@link Source#alreadyDeliveredByReplay(Object)} call that
         * one of those three methods ran, since that code ran and the refusal is then that code's failure. The
         * replay's own handler calls, the drain's {@code alreadyDeliveredByReplay} calls and the other
         * {@link Source} callbacks do not set it. So for a handler that feeds a payload back into
         * {@code handover} and lets the refusal escape, this answers {@code false} where
         * {@link #thrownBy(BlockingHandover)} answers {@code true}.
         *
         * @param handover The engine to compare against.
         */
        public boolean refusedCallTo(BlockingHandover<?, ?> handover) {
            return owner == handover && !leftOwnCode;
        }
    }

    private final Consumer<T> deliver;
    private final Function<T, K> dedupId;
    private final int maxBufferedEvents;
    private static final Logger log = LoggerFactory.getLogger(BlockingHandover.class);

    private final String noun;
    private final @Nullable String id;

    private final Object lock = new Object();
    private final Queue<Held<T, K>> buffer = new ArrayDeque<>();
    // Every copy in the buffer or in the round of the drain running now that is not answered yet, by key. Whatever
    // applies a key settles its copies here at the moment it applies it, a live delivery and a drain as applied, see
    // deliverOutsideLock(..), and the replay as applied by the replay, see Held.replayed. So a copy is answered by the
    // act that applied its key, never by a cache a later key evicts that key from. Holds no copy the buffer and the
    // round do not hold anyway. A set in arrival order, and Held keeps the identity equality of Object, so answering one
    // copy of a long backlog of one key takes it out in constant time. Guarded by lock
    private final Map<K, Set<Held<T, K>>> heldByKey = new HashMap<>();
    // Two caches rather than one, because the two suppressions they cause are not the same event. A key in
    // deliveredIds was delivered live, so suppressing its repeat is a plain no-op. A key in replayedIds was delivered
    // by the replay, inside the history phase, so suppressing the live copy owes the source a call to
    // Source.alreadyDeliveredByReplay(..) (ADR 137). One cache cannot tell those apart, and the replay's own volume
    // evicting the live keys is what made the live-redelivery de-dup empty exactly when the handover went live.
    private final BoundedIdCache<K> deliveredIds;
    private final BoundedIdCache<K> replayedIds;
    // Dedup keys currently being delivered outside the lock, so a second concurrent delivery of the same key waits
    // for neither: it is dropped rather than raced, and the first attempt's own success or failure is what decides
    // deliveredIds. Without this a key could be marked delivered before deliver.accept(payload) actually succeeds,
    // and a delivery that then throws would leave a broker redelivery of the same payload silently skipped.
    private final Set<K> inFlight = new HashSet<>();
    private boolean live = false;
    private boolean stopped = false;
    // While a replay runs, live payloads buffer even on a handover that was already live, because a view that buffers
    // during a replay throws that buffer away if the replay is stopped.
    private boolean replayRunning = false;
    // Whether a stop of the running replay or drain goes live rather than leaving the handover stopped. True when the
    // handover was live before that catch-up started, or when a catch-up with nothing to replay arrived while it ran.
    private boolean liveWhenReplayStops = false;
    // Whether the handover goes live once the live work running now ends, set for a handover that was live when a
    // catch-up took live away and returned without a replay while a live delivery, a replay callback or a replay turn
    // still ran. The thread that ends the last of them claims the drain, see claimDrainLeftForLiveWorkUnderLock(), so
    // the returning caller neither waits for that work nor folds behind it. The twin of liveWhenReplayStops, which a
    // running replay or drain owns instead.
    private boolean liveWhenLiveWorkEnds = false;
    // Held by the one drain delivering what the buffer holds, from its first round until it goes live, stops or
    // throws. The handover is not live meanwhile, so every payload fed during the drain waits in the buffer behind
    // the payloads the drain already took, and no second drain takes a round next to it.
    private boolean draining = false;
    // Held by the catch-up whose replay is running, from the moment the replay starts until that catch-up returns or
    // throws, so its drain, its marker and its failure handling all finish before another replay starts. Separate from
    // replayRunning, which ends when the drain starts, since the drain, the marker and the catch block read and write
    // the replay state this attempt set up.
    private boolean replayTurnHeld = false;
    // How many times the replay turn has been taken, so a call waiting for the replay running now can tell it apart
    // from one that takes the turn after it.
    private long replayTurnsTaken = 0;
    // How many of this handover's own deliveries and callbacks the current thread is inside, a catch-up included. A
    // payload fed from there while the handover is not live would wait for a drain, or for a replay to start, that
    // this same thread holds up, so it is refused instead. Per thread, since only the thread holding things up
    // deadlocks, and removed at zero so a pooled thread keeps no entry.
    private final ThreadLocal<Integer> callDepth = new ThreadLocal<>();
    // The same depth over every blocking handover, so a payload fed from inside one handover's code into another
    // does not wait for that other one's drain, and one fed to wait for its answer is refused rather than buffered.
    // Every wait in a handover is for a thread inside some handover's code, so a thread outside all of them waiting
    // for a drain closes no cycle, and a thread inside one that waited could.
    private static final ThreadLocal<Integer> callsIntoAnyHandover = new ThreadLocal<>();
    // The handovers that code on this thread asked for a catch-up on from inside some handover's code, in the order of
    // their first ask. Each one is taken out when its asks are handed off or run, never while the call that asked or a
    // fold or callback around it still runs, see handOffAsksOnOtherHandoversBetweenCalls() and
    // runCatchUpsAskedByOwnCode(..). Removed when emptied, so a pooled thread keeps no entry.
    private static final ThreadLocal<@Nullable Set<BlockingHandover<?, ?>>> askedFromHandoverCode = new ThreadLocal<>();
    // How many catchUp(Source) calls are running, counted from the first thing each one does. An interrupted call
    // marks the handover stopped only when it is the only one, since every other state where another call owns this
    // handover (a replay running, a replay waiting for its turn, a catch-up with nothing to replay part way through
    // going live) is a count above one, and asking the count cannot miss one of them the way a flag per state did.
    private int catchUpsInProgress = 0;
    // Source.alreadyDeliveredByReplay(..) calls running outside the lock, waited for before a replay starts.
    private int replayCallbacksRunning = 0;
    private @Nullable Throwable catchUpFailure = null;
    // Set when a payload fed without waiting found the buffer full. That payload is in nobody's buffer, so no replay
    // already read delivers it and no drain reports it to a recording source, and every catch-up from then on fails
    // rather than going live or writing a marker without it. Before a replay too, since a replay that reads its event
    // from the store still records nothing for its append.
    private @Nullable Throwable bufferOverflow = null;
    // Replaced on every decided failure, not only the first, so a catch-up refused for a failure decided since it was
    // called is refused with that failure. A refusal for a failure already decided decides nothing, so a later call
    // gets that failure rather than the refusal wrapping it.
    private @Nullable Throwable latestFailureDecided = null;
    // The source whose replay filled replayedIds, so a live payload that replay already delivered can reach it, since
    // accept(..) is handed no source of its own. Written when a replay starts rather than by every catchUp(Source), so
    // a catch-up that replays nothing leaves it in place, and cleared with replayedIds when a replay is abandoned.
    private @Nullable Source<T> source = null;
    // The one queue of asks for this handover, catch-ups and go-lives asked for from inside the code of any handover,
    // this handover's or another's, in the order they were made. An ask enters it when it is made, as not ready, and is
    // ready once the call that asked and every fold or callback around it on its thread have returned, since until
    // then that code can still deliver to this handover. Asked during a catch-up of another handover, they are ready
    // between that catch-up's calls and go to a thread of their own there. Otherwise the thread that makes them ready
    // runs them once it leaves every handover's code through a call into this handover, and hands them to a thread of
    // their own when it leaves through another handover, through acceptIfLive(..) or from a catch-up whose wait was
    // interrupted.
    //
    // One thread at a time runs the queue, askedOn, and the record stays while it runs, so no second runner forms.
    // After an interrupt made the runner give up or leave it, the next thread that returns from a call into this
    // handover takes it over, and so does an ask from outside this handover's code. A run answers the ready asks from
    // the front up to the first one of the other kind or the first one not ready, taken off where it takes the replay
    // turn or claims the drain, see answerEligibleAsksUnderLock(..). An ask that is not ready holds up the asks behind
    // it, see awaitReadyFrontUnderLock(..) and giveUpAsksHeldUpPastTheirWaitUnderLock(..).
    //
    // An ask is a catch-up or a go-live, fixed by the call that made it, catchUp(..) or goLive(), and never read off
    // the marker. So a go-live never answers a catch-up asked before it whose history is unread, and two catch-ups
    // asked before the replay takes its turn still replay once.
    //
    // An ask is decided against the stops and the failures decided when it is taken off the queue. One that a stop or
    // a failure came after is refused there. Once taken off, a stop reaches the run the way keepReplaying() does,
    // see StopBound, and a throw after a stop that came after every ask the run answers records no failure, see the
    // catch block of catchUpNow(..) and endsAsStopUnderLock(..).
    //
    // Three rules hold for the queue. A throw, a stop, a caught-up answer and a replay are decided only for the asks the
    // last marker lookup ran for, so an ask made ready during that lookup waits for a lookup of its own. A refused ask is
    // removed from the queue wherever it is, ready or not, unless a run already chose it, so a refused ask whose fold
    // still runs holds up nothing behind it. Whatever refuses an ask wakes the runner, so a runner waiting for the
    // front ask looks again at once.
    private @Nullable AskedCatchUp<T> askedByOwnCode = null;
    // How many failures have been decided, counted where each one is decided and not again where it is recorded. An ask
    // compares the count it was made at with the current count, the way it does stopsAsked, so an ask made during the
    // drain of a failed replay is made against that failure, see decideFailureUnderLock(..).
    private long failuresDecided = 0;
    // The first failure decided, the cause catchUpFailure is recorded with, so a failure decided later but recorded
    // first does not take its place
    private @Nullable Throwable firstFailureDecided = null;
    // failuresDecided when the replay holding the replay turn took it, written only by admitUnderLock(..). It equals the
    // count a direct call started at, or the one every ask of an asked run was made at, since the turn is taken only
    // while no failure came after either
    private long failuresWhenReplayTurnTaken = 0;
    // failuresDecided when the drain running now was claimed, written only by admitUnderLock(..), which compares it
    // again where the drain goes live
    private long failuresWhenDrainClaimed = 0;
    // How long after it was made a ready ask held up by an ask not ready in front of it is given up. Each ask has its own
    // deadline, and a later ask moves none. Given up by the thread started for the queue at its deadline, or by the
    // thread that makes the ask in front of it ready, whichever takes the lock first. The same bound as the
    // LIFECYCLE_WAIT of the catch-up subscription models
    static final Duration ASK_WAIT = Duration.ofSeconds(10);
    // Guarded by lock. How many asks lookAtAsksHeldUpUnderLock(..) has looked at, for the test that counts
    // them.
    private long asksLookedAtForTheirWait = 0;
    // How many times stopIfNotCatchingUp() has been called. Written under lock and read outside it by the keepReplaying()
    // of an asked run, so an ask a stop came after neither revives this handover nor goes on replaying.
    private volatile long stopsAsked = 0;
    // Starts the thread handOffCatchUpsAskedByOwnCode() hands the asked catch-ups to. Thread::start outside tests.
    private final Consumer<Thread> startAskedCatchUpThread;
    // Set by withdraw() and never cleared. Every fold is admitted under the lock only while it is false, see withdraw()
    private boolean withdrawn = false;
    // Runs on the thread of a failed catch-up once the drain after its replay has ended. Does nothing outside tests.
    private Runnable afterDrainOfFailedReplay = () -> {
    };
    // Runs on the thread of a drain a stop ended, after the lock section that stopped it and before the drain returns.
    // Does nothing outside tests.
    private Runnable afterDrainStopped = () -> {
    };
    // Runs on the thread of an asked run once its catch-up has returned, before the run lets go of the asks it answered.
    // Does nothing outside tests.
    private Runnable beforeAskedRunLetsGo = () -> {
    };

    private BlockingHandover(Consumer<T> deliver, Function<T, K> dedupId, CatchupThenLiveOptions options, String noun,
                             @Nullable String id) {
        this(deliver, dedupId, options, noun, id, Thread::start);
    }

    // Package-private for the tests that make the start of the thread an acceptIfLive(..) hands its asked catch-ups to
    // fail.
    BlockingHandover(Consumer<T> deliver, Function<T, K> dedupId, CatchupThenLiveOptions options, String noun,
                     @Nullable String id, Consumer<Thread> startAskedCatchUpThread) {
        this.startAskedCatchUpThread = startAskedCatchUpThread;
        this.deliver = deliver;
        this.dedupId = dedupId;
        this.maxBufferedEvents = options.maxBufferedEvents();
        this.deliveredIds = new BoundedIdCache<>(options.dedupCacheSize());
        this.replayedIds = new BoundedIdCache<>(options.dedupCacheSize());
        this.noun = noun;
        this.id = id;
    }

    // Package-private for the test that holds a failed catch-up between the end of its drain and the rest of its
    // failure handling. Set before the catch-up starts.
    void runAfterDrainOfFailedReplay(Runnable hook) {
        this.afterDrainOfFailedReplay = Objects.requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that calls in from another handover's code right after a stop ended the drain. Set
    // before the catch-up starts.
    void runAfterDrainStopped(Runnable hook) {
        this.afterDrainStopped = Objects.requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that makes an ask ready while the run before it has returned and not yet let go of
    // its asks. Set before the run starts.
    void runBeforeAskedRunLetsGo(Runnable hook) {
        this.beforeAskedRunLetsGo = Objects.requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that counts how many asks the calls that make asks ready look at.
    long asksLookedAtForTheirWait() {
        synchronized (lock) {
            return asksLookedAtForTheirWait;
        }
    }

    /**
     * @param deliver Folds a payload, replayed or live. Always called outside this engine's monitor (see the class
     *                javadoc), so it must tolerate concurrent invocation once the handover is live.
     * @param dedupId Extracts the replay-to-live de-dup key from a payload. Two payloads count as one only when their
     *                keys are equal, so the key has to hold everything that identifies a payload. Called on the thread
     *                that feeds a live payload, as it arrives and outside this engine's monitor, and on the replay's
     *                thread for a replayed one, so it must be a pure function of the payload. A throw or a
     *                {@code null} for a live payload refuses that payload alone with a
     *                {@link PreDispatchRefusalException}, and the handover goes on taking every other one. For a
     *                replayed payload it fails the catch-up, as any other failure of the replay does.
     * @param options De-dup cache size and live-buffer cap. The cache size sizes each of the two de-dup caches, one
     *                for what the replay delivered and one for what a live delivery did (ADR 137).
     * @param noun    The caller's noun for {@link HandoverMessages#catchUpFailed(String)}, e.g.
     *                {@code "projection feed"} or {@code "subscription"}.
     */
    public static <T, K> BlockingHandover<T, K> create(
            Consumer<T> deliver, Function<T, K> dedupId, CatchupThenLiveOptions options, String noun) {
        Objects.requireNonNull(deliver, "deliver cannot be null");
        Objects.requireNonNull(dedupId, "dedupId cannot be null");
        Objects.requireNonNull(options, "options cannot be null");
        Objects.requireNonNull(noun, "noun cannot be null");
        return new BlockingHandover<>(deliver, dedupId, options, noun, null);
    }

    /**
     * As {@link #create(Consumer, Function, CatchupThenLiveOptions, String)}, with the {@code id} of what this handover
     * feeds, a projection or subscription id, named in what it logs.
     */
    public static <T, K> BlockingHandover<T, K> create(
            Consumer<T> deliver, Function<T, K> dedupId, CatchupThenLiveOptions options, String noun, String id) {
        Objects.requireNonNull(deliver, "deliver cannot be null");
        Objects.requireNonNull(dedupId, "dedupId cannot be null");
        Objects.requireNonNull(options, "options cannot be null");
        Objects.requireNonNull(noun, "noun cannot be null");
        Objects.requireNonNull(id, "id cannot be null");
        return new BlockingHandover<>(deliver, dedupId, options, noun, id);
    }

    /**
     * Feed a live payload and return once {@code deliver} has applied it. Folded directly on the calling thread once
     * the handover is live. Before that, while a catch-up replay runs or before one has started, the payload waits in
     * the buffer and this call waits with it until the drain applies it, so a caller that acknowledges once this
     * returns never acknowledges a payload that is only held in memory. While the drain runs, this call waits for it
     * to end and then folds the payload on the calling thread.
     * <p>
     * A call made while the handover is not live from inside the own code of any blocking handover, this handover
     * or another, throws instead of waiting. That code is a replayed or live fold, a fold the drain runs, or a
     * {@link Source} callback, and a catch-up of the handover running it can be waiting for it. So two handovers
     * whose code feeds each other while both catch up would otherwise wait for each other forever. Once the handover
     * is live, such a call folds the payload on the calling thread like any other.
     * <p>
     * Throws rather than returning when the payload was not applied, because the replay was stopped before the
     * handover went live, the catch-up failed, the calling thread was interrupted, this handover is stopped, or
     * another delivery of the same payload was still running. Recovery is the caller's to choose, not this engine's
     * (ADR 104), and for a broker listener it means not acknowledging and having the broker deliver the payload
     * again, as {@link org.occurrent.subscription.RoutingOutcome.Disposition#HOLD} describes. A
     * payload fed after a failed catch-up is refused the same way, and stays refused.
     * <p>
     * A long replay can keep this call waiting for minutes. A Kafka consumer waiting past its
     * {@code max.poll.interval.ms}, five minutes by default, is taken out of its group and the record is delivered
     * again, which costs a redelivery rather than the event. Never call this from the thread that runs
     * {@link #catchUp(Source)} before that call. It waits until another thread calls {@link #catchUp(Source)} or
     * {@link #stopIfNotCatchingUp()}, or interrupts it.
     * <p>
     * Once live, {@code deliver} runs outside this engine's monitor (see the class javadoc), so a concurrent caller
     * gets a concurrent {@code deliver} call, not one queued behind another payload's fold.
     *
     * @throws PreDispatchRefusalException if the payload was not applied for any of the reasons above, if the live
     *                                     buffer is full, if the {@code dedupId} function threw or returned
     *                                     {@code null} for it, or if this is called while the handover is not live
     *                                     from inside the own code of this or any other blocking handover, as
     *                                     described above. A full buffer or a key refuses only this payload, and the
     *                                     catch-up goes on.
     */
    public void accept(T payload) {
        switch (offer(payload, true)) {
            case APPLIED -> {
            }
            case STOPPED -> throw new PreDispatchRefusalException(this, HandoverMessages.stoppedBeforeApplied(noun));
            case STILL_DELIVERING -> throw new PreDispatchRefusalException(this, HandoverMessages.sameEventStillDelivering(noun));
            case PENDING, BUFFERED, REFUSED, RECORDING_FAILED, REPLAYED -> throw new AssertionError("A waiting offer ends applied, stopped, still delivering or thrown.");
        }
    }

    /**
     * Feed a live payload without waiting for the drain, reporting whether it was delivered live, buffered for the
     * drain after the replay, or already delivered by an earlier attempt, rather than dropped because this handover
     * is stopped. Unlike {@link #accept(Object)}, a buffered payload is reported {@code true} before {@code deliver}
     * has applied it. That is only for the write path of an in-memory store the replay reads, where the payload is
     * already stored and a crash empties the store as well as the buffer. A payload from anywhere else goes through
     * {@link #accept(Object)}, which waits until it is applied.
     * <p>
     * While the drain after a replay runs, this call waits on the calling thread until the drain goes live, stops or
     * throws, and then delivers the payload live, or buffers it when the handover is still not live. The wait lasts as
     * long as the drain takes to deliver what it holds, at most the live-buffer cap of payloads, and does not include
     * the marker write. So {@code deliver} must not wait for anything the calling thread holds. A call from inside one
     * of the own deliveries or {@link Source} callbacks of any blocking handover does not wait, and buffers behind the
     * drain instead, since that drain can be waiting for the code it runs in.
     *
     * @return {@code false} when this handover is stopped and the payload was dropped rather than buffered or
     *         delivered, or when a concurrent delivery of the same payload is already running and this call is not
     *         the one deciding whether it succeeds. {@code true} otherwise, including a de-duplicated repeat of a
     *         payload an earlier attempt already delivered.
     * @throws PreDispatchRefusalException if a prior {@link #catchUp(Source)} has failed, if the {@code dedupId}
     *                                     function threw or returned {@code null} for the payload, which refuses
     *                                     only this payload, or if the live buffer is
     *                                     full while the handover is not live, before a replay included. Nothing
     *                                     offers a payload refused here again, so a full buffer fails the catch-up.
     *                                     The {@link #catchUp(Source)} running now or next throws and writes no
     *                                     marker, and this handover refuses every later payload. What replaces it
     *                                     replays the payload from the store.
     */
    public boolean acceptReportingDelivery(T payload) {
        Answer answer = offer(payload, false);
        return answer == Answer.APPLIED || answer == Answer.BUFFERED;
    }

    private Answer offer(T payload, boolean waitUntilApplied) {
        Objects.requireNonNull(payload, "payload cannot be null");
        ArrivedKey<K> arrived = keyOnArrival(payload);
        K deliverKey = null;
        Source<T> replayedBy = null;
        Answer notHandled = null;
        synchronized (lock) {
            // Waits for a running drain rather than buffering behind it, so the drain finds the buffer empty and goes
            // live however fast payloads come, and this payload is then decided as if it had just come. Not from
            // inside any handover's own code, since a drain or a replay can be waiting for that code, and nothing
            // waits for a thread outside it.
            boolean waitsForDrain = callsIntoAnyHandover.get() == null;
            while (waitsForDrain && draining && !live && !stopped && !withdrawn && catchUpFailure == null) {
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    if (waitUntilApplied) {
                        throw new PreDispatchRefusalException(this, HandoverMessages.interruptedBeforeApplied(noun), e);
                    }
                    // Nobody offers a payload fed without waiting again, so it buffers behind the drain instead.
                    waitsForDrain = false;
                }
            }
            if (catchUpFailure != null) {
                throw refusedForDecidedFailure(catchUpFailure);
            }
            if (withdrawn) {
                // No fold is admitted once withdraw() has run, live or not. A key the replay applied is answered by the
                // rule withdraw() answers a held one by, also for a call that waited for the drain above
                if (!replayRunning && source != null && replayedIds.contains(arrived.orRefuse())) {
                    replayedBy = source;
                    replayCallbacksRunning++;
                } else {
                    notHandled = Answer.STOPPED;
                }
            } else if (live) {
                // Admitted here, under the lock withdraw() takes, and folded right after it is released
                K key = arrived.orRefuse();
                if (deliveredIds.contains(key)) {
                    // An earlier attempt already delivered this key, so this call reports it delivered without
                    // redelivering.
                } else if (replayedIds.contains(key)) {
                    // The replay delivered this key, so the payload is applied and must not be applied again. The
                    // source is still owed the call below, outside the lock.
                    replayedBy = source;
                    if (replayedBy != null) {
                        replayCallbacksRunning++;
                    }
                } else if (!inFlight.add(key)) {
                    // A concurrent delivery of the same key is running right now, outside this lock, and its own
                    // success or failure is what decides deliveredIds (see the inFlight field javadoc). This call
                    // cannot wait for that attempt without blocking under the lock, and reporting delivered would
                    // let a caller acknowledge a payload whose actual delivery has not succeeded yet, and never
                    // will if that attempt throws. Reporting it dropped is always safe to retry, since a
                    // redelivery of the same key lands on deliveredIds once the in-flight attempt actually finishes.
                    notHandled = Answer.STILL_DELIVERING;
                } else {
                    deliverKey = key;
                }
            } else if (stopped) {
                // Dropped rather than buffered: the replay that would have drained this buffer was stopped, so
                // nothing is coming to fold it and buffering would just fill up and overflow.
                notHandled = Answer.STOPPED;
            } else if (buffer.size() >= maxBufferedEvents) {
                // A key that cannot be had refuses this payload alone, whatever the buffer holds, so it is never the
                // payload that overflows it.
                arrived.orRefuse();
                if (waitUntilApplied) {
                    // The caller offers the payload again, so this refuses only its call and is no failure
                    throw new PreDispatchRefusalException(this, HandoverMessages.bufferOverflow(maxBufferedEvents));
                }
                // Nobody redelivers a payload fed without waiting, so going live without it would lose it, and so
                // would dropping it before a replay. A replay reads its event from the store, but a recording source
                // learns of its append only from this payload, in the drain (ADR 137). The catch-up fails instead,
                // writes no marker, and whatever replaces this handover replays the event from the store.
                PreDispatchRefusalException overflow = countedFailureUnderLock(HandoverMessages.bufferOverflow(maxBufferedEvents));
                bufferOverflow = overflow;
                throw overflow;
            } else if (!waitUntilApplied) {
                holdUnderLock(new Held<>(payload, arrived.orRefuse(), false));
                return Answer.BUFFERED;
            } else if (callDepth.get() != null) {
                throw new PreDispatchRefusalException(this, HandoverMessages.acceptedFromOwnDelivery(noun));
            } else if (callsIntoAnyHandover.get() != null) {
                // From inside another handover's code. That handover's catch-up can be waiting for this thread, and
                // this handover's drain or replay can be waiting for that catch-up, so the payload is refused rather
                // than waited for.
                throw new PreDispatchRefusalException(this, HandoverMessages.acceptedFromAnotherHandover(noun));
            } else {
                Held<T, K> held = new Held<>(payload, arrived.orRefuse(), true);
                holdUnderLock(held);
                Answer answer = awaitAnswerUnderLock(held);
                if (answer != Answer.REPLAYED) {
                    return answer;
                }
                // withdraw() answered it as applied by the replay, and the source is still owed the call a live copy
                // of a replayed key gets, on this thread, since withdraw() waits for nothing
                replayedBy = Objects.requireNonNull(held.owedTo);
            }
        }
        if (notHandled != null) {
            return notHandled;
        }
        deliverLive(payload, deliverKey, replayedBy);
        return Answer.APPLIED;
    }

    // Assumes lock is held. Releases it while it waits, since the drain, a stop and a failure all answer under it.
    private Answer awaitAnswerUnderLock(Held<T, K> held) {
        while (held.answer == Answer.PENDING) {
            try {
                lock.wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (held.answer == Answer.PENDING) {
                    // Taken out of the buffer so a caller that gives up does not leave its place taken. One the drain
                    // already took may still be applied, and the redelivery that follows is de-duplicated.
                    if (buffer.remove(held)) {
                        unindexUnderLock(held);
                    }
                    throw new PreDispatchRefusalException(this, HandoverMessages.interruptedBeforeApplied(noun), e);
                }
            }
        }
        if (held.answer == Answer.REFUSED) {
            throw refusedForDecidedFailure(held.failure);
        }
        if (held.answer == Answer.RECORDING_FAILED) {
            throw new PreDispatchRefusalException(this, HandoverMessages.alreadyAppliedNotRecorded(noun), held.failure);
        }
        return held.answer;
    }

    /**
     * As {@link #acceptReportingDelivery(Object)}, except a payload that would only buffer is refused instead:
     * returned {@code false} without ever being added to the buffer. For a caller that can redeliver the same
     * payload later, a buffered payload is strictly worse than a refused one, since a buffered payload has already
     * been reported handled by the time this returns, while a refused one has not, and can safely be offered again.
     * <p>
     * A payload fed while this handover is stopped is refused the same way, for the same reason: nothing is
     * currently draining a buffer for it to wait in.
     * <p>
     * This never waits for a replay and never runs one itself. {@link #catchUp(Source)} says on which thread a
     * catch-up that this handover's own code asks for during this call replays, and when it does not replay at all.
     *
     * @return {@code true} once the payload has genuinely landed: delivered live just now, or already delivered by
     *         an earlier attempt. {@code false} whenever this call did not deliver it, whether because this
     *         handover is not live yet, its drain included, is stopped, or a concurrent delivery of the same payload is already
     *         running elsewhere. Every {@code false} is safe to retry: a redelivery lands on {@code deliveredIds}
     *         once whatever is holding it up resolves.
     * @throws PreDispatchRefusalException if a prior {@link #catchUp(Source)} has failed, or if the {@code dedupId}
     *         function throws or returns {@code null} for a payload fed while this handover is live, which refuses
     *         only that payload. The failure is checked first, before
     *         the live check, so a payload fed after a permanently failed catch-up fails fast rather than reporting
     *         {@code false} forever for a caller to retry a catch-up that is never coming back.
     */
    public boolean acceptIfLive(T payload) {
        Objects.requireNonNull(payload, "payload cannot be null");
        ArrivedKey<K> arrived = keyOnArrival(payload);
        K deliverKey = null;
        Source<T> replayedBy = null;
        boolean landed;
        synchronized (lock) {
            if (catchUpFailure != null) {
                throw refusedForDecidedFailure(catchUpFailure);
            }
            if (!live || withdrawn) {
                // Refuse without buffering, unlike acceptReportingDelivery. Covers "never started", "still
                // replaying", and "stopped mid-replay" alike, all three are "not live", and a caller here has
                // already promised it can redeliver, so there is nothing to gain by holding the payload instead of
                // asking again later. A withdrawn handover admits no fold, see withdraw()
                landed = false;
            } else {
                K key = arrived.orRefuse();
                if (deliveredIds.contains(key)) {
                    landed = true;
                } else if (replayedIds.contains(key)) {
                    replayedBy = source;
                    if (replayedBy != null) {
                        replayCallbacksRunning++;
                    }
                    landed = true;
                } else if (!inFlight.add(key)) {
                    landed = false;
                } else {
                    deliverKey = key;
                    landed = true;
                }
            }
        }
        try {
            if (deliverKey != null) {
                deliverOutsideLock(payload, deliverKey);
            } else if (replayedBy != null) {
                reportAlreadyDeliveredByReplay(replayedBy, payload);
            }
        } catch (Throwable deliveryFailure) {
            // The delivery's own failure is what its caller acts on, so a thread that does not start comes with it
            // rather than in its place.
            try {
                handOffCatchUpsAskedByOwnCode();
            } catch (Throwable startFailure) {
                if (startFailure != deliveryFailure) {
                    deliveryFailure.addSuppressed(startFailure);
                }
            }
            throw deliveryFailure;
        }
        handOffCatchUpsAskedByOwnCode();
        return landed;
    }

    /**
     * Whether a live payload fed right now would actually be delivered, immediately and synchronously, rather than
     * buffered against a replay's own drain, refused outright, or silently dropped. True only once
     * {@link #catchUp(Source)} has reached live. False before that, whether {@link #catchUp(Source)} has never been
     * called, is still replaying or draining the buffer, or was stopped by {@link Source#keepReplaying()}, and false forever
     * after a {@link #catchUp(Source)} attempt has thrown, since the failure it records is never cleared, not even
     * by a later {@link #catchUp(Source)} call that itself reaches live. False for good once the handover is
     * withdrawn too, see {@link CatchUpWanted}.
     * <p>
     * The one fact this deliberately does not answer is whether a currently buffering payload is safe against a
     * crash. It is, while an actual replay is what will drain that buffer and no other instance sharing the marker
     * storage writes the marker first, since this handover records nothing complete until after the drain and a
     * crash replays the same history again. This method reads {@code false} for that case anyway, the same as it does
     * before anything has started, because this handover keeps no separate record of "a replay is in flight" for it
     * to report, only whether it is live and whether it has permanently failed.
     * A caller that means to distinguish a store-backed buffer from one with nothing behind it needs its own signal
     * for that, this is not it.
     */
    public boolean isReadyForLiveDelivery() {
        synchronized (lock) {
            return live && !withdrawn && catchUpFailure == null;
        }
    }

    /**
     * Whether the calling thread runs inside the code of any blocking handover, a fold, a callback or a source one of
     * them calls. A {@link #catchUp(Source)} or {@link #goLive()} called from there only asks for the catch-up and
     * returns before it has run, so a caller that has to know when it ends calls from another thread.
     */
    public static boolean calledFromHandoverCode() {
        return callsIntoAnyHandover.get() != null;
    }

    /**
     * Whether this engine refuses every live payload from now on and will go on refusing. True once a
     * {@link #catchUp(Source)} attempt has thrown a failure it records, which is every failure except one on an
     * interrupted thread, or once {@link #acceptReportingDelivery(Object)} has found the live buffer full, and never
     * false again after that, since the failure it records is never cleared. False while replaying, while buffering,
     * and once live.
     * <p>
     * Distinct from {@link #isReadyForLiveDelivery()}, which is also false during a replay that is going to
     * succeed. A caller deciding whether to stop for good needs to tell those two apart, and reading this after
     * the fact is safe precisely because it only ever goes from false to true.
     */
    public boolean refusesPermanently() {
        return permanentFailure() != null;
    }

    /**
     * The failure {@link #refusesPermanently()} answers {@code true} for, or {@code null} while it answers
     * {@code false}. The first failure this handover decided, so a later one does not replace it.
     */
    public @Nullable Throwable permanentFailure() {
        synchronized (lock) {
            return catchUpFailure;
        }
    }

    /**
     * Throws the failure {@link #refusesPermanently()} answers {@code true} for, wrapped the way a payload refused for
     * it is, and does nothing when there is none.
     *
     * @throws PreDispatchRefusalException with the recorded failure as its cause.
     */
    public void throwIfRefusesPermanently() {
        Throwable failure;
        synchronized (lock) {
            failure = catchUpFailure;
        }
        if (failure != null) {
            throw refusedForDecidedFailure(failure);
        }
    }

    /**
     * Stop a handover that has not gone live and has no {@link #catchUp(Source)} running, the same way a stopped
     * replay leaves one. Every payload a caller is waiting on is answered as not applied, and later payloads are not
     * buffered, until the next {@link #catchUp(Source)}. Without this, a caller that fed a payload before any catch-up
     * started would wait for one that a shutting-down application never runs.
     * <p>
     * Does nothing to a live handover or to one with a catch-up running. A running replay is stopped through
     * {@link Source#keepReplaying()} instead, and it answers the waiting callers itself. Nor does it stop a handover
     * that was live when a catch-up took live away and returned while a live delivery still ran, since that handover
     * goes live again once the delivery ends.
     * <p>
     * Every call, whatever it does to the handover, stops each {@code catchUp} asked for from inside handover code
     * before it, see {@link #catchUp(Source)}. One whose replay has not started yet ends without starting it, and one
     * whose replay has started stops the way {@link Source#keepReplaying()} stops it.
     */
    public void stopIfNotCatchingUp() {
        synchronized (lock) {
            stopsAsked++;
            // A handover left to go live once its live work ends is live in all but name, and a drain with no catch-up
            // running is that going live
            if (!live && catchUpsInProgress == 0 && !draining && !liveWhenLiveWorkEnds) {
                stopUnderLock();
            }
            // Refuses every ask made before it, so a runner waiting for the front ask looks again, and ends the wait of
            // a drain for the live deliveries of keys it holds copies of
            lock.notifyAll();
        }
    }

    /**
     * Run the one-time catch-up: replay the source's history (unless already caught up), then drain the buffered live
     * payloads and go live, then mark the catch-up complete.
     * <p>
     * A replay on a handover that is already live, a feed's {@code catchUp()} after its {@code goLive()}, waits for any
     * live delivery still running and then buffers live payloads until it ends, the same as before a first catch-up.
     * They are delivered when it ends, whether it completes or is stopped, since a view that buffers during a replay
     * throws that buffer away on a stop.
     * <p>
     * The drain delivers the buffer in rounds and goes live once a round finds the buffer empty. Until then
     * {@link #acceptIfLive(Object)} returns {@code false}, a payload fed through {@link #accept(Object)} or
     * {@link #acceptReportingDelivery(Object)} waits for the drain to end, and an {@link #accept(Object)} from inside
     * the own code of any blocking handover, such as a fold the drain runs, is refused. One fed through
     * {@link #acceptReportingDelivery(Object)} from inside that code buffers behind the ones the drain took instead. A payload {@link #acceptReportingDelivery(Object)} finds no room for fails the catch-up
     * running now, or the next one when none runs, which throws, writes no marker and does not go live, and this
     * handover refuses every later payload. Before a replay too, since the replay reads that payload's event from the
     * store but nothing reports its append to a source that records it.
     * <p>
     * Before a round, the drain waits while the buffer holds a payload whose key a live delivery still delivers, one
     * that started before a catch-up took live away. When that delivery applies the key, the payloads of that key are
     * answered as applied, and when it throws, the drain delivers them. Every payload is answered by what applied its
     * key at the moment it applied it, so a later key that evicts it from the de-dup cache does not make the drain
     * apply it again. A {@link #stopIfNotCatchingUp()} or a stop {@link Source#keepReplaying()} answers ends the wait,
     * and so does an interrupt. The drain then delivers nothing more and does not go live, the payloads stay in the
     * buffer for the next catch-up, and the call returns {@code false}.
     * <p>
     * A catch-up with nothing to replay that arrives while a catch-up with a replay runs, its drain, marker and failure
     * handling included, waits until that catch-up returns or throws, and one that arrives while another one drains
     * waits until that drain ends. Two drains never run at once.
     * It then drains the buffer itself, with its own {@link Source#keepReplaying()}, so a stop that ended the replay it
     * waited for doesn't make that replay drain, and once this returns {@code true},
     * {@link #acceptIfLive(Object)} accepts unless a replay started after this call. When a catch-up on
     * this handover failed while it waited, this throws instead, with a catch-up failure recorded while it waited as
     * the cause. Its own refusal is not recorded as a failure. A call from inside the code of any blocking handover
     * doesn't wait, as described below.
     * <p>
     * A replay also waits for a catch-up that is already replaying, until that catch-up returns or throws, so two
     * replays never fold into the view at once and each drain and marker belongs to the replay before it. Once that
     * catch-up has returned, the replay asks {@link Source#isAlreadyCaughtUp()} again before it starts, and when the
     * catch-up before it wrote the marker, it delivers the buffer and goes live without replaying.
     * <p>
     * A catch-up whose failure reaches this handover on an interrupted thread is not recorded as a failed catch-up,
     * since a store client can fail every read once the thread is interrupted. This handover does not refuse later
     * payloads for it, and leaves the thread interrupted. Only the thread's interrupt flag counts. A failure on a
     * thread that is not interrupted is recorded, even with an {@link InterruptedException} as its cause, since that
     * can come from another thread, and so is an {@link java.io.InterruptedIOException}, which clients throw for
     * timeouts too.
     * <p>
     * A replay the interrupt cut short is abandoned like a stopped one. On a live handover the payloads buffered
     * during that replay are delivered and the handover goes live again. When an interrupt fails a delivery of the
     * buffer, after a replay or instead of one, the payloads not yet delivered go back into the buffer and the
     * handover is no longer live. On a handover that is not live, a payload a caller waits on in the buffer is
     * answered the way a stop answers it once the last catch-up returns, and the rest stay for the next catch-up to
     * deliver. When an interrupt fails the marker write, every payload has been delivered and the handover stays
     * live without a marker, so the next catch-up replays the whole history again. A later catch-up replays the
     * history the interrupted one did not finish.
     * <p>
     * A call from inside the code of any blocking handover, this handover's or another's, returns {@code true} at once.
     * It doesn't read the marker, change anything here or wait, since every delivery, drain and replay here can be
     * waiting for that code to return. That code is a fold, live or replayed, a delivery of the buffer, and every
     * {@link Source} callback, {@link Source#isAlreadyCaughtUp()} included. The {@code true} means the catch-up was
     * asked for, not that it has run, whether or not there is something to replay.
     * <p>
     * The catch-up runs like any other, once the call that asked and every fold or {@link Source} callback around it
     * have returned, since until then that code can still deliver to this handover. Until then no thread runs the call,
     * and no call made after it on this handover runs either. A call made while the thread runs a
     * catch-up of another handover, from a fold of its replay say, then gets a virtual thread of its own before that
     * catch-up waits, reads its marker or its history, folds, calls its source again or returns, so a replay that
     * stalls on its store doesn't hold it up. When the thread instead leaves the code of every handover through an
     * {@link #accept(Object)}, {@link #acceptReportingDelivery(Object)} or {@code catchUp} call on this handover, the
     * catch-up runs on that thread before that call returns, unless an interrupt makes the thread give it up, leave it
     * or hand it off as described below. When the code of a call made before it has not returned yet, it goes to a
     * virtual thread instead, and that call returns without waiting for it. Before it runs, a virtual thread has been
     * started for each call the thread made on another handover that is still asked for.
     * <p>
     * When the thread leaves the code of every handover through {@link #acceptIfLive(Object)} on this handover, or
     * through a call on another handover, the catch-up runs on a virtual thread started for it, and the call returns
     * without waiting for it. When that thread cannot be built or does not start, a warning is logged and the calls
     * stay asked for, as described below for an interrupt. An {@link #acceptIfLive(Object)} made from outside the code
     * of every handover then throws what building or starting it threw, or, when the delivery threw too, throws what
     * the delivery threw with that failure added as suppressed. A call made from inside the code of another handover
     * throws nothing for it.
     * <p>
     * The calls made this way on one handover, from any thread, run in the order they were made. A run answers the
     * calls at the front whose code has returned, up to the first call of the other kind, {@code catchUp} or
     * {@link #goLive()}, or the first call whose code has not returned. So a call on another thread can return before
     * the replay has run. That replay keeps replaying while the {@link Source} of any call it stands for answers
     * {@link Source#keepReplaying()} with {@code true} and no {@link #stopIfNotCatchingUp()} came after that call, and
     * makes every other call on the source of the last call it answers. A run answers only the calls it read the marker
     * for, whether it finds the history caught up or replays it, and a call whose code returned during that read waits
     * for a read of its own.
     * <p>
     * A call whose code has not returned holds up every call made after it on this handover, and no other handover. The
     * virtual thread started for those calls waits for that code to return. It gives up each call behind it whose code
     * has returned once 10 seconds have passed since that call was made, and logs an error. A call made later doesn't
     * change when an earlier one is given up. None of those calls runs and no failure is recorded, so a later
     * {@code catchUp} or {@link #goLive()} asks again. So a fold that makes a call and then waits for a call made after
     * it on another thread waits at least until 10 seconds after that other call was made, and that other call is then
     * given up without running. The call whose code had not returned runs once that code returns. A refused call, as
     * described below, holds up nothing, even while its code has not returned.
     * <p>
     * A call is refused when a {@link #stopIfNotCatchingUp()} comes after the call and before its replay starts, when a
     * failed catch-up on this handover comes after the call and before its replay takes its turn, or, when the history
     * turns out to be caught up already, when either comes before this handover goes live. A refused call reads the
     * marker no further, starts no replay and writes no marker. A handover that was live delivers what buffered while
     * the call waited and goes live again, and one that was not is left to the stop or the failure. A
     * {@link #stopIfNotCatchingUp()} that comes once the replay has started stops it the way
     * {@link Source#keepReplaying()} answering {@code false} does, in the drain too. A replay whose every call was
     * refused does not run, and another catch-up that fails once the replay holds its turn refuses none of its calls.
     * A call made on a handover whose catch-up had already failed is not refused for that failure, also when it is
     * made while that catch-up delivers what buffered during its replay. Neither a stop nor a refusal is reported.
     * <p>
     * A failure of the catch-up is handled like that of any other catch-up, so unless it failed on an interrupted
     * thread, this handover refuses every later payload. A {@code catchUp} call that runs it throws that failure. Every
     * other call that runs it, and the virtual thread started for it, logs the failure instead of throwing it, since
     * the failure is not about that call.
     * <p>
     * An interrupt keeps the thread that runs such a replay from waiting. When that thread is interrupted where the
     * replay would wait, for the deliveries or for another replay, it gives up every call made on it that is still
     * asked for, logs a warning, and runs no further replay before it returns. When the replay fails on an interrupted
     * thread, as above, the thread puts back every call the replay stands for, ahead of the calls made after them, logs
     * a warning, and runs no further replay before it returns. It throws nothing for that failure, not even from a {@code catchUp}. The calls it puts
     * back, and the calls on other threads when it gives up, stay asked for. A later call into this handover takes them
     * over when it is made from outside the code of every blocking handover, on any thread, and is a {@code catchUp}, or an
     * {@link #accept(Object)} or {@link #acceptReportingDelivery(Object)} that delivers its payload live or finds it
     * delivered already. Before that call returns or throws, their replay has run, been refused, or been given up or
     * put back again as above. An {@link #acceptIfLive(Object)} that returns and a {@code catchUp} interrupted as
     * described below start a virtual thread for them instead, and return without waiting for their replay. So does a
     * {@code catchUp} made from inside the code of another handover, once it is handed off as described above. An
     * {@link #accept(Object)}, {@link #acceptReportingDelivery(Object)} or {@link #acceptIfLive(Object)} made from
     * there doesn't take them over. A
     * call on another thread that finds them taken over returns without waiting for that replay. The call that takes
     * them over can be on a thread where no code asked, and a {@code catchUp} throws the failure of that replay like
     * any replay it runs. Calls left this way replay only when such a call comes, so if none comes, their replay does
     * not run.
     * <p>
     * A {@code catchUp} interrupted while it waits for the deliveries or for a replay already running runs none of these
     * replays on its thread, since a fold it ran after the wait can have cleared the flag, and a replay would then wait
     * as if the thread had never been interrupted. It starts a virtual thread for the calls made on its thread the way
     * {@link #acceptIfLive(Object)} does, and returns with the thread interrupted without waiting for their replay.
     * When that thread cannot be built or does not start, it logs a warning and throws what building or starting it
     * threw, with the thread interrupted, and the calls stay asked for as above. A {@code catchUp} that throws on an
     * interrupted thread starts that thread too, rather than run the calls on a thread where their replay would give
     * them up or put them back as soon as it waits. When that thread cannot be built or does not start, it adds what
     * building or starting it threw as suppressed to what it throws. A {@code catchUp} retried while the replay on
     * that thread runs waits for it, and replays nothing when that replay wrote the marker.
     * <p>
     * Code that calls this for a payload a replay delivers asks for another catch-up each time a replay delivers that
     * payload, and with a source whose {@link Source#isAlreadyCaughtUp()} always answers {@code false} those replays do
     * not end. Code that makes the call from a thread it switched to is not recognized, so it waits like any other
     * caller, for deliveries or a replay that cannot end while that code waits.
     *
     * @return {@code true} when the catch-up finished and the handover is live, or, for a call from inside the code of
     * any blocking handover, once the catch-up has been asked for. A source that is already caught up waits for every
     * replay and drain that runs or starts while it waits, and then drains the buffer itself. {@code false} when
     * {@link Source#keepReplaying()} stopped it partway, in that wait, in the wait for the deliveries, in the replay or while the buffer was
     * delivered. A stop before {@link Source#replayCompleted()} has returned writes no marker, and a later one still
     * writes it, see {@link Source#markCaughtUp()}. A handover that was not live before stops with the payloads not yet
     * delivered kept in the buffer, and one that was live delivers them and stays live, unless the stop ended the
     * drain's wait for a live delivery described above. {@code false} too when the calling thread was
     * interrupted while waiting for
     * the deliveries or the replay already running to end. The interrupt stays on the thread, even when a fold this
     * call ran after the wait cleared it, and {@link #catchUpReportingOutcome(Source)} tells this {@code false} apart
     * from a stop. An interrupted wait for
     * the deliveries changes nothing on the handover, unless the buffer then holds a payload whose key a live delivery
     * still delivers. The handover then ends not live with the payloads in the buffer, and the next catch-up delivers
     * them. The replay an interrupted call waited for goes live when it completes, and doesn't when it is stopped.
     * A failure throws rather than returning either, and so does a failure of a replay that code this
     * handover ran asked for, when this call runs it on a thread that the failure did not find interrupted.
     */
    public boolean catchUp(Source<T> source) {
        return catchUpReportingOutcome(source) == CatchUpOutcome.CAUGHT_UP;
    }

    /**
     * Runs a catch-up the way {@link #catchUp(Source)} does, and returns why it ended. Use it to tell an interrupted
     * wait from a stop. The thread's interrupt flag can't tell them apart, since a fold this handover runs before the
     * call returns can clear the flag or set it.
     *
     * @return {@link CatchUpOutcome#CAUGHT_UP} for every call {@link #catchUp(Source)} returns {@code true} for,
     * {@link CatchUpOutcome#INTERRUPTED} when the calling thread was interrupted while it waited for
     * the deliveries or for a replay already running, and {@link CatchUpOutcome#STOPPED} for every other
     * {@code false}.
     */
    public CatchUpOutcome catchUpReportingOutcome(Source<T> source) {
        Objects.requireNonNull(source, "source cannot be null");
        return reportingOutcome(source, AskKind.CATCH_UP);
    }

    /**
     * Drains the buffered live payloads and goes live without reading any history, the way {@link #catchUp(Source)}
     * does with a source that is already caught up, and writes no marker. Use it for a handover with nothing to replay.
     * <p>
     * Everything {@link #catchUp(Source)} says about a call from inside the code of any blocking handover holds here
     * too, with one difference. Such a call is a go-live rather than a catch-up, and a run answers calls of one kind
     * only. A go-live asked for after a catch-up that has not run yet waits for that catch-up's replay rather than
     * answering it without reading the history, and a catch-up asked for after a go-live replays once the go-live
     * has run.
     *
     * @return what {@link #catchUp(Source)} returns for a source that is already caught up.
     */
    public boolean goLive() {
        return goLiveWhile(() -> true);
    }

    /**
     * Goes live the way {@link #goLive()} does, stopped the way a source whose {@link Source#keepReplaying()} answers
     * {@code keepGoingLive} stops a catch-up with nothing to replay. A go-live asked for from inside the code of any
     * blocking handover uses {@code keepGoingLive} too, and the drain that go-live claims asks it before each
     * delivery and before it goes live.
     *
     * @return what {@link #goLive()} returns, and {@code false} when {@code keepGoingLive} stopped it.
     */
    public boolean goLiveWhile(BooleanSupplier keepGoingLive) {
        Objects.requireNonNull(keepGoingLive, "keepGoingLive cannot be null");
        return reportingOutcome(goLiveSource(keepGoingLive), AskKind.GO_LIVE) == CatchUpOutcome.CAUGHT_UP;
    }

    private CatchUpOutcome reportingOutcome(Source<T> source, AskKind kind) {
        CatchUpOutcome outcome;
        try {
            outcome = catchUpNow(source, kind, null);
        } catch (Throwable e) {
            if (isInterruption()) {
                // Run on a thread of their own, since on this interrupted thread their replay would give them up or
                // leave them for a later call as soon as it waits
                try {
                    handOffCatchUpsAskedByOwnCode();
                } catch (Throwable startFailure) {
                    if (startFailure != e) {
                        e.addSuppressed(startFailure);
                    }
                }
            } else {
                runCatchUpsAskedByOwnCode(false);
            }
            throw e;
        }
        if (outcome == CatchUpOutcome.INTERRUPTED) {
            try {
                // Run on a thread of their own rather than here, since a fold can have cleared the flag and the replay
                // would then wait, for a live feed that is not ready say, as if this thread had never been interrupted
                handOffCatchUpsAskedByOwnCode();
            } finally {
                // Set again, since a fold this call ran after the wait can have cleared it
                Thread.currentThread().interrupt();
            }
            return outcome;
        }
        runCatchUpsAskedByOwnCode(true);
        return outcome;
    }

    /**
     * Why a {@link #catchUpReportingOutcome(Source)} call returned.
     */
    public enum CatchUpOutcome {
        /**
         * The catch-up finished and the handover is live, or, for a call from inside the code of any blocking
         * handover, the catch-up was asked for.
         */
        CAUGHT_UP,
        /**
         * {@link Source#keepReplaying()} stopped it, or it was refused.
         */
        STOPPED,
        /**
         * The calling thread was interrupted while it waited for the deliveries or for a replay already running. The
         * call returns with the thread interrupted, even when a fold it ran after the wait cleared the flag.
         */
        INTERRUPTED
    }

    /**
     * Whether the replay holding the replay turn would go on replaying, which is when the {@link Source} of a call it
     * stands for answers {@link Source#keepReplaying()} with {@code true} and this handover has not failed since that
     * replay took its turn. Asked from that replay's {@link Source#replayStarted()} or {@link Source#replay()} before it
     * reads, so its wait counts only the calls merged into this replay and not a call waiting for a later turn.
     * {@code false} when no replay holds the turn.
     * <p>
     * Only a failure after the turn was taken counts, so a replay asked for on a handover that had already failed is
     * not ended by that failure.
     */
    public boolean runningReplayKeepsReplaying() {
        Source<T> running;
        synchronized (lock) {
            // An ended replay's source stays in the field
            running = replayTurnHeld && failuresDecided == failuresWhenReplayTurnTaken ? source : null;
        }
        return running != null && running.keepReplaying();
    }

    /**
     * Throws when this handover failed after the replay holding the replay turn took it, which is when
     * {@link #runningReplayKeepsReplaying()} answers {@code false} for a failure, and does nothing otherwise. Thrown
     * the way a payload refused for the failure is, so the catch-up it ends counts no failure of its own.
     *
     * @throws PreDispatchRefusalException with the first failure of this handover as its cause.
     */
    public void throwIfFailedSinceRunningReplayTookItsTurn() {
        Throwable failure;
        synchronized (lock) {
            failure = replayTurnHeld && failuresDecided != failuresWhenReplayTurnTaken ? firstFailureDecided : null;
        }
        if (failure != null) {
            throw refusedForDecidedFailure(failure);
        }
    }

    // The asked request is the one this call runs, when handover code asked for it. Such a run is always on a thread
    // outside every handover's code, see runCatchUpsAskedByOwnCode(..), and so is every other call that gets past the
    // first check below.
    private CatchUpOutcome catchUpNow(Source<T> source, AskKind kind, @Nullable AskedCatchUp<T> asked) {
        if (asked == null && callsIntoAnyHandover.get() != null) {
            // Called from inside some handover's code, this one's or another's. Asked for before the marker is read
            // or anything here changes, since every wait, drain and replay could wait for that code.
            askFromHandoverCode(source, kind);
            return CatchUpOutcome.CAUGHT_UP;
        }
        // Ends this call's waits for another call's replay or drain and for the live deliveries. An asked run is
        // cancelled once a stop or a failure refused every ask it runs for, and a direct call once its own source stops
        Source<T> called = source;
        Cancellation cancellation = asked != null
                ? () -> everyAskRefusedUnderLock(asked, kind)
                : () -> !called.keepReplaying();
        // The stamp of a direct call, the count of failures decided when it starts, read before the first marker lookup
        // the way an ask reads it when it is made and compared wherever the call commits, see admitUnderLock(..). So a
        // failure decided during a lookup or a wait refuses this call, and a failure decided before the call, on a
        // handover that had already failed, does not. An asked run is decided against its asks
        long failuresWhenCalled;
        synchronized (lock) {
            failuresWhenCalled = failuresDecided;
            // A fresh catch-up revives a handover a previous one stopped, so stopping is recoverable by replaying
            // again rather than only by building a new one. An asked run revives it only where it claims the drain or
            // the replay turn for asks still eligible, since a stop can refuse every one of them before then.
            if (asked == null) {
                stopped = false;
            }
            catchUpsInProgress++;
        }
        // Tracks whether replayStarted() was called, even if it threw, and replayCompleted() has not yet closed it out,
        // so the catch block below knows whether there is a replay lifecycle left open to abandon, rather than calling
        // replayAbandoned() after a clean replayCompleted() has already told the view its batch is durable.
        boolean replayOpen = false;
        // Whether this call took the replay turn, so only the call that took it gives it back.
        boolean holdsReplayTurn = false;
        // Set once enterOwnCall() returns, so the finally below takes back only a depth this call added.
        boolean enteredOwnCall = false;
        // Set while a drain runs, which decides in the lock section that ends it whether a throw ends an asked run as a
        // stop, and records a failure it ends with. A drain given no asked run never ends as a stop, so a throw out of
        // it records a failure and the run ends with it
        Drain<T> drain = null;
        try {
            enterOwnCall();
            enteredOwnCall = true;
            // A go-live reads no marker, so its kind is never taken from what the marker says
            boolean alreadyCaughtUp = kind == AskKind.GO_LIVE || source.isAlreadyCaughtUp();
            // An ask the marker read made starts before this call waits, reads or folds anything else
            handOffAsksOnOtherHandoversBetweenCalls();
            if (alreadyCaughtUp) {
                Throwable failedSinceCalled = null;
                synchronized (lock) {
                    // This thread is outside every handover's code, so the replay and the drain waited for here
                    // cannot be waiting for it.
                    if (replayTurnHeld || draining) {
                        // Waits until no catch-up holds the replay turn and no drain runs, a replay or drain that
                        // starts meanwhile included, so this call does not report the handover live while
                        // acceptIfLive(..) still refuses, or while that catch-up can still record a failure. The turn
                        // outlasts its replay, its drain, its marker and its failure handling, where replayRunning
                        // ends before the drain. Sets no flag for another replay to read, since a stop can end that
                        // replay without going live, and this call then drains with its own source. A stop of this
                        // call ends the wait, refused without a report
                        WaitEnd waited = awaitNoTurnOrDrainUnderLock(cancellation);
                        if (waited == WaitEnd.CANCELLED) {
                            return CatchUpOutcome.STOPPED;
                        }
                        if (waited == WaitEnd.INTERRUPTED) {
                            if (asked != null) {
                                asked.gaveUp = true;
                            }
                            return CatchUpOutcome.INTERRUPTED;
                        }
                    }
                    // The drain is claimed under the same lock that saw no replay turn and no drain, so neither a
                    // replay nor a second drain can start between the two and deliver into the view next to this
                    // drain. Only the asks the marker was read for, so an ask made ready during that read is not
                    // answered as caught up before its own marker is read
                    if (!admitUnderLock(Claim.DRAIN, failuresWhenCalled, source, asked, kind, false)) {
                        if (asked != null) {
                            // Refused without a report, the same as a replay whose every ask was refused
                            return CatchUpOutcome.STOPPED;
                        }
                        // Decided during the marker lookup or the wait above, by a catch-up, a drain that throws or a
                        // write that overflows the buffer
                        failedSinceCalled = latestFailureDecided;
                    } else {
                        if (asked != null) {
                            source = Objects.requireNonNull(asked.taken);
                        }
                        // A stop of this drain leaves the handover in the phase it had here, live too when a cancelled
                        // catch-up left it to go live once its live work ends
                        liveWhenReplayStops = live || liveWhenLiveWorkEnds;
                        // A drain this call waited for can have stopped the handover, and the payloads fed during
                        // this drain belong in its buffer.
                        stopped = false;
                    }
                }
                if (failedSinceCalled != null) {
                    throw refusedForDecidedFailure(failedSinceCalled);
                }
                drain = new Drain<>(source, asked);
                return deliverBufferAndGoLive(drain) ? CatchUpOutcome.CAUGHT_UP : notCaughtUp(drain);
            }
            boolean stoppedMidReplay = false;
            boolean interrupted = false;
            boolean drainAfterInterrupt = false;
            boolean stoppedBeforeReplay = false;
            Throwable alreadyFailed = null;
            boolean drainAfterStop = false;
            synchronized (lock) {
                if (asked != null) {
                    // Asks the first marker read made on this thread have returned, so the run can answer them too
                    markAsksOfThisThreadReadyUnderLock();
                    if (everyAskRefusedUnderLock(asked, kind)) {
                        // A stop or a failure that came while the marker was read ends the run before live is taken
                        // away below
                        return CatchUpOutcome.STOPPED;
                    }
                }
                // A handover a cancelled catch-up left to go live once its live work ends was live too, and this call
                // now owns going live again
                boolean wasLive = live || liveWhenLiveWorkEnds;
                liveWhenLiveWorkEnds = false;
                // Stops a further live delivery from starting, which is what the wait below waits out.
                live = false;
                WaitEnd waited = awaitLiveDeliveriesUnderLock(cancellation);
                if (waited == WaitEnd.INTERRUPTED) {
                    // The wait was interrupted, so this call gives up rather than replaying next to a delivery it
                    // never waited out. Live is read again for the same reason it is below: a catch-up that went live
                    // during the wait did so for its own caller, and writing the value read before the wait would
                    // take that back.
                    interrupted = true;
                    if (asked != null) {
                        asked.gaveUp = true;
                    }
                    if (wasLive || live) {
                        drainAfterInterrupt = goLiveAgainOnThisThreadUnderLock();
                    } else if (catchUpsInProgress == 1) {
                        // Only when no other catch-up is running. Stopping is this call's answer for its own caller,
                        // and while another one is going live or waiting for its turn the handover is that call's,
                        // with the payloads after this belonging in its buffer rather than dropped.
                        stopUnderLock();
                    }
                } else if (waited == WaitEnd.CANCELLED && asked == null && failuresWhenCalled == failuresDecided) {
                    // A stop of this call's own source ended the wait while a live delivery still runs. The call ends
                    // the way an asked run whose every ask a stop refused ends, without replaying, and drains nothing,
                    // since what it would fold waits behind that delivery
                    stoppedBeforeReplay = true;
                    if (wasLive || live) {
                        leaveGoingLiveToRunningWorkUnderLock();
                    }
                } else if (waited == WaitEnd.CANCELLED
                           || !admitUnderLock(Claim.REPLAY_TURN, failuresWhenCalled, source, asked, kind, true)) {
                    if (asked == null) {
                        // A failure decided since this call started leaves the handover refusing everything and its
                        // caller told to replace it, so this replay does not fold a history into a view its caller was
                        // told to stop using
                        alreadyFailed = latestFailureDecided;
                    } else {
                        // Refused without a report, the same as before this call started. A stop can refuse them while
                        // the wait above still waits, and the run then returns without waiting any longer.
                        stoppedBeforeReplay = true;
                        if (catchUpFailure != null) {
                            answerAwaitedInBuffer(Answer.REFUSED, catchUpFailure);
                        } else if (wasLive || live) {
                            // Only a stop refused them. What buffered while live was false above is delivered and the
                            // handover goes live again, as it was, by this call only once the wait ended, and by the
                            // work the cancelled wait still waited for otherwise. A handover that was not live is
                            // stopped by the last catch-up to return, see the finally below.
                            drainAfterStop = goLiveAgainUnderLock();
                        }
                    }
                } else {
                    if (asked != null) {
                        // The source the marker is read again with, and the asks it is read for, the ones made ready
                        // since the first read included. They stay on the queue until that read has returned, see the
                        // lock section after it
                        asked.answered = 0;
                        source = Objects.requireNonNull(asked.taken);
                    }
                    // Written after the wait rather than before it, because wait() releases this lock, and a
                    // catch-up going live in that window sets live back to true, which would put the replay next to
                    // a live handover. Reading live again here is what makes the two one step.
                    liveWhenReplayStops = wasLive || live;
                    live = false;
                    replayRunning = true;
                    holdsReplayTurn = true;
                    // Cleared again here, not only when this call was entered, because the catch-up it waited for can
                    // have stopped in between. The payloads arriving during this replay belong in its buffer, and a
                    // handover left stopped would drop them.
                    stopped = false;
                }
            }
            if (stoppedBeforeReplay) {
                if (drainAfterStop) {
                    drain = new Drain<>(Cancellation.CANCELLED, null);
                    deliverBufferAndGoLive(drain);
                }
                return CatchUpOutcome.STOPPED;
            }
            if (alreadyFailed != null) {
                throw refusedForDecidedFailure(alreadyFailed);
            }
            if (interrupted) {
                if (drainAfterInterrupt) {
                    // Payloads taken into the buffer while live was false were reported handled or are waited on, so
                    // they are delivered here rather than being left behind a handover that is live again.
                    drain = new Drain<>(Cancellation.CANCELLED, null);
                    deliverBufferAndGoLive(drain);
                }
                return CatchUpOutcome.INTERRUPTED;
            }
            // Read again under the turn, since the catch-up that held the turn while this call waited can have written
            // the marker
            boolean caughtUpUnderTurn = source.isAlreadyCaughtUp();
            handOffAsksOnOtherHandoversBetweenCalls();
            boolean everyAskRefusedUnderTurn = false;
            boolean goLiveAfterRefusal = false;
            Throwable failedUnderTurn = null;
            synchronized (lock) {
                // The asks are taken off the queue here, so a stop or a failure up to this point refuses them. Only the
                // asks the marker was read for, so an ask made ready during that read waits for a read of its own
                // rather than being replayed or answered as caught up without one. A turn that replays nothing leaves
                // the keys and the source of the replay before it
                Claim claim = caughtUpUnderTurn ? Claim.DRAIN : Claim.REPLAY;
                if (!admitUnderLock(claim, failuresWhenCalled, source, asked, kind, false)) {
                    if (asked == null) {
                        // A failure decided during the marker lookup again, which the catch block below ends with
                        failedUnderTurn = latestFailureDecided;
                    } else {
                        // Refused while the marker was read again. Ends the way a stopped replay ends, without starting
                        // one. A handover that was not live is stopped by the last catch-up to return.
                        everyAskRefusedUnderTurn = true;
                        replayRunning = false;
                        goLiveAfterRefusal = liveWhenReplayStops;
                        if (goLiveAfterRefusal) {
                            admitUnderLock(Claim.DRAIN, failuresDecided, null, null, null, false);
                        }
                    }
                } else {
                    if (caughtUpUnderTurn) {
                        // Drains the way a catch-up with nothing to replay does, holding the turn until it returns.
                        replayRunning = false;
                    }
                    if (asked != null) {
                        source = Objects.requireNonNull(asked.taken);
                    }
                }
            }
            if (failedUnderTurn != null) {
                throw refusedForDecidedFailure(failedUnderTurn);
            }
            if (everyAskRefusedUnderTurn) {
                if (goLiveAfterRefusal) {
                    drain = new Drain<>(Cancellation.CANCELLED, null);
                    deliverBufferAndGoLive(drain);
                }
                return CatchUpOutcome.STOPPED;
            }
            if (caughtUpUnderTurn) {
                drain = new Drain<>(source, asked);
                return deliverBufferAndGoLive(drain) ? CatchUpOutcome.CAUGHT_UP : notCaughtUp(drain);
            }
            // Set before the call, since a view can start buffering its replay batch and then throw, and only
            // replayAbandoned() tells it to discard that batch before the drain delivers live payloads to it
            replayOpen = true;
            source.replayStarted();
            handOffAsksOnOtherHandoversBetweenCalls();
            try (Stream<T> history = source.replay()) {
                Iterator<T> replaying = history.iterator();
                while (true) {
                    // Before the history is read again, so an ask the last fold made does not wait for that read
                    handOffAsksOnOtherHandoversBetweenCalls();
                    if (!replaying.hasNext()) {
                        break;
                    }
                    // Checked before the fold rather than after, so a stop takes effect on the payload it arrived for
                    // rather than one later.
                    if (!source.keepReplaying()) {
                        stoppedMidReplay = true;
                        break;
                    }
                    handOffAsksOnOtherHandoversBetweenCalls();
                    T replayed = replaying.next();
                    // Outside the monitor on purpose: only the cache write needs it, neither the caller's fold nor its
                    // key function.
                    K key = dedupKey(replayed);
                    handOffAsksOnOtherHandoversBetweenCalls();
                    synchronized (lock) {
                        // Admitted here, under the lock withdraw() takes, after the key function and every ask, so
                        // a withdrawal that came while either ran stops the replay the way a stop does
                        if (withdrawn) {
                            stoppedMidReplay = true;
                            break;
                        }
                    }
                    deliver.accept(replayed);
                    synchronized (lock) {
                        replayedIds.add(key);
                        markReplayedUnderLock(key);
                        throwIfBufferOverflowedUnderLock();
                    }
                }
            }
            handOffAsksOnOtherHandoversBetweenCalls();
            // Checked again here, once more, even though the loop above already checks it before every fold: that
            // check runs before each payload, never after the last one, so a stop or a cancelled attempt landing
            // while the final fold is still in flight would otherwise reach markCaughtUp() unnoticed, for a
            // history the id's current owner never folded. Reusing keepReplaying() for this, rather than reading
            // it as "only asked before a fold", is deliberate: whatever it means to no longer own the replay, it
            // means the exact same thing whether that is discovered before a fold or right after the last one.
            if (!stoppedMidReplay && !source.keepReplaying()) {
                stoppedMidReplay = true;
            }
            handOffAsksOnOtherHandoversBetweenCalls();
            if (stoppedMidReplay) {
                // No drain, no going live, and no marker. Recording completion here is the one thing that would make
                // the next start skip a history it never finished folding.
                abandonReplayWithoutMasking(source);
                // Closed here, so a failure of the drain below does not tell the view a second time.
                replayOpen = false;
                boolean goLive;
                synchronized (lock) {
                    replayRunning = false;
                    goLive = liveWhenReplayStops;
                    if (goLive) {
                        // Claimed in the lock section that ends the replay, so a catch-up with nothing to replay
                        // arriving now waits for this drain rather than draining next to it.
                        admitUnderLock(Claim.DRAIN, failuresDecided, null, null, null, false);
                    } else {
                        stopUnderLock();
                    }
                }
                if (goLive) {
                    // What buffered while the replay ran reaches the view now that it has thrown its replay batch away.
                    drain = new Drain<>(Cancellation.CANCELLED, null);
                    deliverBufferAndGoLive(drain);
                }
                return CatchUpOutcome.STOPPED;
            }
            // Ordered before the live buffer drain and before markCaughtUp(), so anything a replay-aware view
            // buffered is durable before either runs (ADR 110).
            source.replayCompleted();
            replayOpen = false;
            Throwable failedDuringReplay = null;
            synchronized (lock) {
                // A direct call is compared against the count its turn was taken at, so a failure the source did not
                // stop for refuses it rather than letting it go live and write the marker. An asked run already holds
                // its turn and is not compared here, so a failure during its replay does not stop it marking caught up
                long stamp = asked == null ? failuresWhenReplayTurnTaken : failuresDecided;
                if (admitUnderLock(Claim.DRAIN, stamp, source, null, null, false)) {
                    replayRunning = false;
                } else {
                    failedDuringReplay = latestFailureDecided;
                }
            }
            if (failedDuringReplay != null) {
                throw refusedForDecidedFailure(failedDuringReplay);
            }
            drain = new Drain<>(source, asked);
            boolean wentLive = deliverBufferAndGoLive(drain);
            Drain<T> ended = drain;
            drain = null;
            handOffAsksOnOtherHandoversBetweenCalls();
            // The failure gate covers commits up to go-live. From here ADR 179 governs the marker, which a failure
            // never touches.
            //
            // Written also when a stop, a withdrawal or an interrupt ended the drain, since
            // replayCompleted() has returned and a view may have committed the history there. The next catch-up then
            // starts after that history rather than folding it a second time, as in 0.34.0, where nothing stopped the
            // drain after replayCompleted(). What the drain did not deliver stays in the buffer or is answered as not
            // applied, the way any stop leaves it. A throw the drain ended as a stop writes none, as any throw there
            // did in 0.34.0, see endsAsStopUnderLock(..)
            if (ended.thrownAfterStop == null) {
                source.markCaughtUp();
            }
            return wentLive ? CatchUpOutcome.CAUGHT_UP : notCaughtUp(ended);
        } catch (Throwable e) {
            // Record the failure so a live payload fed after a failed catch-up fails fast instead of buffering until
            // overflow and hiding the error.
            //
            // Every Throwable is recorded, not only a RuntimeException. Its callers no longer release the registration
            // when a catch-up fails (ADR 104), so a failure this engine does not record leaves a handover that keeps
            // buffering live payloads and returning normally, which acknowledges them into a replay that is never
            // coming back. That is the loss the refusal exists to prevent. A NoClassDefFoundError out of the fold is
            // one way it arrives, and a checked exception from a fold written in Kotlin, which declares nothing, is
            // another. An OutOfMemoryError is recorded too, since a replay it cut short is just as incomplete.
            //
            // A failure on an interrupted thread is the exception. A store client can throw on any read once the
            // thread is interrupted, the Mongo driver among them, so the interrupt made it fail rather than the
            // history, and a later catch-up can still replay. It is not recorded. A live handover delivers its buffer
            // below. One that is not live, including one whose drain the interrupt failed, is stopped once the last
            // catch-up returns, which answers every payload a caller waits on as not applied and keeps the rest for
            // the drain after the next replay.
            // A refusal for a failure decided already, because another catch-up failed since this call started or since
            // its replay took the turn, or because the buffer overflowed, so the failure is not decided a second time
            boolean refusedForAnotherFailure = refusesForDecidedFailure(e);
            boolean failedOnInterrupt = !refusedForAnotherFailure && isInterruption();
            // Whether a drain already recorded the failure the run ends with, in the lock section that ended it
            boolean failureRecorded = drain != null && drain.failureRecorded;
            handOffAsksOnOtherHandoversBetweenCalls();
            if (replayOpen) {
                abandonReplayWithoutMasking(source);
            }
            boolean deliverBuffer;
            boolean endsAsStop = false;
            synchronized (lock) {
                if (asked != null && !failedOnInterrupt && drain == null && asked.askedOn == Thread.currentThread()) {
                    // A run that threw before it took its asks off the queue, in its marker lookup say, takes off the
                    // ones it chose that are still eligible, so the throw ends as a stop when none is left, and an ask
                    // made ready during the lookup waits for a lookup of its own. Once taken off, only a stop after
                    // every one of them makes the throw a stop. A drain that throws has decided this already, in the
                    // lock section that ended it. Only the thread running the queue reads or changes what it chose
                    if (asked.answered == 0) {
                        answerEligibleAsksUnderLock(asked, kind, false);
                    }
                    endsAsStop = everyAnsweredAskStoppedUnderLock(asked);
                }
                if (!failedOnInterrupt && !endsAsStop && !refusedForAnotherFailure && !failureRecorded) {
                    // Decided here, though recorded once the drain below ends, so an ask made meanwhile is decided
                    // against this failure rather than refused for it. Refuses every ask made before it, so a runner
                    // waiting for the front ask looks again
                    decideFailureUnderLock(e);
                }
                // Only the call holding the replay turn owns the replay state. One that failed before taking it, its
                // marker lookup say, would otherwise drain or clear the state of a replay another call is running.
                deliverBuffer = holdsReplayTurn && replayRunning && liveWhenReplayStops;
                if (endsAsStop && holdsReplayTurn && replayRunning && !liveWhenReplayStops) {
                    // Ends the way a replay cut short by a stop ends on a handover that was not live
                    stopUnderLock();
                }
                if (holdsReplayTurn) {
                    // Cleared under the lock that read liveWhenReplayStops, so a catch-up with nothing to replay
                    // arriving now drains the buffer itself rather than leaving it to a replay that no longer will,
                    // or waits for the drain below.
                    replayRunning = false;
                }
                if (deliverBuffer) {
                    admitUnderLock(Claim.DRAIN, failuresDecided, null, null, null, false);
                }
            }
            // What the run fails with, the throw it caught or what the drain after a stop threw
            Throwable failure = e;
            if (endsAsStop) {
                // No failure is recorded for the throw, and the handover ends where a stop would have left it
                boolean drainThrew = false;
                if (deliverBuffer) {
                    Drain<T> afterStop = new Drain<>(Cancellation.CANCELLED, null);
                    try {
                        deliverBufferAndGoLive(afterStop);
                    } catch (Throwable drainFailure) {
                        // The drain recorded its failure and refused every waiting caller in the lock section that ended
                        // it, so the run ends with that failure. A flag records that the drain threw, since a view can
                        // throw one shared exception object from both the replay and the drain. The comparison below
                        // only keeps addSuppressed from suppressing an exception under itself
                        drainThrew = true;
                        failureRecorded = afterStop.failureRecorded;
                        failure = drainFailure;
                        if (drainFailure != e) {
                            drainFailure.addSuppressed(e);
                        }
                    }
                }
                if (!drainThrew) {
                    logThrownAfterStop(e);
                    return CatchUpOutcome.STOPPED;
                }
                // The drain already ran. One that threw on an interrupted thread recorded nothing, so the run ends the
                // way an interrupt ends it
                deliverBuffer = false;
                failedOnInterrupt = isInterruption();
            }
            if (deliverBuffer) {
                // A payload taken into the buffer during a replay on a live handover was reported handled or is
                // waited on, so it is delivered before the failure makes this handover refuse everything after it.
                // The drain records the failure in the lock section that ends it, so a payload from outside that
                // waited for this drain is refused rather than delivered live next to a failed catch-up. One that
                // failed on an interrupt is not recorded, and its drain goes live.
                Source<T> failed = source;
                Drain<T> afterFailure = new Drain<>(() -> !failed.keepReplaying(), failedOnInterrupt ? null : e);
                try {
                    deliverBufferAndGoLive(afterFailure);
                } catch (Throwable deliveryFailure) {
                    // Skip the instance itself. A view can throw one shared exception object from both the replay and
                    // the drain, and addSuppressed refuses to suppress an exception under itself. The
                    // IllegalArgumentException it throws would escape before the failure below is recorded, so the
                    // catch-up would not refuse the payloads after it.
                    if (deliveryFailure != e) {
                        e.addSuppressed(deliveryFailure);
                    }
                }
                failureRecorded = afterFailure.failureRecorded;
                afterDrainOfFailedReplay.run();
            }
            if (failedOnInterrupt) {
                synchronized (lock) {
                    if (holdsReplayTurn) {
                        replayRunning = false;
                    }
                    if (asked != null) {
                        asked.left = true;
                    }
                }
                // Set again in case replayAbandoned() or the drain above cleared it, since the caller still has to see
                // it.
                Thread.currentThread().interrupt();
                if (asked != null) {
                    return CatchUpOutcome.STOPPED;
                }
                throw sneakyThrow(failure);
            }
            synchronized (lock) {
                if (holdsReplayTurn) {
                    replayRunning = false;
                }
                if (refusedForAnotherFailure) {
                    // A refusal wrapping a failure decided already is not a failure of its own, so nothing is recorded
                    // for it. One decided and not yet recorded refuses the callers in the buffer when it is recorded
                    if (catchUpFailure != null) {
                        answerAwaitedInBuffer(Answer.REFUSED, catchUpFailure);
                    }
                } else if (!failureRecorded) {
                    // Decided in the lock section after the throw, unless the throw ended as a stop and this is what
                    // the drain after it threw
                    recordFailureUnderLock(failure, !endsAsStop);
                }
            }
            throw sneakyThrow(failure);
        } finally {
            try {
                if (enteredOwnCall) {
                    exitOwnCall();
                }
            } finally {
                boolean drainsLeftBuffer;
                synchronized (lock) {
                    if (holdsReplayTurn) {
                        replayTurnHeld = false;
                    }
                    catchUpsInProgress--;
                    // A turn given back can be the last live work a cancelled catch-up left going live to, and so can a
                    // drain this call ran that ended without going live
                    drainsLeftBuffer = claimDrainLeftForLiveWorkUnderLock();
                    // The last catch-up to return stops a handover that is neither live nor failed, so no waiting
                    // payload goes unanswered. An interrupted catch-up that is not the last to return does not stop it,
                    // and neither does one that returns while live work it left going live to still runs.
                    if (catchUpsInProgress == 0 && !live && !draining && !liveWhenLiveWorkEnds && catchUpFailure == null) {
                        stopUnderLock();
                    }
                    lock.notifyAll();
                }
                if (drainsLeftBuffer) {
                    deliverBufferLeftForLiveWork();
                }
            }
        }
    }

    // Why a drain with a source ended without going live. An asked run answers an interrupt as a stop, the way a run
    // that fails on an interrupt does, and leaves its asks for a later call
    private static CatchUpOutcome notCaughtUp(Drain<?> drain) {
        return drain.interrupted && drain.asked == null ? CatchUpOutcome.INTERRUPTED : CatchUpOutcome.STOPPED;
    }

    // Rethrows what a catch-up caught unchanged, a checked exception a Kotlin fold threw included, without wrapping it
    @SuppressWarnings("unchecked")
    private static <X extends Throwable> RuntimeException sneakyThrow(Throwable throwable) throws X {
        throw (X) throwable;
    }

    // Guarded so that a source's own replayAbandoned() throwing cannot replace the failure (or stop) that made the
    // engine call it in the first place; the contract asks the source not to throw here, but this engine does not
    // trust that.
    private void abandonReplayWithoutMasking(Source<T> source) {
        // A view that buffers during a replay discards that buffer here, so a key the replay left behind would
        // suppress the only copy of an event the read model never got. Forgetting it costs a view that wrote through
        // a second delivery, which at-least-once delivery allows.
        synchronized (lock) {
            forgetReplayedUnderLock();
            this.source = null;
        }
        try {
            source.replayAbandoned();
        } catch (Throwable ignored) {
        }
    }

    // Assumes lock is held. Releases it while it waits for every live delivery, replay callback and replay already
    // running, so the replay about to start is the only thing writing to the view. None starts meanwhile, since live
    // is false. A catch-up that is replaying is waited for like the rest, through its drain and its marker: one that
    // finishes takes the handover live, and a second replay running past that point would have live payloads folded
    // next to it and thrown away if it stops.
    // Ends on the caller's cancellation and on an interrupt, so a caller stopping or shutting this down is not held by a
    // fold that never returns. The interrupt stays on the thread for whoever asked for it.
    private WaitEnd awaitLiveDeliveriesUnderLock(Cancellation cancellation) {
        return awaitUnderLock(this::liveDeliveriesRunningUnderLock, cancellation);
    }

    // Assumes lock is held. Releases it while running answers true. Ends early once the caller's cancellation answers
    // true, asked each time the wait wakes and at least every LiveFeedFence.CHECK_INTERVAL_MILLIS, so a stop its source
    // answers needs no wake from the stopping thread. Ends too when the wait was interrupted, leaving the interrupt on
    // the thread.
    private WaitEnd awaitUnderLock(BooleanSupplier running, Cancellation cancellation) {
        while (running.getAsBoolean()) {
            if (cancellation.cancelledUnderLock()) {
                return WaitEnd.CANCELLED;
            }
            try {
                lock.wait(LiveFeedFence.CHECK_INTERVAL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return WaitEnd.INTERRUPTED;
            }
        }
        return WaitEnd.ENDED;
    }

    private boolean liveDeliveriesRunningUnderLock() {
        return !inFlight.isEmpty() || replayCallbacksRunning > 0 || draining || replayTurnHeld;
    }

    // Assumes lock is held. Releases it until no catch-up holds the replay turn and no drain runs, including every one
    // that starts while this waits. Ends early on the caller's cancellation, and when the wait was interrupted, leaving
    // the interrupt on the thread.
    private WaitEnd awaitNoTurnOrDrainUnderLock(Cancellation cancellation) {
        return awaitUnderLock(() -> replayTurnHeld || draining, cancellation);
    }

    // Assumes lock is held. Takes a handover that was live when a catch-up took live away back to live, for a catch-up
    // a stop refused before its replay. Answers whether the caller drains now, the drain claimed
    // here, which it does only when no live work runs. A caller whose wait was cancelled never finds that, since the
    // wait ended on its cancellation while that work ran, so it folds nothing.
    private boolean goLiveAgainUnderLock() {
        if (live || liveDeliveriesRunningUnderLock()) {
            leaveGoingLiveToRunningWorkUnderLock();
            return false;
        }
        admitUnderLock(Claim.DRAIN, failuresDecided, null, null, null, false);
        return true;
    }

    // Assumes lock is held, and that live work runs. Leaves a handover that was live when a catch-up took live away to
    // go live again once that work ends, for a catch-up that returns without waiting for it. A replay or drain running
    // now takes what buffered when it ends, even if it is stopped, and a second drain next to it would deliver out of
    // order. Otherwise the thread that ends the last live delivery, replay callback or replay turn drains, see
    // claimDrainLeftForLiveWorkUnderLock().
    private void leaveGoingLiveToRunningWorkUnderLock() {
        if (live) {
            // A catch-up went live during the wait, for its own caller
            return;
        }
        if (replayRunning || draining) {
            liveWhenReplayStops = true;
        } else {
            liveWhenLiveWorkEnds = true;
        }
    }

    // Assumes lock is held. Called wherever a live delivery, a replay callback or a replay turn ends. Claims the drain a
    // catch-up left for the live work to end once the last of it has, and answers whether the calling thread runs it
    // now, see deliverBufferLeftForLiveWork(). The live deliveries are over by then, so its wait for the live delivery
    // of a key it holds never waits, and it is the one drain, which keeps the buffer's order.
    private boolean claimDrainLeftForLiveWorkUnderLock() {
        if (!liveWhenLiveWorkEnds || liveDeliveriesRunningUnderLock()) {
            return false;
        }
        liveWhenLiveWorkEnds = false;
        if (live || catchUpFailure != null || withdrawn) {
            // A withdrawn handover stays stopped, since it admits no fold
            return false;
        }
        stopped = false;
        admitUnderLock(Claim.DRAIN, failuresDecided, null, null, null, false);
        return true;
    }

    // Runs the drain claimDrainLeftForLiveWorkUnderLock() claimed, outside the lock and inside this handover's own
    // code, so a payload a fold feeds buffers behind it. No caller's call is this drain, so what it throws is logged
    // rather than thrown at a caller whose own payload it is not. A failure it records refuses every payload after it.
    // An interrupt the delivery left on this thread is the delivery's, not this drain's, so it is put aside while the
    // drain runs and put back after. One that ends it not live, an interrupt a fold makes say, leaves the handover
    // stopped the way the last catch-up to return leaves one.
    private void deliverBufferLeftForLiveWork() {
        boolean interruptLeftByDelivery = Thread.interrupted();
        enterOwnCall();
        try {
            deliverBufferAndGoLive(new Drain<>(Cancellation.NONE, null));
        } catch (VirtualMachineError fatal) {
            throw fatal;
        } catch (Throwable e) {
            log.warn("The drain that took the {} live again after a catch-up returned without it threw.", describe(), e);
        } finally {
            exitOwnCall();
            synchronized (lock) {
                if (!live && catchUpsInProgress == 0 && !draining && !liveWhenLiveWorkEnds && catchUpFailure == null) {
                    stopUnderLock();
                }
            }
            if (interruptLeftByDelivery) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // Assumes lock is held. Takes a handover that was live when a catch-up took live away back to live on the calling
    // thread, for a catch-up an interrupt ended. Unlike a stop, an interrupt is not a call to end what the handover
    // does, so this call drains next to the live work still running, and a payload whose key that work holds leaves
    // the handover not live for the next catch-up, see catchUp(Source). Answers whether the caller drains now
    private boolean goLiveAgainOnThisThreadUnderLock() {
        if (live) {
            // A catch-up went live during the wait, for its own caller
            return false;
        }
        if (replayRunning || draining) {
            liveWhenReplayStops = true;
            return false;
        }
        admitUnderLock(Claim.DRAIN, failuresDecided, null, null, null, false);
        return true;
    }

    // How a wait for what a catch-up must not run next to ended
    private enum WaitEnd {
        ENDED, INTERRUPTED, CANCELLED
    }

    // What ends one caller's wait for another call's replay or drain, or for a live delivery, besides an interrupt.
    // Asked under the lock each time the wait wakes, so every such wait takes one and a stop of its own caller ends it.
    // It must not block and must not call into this handover
    @FunctionalInterface
    private interface Cancellation {
        // A caller already stopped or interrupted
        Cancellation CANCELLED = () -> true;
        // A drain no caller's stop ends, the one the thread ending the last live work runs. A withdrawal still stops
        // it, see withdraw()
        Cancellation NONE = () -> false;

        boolean cancelledUnderLock();
    }

    private void deliverLive(T payload, @Nullable K deliverKey, @Nullable Source<T> replayedBy) {
        try {
            if (deliverKey != null) {
                deliverOutsideLock(payload, deliverKey);
            } else if (replayedBy != null) {
                reportAlreadyDeliveredByReplay(replayedBy, payload);
            }
        } finally {
            runCatchUpsAskedByOwnCode(false);
        }
    }

    // Puts a catch-up asked for from inside the code of any handover, which every wait, drain and replay here could be
    // waiting for, at the back of the queue, not ready. Nothing else changes here, and the marker is not read. Asked
    // from outside this handover's own code, the thread makes it ready once the call that asked and every fold or
    // callback around it have returned, between the calls of the catch-up it runs or after its outermost call. Asked
    // from inside it, the outermost call into this handover does once it has returned.
    private void askFromHandoverCode(Source<T> source, AskKind kind) {
        synchronized (lock) {
            if (askedByOwnCode == null) {
                askedByOwnCode = new AskedCatchUp<>();
            }
            // Later than every ask in the queue, even within one tick of the clock, so the asks are in the order of
            // askedAt with no two the same, see placeOfUnderLock(..)
            List<Ask<T>> asks = askedByOwnCode.asks;
            long askedAt = System.nanoTime();
            if (!asks.isEmpty() && askedAt - asks.get(asks.size() - 1).askedAt() <= 0) {
                askedAt = asks.get(asks.size() - 1).askedAt() + 1;
            }
            // Each ask answers keepReplaying() and a failure for itself
            Ask<T> ask = new Ask<>(source, kind, Thread.currentThread(), failuresDecided, stopsAsked, askedAt);
            askedByOwnCode.asks.add(ask);
            askedByOwnCode.notReady.add(ask);
        }
        Set<BlockingHandover<?, ?>> asked = askedFromHandoverCode.get();
        if (asked == null) {
            asked = new LinkedHashSet<>();
            askedFromHandoverCode.set(asked);
        }
        asked.add(this);
    }

    // Hands the asks of every other handover this thread asked on from inside handover code to a thread of its own per
    // handover, so a replay that waits on one of them holds up neither this thread nor another one's replay. Called once
    // the thread has left every handover's code. A thread that does not start is logged by
    // handOffCatchUpsAskedByOwnCode() and leaves its asks for the next call into that handover, and it does not keep
    // the others from starting.
    private void handOffAsksOnOtherHandovers() {
        Set<BlockingHandover<?, ?>> asked = askedFromHandoverCode.get();
        if (asked == null) {
            return;
        }
        askedFromHandoverCode.remove();
        for (BlockingHandover<?, ?> handover : asked) {
            if (handover == this) {
                continue;
            }
            try {
                handover.handOffCatchUpsAskedByOwnCode();
            } catch (Throwable alreadyLogged) {
                // Logged where it was thrown, and the asks stay for the next call into that handover
            }
        }
    }

    // Called by the catch-up this thread runs, between its own calls, so outside every fold and every Source callback.
    // The asks a fold or callback of that catch-up made on another handover go to a thread of their own here, before
    // the catch-up waits, reads its marker or its history, folds, calls its source again or returns, so a replay that
    // stalls on its store holds none of them up. Nothing is handed off while the call that asked, or any fold or
    // callback around it, is still running, since the code that asked can still deliver to that handover. The asks on
    // the handover that runs the catch-up wait for it to return, see runCatchUpsAskedByOwnCode(..). A drain that runs
    // inside a fold or callback of another handover hands off nothing, since that fold can still deliver to the
    // handover it asked on. The thread ending the last live delivery runs such a drain. The outermost call into a
    // handover runs or hands off the asks once it returns.
    private void handOffAsksOnOtherHandoversBetweenCalls() {
        Set<BlockingHandover<?, ?>> asked = askedFromHandoverCode.get();
        if (asked == null || !Objects.equals(callsIntoAnyHandover.get(), 1)) {
            return;
        }
        for (BlockingHandover<?, ?> handover : List.copyOf(asked)) {
            if (handover != this) {
                handover.forgetAskedOnThisThread();
                handover.handOffAsksOfThisHandoverQuietly();
            }
        }
    }

    // For a caller that throws nothing for the asks of this handover. A thread that does not start is logged by
    // handOffCatchUpsOfThisHandover() and leaves the asks for the next call into this handover.
    private void handOffAsksOfThisHandoverQuietly() {
        try {
            handOffCatchUpsOfThisHandover();
        } catch (Throwable alreadyLogged) {
            // Logged where it was thrown
        }
    }

    // Takes this handover out of the ones this thread asked on, since the caller is about to run or hand off its asks.
    private void forgetAskedOnThisThread() {
        Set<BlockingHandover<?, ?>> asked = askedFromHandoverCode.get();
        if (asked != null && asked.remove(this) && asked.isEmpty()) {
            askedFromHandoverCode.remove();
        }
    }

    // For acceptIfLive(..), whose caller never waits for a replay, for a catch-up whose wait was interrupted, whose
    // thread must not wait for one either, since a fold can have cleared its flag, and for the asks of another handover
    // this thread left through. The asks this thread would run go to a thread of their own, in the same record and
    // order, and that thread runs them the way runCatchUpsAskedByOwnCode(..) does. An ask another thread runs is left
    // to it. Nothing goes while the thread is still inside some handover's code, since the code that asked can still
    // deliver to this handover. The catch-up that thread runs hands them off between its calls, see
    // handOffAsksOnOtherHandoversBetweenCalls(), and otherwise the outermost call does once it has returned.
    private void handOffCatchUpsAskedByOwnCode() {
        if (callsIntoAnyHandover.get() != null) {
            return;
        }
        forgetAskedOnThisThread();
        try {
            handOffCatchUpsOfThisHandover();
        } finally {
            handOffAsksOnOtherHandovers();
        }
    }

    // Assumes lock is held. Makes the asks this thread made on this handover ready, in their place in the queue, so a run
    // can take them. The caller does this only once the code that made them, and every fold or callback around it, has
    // returned. Wakes a runner waiting for the front ask, and answers whether the front ask is one of them.
    private boolean markAsksOfThisThreadReadyUnderLock() {
        Thread current = Thread.currentThread();
        AskedCatchUp<T> asked = askedByOwnCode;
        if (asked == null || asked.asks.isEmpty()) {
            return false;
        }
        boolean frontWasNotReady = asked.notReady.contains(asked.asks.get(0));
        // Gives up the asks past their wait before the asks of this thread stop holding them up, so such an ask is given
        // up whether this thread or the one started for the queue takes the lock first
        giveUpAsksHeldUpPastTheirWaitUnderLock(asked);
        // The first ask left not ready once this thread's asks are ready, the one every held-up ask is behind
        Ask<T> firstLeftNotReady = null;
        for (Ask<T> ask : asked.notReady) {
            if (ask.askedBy() != current && eligibleUnderLock(ask)
                && (firstLeftNotReady == null || ask.askedAt() - firstLeftNotReady.askedAt() < 0)) {
                firstLeftNotReady = ask;
            }
        }
        boolean madeReady = false;
        Ask<T> firstHeldUp = null;
        Iterator<Ask<T>> notReady = asked.notReady.iterator();
        while (notReady.hasNext()) {
            Ask<T> ask = notReady.next();
            if (ask.askedBy() == current) {
                notReady.remove();
                madeReady = true;
                if (firstLeftNotReady != null && ask.askedAt() - firstLeftNotReady.askedAt() > 0
                    && (firstHeldUp == null || ask.askedAt() - firstHeldUp.askedAt() < 0)) {
                    firstHeldUp = ask;
                }
            }
        }
        if (firstLeftNotReady == null) {
            // Only an ask not ready holds up the asks behind it
            asked.mayHoldUp = false;
        } else if (asked.mayHoldUp && asked.heldUpUntil - ASK_WAIT.toNanos() - firstLeftNotReady.askedAt() < 0) {
            // The ask whose deadline is kept is in front of every ask left not ready, so nothing holds it up any more,
            // and the asks are looked at for the deadline of the first one still held up
            lookAtAsksHeldUpUnderLock(asked);
        } else if (firstHeldUp != null
                   && (!asked.mayHoldUp || firstHeldUp.askedAt() + ASK_WAIT.toNanos() - asked.heldUpUntil < 0)) {
            // Only an ask of this thread behind an ask left not ready starts to be held up here
            asked.heldUpUntil = firstHeldUp.askedAt() + ASK_WAIT.toNanos();
            asked.mayHoldUp = true;
        }
        if (madeReady) {
            lock.notifyAll();
        }
        return frontWasNotReady && !asked.notReady.contains(asked.asks.get(0));
    }

    private void handOffCatchUpsOfThisHandover() {
        Thread runner = null;
        AskedCatchUp<T> asked = null;
        try {
            synchronized (lock) {
                markAsksOfThisThreadReadyUnderLock();
                asked = askedByOwnCode;
                // A queue with no ready ask has nothing to run, and the thread that makes one ready runs it
                if (asked == null || asked.notReady.size() == asked.asks.size()
                    || (asked.askedOn != null && asked.askedOn != Thread.currentThread())) {
                    return;
                }
                // Built inside this try, since building it runs the childValue(..) of every inherited thread-local,
                // which can throw
                runner = Thread.ofVirtual().name("occurrent-asked-catch-up-" + describe())
                        .unstarted(() -> runCatchUpsAskedByOwnCode(false));
                asked.askedOn = runner;
                asked.startedRunner = runner;
            }
            startAskedCatchUpThread.accept(runner);
        } catch (Throwable e) {
            if (asked == null) {
                throw e;
            }
            // A thread that never ran must not keep the asks, and neither must this thread, which returns from the
            // handover here, or every later call finds them taken and no ask from this handover's own code replays again. Left
            // without a thread, they are taken over by a later call the way the asks an interrupt leaves are, see
            // catchUp(..).
            synchronized (lock) {
                if (asked.askedOn == runner || asked.askedOn == Thread.currentThread()) {
                    asked.askedOn = null;
                }
                lock.notifyAll();
            }
            log.warn("A catch-up that the own code of the {} asked for is left for the next call into it, because "
                    + "the thread that was to run it did not start.", describe(), e);
            throw e;
        }
    }

    // Runs once the calling thread has left every handover's code, so the replay no longer waits for it. The asks on
    // every other handover the thread asked on go to a thread of their own before the asks of this handover run on
    // this thread, so a replay here that waits on its store holds none of them up. The ones asked during a catch-up of
    // this handover went between its calls, see handOffAsksOnOtherHandoversBetweenCalls(), and the ones asked while
    // it runs here go before each of its runs and once it is done. A failure is recorded by the catch-up and refuses
    // every later payload, unless the thread is interrupted. It is thrown only when throwFailure is set, since the
    // code that asked was told true and a live payload's caller has its payload applied.
    private void runCatchUpsAskedByOwnCode(boolean throwFailure) {
        if (callsIntoAnyHandover.get() != null) {
            return;
        }
        forgetAskedOnThisThread();
        try {
            runCatchUpsOfThisHandover(throwFailure);
        } finally {
            handOffAsksOnOtherHandovers();
        }
    }

    private void runCatchUpsOfThisHandover(boolean throwFailure) {
        while (true) {
            // Asked from the end of the run before, after the last hand-off inside it
            handOffAsksOnOtherHandovers();
            AskedCatchUp<T> asked;
            Ask<T> front;
            boolean gaveUpWaiting;
            boolean handToAThreadOfItsOwn;
            Source<T> answering = null;
            synchronized (lock) {
                boolean madeFrontReady = markAsksOfThisThreadReadyUnderLock();
                asked = askedByOwnCode;
                if (asked == null) {
                    return;
                }
                if (asked.askedOn == null || (madeFrontReady && asked.askedOn == asked.waitingForFront)) {
                    // Free, left by a run that was interrupted, or held by a thread started for the queue that waits
                    // for the front ask this thread just made ready. Taking that one over runs the asks before this
                    // call returns, the same as when nobody held them. Never while that thread runs, since its run
                    // still holds the asks it answered. A failure on an interrupted thread is not recorded, so this
                    // thread takes it over whether it is interrupted or not.
                    asked.askedOn = Thread.currentThread();
                }
                if (asked.askedOn != Thread.currentThread()) {
                    return;
                }
                // Only a thread started for the queue waits for the front ask. The caller of a handover method returns
                // without waiting for another thread's code, which can itself be waiting for that caller
                front = awaitReadyFrontUnderLock(asked, asked.startedRunner == Thread.currentThread());
                gaveUpWaiting = front == null && asked.gaveUp;
                handToAThreadOfItsOwn = front == null && !gaveUpWaiting && asked.askedOn == null && askedByOwnCode == asked;
                if (front != null) {
                    // The marker is read with the source the replay and the marker write use, the one of the last ask
                    // the run answers, rather than the front ask's own. That read can ask again, and an ask made by
                    // the front ask's source would replay a second time. The asks stay on the queue until the run takes
                    // the replay turn or claims the drain
                    answering = answerEligibleAsksUnderLock(asked, front.kind(), true);
                    asked.answered = 0;
                }
            }
            if (front == null) {
                if (gaveUpWaiting) {
                    letGoOfAnswered(asked);
                } else if (handToAThreadOfItsOwn) {
                    handOffAsksOfThisHandoverQuietly();
                }
                return;
            }
            try {
                catchUpNow(Objects.requireNonNull(answering), front.kind(), asked);
            } catch (Throwable e) {
                boolean gaveUp = letGoOfAnswered(asked);
                if (throwFailure) {
                    if (!gaveUp) {
                        // The failure just recorded refuses any ask still waiting on this thread.
                        runCatchUpsAskedByOwnCode(false);
                    }
                    throw e;
                }
                log.error("A catch-up that handover code asked for on the {} failed. It ran for a call that "
                        + "fed a payload or for code inside another handover, so the failure is logged rather than "
                        + "thrown, and it is recorded like that of any failed catch-up.",
                        describe(), e);
                if (gaveUp) {
                    return;
                }
                continue;
            }
            beforeAskedRunLetsGo.run();
            if (letGoOfAnswered(asked)) {
                return;
            }
        }
    }

    private String describe() {
        return id == null ? noun : noun + " '" + id + "'";
    }

    // Assumes lock is held. Returns the front ask once it is ready, after dropping the refused asks in front of it. A
    // thread that may wait waits for the front ask while a ready ask is behind it. Code that never returns would hold
    // those asks for good, so the thread gives up each ready ask once ASK_WAIT has passed since that ask was made, and
    // logs an error the way the catch-up subscription models log a lifecycle call held up by an action that did not
    // return. Once no ready ask is left, it returns, and the thread that makes the front ask ready runs it. No ask that
    // waited past ASK_WAIT behind the front ask is left once the front ask is ready, since the thread that made it ready
    // gave them up first, see markAsksOfThisThreadReadyUnderLock(). Null when there is nothing to run now, with the
    // record gone when no ask is left.
    private @Nullable Ask<T> awaitReadyFrontUnderLock(AskedCatchUp<T> asked, boolean mayWait) {
        while (true) {
            // Refused asks are dropped before they reach the run, ready or not, so the counts below are of asks still
            // to run, see everyAskRefusedUnderLock(..)
            dropRefusedAsksUnderLock(asked);
            if (asked.asks.isEmpty()) {
                askedByOwnCode = null;
                return null;
            }
            Ask<T> front = asked.asks.get(0);
            if (!asked.notReady.contains(front)) {
                return front;
            }
            if (!mayWait && asked.notReady.size() < asked.asks.size()) {
                // Left to a thread of its own, which the caller starts
                asked.askedOn = null;
                return null;
            }
            long left = asked.notReady.size() == asked.asks.size() ? 0 : giveUpAsksHeldUpPastTheirWaitUnderLock(asked);
            if (left == 0) {
                // No ready ask is left to wait for, and the thread that makes one ready runs it
                asked.askedOn = null;
                return null;
            }
            asked.waitingForFront = Thread.currentThread();
            try {
                lock.wait(Math.max(1, left / 1_000_000));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (asked.askedOn == Thread.currentThread()) {
                    // Gives up its own asks the way a run interrupted where it has to wait does, see
                    // letGoOfAnswered(..). Taken over, it has no run left to give up
                    asked.gaveUp = true;
                }
                return null;
            } finally {
                if (asked.waitingForFront == Thread.currentThread()) {
                    asked.waitingForFront = null;
                }
            }
            if (asked.askedOn != Thread.currentThread()) {
                // Taken over by the thread that made the front ask ready
                return null;
            }
        }
    }

    // Assumes lock is held. Gives up each ready ask held up by an ask not ready in front of it once ASK_WAIT has passed
    // since it was made, and not before, so a later ask moves no deadline, and logs them. An ask not ready yet is never
    // given up, and a refused ask holds up nothing. Returns the nanoseconds until the next held-up ask may be given up,
    // or 0 when no ready ask is held up.
    private long giveUpAsksHeldUpPastTheirWaitUnderLock(AskedCatchUp<T> asked) {
        // The queue is looked at only once the deadline kept has passed, so a call with no ask past its wait costs the
        // same however long the queue is
        if (!asked.mayHoldUp) {
            return 0;
        }
        long left = asked.heldUpUntil - System.nanoTime();
        return left > 0 ? left : lookAtAsksHeldUpUnderLock(asked);
    }

    // Assumes lock is held. The asks held up are the ready ones behind the first eligible ask not ready, so the look
    // starts there. It gives up the held-up asks past their wait, stops at the first one within it and keeps that
    // ask's deadline, since every ask behind it was made later. A look costs the asks not ready, the asks given up and
    // one more, however many ready asks are in front, and moves the asks behind the last one given up once.
    private long lookAtAsksHeldUpUnderLock(AskedCatchUp<T> asked) {
        long now = System.nanoTime();
        Ask<T> firstNotReady = null;
        for (Ask<T> ask : asked.notReady) {
            asksLookedAtForTheirWait++;
            if (eligibleUnderLock(ask) && (firstNotReady == null || ask.askedAt() - firstNotReady.askedAt() < 0)) {
                firstNotReady = ask;
            }
        }
        long left = 0;
        int givenUp = 0;
        if (firstNotReady != null) {
            // Kept asks move up over the given-up ones and the gap is cut out once, so no ask moves twice
            int size = asked.asks.size();
            InOrderCompaction<Ask<T>> compaction = new InOrderCompaction<>(asked.asks, placeOfUnderLock(asked, firstNotReady) + 1);
            while (compaction.next() < size) {
                Ask<T> ask = compaction.peek();
                asksLookedAtForTheirWait++;
                if (!eligibleUnderLock(ask) || asked.notReady.contains(ask)) {
                    compaction.keep();
                    continue;
                }
                long leftForAsk = ask.askedAt() + ASK_WAIT.toNanos() - now;
                if (leftForAsk > 0) {
                    left = leftForAsk;
                    break;
                }
                compaction.drop();
                givenUp++;
            }
            compaction.cut();
        }
        asked.mayHoldUp = left != 0;
        asked.heldUpUntil = now + left;
        if (givenUp > 0) {
            log.error("{} catch-up or go-live calls that handover code made on the {} waited {} ms for the code "
                    + "that made a call before them to return, and are given up. That code may be waiting for "
                    + "them. Don't wait inside a fold or a callback for a catch-up asked for on another thread. "
                    + "Call catchUp or goLive again.", givenUp, describe(), ASK_WAIT.toMillis());
        }
        return left;
    }

    // Where an ask is in the queue, found by when it was made, since the asks are in the order of askedAt with no two
    // the same, see askFromHandoverCode(..)
    private static <T> int placeOfUnderLock(AskedCatchUp<T> asked, Ask<T> ask) {
        int low = 0;
        int high = asked.asks.size() - 1;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (asked.asks.get(middle).askedAt() - ask.askedAt() < 0) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }

    // Assumes lock is held. Drops the refused asks the run chose and answers whether no ask of the kind is left to take,
    // without taking any, so the run ends before it takes live away or the replay turn. Dropping an ask before it is
    // taken off changes no answer, because a refusal is final. stopsAsked and failuresDecided only grow, so an ask a
    // stop or a failure came after is refused at every later moment too.
    private boolean everyAskRefusedUnderLock(AskedCatchUp<T> asked, AskKind kind) {
        boolean refused = answerEligibleAsksUnderLock(asked, kind, false) == null;
        asked.answered = 0;
        return refused;
    }

    // Assumes lock is held. Drops every refused ask after the ones a run chose, ready or not, since a refusal is final
    // and a refused ask never runs, whether its code has returned or not. Only after them, since chosen and answered
    // count asks from the first.
    private void dropRefusedAsksUnderLock(AskedCatchUp<T> asked) {
        int size = asked.asks.size();
        InOrderCompaction<Ask<T>> compaction = new InOrderCompaction<>(asked.asks, asked.chosen);
        while (compaction.next() < size) {
            Ask<T> ask = compaction.peek();
            if (eligibleUnderLock(ask)) {
                compaction.keep();
            } else {
                asked.notReady.remove(ask);
                compaction.drop();
            }
        }
        compaction.cut();
    }

    // Where an ask is decided against the stops and the failures decided, as it is taken off the queue. Drops every
    // refused ask from the front on, answers the eligible asks of the kind up to the first one of another kind or
    // the first one not ready, and returns one source for all of them. Null when none is left. A go-live, the drain
    // after a marker found, the replay and its drain all act through that source. With takeReady it looks at every
    // ask, otherwise only at the chosen ones, and the asks it answers are the chosen ones after it.
    private @Nullable Source<T> answerEligibleAsksUnderLock(AskedCatchUp<T> asked, AskKind kind, boolean takeReady) {
        asked.answered = 0;
        int end = takeReady ? asked.asks.size() : asked.chosen;
        List<Source<T>> sources = new ArrayList<>();
        InOrderCompaction<Ask<T>> compaction = new InOrderCompaction<>(asked.asks, 0);
        while (compaction.next() < end) {
            Ask<T> ask = compaction.peek();
            if (!eligibleUnderLock(ask)) {
                asked.notReady.remove(ask);
                compaction.drop();
            } else if (!asked.notReady.contains(ask) && ask.kind() == kind) {
                sources.add(new StopBound(ask));
                compaction.keep();
            } else {
                break;
            }
        }
        compaction.cut();
        asked.answered = compaction.kept();
        asked.chosen = asked.answered;
        if (sources.isEmpty()) {
            return null;
        }
        return sources.size() == 1 ? sources.get(0) : new AskedSources<>(sources);
    }

    // Whether a stop came after every ask the run took off the queue, so a throw ends it the way a stop ends it and
    // changes nothing on their behalf.
    private boolean everyAnsweredAskStoppedUnderLock(AskedCatchUp<T> asked) {
        for (int i = 0; i < asked.answered; i++) {
            if (!stoppedSince(asked.asks.get(i).stopsWhenAsked())) {
                return false;
            }
        }
        return true;
    }

    // Whether an ask taken off the queue now is answered. A stop after it refuses it, and so does a failure decided after
    // it. An ask made on a handover that had already failed is not refused for that failure.
    private boolean eligibleUnderLock(Ask<T> ask) {
        return !stoppedSince(ask.stopsWhenAsked()) && ask.failuresWhenAsked() == failuresDecided;
    }

    // Read without the lock by StopBound, which is why stopsAsked is volatile
    private boolean stoppedSince(long stopsWhenAsked) {
        return stopsWhenAsked != stopsAsked;
    }

    // Answers whether the run gave up or left its asks, and so runs no further asks before it returns. It gave up
    // when its thread was interrupted where it had to wait, before it took its asks off the queue. The thread gives up
    // every ask made on it, the drain's included. The other threads were told true, so their asks stay for the next
    // thread that returns from a call into this handover. It left its asks when it failed on an interrupted thread,
    // before or after it took them off. Every ask it answered stays for that next thread too, in its place at the front.
    private boolean letGoOfAnswered(AskedCatchUp<T> asked) {
        boolean gaveUp;
        boolean left;
        boolean gaveUpOwnAsks = false;
        synchronized (lock) {
            // The asks the run's own code made on this handover, which waited for it to return
            markAsksOfThisThreadReadyUnderLock();
            if (asked.askedOn != Thread.currentThread()) {
                // Another thread runs the queue, and the asks it answered and chose are its own
                return false;
            }
            gaveUp = asked.gaveUp;
            left = asked.left;
            if (gaveUp) {
                Thread current = Thread.currentThread();
                gaveUpOwnAsks = asked.asks.removeIf(ask -> ask.askedBy() == current);
                if (gaveUpOwnAsks && asked.mayHoldUp) {
                    // The ask whose deadline is kept may be one of them
                    lookAtAsksHeldUpUnderLock(asked);
                }
                asked.gaveUp = false;
                asked.askedOn = null;
            } else if (left) {
                asked.left = false;
                asked.askedOn = null;
            } else {
                asked.asks.subList(0, Math.min(asked.answered, asked.asks.size())).clear();
            }
            asked.answered = 0;
            asked.chosen = 0;
            if (askedByOwnCode == asked && asked.asks.isEmpty()) {
                askedByOwnCode = null;
            }
        }
        if (gaveUpOwnAsks) {
            log.warn("A catch-up that the own code of the {} asked for on this thread did not replay, because the "
                    + "thread was interrupted where the catch-up had to wait. Call catchUp again to replay the "
                    + "history.", describe());
        } else if (gaveUp || left) {
            warnLeftForLaterCall();
        }
        return gaveUp || left;
    }

    // Only the interrupt flag is read. The MongoDB driver leaves it set when it fails on an interrupt, and an
    // interruptible NIO channel sets it along with its ClosedByInterruptException. An InterruptedException in the
    // cause chain is not read, because it can come from another thread, a pool task its shutdown interrupted say,
    // and then the failure is the view's and a later catch-up fails the same way. A client that clears the flag and
    // wraps the InterruptedException is taken for a failure. So is an InterruptedIOException, which clients throw for
    // timeouts as well.
    private static boolean isInterruption() {
        return Thread.currentThread().isInterrupted();
    }

    private void warnLeftForLaterCall() {
        log.warn("A catch-up that the own code of the {} asked for is left for the next call into it, because "
                + "the thread that was to run it is interrupted.", describe());
    }

    private void reportAlreadyDeliveredByReplay(Source<T> replayedBy, T payload) {
        try {
            enterOwnCall();
            try {
                replayedBy.alreadyDeliveredByReplay(payload);
            } catch (PreDispatchRefusalException e) {
                // The call was answered before the callback ran, so this refused a call the callback made
                e.leftOwnCode = true;
                throw e;
            } finally {
                exitOwnCall();
            }
        } finally {
            boolean drainsLeftBuffer;
            synchronized (lock) {
                replayCallbacksRunning--;
                drainsLeftBuffer = claimDrainLeftForLiveWorkUnderLock();
                lock.notifyAll();
            }
            if (drainsLeftBuffer) {
                deliverBufferLeftForLiveWork();
            }
        }
    }

    // The one drain of this handover. The caller set draining under the lock that decided this call drains, and this
    // releases it on every path, in the lock section that goes live when it goes live. It delivers the buffer in
    // rounds and goes live only once a round finds the buffer empty under the lock. A payload fed from outside every
    // handover's own code waits for the drain to end rather than buffering. One fed from inside it without waiting
    // buffers behind the ones the drain already took, and one fed from there to wait for its answer is refused.
    //
    // With a source it asks keepReplaying() before each delivery and once more under the lock right before going live.
    // On false a handover that was not live before stops where it is and goes back to the phase it had, with the
    // payloads not delivered back at the front of the buffer. One that was live before delivers the rest and goes live.
    // Either way the answer is false. Every drain, with a source or without, admits each fold under the lock and reads
    // withdrawn before each round, and a withdrawal stops it where it is, also on a handover that was live before, see
    // withdraw(). The caller after a replay writes the marker whichever way this returns, the caller of any other
    // drain writes none.
    //
    // Before each round it waits while the buffer holds a payload whose key a live delivery still delivers, see
    // awaitLiveDeliveriesOfHeldKeysUnderLock(..).
    //
    // The drain ends in the lock section that decides how it ends, live, stopped or thrown, and releases draining
    // there. A catch-up that reads draining after that finds the end already applied, so it never returns true for a
    // drain that has already decided to stop. A drain that throws records the failure in that section too, the failed
    // replay's when it delivers after one and its own otherwise, unless the thread is interrupted. So nothing waiting
    // for the drain is decided between its end and the failure.
    //
    // The drain of an asked run that throws before it noticed a stop that came after every ask it answers records no
    // failure, and ends the way noticing that stop would have ended it, see endsAsStopUnderLock(..).
    private boolean deliverBufferAndGoLive(Drain<T> drain) {
        Source<T> source = drain.checked;
        drain.stopsWhenStarted = stopsAsked;
        Throwable thrown = null;
        try {
            handOffAsksOnOtherHandoversBetweenCalls();
            if (source != null) {
                // Every drain with a source runs through here, including the one for a source that was already
                // caught up and ran no replay at all, which is why the signal sits here rather than beside
                // replayCompleted().
                try {
                    source.historyDone();
                } catch (Throwable e) {
                    boolean stopsHere;
                    synchronized (lock) {
                        if (!endsAsStopUnderLock(drain)) {
                            throw e;
                        }
                        stopsHere = stopsDrainUnderLock(drain);
                        if (stopsHere) {
                            stopDrainUnderLock(drain, List.of());
                        }
                    }
                    drain.thrownAfterStop = e;
                    if (stopsHere) {
                        logThrownAfterStop(e);
                        afterDrainStopped.run();
                        return false;
                    }
                }
            }
            do {
                // A payload fed from this handover's own code during the round waits in the buffer for the next one.
                // An ask made from the round before starts before this round takes anything.
                handOffAsksOnOtherHandoversBetweenCalls();
            } while (!deliverRound(drain));
            if (drain.thrownAfterStop != null) {
                logThrownAfterStop(drain.thrownAfterStop);
            }
            if (drain.stopped) {
                afterDrainStopped.run();
            }
            return !drain.stopped && !drain.interrupted;
        } catch (Throwable e) {
            thrown = e;
            if (drain.thrownAfterStop != null && drain.thrownAfterStop != e) {
                e.addSuppressed(drain.thrownAfterStop);
            }
            throw e;
        } finally {
            synchronized (lock) {
                // A drain that ended in a round released draining there, and another drain can hold it by now. One
                // that threw outside a round, from historyDone() or on a full buffer, ends here.
                if (!drain.ended) {
                    draining = false;
                    recordFailureOfDrainUnderLock(drain, failureOfDrain(drain.failure, thrown));
                }
                lock.notifyAll();
            }
        }
    }

    // Assumes lock is held. Ends the drain, which releases draining, in the lock section that decided how it ends.
    private void endDrainUnderLock(Drain<T> drain, @Nullable Throwable failure) {
        draining = false;
        drain.ended = true;
        recordFailureOfDrainUnderLock(drain, failure);
        lock.notifyAll();
    }

    // Assumes lock is held. Stops the drain where it is, in the lock section that decided the stop. The payloads of the
    // round not delivered go back to the front of the buffer, the way an interrupt puts them back, and the stop answers
    // the ones a caller waits on.
    private void stopDrainUnderLock(Drain<T> drain, List<Held<T, K>> taken) {
        putBackUnansweredUnderLock(taken);
        stopUnderLock();
        endDrainUnderLock(drain, drain.failure);
    }

    // The failure a drain that threw records. The failure of the replay it delivers after, otherwise what it threw,
    // and nothing on an interrupted thread, since a later catch-up can still drain.
    private static @Nullable Throwable failureOfDrain(@Nullable Throwable replayFailure, @Nullable Throwable thrown) {
        if (replayFailure != null) {
            return replayFailure;
        }
        return thrown == null || isInterruption() ? null : thrown;
    }

    // Assumes lock is held. Noted on the drain, so the catch-up that ran it does not record the failure a second time.
    // A failure the drain was given is the replay's, decided by the catch-up that ran it, and failureOfDrain(..) gives
    // it back whenever there is one, so any other failure is the drain's own and decided here.
    private void recordFailureOfDrainUnderLock(Drain<T> drain, @Nullable Throwable failure) {
        if (failure != null) {
            recordFailureUnderLock(failure, drain.failure != null);
            drain.failureRecorded = true;
        }
    }

    // Assumes lock is held.
    private void throwIfBufferOverflowedUnderLock() {
        if (bufferOverflow != null) {
            throw refusedForDecidedFailure(bufferOverflow);
        }
    }

    // What one drain knows across its rounds. Used only by the thread running that drain.
    private static final class Drain<T> {
        // The source asked before each delivery and before going live. Null for a drain that nothing stops, and set to
        // null once a stop came on a handover that goes live on a stop.
        private @Nullable Source<T> checked;
        private boolean stopped;
        // Set in the lock section that goes live or stops, which releases draining too.
        private boolean ended;
        // The failure of the replay this drain delivers after, recorded where the drain ends. Null for every other
        // drain.
        private final @Nullable Throwable failure;
        // The asked run this drain belongs to. Null for every other drain.
        private final @Nullable AskedCatchUp<T> asked;
        // A throw endsAsStopUnderLock(..) made a stop, logged once the drain ends without a failure of its own. A drain
        // that goes on delivering after it and then fails ends with that failure, and this is suppressed under it
        private @Nullable Throwable thrownAfterStop;
        // Set in the lock section that records the failure this drain ends with
        private boolean failureRecorded;
        // The cancellation of the call this drain runs for, which ends the wait for a live delivery. A stop of the
        // drain's own source when it has one, kept once checked is set to null
        private final Cancellation cancellation;
        // The count of stops when the drain started, so a stopIfNotCatchingUp() since ends that wait too
        private long stopsWhenStarted;
        // Set where an interrupt ended that wait, which ends the drain not live with the payloads in the buffer
        private boolean interrupted;

        // A drain without a source to ask. It goes live unless its caller's cancellation, a stopIfNotCatchingUp() or
        // an interrupt ends its wait for a live delivery
        private Drain(Cancellation cancellation, @Nullable Throwable failure) {
            this.checked = null;
            this.cancellation = cancellation;
            this.asked = null;
            this.failure = failure;
        }

        private Drain(Source<T> checked, @Nullable AskedCatchUp<T> asked) {
            this.checked = checked;
            this.cancellation = () -> !checked.keepReplaying();
            this.asked = asked;
            this.failure = null;
        }
    }

    // Assumes lock is held. Whether a throw out of the drain of an asked run is a stop rather than a failure, which it
    // is when a stop came after every ask the run answers and the drain has not noticed it yet. Once the drain has
    // noticed it, it goes on unchecked like the drain after a replay cut short by a stop, and a throw from then on is
    // a failure of that drain, the same as for that one. A throw on an interrupted thread is left to the interrupt.
    private boolean endsAsStopUnderLock(Drain<T> drain) {
        return drain.asked != null && drain.checked != null && !isInterruption() && everyAnsweredAskStoppedUnderLock(drain.asked);
    }

    // A throw that endsAsStopUnderLock(..) or the catch-up answered as a stop is not recorded, so it is logged here.
    // Called only once the run has ended as a stop, since a drain that fails after the throw ends the run with its own
    // failure
    private void logThrownAfterStop(Throwable thrown) {
        log.info("A catch-up that handover code asked for on the {} threw after a stop came for every call it ran for, "
                + "so it ends as stopped and records no failure.", describe(), thrown);
    }

    // Assumes lock is held. Called once the drain's source answered keepReplaying() with false, or the handover was
    // withdrawn. Answers whether the drain stops where it is, rather than delivering the rest unchecked and going live.
    // A withdrawal stops it on a handover that was live before too, see withdraw()
    private boolean stopsDrainUnderLock(Drain<T> drain) {
        drain.stopped = true;
        drain.checked = null;
        return !liveWhenReplayStops || withdrawn;
    }

    /**
     * Closes this handover to every fold for good, for {@link CatchUpWanted#withdraw(Object)}, and keeps the promise
     * the class javadoc makes for a withdrawal. Waits for nothing.
     * <p>
     * A fold is admitted under this engine's monitor, the one this takes, with none of the caller's code between the
     * admission and the fold. A live payload is admitted where it is found live, a replayed one after its key function
     * has run, and one a drain delivers right before it is delivered. A live payload fed from now on is refused as
     * stopped, so {@link #accept(Object)} throws and the other two feeding calls answer {@code false}, and
     * {@link #isReadyForLiveDelivery()} answers {@code false}. A replay or a drain running now stops at its next fold
     * and does not go live.
     * <p>
     * The payloads a caller waits on are answered here, in the buffer or in the round of the drain running now. The
     * call {@link Source#alreadyDeliveredByReplay(Object)} the source is owed for one answered as applied runs on the
     * caller's thread before {@link #accept(Object)} returns, and a throw there refuses that call. One whose call a
     * drain has started already is answered by that drain once the call returns, or as refused when an interrupt
     * ended the call. One answered as not applied can
     * still be applied by a fold a drain admitted before this ran, which at-least-once delivery allows. A payload
     * {@link #acceptReportingDelivery(Object)} buffered stays in the buffer, the way a stop leaves it.
     */
    void withdraw() {
        synchronized (lock) {
            if (withdrawn) {
                return;
            }
            withdrawn = true;
            // Refuses every ask made before it too, the way a stop does
            stopsAsked++;
            // replayRunning ends in the lock section after replayCompleted(), and a replay that stops forgets its keys
            // first, so every key left is one a completed replay applied
            boolean replayCompleted = !replayRunning && source != null;
            for (Set<Held<T, K>> ofKey : List.copyOf(heldByKey.values())) {
                for (Held<T, K> held : List.copyOf(ofKey)) {
                    if (!held.awaited || held.reportingOnDrain) {
                        continue;
                    }
                    if (replayCompleted && (held.replayed || replayedIds.contains(held.key))) {
                        // Counted the way a live payload's call is, and given back by the caller's thread once it ran
                        held.owedTo = source;
                        replayCallbacksRunning++;
                        answerUnderLock(held, Answer.REPLAYED, null);
                    } else {
                        answerUnderLock(held, Answer.STOPPED, null);
                    }
                }
            }
            // Every one a caller waits on in the buffer was answered above, and one a drain reports on is in its round
            buffer.removeIf(held -> held.awaited);
            stopped = true;
            lock.notifyAll();
        }
    }

    // Answers true when the drain ended, live or stopped, false once it delivered a round.
    private boolean deliverRound(Drain<T> drain) {
        List<Held<T, K>> toDeliver;
        List<K> keysToDeliver;
        List<Held<T, K>> alreadyReplayed;
        // Payloads whose key an earlier one in this round has reserved, answered as applied as soon as that one is.
        List<Held<T, K>> repeats;
        // Every payload taken below that this drain still has to answer, in buffer order.
        List<Held<T, K>> taken;
        Source<T> replayedBy;
        synchronized (lock) {
            throwIfBufferOverflowedUnderLock();
            if (awaitLiveDeliveriesOfHeldKeysUnderLock(drain)) {
                return true;
            }
            if (withdrawn) {
                // Before the round is taken and before going live, so the payloads stay in the buffer. withdraw()
                // answered the ones a caller waits on
                stopsDrainUnderLock(drain);
                stopDrainUnderLock(drain, List.of());
                return true;
            }
            if (buffer.isEmpty()) {
                // Asked under the lock, so no payload can buffer between this answer and going live.
                Source<T> checked = drain.checked;
                if (checked != null && !checked.keepReplaying() && stopsDrainUnderLock(drain)) {
                    stopDrainUnderLock(drain, List.of());
                    return true;
                }
                // Released in the lock section that goes live, so draining never stands next to a live handover
                // whose drain is over. A catch-up interrupted after this finds no drain to leave going live to.
                if (!admitUnderLock(Claim.LIVE, failuresWhenDrainClaimed, null, null, null, false)) {
                    // A failure decided since the drain was claimed. Recorded here, so a caller waiting for this drain
                    // is refused, and the catch-up that ran the drain ends with the refusal
                    PreDispatchRefusalException refusal = refusedForDecidedFailure(Objects.requireNonNull(latestFailureDecided));
                    endDrainUnderLock(drain, drain.failure != null ? drain.failure : refusal);
                    throw refusal;
                }
                endDrainUnderLock(drain, drain.failure);
                return true;
            }
            replayedBy = this.source;
            taken = new ArrayList<>(buffer.size());
            toDeliver = new ArrayList<>(buffer.size());
            keysToDeliver = new ArrayList<>(buffer.size());
            alreadyReplayed = new ArrayList<>();
            repeats = new ArrayList<>();
            for (Held<T, K> buffered : buffer) {
                K key = buffered.key;
                // Applied before this payload buffered. One applied after it was answered then, see settleUnderLock(..),
                // and the wait above leaves no key in flight outside this drain
                if (deliveredIds.contains(key)) {
                    answerUnderLock(buffered, Answer.APPLIED, null);
                    continue;
                }
                taken.add(buffered);
                if (buffered.replayed || replayedIds.contains(key)) {
                    // Applied by the replay already, so delivering it again would apply it twice. Collected instead,
                    // for the call the source is owed once this lock is released (ADR 137).
                    alreadyReplayed.add(buffered);
                    continue;
                }
                // Reserved here, before anything is delivered, but not recorded delivered here (#588): a delivery that
                // throws must not poison a later legitimate redelivery of the same payload, so deliveredIds is only
                // written once deliverOutsideLock knows the call actually succeeded.
                if (inFlight.add(key)) {
                    toDeliver.add(buffered);
                    keysToDeliver.add(key);
                } else {
                    repeats.add(buffered);
                }
            }
            // Counted under the lock that took them, so a catch-up that starts once this drain ends waits for these
            // calls rather than replaying while the previous replay's source is still being told about them.
            replayCallbacksRunning += alreadyReplayed.size();
            buffer.clear();
            lock.notifyAll();
        }
        try {
            if (deliverTaken(drain, replayedBy, toDeliver, keysToDeliver, alreadyReplayed, taken) < toDeliver.size()) {
                // Stopped before a delivery, in the lock section that decided it.
                return true;
            }
        } catch (Throwable e) {
            boolean endsAsStop;
            boolean stopsHere = false;
            synchronized (lock) {
                endsAsStop = endsAsStopUnderLock(drain);
                if (endsAsStop) {
                    // The payloads this round did not answer go back to the front of the buffer, the one the delivery
                    // threw for among them, the way a stop puts them back
                    stopsHere = stopsDrainUnderLock(drain);
                    if (stopsHere) {
                        stopDrainUnderLock(drain, taken);
                    } else {
                        putBackUnansweredUnderLock(taken);
                    }
                } else {
                    boolean interrupted = isInterruption();
                    if (interrupted) {
                        // The catch-up records no failure for this, so a later one drains again. The payloads this
                        // round did not answer go back to the front of the buffer in their order, and the handover is
                        // not live, so the last catch-up to return stops it the way a stopped replay leaves it. That
                        // answers a payload a caller waits on and keeps one fed through acceptReportingDelivery(..) for
                        // the next drain, where dropping it would lose it for good once this handover went live without
                        // it. Put back before the drain ends, so the failure of a replay it delivers after answers them.
                        putBackUnansweredUnderLock(taken);
                    }
                    // Ended in this lock section, so a catch-up coming in after the throw never finds a drain to leave
                    // going live to.
                    endDrainUnderLock(drain, failureOfDrain(drain.failure, e));
                    if (!interrupted) {
                        // Ending the drain recorded this failure, which refuses every payload from then on and
                        // refused the callers waiting in the buffer. A payload this drain took but did not apply is
                        // refused now too, since nothing delivers it later.
                        answerAll(toDeliver, Answer.REFUSED, e);
                        answerAll(alreadyReplayed, Answer.REFUSED, e);
                        answerAll(repeats, Answer.REFUSED, e);
                    }
                }
            }
            if (!endsAsStop) {
                throw e;
            }
            drain.thrownAfterStop = e;
            // Stopped where it is, or delivering the rest unchecked from the next round, as after a stop
            return stopsHere;
        }
        // A repeat was answered when the delivery of its key in this round applied it. One left unanswered goes back to
        // the buffer for the next round, never answered for a delivery that may still throw
        synchronized (lock) {
            putBackUnansweredUnderLock(repeats);
        }
        return false;
    }

    // Assumes lock is held. Releases it while the buffer holds a payload whose key a live delivery is still
    // delivering, one that started before a catch-up took live away. That delivery settles the payloads of its key when
    // it applies it, and leaves them for this drain when it throws, so the drain applies none of them a second time and
    // loses none. Answers true when the wait ended the drain. The cancellation of the call the drain runs for, which is
    // a stop its source answers, a stopIfNotCatchingUp() since the drain started or a withdrawal stops it
    // where it is, the payloads left in the buffer, even on a handover that was live before, since that delivery can't
    // be waited out after a stop. An interrupt ends it not live the same way, the interrupt left on the thread, and
    // the caller answers it as interrupted.
    private boolean awaitLiveDeliveriesOfHeldKeysUnderLock(Drain<T> drain) {
        while (heldKeyInFlightUnderLock()) {
            if (drain.cancellation.cancelledUnderLock() || stoppedSince(drain.stopsWhenStarted) || withdrawn) {
                drain.stopped = true;
                drain.checked = null;
                stopDrainUnderLock(drain, List.of());
                return true;
            }
            try {
                // Bounded, so a stop the cancellation answers ends the wait without a wake from the stopping thread
                lock.wait(LiveFeedFence.CHECK_INTERVAL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                drain.interrupted = true;
                if (drain.asked != null) {
                    // The asks stay for the next thread that returns from a call into this handover, the way a run
                    // that fails on an interrupt leaves them
                    drain.asked.left = true;
                }
                endDrainUnderLock(drain, drain.failure);
                return true;
            }
        }
        return false;
    }

    // Assumes lock is held.
    private boolean heldKeyInFlightUnderLock() {
        if (inFlight.isEmpty()) {
            return false;
        }
        for (Held<T, K> held : buffer) {
            if (inFlight.contains(held.key)) {
                return true;
            }
        }
        return false;
    }

    // Assumes lock is held. The payloads of the round not answered yet go back to the front of the buffer, in their
    // order and ahead of every payload fed since the round was taken.
    private void putBackUnansweredUnderLock(List<Held<T, K>> taken) {
        List<Held<T, K>> putBack = new ArrayList<>(taken.size() + buffer.size());
        for (Held<T, K> held : taken) {
            if (!held.answered) {
                putBack.add(held);
            }
        }
        putBack.addAll(buffer);
        buffer.clear();
        buffer.addAll(putBack);
        lock.notifyAll();
    }

    // Answers how many of toDeliver it delivered before the drain's source stopped it, all of them when none did. A
    // stop ends the drain in the lock section that decides it.
    private int deliverTaken(Drain<T> drain, Source<T> replayedBy, List<Held<T, K>> toDeliver, List<K> keysToDeliver, List<Held<T, K>> alreadyReplayed,
                             List<Held<T, K>> taken) {
        int delivered = 0;
        // The first payload not handed to deliverOutsideLock(..), which releases the key of the one it was handed.
        int notHandedOver = 0;
        try {
            try {
                // Ahead of the drained deliveries, so a payload the replay already applied is reported before any
                // payload that comes after it.
                for (Held<T, K> replayedPayload : alreadyReplayed) {
                    handOffAsksOnOtherHandoversBetweenCalls();
                    synchronized (lock) {
                        // withdraw() hands the call to the caller of one it answered, and leaves the drain the one
                        // this marks
                        if (replayedPayload.awaited && replayedPayload.answer != Answer.PENDING) {
                            continue;
                        }
                        replayedPayload.reportingOnDrain = true;
                    }
                    try {
                        reportHeldAlreadyDeliveredByReplay(replayedBy, replayedPayload);
                    } finally {
                        synchronized (lock) {
                            // A payload a caller waits on is answered by now, so a withdrawal owes its caller nothing
                            replayedPayload.reportingOnDrain = false;
                        }
                    }
                }
            } finally {
                // Counted from under the lock that took them, so a catch-up starting right now waits for these calls
                // rather than replaying while the previous replay's source is still being told about them.
                synchronized (lock) {
                    replayCallbacksRunning -= alreadyReplayed.size();
                    lock.notifyAll();
                }
            }
            // Outside the monitor, same as a live accept(Object) (#588). Still sequential on this thread, so
            // catchUp's markCaughtUp() call after this method returns is still ordered after every one of these
            // deliveries, and a delivery that throws here still reaches catchUp's own catch block exactly as it did
            // before this method stopped holding the lock for the delivery itself.
            for (; delivered < toDeliver.size(); delivered++) {
                handOffAsksOnOtherHandoversBetweenCalls();
                Source<T> checked = drain.checked;
                boolean sourceStops = checked != null && !checked.keepReplaying();
                if (checked != null) {
                    handOffAsksOnOtherHandoversBetweenCalls();
                }
                synchronized (lock) {
                    // The fold is admitted here, under the lock withdraw() takes, with none of the caller's code
                    // between this and the fold
                    if ((sourceStops || withdrawn) && stopsDrainUnderLock(drain)) {
                        // Released here rather than in the finally below, so a drain that starts after this stop
                        // finds no key of a payload put back still reserved, and does not skip it.
                        releaseReservations(keysToDeliver.subList(delivered, keysToDeliver.size()));
                        notHandedOver = keysToDeliver.size();
                        stopDrainUnderLock(drain, taken);
                        return delivered;
                    }
                }
                Held<T, K> buffered = toDeliver.get(delivered);
                notHandedOver = delivered + 1;
                // Answered, with its repeats, in the lock section that records the key applied, so its caller stops
                // waiting as soon as its own payload is applied, and a later throw in the round puts none of them back
                // to be applied again
                deliverOutsideLock(buffered.payload, keysToDeliver.get(delivered));
            }
            return delivered;
        } finally {
            // Every key was reserved above, before any of them was delivered. A delivery that throws or a stop leaves
            // the rest of them reserved and never delivered, and a reserved key is skipped by every later attempt, so
            // a redelivery of one of those payloads would be dropped without ever being handled. Releasing them
            // here is what keeps the failure recoverable: the catch-up records the failure, the caller sees it,
            // and the payloads are still eligible when the source offers them again.
            releaseReservations(keysToDeliver.subList(notHandedOver, keysToDeliver.size()));
        }
    }

    // A throw changes the answer of this payload alone. The replay applied it, so the drain goes on and the
    // catch-up records no failure for it. A caller waiting on it is refused and offers it again, and that offer,
    // live by then, calls the source again. Nothing offers again a payload nobody waits on, so that throw is logged.
    //
    // A throw on an interrupted thread is the interrupt's, not the payload's, so it ends the drain the way an
    // interrupted delivery does. The payloads not answered go back to the buffer, for the drain of a later catch-up.
    // A payload a caller waits on is answered as refused, since the call ran for it already. Left unanswered, a
    // withdrawal or a later drain would run the call a second time for the same offer.
    private void reportHeldAlreadyDeliveredByReplay(Source<T> replayedBy, Held<T, K> held) {
        Throwable failure = null;
        try {
            replayedBy.alreadyDeliveredByReplay(held.payload);
        } catch (Throwable e) {
            if (isInterruption()) {
                if (held.awaited) {
                    answer(held, Answer.RECORDING_FAILED, e);
                }
                throw e;
            }
            failure = e;
        }
        if (failure == null) {
            answer(held, Answer.APPLIED);
            return;
        }
        if (!held.awaited) {
            log.warn("The source of the {} threw while it was told that its replay already applied a live payload "
                    + "fed without waiting. Nothing offers that payload again, so the source is not told again, and "
                    + "the catch-up goes on.", describe(), failure);
        }
        answer(held, Answer.RECORDING_FAILED, failure);
    }

    private void answer(Held<T, K> held, Answer answer) {
        answer(held, answer, null);
    }

    private void answer(Held<T, K> held, Answer answer, @Nullable Throwable failure) {
        synchronized (lock) {
            answerUnderLock(held, answer, failure);
            lock.notifyAll();
        }
    }

    // Assumes lock is held.
    private void answerAll(List<Held<T, K>> held, Answer answer, @Nullable Throwable failure) {
        for (Held<T, K> one : held) {
            answerUnderLock(one, answer, failure);
        }
        lock.notifyAll();
    }

    // Assumes lock is held. Every answer to a held payload goes through here, so heldByKey holds only the payloads
    // not answered yet
    private void answerUnderLock(Held<T, K> held, Answer answer, @Nullable Throwable failure) {
        held.answer(answer, failure);
        unindexUnderLock(held);
    }

    // Assumes lock is held. Buffers a live payload, marked as applied by the replay when the replay's keys still say so
    private void holdUnderLock(Held<T, K> held) {
        held.replayed = replayedIds.contains(held.key);
        buffer.add(held);
        heldByKey.computeIfAbsent(held.key, ignored -> new LinkedHashSet<>(2)).add(held);
    }

    // Assumes lock is held.
    private void unindexUnderLock(Held<T, K> held) {
        Set<Held<T, K>> ofKey = heldByKey.get(held.key);
        if (ofKey != null && ofKey.remove(held) && ofKey.isEmpty()) {
            heldByKey.remove(held.key);
        }
    }

    // Assumes lock is held. Called where a delivery applied key, in the lock section that records it. Every payload of
    // that key in the buffer or in the round of the drain running now is answered as applied, and the ones in the
    // buffer are taken out, so no drain applies the key again however soon a later key evicts it from deliveredIds
    private void settleUnderLock(K key) {
        Set<Held<T, K>> ofKey = heldByKey.remove(key);
        if (ofKey == null) {
            return;
        }
        for (Held<T, K> held : ofKey) {
            held.answer(Answer.APPLIED, null);
        }
        // One pass over the buffer, since a removal per copy walks the buffer once for each copy of a long backlog
        buffer.removeIf(ofKey::contains);
    }

    // Assumes lock is held. Called where the replay applied key, in the lock section that records it. Every payload of
    // that key held now is marked, so the drain reports it to the source rather than applying it, however soon a later
    // key evicts it from replayedIds
    private void markReplayedUnderLock(K key) {
        Set<Held<T, K>> ofKey = heldByKey.get(key);
        if (ofKey != null) {
            for (Held<T, K> held : ofKey) {
                held.replayed = true;
            }
        }
    }

    // Assumes lock is held. The replay's keys are forgotten, and so is the mark on every payload held
    private void forgetReplayedUnderLock() {
        replayedIds.clear();
        for (Set<Held<T, K>> ofKey : heldByKey.values()) {
            for (Held<T, K> held : ofKey) {
                held.replayed = false;
            }
        }
    }

    // Assumes lock is held. The only place a failure is recorded. Every payload fed from then on is refused, and no
    // drain runs for the ones already in the buffer, so a caller waiting on one of them is refused here. A failure
    // decided in an earlier lock section was counted there, and one decided here is counted now. The first failure
    // decided stays the cause of every refusal, so a later one does not hide it. A refusal for a failure already
    // decided is counted nowhere
    private void recordFailureUnderLock(Throwable failure, boolean decidedEarlier) {
        if (!decidedEarlier && !refusesForDecidedFailure(failure)) {
            decideFailureUnderLock(failure);
        }
        if (catchUpFailure == null) {
            catchUpFailure = firstFailureDecided;
        }
        answerAwaitedInBuffer(Answer.REFUSED, catchUpFailure);
    }

    // Assumes lock is held. Counts a failure in the lock section that decides it, which refuses every ask made before
    // it, and wakes a runner waiting for the front ask so it looks again. Called once per failure, never for a refusal
    // of this handover for a failure it decided already, see refusesForDecidedFailure(..)
    private void decideFailureUnderLock(Throwable failure) {
        failuresDecided++;
        if (firstFailureDecided == null) {
            firstFailureDecided = failure;
        }
        latestFailureDecided = failure;
        lock.notifyAll();
    }

    // Every refusal for a failure is for one this handover decided already, the buffer overflow included, since a
    // failure is decided before anything refuses for it
    private PreDispatchRefusalException refusedForDecidedFailure(Throwable failure) {
        PreDispatchRefusalException refusal = new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), failure);
        refusal.forDecidedFailure = true;
        return refusal;
    }

    // Assumes lock is held. The one way this handover builds a failure it counts and throws onward. Counted and marked
    // in the same step, so a catch-up it ends refuses for it rather than counting it again
    private PreDispatchRefusalException countedFailureUnderLock(String message) {
        PreDispatchRefusalException failure = new PreDispatchRefusalException(this, message);
        recordFailureUnderLock(failure, false);
        failure.forDecidedFailure = true;
        return failure;
    }

    // What a catch-up commits through admitUnderLock(..)
    private enum Claim {
        // Claims the drain
        DRAIN,
        // Takes the replay turn
        REPLAY_TURN,
        // Starts the replay with the source the claim acts through
        REPLAY,
        // Takes the handover live at the end of the drain running now
        LIVE
    }

    // Assumes lock is held. The only place a catch-up commits, in the lock section that compares the count of failures
    // decided with the stamp, the count the call started at. An asked run taking its asks off here is compared through
    // eligibleUnderLock(..) instead. Refused, it commits nothing. A drain for no caller's outcome passes the current
    // count, so only its going live is compared.
    private boolean admitUnderLock(Claim claim, long stamp, @Nullable Source<T> source, @Nullable AskedCatchUp<T> asked,
                                   @Nullable AskKind kind, boolean takeReady) {
        if (asked != null) {
            asked.taken = answerEligibleAsksUnderLock(asked, Objects.requireNonNull(kind), takeReady);
            if (asked.taken == null) {
                return false;
            }
        } else if (stamp != failuresDecided) {
            return false;
        }
        switch (claim) {
            case DRAIN -> {
                draining = true;
                failuresWhenDrainClaimed = failuresDecided;
            }
            case REPLAY_TURN -> {
                replayTurnHeld = true;
                replayTurnsTaken++;
                failuresWhenReplayTurnTaken = failuresDecided;
            }
            case REPLAY -> {
                // Every key belongs to the source a suppression reports to, so a new replay starts from none
                forgetReplayedUnderLock();
                this.source = asked != null ? asked.taken : source;
            }
            case LIVE -> {
                live = true;
                liveWhenLiveWorkEnds = false;
            }
        }
        return true;
    }

    // Whether a throw is this handover refusing for a failure it decided already, which a catch-up or a drain it ends
    // propagates without deciding that failure again. The fence of a projection feed throws one, and so does a replay
    // that finds the buffer overflowed. A refusal thrown by another handover counts as a failure of this handover
    private boolean refusesForDecidedFailure(Throwable thrown) {
        return thrown instanceof PreDispatchRefusalException refusal && refusal.owner == this && refusal.forDecidedFailure;
    }

    // Assumes lock is held. Nothing drains a stopped handover's buffer until the next catch-up, so a caller waiting
    // there is answered now rather than held until then. A payload fed through acceptReportingDelivery(..) stays
    // for that catch-up, since nobody waits on it and the store has it anyway.
    private void stopUnderLock() {
        stopped = true;
        answerAwaitedInBuffer(Answer.STOPPED, null);
    }

    // Assumes lock is held.
    private void answerAwaitedInBuffer(Answer answer, @Nullable Throwable failure) {
        Iterator<Held<T, K>> held = buffer.iterator();
        while (held.hasNext()) {
            Held<T, K> one = held.next();
            if (one.awaited) {
                held.remove();
                answerUnderLock(one, answer, failure);
            }
        }
        lock.notifyAll();
    }

    private void releaseReservations(List<K> keys) {
        if (keys.isEmpty()) {
            return;
        }
        synchronized (lock) {
            inFlight.removeAll(keys);
            lock.notifyAll();
        }
    }

    // Never under the lock, since dedupId is caller code
    @SuppressWarnings("ConstantValue") // The function is declared non-null, but it is caller-supplied and unenforced.
    private K dedupKey(T payload) {
        K key = dedupId.apply(payload);
        if (key == null) {
            throw new PreDispatchRefusalException(this, HandoverMessages.dedupKeyRequired());
        }
        return key;
    }

    // The key of a live payload, computed as it arrives and before the lock is taken. A key function that throws or
    // returns null is held rather than thrown, so it refuses the payload only where its key is needed, and every check
    // made ahead of that answers the same as it would for any other payload
    @SuppressWarnings("ConstantValue") // The function is declared non-null, but it is caller-supplied and unenforced.
    private ArrivedKey<K> keyOnArrival(T payload) {
        K key;
        try {
            key = dedupId.apply(payload);
        } catch (VirtualMachineError | LinkageError fatal) {
            throw fatal;
        } catch (Throwable keyFailure) {
            // Throwable, because a key function written in Kotlin can throw a checked exception without declaring it
            return new ArrivedKey<>(null, new PreDispatchRefusalException(this, HandoverMessages.dedupKeyFailed(), keyFailure));
        }
        if (key == null) {
            return new ArrivedKey<>(null, new PreDispatchRefusalException(this, HandoverMessages.dedupKeyRequired()));
        }
        return new ArrivedKey<>(key, null);
    }

    // A payload's key, or the refusal its key function earned it
    private record ArrivedKey<K>(@Nullable K key, @Nullable PreDispatchRefusalException refusal) {
        private K orRefuse() {
            if (refusal != null) {
                throw refusal;
            }
            return Objects.requireNonNull(key);
        }
    }

    // Runs deliver outside the lock, then reports the outcome back under it: success moves the key from in-flight
    // to delivered and settles every held payload of the key, see settleUnderLock(..), failure only clears the
    // in-flight marker, so a payload whose delivery threw is not recorded and a later redelivery or the drain is free
    // to try again. Live deliveries and drains reach here and write deliveredIds. The replay writes replayedIds instead.
    private void deliverOutsideLock(T payload, K key) {
        boolean succeeded = false;
        try {
            enterOwnCall();
            try {
                deliver.accept(payload);
                succeeded = true;
            } catch (PreDispatchRefusalException e) {
                // The handler ran, so this refused a call the handler made, not the call that ran the handler
                e.leftOwnCode = true;
                throw e;
            } finally {
                exitOwnCall();
            }
        } finally {
            boolean drainsLeftBuffer;
            synchronized (lock) {
                inFlight.remove(key);
                if (succeeded) {
                    deliveredIds.add(key);
                    settleUnderLock(key);
                }
                drainsLeftBuffer = claimDrainLeftForLiveWorkUnderLock();
                lock.notifyAll();
            }
            if (drainsLeftBuffer) {
                deliverBufferLeftForLiveWork();
            }
        }
    }

    private static final class AskedCatchUp<T> {
        // Guarded by lock. The thread running the queue. Null until a thread takes it, and again once a thread gave up,
        // left or handed off the asks, or gave up waiting for the front ask.
        private @Nullable Thread askedOn;
        // Guarded by lock. In the order the asks were made, and only askedOn takes asks out.
        private final List<Ask<T>> asks = new ArrayList<>();
        // Guarded by lock. The asks whose code has not returned yet, see markAsksOfThisThreadReadyUnderLock().
        private final Set<Ask<T>> notReady = Collections.newSetFromMap(new IdentityHashMap<>());
        // Guarded by lock. How many asks, from the first, the run on askedOn answers.
        private int answered;
        // Guarded by lock. How many asks, from the first, the last marker lookup of the run on askedOn ran for, the
        // only ones a throw, a stop or a caught-up answer decides for. Never fewer than answered.
        private int chosen;
        // Guarded by lock. The source the asks admitUnderLock(..) last took off the queue act through, null when it
        // refused every one of them.
        private @Nullable Source<T> taken;
        // Guarded by lock. Set by the run on askedOn when an interrupt keeps it from waiting, for the front ask or before
        // its replay takes its turn, and cleared by that run once it has given up its asks.
        private boolean gaveUp;
        // Guarded by lock. The last thread started to run the queue, the only one that waits for the front ask.
        private @Nullable Thread startedRunner;
        // Guarded by lock. The thread started for the queue while it waits for the front ask, the one point where its
        // run holds no answered or chosen asks, so another thread takes the queue over from it there and nowhere else.
        private @Nullable Thread waitingForFront;
        // Guarded by lock. Set by the run on askedOn when it fails on an interrupted thread, and cleared by that run
        // once it has left its asks for the next thread.
        private boolean left;
        // Guarded by lock. Whether a ready ask is held up, and if so the deadline of the first one held up, the ready ask
        // right behind the first eligible ask not ready, see lookAtAsksHeldUpUnderLock(..). Only an ask made ready can
        // start to be held up, since an ask is made at the back, the chosen asks are ready and a refusal is final. An ask
        // stops being held up when the asks in front of it are made ready, see markAsksOfThisThreadReadyUnderLock(), or
        // when its thread gives it up, see letGoOfAnswered(..), and both look at the asks again. A stop or a failure
        // refuses the asks made before it, and can leave an earlier deadline until the next look or readiness update
        // sets it again. The asks are in the order of askedAt, so an ask made before another sits in front of it.
        private boolean mayHoldUp;
        private long heldUpUntil;
    }

    private record Ask<T>(Source<T> source, AskKind kind, Thread askedBy, long failuresWhenAsked, long stopsWhenAsked,
                          long askedAt) {
    }

    // What an ask was made as, catchUp(..) or goLive(), so a run never reads it off the marker
    private enum AskKind {
        CATCH_UP, GO_LIVE
    }

    private Source<T> goLiveSource(BooleanSupplier keepGoingLive) {
        return new Source<>() {
            @Override
            public boolean isAlreadyCaughtUp() {
                return true;
            }

            @Override
            public boolean keepReplaying() {
                return keepGoingLive.getAsBoolean();
            }

            @Override
            public Stream<T> replay() {
                throw new AssertionError("A go-live reads no history.");
            }

            @Override
            public void markCaughtUp() {
                throw new AssertionError("A go-live writes no marker.");
            }
        };
    }

    // The source of an ask, which stops replaying once stopIfNotCatchingUp() has been called after the ask, also in the
    // drain, so a stop that comes after a run has started still keeps it from going live or writing a marker.
    private final class StopBound implements Source<T> {
        private final Source<T> source;
        private final long stopsWhenAsked;

        private StopBound(Ask<T> ask) {
            this.source = ask.source();
            this.stopsWhenAsked = ask.stopsWhenAsked();
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return source.isAlreadyCaughtUp();
        }

        @Override
        public Stream<T> replay() {
            return source.replay();
        }

        @Override
        public void markCaughtUp() {
            source.markCaughtUp();
        }

        @Override
        public boolean keepReplaying() {
            return !stoppedSince(stopsWhenAsked) && source.keepReplaying();
        }

        @Override
        public void replayStarted() {
            source.replayStarted();
        }

        @Override
        public void replayCompleted() {
            source.replayCompleted();
        }

        @Override
        public void replayAbandoned() {
            source.replayAbandoned();
        }

        @Override
        public void historyDone() {
            source.historyDone();
        }

        @Override
        public void alreadyDeliveredByReplay(T payload) {
            source.alreadyDeliveredByReplay(payload);
        }
    }

    // One run for several asks of one kind, see answerEligibleAsksUnderLock(..). It keeps replaying while any ask's
    // source would, so a stop reaches it only once it came after every ask. Every other call goes to the source of the
    // ask that came last.
    private static final class AskedSources<T> implements Source<T> {
        private final List<Source<T>> sources;
        private final Source<T> latest;

        private AskedSources(List<Source<T>> sources) {
            this.sources = List.copyOf(sources);
            this.latest = this.sources.get(this.sources.size() - 1);
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return latest.isAlreadyCaughtUp();
        }

        @Override
        public Stream<T> replay() {
            return latest.replay();
        }

        @Override
        public void markCaughtUp() {
            latest.markCaughtUp();
        }

        @Override
        public boolean keepReplaying() {
            for (Source<T> source : sources) {
                if (source.keepReplaying()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void replayStarted() {
            latest.replayStarted();
        }

        @Override
        public void replayCompleted() {
            latest.replayCompleted();
        }

        @Override
        public void replayAbandoned() {
            latest.replayAbandoned();
        }

        @Override
        public void historyDone() {
            latest.historyDone();
        }

        @Override
        public void alreadyDeliveredByReplay(T payload) {
            latest.alreadyDeliveredByReplay(payload);
        }
    }

    private void enterOwnCall() {
        enter(callDepth);
        enter(callsIntoAnyHandover);
    }

    private void exitOwnCall() {
        exit(callsIntoAnyHandover);
        exit(callDepth);
    }

    private static void enter(ThreadLocal<Integer> depth) {
        Integer current = depth.get();
        depth.set(current == null ? 1 : current + 1);
    }

    private static void exit(ThreadLocal<Integer> depth) {
        int current = Objects.requireNonNull(depth.get());
        if (current == 1) {
            depth.remove();
        } else {
            depth.set(current - 1);
        }
    }

    // How an offer ended. PENDING, REFUSED, RECORDING_FAILED and REPLAYED only ever describe a payload waiting in the
    // buffer, and BUFFERED only one that did not wait. RECORDING_FAILED is a payload the replay applied whose
    // Source.alreadyDeliveredByReplay(..) threw. REPLAYED is one the replay applied that withdraw() answered, whose
    // caller still makes that call, see Held.owedTo.
    private enum Answer {
        PENDING, APPLIED, BUFFERED, STOPPED, STILL_DELIVERING, REFUSED, RECORDING_FAILED, REPLAYED
    }

    // A live payload in the buffer, and what the caller waiting on it is told. The answer is written once, under the
    // lock, and only for a payload a caller waits on.
    private static final class Held<T, K> {
        private final T payload;
        // Computed on arrival, outside the lock, so no event ID function runs while a drain holds the lock
        private final K key;
        private final boolean awaited;
        private Answer answer = Answer.PENDING;
        private @Nullable Throwable failure;
        // Guarded by lock. Whether a drain has answered this payload, which is also set for one nobody waits on, so a
        // drain an interrupt cut short puts back exactly the payloads it did not get to.
        private boolean answered;
        // Guarded by lock. Whether the replay running now or the one before applied this payload's key, set where it
        // applied it or where this payload buffered, and cleared with replayedIds
        private boolean replayed;
        // Guarded by lock. Set by a drain right before it calls Source.alreadyDeliveredByReplay(..) for this payload,
        // so withdraw() leaves the answer to that drain
        private boolean reportingOnDrain;
        // Guarded by lock. The source withdraw() left the call for this payload owed to, read by the caller's thread
        // once it is answered as REPLAYED
        private @Nullable Source<T> owedTo;

        private Held(T payload, K key, boolean awaited) {
            this.payload = payload;
            this.key = key;
            this.awaited = awaited;
        }

        private void answer(Answer answer, @Nullable Throwable failure) {
            answered = true;
            if (awaited && this.answer == Answer.PENDING) {
                this.answer = answer;
                this.failure = failure;
            }
        }
    }
}
