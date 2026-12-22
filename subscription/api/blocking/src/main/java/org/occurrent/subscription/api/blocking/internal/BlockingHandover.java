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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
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
 * The supplied {@code deliver} and {@code dedupId} and every {@link Source} callback are always invoked outside this
 * engine's monitor, so none of them can hold up another thread that needs it. Only the reservation of the key
 * {@code dedupId} returned, which decides whether a given payload is delivered at all, happens under the lock.
 * This means a caller that feeds this engine from more than one thread once it is live (a listener container with concurrency &gt; 1, say) gets genuinely concurrent {@code deliver} calls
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
         * Called only when {@link #keepReplaying()} answered {@code true} right before the handover went live.
         * <p>
         * The handover is live while this runs, also when another catch-up waits to replay next. A payload
         * this method feeds is delivered before {@code accept(..)} returns, whether it feeds it on its own thread or on
         * another thread it waits for. A catch-up that the fold of such a payload asks for on another thread replays
         * on a thread of its own once this method returns, so that {@code accept(..)} returns without waiting for it.
         * A live payload fed after this method returns, while another catch-up still waits, is buffered and delivered
         * after that catch-up's replay.
         */
        void markCaughtUp();

        /**
         * Whether the catch-up should keep going. The replay asks it once per payload before it is folded, and once
         * more after the last one. The drain after it asks it before each buffered payload it delivers, and once more
         * right before the handover goes live and {@link #markCaughtUp()} would run. A catch-up with nothing to replay
         * asks it in its drain the same way. A catch-up that has to wait for live deliveries before its replay asks it
         * when the wait starts and again after each {@link BlockingHandover#stopIfNotCatchingUp()}. A call that throws
         * there doesn't end the wait, and the replay asks again. Return {@code false} to stop one already in flight,
         * because the model was stopped or is shutting down, or because whatever identifies this attempt (a
         * subscription id, say) has since been reassigned to a different one.
         * <p>
         * A live payload that buffers, or a {@link BlockingHandover#stopIfNotCatchingUp()} that is called, after the
         * last of those calls and before the handover goes live makes the drain ask again. It must not block and must
         * not call into this handover.
         * <p>
         * A stop is not a failure. {@link #markCaughtUp()} is not called and no failure is recorded, so the next
         * catch-up replays the whole history and the handover stays usable, and {@link BlockingHandover#catchUp}
         * returns {@code false}.
         * <p>
         * What the stop does with the live payloads depends on where the handover stood when the catch-up started. One
         * that had not gone live delivers no further buffered payload and does not go live. Every payload a caller is
         * waiting on in {@link BlockingHandover#accept(Object)} is answered as not applied, so that call throws. Live
         * payloads arriving after the stop are not buffered, so {@link BlockingHandover#accept(Object)} and
         * {@link BlockingHandover#acceptReportingDelivery(Object)} throw for them too. A payload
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
         * The replay is about to start delivering events. Called once, before the first {@link #replay()} item is
         * folded, and only when a replay actually runs (not on a restart that skips straight to
         * {@link #isAlreadyCaughtUp()}). The default does nothing, so a source with no replay-aware view pays nothing
         * for this hook (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0110-a-replay-tells-the-view-where-it-begins-and-ends.md">ADR 110</a>).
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
     * before any dispatch was attempted, a permanently failed catch-up, a full live buffer, a handover stopped before
     * it went live, or a {@code dedupId} function that returned {@code null} for the payload, none of them a
     * delivery. Also
     * thrown to a caller waiting for the drain to apply its payload when the catch-up fails, when the caller is
     * interrupted, or when {@link Source#alreadyDeliveredByReplay(Object)} threw for a payload the replay applied, to
     * one that fed the payload from inside the own code of this or any other blocking handover while this handover
     * was not live, and by {@link #accept(Object)}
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
    private final Queue<Held<T>> buffer = new ArrayDeque<>();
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
    // Each entry maps to itself, so a lookup by key finds the reservation that holds it. Released through that
    // reservation, which calls none of the key's methods, so a key that throws cannot stay reserved.
    private final Map<Reservation, Reservation> inFlight = new HashMap<>();
    private boolean live = false;
    private boolean stopped = false;
    // While a replay runs, live payloads buffer even on a handover that was already live, because a view that buffers
    // during a replay throws that buffer away if the replay is stopped.
    private boolean replayRunning = false;
    // Whether a stop of the running replay or drain goes live rather than leaving the handover stopped. True when the
    // handover was live before that catch-up started, or when a catch-up with nothing to replay arrived while it ran.
    private boolean liveWhenReplayStops = false;
    // Held by the one drain delivering what the buffer holds, from its first round until it goes live, stops or
    // throws. The handover is not live meanwhile, so every payload fed during the drain waits in the buffer behind
    // the payloads the drain already took, and no second drain takes a round next to it.
    private boolean draining = false;
    // How many times stopIfNotCatchingUp() was called, so a drain that asked keepReplaying() before such a call asks
    // again rather than going live on the old answer.
    private long stopsRequested = 0;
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
    private static final ThreadLocal<Callback> activeCallback = new ThreadLocal<>();
    // Only the queue bookkeeping holds this monitor. Activation runs on a worker for each target.
    private static final Map<Object, Deque<Activation>> dispatchedActivations = new IdentityHashMap<>();
    // Requests one feed can have waiting at once. Repeated go-lives collapse into one, so only a run of catch-ups, or
    // catch-ups alternating with go-lives, reaches it while a request ahead of them waits.
    private static final int MAX_QUEUED_ACTIVATIONS = 1_000;
    // How many catchUp(Source) calls are running, counted from the first thing each one does. An interrupted call
    // marks the handover stopped only when it is the only one, since every other state where another call owns this
    // handover (a replay running, a replay waiting for its turn, a catch-up with nothing to replay part way through
    // going live) is a count above one, and asking the count cannot miss one of them the way a flag per state did.
    private int catchUpsInProgress = 0;
    // Catch-ups waiting for live deliveries to end before their replay. While one waits, nothing opens live delivery,
    // so no delivery starts that it would have to wait for too, and live traffic cannot keep it from replaying.
    private int catchUpsAwaitingLiveDeliveries = 0;
    // Whether the handover goes live once the catch-ups waiting for live deliveries are done with it. Set by a drain
    // or an activation that would have gone live during that wait, and by a waiting catch-up that found it live.
    // Taken by the waiting catch-up that replays or drains next, and the last one to give up without either opens it.
    private boolean liveOwedToAwaiting = false;
    // Set by the drain a replay's marker runs after, which goes live even while a catch-up waits for live deliveries
    // to end, and cleared once the marker returns. A delivery the marker makes, or makes on another thread and waits
    // for, is delivered then the way it was before the wait kept live closed, rather than refused or left in a buffer
    // that only the waiting catch-up drains, after the marker it waits for. A catch-up that starts to wait meanwhile
    // keeps live open too. When the marker returns, live closes for the waiting catch-ups, which replay before what
    // is fed after that.
    // A catch-up that a live delivery asks for meanwhile is not run on the delivering thread, see
    // runCatchUpsAskedByDelivery(), and counts as waiting from then on, see reserveAwaitingPlaceUnderLock(..).
    private boolean liveHeldOpenForMarker = false;
    // Source.alreadyDeliveredByReplay(..) calls running outside the lock, waited for before a replay starts.
    private int replayCallbacksRunning = 0;
    private @Nullable Throwable catchUpFailure = null;
    // Set when a payload fed without waiting found the buffer full. That payload is in nobody's buffer, so no replay
    // already read delivers it and no drain reports it to a recording source, and every catch-up from then on fails
    // rather than going live or writing a marker without it. Before a replay too, since a replay that reads its event
    // from the store still records nothing for its append.
    private @Nullable Throwable bufferOverflow = null;
    // Replaced on every failed catch-up, not only the first, so a call waiting for a replay can tell a catch-up failed
    // while it waited on a handover that had already failed before. A catch-up refusing because another one failed does
    // not replace it, so a later waiter gets that failure rather than the refusal wrapping it.
    private @Nullable RecordedFailure latestFailure = null;
    // The source whose replay filled replayedIds, so a live payload that replay already delivered can reach it, since
    // accept(..) is handed no source of its own. Written when a replay starts rather than by every catchUp(Source), so
    // a catch-up that replays nothing leaves it in place, and cleared with replayedIds when a replay is abandoned.
    private @Nullable Source<T> source = null;
    // A catch-up with something to replay that this handover's own code asked for. It would wait for that code, so the
    // thread that asked first runs it once it has returned from this handover's code, or hands it to a thread of its own
    // from acceptIfLive(..) or a catch-up whose wait was interrupted, or, after an interrupt made the thread running it
    // give up or leave it, the next thread that returns from a call into this handover. Held until its replay
    // takes the replay turn, so asking again before then, from any thread, adds an ask to it rather than a second
    // replay.
    private @Nullable AskedCatchUp<T> askedByOwnCode = null;
    // Starts the thread handOffCatchUpsAskedByOwnCode() hands the asked catch-ups to. Thread::start outside tests.
    private final Consumer<Thread> startAskedCatchUpThread;
    // Runs on the thread of a failed catch-up once the drain after its replay has ended. Does nothing outside tests.
    private Runnable afterDrainOfFailedReplay = () -> {
    };
    // Runs on the thread of a drain a stop ended, after the lock section that stopped it and before the drain returns.
    // Does nothing outside tests.
    private Runnable afterDrainStopped = () -> {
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

    /**
     * @param deliver Folds a payload, replayed or live. Always called outside this engine's monitor (see the class
     *                javadoc), so it must tolerate concurrent invocation once the handover is live.
     * @param dedupId Extracts the replay-to-live de-dup key from a payload. Two payloads count as one only when their
     *                keys are equal, so the key has to hold everything that identifies a payload. Called outside this
     *                engine's monitor like {@code deliver}, so it must tolerate concurrent invocation too.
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
     * or another, throws instead of waiting. That code is a replayed or live fold, a fold the drain runs, the
     * {@code dedupId} function or a {@link Source} callback, and a catch-up of the handover running it can be waiting
     * for it. So two handovers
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
     *                                     buffer is full, or if this is called while the handover is not live from
     *                                     inside the own code of this or any other blocking handover, as described
     *                                     above. A full buffer refuses only this payload, and the catch-up goes on.
     */
    public void accept(T payload) {
        switch (offer(payload, true)) {
            case APPLIED -> {
            }
            case STOPPED -> throw new PreDispatchRefusalException(this, HandoverMessages.stoppedBeforeApplied(noun));
            case STILL_DELIVERING -> throw new PreDispatchRefusalException(this, HandoverMessages.sameEventStillDelivering(noun));
            case PENDING, BUFFERED, REFUSED, RECORDING_FAILED -> throw new AssertionError("A waiting offer ends applied, stopped, still delivering or thrown.");
        }
    }

    /**
     * Feed a live payload without waiting for the drain, reporting whether it was delivered live, buffered for the
     * drain after the replay, or already delivered by an earlier attempt. Unlike {@link #accept(Object)}, a buffered payload is reported {@code true} before {@code deliver}
     * has applied it. That is only for the write path of an in-memory store the replay reads, where the payload is
     * already stored and a crash empties the store as well as the buffer. A payload from anywhere else goes through
     * {@link #accept(Object)}, which waits until it is applied.
     * <p>
     * A buffered payload whose drain finds another delivery of the same payload still running is applied by that
     * delivery if it succeeds, and delivered again if it fails.
     * <p>
     * While the drain after a replay runs, this call waits on the calling thread until the drain goes live, stops or
     * throws, and then delivers the payload live, or buffers it when the handover is still not live. The wait lasts as
     * long as the drain takes to deliver what it holds, at most the live-buffer cap of payloads, and does not include
     * the marker write. So {@code deliver} must not wait for anything the calling thread holds. A call from inside one
     * of the own deliveries or {@link Source} callbacks of any blocking handover does not wait, and buffers behind the
     * drain instead, since that drain can be waiting for the code it runs in.
     *
     * @return {@code false} when a concurrent delivery of the same payload is already running and this call is not
     *         the one deciding whether it succeeds. {@code true} otherwise, including a de-duplicated repeat of a
     *         payload an earlier attempt already delivered.
     * @throws PreDispatchRefusalException if a prior {@link #catchUp(Source)} has failed, if the live buffer is
     *                                     full while the handover is not live, before a replay included, or if this
     *                                     handover is stopped and not live. Nothing offers a payload refused here
     *                                     again, so a full buffer fails the catch-up. The {@link #catchUp(Source)}
     *                                     running now or next throws and writes no marker, and this handover refuses
     *                                     every later payload. What replaces it replays the payload from the store. A
     *                                     stopped handover neither buffers nor delivers the payload and fails
     *                                     nothing, so the next {@link #catchUp(Source)} replays it from the store.
     *                                     0.34.0 returned {@code false} for a stopped handover instead.
     */
    public boolean acceptReportingDelivery(T payload) {
        return switch (offer(payload, false)) {
            case APPLIED, BUFFERED -> true;
            case STILL_DELIVERING -> false;
            // Nothing drains a stopped handover's buffer until the next catch-up, and nobody offers a payload fed
            // without waiting again, so the caller is told rather than handed a false it cannot act on
            case STOPPED -> throw new PreDispatchRefusalException(this, HandoverMessages.stoppedBeforeBuffered(noun));
            case PENDING, REFUSED, RECORDING_FAILED -> throw new AssertionError("An offer that does not wait ends applied, buffered, stopped, still delivering or thrown.");
        };
    }

    private Answer offer(T payload, boolean waitUntilApplied) {
        return offer(payload, waitUntilApplied, null);
    }

    // The key is null until a live handover needs it. Reading it runs caller code, so it is read outside the lock and
    // the payload is then offered again with it, since the handover can have changed state meanwhile.
    private Answer offer(T payload, boolean waitUntilApplied, @Nullable K key) {
        Objects.requireNonNull(payload, "payload cannot be null");
        Reservation reserved = null;
        Source<T> replayedBy = null;
        Answer notHandled = null;
        boolean needsKey = false;
        synchronized (lock) {
            // Waits for a running drain rather than buffering behind it, so the drain finds the buffer empty and goes
            // live however fast payloads come, and this payload is then decided as if it had just come. Not from
            // inside any handover's own code, since a drain or a replay can be waiting for that code, and nothing
            // waits for a thread outside it.
            boolean waitsForDrain = !insideAnyHandover();
            while (waitsForDrain && draining && !live && !stopped && catchUpFailure == null) {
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
                throw new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), catchUpFailure);
            }
            if (live) {
                if (key == null) {
                    needsKey = true;
                } else if (deliveredIds.contains(key)) {
                    // An earlier attempt already delivered this key, so this call reports it delivered without
                    // redelivering.
                } else if (replayedIds.contains(key)) {
                    // The replay delivered this key, so the payload is applied and must not be applied again. The
                    // source is still owed the call below, outside the lock.
                    replayedBy = source;
                    if (replayedBy != null) {
                        replayCallbacksRunning++;
                    }
                } else if ((reserved = reserve(key)) == null) {
                    // A concurrent delivery of the same key is running right now, outside this lock, and its own
                    // success or failure is what decides deliveredIds (see the inFlight field javadoc). This call
                    // cannot wait for that attempt without blocking under the lock, and reporting delivered would
                    // let a caller acknowledge a payload whose actual delivery has not succeeded yet, and never
                    // will if that attempt throws. Reporting it dropped is always safe to retry, since a
                    // redelivery of the same key lands on deliveredIds once the in-flight attempt actually finishes.
                    notHandled = Answer.STILL_DELIVERING;
                }
            } else if (stopped) {
                // Dropped rather than buffered: the replay that would have drained this buffer was stopped, so
                // nothing is coming to fold it and buffering would just fill up and overflow.
                notHandled = Answer.STOPPED;
            } else if (buffer.size() >= maxBufferedEvents) {
                PreDispatchRefusalException overflow = new PreDispatchRefusalException(this, HandoverMessages.bufferOverflow(maxBufferedEvents));
                if (!waitUntilApplied) {
                    // Nobody redelivers a payload fed without waiting, so going live without it would lose it, and so
                    // would dropping it before a replay. A replay reads its event from the store, but a recording
                    // source learns of its append only from this payload, in the drain (ADR 137). The catch-up fails
                    // instead, writes no marker, and whatever replaces this handover replays the event from the
                    // store.
                    bufferOverflow = overflow;
                    if (catchUpFailure == null) {
                        catchUpFailure = overflow;
                    }
                    answerAwaitedInBuffer(Answer.REFUSED, overflow);
                }
                throw overflow;
            } else if (!waitUntilApplied) {
                buffer.add(new Held<>(payload, false));
                return Answer.BUFFERED;
            } else if (callDepth.get() != null) {
                throw new PreDispatchRefusalException(this, HandoverMessages.acceptedFromOwnDelivery(noun));
            } else if (insideAnyHandover()) {
                // From inside another handover's code. That handover's catch-up can be waiting for this thread, and
                // this handover's drain or replay can be waiting for that catch-up, so the payload is refused rather
                // than waited for.
                throw new PreDispatchRefusalException(this, HandoverMessages.acceptedFromAnotherHandover(noun));
            } else {
                Held<T> held = new Held<>(payload, true);
                buffer.add(held);
                return awaitAnswerUnderLock(held);
            }
        }
        if (needsKey) {
            return offer(payload, waitUntilApplied, dedupKeyToDecideWith(payload));
        }
        if (notHandled != null) {
            return notHandled;
        }
        deliverLive(payload, reserved, replayedBy);
        return Answer.APPLIED;
    }

    // Whether this thread is in the code of any handover, an event ID extractor included, which runs as a callback
    // without counting as a call into the handover
    private static boolean insideAnyHandover() {
        return callsIntoAnyHandover.get() != null || activeCallback.get() != null;
    }

    // Assumes lock is held. Releases it while it waits, since the drain, a stop and a failure all answer under it.
    private Answer awaitAnswerUnderLock(Held<T> held) {
        while (held.answer == Answer.PENDING) {
            try {
                lock.wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (held.answer == Answer.PENDING) {
                    // Taken out of the buffer so a caller that gives up does not leave its place taken. One the drain
                    // already took may still be applied, and the redelivery that follows is de-duplicated.
                    held.answered = buffer.remove(held);
                    throw new PreDispatchRefusalException(this, HandoverMessages.interruptedBeforeApplied(noun), e);
                }
            }
        }
        if (held.answer == Answer.REFUSED) {
            throw new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), held.failure);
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
     *         function returns {@code null}. The failure is checked first, before
     *         the live check, so a payload fed after a permanently failed catch-up fails fast rather than reporting
     *         {@code false} forever for a caller to retry a catch-up that is never coming back.
     */
    public boolean acceptIfLive(T payload) {
        return acceptIfLive(payload, null);
    }

    // The key is null until a live handover needs it, the same as in offer(..)
    private boolean acceptIfLive(T payload, @Nullable K key) {
        Objects.requireNonNull(payload, "payload cannot be null");
        Reservation reserved = null;
        Source<T> replayedBy = null;
        boolean needsKey = false;
        boolean landed;
        synchronized (lock) {
            if (catchUpFailure != null) {
                throw new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), catchUpFailure);
            }
            if (!live) {
                // Refuse without buffering, unlike acceptReportingDelivery. Covers "never started", "still
                // replaying", and "stopped mid-replay" alike, all three are "not live", and a caller here has
                // already promised it can redeliver, so there is nothing to gain by holding the payload instead of
                // asking again later.
                landed = false;
            } else {
                if (key == null) {
                    needsKey = true;
                    landed = false;
                } else if (deliveredIds.contains(key)) {
                    landed = true;
                } else if (replayedIds.contains(key)) {
                    replayedBy = source;
                    if (replayedBy != null) {
                        replayCallbacksRunning++;
                    }
                    landed = true;
                } else {
                    reserved = reserve(key);
                    landed = reserved != null;
                }
            }
        }
        if (needsKey) {
            return acceptIfLive(payload, dedupKeyToDecideWith(payload));
        }
        try {
            if (reserved != null) {
                deliverOutsideLock(payload, reserved);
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
     * by a later {@link #catchUp(Source)} call that itself reaches live.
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
            return live && catchUpFailure == null;
        }
    }

    /**
     * Whether this engine refuses every live payload from now on and will go on refusing. True once a
     * {@link #catchUp(Source)} attempt has thrown a failure it records, which is every failure except one on an
     * interrupted thread, once {@link #acceptReportingDelivery(Object)} has found the live buffer full, or once a
     * payload it reported buffered failed to apply after another delivery of the same payload failed, and never
     * false again after that, since the failure it records is never cleared. False while replaying, while buffering,
     * and once live.
     * <p>
     * Distinct from {@link #isReadyForLiveDelivery()}, which is also false during a replay that is going to
     * succeed. A caller deciding whether to stop for good needs to tell those two apart, and reading this after
     * the fact is safe precisely because it only ever goes from false to true.
     */
    public boolean refusesPermanently() {
        synchronized (lock) {
            return catchUpFailure != null;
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
            throw new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), failure);
        }
    }

    /**
     * Stop a handover that has not gone live and has no {@link #catchUp(Source)} running, the same way a stopped
     * replay leaves one. Every payload a caller is waiting on is answered as not applied, and later payloads are not
     * buffered, until the next {@link #catchUp(Source)}. Without this, a caller that fed a payload before any catch-up
     * started would wait for one that a shutting-down application never runs.
     * <p>
     * Does not stop a live handover or one with a catch-up running. A running replay is stopped through
     * {@link Source#keepReplaying()} instead, and it answers the waiting callers itself.
     * <p>
     * A catch-up that still waits for live deliveries to end asks {@link Source#keepReplaying()} again after this call.
     * On {@code false} it returns without replaying, and a handover that was live delivers what it buffered and goes
     * live again while those deliveries still run.
     */
    public void stopIfNotCatchingUp() {
        synchronized (lock) {
            stopsRequested++;
            if (!live && catchUpsInProgress == 0) {
                stopUnderLock();
            }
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
     * A catch-up with nothing to replay that arrives while a catch-up with a replay runs, its drain, marker and failure
     * handling included, waits until that catch-up returns or throws, and one that arrives while another one drains
     * waits until that drain ends. Two drains never run at once.
     * The running replay drains the buffer and goes live even if it is stopped, so once this returns
     * {@code true}, {@link #acceptIfLive(Object)} accepts unless a replay started after this call. When a catch-up on
     * this handover failed while it waited, this throws instead, with a catch-up failure recorded while it waited as
     * the cause. Its own refusal is not recorded as a failure. A call from inside that replay's own folds, drain or
     * {@link Source} callbacks returns {@code true} without waiting, because the replay cannot end before the call
     * returns.
     * <p>
     * A call from another handover's callback returns {@code true} as soon as the request is queued.
     * The marker lookup and activation run on a virtual thread after the outermost callback on the calling thread
     * returns. This handover runs requests in the order callbacks submit them as they return. The worker logs failures.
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
     * A catch-up with something to replay called from code this handover is running returns {@code true} without
     * waiting, since the deliveries and the replay it would wait for cannot end before that code returns. That code is
     * a fold, live or replayed, and every {@link Source} callback. The {@code true} means the catch-up was asked for,
     * not that it has run. Its replay runs once that code has returned, on the thread of the first call that asked for
     * it, and replays like any other catch-up. On that thread it runs before the {@link #accept(Object)},
     * {@link #acceptReportingDelivery(Object)} or {@code catchUp} call made from outside this handover's own code
     * returns, unless an interrupt makes that thread give it up, leave it or hand it off as described below, or the
     * thread hands it off while a marker runs, as described next. When that call is {@link #acceptIfLive(Object)}, the
     * replay runs on a virtual thread that call starts instead, before {@link #acceptIfLive(Object)} returns without
     * waiting for it. When that thread cannot be built or does not start, {@link #acceptIfLive(Object)} logs a warning
     * and throws what building or starting it threw, or, when the delivery threw too, throws what the delivery threw
     * with that failure added as suppressed. The calls stay asked for, as described below for an interrupt. While the
     * {@link Source#markCaughtUp()} of a catch-up runs on another thread, an {@link #accept(Object)} or
     * {@link #acceptReportingDelivery(Object)} starts such a virtual thread the same way and returns without waiting for
     * the replay, also when the replay already waited for its turn as the marker started. That replay waits for the
     * catch-up running the marker to return, and the marker can be waiting for the call. A live payload fed after the
     * marker has returned is buffered and delivered after that replay, also before that thread has started. When that
     * thread does not start, live delivery goes on and the calls stay asked for. A call
     * from any thread that asks before that replay takes its turn asks for the same replay, so a call on another thread
     * can return
     * before the replay has run. That replay keeps replaying while the {@link Source} of any call it stands for answers
     * {@link Source#keepReplaying()} with {@code true}, and makes every other call on the source of the call that asked
     * last.
     * <p>
     * A call can be refused when a catch-up on this handover fails after the call asked and before its replay starts,
     * or, when the history turns out to be caught up already, before this handover goes live. A replay whose every
     * call was refused does not run, and another catch-up that fails while the replay runs refuses none of its calls. A
     * call made on a handover that had already failed is not refused for that failure. Neither a stop nor a refusal is
     * reported. A failure of its replay is handled like that of any other catch-up, so unless it failed on an
     * interrupted thread, this handover refuses every later payload. A {@code catchUp} call that runs the replay throws
     * that failure. An {@link #accept(Object)} or {@link #acceptReportingDelivery(Object)} that runs it, or the thread
     * an {@link #acceptIfLive(Object)} started for it, logs the failure instead of throwing it, since the failure is
     * not about the payload that was fed.
     * <p>
     * An interrupt keeps the thread that runs such a replay from waiting. When that thread is interrupted where the
     * replay would wait, for the deliveries or for another replay, it gives up every call made on it that is still
     * asked for, logs a warning, and runs no further replay before it returns. When the replay fails on an interrupted
     * thread, as above, the thread puts back every call the replay stands for, logs a warning, and runs no further
     * replay before it returns. It throws nothing for that failure, not even from a {@code catchUp}. The calls it puts
     * back, and the calls on other threads when it gives up, stay asked for. A later call into this handover takes them
     * over when it is made from outside this handover's own code, on any thread, and is a {@code catchUp}, or an
     * {@link #accept(Object)} or {@link #acceptReportingDelivery(Object)} that delivers its payload live or finds it
     * delivered already. Before that call returns or throws, their replay has run, been refused, or been given up or
     * put back again as above. An {@link #acceptIfLive(Object)} that returns, and a {@code catchUp} interrupted as
     * described below, start a virtual thread for them instead, and return without waiting for their replay. A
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
     * @return {@code true} when the catch-up finished and the handover is live, or, for a call from code this handover
     * is running, once the catch-up has been asked for. For a catch-up with nothing to replay called from inside
     * another handover's code while a drain runs here, {@code true} without waiting for that drain to go live.
     * {@code false} when
     * {@link Source#keepReplaying()} stopped it, while it waited for the deliveries, in the replay or while the buffer
     * was delivered, and then no marker is written. A handover that was not live before stops with the payloads not yet
     * delivered kept in the buffer, and one that was live delivers them and stays live. {@code false} too when the
     * calling thread was
     * interrupted while waiting for
     * the deliveries or the replay already running to end. The interrupt stays on the thread, even when a fold this
     * call ran after the wait cleared it, and {@link #catchUpReportingOutcome(Source)} tells this {@code false} apart
     * from a stop. An interrupted wait for
     * the deliveries changes nothing on the handover, and the replay an interrupted call waited for still goes live
     * when it ends. A failure throws rather than returning either, and so does a failure of a replay that code this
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
     * @return {@link CatchUpOutcome#CAUGHT_UP} where {@link #catchUp(Source)} returns {@code true}, including when
     * an activation was queued from a callback,
     * {@link CatchUpOutcome#INTERRUPTED} when the calling thread was interrupted while it waited for the deliveries or
     * for a replay already running, and {@link CatchUpOutcome#STOPPED} for every other {@code false}.
     */
    public CatchUpOutcome catchUpReportingOutcome(Source<T> source) {
        Objects.requireNonNull(source, "source cannot be null");
        if (deferForeignActivation(this, () -> catchUpReportingOutcome(source))) {
            return CatchUpOutcome.CAUGHT_UP;
        }
        return runCatchUp(source, null);
    }

    /**
     * Run a Spring-owned live-only activation. The owner clears its claim and calls
     * {@link #stopIfNotCatchingUp()} to wake this call if it is waiting for another catch-up.
     * The claim check runs under the handover monitor and must return without blocking.
     */
    public boolean goLiveWhile(BooleanSupplier stillWanted) {
        Objects.requireNonNull(stillWanted, "stillWanted cannot be null");
        Source<T> liveOnly = new Source<>() {
            @Override
            public boolean isAlreadyCaughtUp() {
                return true;
            }

            @Override
            public Stream<T> replay() {
                throw new AssertionError("A live-only activation has no history to replay.");
            }

            @Override
            public void markCaughtUp() {
                throw new AssertionError("A live-only activation has no history to mark.");
            }

            @Override
            public boolean keepReplaying() {
                return stillWanted.getAsBoolean();
            }
        };
        return runCatchUp(liveOnly, stillWanted) == CatchUpOutcome.CAUGHT_UP && isReadyForLiveDelivery();
    }

    private CatchUpOutcome runCatchUp(Source<T> source, @Nullable BooleanSupplier activationWanted) {
        CatchUpOutcome outcome;
        try {
            outcome = catchUpNow(source, null, activationWanted);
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
         * The catch-up finished and the handover is live, or a call from a callback queued the catch-up.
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
     * stands for answers {@link Source#keepReplaying()} with {@code true}. Asked from that replay's
     * {@link Source#replay()} before it reads, so its wait counts only the calls merged into this replay and not a
     * call waiting for a later turn. {@code false} when no replay holds the turn.
     */
    public boolean runningReplayKeepsReplaying() {
        Source<T> running;
        synchronized (lock) {
            // An ended replay's source stays in the field
            running = replayTurnHeld ? source : null;
        }
        return running != null && callUser(running::keepReplaying);
    }

    // The asked request is the one this call runs, when this handover's own code asked for it.
    private CatchUpOutcome catchUpNow(Source<T> source, @Nullable AskedCatchUp<T> asked,
                                     @Nullable BooleanSupplier activationWanted) {
        synchronized (lock) {
            if (activationWanted != null && !activationWanted.getAsBoolean()) {
                return CatchUpOutcome.STOPPED;
            }
            // A fresh catch-up revives a handover a previous one stopped, so stopping is recoverable by replaying
            // again rather than only by building a new one.
            stopped = false;
            catchUpsInProgress++;
        }
        // Tracks whether replayStarted() ran and replayCompleted() has not yet closed it out, so the catch block below
        // knows whether there is a replay lifecycle left open to abandon, rather than calling replayAbandoned() after
        // a clean replayCompleted() has already told the view its batch is durable.
        boolean replayOpen = false;
        // Whether this call took the replay turn, so only the call that took it gives it back.
        boolean holdsReplayTurn = false;
        // Set once enterOwnCall() returns, so the finally below takes back only a depth this call added.
        boolean enteredOwnCall = false;
        // Set when this call refuses because another catch-up failed, so the catch block below does not record that
        // refusal as a failure of its own.
        boolean refusedForAnotherFailure = false;
        // Set while this call counts in catchUpsAwaitingLiveDeliveries, so the finally below takes back only its own.
        boolean awaitsLiveDeliveries = false;
        try {
            enterOwnCall();
            enteredOwnCall = true;
            if (callUser(source::isAlreadyCaughtUp)) {
                Throwable failedWhileWaiting = null;
                synchronized (lock) {
                    // Not from inside the running replay's or drain's own folds or callbacks, which cannot end while
                    // this call waits for them. From inside another handover's code only a running replay is waited
                    // for, since that code can be what this handover's drain is waiting for.
                    boolean fromOwnCode = Objects.requireNonNull(callDepth.get()) > 1;
                    boolean outsideEveryHandover = Objects.requireNonNull(callsIntoAnyHandover.get()) == 1;
                    boolean waitForTurn = activationWanted != null || outsideEveryHandover;
                    if (waitForTurn ? replayTurnHeld || draining : !fromOwnCode && replayRunning) {
                        // Waits for the catch-up holding the replay turn to return or throw, and for a drain to end,
                        // so this call does not report the handover live while acceptIfLive(..) still refuses, or
                        // while that catch-up can still record a failure. The turn outlasts its replay, its drain,
                        // its marker and its failure handling, where replayRunning ends before the drain.
                        RecordedFailure failureBeforeWaiting = latestFailure;
                        Throwable catchUpFailureBeforeWaiting = catchUpFailure;
                        boolean waited = true;
                        if (activationWanted != null) {
                            waited = awaitActivationTurnUnderLock(activationWanted);
                        } else if (replayTurnHeld) {
                            if (replayRunning) {
                                // Set before the wait, so the running replay goes live even if it is stopped
                                // meanwhile. A replay already in its drain is left to stop as it would, since this
                                // call drains after it.
                                liveWhenReplayStops = true;
                            }
                            waited = awaitRunningReplayUnderLock(asked);
                        }
                        // A drain that another catch-up with nothing to replay started once that replay ended. No
                        // replay starts while one runs, so a replay running after this wait started after it.
                        if (activationWanted == null && waited && outsideEveryHandover) {
                            waited = awaitDrainUnderLock();
                        }
                        if (!waited) {
                            if (asked != null && !asked.steppedAside) {
                                asked.gaveUp = true;
                            }
                            return CatchUpOutcome.INTERRUPTED;
                        }
                        if (asked == null && latestFailure != null && latestFailure != failureBeforeWaiting) {
                            failedWhileWaiting = latestFailure.cause();
                        } else if (asked == null && catchUpFailureBeforeWaiting == null && catchUpFailure != null) {
                            // A drain that throws records its failure in the lock section that ends it, and a write
                            // that overflows the buffer records one, before the catch-up records either as the latest.
                            failedWhileWaiting = catchUpFailure;
                        }
                    }
                    if (activationWanted != null && !activationWanted.getAsBoolean()) {
                        return CatchUpOutcome.STOPPED;
                    }
                    if (asked != null && everyAnsweredAskRefusedUnderLock(asked)) {
                        // Refused without a report, the same as a replay whose every ask was refused. The failure can
                        // come while this call waited or before it took this lock.
                        return CatchUpOutcome.STOPPED;
                    }
                    // The place the asks held among the waiting catch-ups, which this drain takes over. A going live
                    // owed to them alone is this drain's to give.
                    boolean liveOwedToAsks = asked != null && asked.holdsAwaitingPlace && liveOwedToAwaiting
                            && catchUpsAwaitingLiveDeliveries == 1;
                    if (asked != null) {
                        dropAwaitingPlaceUnderLock(asked);
                    }
                    if (failedWhileWaiting == null) {
                        if (replayRunning || draining) {
                            // A replay or drain this call does not wait for, one that started while it waited, or a
                            // replay or drain running on this thread. It delivers the buffer when it ends, and goes
                            // live even if it is stopped.
                            liveWhenReplayStops = true;
                            return CatchUpOutcome.CAUGHT_UP;
                        }
                        // Claimed under the same lock that read replayRunning and draining, so neither a replay nor a
                        // second drain can start between the two and deliver into the view next to this drain.
                        if (activationWanted != null && live) {
                            return CatchUpOutcome.CAUGHT_UP;
                        }
                        draining = true;
                        // A stop of this drain leaves the handover in the phase it had here. A catch-up that this
                        // drain's own code asks for sets it to go live instead.
                        liveWhenReplayStops = live || liveOwedToAsks;
                        // A drain this call waited for can have stopped the handover, and the payloads fed during
                        // this drain belong in its buffer.
                        stopped = false;
                    }
                }
                if (failedWhileWaiting != null) {
                    refusedForAnotherFailure = true;
                    throw new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), failedWhileWaiting);
                }
                return deliverBufferAndGoLive(source, null, activationWanted != null)
                        ? CatchUpOutcome.CAUGHT_UP : CatchUpOutcome.STOPPED;
            }
            if (Objects.requireNonNull(callDepth.get()) > 1) {
                // Called from this handover's own code, which holds up everything the replay would wait for.
                synchronized (lock) {
                    if (askedByOwnCode == null) {
                        askedByOwnCode = new AskedCatchUp<>(Thread.currentThread());
                    }
                    // Every ask is kept, since asks can reach this lock in another order than the one their sources
                    // were made in, and each answers keepReplaying() and a failure for itself.
                    askedByOwnCode.asks.add(new Ask<>(source, Thread.currentThread(), latestFailure));
                    // Not from inside another handover's code or a callback, since this thread runs the asks or hands
                    // them off only once it has left all of them
                    if (liveHeldOpenForMarker && activeCallback.get() == null
                            && Objects.equals(callsIntoAnyHandover.get(), callDepth.get())) {
                        reserveAwaitingPlaceUnderLock(askedByOwnCode);
                    }
                }
                return CatchUpOutcome.CAUGHT_UP;
            }
            boolean stoppedMidReplay = false;
            boolean drainAfterGivingUp = false;
            boolean everyAskRefused = false;
            Source<T> askedSources = null;
            Throwable alreadyFailed = null;
            // Read before the wait, so the check after it asks whether a catch-up failed while this call waited
            // rather than whether the handover had already failed when the caller asked for this one.
            Throwable failureBeforeWaiting;
            synchronized (lock) {
                failureBeforeWaiting = catchUpFailure;
                // Stops a further live delivery from starting, which is what the wait below waits out. Nothing opens
                // it again while this call waits, so the deliveries it waits for only end. That it was live is kept
                // for whichever waiting catch-up replays or gives up first. A marker running after its drain keeps
                // live open until it returns, and the waiting catch-up cannot replay before that anyway.
                if (!liveHeldOpenForMarker) {
                    liveOwedToAwaiting |= live;
                    live = false;
                }
                catchUpsAwaitingLiveDeliveries++;
                awaitsLiveDeliveries = true;
            }
            LiveDeliveriesWait waited;
            boolean stoppedWhileWaiting = false;
            // No stop count, so a call that has to wait asks its source once first. The stop can have come before this.
            long stopsAsked = -1;
            int asksAsked = 0;
            do {
                Source<T> sourceToAsk = source;
                synchronized (lock) {
                    if (stoppedWhileWaiting && asked != null && asked.asks.size() != asksAsked) {
                        // An ask that came while the sources were asked can be newer than the stop.
                        stoppedWhileWaiting = false;
                        stopsAsked = -1;
                    }
                    // An interrupted thread waits again, which answers INTERRUPTED while a delivery is left. The catch-ups
                    // asked for on it then go to a thread of their own, and a stop would run them here.
                    waited = stoppedWhileWaiting && !isInterruption()
                            ? LiveDeliveriesWait.STOPPED : awaitLiveDeliveriesUnderLock(stopsAsked, asked);
                    if (waited == LiveDeliveriesWait.ASK_SOURCE) {
                        stopsAsked = stopsRequested;
                        if (asked != null) {
                            asksAsked = asked.asks.size();
                            sourceToAsk = sourceOf(asked.asks);
                        }
                    } else if (asked == null && waited != LiveDeliveriesWait.INTERRUPTED
                            && catchUpFailure != null && catchUpFailure != failureBeforeWaiting) {
                        // The catch-up this call waited for failed, which leaves the handover refusing everything and its
                        // caller told to replace it. So this replay does not start and fold a history into a view its
                        // caller was told to stop using. A caller that asks for a catch-up on a handover that had already
                        // failed still gets one, which is what it asked for.
                        alreadyFailed = catchUpFailure;
                    } else if (waited == LiveDeliveriesWait.STEPPED_ASIDE) {
                        // Nothing to give back, since live stays open until the marker returns. The asks took this
                        // call's place among the waiting catch-ups as they stepped aside, and the thread they go to
                        // waits in it.
                    } else if (waited != LiveDeliveriesWait.ENDED) {
                        // The wait was interrupted or stopped, so this call gives up rather than replaying next to a
                        // delivery it never waited out. A catch-up that would have gone live during the wait did so for
                        // its own caller, so that is read from liveOwedToAwaiting, not only what this call read before
                        // it. While another catch-up still waits, the going live stays owed to it, since its replay
                        // comes before what buffered live.
                        if (asked != null) {
                            if (waited == LiveDeliveriesWait.STOPPED) {
                                // Every ask was stopped, so none is left for a later call the way an interrupt leaves
                                // them.
                                asked.answered = asksAsked;
                            } else {
                                asked.gaveUp = true;
                            }
                        }
                        if (live || liveOwedToAwaiting && catchUpsAwaitingLiveDeliveries == 1) {
                            drainAfterGivingUp = takeLiveOwedUnderLock();
                        } else if (!liveOwedToAwaiting && catchUpsInProgress == 1) {
                            // Only when no other catch-up is running. Stopping is this call's answer for its own caller,
                            // and while another one is going live or waiting for its turn the handover is that call's,
                            // with the payloads after this belonging in its buffer rather than dropped.
                            stopUnderLock();
                        }
                    } else if (asked != null && (askedSources = takeAsksUnderLock(asked)) == null) {
                        // Refused without a report, the same as before this call started, so a handover that was live
                        // goes live again with what buffered during the wait, or leaves that to a catch-up still
                        // waiting.
                        everyAskRefused = true;
                        if (!liveOwedToAwaiting) {
                            answerAwaitedInBuffer(Answer.REFUSED, catchUpFailure);
                        } else if (catchUpsAwaitingLiveDeliveries == 1) {
                            drainAfterGivingUp = takeLiveOwedUnderLock();
                        }
                    } else {
                        if (askedSources != null) {
                            source = askedSources;
                        }
                        // Taken here rather than read before the wait, because a catch-up that would have gone live
                        // while this call waited left that owed instead. This replay's drain goes live for it, or
                        // leaves it owed again for a catch-up that still waits.
                        liveWhenReplayStops = liveOwedToAwaiting || live;
                        liveOwedToAwaiting = false;
                        live = false;
                        replayRunning = true;
                        replayTurnHeld = true;
                        replayTurnsTaken++;
                        holdsReplayTurn = true;
                        // Cleared again here, not only when this call was entered, because the catch-up it waited for can
                        // have stopped in between. The payloads arriving during this replay belong in its buffer, and a
                        // handover left stopped would drop them.
                        stopped = false;
                    }
                    if (waited != LiveDeliveriesWait.ASK_SOURCE) {
                        awaitsLiveDeliveries = false;
                        stopAwaitingLiveDeliveriesUnderLock();
                    }
                }
                if (waited == LiveDeliveriesWait.ASK_SOURCE) {
                    stoppedWhileWaiting = isStopped(sourceToAsk);
                }
            } while (waited == LiveDeliveriesWait.ASK_SOURCE);
            if (everyAskRefused) {
                if (drainAfterGivingUp) {
                    deliverBufferAndGoLive();
                }
                return CatchUpOutcome.STOPPED;
            }
            if (alreadyFailed != null) {
                refusedForAnotherFailure = true;
                throw new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), alreadyFailed);
            }
            if (waited != LiveDeliveriesWait.ENDED) {
                if (drainAfterGivingUp) {
                    // Payloads taken into the buffer while live was false were reported handled or are waited on, so
                    // they are delivered here rather than being left behind a handover that is live again.
                    deliverBufferAndGoLive();
                }
                return waited == LiveDeliveriesWait.STOPPED ? CatchUpOutcome.STOPPED : CatchUpOutcome.INTERRUPTED;
            }
            // Read again under the turn, since the catch-up that held the turn while this call waited can have written
            // the marker
            if (callUser(source::isAlreadyCaughtUp)) {
                synchronized (lock) {
                    // Drains the way a catch-up with nothing to replay does, holding the turn until it returns.
                    replayRunning = false;
                    draining = true;
                }
                return deliverBufferAndGoLive(source) ? CatchUpOutcome.CAUGHT_UP : CatchUpOutcome.STOPPED;
            }
            synchronized (lock) {
                // Every key belongs to the source a suppression reports to, so a new replay starts from none. Written
                // only now, so a turn that replays nothing leaves the keys and the source of the replay before it.
                replayedIds.clear();
                this.source = source;
            }
            runUser(source::replayStarted);
            replayOpen = true;
            Stream<T> history = callUser(source::replay);
            try (ReplayClose close = () -> runUser(history::close)) {
                Iterator<T> replaying = callUser(history::iterator);
                while (callUser(replaying::hasNext)) {
                    // Checked before the fold rather than after, so a stop takes effect on the payload it arrived for
                    // rather than one later.
                    if (!callUser(source::keepReplaying)) {
                        stoppedMidReplay = true;
                        break;
                    }
                    T replayed = callUser(replaying::next);
                    // Outside the monitor on purpose: only the cache write needs it, neither the caller's fold nor its
                    // key function.
                    K key = dedupKey(replayed);
                    runUser(() -> deliver.accept(replayed));
                    synchronized (lock) {
                        replayedIds.add(key);
                        throwIfBufferOverflowedUnderLock();
                    }
                }
            }
            // Checked again here, once more, even though the loop above already checks it before every fold: that
            // check runs before each payload, never after the last one, so a stop or a cancelled attempt landing
            // while the final fold is still in flight would otherwise reach markCaughtUp() unnoticed, for a
            // history the id's current owner never folded. Reusing keepReplaying() for this, rather than reading
            // it as "only asked before a fold", is deliberate: whatever it means to no longer own the replay, it
            // means the exact same thing whether that is discovered before a fold or right after the last one.
            if (!stoppedMidReplay && !callUser(source::keepReplaying)) {
                stoppedMidReplay = true;
            }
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
                        draining = true;
                    } else {
                        stopUnderLock();
                    }
                }
                if (goLive) {
                    // What buffered while the replay ran reaches the view now that it has thrown its replay batch away.
                    deliverBufferAndGoLive();
                }
                return CatchUpOutcome.STOPPED;
            }
            // Ordered before the live buffer drain and before markCaughtUp(), so anything a replay-aware view
            // buffered is durable before either runs (ADR 110).
            runUser(source::replayCompleted);
            replayOpen = false;
            synchronized (lock) {
                replayRunning = false;
                draining = true;
            }
            try {
                if (!deliverBufferAndGoLive(source, null, false, true)) {
                    // Stopped after the history was read. No marker, so the next catch-up replays the history again.
                    return CatchUpOutcome.STOPPED;
                }
                runUser(source::markCaughtUp);
            } finally {
                synchronized (lock) {
                    endLiveHeldOpenForMarkerUnderLock();
                }
            }
            return CatchUpOutcome.CAUGHT_UP;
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
            boolean failedOnInterrupt = !refusedForAnotherFailure && isInterruption();
            if (replayOpen) {
                abandonReplayWithoutMasking(source);
            }
            boolean deliverBuffer;
            synchronized (lock) {
                // Only the call holding the replay turn owns the replay state. One that failed before taking it, its
                // marker lookup say, would otherwise drain or clear the state of a replay another call is running.
                deliverBuffer = holdsReplayTurn && replayRunning && liveWhenReplayStops;
                if (holdsReplayTurn) {
                    // Cleared under the lock that read liveWhenReplayStops, so a catch-up with nothing to replay
                    // arriving now drains the buffer itself rather than leaving it to a replay that no longer will,
                    // or waits for the drain below.
                    replayRunning = false;
                }
                if (deliverBuffer) {
                    draining = true;
                }
            }
            if (deliverBuffer) {
                // A payload taken into the buffer during a replay on a live handover was reported handled or is
                // waited on, so it is delivered before the failure makes this handover refuse everything after it.
                // The drain records the failure in the lock section that ends it, so a payload from outside that
                // waited for this drain is refused rather than delivered live next to a failed catch-up. One that
                // failed on an interrupt is not recorded, and its drain goes live.
                try {
                    deliverBufferAndGoLive(null, failedOnInterrupt ? null : e);
                } catch (Throwable deliveryFailure) {
                    // Skip the instance itself. A view can throw one shared exception object from both the replay and
                    // the drain, and addSuppressed refuses to suppress an exception under itself. The
                    // IllegalArgumentException it throws would escape before the failure below is recorded, so the
                    // catch-up would not refuse the payloads after it.
                    if (deliveryFailure != e) {
                        e.addSuppressed(deliveryFailure);
                    }
                }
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
                throw e;
            }
            synchronized (lock) {
                // The first failure is the one that matters, so a later call refusing because of it does not take its
                // place and hide the cause.
                if (catchUpFailure == null) {
                    catchUpFailure = e;
                }
                if (!refusedForAnotherFailure) {
                    latestFailure = new RecordedFailure(e);
                }
                if (holdsReplayTurn) {
                    replayRunning = false;
                }
                // A failed handover refuses every payload, so one a caller is still waiting on is refused too.
                answerAwaitedInBuffer(Answer.REFUSED, catchUpFailure);
            }
            throw e;
        } finally {
            try {
                if (enteredOwnCall) {
                    exitOwnCall();
                }
            } finally {
                synchronized (lock) {
                    if (holdsReplayTurn) {
                        replayTurnHeld = false;
                    }
                    if (awaitsLiveDeliveries) {
                        stopAwaitingLiveDeliveriesUnderLock();
                    }
                    catchUpsInProgress--;
                    // The last catch-up to return stops a handover that is neither live nor failed, so no waiting
                    // payload goes unanswered. An interrupted catch-up that is not the last to return does not stop it.
                    if (catchUpsInProgress == 0 && !live && catchUpFailure == null) {
                        stopUnderLock();
                    }
                    lock.notifyAll();
                }
            }
        }
    }

    // Guarded so that a source's own replayAbandoned() throwing cannot replace the failure (or stop) that made the
    // engine call it in the first place; the contract asks the source not to throw here, but this engine does not
    // trust that.
    private void abandonReplayWithoutMasking(Source<T> source) {
        // A view that buffers during a replay discards that buffer here, so a key the replay left behind would
        // suppress the only copy of an event the read model never got. Forgetting it costs a view that wrote through
        // a second delivery, which at-least-once delivery allows.
        synchronized (lock) {
            replayedIds.clear();
            this.source = null;
        }
        try {
            runUser(source::replayAbandoned);
        } catch (Throwable ignored) {
        }
    }

    // Assumes lock is held. Releases it while it waits for every live delivery, replay callback and replay already
    // running, so the replay about to start is the only thing writing to the view. None starts meanwhile, since live
    // is false. A catch-up that is replaying is waited for like the rest, through its drain and its marker: one that
    // finishes takes the handover live, and a second replay running past that point would have live payloads folded
    // next to it and thrown away if it stops.
    // Answers INTERRUPTED when the wait was interrupted, so a caller shutting this down is not held by a fold that never
    // returns. The interrupt stays on the thread for whoever asked for it. Answers ASK_SOURCE while only live deliveries
    // are left to wait for and stopsRequested has moved past stopsAsked, since the source that says whether the stop is
    // for this catch-up can only be asked without the lock. The caller asks it and waits again. Answers STEPPED_ASIDE
    // when the asks this call replays step aside for a marker, see stepsAsideForMarkerUnderLock(..).
    private LiveDeliveriesWait awaitLiveDeliveriesUnderLock(long stopsAsked, @Nullable AskedCatchUp<T> asked) {
        while (!inFlight.isEmpty() || replayCallbacksRunning > 0 || draining || replayTurnHeld) {
            if (stepsAsideForMarkerUnderLock(asked)) {
                return LiveDeliveriesWait.STEPPED_ASIDE;
            }
            if (stopsRequested != stopsAsked && !draining && !replayTurnHeld) {
                return LiveDeliveriesWait.ASK_SOURCE;
            }
            try {
                awaitNotification(lock);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return LiveDeliveriesWait.INTERRUPTED;
            }
        }
        return LiveDeliveriesWait.ENDED;
    }

    private enum LiveDeliveriesWait {ENDED, INTERRUPTED, ASK_SOURCE, STOPPED, STEPPED_ASIDE}

    // Assumes lock is held. Whether a run for a live delivery hands its asks to a thread of its own, because a marker
    // runs on another thread. Their replay would wait for the marker's catch-up to return, and the marker can be
    // waiting for that delivery.
    private boolean stepsAsideForMarkerUnderLock(@Nullable AskedCatchUp<T> asked) {
        if (asked == null || !asked.runForDelivery || !liveHeldOpenForMarker) {
            return false;
        }
        asked.steppedAside = true;
        reserveAwaitingPlaceUnderLock(asked);
        return true;
    }

    // Assumes lock is held. Counts asks that a marker on another thread keeps from running yet as a catch-up waiting
    // for live deliveries to end, from the moment they are asked for during the marker or step aside for it until the
    // catch-up that replays them takes its turn or they are let go of. So the marker's return closes live for them, and
    // what is fed after it buffers behind their replay, also while no thread runs them yet.
    private void reserveAwaitingPlaceUnderLock(AskedCatchUp<T> asked) {
        if (asked.holdsAwaitingPlace) {
            return;
        }
        asked.holdsAwaitingPlace = true;
        catchUpsInProgress++;
        catchUpsAwaitingLiveDeliveries++;
    }

    // Assumes lock is held. Gives back the place reserveAwaitingPlaceUnderLock(..) took, for a caller that goes live
    // itself or counts as a waiting catch-up itself, which leaves going live to it.
    private void dropAwaitingPlaceUnderLock(AskedCatchUp<T> asked) {
        if (!asked.holdsAwaitingPlace) {
            return;
        }
        asked.holdsAwaitingPlace = false;
        catchUpsInProgress--;
        stopAwaitingLiveDeliveriesUnderLock();
    }

    // Assumes lock is held. Gives back that place for asks let go of while no catch-up counts for them, the way the last
    // waiting catch-up to give up does. True tells the caller to run the drain this claims with
    // drainForReleasedPlace().
    private boolean releaseAwaitingPlaceUnderLock(AskedCatchUp<T> asked) {
        if (!asked.holdsAwaitingPlace) {
            return false;
        }
        boolean drain = liveOwedToAwaiting && catchUpsAwaitingLiveDeliveries == 1 && takeLiveOwedUnderLock();
        dropAwaitingPlaceUnderLock(asked);
        if (!drain && catchUpsInProgress == 0 && !live && catchUpFailure == null) {
            stopUnderLock();
        }
        lock.notifyAll();
        return drain;
    }

    // Runs the drain releaseAwaitingPlaceUnderLock(..) claimed, on a thread that has left this handover's code. The
    // drain records its failure the way any drain does, and it is logged rather than thrown, since the code that asked
    // for the catch-up was told true and the call this runs in can be one that fed a payload. No catch-up runs around
    // this drain to answer the callers waiting in the buffer when it fails, so it answers them itself, see
    // endFailedDrainForReleasedPlace().
    private void drainForReleasedPlace() {
        try {
            deliverBufferAndGoLive();
        } catch (Throwable e) {
            endFailedDrainForReleasedPlace();
            log.error("The {} could not deliver what it buffered behind a catch-up its own code asked for and that "
                    + "was let go of.", describe(), e);
        }
    }

    // The end a failed catch-up gives what its drain left, for the drain drainForReleasedPlace() ran. A recorded
    // failure refuses every payload a caller waits on, as in catchUpNow(..). The asks let go of before this drain were
    // not its to answer, so they keep their replay. A drain that recorded nothing was interrupted, and with no catch-up
    // left to drain the buffer and no drain running, the handover stops, which answers those callers, the way the last
    // waiting catch-up to give up stops it. A catch-up still in progress drains the buffer instead.
    private void endFailedDrainForReleasedPlace() {
        synchronized (lock) {
            if (catchUpFailure != null) {
                answerAwaitedInBuffer(Answer.REFUSED, catchUpFailure);
            } else if (!draining && !live && catchUpsInProgress == 0) {
                stopUnderLock();
            }
        }
    }

    // Assumes lock is held. Takes the going live owed to the waiting catch-ups. The replay or drain running now goes
    // live with what buffered when it ends, even if it is stopped, since a second drain next to it would deliver out
    // of order. Otherwise the drain is claimed here, and true tells the caller to run it, the way a catch-up with
    // nothing to replay drains, with a replay waiting rather than starting next to it.
    private boolean takeLiveOwedUnderLock() {
        liveOwedToAwaiting = false;
        if (replayRunning || draining) {
            liveWhenReplayStops = true;
            return false;
        }
        draining = true;
        return true;
    }

    // Assumes lock is held. Ends live held open for a marker. A catch-up still waiting for live deliveries to end takes
    // going live from here, after what the marker delivered, so live traffic cannot keep it from replaying.
    private void endLiveHeldOpenForMarkerUnderLock() {
        if (!liveHeldOpenForMarker) {
            return;
        }
        liveHeldOpenForMarker = false;
        if (live && catchUpsAwaitingLiveDeliveries > 0) {
            live = false;
            liveOwedToAwaiting = true;
        }
    }

    // Assumes lock is held. A going live still owed when the last waiting catch-up leaves without taking it is dropped.
    // Only a failure of another catch-up or a throw leaves it so, and the handover refuses or stops then.
    private void stopAwaitingLiveDeliveriesUnderLock() {
        if (--catchUpsAwaitingLiveDeliveries == 0) {
            liveOwedToAwaiting = false;
        }
    }

    // Asked during the wait, so not while the thread holds the lock. A source that throws has not stopped the catch-up.
    // The replay asks it again, and a failure there delivers what a live handover buffered before it is recorded.
    private boolean isStopped(Source<T> source) {
        try {
            return !callUser(source::keepReplaying);
        } catch (Throwable e) {
            return false;
        }
    }

    // Assumes lock is held. Object.wait() returns normally with the interrupt flag still set when a notify moves the
    // waiter off the wait set before the interrupt does, which the Java language specification allows. Entering the
    // same wait on that thread would throw, so this throws for it too, and a wait the thread was interrupted in never
    // reads as an uninterrupted one.
    static void awaitNotification(Object lock) throws InterruptedException {
        lock.wait();
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException();
        }
    }

    // Assumes lock is held. Releases it while it waits for the catch-up holding the replay turn now to return or
    // throw, which is after its drain and its marker, and not for a replay that takes the turn after it. Returns false
    // when the wait was interrupted, leaving the interrupt on the thread, and when the asks this call replays step aside
    // for a marker.
    private boolean awaitRunningReplayUnderLock(@Nullable AskedCatchUp<T> asked) {
        long runningReplay = replayTurnsTaken;
        while (replayTurnHeld && replayTurnsTaken == runningReplay) {
            if (stepsAsideForMarkerUnderLock(asked)) {
                return false;
            }
            try {
                awaitNotification(lock);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }

    // Assumes lock is held. Releases it while it waits for the drain running now to go live, stop or throw. Returns
    // false when the wait was interrupted, leaving the interrupt on the thread.
    private boolean awaitDrainUnderLock() {
        while (draining) {
            try {
                awaitNotification(lock);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }

    private boolean awaitActivationTurnUnderLock(BooleanSupplier stillWanted) {
        while ((replayTurnHeld || draining) && stillWanted.getAsBoolean()) {
            try {
                awaitNotification(lock);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return true;
    }

    private void deliverLive(T payload, @Nullable Reservation reserved, @Nullable Source<T> replayedBy) {
        try {
            if (reserved != null) {
                deliverOutsideLock(payload, reserved);
            } else if (replayedBy != null) {
                reportAlreadyDeliveredByReplay(replayedBy, payload);
            }
        } catch (Throwable deliveryFailure) {
            // The delivery's own failure is what its caller acts on, the same as in acceptIfLive(..)
            try {
                runCatchUpsAskedByDelivery();
            } catch (Throwable startFailure) {
                if (startFailure != deliveryFailure) {
                    deliveryFailure.addSuppressed(startFailure);
                }
            }
            throw deliveryFailure;
        }
        runCatchUpsAskedByDelivery();
    }

    // Runs the asks this thread owns here, unless they step aside for a marker running on another thread, at the start
    // or while their replay waits for its turn. They then go to a thread of their own, which replays them once the
    // marker has returned, in the order they were asked, and the call that delivered returns.
    private void runCatchUpsAskedByDelivery() {
        if (runCatchUpsAskedByOwnCode(false, true)) {
            handOffCatchUpsAskedByOwnCode();
        }
    }

    // For acceptIfLive(..), whose caller never waits for a replay, and for a catch-up whose wait was interrupted, whose
    // thread must not wait for one either, since a fold can have cleared its flag. The asks this thread would run go to
    // a thread of their own, in the same record and order, and that thread runs them the way
    // runCatchUpsAskedByOwnCode(..) does. An ask another thread runs is left to it.
    private void handOffCatchUpsAskedByOwnCode() {
        if (insideAnyHandover()) {
            return;
        }
        Thread runner = null;
        AskedCatchUp<T> asked = null;
        try {
            synchronized (lock) {
                asked = askedByOwnCode;
                if (asked == null || (asked.askedOn != null && asked.askedOn != Thread.currentThread())) {
                    return;
                }
                // Built inside this try, since building it runs the childValue(..) of every inherited thread-local,
                // which can throw
                runner = Thread.ofVirtual().name("occurrent-asked-catch-up-" + describe())
                        .unstarted(() -> runCatchUpsAskedByOwnCode(false));
                asked.askedOn = runner;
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
            boolean drain = false;
            synchronized (lock) {
                if (asked.askedOn == runner || asked.askedOn == Thread.currentThread()) {
                    asked.askedOn = null;
                    // No thread runs them now, so they keep live closed no longer
                    drain = releaseAwaitingPlaceUnderLock(asked);
                }
                lock.notifyAll();
            }
            log.warn("A catch-up that the own code of the {} asked for is left for the next call into it, because "
                    + "the thread that was to run it did not start.", describe(), e);
            if (drain) {
                drainForReleasedPlace();
            }
            throw e;
        }
    }

    // Runs once the calling thread has left this handover's code, so the replay no longer waits for it. A failure is
    // recorded by the catch-up and refuses every later payload, unless the thread is interrupted. It is thrown only
    // when throwFailure is set, since the code that asked was told true and a live payload's caller has its payload
    // applied.
    private void runCatchUpsAskedByOwnCode(boolean throwFailure) {
        runCatchUpsAskedByOwnCode(throwFailure, false);
    }

    // Answers true when the asks stepped aside for a marker, see stepsAsideForMarkerUnderLock(..), which only a run
    // for a live delivery does. This thread still owns them then, and none is answered.
    private boolean runCatchUpsAskedByOwnCode(boolean throwFailure, boolean forDelivery) {
        if (insideAnyHandover()) {
            return false;
        }
        while (true) {
            AskedCatchUp<T> asked;
            Source<T> latestSource = null;
            boolean drainForRefused = false;
            synchronized (lock) {
                asked = askedByOwnCode;
                if (asked == null) {
                    return false;
                }
                if (asked.askedOn == null) {
                    // Left by a run that was interrupted. A failure on an interrupted thread is not recorded, so this
                    // thread takes it over whether it is interrupted or not.
                    asked.askedOn = Thread.currentThread();
                }
                if (asked.askedOn != Thread.currentThread()) {
                    return false;
                }
                refuseAsksFailedSinceUnderLock(asked);
                if (asked.asks.isEmpty()) {
                    askedByOwnCode = null;
                    drainForRefused = releaseAwaitingPlaceUnderLock(asked);
                } else {
                    asked.runForDelivery = forDelivery;
                    if (stepsAsideForMarkerUnderLock(asked)) {
                        asked.steppedAside = false;
                        return true;
                    }
                    // Asks that come while this runs stay for a run after it, unless its replay takes them at its
                    // turn.
                    asked.answered = asked.asks.size();
                    latestSource = asked.asks.get(asked.answered - 1).source();
                }
            }
            if (latestSource == null) {
                if (drainForRefused) {
                    drainForReleasedPlace();
                }
                continue;
            }
            try {
                catchUpNow(latestSource, asked, null);
            } catch (Throwable e) {
                boolean gaveUp = letGoOfAnswered(asked);
                if (throwFailure) {
                    if (!gaveUp) {
                        // The failure just recorded refuses any ask still waiting on this thread.
                        runCatchUpsAskedByOwnCode(false);
                    }
                    throw e;
                }
                log.error("A catch-up that the own code of the {} asked for failed. It ran for a call that fed a "
                        + "payload, so the failure is logged rather than thrown, and it is recorded like that of any "
                        + "failed catch-up.",
                        describe(), e);
                if (gaveUp) {
                    return false;
                }
                continue;
            }
            synchronized (lock) {
                if (asked.steppedAside) {
                    asked.steppedAside = false;
                    asked.answered = 0;
                    return true;
                }
            }
            if (letGoOfAnswered(asked)) {
                return false;
            }
        }
    }

    private String describe() {
        return id == null ? noun : noun + " '" + id + "'";
    }

    // An ask that a catch-up failure came after is refused, the same as a caller that waited for that catch-up. One
    // made on a handover that had already failed still gets its replay.
    private void refuseAsksFailedSinceUnderLock(AskedCatchUp<T> asked) {
        asked.asks.removeIf(ask -> ask.failureWhenAsked() != latestFailure);
    }

    // At the replay turn, so the replay answers every ask made until then and an ask from here on is for a replay
    // after this one. Null when a failure refused every ask.
    private @Nullable Source<T> takeAsksUnderLock(AskedCatchUp<T> asked) {
        if (askedByOwnCode == asked) {
            askedByOwnCode = null;
        }
        // The caller counts among the waiting catch-ups until it holds the turn, so going live stays with it
        dropAwaitingPlaceUnderLock(asked);
        refuseAsksFailedSinceUnderLock(asked);
        asked.answered = asked.asks.size();
        if (asked.asks.isEmpty()) {
            return null;
        }
        return sourceOf(asked.asks);
    }

    private static <T> Source<T> sourceOf(List<Ask<T>> asks) {
        List<Source<T>> sources = new ArrayList<>(asks.size());
        for (Ask<T> ask : asks) {
            sources.add(ask.source());
        }
        return sources.size() == 1 ? sources.get(0) : new AskedSources<>(sources);
    }

    private boolean everyAnsweredAskRefusedUnderLock(AskedCatchUp<T> asked) {
        for (int i = 0; i < asked.answered; i++) {
            if (asked.asks.get(i).failureWhenAsked() == latestFailure) {
                return false;
            }
        }
        return true;
    }

    // Answers whether the run gave up or left its asks, and so runs no further asks before it returns. It gave up
    // when its thread was interrupted where it had to wait. Its turn was not taken, so the record is still the pending
    // one and holds every ask made on this thread since, the drain's included. The thread gives those up. The other
    // threads were told true, so their asks stay for the next thread that returns from a call into this handover. It
    // left its asks when it failed on an interrupted thread, before or after its turn. Every ask it answered stays for
    // that next thread too, behind any ask made since.
    private boolean letGoOfAnswered(AskedCatchUp<T> asked) {
        boolean gaveUp;
        boolean left;
        boolean gaveUpOwnAsks = false;
        boolean drain = false;
        synchronized (lock) {
            gaveUp = asked.gaveUp;
            left = asked.left;
            if (gaveUp) {
                Thread current = Thread.currentThread();
                gaveUpOwnAsks = asked.asks.removeIf(ask -> ask.askedBy() == current);
                asked.gaveUp = false;
                asked.askedOn = null;
            } else if (left) {
                asked.left = false;
                asked.askedOn = null;
                if (askedByOwnCode == null) {
                    // Its turn took the record, so it is put back.
                    askedByOwnCode = asked;
                } else if (askedByOwnCode != asked) {
                    // Added behind the asks made since, which a run of that record may be answering already.
                    askedByOwnCode.asks.addAll(asked.asks);
                    asked.asks.clear();
                    if (askedByOwnCode.askedOn == Thread.currentThread()) {
                        // Asked by this replay's own folds, and this thread runs no further asks.
                        askedByOwnCode.askedOn = null;
                        drain = releaseAwaitingPlaceUnderLock(askedByOwnCode);
                    }
                }
            } else {
                asked.asks.subList(0, Math.min(asked.answered, asked.asks.size())).clear();
            }
            asked.answered = 0;
            if (askedByOwnCode == asked && asked.asks.isEmpty()) {
                askedByOwnCode = null;
            }
            // Left for a later call or done with, so these asks keep live closed no longer. Asks still pending on this
            // thread keep their place for the run after this one.
            if (gaveUp || left || askedByOwnCode != asked) {
                drain |= releaseAwaitingPlaceUnderLock(asked);
            }
        }
        if (drain) {
            drainForReleasedPlace();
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
                runUser(() -> replayedBy.alreadyDeliveredByReplay(payload));
            } catch (PreDispatchRefusalException e) {
                // The call was answered before the callback ran, so this refused a call the callback made
                e.leftOwnCode = true;
                throw e;
            } finally {
                exitOwnCall();
            }
        } finally {
            synchronized (lock) {
                replayCallbacksRunning--;
                lock.notifyAll();
            }
        }
    }

    // The three drains without a source to ask go live whatever happens, so nothing stops them.
    private void deliverBufferAndGoLive() {
        deliverBufferAndGoLive(null, null);
    }

    private boolean deliverBufferAndGoLive(@Nullable Source<T> source) {
        return deliverBufferAndGoLive(source, null);
    }

    // The one drain of this handover. The caller set draining under the lock that decided this call drains, and this
    // releases it on every path, in the lock section that goes live when it goes live. It delivers the buffer in
    // rounds and goes live only once a round finds the buffer empty under the lock. A payload fed from outside every
    // handover's own code waits for the drain to end rather than buffering. One fed from inside it without waiting
    // buffers behind the ones the drain already took, and one fed from there to wait for its answer is refused.
    //
    // With a source it asks keepReplaying() before each delivery and once more right before going live.
    // On false a handover that was not live before stops where it is and goes back to the phase it had, with the
    // payloads not delivered back at the front of the buffer. One that was live before delivers the rest and goes live.
    // Either way the answer is false, and the caller writes no marker.
    //
    // The drain ends in the lock section that decides how it ends, live, stopped or thrown, and releases draining
    // there. A catch-up that reads draining after that finds the end already applied, so it never returns true for a
    // drain that has already decided to stop. A drain that throws records the failure in that section too, the failed
    // replay's when it delivers after one and its own otherwise, unless the thread is interrupted. So nothing waiting
    // for the drain is decided between its end and the failure.
    private boolean deliverBufferAndGoLive(@Nullable Source<T> source, @Nullable Throwable failure) {
        return deliverBufferAndGoLive(source, failure, false);
    }

    private boolean deliverBufferAndGoLive(@Nullable Source<T> source, @Nullable Throwable failure,
                                           boolean stopOnCancellation) {
        return deliverBufferAndGoLive(source, failure, stopOnCancellation, false);
    }

    private boolean deliverBufferAndGoLive(@Nullable Source<T> source, @Nullable Throwable failure,
                                           boolean stopOnCancellation, boolean marksCaughtUpAfter) {
        Drain<T> drain = null;
        Throwable thrown = null;
        try {
            drain = new Drain<>(source, failure, stopOnCancellation, marksCaughtUpAfter);
            if (source != null) {
                // Every drain with a source runs through here, including the one for a source that was already
                // caught up and ran no replay at all, which is why the signal sits here rather than beside
                // replayCompleted().
                runUser(source::historyDone);
            }
            while (!deliverRound(drain)) {
                // A payload fed from this handover's own code during the round waits in the buffer for the next one.
            }
            if (drain.stopped) {
                afterDrainStopped.run();
            }
            return !drain.stopped;
        } catch (Throwable e) {
            thrown = e;
            throw e;
        } finally {
            synchronized (lock) {
                // A drain that ended in a round released draining there, and another drain can hold it by now. One
                // that threw outside a round, from historyDone(), dedupId or a full buffer say, ends here.
                if (drain == null || !drain.ended) {
                    draining = false;
                    recordFailureOfDrainUnderLock(failureOfDrain(failure, thrown));
                }
                lock.notifyAll();
            }
        }
    }

    // Assumes lock is held. Ends the drain, which releases draining, in the lock section that decided how it ends.
    private void endDrainUnderLock(Drain<T> drain, @Nullable Throwable failure) {
        draining = false;
        drain.ended = true;
        recordFailureOfDrainUnderLock(failure);
        lock.notifyAll();
    }

    // Assumes lock is held. Stops the drain where it is, in the lock section that decided the stop. The payloads of the
    // round not delivered go back to the front of the buffer, the way an interrupt puts them back, and the stop answers
    // the ones a caller waits on.
    private void stopDrainUnderLock(Drain<T> drain, List<Held<T>> taken) {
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

    // Assumes lock is held. The first failure stays the one recorded, the same as in catchUpNow(..).
    private void recordFailureOfDrainUnderLock(@Nullable Throwable failure) {
        if (failure != null && catchUpFailure == null) {
            catchUpFailure = failure;
        }
    }

    // Assumes lock is held.
    private void throwIfBufferOverflowedUnderLock() {
        if (bufferOverflow != null) {
            throw new PreDispatchRefusalException(this, HandoverMessages.catchUpFailed(noun), bufferOverflow);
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

        private final boolean stopOnCancellation;
        // The drain of a replay whose marker runs after it, which holds live open for the marker.
        private final boolean marksCaughtUpAfter;

        private Drain(@Nullable Source<T> checked, @Nullable Throwable failure, boolean stopOnCancellation,
                      boolean marksCaughtUpAfter) {
            this.checked = checked;
            this.failure = failure;
            this.stopOnCancellation = stopOnCancellation;
            this.marksCaughtUpAfter = marksCaughtUpAfter;
        }
    }

    // Assumes lock is held. Called once the drain's source answered keepReplaying() with false. Answers whether the
    // drain stops where it is, rather than delivering the rest unchecked and going live.
    private boolean stopsDrainUnderLock(Drain<T> drain) {
        drain.stopped = true;
        drain.checked = null;
        return drain.stopOnCancellation || !liveWhenReplayStops;
    }

    // Answers true when the drain ended, live or stopped, false once it delivered a round.
    private boolean deliverRound(Drain<T> drain) {
        List<Held<T>> toDeliver;
        List<Reservation> reservations;
        List<Held<T>> alreadyReplayed;
        // Payloads whose key an earlier one in this drain, or a live delivery still running, has reserved. Answered by
        // whether that delivery applied the key.
        List<Held<T>> repeats;
        List<K> repeatKeys;
        // Every payload taken below, in buffer order. The ones not answered yet are still this drain's to answer.
        List<Held<T>> taken;
        Source<T> replayedBy;
        List<Held<T>> undecided;
        long stopsRequestedBefore;
        synchronized (lock) {
            throwIfBufferOverflowedUnderLock();
            // Copied rather than taken, so a failure, an overflow or a caller that gives up while the keys are read
            // finds the payloads in the buffer.
            undecided = new ArrayList<>(buffer);
            stopsRequestedBefore = stopsRequested;
        }
        if (undecided.isEmpty()) {
            return goLiveOrStop(drain, stopsRequestedBefore);
        }
        List<Held<T>> keyed = new ArrayList<>(undecided.size());
        List<K> keys = new ArrayList<>(undecided.size());
        for (Held<T> buffered : undecided) {
            if (hasLeftBuffer(buffered)) {
                continue;
            }
            try {
                keys.add(dedupKeyToDecideWith(buffered.payload));
                keyed.add(buffered);
            } catch (VirtualMachineError | LinkageError fatal) {
                throw fatal;
            } catch (Throwable e) {
                // A payload that left the buffer while its key was read must not fail the drain for the others
                if (!hasLeftBuffer(buffered)) {
                    throw e;
                }
            }
        }
        taken = new ArrayList<>(undecided.size());
        toDeliver = new ArrayList<>(undecided.size());
        reservations = new ArrayList<>(undecided.size());
        alreadyReplayed = new ArrayList<>();
        repeats = new ArrayList<>();
        repeatKeys = new ArrayList<>();
        // Whether deliverTaken was reached, which releases the keys reserved for toDeliver itself
        boolean keysHandedOver = false;
        // A key's hashCode or equals can throw anywhere below, so every step that follows a take is inside this try
        try {
            synchronized (lock) {
                throwIfBufferOverflowedUnderLock();
                replayedBy = this.source;
                for (int i = 0; i < keyed.size(); i++) {
                    Held<T> buffered = keyed.get(i);
                    // The copied payloads still in the buffer are at its front, in the same order. One that is not
                    // next was answered or given up on while the keys were read.
                    if (buffer.peek() != buffered) {
                        continue;
                    }
                    buffer.remove();
                    // Listed before the key is checked, so it is still answered if that check throws
                    taken.add(buffered);
                    K key = keys.get(i);
                    if (deliveredIds.contains(key)) {
                        buffered.answer(Answer.APPLIED, null);
                        continue;
                    }
                    if (replayedIds.contains(key)) {
                        // Applied by the replay already, so delivering it again would apply it twice. Collected
                        // instead, for the call the source is owed once this lock is released (ADR 137).
                        alreadyReplayed.add(buffered);
                        continue;
                    }
                    // Reserved here, before anything is delivered, but not recorded delivered here (#588): a delivery
                    // that throws must not poison a later legitimate redelivery of the same payload, so deliveredIds
                    // is only written once deliverOutsideLock knows the call actually succeeded.
                    Reservation reserved = reserve(key);
                    if (reserved != null) {
                        toDeliver.add(buffered);
                        reservations.add(reserved);
                    } else {
                        repeats.add(buffered);
                        repeatKeys.add(key);
                    }
                }
                // Counted under the lock that took them, so a catch-up that starts once this drain ends waits for
                // these calls rather than replaying while the previous replay's source is still being told about them.
                replayCallbacksRunning += alreadyReplayed.size();
                lock.notifyAll();
            }
            keysHandedOver = true;
            if (deliverTaken(drain, replayedBy, toDeliver, reservations, alreadyReplayed, taken) < toDeliver.size()) {
                // Stopped before a delivery, in the lock section that decided it.
                return true;
            }
            synchronized (lock) {
                List<Held<T>> undelivered = new ArrayList<>();
                for (int i = 0; i < repeats.size(); i++) {
                    Held<T> repeat = repeats.get(i);
                    K key = repeatKeys.get(i);
                    if (deliveredIds.contains(key)) {
                        repeat.answer(Answer.APPLIED, null);
                    } else if (repeat.awaited) {
                        // Its caller throws on this and offers the payload again
                        repeat.answer(Answer.STILL_DELIVERING, null);
                    } else {
                        Reservation holder = inFlight.get(new Reservation(key));
                        if (holder == null) {
                            // The attempt that held the key failed during this round, so the next round delivers it
                            undelivered.add(repeat);
                        } else if (holder.owed == null) {
                            // Reported handled to a caller that offers nothing again, so the attempt still running
                            // owes it
                            holder.owed = repeat.payload;
                        }
                    }
                }
                if (!undelivered.isEmpty()) {
                    putBackUnansweredUnderLock(undelivered);
                }
                lock.notifyAll();
            }
        } catch (Throwable e) {
            synchronized (lock) {
                // Ended in this lock section, so a catch-up coming in after the throw never finds a drain to leave
                // going live to.
                endDrainUnderLock(drain, failureOfDrain(drain.failure, e));
                if (isInterruption()) {
                    // The catch-up records no failure for this, so a later one drains again. The payloads this round
                    // did not answer go back to the front of the buffer in their order, and the handover is not live,
                    // so the last catch-up to return stops it the way a stopped replay leaves it. That answers a
                    // payload a caller waits on and keeps one fed through acceptReportingDelivery(..) for the next
                    // drain, where dropping it would lose it for good once this handover went live without it.
                    putBackUnansweredUnderLock(taken);
                } else {
                    // The catch-up records this failure once it reaches catchUp(..), and refuses every payload from
                    // then on. A payload this drain took and has not answered is answered the same way now, since
                    // nothing delivers it later. One already answered keeps that answer.
                    answerAll(taken, Answer.REFUSED, e);
                }
                if (!keysHandedOver) {
                    // Released so a later drain does not skip a payload put back under one of these keys
                    releaseReservations(reservations);
                }
            }
            throw e;
        }
        return false;
    }

    private boolean hasLeftBuffer(Held<T> undecided) {
        synchronized (lock) {
            return undecided.answered;
        }
    }

    // Ends the drain once the buffer was found empty. The source is asked outside the lock, so the buffer is read again
    // under it. Answers false, for one more round, when a payload buffered or a stop was requested meanwhile.
    private boolean goLiveOrStop(Drain<T> drain, long stopsRequestedBefore) {
        Source<T> checked = drain.checked;
        boolean keepsGoing = checked == null || callUserToDecideWith(checked::keepReplaying);
        synchronized (lock) {
            throwIfBufferOverflowedUnderLock();
            if (!keepsGoing && stopsDrainUnderLock(drain)) {
                stopDrainUnderLock(drain, List.of());
                return true;
            }
            if (!buffer.isEmpty() || stopsRequested != stopsRequestedBefore) {
                return false;
            }
            // Released in the lock section that goes live, so draining never stands next to a live handover
            // whose drain is over. A catch-up interrupted after this finds no drain to leave going live to. While a
            // catch-up waits for live deliveries to end, going live is left to it, since a delivery started now would
            // be one more to wait for. Not from inside this handover's own code, a fold the waiting catch-up waits
            // for, which goes live so that what it feeds next is delivered rather than refused. Nor before a marker,
            // which holds live open until it returns, so that what it delivers is delivered rather than refused.
            Integer depth = callDepth.get();
            if (catchUpsAwaitingLiveDeliveries > 0 && (depth == null || depth <= 1) && !drain.marksCaughtUpAfter) {
                liveOwedToAwaiting = true;
            } else {
                live = true;
                liveHeldOpenForMarker |= drain.marksCaughtUpAfter;
            }
            endDrainUnderLock(drain, drain.failure);
            return true;
        }
    }

    // Assumes lock is held. The payloads of the round not answered yet go back to the front of the buffer, in their
    // order and ahead of every payload fed since the round was taken.
    private void putBackUnansweredUnderLock(List<Held<T>> taken) {
        List<Held<T>> putBack = new ArrayList<>(taken.size() + buffer.size());
        for (Held<T> held : taken) {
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
    private int deliverTaken(Drain<T> drain, Source<T> replayedBy, List<Held<T>> toDeliver, List<Reservation> reservations, List<Held<T>> alreadyReplayed, List<Held<T>> taken) {
        int delivered = 0;
        // The first payload not handed to deliverOutsideLock(..), which releases the key of the one it was handed.
        int notHandedOver = 0;
        try {
            try {
                // Ahead of the drained deliveries, so a payload the replay already applied is reported before any
                // payload that comes after it.
                for (Held<T> replayedPayload : alreadyReplayed) {
                    reportHeldAlreadyDeliveredByReplay(replayedBy, replayedPayload);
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
                Source<T> checked = drain.checked;
                if (checked != null && !callUser(checked::keepReplaying)) {
                    synchronized (lock) {
                        if (stopsDrainUnderLock(drain)) {
                            // Released here rather than in the finally below, so a drain that starts after this stop
                            // finds no key of a payload put back still reserved, and does not skip it.
                            releaseReservations(reservations.subList(delivered, reservations.size()));
                            notHandedOver = reservations.size();
                            stopDrainUnderLock(drain, taken);
                            return delivered;
                        }
                    }
                }
                Held<T> buffered = toDeliver.get(delivered);
                notHandedOver = delivered + 1;
                deliverOutsideLock(buffered.payload, reservations.get(delivered));
                // Answered as each one is applied rather than after the whole drain, so its caller stops waiting as
                // soon as its own payload is applied.
                answer(buffered, Answer.APPLIED);
            }
            return delivered;
        } finally {
            // Every key was reserved above, before any of them was delivered. A delivery that throws or a stop leaves
            // the rest of them reserved and never delivered, and a reserved key is skipped by every later attempt, so
            // a redelivery of one of those payloads would be dropped without ever being handled. Releasing them
            // here is what keeps the failure recoverable: the catch-up records the failure, the caller sees it,
            // and the payloads are still eligible when the source offers them again.
            releaseReservations(reservations.subList(notHandedOver, reservations.size()));
        }
    }

    // A throw changes the answer of this payload alone. The replay applied it, so the drain goes on and the
    // catch-up records no failure for it. A caller waiting on it is refused and offers it again, and that offer,
    // live by then, calls the source again. Nothing offers again a payload nobody waits on, so that throw is logged.
    //
    // A throw on an interrupted thread is the interrupt's, not the payload's, so it ends the drain the way an
    // interrupted delivery does. The payloads not answered go back to the buffer, for the drain of a later catch-up.
    private void reportHeldAlreadyDeliveredByReplay(Source<T> replayedBy, Held<T> held) {
        Throwable failure = null;
        try {
            runUser(() -> replayedBy.alreadyDeliveredByReplay(held.payload));
        } catch (Throwable e) {
            if (isInterruption()) {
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

    private void answer(Held<T> held, Answer answer) {
        answer(held, answer, null);
    }

    private void answer(Held<T> held, Answer answer, @Nullable Throwable failure) {
        synchronized (lock) {
            held.answer(answer, failure);
            lock.notifyAll();
        }
    }

    // Assumes lock is held.
    private void answerAll(List<Held<T>> held, Answer answer, @Nullable Throwable failure) {
        for (Held<T> one : held) {
            one.answer(answer, failure);
        }
        lock.notifyAll();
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
        Iterator<Held<T>> held = buffer.iterator();
        while (held.hasNext()) {
            Held<T> one = held.next();
            if (one.awaited) {
                held.remove();
                one.answer(answer, failure);
            }
        }
        lock.notifyAll();
    }

    private void releaseReservations(List<Reservation> reservations) {
        if (reservations.isEmpty()) {
            return;
        }
        synchronized (lock) {
            reservations.forEach(this::release);
        }
    }

    // Assumes lock is held. Null when another attempt holds the key.
    private @Nullable Reservation reserve(K key) {
        Reservation reservation = new Reservation(key);
        return inFlight.putIfAbsent(reservation, reservation) == null ? reservation : null;
    }

    // Assumes lock is held. Marked first, so the removal matches this reservation by reference and compares no key.
    // Wakes the waiters here, so a release on the way out of a throw cannot leave a catch-up asleep.
    private void release(Reservation reservation) {
        reservation.released = true;
        inFlight.remove(reservation);
        lock.notifyAll();
    }

    private K dedupKey(T payload) {
        return requireDedupKey(callUser(() -> dedupId.apply(payload)));
    }

    private K dedupKeyToDecideWith(T payload) {
        return requireDedupKey(callUserToDecideWith(() -> dedupId.apply(payload)));
    }

    // The function is declared non-null, but it is caller-supplied and unenforced.
    private K requireDedupKey(@Nullable K key) {
        if (key == null) {
            throw new PreDispatchRefusalException(this, HandoverMessages.dedupKeyRequired());
        }
        return key;
    }

    // Runs deliver outside the lock, then reports the outcome back under it: success moves the key from in-flight
    // to delivered, failure only releases the reservation, so a payload whose delivery threw is not recorded and
    // a later redelivery is free to try again. Only live deliveries reach here, so only they write deliveredIds. The
    // replay writes replayedIds instead.
    // A payload a drain left owed to this attempt is applied by its success. Its failure hands that payload to the
    // drain of the catch-up holding live off, or, on a live handover, delivers it here under the key this attempt still
    // holds, before this attempt's own failure is thrown.
    private void deliverOutsideLock(T payload, Reservation reserved) {
        deliverOutsideLock(payload, reserved, false);
    }

    // An owed retry's failure is recorded in the lock section that releases its key and wakes the waiters, so no
    // offer reserves the key and no catch-up takes the replay turn before the handover is failed.
    private void deliverOutsideLock(T payload, Reservation reserved, boolean owedRetry) {
        boolean succeeded = false;
        @Nullable Throwable failure = null;
        try {
            enterOwnCall();
            try {
                runUser(() -> deliver.accept(payload));
                succeeded = true;
            } catch (PreDispatchRefusalException e) {
                // The handler ran, so this refused a call the handler made, not the call that ran the handler
                e.leftOwnCode = true;
                throw e;
            } finally {
                exitOwnCall();
            }
        } catch (Throwable e) {
            failure = e;
            throw e;
        } finally {
            T owed;
            synchronized (lock) {
                if (owedRetry && !succeeded) {
                    recordFailureOfDrainUnderLock(failure);
                }
                owed = reserved.owed;
                reserved.owed = null;
                if (succeeded) {
                    owed = null;
                    try {
                        deliveredIds.add(reserved.key);
                    } finally {
                        // Recording the key calls its methods, and one that throws must not leave it reserved
                        release(reserved);
                    }
                } else {
                    if (owed != null && !live) {
                        // The drain of the catch-up holding live off takes it, or the next catch-up's drain after a
                        // stop. A failed handover drains nothing, and what replaces it replays the payload from the
                        // store
                        buffer.add(new Held<>(owed, false));
                        owed = null;
                    }
                    if (owed == null) {
                        release(reserved);
                    }
                }
                lock.notifyAll();
            }
            if (owed != null) {
                deliverOwed(owed, reserved);
            }
        }
    }

    // Runs while the handover is live, on the thread whose own attempt at the key failed, which still holds the key in
    // inFlight. Nothing offers the payload again, so a failure here fails the handover the way a drain's failure
    // does, and what replaces it replays the payload from the store. The failure is recorded before the key is released.
    private void deliverOwed(T owed, Reservation reserved) {
        try {
            deliverOutsideLock(owed, reserved, true);
        } catch (Throwable e) {
            log.error("The {} failed to apply a payload it had already reported handled, after another delivery of "
                    + "the same payload failed. It refuses every later payload.", describe(), e);
        }
    }

    // One attempt's hold on a dedup key. The hash is computed once, so releasing never asks the key for it again, and
    // once released it equals only itself.
    private final class Reservation {
        private final K key;
        private final int hash;
        // Guarded by lock
        private boolean released;
        // Guarded by lock. A payload fed through acceptReportingDelivery(..) that a drain took while this attempt still
        // held the key. Its caller was told it was handled and offers nothing again, so this attempt owes it. Success
        // applies the event and drops the payload, and failure delivers it again (#1677).
        private @Nullable T owed;

        private Reservation(K key) {
            this.key = key;
            this.hash = key.hashCode();
        }

        @Override
        public boolean equals(@Nullable Object other) {
            if (this == other) {
                return true;
            }
            return other instanceof BlockingHandover<?, ?>.Reservation reservation && !released && !reservation.released
                    && (key == reservation.key || key.equals(reservation.key));
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    // A new instance per failure, so two failures of the same exception can still be told apart.
    private record RecordedFailure(Throwable cause) {
    }

    private static final class AskedCatchUp<T> {
        // Guarded by lock. Null once an interrupted thread gave up or left the asks, until a thread takes them over.
        private @Nullable Thread askedOn;
        // Guarded by lock. In the order the asks reached it, and only askedOn takes asks out.
        private final List<Ask<T>> asks = new ArrayList<>();
        // Guarded by lock. How many asks, from the first, the run on askedOn answers.
        private int answered;
        // Guarded by lock. Set by the run on askedOn when an interrupt keeps it from waiting, before its replay takes
        // its turn, and cleared by that run once it has given up its asks.
        private boolean gaveUp;
        // Guarded by lock. Set by the run on askedOn when it fails on an interrupted thread, and cleared by that run
        // once it has left its asks for the next thread.
        private boolean left;
        // Guarded by lock. Set by the run on askedOn when it runs for a live delivery, whose caller a marker on another
        // thread can be waiting for.
        private boolean runForDelivery;
        // Guarded by lock. Set when that run steps aside for such a marker, and cleared by it once it has stopped.
        private boolean steppedAside;
        // Guarded by lock. Set when these asks are made during a marker or step aside for one, which counts them in
        // catchUpsInProgress and catchUpsAwaitingLiveDeliveries so that the marker's return closes live for them.
        // Cleared once, see reserveAwaitingPlaceUnderLock(..).
        private boolean holdsAwaitingPlace;

        private AskedCatchUp(@Nullable Thread askedOn) {
            this.askedOn = askedOn;
        }
    }

    private record Ask<T>(Source<T> source, Thread askedBy, @Nullable RecordedFailure failureWhenAsked) {
    }

    // One replay for several asks. It keeps replaying while any ask's source would, so a stop reaches it only once it
    // came after every ask. Every other call goes to the source of the ask that came last.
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

    /**
     * Queue activation from a callback of another handover, or from one of this handover's own whose answer decides what
     * happens to a live payload or whether to go live. Those are the {@code dedupId} call for a live or held payload
     * and the last {@link Source#keepReplaying()} call before going live.
     * The target key lets callers of the same feed share a queue even when they use different entry points.
     */
    public boolean deferForeignActivation(Object target, Runnable activation) {
        Callback callback = deferringCallback();
        if (callback == null) {
            return false;
        }
        callback.enqueue(target, activation, false);
        return true;
    }

    /**
     * Like {@link #deferForeignActivation(Object, Runnable)}, for a go-live whose source is already caught up and keeps
     * the default callbacks. With nothing queued for the target and no replay, drain or buffered payload here, it goes
     * live on the calling thread, since that waits for nothing and runs no callback. A go-live queued right behind
     * another one for the same target is dropped, since the one ahead of it goes live just the same.
     */
    public boolean deferForeignGoLive(Object target, Runnable goLive) {
        Callback callback = deferringCallback();
        if (callback == null) {
            return false;
        }
        if (!callback.hasQueued(target) && !hasDispatched(target) && goLiveAtOnce()) {
            return true;
        }
        callback.enqueue(target, goLive, true);
        return true;
    }

    private @Nullable Callback deferringCallback() {
        Callback callback = activeCallback.get();
        if (callback == null || (callback.owner == this && callback.foreignDepth == 0 && callback.decidingDepth == 0)) {
            return null;
        }
        return callback;
    }

    // What a drain of an empty buffer does for a source with the default callbacks, in one lock section.
    private boolean goLiveAtOnce() {
        synchronized (lock) {
            // Queued behind a catch-up waiting for live deliveries to end too, whose drain then leaves going live to it
            if (replayTurnHeld || replayRunning || draining || catchUpsAwaitingLiveDeliveries > 0 || !buffer.isEmpty()
                    || bufferOverflow != null) {
                return false;
            }
            stopped = false;
            live = true;
            lock.notifyAll();
            return true;
        }
    }

    /**
     * Queue an activation and its caller's completion work when invoked from a handover callback. Used by the
     * Spring starter so it records the result after the activation runs. Returns false outside a callback.
     */
    public static boolean deferActivation(Object target, Runnable activation) {
        Callback callback = activeCallback.get();
        if (callback == null) {
            return false;
        }
        callback.enqueue(target, activation, false);
        return true;
    }

    private void runUser(Runnable action) {
        callUser(() -> {
            action.run();
            return null;
        });
    }

    // Never called with the lock held, since the code it runs can wait for another thread that needs the lock.
    private <R extends @Nullable Object> R callUser(Supplier<R> action) {
        return callUser(action, false);
    }

    // For a call whose answer an offer or a drain is about to decide with. An activation of this handover made from it
    // is queued rather than run before that decision.
    private <R extends @Nullable Object> R callUserToDecideWith(Supplier<R> action) {
        return callUser(action, true);
    }

    private <R extends @Nullable Object> R callUser(Supplier<R> action, boolean deciding) {
        Callback callback = activeCallback.get();
        boolean outermost = callback == null;
        if (callback == null) {
            callback = new Callback(this);
            activeCallback.set(callback);
        }
        boolean foreign = callback.owner != this;
        if (foreign) {
            callback.foreignDepth++;
        }
        if (deciding) {
            callback.decidingDepth++;
        }
        try {
            return action.get();
        } finally {
            if (outermost) {
                activeCallback.remove();
                callback.dispatch();
            } else {
                if (deciding) {
                    callback.decidingDepth--;
                }
                if (foreign) {
                    callback.foreignDepth--;
                }
            }
        }
    }

    private static final class Callback {
        private final BlockingHandover<?, ?> owner;
        private int foreignDepth;
        private int decidingDepth;
        private @Nullable Map<Object, Deque<Activation>> requests;

        private Callback(BlockingHandover<?, ?> owner) {
            this.owner = owner;
        }

        private boolean hasQueued(Object target) {
            return requests != null && requests.containsKey(target);
        }

        private void enqueue(Object target, Runnable activation, boolean goLive) {
            if (requests == null) {
                requests = new IdentityHashMap<>();
            }
            Deque<Activation> queued = requests.get(target);
            if (goLive && queued != null && isGoLive(queued.peekLast())) {
                return;
            }
            if ((queued == null ? 0 : queued.size()) + dispatchedCount(target) >= MAX_QUEUED_ACTIVATIONS) {
                throw new IllegalStateException("A feed already has " + MAX_QUEUED_ACTIVATIONS + " catch-up or go-live "
                        + "requests queued from blocking callbacks. Make the call outside the callback, or wait for the "
                        + "queued requests to run.");
            }
            requests.computeIfAbsent(target, ignored -> new ArrayDeque<>()).addLast(new Activation(activation, goLive));
        }

        private void dispatch() {
            if (requests == null) {
                return;
            }
            requests.forEach(BlockingHandover::dispatchActivations);
        }
    }

    // A request that is already running is not in the queue, so a go-live behind it is kept.
    private record Activation(Runnable run, boolean goLive) {
    }

    private static boolean isGoLive(@Nullable Activation activation) {
        return activation != null && activation.goLive();
    }

    private static boolean hasDispatched(Object target) {
        synchronized (dispatchedActivations) {
            return dispatchedActivations.containsKey(target);
        }
    }

    private static int dispatchedCount(Object target) {
        synchronized (dispatchedActivations) {
            Deque<Activation> pending = dispatchedActivations.get(target);
            return pending == null ? 0 : pending.size();
        }
    }

    private static void dispatchActivations(Object target, Deque<Activation> activations) {
        Throwable startFailure;
        synchronized (dispatchedActivations) {
            Deque<Activation> pending = dispatchedActivations.get(target);
            if (pending != null) {
                if (isGoLive(pending.peekLast()) && isGoLive(activations.peekFirst())) {
                    activations.removeFirst();
                }
                pending.addAll(activations);
                return;
            }
            dispatchedActivations.put(target, new ArrayDeque<>(activations));
            try {
                Thread.ofVirtual().name("occurrent-feed-activation").inheritInheritableThreadLocals(false)
                        .start(() -> runActivations(target));
                return;
            } catch (Throwable failure) {
                dispatchedActivations.remove(target);
                startFailure = failure;
            }
        }
        log.error("Could not start activations requested from a blocking catch-up callback.", startFailure);
    }

    private static void runActivations(Object target) {
        while (true) {
            Activation activation;
            synchronized (dispatchedActivations) {
                Deque<Activation> pending = Objects.requireNonNull(dispatchedActivations.get(target));
                activation = pending.poll();
                if (activation == null) {
                    dispatchedActivations.remove(target);
                    return;
                }
            }
            try {
                activation.run().run();
            } catch (Throwable failure) {
                log.error("An activation requested from a blocking catch-up callback failed.", failure);
            } finally {
                // An activation can leave its worker interrupted. The next request starts with a clear flag.
                Thread.interrupted();
            }
        }
    }

    @FunctionalInterface
    private interface ReplayClose extends AutoCloseable {
        @Override
        void close();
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

    // How an offer ended. PENDING, REFUSED and RECORDING_FAILED only ever describe a payload waiting in the buffer,
    // and BUFFERED only one that did not wait. RECORDING_FAILED is a payload the replay applied whose
    // Source.alreadyDeliveredByReplay(..) threw.
    private enum Answer {
        PENDING, APPLIED, BUFFERED, STOPPED, STILL_DELIVERING, REFUSED, RECORDING_FAILED
    }

    // A live payload in the buffer, and what the caller waiting on it is told. The answer is written once, under the
    // lock, and only for a payload a caller waits on.
    private static final class Held<T> {
        private final T payload;
        private final boolean awaited;
        private Answer answer = Answer.PENDING;
        private @Nullable Throwable failure;
        // Guarded by lock. Whether a drain has answered this payload, which is also set for one nobody waits on, so a
        // drain an interrupt cut short puts back exactly the payloads it did not get to.
        // Also set when a stop, a failure or a caller that gives up takes the payload out of the buffer.
        private boolean answered;

        private Held(T payload, boolean awaited) {
            this.payload = payload;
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
