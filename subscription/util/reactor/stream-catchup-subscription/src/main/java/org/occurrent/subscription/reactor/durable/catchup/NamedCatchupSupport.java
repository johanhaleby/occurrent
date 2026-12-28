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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.reactor.IntrospectableSubscriptions;
import org.occurrent.subscription.api.reactor.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.reactor.RepositionableSubscriptions;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModelCapability;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import org.occurrent.subscription.api.reactor.internal.CancellableRegistration;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.ReadGates;
import org.occurrent.subscription.api.reactor.internal.RunBoundHistoryLossListener;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.CatchupListeners;
import org.occurrent.subscription.internal.AcknowledgingSubscriptions;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.GoverningCheckpoint;
import org.occurrent.subscription.internal.HistoryLossMessages;
import org.occurrent.subscription.internal.LongestReplay;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Signal;
import reactor.core.publisher.SignalType;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * The named-subscription half of a reactive catch-up model, shared by the stream and DCB models and the routing
 * dispatcher so the replay logic exists once. The cold {@code Flux} path keeps using {@link PositionCatchupPipeline}
 * directly. This class composes the same replay with a <em>delegated</em> live half instead of a cold one. The live
 * subscription is handed to the wrapped model's own named {@code subscribe(..)}, so everything the wrapped model does
 * for a named subscription is inherited, including the retry of a failing action and the synchronous refusal of an
 * unsupported filter. That is the point of the promotion (issues #547 and #550).
 * <p>
 * A failing action during the replay is deliberately not retried. The blocking catch-up models do not retry there
 * either, and the replay failure reaches whoever waits on {@link Subscription#waitUntilStarted()} rather than being
 * logged and swallowed. Live delivery, where retry matters, is the wrapped model's.
 * <p>
 * The wrapped model must itself manage named subscriptions (implement {@link SubscriptionModel}). A catch-up model
 * over a cold-only wrapped model refuses the named {@code subscribe} paths loudly, because the alternative is a
 * second copy of the named-over-cold driver that {@code ReactorDurableSubscriptionModel} already owns. The model-wide
 * life-cycle calls stay safe on such a composition, with no-ops and {@code isRunning()} answering {@code false}. A
 * Spring context close calls {@code shutdown()} and a health check calls {@code isRunning()} regardless of whether
 * the application ever subscribed by name, and a late {@link IllegalStateException} there would fail an application
 * for a capability it never used.
 * <p>
 * Life-cycle semantics for a subscription still replaying. A pause does not abort the replay, but the replay calls
 * the action for no event while it is paused, and goes on once a resume or a {@code start(true)} clears the pause. A
 * paused replay with no event left to deliver hands over to the wrapped model paused. A replay that a stop interrupts
 * never hands over, and the subscription is paused, as is a subscription created while the model is stopped. Such a
 * subscription receives nothing until {@code start(true)} or {@code resumeSubscription(id)} runs its replay again from
 * its original start position, so replayed events may be delivered again (the composition is at-least-once anyway).
 * {@code start(false)} keeps it paused. Resuming a paused subscription while the model is stopped, whether its replay was interrupted or it had
 * already handed over, runs {@code start(false)} first, so nothing else is resumed. When that start throws, nothing is
 * resumed and the next resume starts the model again. Cancelling or shutting down aborts in-flight replays.
 * <p>
 * One call of a subscription's action runs at a time, see {@link ActionSlots}. A stop, a pause, a cancel or a shutdown
 * stops the replay or the live delivery from starting another call, but a call already running keeps running until its
 * {@code Mono} terminates, and is no longer cancelled. A replay of the same id, on any route of one model, waits for
 * that call before it reads, and a live delivery of the id waits for it before it runs the action, while the
 * life-cycle calls themselves return at once. So an action must end without waiting for its own subscription to
 * start again. The next call can start on the thread that ended the previous call before Reactor runs that call's
 * {@code doFinally}, after a stop as in a replay nothing interrupted, so an action must not block on the cleanup of
 * the call before it. Cleanup the next call needs goes in {@code Mono.usingWhen}.
 * Waiting on a subscription that was cancelled, or whose model was shut down, before its handover fails, since that
 * subscription never started and nothing will start it, and the blocking {@code CancelledSubscription} answers
 * {@code false} for the same cases. Model-wide calls forward to the wrapped model, so give each composition its own
 * wrapped model rather than sharing one.
 * <p>
 * The handle a subscribe returns, or a resume that runs a replay, follows a takeover. The wrapped model can lose the
 * history from the live start a replay handed over, and another replay then takes the subscription over. From when that
 * replay is registered, {@code waitUntilStarted()} answers how it ended instead of how the first start did, also when
 * the first start had completed. It completes once the subscription that replay handed over to has started, and fails
 * when that start fails, or when the replay fails, is cancelled or is shut down before it handed over. While a pause or
 * a stop keeps the replay from running, it waits. A wait under way moves to the new replay, unless it had already
 * completed or failed.
 * <p>
 * This class runs an action, a cancel hook and a {@code waitUntilStarted()} handler with none of its locks held, so that
 * code can subscribe, cancel, stop or shut down any subscription. A subscribe that goes straight to live runs the
 * wrapped {@code subscribe(..)} with no lock held, since {@code ReactorMongoSubscriptionModel} can evaluate a dynamic
 * {@link StartAt} that answered {@code null} here again on the calling thread. A cancel of the id meanwhile goes to the
 * wrapped model at once. A wrapped model whose {@code CancellableRegistration.standsInForSubscribe(Object)} answers
 * {@code true} for the reference this class holds registers nothing for the subscribe when the cancel reaches it before
 * it took the id. Of Occurrent's models, only a {@code ReactorMongoSubscriptionModel} or
 * {@code ReactorDurableSubscriptionModel} of that exact class answers {@code true}. The subscribe then returns a
 * {@link Subscription} whose {@code waitUntilStarted()} fails with an {@link IllegalStateException}. On a wrapped model
 * shut down by the time it asks whether the subscribe was cancelled, the subscribe throws
 * {@code SubscriptionModelShutdownException} instead and returns nothing. A cancel that reaches
 * {@code ReactorDurableSubscriptionModel} after it took the id fails {@code waitUntilStarted()} with a
 * {@code CancellationException}. Any other wrapped model can
 * register the subscribe after the cancel, so the id is cancelled there again once the wrapped {@code subscribe(..)}
 * returned holding it, unless a later subscribe took the id there. A subclass or a proxy of either model has its
 * {@code subscribe(String, SubscriptionFilter, StartAt, Function)} called, and gets that second cancel too. These calls still run with a lock held.
 * <ul>
 * <li>The handover runs the wrapped {@code subscribe(..)}, or {@code resumeSubscription(id, startAt)} for a takeover,
 * and {@code isRunning(id)} and {@code pauseSubscription(id)} under the monitor of the subscription's state. So the
 * wrapped model must run no action and report no history loss on the calling thread before those calls return, and
 * those calls must not wait for a thread that reports a history loss or runs the takeover of a lost live start, since a
 * cancel, a pause or a resume holding the lock of the id can be waiting for that monitor.</li>
 * <li>A {@link CatchupListener} is told that a catch-up started inside an operation on a {@link ConcurrentHashMap},
 * which holds a lock of that map. A listener that calls this model can deadlock with another thread.</li>
 * <li>Whether the wrapped model holds an id is asked, through {@code subscriptionIds()} or {@code isRunning(id)} and
 * {@code isPaused(id)}, with the lock of that id held. A report of a history loss takes that lock while it is
 * answered, and the takeover that the wrapped model runs once it paused the subscription can take it too. So the
 * wrapped model must not hold a lock those calls take
 * while it runs code that can call this model, such as an action, a dynamic start, a report of a history loss, that
 * takeover, or what runs once a cancel or a start completes.</li>
 * <li>The wrapped {@code start(..)} runs under a lock that {@code shutdown()} also takes, so the wrapped model gets no
 * start after its shutdown. So code that the wrapped model runs on the calling thread while it starts must not wait for
 * another thread that starts or shuts down this model.</li>
 * </ul>
 */
@NullMarked
final class NamedCatchupSupport {

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(NamedCatchupSupport.class);
    private static final Duration RETRY_DELAY = Duration.ofMillis(100);

    private final CheckpointAwareSubscriptionModel wrapped;
    private final @Nullable SubscriptionModel named;
    // The wrapped model when it tells which run it started last for a subscription
    private final @Nullable NativeRuns runs;
    // The wrapped model when it answers true to standsInForSubscribe(..) for this reference, which a Spring AOP proxy of
    // either shipped model doesn't do
    private final @Nullable CancellableRegistration cancellable;
    private final Class<?> modelClass;
    private final ConcurrentMap<String, CatchupState> catchingUp = new ConcurrentHashMap<>();
    // Set by stop(), cleared by start(..). Gates new replays, truncates in-flight ones (takeWhile), and makes
    // handOver park instead of subscribing the delegate on a stopped model. Same role as the blocking
    // AbstractCatchupSubscriptionModel's stopped flag.
    private volatile boolean stopped = false;
    // Set by beginShutdown() and never cleared, since a shut-down model cannot be started again. Refuses every named
    // subscribe, so none replays history and then fails at the handover to a wrapped model that is shut down. Refuses a
    // pause or a resume that reads it set, see requireNotShutdown, unless the wrapped model manages no named
    // subscriptions, and keeps every start from reaching the wrapped model.
    private volatile boolean shutdown = false;
    // Held by start(..) while it starts the wrapped model and by beginShutdown() while it sets shutdown, so the
    // wrapped model gets no start after the shutdown this model sends it
    private final Object startLock = new Object();
    // Who to tell about each id's catch-up boundaries. Kept until this model shuts down, removed or replaced by a
    // listener registered for a later subscribe, since the registration outlives any one catch-up and a recorder
    // that stopped being told would record the next one's history as though it were live.
    private final CatchupListeners catchupListeners = new CatchupListeners();
    // Present when the wrapped model reports lost history and resumes a subscription at a given position, so this
    // model takes over a subscription whose live start the wrapped model loses as it opens
    private final @Nullable HistoryLossReportingSubscriptions historyLossReporting;
    private final @Nullable RepositionableSubscriptions repositionable;
    private final HistoryLossListener historyLossListener = new RunBoundHistoryLossListener() {
        @Override
        public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom, NativeRun run) {
            return takeOverIfHandedOverAt(subscriptionId, lostFrom, run);
        }

        @Override
        public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
            return takeOverIfHandedOverAt(subscriptionId, lostFrom, UNKNOWN_RUN);
        }
    };
    // The run of a report from a wrapped model that runs no NativeRun
    private static final NativeRun UNKNOWN_RUN = () -> true;
    // Makes a run of the wrapped model that a pause, a stop or a cancel replaced wait, before it reads, for the call of
    // the id's action the replaced run or a replay started, so the new run reads nothing while that call runs
    private final ReadGates.ReadGate readGate;
    private final @Nullable ReadGates readGates;
    // The live start of each subscription whose replay handed over last, kept until the next handover replaces it, or
    // a cancel, a shutdown or a subscribe that replaces the subscription once it is gone removes it, so a loss of
    // exactly that live start is told apart from a loss after the subscription read on
    private final ConcurrentMap<String, HandedOver> handedOver = new ConcurrentHashMap<>();
    // Each subscription this model made by name, whether it replayed or went straight to live, from its subscribe until
    // its cancel ended and the wrapped model no longer holds it, so every history loss the wrapped model reports for it
    // is this model's to answer
    private final ConcurrentMap<String, Owned> owned = new ConcurrentHashMap<>();
    // One lock per id, held while this model reads and changes what it keeps for that id together, see underIdLock, and
    // removed once no thread holds or waits for it
    private final ConcurrentMap<String, IdLock> idLocks = new ConcurrentHashMap<>();
    // How many cancels of each id have not had the wrapped model cancel yet. A subscribe of such an id is refused, since
    // that cancel runs after the per-id lock is released and would cancel the subscription the subscribe makes. A resume
    // of such an id that would go to the wrapped model is refused too, see resumeHoldingIdLock.
    private final ConcurrentMap<String, Integer> cancelsUnderWay = new ConcurrentHashMap<>();
    // How many pauses by the id that a resume refused for a lost history asks of a wrapped model naming no run have not
    // returned yet. A subscribe of such an id is refused, since that pause would pause the subscription the subscribe
    // makes, see pauseByIdUnlessReplaced.
    private final ConcurrentMap<String, Integer> correctivePausesUnderWay = new ConcurrentHashMap<>();
    // How many start(true)s have not returned yet. The wrapped start reopens every id it holds, including one this model
    // had no owner of when the start began, so every proposal waits for each of them, see startEnded.
    private final AtomicInteger startsUnderWay = new AtomicInteger();
    // What the handovers waiting for every start(true) under way to end wait for, null when none waits. Changed under
    // its own monitor, together with the last end of a start, see whileStartsUnderWay.
    private final Object startsEndedLock = new Object();
    private Sinks.@Nullable Empty<Void> startsEnded;
    // How many resumes of each id that went to the wrapped model have not returned yet, whether or not the id had an
    // owner when they read it. The wrapped model resumes by id, so a subscribe of such an id is refused, see own(..).
    // Raised under the lock of the id, see resumeEnded.
    private final ConcurrentMap<String, Integer> resumesUnderWay = new ConcurrentHashMap<>();
    // What each id's cancelled subscribes can still leave in the wrapped model, see Leftovers
    private final ConcurrentMap<String, Leftovers> leftovers = new ConcurrentHashMap<>();
    // The catch-up route, which the evidence a reconciliation records is bound to, see ADR 192
    private final String route;
    // The wrapped model when it suppresses the live copies of acknowledged events itself and moves its position past
    // them, and null when this class suppresses them as they arrive
    private final @Nullable AcknowledgingSubscriptions acknowledging;
    // Shared by every route of a dispatcher, so a call of an id's action that a stop, a pause or a cancel interrupted
    // still holds that id when a replay, a live delivery or a subscribe on another route asks to run the action
    private final ActionSlots actionSlots;

    NamedCatchupSupport(CheckpointAwareSubscriptionModel wrapped, Class<?> modelClass, String route, ActionSlots actionSlots) {
        this.actionSlots = requireNonNull(actionSlots);
        this.wrapped = requireNonNull(wrapped);
        this.modelClass = requireNonNull(modelClass);
        this.route = requireNonNull(route);
        this.named = wrapped instanceof SubscriptionModel subscriptionModel ? subscriptionModel : null;
        this.runs = named instanceof NativeRuns nativeRuns ? nativeRuns : null;
        this.acknowledging = AcknowledgingSubscriptions.acknowledges(named) ? (AcknowledgingSubscriptions) named : null;
        this.cancellable = named instanceof CancellableRegistration registration && registration.standsInForSubscribe(registration) ? registration : null;
        HistoryLossReportingSubscriptions reporting = wrapped instanceof SubscriptionModelCapability capabilities ? HistoryLossReportingSubscriptions.findIn(capabilities).orElse(null) : null;
        RepositionableSubscriptions resumesAtPosition = wrapped instanceof SubscriptionModelCapability capabilities ? RepositionableSubscriptions.findIn(capabilities).orElse(null) : null;
        boolean takesOver = named != null && reporting != null && resumesAtPosition != null;
        this.historyLossReporting = takesOver ? reporting : null;
        this.repositionable = takesOver ? resumesAtPosition : null;
        if (takesOver) {
            reporting.addHistoryLossListener(historyLossListener);
        }
        this.readGate = actionSlots::drained;
        this.readGates = named instanceof ReadGates gates ? gates : null;
        if (readGates != null) {
            readGates.addReadGate(readGate);
        }
    }

    boolean managesNamedSubscriptions() {
        return named != null;
    }

    /**
     * Whether a replay for {@code subscriptionId} is in flight here. Only this model can answer for such a
     * subscription, because the wrapped model does not know the id until the handover.
     */
    boolean isCatchingUp(String subscriptionId) {
        return catchingUp.containsKey(subscriptionId);
    }

    // Whether a replay of the id is in flight here, a subscribe of the id is still inside the wrapped subscribe(..) or
    // can still have taken the id there after its cancel, a cancel of the id here has not ended, or the wrapped model
    // holds the id. For such a subscribe this model cancels the id in the wrapped model once it returns, unless a later
    // subscribe here took the id.
    boolean holds(String subscriptionId) {
        Owned record = owned.get(subscriptionId);
        return catchingUp.containsKey(subscriptionId) || record != null && record.subscribing || leftovers.containsKey(subscriptionId)
                || cancelsUnderWay.containsKey(subscriptionId) || named != null && holds(named, subscriptionId);
    }

    // Who to tell about an id's catch-up boundaries, registered before the subscription that produces them.
    boolean listenForCatchup(String subscriptionId, CatchupListener listener, boolean idRunning) {
        catchupListeners.add(subscriptionId, listener, idRunning);
        return true;
    }

    void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
        catchupListeners.remove(subscriptionId, listener);
    }

    // For a model that registers each listener on every catch-up model it holds and routes a subscribe to one of them
    void catchupSubscriptionAcceptedBySibling(String subscriptionId) {
        catchupListeners.subscriptionAccepted(subscriptionId);
    }

    /**
     * Whether the replay for {@code subscriptionId} is still reading the history that was there when it started,
     * rather than the events written since. False for an id with no replay in flight, so a handed-over subscription
     * and one this model never saw read the same, matching {@link #isCatchingUp(String)}.
     */
    // One map read, so the part and the catch-up it belongs to can never come from two different moments. The two
    // fields inside the state are separate volatiles, but only the launcher writes them and it writes the generation
    // last, so a reader that saw this generation saw at least this launch's history flag.

    private SubscriptionModel requireNamed() {
        if (named == null) {
            throw new IllegalStateException(modelClass.getSimpleName() + " can only manage named subscriptions when the model it wraps manages them itself (implements " + SubscriptionModel.class.getSimpleName() + "). The wrapped " + wrapped.getClass().getName() + " only offers the plain (cold) subscribe(filter, startAt) primitive, so use that primitive directly, or wrap a model that manages named subscriptions.");
        }
        return named;
    }

    // A call refused by its first check never reaches the wrapped model. A pause or a resume that reads a catch-up in
    // flight for the id checks again once it holds the monitor of that catch-up, and a resume checks again once it has
    // read the handover, so either is refused when the flag was set by then. A resume refused after its first check may
    // already have started the wrapped model, when this model was stopped. A pause that reaches the wrapped model after
    // the flag is set, and a resume that read the flag just before it was set, get what that model answers.
    private void requireNotShutdown(Supplier<SubscriptionModelShutdownException> refusal) {
        if (shutdown) {
            throw refusal.get();
        }
    }

    private static SubscriptionModelShutdownException shutDownRefusal(String call, String subscriptionId) {
        return new SubscriptionModelShutdownException("Cannot " + call + " subscription " + subscriptionId + " because the subscription model is shutdown.");
    }

    // What every named subscribe checks, run by the models before they evaluate a dynamic StartAt, so a subscribe
    // this model refuses runs none of the caller's code.
    void requireNamedAndNotShutdown() {
        requireNamed();
        requireNotShutdown(SubscriptionModelShutdownException::new);
    }

    /**
     * Subscribes with a catch-up phase. It replays from {@code start} through the scope {@code scopes} opens for each
     * replay attempt, applies the
     * caller's {@code action} to each replayed event without retry, then hands the live half to the wrapped model's
     * named {@code subscribe(..)} resuming from a token captured before the replay, or the one {@code start} holds
     * while the wrapped model still has the history from it, deduped against the ids the
     * reconciliation read emitted. The history ids are deliberately not among them, so a write that was still in
     * flight when the head was read is delivered again live and can be recorded there. A token that left the change
     * stream history during the replay is not handed over. The replay runs again from the position the first attempt
     * started from, with a token read now, and the listener is told the catch-up started again. A catch-up whose
     * replay loses the token 4 times in a row fails like any other failed replay.
     */
    // The evidence a subscribe of subscriptionId starts with, which is what the checkpoint a durable subscription read for it
    // acknowledged, when it was recorded for this subscription id and route, and none otherwise. Evidence recorded for
    // another feed refuses the subscribe, since the live start may not mean the same there, see ADR 192.
    private AcknowledgedEvidence acknowledgedFrom(String subscriptionId, GoverningCheckpoint.Decoded decoded) {
        if (decoded.unreadableEvidence()) {
            log.warn("Catch-up subscription {} starts without the events acknowledged with its checkpoint, since they can't be read. A live copy of an event its reconciliation delivered before it stored the checkpoint can be delivered again.", subscriptionId);
        }
        @Nullable AcknowledgedEvidence restored = decoded.evidence();
        AcknowledgedEvidence.Scope scope = acknowledging == null ? new AcknowledgedEvidence.Scope(subscriptionId, route, "")
                : acknowledging.acknowledgementScope(subscriptionId, route);
        if (restored == null || restored.isEmpty()) {
            return AcknowledgedEvidence.none(scope);
        }
        if (!restored.scope().sameSubscriptionAndRoute(scope)) {
            log.warn("Catch-up subscription {} starts without the events acknowledged with its checkpoint, since they were stored for subscription {} on route {}, not {}. A live copy of one of them can be delivered again.",
                    subscriptionId, restored.scope().subscriptionId(), restored.scope().route(), route);
            return AcknowledgedEvidence.none(scope);
        }
        if (restored.scope().feedDiffers(scope)) {
            throw new IllegalArgumentException("Catch-up subscription " + subscriptionId + " cannot start from its stored checkpoint, since the checkpoint was stored for the change stream of "
                    + restored.scope().feed() + ", not " + scope.feed() + ". Cancel the subscription and subscribe it again from a position it is safe to start from, such as the beginning.");
        }
        return AcknowledgedEvidence.of(scope, restored.keys());
    }

    Subscription subscribeWithCatchup(String subscriptionId, @Nullable SubscriptionFilter liveSubscriptionFilter, Predicate<CloudEvent> livePredicate,
                                      CatchupScopes scopes, long windowSize, int handoverCacheSize, CatchupCheckpoints.Position start,
                                      GoverningCheckpoint.Decoded decoded, Function<CloudEvent, Mono<Void>> action) {
        SubscriptionModel delegate = requireNamed();
        requireNotShutdown(SubscriptionModelShutdownException::new);
        Acknowledgements acknowledgements = new Acknowledgements(acknowledgedFrom(subscriptionId, decoded), start.liveFrom(), handoverCacheSize);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(scopes, windowSize, handoverCacheSize);
        CatchupState state = new CatchupState(null);

        LiveGate live = new LiveGate();
        // A wrapped model that acknowledges gets the evidence with the live start and suppresses the live copies itself,
        // moving its position past each, see handOver. For any other, the live copy of an event whose action completed
        // in this line of delivery is dropped here, which moves no position. A live call waits for the replay's call
        // that a stop interrupted, and for any earlier live call the wrapped model's stop or pause interrupted.
        boolean suppressesHere = acknowledging == null;
        Function<CloudEvent, Mono<Void>> liveAction = cloudEvent -> live.apply(() ->
                livePredicate.test(cloudEvent) && !(suppressesHere && acknowledgements.contains(cloudEvent))
                        ? admitLive(subscriptionId, () -> true, () -> action.apply(cloudEvent)) : Mono.empty());

        // The replay is relaunchable. stop() aborts and parks it, and start(true) or a resume runs this again from the
        // same start position and resolves its live token again. The events acknowledged so far stay acknowledged while
        // the live token is the same, and delivering replayed events again is at-least-once.
        // Made before the launcher, whose error callback removes it
        Owned record = new Owned();
        Replay replay = new Replay(subscriptionId, delegate, pipeline, acknowledgements, action, liveSubscriptionFilter, liveAction, live, new LongestReplay(), record);
        state.launcher = launcher(replay, state, PositionCatchupPipeline.notBefore(start), scope -> pipeline.resolveStart(wrapped, start, subscriptionId, scope.liveStart()), 0, null);
        // Read before the put, since once the replay is held a resume gives the state a sink of its own, which this
        // subscribe's handle must not wait for
        Mono<Void> started = state.started.asMono();

        underIdLock(subscriptionId, () -> {
            // The wrapped model already knowing the id means an earlier catch-up handed it over (or someone subscribed it
            // directly). Refuse synchronously, like every other subscribe path, instead of replaying history a second
            // time and failing asynchronously at the handover.
            if (holds(delegate, subscriptionId)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            forgetATakeoverNeverLaunched(subscriptionId);
            // Before the put, since a stop() and a start(true) take no lock of the id and launch every replay in
            // catchingUp, so a replay put for a subscribe that own(..) then refuses could run
            if (!own(subscriptionId, delegate, record)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            if (catchingUp.putIfAbsent(subscriptionId, state) != null) {
                // Undoes own(..), which put this record rather than replacing one, since it replaces one only while no
                // replay of the id is in flight here
                owned.remove(subscriptionId, record);
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            // The id is this subscription's from here, and its catch-up has not started yet
            catchupListeners.subscriptionAccepted(subscriptionId);
            return null;
        });
        // A shutdown() between the check at the top and the puts above read the ids it cancels before this id was
        // added. It sets the flag before that read, so now that the id is in the map either this check sees the flag
        // or that read cancels the id, and no replay starts on a shut-down model.
        if (shutdown) {
            catchingUp.remove(subscriptionId, state);
            owned.remove(subscriptionId, record);
            throw new SubscriptionModelShutdownException();
        }
        try {
            launchIfPending(state);
        } catch (RuntimeException | Error e) {
            // Before the release, which cancels nothing in the wrapped model while a replay of the id is in flight
            catchingUp.remove(subscriptionId, state);
            release(subscriptionId, record);
            throw e;
        }
        return new NamedCatchupSubscription(subscriptionId, state.outcome(started));
    }

    // Runs the first launch of the replay, or parks the replay while this model is stopped. Run by subscribeWithCatchup
    // and by the wrapped model once it has paused the subscription a takeover was registered for. Runs nothing when
    // the replay was cancelled or launched already. A start(true) unparks and launches every parked replay in
    // catchingUp, which holds no replay of a subscribe that own(..) has not accepted, so a stop() and a start(true)
    // between the put and this run the first launch themselves. The calling thread subscribes the replay, so a reader
    // and action that complete synchronously run on it. That is the subscriber's thread for a subscribe, the thread
    // that committed or resumed for a decision made there, and a boundedElastic thread of its own for a decision made
    // after a start(true), see decideAfterStart. A parked takeover, also one boundedElastic refused there, is instead
    // subscribed by the thread of the start(true) or resume that unparks it.
    private void launchIfPending(CatchupState state) {
        Object launched;
        synchronized (state) {
            launched = launch(state, false);
        }
        // Outside the monitor, since a replay whose start, reader and action complete on this thread runs the action here
        if (launched != null) {
            state.launcher.accept(launched);
        }
    }

    // Called with the state monitor held. Every launch of a replay is named here, and the caller runs it once the
    // monitor is released. Null means no launch. A state launches its replay at its first launch, and again each time
    // start(true) or a resume unparks it. A stop() parks a replay that has not handed over, and a first launch while
    // this model is stopped parks the replay instead. registerTakeOver parks a takeover it registers while this model
    // is stopped, so that takeover's first launch is an unpark. Nothing launches once the replay has handed over or was
    // cancelled, or once shutdown() has set its flag, even before that shutdown cancels the state.
    private @Nullable Object launch(CatchupState state, boolean unparking) {
        if (shutdown || state.cancelled.get() || state.handedOver.get()) {
            return null;
        }
        if (unparking) {
            if (state.heldForLostLiveStart && state.resumeSkipsEvents) {
                return null;
            }
            // Also while this model is stopped and the replay stays parked, so the handle a resume returns then waits
            // for the start that runs the replay instead of failing with the loss that held it
            if (state.heldForLostLiveStart && state.parked.get()) {
                state.heldForLostLiveStart = false;
                state.started = Sinks.empty();
            }
            if (stopped || !state.parked.getAndSet(false)) {
                return null;
            }
            return nextLaunch(state);
        }
        if (!state.launchPending || state.parked.get()) {
            return null;
        }
        if (stopped) {
            state.parked.set(true);
            return null;
        }
        return nextLaunch(state);
    }

    // Called with the state monitor held, for a replay that runs once the monitor is released. The launch is named here
    // rather than when it runs, so a launch that a stop parked never counts as current again after a start unparks it.
    private static Object nextLaunch(CatchupState state) {
        state.launchPending = false;
        Object launched = new Object();
        state.episode.set(launched);
        return launched;
    }

    // What a replay needs to run, and to run again after the wrapped model lost the live start it handed over.
    // longestReplay is the longest any of its runs took from reading the live start to checking it, which the failure
    // once the live start was lost each time names. owned is the record the subscribe that made it put.
    private record Replay(String subscriptionId, SubscriptionModel delegate, PositionCatchupPipeline pipeline, Acknowledgements acknowledgements,
                          Function<CloudEvent, Mono<Void>> action, @Nullable SubscriptionFilter liveSubscriptionFilter,
                          Function<CloudEvent, Mono<Void>> liveAction, LiveGate live, LongestReplay longestReplay, Owned owned) {
    }

    // Runs the replay from the start firstStart resolves in the scope of the attempt, through the caller's action without
    // retry (failure is loud), then hands over to the wrapped model. notBefore is the live start an earlier attempt
    // stored, which the scope's reads must see everything up to, or null. replaysAgain is how many times the replay
    // already ran again. takenOver is the handover whose lost live start this replay takes over, or null for a replay a
    // subscribe started.
    private Consumer<Object> launcher(Replay replay, CatchupState state, @Nullable String notBefore, Function<CatchupScope, Mono<PositionCatchupPipeline.ReplayStart>> firstStart, int replaysAgain, @Nullable HandedOver takenOver) {
        String subscriptionId = replay.subscriptionId();
        return launched -> {
            // A relaunch reads the history again from the same start position, so it is a different catch-up and
            // announces itself as one. Sent before the replay reads, so it precedes anything this launch delivers, and
            // once the call of the action that a stop, a pause or a cancel interrupted returned, so what that call
            // records comes before the announcement. Without such a call both run on this thread before launcher returns.
            Disposable replaying = actionSlots.drained(subscriptionId)
                    .thenMany(Flux.defer(() -> {
                        announceCatchupStarted(subscriptionId, state, launched);
                        return replayThenHandOver(replay, state, launched, notBefore, firstStart, replaysAgain);
                    }))
                    .subscribe(unused -> {
                    }, throwable -> {
                        if (HistoryLossMessages.isHistoryLost(throwable) && holdForLostLiveStart(replay, state, launched, takenOver, throwable)) {
                            return;
                        }
                        // Under the lock of the id, so a resume or a report of the loss finds both the state gone and
                        // the handover counting its replays again from 0. The removal comes first for the readers that
                        // take no lock.
                        // Identity-checked, since a cancel and a subscribe of the id can have put a new state by the time
                        // this failure reaches here.
                        // Under the state monitor too, where a stop and a start or a resume name a newer launch, which
                        // runs on the same state and owns it, so the failure of this launch changes nothing of it
                        boolean replaced = underIdLock(subscriptionId, () -> {
                            synchronized (state) {
                                if (state.episode.get() != launched) {
                                    return true;
                                }
                                catchingUp.remove(subscriptionId, state);
                                if (takenOver != null) {
                                    // So a resume replays again, counting its replays again from 0
                                    handedOver.computeIfPresent(subscriptionId, (id, made) -> made == takenOver ? made.withTheReplaysAgainOf(0) : made);
                                }
                                return false;
                            }
                        });
                        if (replaced) {
                            log.warn("The catch-up replay for subscription {} failed after a stop and a start or a resume ran a newer replay, which keeps running.", subscriptionId, throwable);
                            return;
                        }
                        if (takenOver != null) {
                            replay.live().open(state);
                        }
                        // Only a replay that never handed over leaves no subscription behind, so a subscribe of the id
                        // replays again, unless a takeover in flight took over the subscription the wrapped model holds
                        boolean takenOverInFlight = takenOver == null && !state.handedOver.get() && !release(subscriptionId, replay.owned());
                        if (state.handedOver.get()) {
                            // Only the pause asked for during the replay can fail once the wrapped model has the subscription
                            log.error("Subscription {} went live once its catch-up replay was done, but pausing it as asked for during the replay failed, so it may not be paused.",
                                    subscriptionId, throwable);
                        } else if (takenOverInFlight) {
                            log.error("The catch-up of subscription {} failed, but the subscription model lost the history from its live start meanwhile and a takeover replay in flight takes the subscription over, so waiting for its start answers how that replay ends.",
                                    subscriptionId, throwable);
                        } else if (takenOver == null) {
                            // A failed replay is a dead subscription, reported to whoever waits AND logged: a caller
                            // that never blocks on waitUntilStarted() would otherwise get a dead subscription with no trace.
                            log.error("The catch-up replay for subscription {} failed; the subscription is dead until it is subscribed again.", subscriptionId, throwable);
                        } else if (replay.owned().historyLost != null) {
                            RecordedLoss recorded = requireNonNull(replay.owned().historyLost);
                            String lost = recorded.lostFrom().asString();
                            log.error(HistoryLossMessages.terminalFailureLog(recorded.liveStart()), subscriptionId, lost, lost, throwable);
                        } else if (requireNonNull(named).isPaused(subscriptionId)) {
                            log.error("The catch-up replay for subscription {} after the subscription model lost the history from its live start failed, so the subscription stays paused, and resuming it replays again.",
                                    subscriptionId, throwable);
                        } else {
                            log.error("The catch-up replay for subscription {} after the subscription model lost the history from its live start failed, and the subscription model no longer holds it paused. The catch-up replays again when the subscription model reports that live start lost again, or when the subscription is resumed once it is paused.",
                                    subscriptionId, throwable);
                        }
                        failStart(state, subscriptionId, throwable);
                    });
            // A stop(), a start(..) or a cancel since this launch was named, on this thread or another, may have parked
            // it, run a newer one or cancelled it, and then the field isn't this launch's
            boolean current;
            synchronized (state) {
                current = isCurrent(state, launched);
                if (current) {
                    state.replaying.set(replaying);
                }
            }
            if (!current) {
                replaying.dispose();
            }
            // A synchronous replay failure (or instant hand-over) may already have removed the state.
            if (!catchingUp.containsKey(subscriptionId) && !state.handedOver.get()) {
                replaying.dispose();
            }
        };
    }

    // Replays from the start firstStart resolves through the caller's action, then hands over to its token, or replays
    // again first when the token left the change stream history during the replay. The start is resolved and the replay
    // read in one scope, which is closed when the replay ends. replaysAgain is how many times the replay already ran
    // again.
    private Flux<Void> replayThenHandOver(Replay replay, CatchupState state, Object launched, @Nullable String notBefore,
                                          Function<CatchupScope, Mono<PositionCatchupPipeline.ReplayStart>> firstStart, int replaysAgain) {
        String subscriptionId = replay.subscriptionId();
        PositionCatchupPipeline pipeline = replay.pipeline();
        // A stop between dispose landing and this event truncates here, before the action runs.
        BooleanSupplier keepReplaying = () -> !stopped && isCurrent(state, launched);
        return Flux.defer(() -> {
            AtomicReference<PositionCatchupPipeline.ReplayStart> resolved = new AtomicReference<>();
            // Set when a pause holds an event of this attempt back. Such an attempt doesn't count against the replays
            // run again, since the time spent paused may be why the history lost its live start.
            AtomicBoolean heldByPause = new AtomicBoolean();
            // Also checked for an event the replay read before that, so a launch that a stop, a start or a cancel has
            // replaced starts the action for none of the events it still has queued
            Function<CloudEvent, Mono<Void>> action = cloudEvent -> admitReplayed(state, replay.owned().pauseAsked, subscriptionId, keepReplaying,
                    heldByPause, () -> replay.action().apply(cloudEvent));
            return pipeline.<Void>inScope(notBefore, firstStart, (replayStart, reader) -> pipeline.replayApplying(reader, replayStart, replay.acknowledgements(), keepReplaying, action,
                            () -> {
                                CatchupListener boundaryListener = catchupListeners.get(subscriptionId);
                                if (boundaryListener != null) {
                                    // The launch this callback belongs to, not whatever the field holds by the time it
                                    // runs, so a relaunch cannot end its predecessor's history read for it.
                                    boundaryListener.historyRead(launched);
                                }
                            }), resolved, replay.longestReplay())
                    .thenMany(Flux.defer(() -> {
                        PositionCatchupPipeline.ReplayStart replayStart = resolved.get();
                        if (replayStart == null) {
                            return Flux.<Void>empty();
                        }
                        int counted = replayStart.countedFrom(replaysAgain);
                        // An attempt a pause held is checked as a first one, so the check refuses only an origin above 0
                        // and the replay runs again uncharged
                        boolean charged = !heldByPause.get();
                        // A replay a stop cut short goes to handOver without the check, which parks it or leaves it to
                        // the launch that replaced it
                        Mono<Boolean> liveStartHolds = keepReplaying.getAsBoolean()
                                ? pipeline.liveStartHolds(wrapped, replayStart, subscriptionId, charged ? counted : 0, replay.longestReplay())
                                : Mono.just(true);
                        return liveStartHolds.flatMapMany(holds -> {
                            if (!holds) {
                                announceCatchupStarted(subscriptionId, state, launched);
                                return replayThenHandOver(replay, state, launched, null, pipeline.fromOrigin(wrapped, replayStart), charged ? counted + 1 : counted);
                            }
                            return handOverOnceNoStartHoldsThePause(replay, state, launched, replayStart, counted);
                        });
                    }));
        });
    }

    // A paused replay calls the action for no event, as the wrapped model does for a paused subscription, also while
    // a start(true) holds the pause. The event waits outside the action slot, and heldByPause records that it had to.
    // pauseAsked is the record of the id, where a pause of a proposed takeover is kept.
    private Mono<Void> admitReplayed(CatchupState state, PendingPause pauseAsked, String subscriptionId, BooleanSupplier keepReplaying,
                                     AtomicBoolean heldByPause, Supplier<Mono<Void>> action) {
        return Mono.defer(() -> {
            AtomicBoolean heldBack = new AtomicBoolean();
            BooleanSupplier admissible = () -> {
                if (!keepReplaying.getAsBoolean()) {
                    return false;
                }
                // The record counts only while a start holds it, since a resume can't clear it from the takeover
                // otherwise. It is read first, since releasePauseAsked sets the takeover's pause before clearing it.
                heldBack.set(pauseAsked.isHeld() || state.pendingPause.isSet());
                return !heldBack.get();
            };
            return actionSlots.admit(subscriptionId, admissible, action).then(Mono.defer(() -> {
                if (!heldBack.get()) {
                    return Mono.empty();
                }
                heldByPause.set(true);
                Mono<Void> cleared = state.pendingPause.whileSet();
                if (cleared == null) {
                    cleared = pauseAsked.whileSet();
                }
                Mono<Void> again = admitReplayed(state, pauseAsked, subscriptionId, keepReplaying, heldByPause, action);
                return cleared == null ? again : cleared.then(again);
            }));
        });
    }

    // In this flux, so a stop or a cancel that disposes the replay disposes a handover that waits too, and a failure of
    // the handover fails the replay as it would have failed it right away. A woken handover goes on on boundedElastic,
    // so the start, pause or resume that woke it runs no live action of it and doesn't wait for one. Each try ends
    // before repeat subscribes the next, so a delegate that keeps refusing a resume holds one subscription, not one
    // per refusal, and a cancel of the replay ends the retries.
    private Flux<Void> handOverOnceNoStartHoldsThePause(Replay replay, CatchupState state, Object launched, PositionCatchupPipeline.ReplayStart replayStart, int replaysAgain) {
        return Mono.defer(() -> {
                    Mono<Void> startsReturned = handOver(replay, state, launched, replayStart, replaysAgain);
                    return startsReturned == null ? Mono.just(false)
                            : startsReturned.publishOn(Schedulers.boundedElastic()).thenReturn(true);
                })
                .repeat()
                .takeWhile(tryAgain -> tryAgain)
                .thenMany(Flux.empty());
    }

    // Announced inside the map operation that holds this id, which cancelSubscription's own remove also takes, so a
    // cancel and a fresh subscribe cannot slip between the ownership check and the send. A launch that no longer owns
    // the id announces nothing, or its start would arrive after its replacement's and the recorder would adopt a
    // catch-up that is already over. The listener runs while the map operation holds a lock of the map, so a listener
    // that calls this model can deadlock with another thread, since a pause, resume, stop or shutdown takes a state
    // monitor that a handover holds while it takes that lock.
    private void announceCatchupStarted(String subscriptionId, CatchupState state, Object launched) {
        catchingUp.computeIfPresent(subscriptionId, (id, owner) -> {
            if (owner == state && state.episode.get() == launched) {
                catchupListeners.catchupStarting(subscriptionId);
                CatchupListener startListener = catchupListeners.get(subscriptionId);
                if (startListener != null) {
                    startListener.catchupStarted(launched);
                }
            }
            return owner;
        });
    }

    // A live call made by a run of the wrapped model that has closed by the time the call holds the slot of the id runs
    // no action, and its Mono stays pending until the wrapped model disposes that run's reads. So the wrapped model
    // neither moves its position past the event nor retries the call, and a durable model around the action stores
    // nothing for it. Checked once the slot is held, so a run that closes after the check finds the call admitted, and
    // the run that replaces it waits for the call before it reads, see readGate.
    private Mono<Void> admitLive(String subscriptionId, BooleanSupplier admissible, Supplier<Mono<Void>> call) {
        return Mono.deferContextual(context -> {
            @Nullable NativeRun run = NativeRun.in(context);
            if (run == null) {
                return actionSlots.admit(subscriptionId, admissible, call);
            }
            AtomicBoolean runClosed = new AtomicBoolean();
            BooleanSupplier admissibleInRun = () -> {
                if (!run.isOpen()) {
                    runClosed.set(true);
                    return false;
                }
                return admissible.getAsBoolean();
            };
            return actionSlots.admit(subscriptionId, admissibleInRun, call)
                    .then(Mono.defer(() -> runClosed.get() ? Mono.<Void>never() : Mono.<Void>empty()));
        });
    }

    /**
     * Subscribes with no catch-up phase. It is pure delegation to the wrapped model's named {@code subscribe(..)},
     * filtered in-process by {@code livePredicate} so a backend that does not honor the filter server-side still
     * only delivers matching events.
     */
    Subscription subscribeStraightToLive(String subscriptionId, @Nullable SubscriptionFilter liveSubscriptionFilter, Predicate<CloudEvent> livePredicate,
                                         StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
        SubscriptionModel delegate = requireNamed();
        requireNotShutdown(SubscriptionModelShutdownException::new);
        // Before the wrapped model opens, since it can report a loss before its subscribe returns
        Owned record = new Owned();
        underIdLock(subscriptionId, () -> {
            if (holds(delegate, subscriptionId)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            forgetATakeoverNeverLaunched(subscriptionId);
            // own(..) reads catchingUp only when it replaces a record, and a takeover can be in flight with no record
            // after a cancel of the id was refused
            if (catchingUp.containsKey(subscriptionId) || !own(subscriptionId, delegate, record)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            record.subscribing = true;
            // Runs no catch-up, and still takes the listeners registered for it, as a subscribe with one does
            catchupListeners.subscriptionAccepted(subscriptionId);
            return null;
        });
        // With no lock held, since the wrapped model can run a dynamic start of the caller's on this thread
        // Through the slot of the id, so a call of an earlier subscription of the id that a cancel interrupted, on any
        // route, returns before this call runs
        Function<CloudEvent, Mono<Void>> liveAction = cloudEvent -> livePredicate.test(cloudEvent)
                ? admitLive(subscriptionId, () -> !record.cancelled, () -> action.apply(cloudEvent)) : Mono.empty();
        @Nullable Subscription subscription;
        try {
            subscription = cancellable != null
                    ? cancellable.subscribe(subscriptionId, liveSubscriptionFilter, startAt, liveAction, () -> record.cancelled)
                    : delegate.subscribe(subscriptionId, liveSubscriptionFilter, startAt, liveAction);
        } catch (RuntimeException | Error e) {
            subscribeReturned(subscriptionId, record, false, e);
            throw e;
        }
        subscribeReturned(subscriptionId, record, subscription != null, null);
        if (subscription == null) {
            return new NamedCatchupSubscription(subscriptionId, Mono.error(new IllegalStateException("Subscription " + subscriptionId + " was cancelled before it started.")));
        }
        return subscription;
    }

    // A cancel during the wrapped subscribe cancelled what the wrapped model held by then, and what that subscribe took
    // after it is cancelled once no live record owns the id, see settleHoldingIdLock. A subscribe that took the id
    // shows that no cancelled subscribe that returned before it holds the id.
    private void subscribeReturned(String subscriptionId, Owned record, boolean tookTheId, @Nullable Throwable failure) {
        settle(subscriptionId, failure, () -> {
            record.subscribing = false;
            Leftovers left = leftovers.get(subscriptionId);
            // None for a cancelled record after a shutdown, which forgets them all
            if (record.cancelled) {
                if (left != null) {
                    left.underWay--;
                }
            } else if (!tookTheId) {
                owned.remove(subscriptionId, record);
            } else if (left != null && left.underWay == 0) {
                leftovers.remove(subscriptionId);
            }
        });
    }

    // Removes the record of a subscribe with catch-up that failed, and the handover of that record. A takeover in flight
    // here that took over that subscribe's handover keeps both, since that takeover resumes the subscription the
    // wrapped model holds paused, a loss reported for the subscription is taken over only while the record is there,
    // and a resume after that takeover failed replays again only while the handover is there. False when a takeover
    // kept them.
    private boolean release(String subscriptionId, Owned record) {
        AtomicBoolean released = new AtomicBoolean();
        settle(subscriptionId, null, () -> {
            CatchupState inFlight = catchingUp.get(subscriptionId);
            if (inFlight == null || inFlight.takesOver == null || inFlight.takesOver.replay().owned() != record) {
                owned.remove(subscriptionId, record);
                forgetTheHandoverOf(subscriptionId, record);
                released.set(true);
            }
        });
        return released.get();
    }

    // A cancel that threw, or whose Mono from the wrapped model failed. A live record whose subscription the wrapped
    // model can run stays while the wrapped model holds the id or can't tell, so that subscription keeps reaching this
    // model, and goes with its handover as in own(..) once the wrapped model holds nothing. A record whose replay this
    // cancel stopped before it handed over goes at once, since what the wrapped model holds under the id then is what a
    // cancelled subscribe left. That is settled as when a cancel ends, since with no settle the id can stay held for
    // good.
    private void cancelRefused(String subscriptionId, @Nullable Owned record, boolean runsInWrappedModel, @Nullable Throwable failure) {
        settle(subscriptionId, failure, () -> {
            if (record != null && !record.cancelled && (!runsInWrappedModel || !holdsOrCannotTell(subscriptionId, failure))) {
                owned.remove(subscriptionId, record);
                forgetTheHandoverOf(subscriptionId, record);
            }
        });
    }

    // Runs change under the per-id lock, then what settleHoldingIdLock says. failure is what the call that settles
    // failed with, or null
    private void settle(String subscriptionId, @Nullable Throwable failure, Runnable change) {
        boolean cancel = underIdLock(subscriptionId, () -> {
            change.run();
            return settleHoldingIdLock(subscriptionId, failure);
        });
        if (cancel) {
            cancelLeftover(subscriptionId);
        }
    }

    // Called under the per-id lock once a cancelled subscribe returned, a subscribe failed, or a cancel ended or was
    // refused. While a cancelled subscribe is under way, and while the cancel of what it left runs, the id has a
    // record, so a loss the wrapped model reports for what that subscribe takes pauses it, and isRunning(..) answers
    // false. Once none is under way and no live record owns the id, true says the caller is to cancel the id in the
    // wrapped model, counted under way, when a cancelled subscribe returned since the last such cancel and the wrapped
    // model holds the id or can't tell. A cancelled record is forgotten once no cancel is under way and the wrapped
    // model tells it no longer holds the id, so isRunning(..) answers false while the wrapped model runs what that
    // subscribe left. A later subscribe of the id still inside the wrapped model puts a live record meanwhile, and
    // isRunning(..) then answers what the wrapped model runs under the id.
    private boolean settleHoldingIdLock(String subscriptionId, @Nullable Throwable failure) {
        Leftovers left = leftovers.get(subscriptionId);
        if (left != null && left.underWay > 0) {
            owned.putIfAbsent(subscriptionId, left.standIn);
            return false;
        }
        Owned current = owned.get(subscriptionId);
        if (catchingUp.containsKey(subscriptionId) || current != null && !current.cancelled) {
            return false;
        }
        if (left != null) {
            leftovers.remove(subscriptionId);
            if (holdsOrCannotTell(subscriptionId, failure)) {
                // Forgotten by cancelEnded(..) once that cancel ended
                owned.putIfAbsent(subscriptionId, left.standIn);
                cancelsUnderWay.merge(subscriptionId, 1, Integer::sum);
                return true;
            }
        }
        if (current != null && !cancelsUnderWay.containsKey(subscriptionId) && !holdsOrCannotTell(subscriptionId, failure)) {
            owned.remove(subscriptionId, current);
        }
        return false;
    }

    private void cancelLeftover(String subscriptionId) {
        try {
            cancelInWrappedModel(subscriptionId, new Cancelled(null, null, null, null), cancelUnderWayEnds(subscriptionId));
        } catch (RuntimeException | Error e) {
            log.warn("Could not cancel subscription {} in the wrapped model {}. That model may still hold the subscription.", subscriptionId, requireNonNull(named).getClass().getName(), e);
        }
    }

    // Called under the lock of the id, once the wrapped model was found to hold no subscription of the id. Forgets a
    // takeover registered for a subscription the wrapped model ended before it paused the subscription for it, so a
    // subscribe of the id goes through as it does when no takeover was registered. Cancelled under its monitor, so the
    // launch the wrapped model runs once it paused the subscription finds it cancelled and runs nothing. The gate that
    // registerTakeOver closed stays closed, since it holds only events of the subscription that ended.
    private void forgetATakeoverNeverLaunched(String subscriptionId) {
        CatchupState state = catchingUp.get(subscriptionId);
        if (state == null || state.takesOver == null) {
            return;
        }
        synchronized (state) {
            if (!state.launchPending || state.cancelled.get()) {
                return;
            }
            state.cancelled.set(true);
        }
        catchingUp.remove(subscriptionId, state);
    }

    // Called under the per-id lock. Puts record for the id, replacing a record whose subscription is gone, which is one
    // with no replay in flight here that the wrapped model neither runs nor holds paused. False when
    // the id has a live record, a cancel of it has not had the wrapped model cancel yet, a corrective pause of it by the
    // id has not returned yet, or a resume of it that went to the wrapped model has not returned yet. That resume goes
    // by id, so it could reopen a subscription put here after it read the record, also one paused since. catchingUp is
    // read first, since a handover registers the id in the wrapped model before it removes the id from catchingUp.
    private boolean own(String subscriptionId, SubscriptionModel delegate, Owned record) {
        if (cancelsUnderWay.containsKey(subscriptionId) || correctivePausesUnderWay.containsKey(subscriptionId)
                || resumesUnderWay.containsKey(subscriptionId)) {
            return false;
        }
        Owned existing = owned.putIfAbsent(subscriptionId, record);
        if (existing == null) {
            return true;
        }
        if (existing.subscribing && !existing.cancelled) {
            return false;
        }
        boolean gone = !catchingUp.containsKey(subscriptionId) && !holds(delegate, subscriptionId);
        if (!gone || !owned.replace(subscriptionId, existing, record)) {
            return false;
        }
        // Forgets the handover of the subscription replaced here
        forgetTheHandoverOf(subscriptionId, existing);
        return true;
    }

    // Called under the per-id lock once record no longer owns the id, so a later subscription of the id at the same
    // live start never finds that handover
    private void forgetTheHandoverOf(String subscriptionId, Owned record) {
        handedOver.computeIfPresent(subscriptionId, (id, made) -> made.replay().owned() == record ? null : made);
    }

    // Whether the wrapped model runs the id or holds it paused. A model that lists its ids answers from that list, since
    // ReactorMongoSubscriptionModel moves an id between its running and paused maps in two steps, and isRunning(..) and
    // isPaused(..) read between them both answer false. Its list is read under its monitor, which it never holds while it
    // calls the catch-up.
    private static boolean holds(SubscriptionModel delegate, String subscriptionId) {
        if (delegate instanceof IntrospectableSubscriptions introspectable) {
            return introspectable.subscriptionIds().contains(subscriptionId);
        }
        return delegate.isRunning(subscriptionId) || delegate.isPaused(subscriptionId);
    }

    // Whether the wrapped model holds the id, for a cancel or a subscribe that settles. True when asking throws, so the
    // id is settled as one the wrapped model holds. What asking threw is added to failure, or logged when there is no
    // failure.
    private boolean holdsOrCannotTell(String subscriptionId, @Nullable Throwable failure) {
        if (named == null) {
            return false;
        }
        try {
            return holds(named, subscriptionId);
        } catch (Throwable e) {
            if (failure == null) {
                log.warn("Could not tell whether the wrapped model {} holds subscription {}, so this model keeps the subscription as one that model holds.", named.getClass().getName(), subscriptionId, e);
            } else if (failure != e) {
                failure.addSuppressed(e);
            }
            return true;
        }
    }

    // Runs work holding the lock of subscriptionId, which is never held across anything asynchronous. Locks are taken in
    // the order startLock, the lock of an id, the monitor of a state, the wrapped model's own locks, and no code holding
    // one of them takes one before it. The wrapped model's locks are taken under the lock of an id by holds(..), and by
    // isPaused(..) in the answer to a loss and in a resume, under the monitor of a state by the handover's subscribe,
    // resumeAt, isRunning and pause, and under startLock by the wrapped start. A wrapped start that ran a takeover on the
    // calling thread would take the lock of an id under startLock, which this order allows only while that start holds
    // none of its own locks.
    //
    // A thread waiting under the lock of an id for a lock of the wrapped model deadlocks only when the wrapped model
    // holds that lock while it calls this model on a thread that then waits for the lock of the id, as the answer to a
    // loss does. ReactorMongoSubscriptionModel asks the listener and runs what runs once it paused the subscription with
    // none of its locks held. Its isPaused(..) takes no lock, and its subscriptionIds() and latestRun(..) take its
    // monitor, under which it calls no listener. ReactorDurableSubscriptionModel as the wrapped model passes the listener on to the model it
    // wraps and calls no listener itself. Its isPaused(..) and subscriptionIds() take its positionLock and ask the
    // model it wraps outside it, its latestRun(..) takes no lock and forwards to the model it wraps, and no block of it that holds a monitor calls the model it wraps, an action or a
    // listener. Neither can call this model holding a lock that a thread under the lock of an id waits for. A wrapped
    // model that reports a loss on the thread of a handover breaks the order instead, since the answer then takes the
    // lock of the id under the monitor of a state, which the class javadoc rules out.
    private <T> T underIdLock(String subscriptionId, Supplier<T> work) {
        IdLock idLock = idLocks.compute(subscriptionId, (id, current) -> {
            IdLock used = current == null ? new IdLock() : current;
            used.users++;
            return used;
        });
        try {
            idLock.lock.lock();
            try {
                return work.get();
            } finally {
                idLock.lock.unlock();
            }
        } finally {
            idLocks.computeIfPresent(subscriptionId, (id, current) -> --current.users == 0 ? null : current);
        }
    }

    // Registers the delegated live subscription once the replay has drained. Runs inside the replay pipeline, so a
    // cancellation that disposed the replay before its last check never reaches here. A pause that arrived during the
    // replay is applied to the delegated subscription immediately after it is created, mirroring the blocking catch-up
    // models. A stop that truncated the replay parks instead, since handing over to a stopped wrapped model would
    // immediately conflict with its own stop bookkeeping (the pre-fix behavior errored waitUntilStarted with "already
    // paused"). A replay that took over a lost live start resumes the subscription the wrapped model holds paused,
    // at the new live start, instead of subscribing it. A replay whose pause a start(true) under way holds hands over
    // nothing, and answers what completes once no start holds it, see holdPause. A takeover whose resume the wrapped
    // model refused answers a delay, so it hands over again off this thread. Null once it handed over or never will.
    private @Nullable Mono<Void> handOver(Replay replay, CatchupState state, Object launched, PositionCatchupPipeline.ReplayStart replayStart, int replaysAgain) {
        String subscriptionId = replay.subscriptionId();
        SubscriptionModel delegate = replay.delegate();
        // A wrapped model that acknowledges gets every event this line of delivery acknowledged with the live start, as
        // handed over within it, and suppresses their live copies, see ADR 192. The checkpoint size limits only what it
        // stores of them.
        AcknowledgedEvidence acknowledged = replay.acknowledgements().handedOver();
        StartAt liveStartAt = acknowledging == null || acknowledged.isEmpty() ? StartAt.checkpoint(replayStart.liveFrom())
                : GoverningCheckpoint.governing(StartAt.checkpoint(AcknowledgedCheckpoint.of(replayStart.liveFrom(), acknowledged)), subscriptionId);
        Subscription delegated;
        boolean handing = false;
        try {
            synchronized (state) {
                // A stop() that came after this launch's last check parked the subscription, and a start(..) since then
                // may have cleared stopped or run a newer launch. Either way the subscription is no longer this launch's,
                // and handing it over would hand over a replay the stop cut short.
                if (!isCurrent(state, launched)) {
                    return null;
                }
                if (stopped) {
                    // The takeWhile truncated the replay, so this completion is not a finished replay. start(true) or a
                    // resume runs it again from the original start position.
                    state.replaying.set(null);
                    state.parked.set(true);
                    return null;
                }
                // The start decides the pause only once the wrapped start returned, and the live action would run before
                // then. A pause asked for a proposed takeover and held by a start holds the takeover that proposal
                // applied, see releasePauseAsked.
                Mono<Void> held = state.pendingPause.whileHeld();
                Owned record = owned.get(subscriptionId);
                if (held == null && record != null) {
                    held = record.pauseAsked.whileHeld();
                }
                // A pause no start holds, asked for once a start(true) under way read the pauses, waits for that start
                // to end, since its wrapped start can reopen the subscription the handover paused, whether it returns
                // or throws after that
                if (held == null && state.pendingPause.get()) {
                    held = whileStartsUnderWay();
                }
                if (held != null) {
                    return held;
                }
                HandedOver takenOver = state.takesOver;
                // Before the wrapped model opens at the live start, which it can lose as soon as it has it. A takeover's
                // record also answers for the live start the wrapped model lost, which a start(true) can resume the
                // subscription at until the resume below has returned.
                HandedOver made = repositionable == null ? null
                        : new HandedOver(replayStart.liveFrom(), takenOver == null ? null : takenOver.liveStart(), replay, replayStart, replaysAgain, state, new AtomicBoolean());
                if (made != null) {
                    handedOver.put(subscriptionId, made);
                }
                // A pause of the wrapped model cancels the Mono of the action it runs, so the live action holds every
                // event until the pause below has returned, and the pause cancels none of the caller's code. A
                // takeover closed the gate for its own state when it started, and one that replaces this state
                // meanwhile keeps it closed until its own handover.
                handing = true;
                if (state.pendingPause.get()) {
                    replay.live().close(state);
                }
                try {
                    delegated = takenOver == null ? delegate.subscribe(subscriptionId, replay.liveSubscriptionFilter(), liveStartAt, replay.liveAction())
                            : shutdown ? null : resumeAt(subscriptionId, delegate, liveStartAt);
                } catch (RuntimeException | Error e) {
                    // A takeover puts back the record it took over, so a resume, or a loss of that live start reported
                    // again, replays again. A subscribe keeps its own handover here, and release(..) removes it unless a
                    // takeover was registered meanwhile, under the lock of the id that registering a takeover takes.
                    if (made != null && takenOver != null) {
                        handedOver.compute(subscriptionId, (id, current) -> current == made ? takenOver : current);
                    }
                    throw e;
                }
                if (delegated == null) {
                    // A takeover that gave way to a shutdown or whose resume was refused puts back the record it took
                    // over, so a resume, or a loss of that live start reported again, replays again
                    handedOver.compute(subscriptionId, (id, current) -> current == made ? takenOver : current);
                    if (stopped || shutdown) {
                        // Parked as the stop above parks a replay
                        state.replaying.set(null);
                        state.parked.set(true);
                        return null;
                    }
                    // A refused resume is handed over again after a delay, which checks again that this launch is
                    // current and that no stop or shutdown began. The gate this takeover closed stays closed meanwhile.
                    handing = false;
                    return Mono.delay(RETRY_DELAY).then();
                }
                state.handedOver.set(true);
                if (state.pendingPause.get() && delegate.isRunning(subscriptionId)) {
                    delegate.pauseSubscription(subscriptionId);
                }
                // Identity-checked so this removal can never race a later attempt's entry for the same id, even though
                // the putIfAbsent/isRunning guards at subscribeWithCatchup already make that provably unreachable here:
                // the blocking catch-up models had the same shape without those guards (#737), so every removal site in
                // this class stays identity-checked rather than leaning on an invariant proved only by hand.
                catchingUp.remove(subscriptionId, state);
            }
        } finally {
            // Outside the monitor, since an event the live action held runs the caller's action now
            if (handing) {
                replay.live().open(state);
            }
        }
        delegated.waitUntilStarted().subscribe(unused -> {
        }, failure -> failStart(state, subscriptionId, failure), state.started::tryEmitEmpty);
        return null;
    }

    // Resumes the subscription the wrapped model holds paused at liveStartAt. A start(true) of the wrapped model, or of
    // the catch-up model, can resume it at the lost live start until the resume here returns, and it is paused again
    // each time, also once a resume here was refused. Null when the resume was refused while the wrapped model runs the
    // subscription or holds it paused, so the handover tries again after a delay, outside the monitor and off this
    // thread, since the wrapped model may need work queued on this thread to end the refusal. Throws the refusal when
    // the wrapped model does neither.
    private @Nullable Subscription resumeAt(String subscriptionId, SubscriptionModel delegate, StartAt liveStartAt) {
        pauseIfRunning(subscriptionId, delegate);
        try {
            return requireNonNull(repositionable).resumeSubscription(subscriptionId, liveStartAt);
        } catch (SubscriptionAlreadyRunningException refused) {
            pauseIfRunning(subscriptionId, delegate);
            if (delegate.isRunning(subscriptionId) || delegate.isPaused(subscriptionId)) {
                return null;
            }
            throw refused;
        }
    }

    private static void pauseIfRunning(String subscriptionId, SubscriptionModel delegate) {
        if (delegate.isRunning(subscriptionId)) {
            try {
                delegate.pauseSubscription(subscriptionId);
            } catch (SubscriptionNotRunningException pausedOrEndedMeanwhile) {
                // The caller's next step says which
            }
        }
    }

    /**
     * The live start a replay handed over for a subscription, with what that replay needs to run again when the
     * wrapped model loses the history from it as it opens. {@code handingOver} is the state of the replay that handed
     * over, which stays in flight until its handover returns. {@code takeOverAsked} is set once this model has answered a
     * loss of {@code liveStart} by taking the subscription over, so a resume with no takeover in flight replays again
     * instead of resuming the wrapped model there. {@code lostLiveStart} is the live start the wrapped model lost when a
     * takeover replay handed over, and {@code null} otherwise. The wrapped model reports a loss of it only for a
     * subscription a start(true) resumed there before the handover resumed it at {@code liveStart}, and taking that loss
     * over has the wrapped model pause the subscription again.
     */
    private record HandedOver(Checkpoint liveStart, @Nullable Checkpoint lostLiveStart, Replay replay, PositionCatchupPipeline.ReplayStart replayStart, int replaysAgain,
                              CatchupState handingOver, AtomicBoolean takeOverAsked) {
        HandedOver withTheReplaysAgainOf(int replaysAgain) {
            return new HandedOver(liveStart, lostLiveStart, replay, replayStart, replaysAgain, handingOver, takeOverAsked);
        }
    }

    // Asked by the wrapped model on a thread that reads subscriptions, holding none of its locks, and answered under the
    // lock of the id, so a pause, a resume or a cancel of the id that takes that lock comes before the answer or finds
    // the takeover it registers. A subscription this model didn't make is left to the wrapped model. A loss of the live
    // start a takeover handing over replaces is taken over with nothing to run, and that handover resumes the
    // subscription at its own live start. A loss of the live start the last replay of the id's current subscription
    // handed over registers a takeover replay in catchingUp. What the wrapped model runs once it paused the subscription
    // launches that replay unless it is parked or cancelled, or a resume or a start(true) launched it first. When a
    // takeover is in flight already, the loss is taken over for it, so the wrapped model keeps the subscription paused.
    // When the wrapped model already holds the subscription paused, the loss is taken over with nothing to run, and a
    // resume registers the takeover and runs it. Any other loss pauses the subscription for good.
    // <p>
    // A loss of that live start is only proposed here and changes nothing, since the run that reported it can be one a
    // pause and a resume replaced at the same position, see ProposedTakeOver. What the wrapped model runs once it paused
    // that exact run commits the proposal, unless a resume, a pause, a stop, a cancel or a later report came first.
    private HistoryLossHandling takeOverIfHandedOverAt(String subscriptionId, Checkpoint lostFrom, NativeRun run) {
        return underIdLock(subscriptionId, () -> {
            Owned record = owned.get(subscriptionId);
            if (record == null) {
                return HistoryLossHandling.leaveToSubscriptionModel();
            }
            HandedOver made = handedOver.get(subscriptionId);
            if (made != null && !shutdown) {
                if (PositionCatchupPipeline.samePosition(lostFrom, made.lostLiveStart())) {
                    return HistoryLossHandling.takeOver(() -> {
                    });
                }
                if (PositionCatchupPipeline.samePosition(lostFrom, made.liveStart())) {
                    if (!run.isOpen()) {
                        // A run that a pause, a stop or a cancel closed, so the wrapped model drops the takeover
                        return HistoryLossHandling.takeOver(() -> {
                        });
                    }
                    ProposedTakeOver proposal = new ProposedTakeOver(made, run, requireNonNull(named).isPaused(subscriptionId));
                    proposal.waitsForReopen = reopensUnderWay(subscriptionId);
                    record.proposedTakeOver = proposal;
                    if (run == UNKNOWN_RUN) {
                        // A model that names no run reports only for the run that reads now, as far as this model can
                        // tell, so the report applies the takeover, and what the model runs once it paused launches it
                        applyTakeOver(subscriptionId, record, proposal);
                    }
                    return HistoryLossHandling.takeOver(() -> commitTakeOver(subscriptionId, record, proposal));
                }
            }
            // No replay of this model can take the loss over without skipping events, so the subscription stays paused.
            // Recorded in afterPause, which the wrapped model runs only for a run that is still current, so a late report
            // never reaches a subscription made since. A resume whose wrapped resume ran before it is recorded reopens at
            // the lost position and is paused again by the reopened run's own report. One that read no loss and whose
            // wrapped resume ran after it, which reopens the run the record paused, is paused again and refused once it
            // returned, see refuseIfHistoryLostDuringResume.
            return HistoryLossHandling.takeOver(() -> {
                record.historyLost = new RecordedLoss(lostFrom, false);
                String lost = lostFrom.asString();
                log.error(HistoryLossMessages.TERMINAL_FAILURE_LOG, subscriptionId, lost, lost);
            });
        });
    }

    // What the wrapped model runs once it paused the run that reported the loss, which it runs only while that run is
    // the one the subscription reads with. Commits the proposal unless something replaced it since: a resume that
    // reopened the wrapped model at the same position, which gets a report of its own, a pause that closed the run first,
    // a stop, a cancel or a later report.
    // <p>
    // A proposal commits, and a takeover is applied, only against the native run that reported the loss, and a pause, a
    // resume, a start(true) or a later report of any other run leaves it uncommitted and unapplied. Whether it commits
    // or is applied is decided under the lock of the id, before a resume or a start(true) reopens the subscription in
    // the wrapped model or once that reopen returned, never while one is under way, and a proposal whose run a reopen
    // replaced before the apply is dropped, since the run that replaced it reports the loss again. A proposal waits for
    // every start(true) under way and every resume of the id under way, whether or not the id had an owner when they
    // began, since the wrapped model reopens by id. A decision that read no start counted can still apply after a start
    // began, and that is safe, since the scan of that start takes the lock of every owned id before the wrapped start,
    // so the wrapped start cannot reopen the id before the apply. A proposal applies only before the wrapped start
    // reopens its id. A report from a wrapped model that names no run is applied as it
    // comes, since it names no run to hold the apply against. A takeover once applied launches its replay exactly once, by whichever of
    // this, a resume, a start(true) or the end of a reopen comes first. A pause only holds that replay for the next resume or start(true).
    private void commitTakeOver(String subscriptionId, Owned record, ProposedTakeOver proposal) {
        CatchupState launches = underIdLock(subscriptionId, () -> {
            if (record.proposedTakeOver != proposal) {
                return null;
            }
            if (!proposal.applied && proposal.waitsForReopen) {
                // Committed by the end of the reopen unless that reopen replaced the run
                proposal.commitWaits = true;
                return null;
            }
            record.proposedTakeOver = null;
            return applyTakeOver(subscriptionId, record, proposal);
        });
        if (launches != null) {
            launchIfPending(launches);
        }
    }

    // Called under the lock of the id, once for a proposal. Marks the takeover asked for, and registers the takeover
    // replay unless another replay of the id is in flight or the wrapped model held the subscription paused when the
    // loss was reported. A pause asked for while the proposal waited holds that replay paused. Answers the replay to
    // launch, or null for none.
    private @Nullable CatchupState applyTakeOver(String subscriptionId, Owned record, ProposedTakeOver proposal) {
        if (proposal.applied) {
            return proposal.launches;
        }
        proposal.applied = true;
        HandedOver made = proposal.made;
        if (shutdown || owned.get(subscriptionId) != record || handedOver.get(subscriptionId) != made) {
            return null;
        }
        made.takeOverAsked().set(true);
        // Taken with this proposal unless a start(true) under way holds it, which decides it once it returned, see
        // releasePauseAsked
        boolean pauseAsked = record.pauseAsked.getAndSet(false);
        CatchupState inFlight = catchingUp.get(subscriptionId);
        if (inFlight != null && inFlight != made.handingOver()) {
            proposal.launches = inFlight;
            return inFlight;
        }
        if (proposal.heldPaused) {
            return null;
        }
        CatchupState taking = registerTakeOver(subscriptionId, made);
        if (taking != null && pauseAsked) {
            synchronized (taking) {
                pauseTakeOver(taking);
            }
        }
        proposal.launches = taking;
        return taking;
    }

    // For a takeover of a subscription the caller paused while its takeover was proposed. Parked until a resume, or a
    // start(true) that returned, launches it, since the wrapped model calls the action of a paused subscription for no
    // event, and the takeover replay would call it for each event it reads. A takeover already launched, by a start that
    // held the pause and then threw, holds its next event until a resume, see admitReplayed, and with none left to hold
    // it hands over paused. The monitor of taking is taken only before its first launch,
    // since a handover of a launched one can hold it across the wrapped subscribe or resume.
    private static void pauseTakeOver(CatchupState taking) {
        taking.pendingPause.set(true);
        if (taking.launchPending) {
            synchronized (taking) {
                if (taking.launchPending) {
                    taking.parked.set(true);
                }
            }
        }
    }

    // Called under the lock of the id by a resume. A proposal whose run is still open is applied, as a report applied
    // it before proposals existed, so the resume finds the takeover and the commit launches it. A proposal whose run is
    // closed is kept, since the wrapped model can have paused that run for the takeover with the commit still to come.
    // A resume that goes to the wrapped model has it wait for the end of that resume, see waitForResume, which drops
    // it only once the resume replaced its run, where the new run reports the loss again. A proposal an earlier resume
    // applied is kept, since its commit is what launches the takeover replay it registered. A proposal whose run is open
    // while a reopen of the id is under way is left to the end of that reopen, since the reopen can replace the run
    // before the wrapped model pauses it, and this resume then goes to the wrapped model as one more reopen.
    private void resolveProposedTakeOverForResume(String subscriptionId) {
        Owned record = owned.get(subscriptionId);
        ProposedTakeOver proposal = record == null ? null : record.proposedTakeOver;
        if (proposal == null || proposal.applied) {
            return;
        }
        if (proposal.run.isOpen() && !reopensUnderWay(subscriptionId)) {
            applyTakeOver(subscriptionId, record, proposal);
        }
    }

    // Called under the lock of the id by a resume that goes to the wrapped model, once it is counted under way. Whether
    // that resume replaced the run is known only once it returned, so a proposal it didn't apply waits for its end, and
    // a resume that throws before it reopened anything keeps the proposal held against the run it never replaced.
    private void waitForResume(String subscriptionId) {
        Owned record = owned.get(subscriptionId);
        ProposedTakeOver proposal = record == null ? null : record.proposedTakeOver;
        if (proposal != null && !proposal.applied) {
            proposal.waitsForReopen = true;
        }
    }

    // A start that resumes every subscription keeps a proposal's takeover, and the pause asked for before the start only
    // if it fails, and has the proposal wait for the end of the start, since the wrapped model can pause the run and the start reopen
    // the subscription before the commit comes. Whether the start replaced the run is known only once it returned, so a
    // proposal whose run is closed waits too, and the end of the start drops it only if the start replaced its run. A
    // start that holds the pauses it finds adds the one asked for while a takeover was proposed to held, see holdPause.
    private void waitForStart(String subscriptionId, @Nullable List<HeldPause> held) {
        underIdLock(subscriptionId, () -> {
            Owned record = owned.get(subscriptionId);
            if (record == null) {
                return null;
            }
            ProposedTakeOver proposal = record.proposedTakeOver;
            if (proposal != null && !proposal.applied) {
                proposal.waitsForReopen = true;
            }
            PendingPause.Hold hold = held == null ? null : record.pauseAsked.hold();
            if (hold != null) {
                held.add(new HeldPause(subscriptionId, record, null, hold));
            }
            return null;
        });
    }

    // Called under the lock of the id. Whether the wrapped model may be reopening the id.
    private boolean reopensUnderWay(String subscriptionId) {
        return startsUnderWay.get() > 0 || resumesUnderWay.containsKey(subscriptionId);
    }

    // Once the last start(true) under way returned, decides the proposal of every id, and still decides the other ids
    // when the decision of one throws. The exception the wrapped start threw stays the one the start throws, with each
    // distinct failure of a decision suppressed on it, and one exception thrown for several ids is attached once, since
    // an exception cannot suppress itself. Adds the replays the decisions launch to takeOvers, which the start hands off
    // its thread once it released the pauses it held, and answers the failure as decideAfterStart does, or null when a
    // start is still under way.
    private @Nullable Throwable startEnded(@Nullable Throwable startFailure, List<CatchupState> takeOvers) {
        return startEnds() ? decideTakeOversAfterStart(startFailure, takeOvers::add) : null;
    }

    // A start of a model that runs several routes over one wrapped model, each with a support of its own. Every route's
    // wrapped start(true) reopens every id the wrapped model holds, the ids of the other routes included, so that model
    // counts its start in the support of every route, and then has every proposal wait for it, before the first route
    // starts. Ended by startEnds, also when waitForStart throws.
    void startBegins() {
        startsUnderWay.incrementAndGet();
    }

    // After startBegins, so a proposal of an id put in after the ids were read waits for that start too. A pause asked
    // for is kept, since this start may fail before the start of this route clears it
    void waitForStart() {
        owned.keySet().forEach(subscriptionId -> waitForStart(subscriptionId, null));
    }

    // Ends a start counted by startBegins or by start(true). True once the last start under way ended, and then
    // decideAfterStart decides what waited for it.
    boolean startEnds() {
        Sinks.Empty<Void> woken;
        synchronized (startsEndedLock) {
            if (startsUnderWay.decrementAndGet() != 0) {
                return false;
            }
            woken = startsEnded;
            startsEnded = null;
        }
        // A woken handover goes on on boundedElastic, see handOverOnceNoStartHoldsThePause
        if (woken != null) {
            woken.tryEmitEmpty();
        }
        return true;
    }

    // What completes once no start(true) is under way, or null when none is. A start that begins after the read below
    // began after the pause the waiting handover found, so that start resumes the subscription as any start(true) does.
    private @Nullable Mono<Void> whileStartsUnderWay() {
        synchronized (startsEndedLock) {
            if (startsUnderWay.get() == 0) {
                return null;
            }
            if (startsEnded == null) {
                startsEnded = Sinks.empty();
            }
            return startsEnded.asMono();
        }
    }

    // Decides the proposal of every id, and still decides the other ids when the decision of one throws. Gives the launch
    // of each replay a decision launches to launchTakeOver as soon as that decision returns, never running it here, since
    // a replay can run its reader on this thread and block it. Answers failure, the first failure of a decision or of
    // launchTakeOver when failure is null, with each other distinct one suppressed on it. A takeover whose launch
    // launchTakeOver refused is parked, see handOffTakeOver.
    @Nullable Throwable decideAfterStart(@Nullable Throwable failure, Consumer<Runnable> launchTakeOver) {
        return decideTakeOversAfterStart(failure, taking -> handOffTakeOver(taking, launchTakeOver));
    }

    // Decides as decideAfterStart does, and gives each takeover a decision launches to takeOver
    private @Nullable Throwable decideTakeOversAfterStart(@Nullable Throwable failure, Consumer<CatchupState> takeOver) {
        for (String subscriptionId : owned.keySet()) {
            try {
                CatchupState launched = decideAfterReopensWithoutLaunch(subscriptionId, null);
                if (launched != null) {
                    takeOver.accept(launched);
                }
            } catch (RuntimeException | Error e) {
                failure = withFailure(failure, e);
            }
        }
        return failure;
    }

    // Hands every takeover off this thread, and still hands off the others when one is refused. Answers failure as
    // decideAfterStart does.
    private @Nullable Throwable handOffTakeOvers(List<CatchupState> takeOvers, @Nullable Throwable failure) {
        for (CatchupState taking : takeOvers) {
            try {
                handOffTakeOver(taking, NamedCatchupSupport::launchOffThisThread);
            } catch (RuntimeException | Error e) {
                failure = withFailure(failure, e);
            }
        }
        return failure;
    }

    // Parks a takeover whose launch launchTakeOver refused, unless a launch claimed it meanwhile, so the next start(true)
    // or a resume launches it. The monitor is taken only before the first launch, as pauseTakeOver takes it.
    private void handOffTakeOver(CatchupState taking, Consumer<Runnable> launchTakeOver) {
        try {
            launchTakeOver.accept(() -> launchIfPending(taking));
        } catch (RuntimeException | Error e) {
            if (taking.launchPending) {
                synchronized (taking) {
                    if (taking.launchPending) {
                        taking.parked.set(true);
                    }
                }
            }
            throw e;
        }
    }

    // Runs every launch, and still runs the others when one throws. Answers failure as decideAfterStart does.
    static @Nullable Throwable launchAll(List<Runnable> launches, @Nullable Throwable failure) {
        for (Runnable launch : launches) {
            try {
                launch.run();
            } catch (RuntimeException | Error e) {
                failure = withFailure(failure, e);
            }
        }
        return failure;
    }

    // On boundedElastic, where this module already runs a handover a start woke, so a reader that blocks holds only
    // its own thread. What the launch throws there goes to Reactor's error handling of that thread, not to the start.
    // Throws when boundedElastic refuses the task.
    static void launchOffThisThread(Runnable launch) {
        Schedulers.boundedElastic().schedule(launch);
    }

    static Throwable withFailure(@Nullable Throwable failure, Throwable e) {
        if (failure == null) {
            return e;
        }
        if (failure != e && !isSuppressedOn(failure, e)) {
            failure.addSuppressed(e);
        }
        return failure;
    }

    // Unchanged, a checked exception from a wrapped start included
    static void rethrow(@Nullable Throwable failure) {
        if (failure != null) {
            NamedCatchupSupport.<RuntimeException>throwUnchecked(failure);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void throwUnchecked(Throwable failure) throws T {
        throw (T) failure;
    }

    private static boolean isSuppressedOn(Throwable failure, Throwable suppressed) {
        for (Throwable already : failure.getSuppressed()) {
            if (already == suppressed) {
                return true;
            }
        }
        return false;
    }

    private void resumeEnded(String subscriptionId) {
        resumesUnderWay.compute(subscriptionId, (id, count) -> count == null || count <= 1 ? null : count - 1);
        decideAfterReopens(subscriptionId);
    }

    // Unless a reopen of the id is still under way, decides the proposal of the record that owns the id now, which can
    // be one put in while a reopen was under way. One whose run the wrapped model no longer holds the subscription at
    // was replaced by a reopen and is dropped, since the new run reports the loss again. Any other is committed if its
    // commit came meanwhile, and otherwise waits for it as before.
    private void decideAfterReopens(String subscriptionId) {
        decideAfterReopens(subscriptionId, null);
    }

    // A retry passes the proposal whose decision threw, and decides only that one, and only while it still waits and
    // no reopen is under way, since a reopen under way decides it once it ends. A lookup that throws has the decision
    // retried, so a takeover whose commit came already doesn't wait for a reopen that may never come.
    private void decideAfterReopens(String subscriptionId, @Nullable ProposedTakeOver retried) {
        CatchupState launches = decideAfterReopensWithoutLaunch(subscriptionId, retried);
        if (launches != null) {
            launchIfPending(launches);
        }
    }

    // Answers the replay the decision launches, or null for none
    private @Nullable CatchupState decideAfterReopensWithoutLaunch(String subscriptionId, @Nullable ProposedTakeOver retried) {
        return underIdLock(subscriptionId, () -> {
            if (reopensUnderWay(subscriptionId) || (retried != null && shutdown)) {
                return null;
            }
            Owned owner = owned.get(subscriptionId);
            if (owner == null) {
                return null;
            }
            ProposedTakeOver proposal = owner.proposedTakeOver;
            if (proposal == null || proposal.applied || !proposal.waitsForReopen || (retried != null && proposal != retried)) {
                return null;
            }
            boolean held;
            try {
                held = heldAt(subscriptionId, proposal.run);
            } catch (RuntimeException | Error e) {
                retryDecisionAfterReopens(subscriptionId, proposal);
                throw e;
            }
            if (!held) {
                owner.proposedTakeOver = null;
                return null;
            }
            proposal.waitsForReopen = false;
            if (!proposal.commitWaits) {
                return null;
            }
            owner.proposedTakeOver = null;
            return applyTakeOver(subscriptionId, owner, proposal);
        });
    }

    // Off the calling thread, after a delay, so a lookup that keeps throwing retries without spinning. A retry that
    // throws again has scheduled the next one before it threw.
    private void retryDecisionAfterReopens(String subscriptionId, ProposedTakeOver proposal) {
        Mono.delay(RETRY_DELAY).subscribe(unused -> {
            try {
                decideAfterReopens(subscriptionId, proposal);
            } catch (RuntimeException | Error e) {
                log.warn("Could not tell whether the wrapped model {} replaced the run subscription {} lost its live start in, so the takeover of that loss is decided again in {} ms.",
                        requireNonNull(named).getClass().getName(), subscriptionId, RETRY_DELAY.toMillis(), e);
            }
        });
    }

    // Whether the wrapped model still holds the subscription at run, open or paused at it. A paused subscription can be
    // paused at a run a reopen started since, so a model that tells its latest run is asked for it. One that tells none
    // is taken to hold a paused subscription at run.
    private boolean heldAt(String subscriptionId, NativeRun run) {
        return runs != null ? runs.latestRun(subscriptionId) == run : run.isOpen() || requireNonNull(named).isPaused(subscriptionId);
    }

    // Called under the lock of the id. A pause that the wrapped model refused because it paused the subscription for a
    // proposed takeover marks the record, so the takeover the proposal commits is held paused
    private boolean pauseTakeOverProposedHoldingIdLock(String subscriptionId) {
        Owned record = owned.get(subscriptionId);
        ProposedTakeOver proposal = record == null ? null : record.proposedTakeOver;
        if (proposal == null || proposal.applied) {
            return false;
        }
        record.pauseAsked.set(true);
        return true;
    }

    // Called under the lock of the id. Registers a replay that runs again from the position the replay that handed over
    // started from, with a live start read when it runs, as the one in flight for the id. It replaces the replay that
    // handed over when that handover has not returned yet, and keeps a pause asked for during it. Registered parked
    // while this model is stopped. Null when it registers none, because a subscribe replaced the subscription, a cancel
    // of it forgot the handover, another replay of the id is in flight or this model shut down.
    private @Nullable CatchupState registerTakeOver(String subscriptionId, HandedOver made) {
        Replay replay = made.replay();
        if (shutdown || handedOver.get(subscriptionId) != made || owned.get(subscriptionId) != replay.owned()) {
            return null;
        }
        CatchupState state = new CatchupState(made);
        state.launcher = launcher(replay, state, null, replay.pipeline().replayAgainAfterLiveStartLost(wrapped, made.replayStart(), subscriptionId, made.replaysAgain(), replay.longestReplay()),
                made.replaysAgain() + 1, made);
        CatchupState inFlight = catchingUp.compute(subscriptionId, (id, current) -> {
            if (current != null && current != made.handingOver()) {
                return current;
            }
            if (current != null) {
                state.pendingPause.set(current.pendingPause.get());
            }
            // Closed before the put, since a stop() and a start(true) take no lock of the id and can launch the takeover
            // as soon as it is in the map, and its handover opens only a gate this state already holds. Opened by that
            // handover, by a failure of the takeover or by a cancel of it that fails. A start(true) can resume the
            // subscription in the wrapped model meanwhile, and the handover pauses it again before it resumes it at the
            // new live start.
            replay.live().close(state);
            // Before the put, so no launch can have completed the takeover's start yet
            made.handingOver().follow(state);
            return state;
        });
        if (inFlight != state) {
            return null;
        }
        // Read again after the put, since shutdown() and stop() set their flag and then read the ids in flight without
        // this lock. Either this sees the flag, or that read finds this state. The gate stays closed, as it does for a
        // takeover that shutdown() cancels.
        if (shutdown) {
            catchingUp.remove(subscriptionId, state);
            // The handles follow this takeover already and shutdown() may not have seen it. On another thread, since
            // the lock of the id is held here
            Schedulers.boundedElastic().schedule(() -> failStart(state, subscriptionId, new SubscriptionModelShutdownException()));
            return null;
        }
        synchronized (state) {
            if (stopped) {
                state.parked.set(true);
            }
        }
        return state;
    }

    // --- Life cycle. Each call forwards to the wrapped model, except a start, pause or resume that finds this model shut
    // --- down. The extra bookkeeping is only for subscriptions whose replay has not handed over yet, which the wrapped
    // --- model does not know about.

    void stop() {
        // Safe no-op on a cold-only composition: nothing named can be running, and a Spring context stop must not
        // throw for a capability the application never used.
        if (!managesNamedSubscriptions()) {
            return;
        }
        stopped = true;
        catchingUp.values().forEach(state -> {
            // The per-state monitor closes the race with handOver: either the handover completed first (the wrapped
            // model's stop() below covers the live subscription), or the replay is parked before it can hand over.
            Disposable replaying = null;
            synchronized (state) {
                if (!state.handedOver.get() && !state.cancelled.get()) {
                    replaying = state.replaying.getAndSet(null);
                    state.parked.set(true);
                }
            }
            // Outside the monitor, since disposing the replay cancels its action, which runs the caller's code
            if (replaying != null) {
                replaying.dispose();
            }
        });
        named.stop();
    }

    void start(boolean resumeSubscriptionsAutomatically) {
        if (managesNamedSubscriptions()) {
            startUnlessShutdown(resumeSubscriptionsAutomatically, null);
        }
    }

    // A start of one route of a model that runs several routes over one wrapped model. Adds the parked replays this start
    // unparks to launches instead of running them, so the model runs them once every route has started, since a replay
    // can run its reader or action on this thread and block it before a later route clears its stopped flag and claims
    // its parked replays.
    void startDeferringLaunches(boolean resumeSubscriptionsAutomatically, List<Runnable> launches) {
        if (managesNamedSubscriptions()) {
            startUnlessShutdown(resumeSubscriptionsAutomatically, launches);
        }
    }

    // False when this model was shut down, which starts nothing. Runs the launches here when deferred is null, and adds
    // them to deferred otherwise.
    private boolean startUnlessShutdown(boolean resumeSubscriptionsAutomatically, @Nullable List<Runnable> deferred) {
        SubscriptionModel delegate = requireNamed();
        // Each pause asked for before this start, which it clears only once the wrapped start returned
        List<HeldPause> held = new ArrayList<>();
        // The replays whose pause this start cleared
        Set<CatchupState> unpaused = Collections.newSetFromMap(new IdentityHashMap<>());
        // The handovers to wake once no start holds their pause
        List<Sinks.Empty<Void>> woken = new ArrayList<>();
        // The takeover replays the decisions after this start launch, handed off this thread, then the parked replays
        // this start unparks, run on it, both once this start released every pause it held
        List<CatchupState> takeOvers = new ArrayList<>();
        List<Runnable> launches = new ArrayList<>();
        Throwable startFailure = null;
        Throwable decisionFailure = null;
        if (resumeSubscriptionsAutomatically) {
            // Before the ids are read, so a proposal of an id put in after they were read waits for this start too
            startsUnderWay.incrementAndGet();
        }
        try {
            try {
                try {
                    if (resumeSubscriptionsAutomatically) {
                        // Before the pending pauses are read, so a takeover committed meanwhile is held with its pause
                        owned.keySet().forEach(subscriptionId -> waitForStart(subscriptionId, held));
                        // Before the wrapped model starts, since a replay can hand over while it starts
                        catchingUp.forEach((subscriptionId, state) -> holdPause(subscriptionId, state, held));
                    }
                    synchronized (startLock) {
                        if (shutdown) {
                            return false;
                        }
                        startFailure = startWrapped(delegate, resumeSubscriptionsAutomatically);
                    }
                    // Before the proposals are decided and before a replay this start held hands over. A start that threw
                    // clears none of the pauses it held.
                    if (startFailure == null) {
                        clearHeldPauses(held, unpaused, woken);
                    }
                } catch (RuntimeException | Error e) {
                    startFailure = e;
                    throw e;
                } finally {
                    if (resumeSubscriptionsAutomatically) {
                        decisionFailure = startEnded(null, takeOvers);
                    }
                }
            } finally {
                releaseHeldPauses(held, woken);
            }
            // Each parked replay, and each takeover this start unpaused before its first launch, is claimed before the
            // wakes below, since a woken handover holds the monitor of its state across the wrapped subscribe or resume,
            // and taking that monitor here would wait for that call to return. Picked without the monitor, so a replay in
            // flight, which can be handing over on its own thread, is never waited for. Neither kind can be handing
            // over, since a handover runs only for a replay that is launched and not parked. A resume or another start
            // can launch a parked replay between the pick and the monitor, and its handover then holds this start up,
            // as every start(true) of 0.34.0 waits on any handover. A decision that threw launches none. A wrapped start
            // that threw while the wrapped model runs launches them too. A parked replay whose pause is still set, which
            // a start that threw kept or the caller asked for during the start, stays parked until a resume.
            if (resumeSubscriptionsAutomatically && decisionFailure == null && !stopped) {
                claimLaunchesAfterStart(unpaused, launches);
            }
        } finally {
            // Once every pause and proposal is decided and every launch claimed. A woken handover goes on on
            // boundedElastic, so it doesn't wait for a replay launched below, and no launch waits for it. Each takeover
            // decided after this start is handed to a thread of its own first, so one that blocks there holds up neither
            // this start nor another takeover. The parked replays, parked takeovers included, then run on this thread,
            // one after the other, as in 0.34.0, so a replay whose reader or action blocks this thread holds the launch
            // of the next one. Deferred, the model of several routes runs them the same way once every route has started.
            woken.forEach(Sinks.Empty::tryEmitEmpty);
            // The wrapped start's own exception stays the one this start throws, with the others suppressed on it
            Throwable failure = startFailure == null || decisionFailure == null ? startFailure : withFailure(startFailure, decisionFailure);
            failure = failure == null ? decisionFailure : failure;
            failure = handOffTakeOvers(takeOvers, failure);
            if (deferred == null) {
                failure = launchAll(launches, failure);
            } else {
                deferred.addAll(launches);
            }
            rethrow(failure);
        }
        return true;
    }

    // Adds to launches each parked replay whose pause isn't set, and each takeover in unpaused that waits for its first
    // launch
    private void claimLaunchesAfterStart(Set<CatchupState> unpaused, List<Runnable> launches) {
        catchingUp.values().forEach(state -> {
            if (!state.parked.get() && !(state.launchPending && unpaused.contains(state))) {
                return;
            }
            if (state.parked.get() && state.pendingPause.isSet()) {
                return;
            }
            Object launched;
            synchronized (state) {
                Object unparked = launch(state, true);
                // A takeover a pause held before its first launch, which the wrapped model then never launches since
                // that pause reached it first, launches here as a resume would launch it
                launched = unparked == null && unpaused.contains(state) ? launch(state, false) : unparked;
            }
            if (launched != null) {
                launches.add(() -> state.launcher.accept(launched));
            }
        });
    }

    // A start of a model that runs several routes over one wrapped model, for a route whose own start didn't run since
    // the start of an earlier route threw. Doesn't start the wrapped model again, since a second wrapped start(true)
    // would resume the subscriptions paused in the wrapped model and the pauses this route holds. When the wrapped
    // model runs, this route counts as started and, for start(true), launches the parked replays whose pause isn't set,
    // as its own start would after a wrapped start that threw, adding them to launches for the model to run once every
    // route has started. Does nothing once this model was shut down.
    void startAfterAnEarlierRouteThrew(boolean resumeSubscriptionsAutomatically, List<Runnable> launches) {
        if (!managesNamedSubscriptions()) {
            return;
        }
        SubscriptionModel delegate = requireNamed();
        synchronized (startLock) {
            if (shutdown || !delegate.isRunning()) {
                return;
            }
            stopped = false;
        }
        if (resumeSubscriptionsAutomatically) {
            claimLaunchesAfterStart(Collections.emptySet(), launches);
        }
    }

    // Starts the wrapped model and answers what its start threw, or null. Any throwable, since a wrapped model written in
    // Kotlin, or one that throws sneakily, can throw a checked exception from start(..). This model is started once the
    // wrapped start returned, and also when it threw while the wrapped model runs, whether it started and then threw or
    // ran before the start, as the blocking catch-up models do, since nothing tells the two apart. Called under startLock.
    private @Nullable Throwable startWrapped(SubscriptionModel delegate, boolean resumeSubscriptionsAutomatically) {
        try {
            delegate.start(resumeSubscriptionsAutomatically);
        } catch (Throwable failure) {
            try {
                if (delegate.isRunning()) {
                    stopped = false;
                }
            } catch (RuntimeException | Error e) {
                failure.addSuppressed(e);
            }
            return failure;
        }
        stopped = false;
        return null;
    }

    boolean isStopped() {
        return stopped;
    }

    // Whether launched is the replay that owns the subscription right now. A stop() parks the subscription and a
    // start(true) or resume runs a new launch, so an older launch still running past its last check is not current.
    private static boolean isCurrent(CatchupState state, Object launched) {
        return !state.cancelled.get() && !state.parked.get() && state.episode.get() == launched;
    }


    // Not running until start(..) has cleared stopped, even when the wrapped model already runs, since a subscribe
    // before that is paused
    boolean isRunning() {
        return managesNamedSubscriptions() && !stopped && named.isRunning();
    }

    boolean isRunning(String subscriptionId) {
        if (cancelledUnderWay(subscriptionId)) {
            return false;
        }
        CatchupState state = catchingUp.get(subscriptionId);
        if (state != null) {
            return !stopped && !state.parked.get() && !state.pendingPause.get() && !state.cancelled.get();
        }
        return managesNamedSubscriptions() && named.isRunning(subscriptionId);
    }

    private boolean cancelledUnderWay(String subscriptionId) {
        Owned record = owned.get(subscriptionId);
        return record != null && record.cancelled;
    }

    boolean isPaused(String subscriptionId) {
        if (cancelledUnderWay(subscriptionId)) {
            return false;
        }
        CatchupState state = catchingUp.get(subscriptionId);
        if (state != null) {
            return (state.parked.get() || state.pendingPause.get()) && !state.cancelled.get();
        }
        return managesNamedSubscriptions() && named.isPaused(subscriptionId);
    }

    // A pause asked for before a start(true) that the start holds. Either the pending pause of a replay in flight, or
    // the pause asked for while the wrapped model held the subscription of record paused for a proposed takeover. hold is
    // this start's own hold, so the start clears only the pause it held.
    private record HeldPause(String subscriptionId, @Nullable Owned record, @Nullable CatchupState state, PendingPause.Hold hold) {
    }

    // A start(true) holds the pending pause of a replay in flight from before the wrapped start until the start returned,
    // so the replay hands over only then, see handOver. A replay that handed over or was cancelled since it was read
    // isn't held.
    private static void holdPause(String subscriptionId, CatchupState state, List<HeldPause> held) {
        synchronized (state) {
            PendingPause.Hold hold = state.handedOver.get() || state.cancelled.get() ? null : state.pendingPause.hold();
            if (hold != null) {
                held.add(new HeldPause(subscriptionId, null, state, hold));
            }
        }
    }

    // Once the wrapped start returned, clears each pause the start held that no pause or resume changed since, and adds
    // each replay it unpaused to unpaused. A handover that waited on a pause this start cleared is added to woken, even
    // while another start still holds a pause it found before a pause or a resume changed it. Takes no monitor of a
    // state, for the reason releaseHeldPauses names.
    private void clearHeldPauses(List<HeldPause> held, Set<CatchupState> unpaused, List<Sinks.Empty<Void>> woken) {
        for (HeldPause pause : held) {
            CatchupState state = pause.state();
            if (state != null) {
                if (state.pendingPause.clearIfHeld(pause.hold())) {
                    unpaused.add(state);
                }
                addWake(woken, state.pendingPause);
            } else {
                PendingPause asked = requireNonNull(pause.record()).pauseAsked;
                underIdLock(pause.subscriptionId(), () -> {
                    asked.clearIfHeld(pause.hold());
                    addWake(woken, asked);
                    return null;
                });
            }
        }
    }

    // Adds to woken, once no start holds the pause set now, the handovers that waited on it. Takes no monitor of a
    // launched state, since a handover can already hold it across the wrapped subscribe or resume, and the start would
    // wait for that call to return. PendingPause synchronizes itself.
    private void releaseHeldPauses(List<HeldPause> held, List<Sinks.Empty<Void>> woken) {
        for (HeldPause pause : held) {
            CatchupState state = pause.state();
            Owned record = pause.record();
            if (state != null) {
                state.pendingPause.release(pause.hold());
                addWake(woken, state.pendingPause);
            } else {
                underIdLock(pause.subscriptionId(), () -> {
                    releasePauseAsked(pause.subscriptionId(), requireNonNull(record), pause.hold(), woken);
                    return null;
                });
            }
        }
    }

    private static void addWake(List<Sinks.Empty<Void>> woken, PendingPause pause) {
        Sinks.Empty<Void> wake = pause.takeWake();
        if (wake != null) {
            woken.add(wake);
        }
    }

    // Called under the lock of the id. A takeover applied while a start held the pause asked for its proposal launches,
    // calls the action once the start cleared that pause, see admitReplayed, and waits to hand over, see handOver.
    // Once no start holds that pause and none that returned cleared it, the pause is set on the takeover before the
    // hold on the record is released, so every read by its handover finds the pause held or set.
    private void releasePauseAsked(String subscriptionId, Owned record, PendingPause.Hold hold, List<Sinks.Empty<Void>> woken) {
        CatchupState taking = catchingUp.get(subscriptionId);
        if (taking != null && owned.get(subscriptionId) == record && !taking.cancelled.get() && record.pauseAsked.isSetOnceReleased(hold)) {
            pauseTakeOver(taking);
            addWake(woken, taking.pendingPause);
            // Read after the pause is set, so a handover still under way reads it. After a done one it stays on the record
            if (!taking.handedOver.get()) {
                record.pauseAsked.set(false);
            }
        }
        record.pauseAsked.release(hold);
        addWake(woken, record.pauseAsked);
    }

    void pauseSubscription(String subscriptionId) {
        // A cold-only composition knows no subscription by id, whether it is shut down or not
        if (!managesNamedSubscriptions()) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        requireNotShutdown(() -> shutDownRefusal("pause", subscriptionId));
        // A cancelled subscribe whose subscription the wrapped model still runs, which isRunning(..) and isPaused(..)
        // answer false for
        if (cancelledUnderWay(subscriptionId)) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        CatchupState state = catchingUp.get(subscriptionId);
        if (state != null) {
            boolean marked;
            synchronized (state) {
                requireNotShutdown(() -> shutDownRefusal("pause", subscriptionId));
                marked = !state.handedOver.get();
                if (marked && (state.parked.get() || state.pendingPause.getAndSet(true))) {
                    throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
                }
            }
            if (marked) {
                // A pause of a held pause sets it again, so a handover that waited on the held one hands over paused
                wake(state.pendingPause);
                return;
            }
        }
        // Woken once both takeovers are marked
        List<Sinks.Empty<Void>> woken = new ArrayList<>();
        try {
            // With no lock held, since the wrapped pause cancels the Mono of the action it runs, which runs the caller's code
            try {
                named.pauseSubscription(subscriptionId);
            } catch (SubscriptionNotRunningException e) {
                // The wrapped model paused the subscription for a takeover registered since the read above, or for one a
                // report proposed that nothing committed yet
                if (!pauseTakeOverSince(subscriptionId, woken)) {
                    throw e;
                }
                return;
            }
            // Marks a takeover registered since the read above paused, as the branch above marks a replay in flight.
            // ReactorMongoSubscriptionModel never runs a takeover when this pause reached it before its own pause for that
            // takeover, so that takeover runs once the subscription is resumed. A proposed one stays until a resume that replaced its run drops it,
            // since the pause may have closed the run that reported the loss, or reached a model that paused that run already.
            // It is marked paused all the same, since the end of a reopen can commit it, see decideAfterReopens.
            pauseTakeOverSince(subscriptionId, woken);
        } finally {
            woken.forEach(Sinks.Empty::tryEmitEmpty);
        }
    }

    // Marks the takeover a report proposed and the one it registered since the read in pauseSubscription paused, and
    // is true when it marked either. In one take of the lock of the id, since a proposal applied between two takes
    // registers a takeover that neither marks. A report of the loss that pauses the subscription either registered its
    // takeover before this or finds the wrapped model holding the subscription paused and registers none.
    private boolean pauseTakeOverSince(String subscriptionId, List<Sinks.Empty<Void>> woken) {
        return underIdLock(subscriptionId, () -> pauseTakeOverProposedHoldingIdLock(subscriptionId) | pauseTakeOverRegisteredHoldingIdLock(subscriptionId, woken));
    }

    // Called under the lock of the id. Marks the takeover in flight for the id paused, unless it handed over, is paused
    // or parked already, or was cancelled. The handover a pause of a held pause wakes is added to woken.
    private boolean pauseTakeOverRegisteredHoldingIdLock(String subscriptionId, List<Sinks.Empty<Void>> woken) {
        CatchupState state = catchingUp.get(subscriptionId);
        if (state == null) {
            return false;
        }
        synchronized (state) {
            boolean paused = !state.handedOver.get() && !state.cancelled.get() && !state.parked.get() && !state.pendingPause.getAndSet(true);
            addWake(woken, state.pendingPause);
            return paused;
        }
    }

    // A handover woken here goes on on boundedElastic, see handOverOnceNoStartHoldsThePause
    private static void wake(PendingPause pause) {
        Sinks.Empty<Void> wake = pause.takeWake();
        if (wake != null) {
            wake.tryEmitEmpty();
        }
    }

    Subscription resumeSubscription(String subscriptionId) {
        return resumeSubscription(subscriptionId, List.of(this));
    }

    // A resume through a composition whose routes have the supports in routes, this one first, all over one wrapped
    // model. A subscribe of the id on any route can register and hand over after the composition picked this route,
    // so every route answers the resume under its own lock of the id, one lock at a time and none held across routes,
    // as a start(true) of the composition takes them. The first route that holds a replay of the id, or registers the
    // takeover of a lost live start, runs it instead of the wrapped resume, and the routes before it end the resume
    // they counted. Otherwise every route counts the resume until the one wrapped resume returned, so a loss reported
    // on any route meanwhile waits to see whether the resume replaced the run, and a loss recorded for good meanwhile
    // pauses the subscription again and refuses the resume.
    Subscription resumeSubscription(String subscriptionId, List<NamedCatchupSupport> routes) {
        // A cold-only composition knows no subscription by id, whether it is shut down or not
        if (!managesNamedSubscriptions()) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        requireNotShutdown(() -> shutDownRefusal("resume", subscriptionId));
        // Before anything starts, so a resume refused here changes nothing
        Owned record = owned.get(subscriptionId);
        if (record != null && record.cancelled) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        routes.forEach(route -> route.refuseIfHistoryLost(subscriptionId));
        // The registration this resume is for on each route. Read before the start below, which a cancel and a subscribe
        // of the id can overtake
        List<@Nullable Owned> registrations = routes.stream().map(route -> route.registrationOf(subscriptionId)).toList();
        // Resuming one subscription starts a stopped model without resuming the others, as the life-cycle contract
        // says, whether its replay is parked or it has handed over. A start that throws resumes nothing.
        if (stopped && isPaused(subscriptionId) && !startUnlessShutdown(false, null)) {
            throw shutDownRefusal("resume", subscriptionId);
        }
        List<CountedResume> counted = new ArrayList<>();
        Resumed replay = null;
        try {
            for (int i = 0; i < routes.size(); i++) {
                NamedCatchupSupport route = routes.get(i);
                Owned registration = registrations.get(i);
                Resumed resumed = route.underIdLock(subscriptionId, () -> route.resumeHoldingIdLock(subscriptionId, registration));
                if (resumed.state() != null) {
                    replay = resumed;
                    break;
                }
                counted.add(new CountedResume(route, resumed));
            }
        } catch (Throwable refusal) {
            // Throwable, since a wrapped model can throw a checked exception undeclared and a count left behind refuses the id
            // for good. The refusal stays the one it throws, with a failure of a decision suppressed on it
            endResumes(subscriptionId, counted, true, refusal);
            throw refusal;
        }
        // The rest runs the caller's code, so it runs with no lock held
        if (replay == null) {
            Subscription resumedInWrappedModel;
            try {
                resumedInWrappedModel = named.resumeSubscription(subscriptionId);
            } catch (Throwable resumeFailure) {
                // Throwable for the reason above. The resume's own failure stays the one it throws, with a failure of a
                // decision suppressed on it
                endResumes(subscriptionId, counted, true, resumeFailure);
                throw resumeFailure;
            }
            rethrow(endResumes(subscriptionId, counted, false, null));
            // Only once the wrapped resume returned, since one that throws puts the pause it cleared back
            for (CountedResume resume : counted) {
                Owned asked = resume.resumed().record();
                if (asked != null) {
                    wake(asked.pauseAsked);
                }
            }
            refuseIfHistoryLostDuringResume(subscriptionId, counted);
            return resumedInWrappedModel;
        }
        // No route resumed the wrapped model, so a route counted before the one with the replay asked for nothing. A
        // failure of its decision is thrown once the replay launched, which nothing else launches.
        Throwable failure = endResumes(subscriptionId, counted, true, null);
        CatchupState state = requireNonNull(replay.state());
        // Read before the launch, since a replay it holds and a resume after it give the state a sink of its own
        Mono<Void> started = state.started.asMono();
        if (replay.launched() != null) {
            state.launcher.accept(replay.launched());
        }
        rethrow(failure);
        return new NamedCatchupSubscription(subscriptionId, state.outcome(started));
    }

    // A resume that goes to the wrapped model, counted in route
    private record CountedResume(NamedCatchupSupport route, Resumed resumed) {
    }

    // Ends every counted resume, and still ends the others when one throws, adding each failure to failure. A resume
    // that asked for nothing, since it never reached the wrapped model or the wrapped model threw on it, puts the pause
    // it cleared back first.
    private static @Nullable Throwable endResumes(String subscriptionId, List<CountedResume> counted, boolean askedNothing, @Nullable Throwable failure) {
        for (CountedResume resume : counted) {
            if (askedNothing) {
                try {
                    resume.resumed().restorePauseAsked(subscriptionId, resume.route());
                } catch (Throwable e) {
                    failure = withFailure(failure, e);
                }
            }
            try {
                resume.route().resumeEnded(subscriptionId);
            } catch (Throwable e) {
                failure = withFailure(failure, e);
            }
        }
        return failure;
    }

    // The record that stands for the subscription of the id here, or null when there's none. A cancelled record stands
    // for none, since it only holds the id until what its subscribe left is cancelled
    private @Nullable Owned registrationOf(String subscriptionId) {
        Owned record = owned.get(subscriptionId);
        return record == null || record.cancelled ? null : record;
    }

    private void refuseIfHistoryLost(String subscriptionId) {
        RecordedLoss historyLost = recordedLoss(subscriptionId);
        if (historyLost != null) {
            throw HistoryLossMessages.resumeRefused(subscriptionId, historyLost.lostFrom(), historyLost.liveStart());
        }
    }

    private @Nullable RecordedLoss recordedLoss(String subscriptionId) {
        Owned record = owned.get(subscriptionId);
        return record == null ? null : record.historyLost;
    }

    // Once the wrapped resume returned. The wrapped model can pause the run and record a loss for good after the routes
    // read none and before the wrapped resume ran, and that resume then reopens the subscription where the history is
    // lost. So the wrapped model pauses it again and the resume is refused with the loss, as one that came after the
    // record. A loss the reopened run reported itself is refused the same way, since it is lost for good too. Only the
    // record the resume counted itself in is read, so a subscription a cancel and a subscribe made under the id since
    // is neither refused nor paused. The run is read with the record, and the wrapped model pauses only that run, so
    // a subscription made between the read and the pause keeps running. A model that names no run is paused by the id,
    // see pauseByIdUnlessReplaced.
    private void refuseIfHistoryLostDuringResume(String subscriptionId, List<CountedResume> counted) {
        boolean byId = runs == null;
        LossOfRun found = null;
        NamedCatchupSupport lossRoute = null;
        for (CountedResume resume : counted) {
            NamedCatchupSupport route = resume.route();
            Owned record = resume.resumed().record();
            if (record != null) {
                found = route.underIdLock(subscriptionId, () -> {
                    LossOfRun loss = route.lossOfCountedRecordHoldingIdLock(subscriptionId, record);
                    // With the read, so no record replaces the record read on the route before the pause returned
                    if (loss != null && byId) {
                        route.correctivePausesUnderWay.merge(subscriptionId, 1, Integer::sum);
                    }
                    return loss;
                });
                if (found != null) {
                    lossRoute = route;
                    break;
                }
            }
        }
        if (found == null) {
            return;
        }
        NativeRun run = found.run();
        Throwable pauseFailure = null;
        // With no lock held, since the wrapped pause runs the caller's code. Before the refusal is made, so nothing that
        // throws runs between the count of a pause by the id and the end of that count in pauseByIdUnlessReplaced.
        try {
            if (byId) {
                pauseByIdUnlessReplaced(subscriptionId, counted, requireNonNull(lossRoute));
            } else if (run != null) {
                // Pauses nothing when the run is closed already or another run started since, which a resume or a
                // subscribe of its own started
                runs.pauseRun(subscriptionId, run);
            }
        } catch (SubscriptionNotRunningException alreadyPaused) {
            // The reopened run reported the loss and the wrapped model paused it already
        } catch (RuntimeException | Error e) {
            pauseFailure = e;
        }
        RecordedLoss historyLost = found.historyLost();
        RuntimeException refusal = HistoryLossMessages.resumeRefused(subscriptionId, historyLost.lostFrom(), historyLost.liveStart());
        if (pauseFailure != null) {
            refusal.addSuppressed(pauseFailure);
        }
        throw refusal;
    }

    // Pauses a model that names no run by the id, unless a subscription a cancel and a subscribe made under the id since
    // the loss was read on lossRoute could be the one paused. lossRoute counted the pause in correctivePausesUnderWay
    // with that read, and every other route counts it here under its lock of the id, so from then on own(..) refuses a
    // subscribe of the id on every route until the pause returned. A route with a live record of the id at its count
    // holds such a subscription, as one made on that route before the count, and the wrapped model is then not paused.
    private void pauseByIdUnlessReplaced(String subscriptionId, List<CountedResume> counted, NamedCatchupSupport lossRoute) {
        List<NamedCatchupSupport> countedIn = new ArrayList<>(List.of(lossRoute));
        try {
            for (CountedResume resume : counted) {
                NamedCatchupSupport route = resume.route();
                if (countedIn.contains(route)) {
                    continue;
                }
                boolean replaced = route.underIdLock(subscriptionId, () -> {
                    route.correctivePausesUnderWay.merge(subscriptionId, 1, Integer::sum);
                    Owned current = route.owned.get(subscriptionId);
                    return current != null && !current.cancelled;
                });
                countedIn.add(route);
                if (replaced) {
                    return;
                }
            }
            requireNonNull(named).pauseSubscription(subscriptionId);
        } finally {
            countedIn.forEach(route -> route.correctivePauseEnded(subscriptionId));
        }
    }

    // Ends one corrective pause of subscriptionId in correctivePausesUnderWay
    private void correctivePauseEnded(String subscriptionId) {
        correctivePausesUnderWay.computeIfPresent(subscriptionId, (id, pauses) -> pauses == 1 ? null : pauses - 1);
    }

    // Called under the per-id lock. The loss of record with the run the wrapped model started last, or null when record
    // has none, or is no longer the id's record or is cancelled, as one a cancel ended
    private @Nullable LossOfRun lossOfCountedRecordHoldingIdLock(String subscriptionId, Owned record) {
        RecordedLoss historyLost = record.historyLost;
        if (historyLost == null || record.cancelled || owned.get(subscriptionId) != record) {
            return null;
        }
        return new LossOfRun(historyLost, runs == null ? null : runs.latestRun(subscriptionId));
    }

    // A loss a resume reads once it returned, with the run of the wrapped model the corrective pause is for
    private record LossOfRun(RecordedLoss historyLost, @Nullable NativeRun run) {
    }

    // The replay a resume runs, with the launch it runs once the lock of the id is released. A resume that goes to the
    // wrapped model runs no replay, and is counted in resumesUnderWay until it returned. It cleared the pause asked for
    // while a takeover of record was proposed, with the change cleared, or NOT_PENDING when none was asked for.
    private record Resumed(@Nullable CatchupState state, @Nullable Object launched, @Nullable Owned record, long pauseAskedCleared) {
        Resumed(@Nullable CatchupState state, @Nullable Object launched) {
            this(state, launched, null, PendingPause.NOT_PENDING);
        }

        // A resume the wrapped model threw on asked for nothing, so the pause it cleared holds again unless a pause or
        // a resume changed it since
        void restorePauseAsked(String subscriptionId, NamedCatchupSupport support) {
            Owned asked = record;
            if (asked != null && pauseAskedCleared != PendingPause.NOT_PENDING) {
                support.underIdLock(subscriptionId, () -> {
                    asked.pauseAsked.restore(pauseAskedCleared);
                    return null;
                });
            }
        }
    }

    // Called under the lock of the id. The replay a resume runs, or none when the resume goes to the wrapped model. A
    // replay in flight that hasn't handed over is resumed, or refuses the resume when it isn't paused. The wrapped model
    // can hold paused, with no takeover in flight, a subscription whose loss of the live start this model answered by
    // taking it over, for instance after the takeover replay failed or a cancel of the takeover was refused. Resuming
    // the wrapped model would open the subscription where it lost the history, so the takeover is registered instead,
    // and runs unless this model is stopped or shut down meanwhile.
    private Resumed resumeHoldingIdLock(String subscriptionId, @Nullable Owned registration) {
        // First, so a resume refused here changes nothing of a replacement
        if (registrationOf(subscriptionId) != registration) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        // Again under the lock, since a replay that loses its live start records the loss under it, and a resume that
        // read no loss before it took the lock would otherwise get the handle of the failed start
        refuseIfHistoryLost(subscriptionId);
        // Before the replay in flight is read, since applying a proposed takeover registers one
        resolveProposedTakeOverForResume(subscriptionId);
        CatchupState state = catchingUp.get(subscriptionId);
        if (state != null) {
            synchronized (state) {
                requireNotShutdown(() -> shutDownRefusal("resume", subscriptionId));
                if (!state.handedOver.get()) {
                    // Refused before the pause is touched, so a refused resume changes nothing, and a start under way
                    // still finds the pause it holds unchanged. An accepted resume changes it, and that start then doesn't clear it.
                    if (!state.parked.get() && !state.pendingPause.get()) {
                        throw new SubscriptionAlreadyRunningException(subscriptionId);
                    }
                    state.pendingPause.set(false);
                    // Launches nothing while this model is stopped. The replay is parked then, as a stop right after this
                    // resume would park it.
                    return new Resumed(state, launch(state, state.parked.get()));
                }
            }
        }
        HandedOver made = handedOver.get(subscriptionId);
        if (made != null && made.takeOverAsked().get() && requireNonNull(named).isPaused(subscriptionId)) {
            CatchupState taking = registerTakeOver(subscriptionId, made);
            if (taking != null) {
                synchronized (taking) {
                    return new Resumed(taking, launch(taking, false));
                }
            }
        }
        // Read after the handover. A shutdown sets the flag before it clears the handovers, and a cancel counts itself
        // under way before it removes the handover, so a resume that found the handover of a lost live start gone is
        // refused here instead of resuming the wrapped model where it lost the history. A resume of an id a cancel is
        // under way for is refused as one of a cancelled subscription.
        requireNotShutdown(() -> shutDownRefusal("resume", subscriptionId));
        if (cancelsUnderWay.containsKey(subscriptionId)) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        // Until resumeEnded, so a loss reported meanwhile waits to see whether this resume replaced the run, and own(..)
        // puts no new record, which the wrapped resume by id would reach
        resumesUnderWay.merge(subscriptionId, 1, Integer::sum);
        waitForResume(subscriptionId);
        // Before the wrapped model reopens the run, whose report of the loss applies its takeover at once when the
        // model names no run
        Owned record = owned.get(subscriptionId);
        return new Resumed(null, null, record, record == null ? PendingPause.NOT_PENDING : record.pauseAsked.clear());
    }

    Mono<Void> cancelSubscription(String subscriptionId) {
        Cancelled cancel = underIdLock(subscriptionId, () -> cancelHoldingIdLock(subscriptionId));
        // The rest runs the caller's code, so it runs with no lock held. A subscribe of the id is refused until the
        // wrapped model has cancelled, so that cancel can't reach a subscription made since.
        Runnable cancelUnderWayEnds = cancelUnderWayEnds(subscriptionId);
        try {
            if (cancel.replaying() != null) {
                cancel.replaying().dispose();
            }
            if (cancel.failsTheStartOf() != null) {
                // Waiters are failed rather than completed, since completing would claim the subscription started
                // and doing nothing would hang them. The blocking twin answers false, which a Mono<Void> has no
                // room for. The wrapped model is still asked to cancel below, since it can hold what an earlier
                // process stored for this id even though this process never handed the id over.
                failStart(cancel.failsTheStartOf(), subscriptionId, new IllegalStateException("Subscription " + subscriptionId + " was cancelled before it started."));
            }
        } catch (RuntimeException | Error e) {
            cancelThrew(subscriptionId, cancel, cancelUnderWayEnds, e);
            throw e;
        }
        // A cold-only composition runs nothing by name and stores nothing by id, so there is nothing to stop or delete
        if (!managesNamedSubscriptions()) {
            cancelUnderWayEnds.run();
            cancelEnded(subscriptionId, cancel.record());
            return Mono.empty();
        }
        return cancelInWrappedModel(subscriptionId, cancel, cancelUnderWayEnds);
    }

    private Mono<Void> cancelInWrappedModel(String subscriptionId, Cancelled cancel, Runnable cancelUnderWayEnds) {
        Mono<Void> cancelled;
        try {
            // Ended before a subscriber of the cancel is told it completed, so a subscribe of the id from there goes
            // through. The handover is put back before that too, so a resume from there replays again.
            AtomicReference<@Nullable Throwable> refusal = new AtomicReference<>();
            cancelled = requireNonNull(named).cancelSubscription(subscriptionId).doOnError(failure -> {
                refusal.set(failure);
                putBackTheHandover(subscriptionId, cancel, failure);
            }).doOnTerminate(cancelUnderWayEnds).doFinally(signal -> {
                cancelUnderWayEnds.run();
                if (signal == SignalType.ON_ERROR) {
                    cancelRefused(subscriptionId, cancel.record(), cancel.runsInWrappedModel(), refusal.get());
                } else {
                    cancelEnded(subscriptionId, cancel.record());
                }
            }).cache();
        } catch (RuntimeException | Error e) {
            cancelThrew(subscriptionId, cancel, cancelUnderWayEnds, e);
            throw e;
        }
        // Subscribed here and cached, so ownership is forgotten even when nothing subscribes to what this returns,
        // and a wrapped cancel that does nothing until subscribed is not run twice
        cancelled.subscribe(unused -> {
        }, throwable -> log.warn("Could not cancel subscription {} in the wrapped model {}. That model may still hold the subscription.",
                subscriptionId, requireNonNull(named).getClass().getName(), throwable));
        return cancelled;
    }

    // A cancel that threw, or whose Mono from the wrapped model failed, puts back the handover it removed, while the
    // record it read still owns the id and the wrapped model still holds the id or can't tell, so a resume, or a loss
    // of that live start reported again, replays again instead of resuming the wrapped model where it lost the history.
    // Called before the cancel ends, so a resume after it finds the handover. Opens the gate that a takeover the cancel
    // stopped closed, since no handover of that takeover opens it now.
    private void putBackTheHandover(String subscriptionId, Cancelled cancel, Throwable failure) {
        HandedOver handover = cancel.handover();
        Owned record = cancel.record();
        if (handover != null && record != null) {
            underIdLock(subscriptionId, () -> {
                if (!shutdown && !record.cancelled && owned.get(subscriptionId) == record && handover.replay().owned() == record && holdsOrCannotTell(subscriptionId, failure)) {
                    handedOver.putIfAbsent(subscriptionId, handover);
                }
                return null;
            });
        }
        CatchupState stopped = cancel.failsTheStartOf();
        if (stopped != null && stopped.takesOver != null) {
            stopped.takesOver.replay().live().open(stopped);
        }
    }

    // A cancel that threw. The cancel ends, and its record is settled, even when putting the handover back throws. A
    // RuntimeException from putting it back is added to failure, so the caller still throws what the cancel threw. An
    // Error from putting it back is thrown instead, with failure added to it.
    private void cancelThrew(String subscriptionId, Cancelled cancel, Runnable cancelUnderWayEnds, Throwable failure) {
        try {
            putBackTheHandover(subscriptionId, cancel, failure);
        } catch (RuntimeException e) {
            if (e != failure) {
                failure.addSuppressed(e);
            }
        } catch (Error e) {
            if (e != failure) {
                e.addSuppressed(failure);
            }
            throw e;
        } finally {
            cancelUnderWayEnds.run();
            cancelRefused(subscriptionId, cancel.record(), cancel.runsInWrappedModel(), failure);
        }
    }

    // What a cancel took under the per-id lock, for the work it does once that lock is released. failsTheStartOf is the
    // state whose waiters it fails, since the subscription never handed over, or null. handover is the handover it
    // removed, or null.
    private record Cancelled(@Nullable Owned record, @Nullable Disposable replaying, @Nullable CatchupState failsTheStartOf, @Nullable HandedOver handover) {
        // False for a replay this cancel stopped before it handed over, unless it takes over a subscription the wrapped
        // model holds paused
        boolean runsInWrappedModel() {
            return failsTheStartOf == null || failsTheStartOf.takesOver != null;
        }
    }

    private Cancelled cancelHoldingIdLock(String subscriptionId) {
        // Before the handover is removed, so a resume that finds no handover sees this cancel under way and is refused
        cancelsUnderWay.merge(subscriptionId, 1, Integer::sum);
        // A loss reported after this removal finds no handover of this subscription to take over, unless a handover in
        // flight puts its record before the removal below. registerTakeOver checks the handover under this lock.
        HandedOver removed = handedOver.remove(subscriptionId);
        // Forgotten only once the wrapped model has cancelled, so a loss it reports meanwhile still pauses the
        // subscription rather than letting the wrapped model restart it from now
        Owned record = owned.get(subscriptionId);
        if (record != null && record.subscribing && !record.cancelled) {
            record.cancelled = true;
            leftovers.computeIfAbsent(subscriptionId, id -> new Leftovers(record)).underWay++;
        }
        CatchupState state = catchingUp.remove(subscriptionId);
        Disposable replaying = null;
        boolean failsStart = false;
        if (state != null) {
            // A handover either went first, and the wrapped model's cancel cancels what it subscribed, or it finds the
            // state cancelled and hands nothing over
            synchronized (state) {
                state.cancelled.set(true);
                replaying = state.replaying.get();
                failsStart = !state.handedOver.get();
            }
        }
        // A handover that held the state monitor between the removal at the top and the block above put its record then
        HandedOver putMeanwhile = handedOver.remove(subscriptionId);
        return new Cancelled(record, replaying, failsStart ? state : null, putMeanwhile != null ? putMeanwhile : removed);
    }

    // Ends one cancel of subscriptionId in cancelsUnderWay, however often it runs
    private Runnable cancelUnderWayEnds(String subscriptionId) {
        AtomicBoolean ended = new AtomicBoolean();
        return () -> {
            if (ended.compareAndSet(false, true)) {
                cancelsUnderWay.computeIfPresent(subscriptionId, (id, cancels) -> cancels == 1 ? null : cancels - 1);
            }
        };
    }

    // Removes the record the cancel read, unless a subscribe of it was under way, so a subscribe of the id after the
    // cancel keeps its own. A record whose subscribe was under way stays, marked, and settleHoldingIdLock forgets it.
    private void cancelEnded(String subscriptionId, @Nullable Owned record) {
        settle(subscriptionId, null, () -> {
            if (record != null && !record.cancelled) {
                owned.remove(subscriptionId, record);
            }
        });
    }

    void shutdown() {
        // Before the ids are read below, which the second check in subscribeWithCatchup depends on.
        beginShutdown();
        catchupListeners.clear();
        handedOver.clear();
        if (historyLossReporting != null) {
            historyLossReporting.removeHistoryLossListener(historyLossListener);
        }
        if (readGates != null) {
            readGates.removeReadGate(readGate);
        }
        owned.clear();
        leftovers.clear();
        new ArrayList<>(catchingUp.keySet()).forEach(subscriptionId -> {
            CatchupState state = catchingUp.remove(subscriptionId);
            if (state != null) {
                Disposable replaying;
                boolean failsStart;
                synchronized (state) {
                    state.cancelled.set(true);
                    replaying = state.replaying.get();
                    failsStart = !state.handedOver.get();
                }
                // Outside the monitor, since both run the caller's code
                if (replaying != null) {
                    replaying.dispose();
                }
                // Disposing the replay runs none of its callbacks, so without this waitUntilStarted() never completes.
                if (failsStart) {
                    failStart(state, subscriptionId, new SubscriptionModelShutdownException());
                }
            }
        });
        // Safe no-op on a cold-only composition: a Spring context close (destroyMethod = "shutdown") must not throw.
        if (!managesNamedSubscriptions()) {
            return;
        }
        named.shutdown();
    }

    // Refuses every later start, and waits for a start under way to return from the wrapped model. Called by
    // ReactorCatchupSubscriptionModel on each inner model before it shuts any of them down, since they share one
    // wrapped model.
    void beginShutdown() {
        synchronized (startLock) {
            shutdown = true;
        }
    }

    private static final class CatchupState {
        // The handover whose live start the wrapped model lost, for a replay that takes it over, which resumes the
        // subscription the wrapped model holds paused instead of subscribing it
        final @Nullable HandedOver takesOver;
        final AtomicReference<@Nullable Disposable> replaying = new AtomicReference<>();
        final PendingPause pendingPause = new PendingPause();
        // Set while the replay waits for start(true) or a resume, because stop() interrupted it or it was made while
        // the model was stopped. Such a subscription is paused.
        final AtomicBoolean parked = new AtomicBoolean(false);
        final AtomicBoolean cancelled = new AtomicBoolean(false);
        final AtomicBoolean handedOver = new AtomicBoolean(false);
        // Replaced once a resume or a start(true) runs a replay again that was held because the wrapped model lost its live
        // start, since that hold failed the one before
        volatile Sinks.Empty<Void> started = Sinks.empty();
        // The latest takeover of the live start this replay handed over, see outcome(..). follow(..) takes no state
        // monitor, since it runs while the map of replays in flight is updated
        private final Sinks.Many<CatchupState> takeovers = Sinks.many().replay().latest();
        private volatile boolean takenOver;

        // Called before the takeover is in catchingUp, so its start is still pending and no waiter's code runs here.
        // takenOver is set before the emit, so a waiter that drops the result of own already finds the takeover
        void follow(CatchupState takeover) {
            synchronized (takeovers) {
                takenOver = true;
                takeovers.tryEmitNext(takeover);
            }
        }

        // What a handle of this replay answers. It answers own, the start the handle was made with, until a takeover
        // replays again after the wrapped model lost the live start, and from then on the start of that replay, or of
        // the takeover that in turn replaces it. So a wait under way moves to the takeover's replay
        Mono<Void> outcome(Mono<Void> own) {
            return Mono.defer(() -> {
                Flux<Signal<Void>> later = takeovers.asFlux().switchMap(takeover -> takeover.outcome(takeover.started.asMono()).materialize());
                // own answers only if no takeover is registered when its result arrives, since own can have completed
                // before the loss
                Mono<Signal<Void>> ownUnlessTakenOver = own.materialize().filter(signal -> !takenOver);
                return Flux.merge(ownUnlessTakenOver, later)
                        .next()
                        .flatMap(signal -> signal.isOnError() ? Mono.<Void>error(requireNonNull(signal.getThrowable())) : Mono.<Void>empty());
            });
        }
        // Set under the state monitor while the replay is held because the wrapped model lost the live start it would go
        // live from. resumeSkipsEvents says the replay started after the beginning, so it never runs again.
        volatile boolean heldForLostLiveStart;
        volatile boolean resumeSkipsEvents;
        // The episode each launch announces. A stop parks this state and a resume runs its launcher again, reading
        // the history from the beginning, which is a different catch-up and gets a value of its own.
        final AtomicReference<Object> episode = new AtomicReference<>(new Object());
        // Runs the replay, and runs it again. Assigned once, in subscribeWithCatchup or registerTakeOver, before the
        // state is published. Run only with a launch that launch(..) named, once the state monitor is released.
        volatile Consumer<Object> launcher = launched -> {
        };
        // Written under the state monitor. Set until nextLaunch names the first launch. Volatile, since start(true)
        // reads it without the monitor to pick the states it claims before its wakes, and pauseTakeOver to tell whether
        // it needs the monitor.
        volatile boolean launchPending = true;

        CatchupState(@Nullable HandedOver takesOver) {
            this.takesOver = takesOver;
        }
    }

    // Holds the events the live action is given while closed, and runs them once opened. A held event's
    // Mono runs none of the caller's code until then, so a pause of the wrapped model that cancels it cancels nothing
    // the caller wrote. Closed while any state that closed it holds it, so a handover can't open the gate a takeover
    // of its subscription closed.
    private static final class LiveGate {
        private final Set<CatchupState> holders = new HashSet<>();
        private volatile Sinks.@Nullable Empty<Void> closed;

        void close(CatchupState holder) {
            synchronized (holders) {
                holders.add(holder);
                if (closed == null) {
                    closed = Sinks.empty();
                }
            }
        }

        // Emits once the monitor is released, since an opened gate runs the caller's action for each event it held
        void open(CatchupState holder) {
            Sinks.Empty<Void> opened;
            synchronized (holders) {
                if (!holders.remove(holder) || !holders.isEmpty()) {
                    return;
                }
                opened = closed;
                closed = null;
            }
            if (opened != null) {
                opened.tryEmitEmpty();
            }
        }

        Mono<Void> apply(Supplier<Mono<Void>> action) {
            Sinks.Empty<Void> gate = closed;
            return gate == null ? Mono.defer(action) : gate.asMono().then(Mono.defer(action));
        }
    }

    /**
     * Holds a replay paused once the wrapped model lost the live start it would go live from, instead of ending it, so the
     * subscription neither runs nor disappears without a trace. When the replay started after the beginning, a replay
     * again from its origin with a live start read now would skip events, so the loss is recorded in the subscription's
     * record, and a resume refuses with {@link CatchupCannotResumeException} until the subscription is cancelled. A
     * replay that started at the beginning skips nothing when it runs again, so a resume or a {@code start(true)} runs it
     * again. A takeover replay leaves the subscription the wrapped model holds paused as it is, and only records the
     * loss. Returns false, so the failure takes the path of any other failure, when the replay is no longer the one in
     * flight for the id, a later launch of it runs since, it was cancelled or handed over, or this model shut down.
     */
    private boolean holdForLostLiveStart(Replay replay, CatchupState state, Object launched, @Nullable HandedOver takenOver, Throwable failure) {
        String subscriptionId = replay.subscriptionId();
        Checkpoint lost = HistoryLossMessages.lostFromWhereAResumeSkipsEvents(failure);
        if (takenOver != null) {
            if (lost != null) {
                // Only while this takeover is still the one in flight for the handover it took over, so a late failure of
                // a cancelled or replaced takeover doesn't refuse the resume of a subscription a newer run took over
                underIdLock(subscriptionId, () -> {
                    synchronized (state) {
                        if (!shutdown && !state.cancelled.get() && state.episode.get() == launched && catchingUp.get(subscriptionId) == state && handedOver.get(subscriptionId) == takenOver) {
                            replay.owned().historyLost = new RecordedLoss(lost, true);
                        }
                    }
                    return null;
                });
            }
            return false;
        }
        // Read under the monitor, since a resume or a start(true) after the hold gives the state a sink of its own
        AtomicReference<Sinks.@Nullable Empty<Void>> failing = new AtomicReference<>();
        boolean held = underIdLock(subscriptionId, () -> {
            synchronized (state) {
                if (shutdown || state.cancelled.get() || state.handedOver.get() || state.episode.get() != launched || catchingUp.get(subscriptionId) != state) {
                    return false;
                }
                failing.set(state.started);
                state.pendingPause.set(false);
                state.parked.set(true);
                state.heldForLostLiveStart = true;
                state.resumeSkipsEvents = lost != null;
                if (lost != null) {
                    replay.owned().historyLost = new RecordedLoss(lost, true);
                }
                return true;
            }
        });
        if (!held) {
            return false;
        }
        if (lost != null) {
            String at = lost.asString();
            log.error(HistoryLossMessages.LIVE_START_LOST_LOG, subscriptionId, at, at, failure);
        } else {
            log.error("The catch-up replay for subscription {} failed, so the subscription is held paused, and resuming it or start(true) on this model replays again from the beginning.", subscriptionId, failure);
        }
        failStart(requireNonNull(failing.get()), subscriptionId, failure);
        return true;
    }

    // A waiter whose error handler throws would otherwise abort the cancel or shutdown that fails it
    private static void failStart(CatchupState state, String subscriptionId, Throwable failure) {
        failStart(state.started, subscriptionId, failure);
    }

    private static void failStart(Sinks.Empty<Void> started, String subscriptionId, Throwable failure) {
        try {
            started.tryEmitError(failure);
        } catch (RuntimeException e) {
            log.error("A waiter for subscription {} to start threw when told it failed with {}.", subscriptionId, failure.toString(), e);
        }
    }

    // liveStart says lostFrom is the live start a replay would go live from, which the last event delivered is at or before
    private record RecordedLoss(Checkpoint lostFrom, boolean liveStart) {
    }

    // A subscription this model made by name
    private static final class Owned {
        // The position the wrapped model lost the history from, recorded only where a resume would skip events, which is
        // when no replay could take the loss over, or when a replay that started above position 0 lost its live start. A resume
        // then refuses with CatchupCannotResumeException until the subscription is cancelled
        volatile @Nullable RecordedLoss historyLost;
        // Set while the wrapped subscribe(..) of a straight-to-live subscribe runs, changed under the per-id lock
        volatile boolean subscribing;
        // A cancel came while that subscribe ran, set under the per-id lock
        volatile boolean cancelled;
        // The takeover a report of a lost live start proposed and nothing has committed or dropped yet, changed under
        // the per-id lock
        @Nullable ProposedTakeOver proposedTakeOver;
        // A pause the wrapped model refused because it held the subscription paused for a proposed takeover, which holds
        // the takeover replay paused once a proposal is applied. Kept on the record rather than on the proposal, since a
        // start(true) that reopened the run and then threw resumed nothing, and the proposal the new run reports holds
        // it then. Cleared by a resume and by a start(true) that returned, changed under the per-id lock.
        final PendingPause pauseAsked = new PendingPause();
    }

    // A takeover of the live start made lost, proposed by a report from run. heldPaused is whether the wrapped model
    // held the subscription paused when the loss was reported. Changed under the per-id lock: applied once it marked
    // the takeover asked for and registered what launches, waitsForReopen while a reopen that can replace run is under
    // way, and commitWaits once what the wrapped model runs once it paused run came meanwhile. A pause asked for while
    // it waited is kept on the record, see Owned.pauseAsked.
    private static final class ProposedTakeOver {
        final HandedOver made;
        final NativeRun run;
        final boolean heldPaused;
        boolean applied;
        boolean waitsForReopen;
        boolean commitWaits;
        @Nullable CatchupState launches;

        ProposedTakeOver(HandedOver made, NativeRun run, boolean heldPaused) {
            this.made = made;
            this.run = run;
            this.heldPaused = heldPaused;
        }
    }

    // The cancelled subscribes of an id whose wrapped subscribe(..) can have taken the id after their cancel, changed
    // under the per-id lock. underWay counts those still in the wrapped subscribe(..). standIn is the first of them,
    // the record of the id while one is under way or the wrapped model cancels what they left, and no other record owns
    // the id. A wrapped model that this model calls through CancellableRegistration registers nothing for a subscribe
    // cancelled first, so the second cancel finds nothing there to end.
    private static final class Leftovers {
        final Owned standIn;
        int underWay;

        Leftovers(Owned standIn) {
            this.standIn = standIn;
        }
    }

    private static final class IdLock {
        final ReentrantLock lock = new ReentrantLock();
        // Threads holding or waiting for the lock, changed only inside the idLocks map operations
        int users;
    }

    private record NamedCatchupSubscription(String id, Mono<Void> started) implements Subscription {
        @Override
        public Mono<Void> waitUntilStarted() {
            return started;
        }
    }
}
