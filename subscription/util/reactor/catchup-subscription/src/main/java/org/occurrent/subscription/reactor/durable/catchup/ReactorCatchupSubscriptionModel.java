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
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.QuietPositionReportingSubscriptions;
import org.occurrent.subscription.api.reactor.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import org.occurrent.subscription.api.reactor.SubscriptionModelCapability;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.GoverningCheckpoint;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;

/**
 * The general reactive catch-up entry point. It routes each subscription to stream or DCB replay by the subscription
 * filter and start position, dispatching over {@link ReactorStreamCatchupSubscriptionModel} (stream catch-up) and
 * {@code ReactorDcbCatchupSubscriptionModel} (DCB catch-up), so a single model serves an application that uses streams,
 * DCB, or both. Mirrors the routing of the blocking {@code CatchupSubscriptionModel}. A stream-only store that wants to
 * avoid the DCB dependency can use {@link ReactorStreamCatchupSubscriptionModel} directly as the DCB-free variant.
 * <p>
 * A dual-mode model refuses a subscription that has no filter and starts at a position checkpoint, with an {@link IllegalArgumentException} thrown from {@code subscribe} rather than signalled through a {@code Flux}, since the position could belong to stream events or to DCB events. Pass a {@link StreamSubscriptionFilter}, a {@link DcbSubscriptionFilter}, or an {@link AgnosticSubscriptionFilter} for both. A start at a time, at the beginning of time, or at the marked time form of a checkpoint needs no filter.
 * <p>
 * It also implements the reactor {@link SubscriptionModel} (issues #547 and #550): a named subscription is routed the
 * same way and handled by the routed inner model, which replays and then hands the live half to the wrapped model's
 * own named {@code subscribe(..)}, so retry and synchronous filter refusal are inherited. A durable model wrapping
 * this one therefore delegates to it rather than driving the cold primitive itself. The life cycle forwards to the
 * wrapped model, so give each composition its own wrapped model rather than sharing one.
 * <p>
 * A subscription routed through this model reports <em>this</em> class to a caller's {@link StartAt#dynamic(Function)},
 * on both the cold and the named path, so a start position that branches on the subscription model type matches the
 * type the caller holds rather than the mode-specific model that happens to run the catch-up.
 * <p>
 * A named subscription runs one call of its action at a time, whichever route runs it. A {@code stop()}, a pause, a
 * cancel or a shutdown doesn't cancel a call that has started. The replay that a {@code start(true)} or a
 * {@code resumeSubscription(id)} runs again, a live delivery and a subscribe of the same id on any route wait for that
 * call to end, while those life-cycle calls return at once. So an action must end without waiting for its own
 * subscription to start again. An action that never ends holds up the next call for its id, and no other subscription.
 */
@NullMarked
public class ReactorCatchupSubscriptionModel implements CheckpointAwareSubscriptionModel, SubscriptionModel, ReplayAwareSubscriptions {

    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(ReactorCatchupSubscriptionModel.class);

    private final CheckpointAwareSubscriptionModel subscriptionModel;
    private final @Nullable ReactorStreamCatchupSubscriptionModel streamCatchupSubscriptionModel;
    private final @Nullable ReactorDcbCatchupSubscriptionModel dcbCatchupSubscriptionModel;
    // The capability-agnostic position catch-up: the same position catch-up as the stream model but with no capability
    // scope, so it replays and delivers events of every capability, filtered only by the caller's plain Filter. Present
    // whenever a PositionOrderedReader is wired (stream-only and dual-mode). Null in the DCB-only configuration, where
    // an AgnosticSubscriptionFilter routes to the DCB model instead (a DCB-only store has only DCB events).
    private final @Nullable ReactorStreamCatchupSubscriptionModel agnosticCatchupSubscriptionModel;

    /**
     * Create a stream-only instance. Every subscription routes to the stream catch-up model.
     */
    public ReactorCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, PositionOrderedReader positionOrderedReader, @Nullable Filter defaultFilter) {
        this(subscriptionModel, positionOrderedReader, defaultFilter, ReactorStreamCatchupSubscriptionModel.DEFAULT_POSITION_WINDOW_SIZE, ReactorStreamCatchupSubscriptionModel.DEFAULT_HANDOVER_CACHE_SIZE);
    }

    public ReactorCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, PositionOrderedReader positionOrderedReader, @Nullable Filter defaultFilter, long windowSize, int handoverCacheSize) {
        this.subscriptionModel = requireNonNull(subscriptionModel, CheckpointAwareSubscriptionModel.class.getSimpleName() + " cannot be null");
        ActionSlots actionSlots = new ActionSlots();
        this.streamCatchupSubscriptionModel = new ReactorStreamCatchupSubscriptionModel(subscriptionModel, positionOrderedReader, defaultFilter, windowSize, handoverCacheSize, ReactorStreamCatchupSubscriptionModel.STREAM_CAPABILITY_FILTER, ReactorCatchupSubscriptionModel.class, actionSlots);
        this.dcbCatchupSubscriptionModel = null;
        this.agnosticCatchupSubscriptionModel = new ReactorStreamCatchupSubscriptionModel(subscriptionModel, positionOrderedReader, defaultFilter, windowSize, handoverCacheSize, null, ReactorCatchupSubscriptionModel.class, actionSlots);
    }

    /**
     * Create a DCB-only instance. Every subscription routes to the DCB catch-up model.
     */
    public ReactorCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultQuery) {
        this(subscriptionModel, dcbEventStore, defaultQuery, ReactorDcbCatchupSubscriptionModel.DEFAULT_POSITION_WINDOW_SIZE, ReactorDcbCatchupSubscriptionModel.DEFAULT_HANDOVER_CACHE_SIZE);
    }

    public ReactorCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultQuery, long windowSize, int handoverCacheSize) {
        this.subscriptionModel = requireNonNull(subscriptionModel, CheckpointAwareSubscriptionModel.class.getSimpleName() + " cannot be null");
        this.streamCatchupSubscriptionModel = null;
        this.dcbCatchupSubscriptionModel = new ReactorDcbCatchupSubscriptionModel(subscriptionModel, dcbEventStore, defaultQuery, windowSize, handoverCacheSize, ReactorCatchupSubscriptionModel.class);
        this.agnosticCatchupSubscriptionModel = null;
    }

    /**
     * Create a dual-mode instance that catches up both stream subscriptions (by {@code position}, over
     * {@code positionOrderedReader}) and DCB subscriptions (by {@code position}, over {@code dcbEventStore}). Each
     * subscription is routed by its filter and start position, so a single model serves an application that uses
     * both streams and DCB.
     */
    public ReactorCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, PositionOrderedReader positionOrderedReader, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultQuery, @Nullable Filter defaultFilter, long windowSize, int handoverCacheSize) {
        this.subscriptionModel = requireNonNull(subscriptionModel, CheckpointAwareSubscriptionModel.class.getSimpleName() + " cannot be null");
        ActionSlots actionSlots = new ActionSlots();
        this.streamCatchupSubscriptionModel = new ReactorStreamCatchupSubscriptionModel(subscriptionModel, positionOrderedReader, defaultFilter, windowSize, handoverCacheSize, ReactorStreamCatchupSubscriptionModel.STREAM_CAPABILITY_FILTER, ReactorCatchupSubscriptionModel.class, actionSlots);
        this.dcbCatchupSubscriptionModel = new ReactorDcbCatchupSubscriptionModel(subscriptionModel, dcbEventStore, defaultQuery, windowSize, handoverCacheSize, ReactorCatchupSubscriptionModel.class, actionSlots);
        this.agnosticCatchupSubscriptionModel = new ReactorStreamCatchupSubscriptionModel(subscriptionModel, positionOrderedReader, defaultFilter, windowSize, handoverCacheSize, null, ReactorCatchupSubscriptionModel.class, actionSlots);
    }

    public ReactorCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, PositionOrderedReader positionOrderedReader, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultQuery, @Nullable Filter defaultFilter) {
        this(subscriptionModel, positionOrderedReader, dcbEventStore, defaultQuery, defaultFilter, ReactorStreamCatchupSubscriptionModel.DEFAULT_POSITION_WINDOW_SIZE, ReactorStreamCatchupSubscriptionModel.DEFAULT_HANDOVER_CACHE_SIZE);
    }

    @Override
    public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        return route(null, filter, startAt).subscribe(filter, startAt);
    }

    /**
     * Answers {@link QuietPositionReportingSubscriptions} with the capability of the wrapped model, or empty when that
     * model doesn't have it. A {@code ReactorDurableSubscriptionModel} on top of this model then adds its listener to
     * the wrapped model, and only once in dual mode, since the stream and the DCB catch-up both hand their
     * subscriptions over to that same model. The wrapped model learns the id of a subscription only once its replay is
     * done and the subscription is handed over to it, so it reports no quiet position while the history is being
     * replayed. This model answers every other capability itself.
     */
    @Override
    public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
        if (type == QuietPositionReportingSubscriptions.class) {
            return subscriptionModel instanceof SubscriptionModelCapability wrapped ? wrapped.capability(type) : Optional.empty();
        }
        return SubscriptionModel.super.capability(type);
    }

    // Route to the DCB, stream, or capability-agnostic catch-up model. An AgnosticSubscriptionFilter routes to the
    // unscoped agnostic model so both stream and DCB events are delivered; if there is no agnostic model (a DCB-only
    // store) it falls back to the DCB model, whose store has only DCB events anyway.
    private CheckpointAwareSubscriptionModel route(@Nullable String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt) {
        if (filter instanceof AgnosticSubscriptionFilter) {
            return agnosticCatchupSubscriptionModel != null
                    ? agnosticCatchupSubscriptionModel
                    : requireNonNull(dcbCatchupSubscriptionModel);
        }
        return routesToDcb(subscriptionId, filter, startAt)
                ? requireNonNull(dcbCatchupSubscriptionModel)
                : requireNonNull(streamCatchupSubscriptionModel);
    }

    // Route to the DCB path or the stream path. A single-mode model has only one inner model and always routes there.
    // A dual-mode model routes by filter type first, since a global position start is ambiguous. Stream and DCB replay
    // both use a GlobalCheckpoint, so only the filter tells them apart. A null filter with a position start is refused
    // instead of guessed. A null filter with any other start is narrowed by the default query or filter.
    private boolean routesToDcb(@Nullable String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt) {
        if (dcbCatchupSubscriptionModel == null) {
            return false;
        }
        if (streamCatchupSubscriptionModel == null) {
            return true;
        }
        if (filter instanceof DcbSubscriptionFilter) {
            return true;
        }
        if (filter instanceof StreamSubscriptionFilter) {
            return false;
        }
        boolean positionStart = startsAtExplicitDcbPosition(startAt);
        // Without a filter the position could be a stream position or a DCB position, and routing it to DCB would
        // silently drop the stream events after it
        if (positionStart && filter == null) {
            throw new IllegalArgumentException((subscriptionId == null ? "A subscription" : "Subscription '" + subscriptionId + "'")
                    + " has no subscription filter and starts at a position checkpoint, which a model with both a stream and a DCB store cannot route. Pass a "
                    + StreamSubscriptionFilter.class.getSimpleName() + " for stream events, a " + DcbSubscriptionFilter.class.getSimpleName() + " for DCB events, or an "
                    + AgnosticSubscriptionFilter.class.getSimpleName() + " for both.");
        }
        return positionStart;
    }

    private static boolean startsAtExplicitDcbPosition(StartAt startAt) {
        StartAt given = startAt.get(new StartAt.SubscriptionModelContext(ReactorCatchupSubscriptionModel.class));
        // Routed by the position alone, not by the events acknowledged with it, see ADR 192. The routed model decodes
        // them again, for the subscription it runs.
        StartAt resolved = given == null ? null : GoverningCheckpoint.decode(given, "").startAt();
        // The marked form of a time replay starts with the position prefix, and goes to the stream model, which refuses it
        return resolved instanceof StartAtCheckpoint position && CatchupCheckpoints.isPosition(position.checkpoint);
    }

    @Override
    public Mono<Checkpoint> globalCheckpoint() {
        // Both inner models delegate globalCheckpoint() to the same wrapped subscriptionModel, so either
        // one reports the identical position. In dual mode, ask whichever is present; there is no dcb-vs-stream
        // ambiguity here because this is the wrapped live model's position, not a catch-up cursor.
        return dcbCatchupSubscriptionModel != null
                ? dcbCatchupSubscriptionModel.globalCheckpoint()
                : requireNonNull(streamCatchupSubscriptionModel).globalCheckpoint();
    }

    @Override
    public Mono<Checkpoint> globalCheckpointAsOfNow() {
        return dcbCatchupSubscriptionModel != null
                ? dcbCatchupSubscriptionModel.globalCheckpointAsOfNow()
                : requireNonNull(streamCatchupSubscriptionModel).globalCheckpointAsOfNow();
    }

    @Override
    public Mono<Boolean> canResumeFrom(Checkpoint checkpoint) {
        return dcbCatchupSubscriptionModel != null
                ? dcbCatchupSubscriptionModel.canResumeFrom(checkpoint)
                : requireNonNull(streamCatchupSubscriptionModel).canResumeFrom(checkpoint);
    }

    /**
     * The named subscription entry point (issues #547 and #550): routes exactly like the cold
     * {@link #subscribe(SubscriptionFilter, StartAt)} and hands the subscription to the routed inner model, which
     * replays and then delegates the live half to the wrapped model's own named {@code subscribe(..)}. Everything the
     * wrapped model does for a named subscription is therefore inherited, its handler retry and its synchronous
     * refusal of an unsupported filter included.
     */
    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(action, "Action cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        // Before route(..), which can evaluate a dynamic StartAt
        namedSupports().forEach(NamedCatchupSupport::requireNamedAndNotShutdown);
        SubscriptionModel routed = (SubscriptionModel) route(subscriptionId, filter, startAt);
        // Claim the owner slot before subscribing, so a life-cycle call racing the subscribe reaches the model that
        // owns the replay before that model has registered the replay itself; roll the claim back if the subscribe
        // refuses, so the id stays free.
        Route route = new Route(routed);
        Route current = subscriptionOwners.putIfAbsent(subscriptionId, route);
        if (current != null && !replacesAKeptRoute(subscriptionId, current, route)) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        }
        final Subscription subscription;
        try {
            subscription = routed.subscribe(subscriptionId, filter, startAt, action);
        } catch (RuntimeException e) {
            subscriptionOwners.remove(subscriptionId, route);
            throw e;
        }
        // listenForCatchup registers on every inner model, so every one of them takes the listeners, not only the one
        // routed to
        namedSupports().forEach(support -> support.catchupSubscriptionAcceptedBySibling(subscriptionId));
        return subscription;
    }

    // Which inner model a named subscription was routed to, so a per-subscription life-cycle call reaches the model
    // that may still be replaying it. It is also the duplicate-id guard across the inner models, which cannot see each
    // other's replays because an id stays invisible to the wrapped model until the handover.
    private final ConcurrentMap<String, Route> subscriptionOwners = new ConcurrentHashMap<>();

    // One per subscribe, so a cancel that ends forgets only the route it read and never that of a later subscribe
    private static final class Route {
        private final SubscriptionModel owner;
        // Read and written only inside a compute of subscriptionOwners on this route's id
        private int cancelsUnderWay;
        private boolean cancelEnded;
        // Set once a cancel of the id finished and left the route in place, and read outside the map operations too
        private volatile boolean keptByACancel;

        private Route(SubscriptionModel owner) {
            this.owner = owner;
        }
    }

    // Routes a per-subscription life-cycle call. The record above answers for every id this dispatcher created, and a
    // replay still in flight is the one state the wrapped model cannot answer for, so the inner models are asked next.
    // Anything left belongs to the wrapped model, and every inner model forwards there, so one of them gives its answer.
    private SubscriptionModel ownerOf(String subscriptionId) {
        Route route = subscriptionOwners.get(subscriptionId);
        if (route != null) {
            return route.owner;
        }
        SubscriptionModel replaying = innerModelCatchingUp(subscriptionId);
        return replaying != null ? replaying : anyInnerModel();
    }

    /**
     * A subscription lives in exactly one of the inner catch-up models, so asking all of them is the same as asking
     * the one that owns it.
     */
    @Override
    public boolean isCatchingUp(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        return innerModelCatchingUp(subscriptionId) != null;
    }

    /**
     * Registered on every present inner model, since which one ends up running this id is not known until it
     * subscribes. Answers true only when every one of them accepts, so a model that cannot report its boundaries
     * makes the whole registration false and the caller falls back to polling.
     */
    @Override
    public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        boolean all = true;
        if (streamCatchupSubscriptionModel != null) {
            all = streamCatchupSubscriptionModel.listenForCatchup(subscriptionId, listener) && all;
        }
        if (dcbCatchupSubscriptionModel != null) {
            all = dcbCatchupSubscriptionModel.listenForCatchup(subscriptionId, listener) && all;
        }
        if (agnosticCatchupSubscriptionModel != null) {
            all = agnosticCatchupSubscriptionModel.listenForCatchup(subscriptionId, listener) && all;
        }
        return all;
    }

    @Override
    public void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        namedSupports().forEach(support -> support.stopListeningForCatchup(subscriptionId, listener));
    }

    private @Nullable SubscriptionModel innerModelCatchingUp(String subscriptionId) {
        if (streamCatchupSubscriptionModel != null && streamCatchupSubscriptionModel.isCatchingUp(subscriptionId)) {
            return streamCatchupSubscriptionModel;
        }
        if (dcbCatchupSubscriptionModel != null && dcbCatchupSubscriptionModel.isCatchingUp(subscriptionId)) {
            return dcbCatchupSubscriptionModel;
        }
        if (agnosticCatchupSubscriptionModel != null && agnosticCatchupSubscriptionModel.isCatchingUp(subscriptionId)) {
            return agnosticCatchupSubscriptionModel;
        }
        return null;
    }

    // Any inner model, which is not an arbitrary choice for a life-cycle call, since they all forward to the same
    // wrapped model. Going through one of them rather than to that model directly keeps the documented behaviour over
    // a cold-only wrapped model, which has no life cycle to forward to.
    private SubscriptionModel anyInnerModel() {
        return streamCatchupSubscriptionModel != null ? streamCatchupSubscriptionModel : requireNonNull(dcbCatchupSubscriptionModel);
    }

    // The distinct inner models. Model-wide calls go to each, and each forwards to the same wrapped model, whose
    // model-wide life-cycle operations are idempotent, so the repeated forward is harmless while the per-inner replay
    // bookkeeping is what genuinely needs every inner to see the call.
    private Stream<SubscriptionModel> innerModels() {
        return Stream.of(streamCatchupSubscriptionModel, dcbCatchupSubscriptionModel, agnosticCatchupSubscriptionModel)
                .filter(Objects::nonNull)
                .map(SubscriptionModel.class::cast);
    }

    // Calls call on every inner model, and afterAThrow on each inner model after one that threw, since an inner model
    // left out keeps its own stopped state and its parked replays while the wrapped model they share goes on. Throws the
    // first throwable, with each other distinct one suppressed on it. Any throwable, since an inner start rethrows a
    // checked exception its wrapped start threw.
    private void onEveryInnerModel(Consumer<SubscriptionModel> call, Consumer<SubscriptionModel> afterAThrow) {
        Throwable failure = null;
        for (SubscriptionModel inner : innerModels().toList()) {
            try {
                (failure == null ? call : afterAThrow).accept(inner);
            } catch (Throwable e) {
                failure = NamedCatchupSupport.withFailure(failure, e);
            }
        }
        NamedCatchupSupport.rethrow(failure);
    }

    private void onEveryInnerModel(Consumer<SubscriptionModel> call) {
        onEveryInnerModel(call, call);
    }

    // Once the start of a route threw, a later route doesn't start the wrapped model again, which would resume what the
    // caller paused. It counts as started when the wrapped model runs, as the route that threw does. Adds the parked
    // replays every route unparks to launches rather than running them, since a replay can run its reader or action on
    // this thread and block it before a later route has started.
    private void startEveryInnerModel(boolean resumeSubscriptionsAutomatically, List<Runnable> launches) {
        onEveryInnerModel(inner -> namedSupportOf(inner).startDeferringLaunches(resumeSubscriptionsAutomatically, launches),
                inner -> namedSupportOf(inner).startAfterAnEarlierRouteThrew(resumeSubscriptionsAutomatically, launches));
    }

    @Override
    public void stop() {
        onEveryInnerModel(SubscriptionModel::stop);
    }

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        if (!resumeSubscriptionsAutomatically) {
            // A start(false) launches no replay
            startEveryInnerModel(false, new ArrayList<>());
            return;
        }
        // Each route's wrapped start(true) reopens the ids of every route, so every route counts each of them as a start
        // under way, and the end of the last one decides what waited in every route
        List<NamedCatchupSupport> supports = namedSupports().toList();
        supports.forEach(NamedCatchupSupport::startBegins);
        Throwable startFailure = null;
        List<Runnable> routeLaunches = new ArrayList<>();
        try {
            supports.forEach(NamedCatchupSupport::waitForStart);
            startEveryInnerModel(true, routeLaunches);
        } catch (Throwable e) {
            // Any throwable, since an inner start rethrows a checked exception its wrapped start threw
            startFailure = e;
            throw e;
        } finally {
            // Every count is lowered before any route decides. Every route's start released the pauses it held, so each
            // takeover a decision launches goes off this thread as its decision returns and waits for no later route's
            // decision. The parked replays the routes unparked then run on this thread, in route order.
            List<NamedCatchupSupport> ended = new ArrayList<>();
            for (NamedCatchupSupport support : supports) {
                if (support.startEnds()) {
                    ended.add(support);
                }
            }
            Throwable failure = startFailure;
            for (NamedCatchupSupport support : ended) {
                failure = support.decideAfterStart(failure, NamedCatchupSupport::launchOffThisThread);
            }
            failure = NamedCatchupSupport.launchAll(routeLaunches, failure);
            if (startFailure == null) {
                NamedCatchupSupport.rethrow(failure);
            }
        }
    }

    // Not running while any inner model is stopped, since a subscription routed to it would be paused
    @Override
    public boolean isRunning() {
        return !anyInnerModelStopped() && anyInnerModel().isRunning();
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return ownerOf(subscriptionId).isRunning(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        return ownerOf(subscriptionId).isPaused(subscriptionId);
    }

    // Resuming one subscription starts a stopped model without resuming the others, as the life-cycle contract says.
    // Started here rather than by the owner, which would start only its own inner model and keep a subscription routed
    // to another one paused. An inner model that was shut down starts nothing, and the owner refuses the resume. A
    // subscribe of the id on another route can register and hand over after the owner was read, or after a cancel the
    // owner was read before, so the owner has every route answer the resume, and every route counts one that goes to
    // the wrapped model, as each counts a start(true).
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        SubscriptionModel owner = ownerOf(subscriptionId);
        if (anyInnerModelStopped() && owner.isPaused(subscriptionId)) {
            start(false);
        }
        NamedCatchupSupport owning = namedSupportOf(owner);
        List<NamedCatchupSupport> routes = new ArrayList<>(List.of(owning));
        namedSupports().filter(support -> support != owning).forEach(routes::add);
        return owning.resumeSubscription(subscriptionId, routes);
    }

    private boolean anyInnerModelStopped() {
        return namedSupports().anyMatch(NamedCatchupSupport::isStopped);
    }

    private Stream<NamedCatchupSupport> namedSupports() {
        return Stream.of(streamCatchupSubscriptionModel != null ? streamCatchupSubscriptionModel.namedSubscriptions : null,
                        dcbCatchupSubscriptionModel != null ? dcbCatchupSubscriptionModel.namedSubscriptions : null,
                        agnosticCatchupSubscriptionModel != null ? agnosticCatchupSubscriptionModel.namedSubscriptions : null)
                .filter(Objects::nonNull);
    }

    @Override
    public void pauseSubscription(String subscriptionId) {
        ownerOf(subscriptionId).pauseSubscription(subscriptionId);
    }

    /**
     * Passes the cancel to the inner catch-up model that holds the subscription, see
     * {@link ReactorStreamCatchupSubscriptionModel#cancelSubscription(String)}. While a cancel of
     * {@code subscriptionId} through this model is under way, a subscribe of that id through this model throws
     * {@link DuplicateSubscriptionIdException}, and the other calls for that id reach that inner model. A cancel is
     * under way until it completes, throws or fails, also when nothing subscribes to the {@code Mono}. After that, a
     * subscribe of the id throws {@link DuplicateSubscriptionIdException} until that inner model has no replay of the
     * subscription in flight, no subscribe of it that can still take the id in the wrapped model and no other cancel of
     * it under way, and the wrapped model no longer holds the subscription. It throws what that inner model throws when
     * asked whether all of that is gone.
     */
    @Override
    public Mono<Void> cancelSubscription(String subscriptionId) {
        Route route = subscriptionOwners.computeIfPresent(subscriptionId, (id, current) -> {
            current.cancelsUnderWay++;
            return current;
        });
        if (route == null) {
            return ownerOf(subscriptionId).cancelSubscription(subscriptionId);
        }
        Mono<Void> cancelled;
        try {
            cancelled = route.owner.cancelSubscription(subscriptionId);
        } catch (RuntimeException | Error e) {
            cancelEnds(subscriptionId, route, e);
            throw e;
        }
        Mono<Void> ended = cancelled.doOnSuccess(unused -> cancelEnds(subscriptionId, route, null)).doOnError(failure -> cancelEnds(subscriptionId, route, failure)).cache();
        // Subscribed here so the route is forgotten even when nothing subscribes to what this returns. The owner logs
        // a cancel that fails.
        ended.subscribe(unused -> {
        }, failure -> {
        });
        return ended;
    }

    private static NamedCatchupSupport namedSupportOf(SubscriptionModel innerModel) {
        return innerModel instanceof ReactorDcbCatchupSubscriptionModel dcb ? dcb.namedSubscriptions : ((ReactorStreamCatchupSubscriptionModel) innerModel).namedSubscriptions;
    }

    // Forgets the route once no cancel of it is under way and one of them ended while its owner held nothing of the id.
    // A route whose owner still holds the id is kept, so later calls still reach the owner. The owner is asked outside
    // the map operation, which runs no code of the wrapped model under a lock of the map. An owner that throws when
    // asked keeps the route. What it threw is added to failure, what the cancel failed with, or logged when the cancel
    // completed.
    private void cancelEnds(String subscriptionId, Route route, @Nullable Throwable failure) {
        boolean ownerHolds = true;
        try {
            ownerHolds = namedSupportOf(route.owner).holds(subscriptionId);
        } catch (Throwable e) {
            if (failure == null) {
                log.warn("Could not tell whether the inner model still holds subscription {} once its cancel completed, so a subscribe of the id goes through only once that model can tell it holds nothing.", subscriptionId, e);
            } else if (failure != e) {
                failure.addSuppressed(e);
            }
        } finally {
            finishCancel(subscriptionId, route, !ownerHolds);
        }
    }

    private void finishCancel(String subscriptionId, Route route, boolean ended) {
        subscriptionOwners.computeIfPresent(subscriptionId, (id, current) -> {
            if (current != route) {
                return current;
            }
            current.cancelEnded |= ended;
            current.cancelsUnderWay--;
            if (current.cancelsUnderWay == 0 && current.cancelEnded) {
                return null;
            }
            current.keptByACancel = true;
            return current;
        });
    }

    // Puts route in place of a route a cancel kept, once its owner holds nothing of the id and no cancel of it is under
    // way. The map operation checks again that no cancel started since the owner was asked.
    private boolean replacesAKeptRoute(String subscriptionId, Route kept, Route route) {
        if (!kept.keptByACancel || namedSupportOf(kept.owner).holds(subscriptionId)) {
            return false;
        }
        return subscriptionOwners.compute(subscriptionId, (id, current) -> current == null || current == kept && current.cancelsUnderWay == 0 ? route : current) == route;
    }

    @Override
    public void shutdown() {
        // Every inner model refuses a start before any of them shuts down the wrapped model they share. Before the routes
        // are forgotten too, since a call for an id with no route goes to any inner model, which would pass a resume of a
        // subscription it does not hold to the wrapped model.
        namedSupports().forEach(NamedCatchupSupport::beginShutdown);
        subscriptionOwners.clear();
        onEveryInnerModel(SubscriptionModel::shutdown);
    }
}
