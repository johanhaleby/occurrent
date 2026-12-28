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
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReads;
import org.occurrent.subscription.*;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.GoverningCheckpoint;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;

/**
 * Reactive DCB catch-up: replays the DCB history matching a {@link DcbCriteria} by {@code position}, then hands over to
 * a live subscription, as a single {@link Flux}. It lets a reactive read model rebuild from the beginning of the DCB
 * sequence and then keep up with new events.
 * <p>
 * The handover preserves the central invariant of the blocking catch-up. The live change-stream resume token is captured
 * before the bulk replay, not after, so a DCB event that commits during the replay is still delivered by the live
 * subscription. The replay pages the sequence in {@code position} windows (no count and no time sort, because
 * {@code position} is monotonic and server-assigned), then a reconciliation pass reads the head once more and drains
 * up to that snapshot, delivering events written during the replay in order without letting a continuous write rate
 * keep it from handing over. The handover seam is deduplicated with a bounded cache keyed by each event's id and
 * source together, so a reconciliation event the live subscription also sees is delivered once.
 * <p>
 * Each replayed event has a {@link GlobalCheckpoint} that also holds the live token, the position the replay started
 * from and the head the replay read, or the same in a marked {@link StringBasedCheckpoint} when that position is above
 * zero. A durable model layered on top stores it, and a resume from it replays up to that
 * head and goes live from that same token, so a DCB event whose position was reserved below the stored position but
 * written after the earlier replay read past it is still delivered. When the wrapped model no longer has the history
 * from the stored token, the replay starts over from the position the first attempt started from and redelivers the
 * events in between.
 * <p>
 * If the model cannot report a resume token at all (for example an empty oplog or a restricted cluster), the
 * subscription fails rather than replaying without a handover to live. If the replay runs longer than the change
 * stream history (the MongoDB oplog window), the token leaves that history before the handover. The token is checked
 * again once the replay is done, and one the wrapped model no longer has the history from is not handed over. The
 * replay runs again from the position the first attempt started from, with a token read then, and redelivers the
 * events in between. When the token leaves the history during 4 replays in a row, the subscription fails with an
 * {@code IllegalStateException} instead of replaying a fifth time, so size the oplog for very large rebuilds.
 * <p>
 * This is the DCB path only. Stream time-based catch-up is not provided here, and this model does not persist
 * subscription positions, so layer a durable model on top (for example {@code ReactorDurableSubscriptionModel}) if
 * resume across restarts is needed.
 * <p>
 * It implements {@link CheckpointAwareSubscriptionModel}, so it can sit as a plain (cold) subscription model underneath a
 * durable model or be handed to the reactive DCB subscription DSL. Its generic {@link #subscribe(SubscriptionFilter, StartAt)}
 * only understands a {@link DcbSubscriptionFilter} (or no filter, in which case a default {@link DcbCriteria} supplied to the
 * constructor is used), since catch-up is DCB-specific.
 * <p>
 * A named subscription runs one call of its action at a time. A {@code stop()}, a pause, a cancel or a shutdown doesn't
 * cancel a call that has started. The replay that a {@code start(true)} or a {@code resumeSubscription(id)} runs again,
 * a live delivery and a subscribe of the same id wait for that call to end, while those life-cycle calls return at
 * once. So an action must end without waiting for its own subscription to start again. An action that never ends holds
 * up the next call for its id, and no other subscription.
 */
@NullMarked
class ReactorDcbCatchupSubscriptionModel implements CheckpointAwareSubscriptionModel, SubscriptionModel, ReplayAwareSubscriptions {

    /**
     * Default number of DCB positions read per replay window.
     */
    public static final long DEFAULT_POSITION_WINDOW_SIZE = 1000;
    /**
     * Default ceiling on the number of events kept to dedupe the replay-to-live handover. Only the reconciliation
     * pass fills it, so it grows with what was written during the replay rather than with total history, and it
     * evicts oldest-first past this ceiling. Exceeding it causes extra duplicate deliveries, never loss
     * (at-least-once). Raise it to cut duplicates on a large rebuild, or lower it to cap memory, since each entry
     * holds an event's id and source, not just the id. Well above the previous {@code 1000} so a rebuild under
     * heavy concurrent writes no longer evicts the overlap before live re-delivers it.
     */
    public static final int DEFAULT_HANDOVER_CACHE_SIZE = 100_000;

    private final CheckpointAwareSubscriptionModel subscriptionModel;
    final NamedCatchupSupport namedSubscriptions;
    private final DcbEventStore dcbEventStore;
    // The same object as dcbEventStore. A catch-up reads its live start and every replay read through the scope it opens
    // for each attempt, so the store has to implement the SPI, which a decorator around the store doesn't.
    private final DcbCatchupReads dcbCatchupReads;
    private final @Nullable DcbCriteria defaultCriteria;
    private final long windowSize;
    private final int handoverCacheSize;
    // The class a caller's StartAt.dynamic sees. This model's own class when it is used directly, and the dispatcher's
    // class when ReactorCatchupSubscriptionModel wraps it, so a caller matching on the type it holds keeps working.
    private final Class<?> subscriptionModelContextType;

    /**
     * Creates a catch-up model over {@code subscriptionModel}, which delivers the live events once a replay has handed over.
     * <p>
     * {@code ReactorMongoSubscriptionModel} and {@code ReactorDurableSubscriptionModel} implement the internal
     * {@code ReadGates} and {@code NativeRuns} interfaces. A wrapped model of your own that implements neither still never
     * runs the action of a subscription twice at once for the same id. When a {@code stop()} or a
     * {@code pauseSubscription(id)} cuts a call of the action short, though, the event that call was handling can reach
     * the action again once the call returned. Delivery is at-least-once, so the action must tolerate getting an event
     * twice.
     */
    public ReactorDcbCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore) {
        this(subscriptionModel, dcbEventStore, null, DEFAULT_POSITION_WINDOW_SIZE, DEFAULT_HANDOVER_CACHE_SIZE);
    }

    public ReactorDcbCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, long windowSize, int handoverCacheSize) {
        this(subscriptionModel, dcbEventStore, null, windowSize, handoverCacheSize);
    }

    /**
     * Create a catch-up model with a default {@link DcbCriteria} used by {@link #subscribe(SubscriptionFilter, StartAt)}
     * when it is called without a filter. This mirrors the blocking {@code CatchupSubscriptionModel} constructor that
     * takes a shared {@code DcbCriteria.all()}, so the reactive starter can wire one model that every DCB subscription
     * narrows with its own query in the consumer.
     */
    public ReactorDcbCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultCriteria) {
        this(subscriptionModel, dcbEventStore, defaultCriteria, DEFAULT_POSITION_WINDOW_SIZE, DEFAULT_HANDOVER_CACHE_SIZE);
    }

    public ReactorDcbCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultCriteria, long windowSize, int handoverCacheSize) {
        this(subscriptionModel, dcbEventStore, defaultCriteria, windowSize, handoverCacheSize, ReactorDcbCatchupSubscriptionModel.class);
    }

    /**
     * @param subscriptionModelContextType The class a caller-supplied {@code StartAt.dynamic} sees as
     *                                     {@code SubscriptionModelContext#subscriptionModelType()}. The
     *                                     {@link ReactorCatchupSubscriptionModel} dispatcher passes its own class here
     *                                     so a caller that pattern-matches on the public dispatcher type keeps working
     *                                     regardless of which mode-specific model runs the catch-up. Mirrors the
     *                                     blocking {@code DcbCatchupSubscriptionModel}.
     */
    ReactorDcbCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultCriteria, long windowSize, int handoverCacheSize, Class<?> subscriptionModelContextType) {
        this(subscriptionModel, dcbEventStore, defaultCriteria, windowSize, handoverCacheSize, subscriptionModelContextType, new ActionSlots());
    }

    // actionSlots is shared with the other routes of a ReactorCatchupSubscriptionModel, so an id runs one call of its
    // action at a time whichever route subscribed it
    ReactorDcbCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, @Nullable DcbCriteria defaultCriteria, long windowSize, int handoverCacheSize, Class<?> subscriptionModelContextType, ActionSlots actionSlots) {
        this.subscriptionModel = requireNonNull(subscriptionModel, CheckpointAwareSubscriptionModel.class.getSimpleName() + " cannot be null");
        this.subscriptionModelContextType = requireNonNull(subscriptionModelContextType, "subscriptionModelContextType cannot be null");
        this.namedSubscriptions = new NamedCatchupSupport(subscriptionModel, subscriptionModelContextType, "dcb", actionSlots);
        this.dcbEventStore = requireNonNull(dcbEventStore, DcbEventStore.class.getSimpleName() + " cannot be null");
        this.dcbCatchupReads = CatchupScopes.requireCatchupReads(dcbEventStore, DcbCatchupReads.class);
        this.defaultCriteria = defaultCriteria;
        if (windowSize <= 0) {
            throw new IllegalArgumentException("Window size must be greater than zero");
        }
        if (handoverCacheSize <= 0) {
            throw new IllegalArgumentException("Handover cache size must be greater than zero");
        }
        this.windowSize = windowSize;
        this.handoverCacheSize = handoverCacheSize;
    }

    /**
     * The generic (cold) subscription-model entry point. The {@code filter} must be a {@link DcbSubscriptionFilter}, or
     * {@code null} to use the default {@link DcbCriteria} supplied to the constructor. A {@code startAt} that resolves to a
     * {@code position} replays history from that position and then goes live, anything else goes straight to live.
     * This is how a durable model wrapping this catch-up model, and the reactive DCB subscription DSL, drive it.
     */
    @Override
    public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        final DcbCriteria criteria;
        try {
            criteria = resolveCriteria(filter);
        } catch (IllegalArgumentException e) {
            // The cold primitive reports an unsupported filter through the publisher, per its contract.
            return Flux.error(e);
        }
        return subscribe(criteria, startAt);
    }

    // Resolves the caller's SubscriptionFilter to the DcbCriteria this model replays and delivers, throwing for a
    // filter this model does not understand. The named path throws this synchronously from subscribe(..); the cold
    // primitive converts it to an error publisher.
    private DcbCriteria resolveCriteria(@Nullable SubscriptionFilter filter) {
        if (filter == null) {
            if (defaultCriteria == null) {
                throw new IllegalArgumentException("A " + DcbSubscriptionFilter.class.getSimpleName() + " is required unless a default " + DcbCriteria.class.getSimpleName() + " was supplied to the constructor.");
            }
            return defaultCriteria;
        } else if (filter instanceof DcbSubscriptionFilter dcbSubscriptionFilter) {
            return dcbSubscriptionFilter.criteria();
        }
        throw new UnsupportedSubscriptionFilterException(filter.getClass(), ReactorDcbCatchupSubscriptionModel.class.getSimpleName() + " only supports a " + DcbSubscriptionFilter.class.getSimpleName() + ", but got " + filter.getClass().getName());
    }

    /**
     * The named subscription entry point (issues #547 and #550). An unsupported {@code filter} is refused here,
     * synchronously. A {@code startAt} that resolves to a {@code position} replays history from that position without
     * retrying a failing action, then hands the live half to the wrapped model's own named {@code subscribe(..)}, so
     * live delivery inherits the wrapped model's handler retry. Any other start delegates straight to the wrapped
     * model. Requires the wrapped model to manage named subscriptions itself.
     */
    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(action, "Action cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        namedSubscriptions.requireNamedAndNotShutdown();
        DcbCriteria criteria = resolveCriteria(filter);
        Predicate<CloudEvent> livePredicate = cloudEvent -> DcbCloudEvents.isDcbEvent(cloudEvent) && DcbCloudEvents.matches(cloudEvent, criteria);
        SubscriptionFilter liveFilter = DcbSubscriptionFilter.filter(criteria);

        StartAt resolved = startAt.get(new SubscriptionModelContext(subscriptionModelContextType));
        StartAt given = resolved == null ? startAt : resolved;
        // Decoded before routing, so the position decides the route and not the events acknowledged with it, see ADR 192
        GoverningCheckpoint.Decoded decoded = GoverningCheckpoint.decode(given, subscriptionId);
        if (!(decoded.startAt() instanceof StartAt.StartAtCheckpoint position) || !GlobalCheckpoint.isGlobalCheckpoint(position.checkpoint)) {
            // Handed on as given, so the wrapped model gets the events acknowledged with a live position it was stored at
            return namedSubscriptions.subscribeStraightToLive(subscriptionId, liveFilter, livePredicate, given, action);
        }
        if (CatchupCheckpoints.isMarkedTime(position.checkpoint)) {
            throw PositionCatchupPipeline.startsAtTime(subscriptionId, position.checkpoint);
        }
        CatchupCheckpoints.Position start = PositionCatchupPipeline.positionOf(position.checkpoint);
        return namedSubscriptions.subscribeWithCatchup(subscriptionId, liveFilter, livePredicate, scopes(criteria), windowSize, handoverCacheSize, start, decoded, action);
    }

    // --- The life cycle forwards to the wrapped model, with bookkeeping for subscriptions still replaying.

    @Override
    public void stop() {
        namedSubscriptions.stop();
    }

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        namedSubscriptions.start(resumeSubscriptionsAutomatically);
    }

    @Override
    public boolean isRunning() {
        return namedSubscriptions.isRunning();
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return namedSubscriptions.isRunning(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        return namedSubscriptions.isPaused(subscriptionId);
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        return namedSubscriptions.resumeSubscription(subscriptionId);
    }

    @Override
    public void pauseSubscription(String subscriptionId) {
        namedSubscriptions.pauseSubscription(subscriptionId);
    }

    /**
     * Cancels the subscription, and stops its replay when it hasn't handed over to the wrapped model yet. While the cancel
     * this method sends the wrapped model has not ended, a subscribe of {@code subscriptionId} throws
     * {@link DuplicateSubscriptionIdException}, since the wrapped model cancels by id and its cancel would otherwise reach
     * a subscription of the id made in the meantime. That includes a subscribe from code this cancel runs, such as a
     * {@code doOnCancel} on the {@code Mono} an action returned or a handler on {@link Subscription#waitUntilStarted()}.
     * The cancel ends when the wrapped model throws, or when the {@code Mono} it returned completes or fails, and it ends
     * before a subscriber of the returned {@code Mono} is told that it completed. {@code ReactorMongoSubscriptionModel}
     * ends it before this method returns. A cancel the wrapped model never ends keeps a subscribe of the id refused.
     * <p>
     * A subscribe of the id that goes straight to live can still be inside the wrapped model's {@code subscribe(..)},
     * for example when a {@code StartAt.dynamic} function that model calls there cancels the id. This method then sends
     * the wrapped model the cancel at once, without waiting for that subscribe, and the action of that subscribe gets
     * no event after that. A {@code ReactorMongoSubscriptionModel} or {@code ReactorDurableSubscriptionModel} of that
     * exact class, not a subclass or a proxy of one, registers nothing for that subscribe when this cancel reaches it
     * before it took the id, which only a cancel from another thread can do. The subscribe then returns a
     * {@link Subscription} whose {@code waitUntilStarted()} fails with an {@link IllegalStateException}. On a wrapped
     * model shut down by the time it asks whether the subscribe was cancelled, the subscribe throws
     * {@code SubscriptionModelShutdownException} instead and returns nothing. Both models take
     * the id before they call a {@code StartAt.dynamic} function, so a cancel from that function fails
     * {@code waitUntilStarted()} with an {@link IllegalStateException} over {@code ReactorMongoSubscriptionModel}, and
     * with {@code CancellationException} over {@code ReactorDurableSubscriptionModel}. Another wrapped model, a subclass or a proxy of either included, can
     * register it after this cancel. When the wrapped {@code subscribe(..)} returns holding the id,
     * the id is cancelled there again, unless a subscribe of the id made after this cancel took it there. That cancel
     * waits until no other subscribe of the id is under way. The action gets no event, and the id is cancelled there
     * again, also when the wrapped model refuses this cancel by throwing or with a failed {@code Mono}. A subscribe of
     * the id is refused while the wrapped model holds the id for that subscribe, also once the returned {@code Mono}
     * has completed, and while that second cancel runs.
     * <p>
     * When the wrapped model is another model and this cancel comes before it has taken the id for that subscribe, a
     * subscribe of the id made after this cancel can be refused by the wrapped model with
     * {@link DuplicateSubscriptionIdException}, since the cancelled subscribe can take the id there first. A subscribe that
     * replays history first gets that exception from {@code waitUntilStarted()} once the replay hands over. The id is then
     * cancelled there again. A wrapped model that takes the id only after it evaluated the start makes that likely.
     */
    @Override
    public Mono<Void> cancelSubscription(String subscriptionId) {
        return namedSubscriptions.cancelSubscription(subscriptionId);
    }

    // Whether a replay for this id is in flight here, so this model is the only one that can answer for it. Lets a
    // dispatcher over several catch-up models find the one that owns an id instead of picking one of them.
    @Override
    public boolean isCatchingUp(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        return namedSubscriptions.isCatchingUp(subscriptionId);
    }

    @Override
    public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        return namedSubscriptions.listenForCatchup(subscriptionId, listener, isRunning(subscriptionId));
    }

    @Override
    public void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        namedSubscriptions.stopListeningForCatchup(subscriptionId, listener);
    }

    @Override
    public void shutdown() {
        namedSubscriptions.shutdown();
    }

    @Override
    public Mono<Checkpoint> globalCheckpoint() {
        return subscriptionModel.globalCheckpoint();
    }

    @Override
    public Mono<Checkpoint> globalCheckpointAsOfNow() {
        return subscriptionModel.globalCheckpointAsOfNow();
    }

    @Override
    public Mono<Boolean> canResumeFrom(Checkpoint checkpoint) {
        return subscriptionModel.canResumeFrom(checkpoint);
    }

    /**
     * Subscribe to DCB events matching {@code criteria}. A {@link DcbStartAt} that carries a {@code position} (for
     * example {@link DcbStartAt#beginning()}, or a {@link DcbStartAt#checkpoint(String)} the subscription delivered with
     * a replayed event) replays history from that position and then goes live. Any other start (now or the subscription model default) goes straight to live.
     */
    public Flux<CloudEvent> subscribe(DcbCriteria criteria, DcbStartAt startAt) {
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(startAt, DcbStartAt.class.getSimpleName() + " cannot be null");
        return subscribe(criteria, startAt.toStartAt());
    }

    private Flux<CloudEvent> subscribe(DcbCriteria criteria, StartAt startAt) {
        requireNonNull(criteria, "Criteria cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");

        StartAt resolved = startAt.get(new SubscriptionModelContext(subscriptionModelContextType));
        if (!(resolved instanceof StartAt.StartAtCheckpoint position) || !GlobalCheckpoint.isGlobalCheckpoint(position.checkpoint)) {
            // Not a DCB catch-up position, so go straight to live. Apply the same in-process DCB floor the replay-to-live
            // path and the DcbSubscriptionModel adapter apply, so a backend that does not honor the filter server-side
            // still only delivers events matching the criteria.
            return PositionCatchupPipeline.straightToLive(subscriptionModel, DcbSubscriptionFilter.filter(criteria), resolved == null ? startAt : resolved)
                    .filter(cloudEvent -> DcbCloudEvents.isDcbEvent(cloudEvent) && DcbCloudEvents.matches(cloudEvent, criteria));
        }

        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(scopes(criteria), windowSize, handoverCacheSize);
        Predicate<CloudEvent> livePredicate = cloudEvent -> DcbCloudEvents.isDcbEvent(cloudEvent) && DcbCloudEvents.matches(cloudEvent, criteria);
        return pipeline.catchup(subscriptionModel, DcbSubscriptionFilter.filter(criteria), livePredicate, position.checkpoint);
    }

    // Opens the scope of one replay attempt, which reads DCB events in position order
    private CatchupScopes scopes(DcbCriteria criteria) {
        return notBefore -> dcbCatchupReads.openDcbCatchupReadScope(notBefore).map(scope -> new DcbCatchupScope(scope, criteria));
    }

    // Reads DCB events in position order through the scope, wrapping each with its position so a durable model layered
    // on top can persist replay progress.
    private record DcbCatchupScope(DcbCatchupReadScope scope, DcbCriteria criteria) implements CatchupScope {
        @Override
        public Flux<CloudEvent> readWindow(long fromExclusive, long toInclusive) {
            return scope.read(criteria, DcbReadOptions.between(fromExclusive, toInclusive))
                    .flatMapMany(stream -> Flux.fromIterable(stream.events())
                            .map(event -> (CloudEvent) new CheckpointAwareCloudEvent(event, GlobalCheckpoint.of(OccurrentCloudEventExtension.getPosition(event)))));
        }

        @Override
        public Mono<Long> currentHead() {
            // lastSequencePosition is the global head at read time regardless of whether the criteria matched anything.
            return scope.read(criteria, DcbReadOptions.between(0, 0)).map(stream -> stream.lastSequencePosition());
        }

        @Override
        public @Nullable String liveStart() {
            return scope.liveStart();
        }

        @Override
        public Mono<Void> close() {
            return scope.close();
        }
    }
}
