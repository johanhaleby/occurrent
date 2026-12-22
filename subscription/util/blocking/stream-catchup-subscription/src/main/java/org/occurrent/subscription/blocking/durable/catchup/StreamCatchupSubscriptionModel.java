/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.subscription.blocking.durable.catchup;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.EventStoreCapability;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.PersistCheckpointDuringCatchupPhase;
import org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.UseCheckpointInStorage;
import org.occurrent.subscription.internal.BoundedIdCache;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.util.predicate.EveryN;

import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static io.cloudevents.core.v1.CloudEventV1.TIME;
import static org.occurrent.condition.Condition.gte;
import static org.occurrent.eventstore.api.SortBy.SortDirection.DESCENDING;
import static org.occurrent.filter.Filter.time;
import static org.occurrent.time.internal.RFC3339.RFC_3339_DATE_TIME_FORMATTER;

/**
 * The blocking stream catch-up path: replays historic stream events (by {@code position} when the store writes one,
 * otherwise by the legacy time/{@code $natural} order) then hands over to a live subscription. Split out of
 * {@code CatchupSubscriptionModel} (ADR 25) so a stream-only application does not need {@code eventstore-api-dcb}.
 * The dispatcher {@code CatchupSubscriptionModel} wraps this class for its stream routing.
 * <p>
 * Only ever replays and delivers stream-capability events. On a store with both {@code STREAM} and {@code DCB}
 * capabilities enabled, this is enforced, not descriptive: a
 * {@link Filter#capability(EventStoreCapability) STREAM-capability filter} is ANDed into both catch-up reads and
 * the live-subscription filter, so a DCB-tagged event never reaches a subscriber of this class (ADR 50). A caller
 * filter is still honored, with the capability guard composed on top.
 * <p>
 * Delivery is at-least-once, with the same handover and clock-skew-safe reconciliation guarantees documented on
 * the dispatcher.
 * <p>
 * The subscription model this wraps must not call any method of this model from inside its own {@code subscribe},
 * {@code subscribePaused}, {@code cancelSubscription}, {@code pauseSubscription}, {@code resumeSubscription},
 * {@code start} or {@code stop}. Its {@code isPaused}, {@code isRunning} and {@code canResumeFrom}, and the
 * {@code subscriptionIds} of its {@link org.occurrent.subscription.api.blocking.IntrospectableSubscriptions} when it
 * has one, must answer truthfully at every moment. Its {@code cancelSubscription} must not wait for a call to the
 * subscriber's action that is under way. That call can be waiting for a replay a cancel or a stop ended to return from
 * the action, and the cancel would then not return before that replay does, or never when that replay's action
 * cancels the same subscription. Its {@code pauseSubscription} must not wait for such a call without a time limit
 * either. This model holds a lock that replay needs to return while it calls that method, so such a pause would never
 * return. Its {@code resumeSubscription} and {@code start} must not call the action from another thread while a call
 * from before the pause can still be under way. That call can be waiting for such a replay, and both calls would then
 * reach the action together once the replay returns. The MongoDB subscription models wait for that call with no time
 * limit on the resumed run's own thread, in {@code ChangeStreamSubscriptions.waitForThePreviousRuns}, and
 * {@code InMemorySubscriptionModel} calls the action of one subscription from one thread. A later subscribe of the
 * same id after a cancel is a new subscription there, whose calls can run beside a call of the cancelled one. Since a
 * cancel doesn't wait, such a call can still be in the action when the cancel returns. This model lets a call reach
 * the action only while the subscription is still the one subscribed, or while this model shuts down, also when a
 * replay handed the subscription to the wrapped model once it had caught up. A later subscribe of the same id calls the
 * action only once every call from before the cancel has returned. A call it doesn't let through throws
 * {@code AttemptNotMade}, and the wrapped model must not store its position past an event whose action threw. What
 * this model does over a wrapped model that breaks any of these rules is unspecified.
 */
@NullMarked
public class StreamCatchupSubscriptionModel extends AbstractCatchupSubscriptionModel {

    // Guards every read and live handover so a DCB-tagged event never reaches a stream subscriber, even when both
    // capabilities are enabled (ADR 50). Store-agnostic: each Filter-conversion implementation maps this capability
    // to its own storage artifact.
    private static final Filter STREAM_CAPABILITY_FILTER = Filter.capability(EventStoreCapability.STREAM);

    private final EventStoreQueries eventStoreQueries;
    // The same object as eventStoreQueries. A catch-up reads its live start and every replay read through the scope it
    // opens, so the store has to implement the SPI, which a decorator around the store doesn't.
    private final CatchupReads catchupReads;
    // The capability guard ANDed into every read and live handover: STREAM_CAPABILITY_FILTER for a stream
    // subscription, null for a capability-agnostic one, which then delivers events of every capability.
    private final @Nullable Filter capabilityScope;
    // The phase of a time replay's bulk read, by whether it returns the events in ascending time
    private final TimeReplayPhase bulkReadPhase;

    public StreamCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, CatchupSubscriptionModelConfig config) {
        this(subscriptionModel, eventStoreQueries, config, StreamCatchupSubscriptionModel.class);
    }

    /**
     * @param subscriptionModelContextType The class a caller-supplied {@code StartAt.dynamic} sees as
     *                                      {@code SubscriptionModelContext#subscriptionModelType()} when it is first
     *                                      resolved. The {@code CatchupSubscriptionModel} dispatcher passes its own
     *                                      class here so a caller that pattern-matches on the public dispatcher type
     *                                      keeps working regardless of which mode-specific class runs the catch-up.
     */
    StreamCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, CatchupSubscriptionModelConfig config, Class<?> subscriptionModelContextType) {
        this(subscriptionModel, eventStoreQueries, config, subscriptionModelContextType, STREAM_CAPABILITY_FILTER);
    }

    /**
     * @param sharedState Passed straight to {@link AbstractCatchupSubscriptionModel}, with the stream capability
     *                     scope. Lets {@code CatchupSubscriptionModel} share one state with this instance without
     *                     reaching {@link #STREAM_CAPABILITY_FILTER}, which is private to this class.
     */
    StreamCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, CatchupSubscriptionModelConfig config, Class<?> subscriptionModelContextType, AbstractCatchupSubscriptionModel.SharedCatchupState sharedState) {
        this(subscriptionModel, eventStoreQueries, config, subscriptionModelContextType, STREAM_CAPABILITY_FILTER, sharedState);
    }

    /**
     * @param capabilityScope The capability {@link Filter} ANDed into every catch-up read and every live handover.
     *                        Pass {@link #STREAM_CAPABILITY_FILTER} for a stream subscription, or {@code null} for a
     *                        capability-agnostic subscription that delivers events of every capability, filtered only by
     *                        the caller's plain {@link Filter}.
     */
    StreamCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, CatchupSubscriptionModelConfig config, Class<?> subscriptionModelContextType, @Nullable Filter capabilityScope) {
        this(subscriptionModel, eventStoreQueries, config, subscriptionModelContextType, capabilityScope, new AbstractCatchupSubscriptionModel.SharedCatchupState());
    }

    /**
     * @param sharedState Passed straight to {@link AbstractCatchupSubscriptionModel}. The {@code CatchupSubscriptionModel}
     *                     dispatcher passes the same state to every child it constructs, so a same-id attempt
     *                     routed to a different child on a later call still serializes with this one and still sees
     *                     the same current owner for that id; every other caller gets a fresh, private state
     *                     through the other constructors.
     */
    StreamCatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, CatchupSubscriptionModelConfig config, Class<?> subscriptionModelContextType, @Nullable Filter capabilityScope, AbstractCatchupSubscriptionModel.SharedCatchupState sharedState) {
        super(subscriptionModel, config, subscriptionModelContextType, sharedState);
        this.eventStoreQueries = Objects.requireNonNull(eventStoreQueries, "eventStoreQueries cannot be null");
        this.catchupReads = requireCatchupReads(eventStoreQueries, CatchupReads.class);
        this.capabilityScope = capabilityScope;
        this.bulkReadPhase = sortsByTimeAscendingFirst(config.catchupPhaseSortBy) ? TimeReplayPhase.BULK_READ_BY_TIME : TimeReplayPhase.BULK_READ;
    }

    private static boolean sortsByTimeAscendingFirst(SortBy sortBy) {
        SortBy first = sortBy instanceof SortBy.MultipleSortStepsImpl multiple && !multiple.steps.isEmpty() ? multiple.steps.getFirst() : sortBy;
        return first instanceof SortBy.SingleFieldImpl field && TIME.equals(field.fieldName) && field.direction == SortBy.SortDirection.ASCENDING;
    }

    /**
     * Shortcut to start subscribing to events matching the supplied filter from beginning of time.
     */
    public Subscription subscribeFromBeginningOfTime(String subscriptionId, SubscriptionFilter filter, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, StartAtTime.beginningOfTime(), action);
    }

    /**
     * Shortcut to start subscribing to <i>all</i> events from beginning of time.
     */
    public Subscription subscribeFromBeginningOfTime(String subscriptionId, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, StartAtTime.beginningOfTime(), action);
    }

    /**
     * Whether the wrapped store carries a global position. A store without {@link PositionOrderedReader}, or one that
     * reports {@code writesPosition()==false}, stays on the time-ordered catch-up path.
     */
    private boolean streamStoreWritesPosition() {
        return eventStoreQueries instanceof PositionOrderedReader positionOrderedReader && positionOrderedReader.writesPosition();
    }

    @Override
    protected Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, boolean holdPaused) {
        @Nullable Subscribed made = recordOfThisSubscribe(subscriptionId);
        Objects.requireNonNull(startAt, "Start at supplier cannot be null");
        // Position/time catch-up converts the filter into an Occurrent Filter for the historical query, so only the
        // filter types that wrap a plain Filter are supported here: StreamSubscriptionFilter (stream) and
        // AgnosticSubscriptionFilter (capability-agnostic). The DCB path accepts a DcbSubscriptionFilter and passes it
        // to its own model.
        if (filter != null && !(filter instanceof StreamSubscriptionFilter) && !(filter instanceof AgnosticSubscriptionFilter)) {
            throw new UnsupportedSubscriptionFilterException(filter.getClass(), "Only StreamSubscriptionFilter or AgnosticSubscriptionFilter is supported!");
        }
        // A dynamic start that resolves to the model default takes the same resume decision as the default itself,
        // so a replay that stopped in the middle resumes from the position it stored instead of going live
        StartAt requestedStartAt = startAt;
        if (startAt.isDynamic()) {
            StartAt startAtGeneratedByDynamic = startAt.get(generateSubscriptionModelContext());
            if (startAtGeneratedByDynamic == null) {
                // Not allowed to start this subscription model, defer to parent
                return subscribeLiveWithoutCatchup(subscriptionId, withCapabilityScope(filter), startAt, action, holdPaused, made);
            }
            requestedStartAt = startAtGeneratedByDynamic;
        }
        final StartAt firstStartAt;
        if (requestedStartAt.isDefault()) {
            // Resume from a stored position if there is one, otherwise delegate to the parent subscription model.
            Checkpoint checkpoint = returnIfCheckpointStorageConfigIs(UseCheckpointInStorage.class, cfg -> cfg.storage().read(subscriptionId)).orElse(null);
            refuseIfStoredWithoutLiveStart(subscriptionId, checkpoint);
            if (checkpoint == null) {
                // Resumed straight to live without a catch-up phase, so scope the delegated subscription the same way
                // the handover would, keeping DCB events out.
                return subscribeLiveWithoutCatchup(subscriptionId, withCapabilityScope(filter), goingLiveFrom(startAt, requestedStartAt), action, holdPaused, made);
            }
            // A time position stored by a replay that did not finish resumes that replay, also on a store that
            // writes position, where it runs through the time-ordered catch-up
            firstStartAt = StartAt.checkpoint(checkpoint);
        } else {
            firstStartAt = requestedStartAt;
        }
        refuseGlobalPositionWithoutPositions(subscriptionId, firstStartAt);
        Subscription heldPaused = refuseOrHoldIfItsStoredLiveStartIsLost(subscriptionId, firstStartAt,
                liveStart -> subscribeLiveWithoutCatchup(subscriptionId, withCapabilityScope(filter), goingLiveFrom(startAt, liveStart), action, true, made));
        if (heldPaused != null) {
            return heldPaused;
        }

        CatchupReplay replay = replayFrom(subscriptionId, filter, startAt, action, firstStartAt);
        if (replay == null) {
            return subscribeLiveUnlessItsStartIsLost(subscriptionId, firstStartAt, holdPaused,
                    paused -> subscribeLiveWithoutCatchup(subscriptionId, withCapabilityScope(filter), goingLiveFrom(startAt, firstStartAt), action, paused, made));
        }
        return new CatchupSubscription(subscriptionId, startCatchupAsync(subscriptionId, replay, holdPaused, made), forgotten(subscriptionId, made));
    }

    // A store that writes no position has no global position above 0 to replay after, and the wrapped model refuses to
    // open a change stream at one, with a message that sends the caller back here. Position 0 replays from the
    // beginning of time instead, see replayFrom.
    private void refuseGlobalPositionWithoutPositions(String subscriptionId, StartAt firstStartAt) {
        if (!streamStoreWritesPosition() && classifyStreamStart(firstStartAt, subscriptionModelContextType) == StreamStart.GLOBAL_POSITION
                && !startsAtPositionZero(firstStartAt, subscriptionModelContextType)) {
            throw new UnsupportedStartAtException(firstStartAt, "Cannot start catch-up subscription " + subscriptionId + " after a global position, since the event store doesn't write one. "
                    + "Start it from the beginning of time with StartAtTime.beginningOfTime(), or from a time. "
                    + "If the position is the checkpoint stored for the subscription, delete that checkpoint first. " + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT);
        }
    }

    private static boolean startsAtPositionZero(StartAt startAt, Class<?> contextType) {
        return startAt.get(new SubscriptionModelContext(contextType)) instanceof StartAtCheckpoint start
                && CatchupCheckpoints.parse(start.checkpoint) instanceof CatchupCheckpoints.Position position && position.position() == 0;
    }

    @Override
    @Nullable CatchupReplay replayToResume(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, Checkpoint stored) {
        return replayFrom(subscriptionId, filter, startAt, action, StartAt.checkpoint(stored));
    }

    // The replay of the history from firstStartAt, or null when firstStartAt starts live. A replay that stop() cut
    // short runs again from the last position it stored, as a restart would, so the stored position does not move back.
    // When another node stored a later checkpoint meanwhile, the start is decided again from that one.
    private @Nullable CatchupReplay replayFrom(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, StartAt firstStartAt) {
        CatchupReplay replay = decideReplay(subscriptionId, filter, startAt, action, firstStartAt);
        if (replay == null) {
            return null;
        }
        return lastStored -> {
            Checkpoint stored = storedByAnotherNode(subscriptionId, startAt, firstStartAt, lastStored);
            if (stored == null) {
                return replay.replayFrom(lastStored);
            }
            StartAt storedStartAt = StartAt.checkpoint(stored);
            CatchupReplay fromStored = decideReplay(subscriptionId, filter, startAt, action, storedStartAt);
            if (fromStored != null) {
                return fromStored.replayFrom(null);
            }
            // A store that writes no position can't replay from one, and going live there would skip the history
            return isCatchupCheckpoint(stored) ? replay.replayFrom(lastStored)
                    : goLiveWithoutReplaying(subscriptionId, () -> handOver(subscriptionId, withCapabilityScope(filter), goingLiveFrom(startAt, storedStartAt), action));
        };
    }

    // The replay a start at firstStartAt asks for, or null when it starts live
    private @Nullable CatchupReplay decideReplay(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, StartAt firstStartAt) {
        StreamStart streamStart = classifyStreamStart(firstStartAt, subscriptionModelContextType);
        if (streamStoreWritesPosition()) {
            return switch (streamStart) {
                // Beginning-of-time maps to position 0 so the position catch-up replays all history.
                case BEGINNING_OF_TIME -> streamPositionReplay(subscriptionId, filter, startAt, action, StartAt.checkpoint(GlobalCheckpoint.of(0)));
                case GLOBAL_POSITION -> streamPositionReplay(subscriptionId, filter, startAt, action, firstStartAt);
                // A specific wall-clock time has no position to map to, so replay it through the legacy time-based
                // catch-up even on a position store.
                case SPECIFIC_TIME -> streamTimeReplay(subscriptionId, filter, startAt, action, firstStartAt);
                case LIVE -> null;
            };
        }
        return switch (streamStart) {
            case BEGINNING_OF_TIME, SPECIFIC_TIME -> streamTimeReplay(subscriptionId, filter, startAt, action, firstStartAt);
            // Position 0 is the whole history, as the beginning of time is, which is what StartPosition.BEGINNING
            // asks for in Spring Boot
            case GLOBAL_POSITION -> startsAtPositionZero(firstStartAt, subscriptionModelContextType)
                    ? streamTimeReplay(subscriptionId, filter, startAt, action, StartAtTime.beginningOfTime()) : null;
            case LIVE -> null;
        };
    }

    /**
     * Hands {@code subscriptionId} straight to the live delegate, without a catch-up phase. The subscribe is refused
     * before this while a catch-up for the id is in progress, under the same per-id lock as that catch-up's handover,
     * and a cancelled catch-up doesn't hand over.
     */
    private Subscription subscribeLiveWithoutCatchup(String subscriptionId, StreamSubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, boolean holdPaused, @Nullable Subscribed made) {
        return subscribeInTheWrappedModel(subscriptionId, filter, startAt, action, holdPaused, made);
    }

    // Resolved start kinds for a stream subscription. Classifying once keeps the routing above an exhaustive switch,
    // so a new kind forces both switches to handle it instead of silently falling through to live delivery, which
    // once dropped specific-time replay on a position store.
    private enum StreamStart {BEGINNING_OF_TIME, SPECIFIC_TIME, GLOBAL_POSITION, LIVE}

    // Resolve the start once, then branch on the resolved checkpoint. Beginning-of-time must be checked before
    // specific-time because the beginning-of-time checkpoint is itself a TimeBasedCheckpoint.
    private static StreamStart classifyStreamStart(StartAt startAt, Class<?> contextType) {
        StartAt resolved = startAt.get(new SubscriptionModelContext(contextType));
        if (resolved instanceof StartAtCheckpoint start) {
            Checkpoint checkpoint = start.checkpoint;
            if (isBeginningOfTime(checkpoint)) {
                return StreamStart.BEGINNING_OF_TIME;
            }
            // Before the position test, since the marked form of a time replay starts with the position prefix
            if (CatchupCheckpoints.isMarkedTime(checkpoint) || isTimeBasedCheckpoint(checkpoint)) {
                return StreamStart.SPECIFIC_TIME;
            }
            if (GlobalCheckpoint.isGlobalCheckpoint(checkpoint)) {
                return StreamStart.GLOBAL_POSITION;
            }
        }
        return StreamStart.LIVE;
    }

    /**
     * Whether a resolved {@code startAt} is an explicit {@link GlobalCheckpoint}. Shared with the dispatcher's
     * routing, which needs the same check before any mode-specific class is even chosen; {@code contextType} is the
     * class the dispatcher (or this class, standalone) reports to a caller-supplied {@code StartAt.dynamic}.
     */
    static boolean startsAtExplicitGlobalPosition(StartAt startAt, Class<?> contextType) {
        StartAt start = startAt.get(new SubscriptionModelContext(contextType));
        return start instanceof StartAtCheckpoint position && CatchupCheckpoints.isPosition(position.checkpoint);
    }

    private CatchupReplay streamPositionReplay(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, StartAt positionStartAt) {
        return lastStored -> startPositionCatchupSubscriptionForStream(subscriptionId, filter, startAt, action, resumeFrom(lastStored, positionStartAt));
    }

    private CatchupReplay streamTimeReplay(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, StartAt firstStartAt) {
        return lastStored -> startCatchupSubscription(subscriptionId, filter, startAt, action, resumeFrom(lastStored, firstStartAt));
    }

    private static StartAt resumeFrom(@Nullable Checkpoint lastStored, StartAt startAt) {
        return lastStored == null ? startAt : StartAt.checkpoint(lastStored);
    }

    private Subscription startCatchupSubscription(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, StartAt firstStartAt) {
        StartAt nextStartAt = firstStartAt.get(generateSubscriptionModelContext());
        Checkpoint checkpoint = ((StartAtCheckpoint) Objects.requireNonNull(nextStartAt)).checkpoint;

        // The delegated subscription model may be configured to never store its position durably, e.g. @Subscription
        // with startAt=BEGINNING_OF_TIME and resume=SAME_AS_START_AT: since every restart replays from beginning of
        // time anyway, no position needs to be stored. This lets in-memory projections/views/policies catch up.
        //
        // The live start is read before the bulk replay, or kept from the attempt that stored the checkpoint. An event
        // whose time sorts before what the replay has read but which commits during the replay, or after an earlier
        // attempt stored a later time, is then delivered live, since it commits after the live start. A null resume
        // token fails loudly (captureLiveResumeCheckpoint) instead of silently resuming live at "now". A live start
        // that leaves the change stream history during a long replay is not handed over (replayUntilLiveStartHolds).
        Class<? extends SubscriptionModel> delegatedSubscriptionModelType = getWrappedSubscriptionModel().getClass();
        StartAt delegatedStartAt = startAt.get(new SubscriptionModelContext(delegatedSubscriptionModelType));

        // Cache to avoid re-delivering events already streamed during catch-up when they arrive again live.
        BoundedIdCache<CatchupEventKey> catchupPhaseCache = new BoundedIdCache<>(config.cacheSize);
        Predicate<CloudEvent> persistDuringCatchup = persistDuringCatchupForOneAttempt();
        TimeReplayStart handoverStart = replayUntilLiveStartHolds(subscriptionId, this::openScope, storedLiveStart(checkpoint),
                liveStart -> timeReplayStart(subscriptionId, checkpoint, liveStart, delegatedStartAt),
                (start, scope) -> replayTimes(subscriptionId, filter, action, start, scope, catchupPhaseCache, persistDuringCatchup));

        // Locked from the identity decision through the delegate subscribe call below. Unlocked, a
        // cancelSubscription or a fresh subscribe for this id could land in the gap after this attempt decided it
        // was still current but before it finished acting on that, either losing the cancellation or, for a fresh
        // attempt, having its own checkpoint save wiped out by this attempt's late delete a few lines down.
        return handOverUnderLock(subscriptionId, () -> {
            // endReplayIfStillCurrent checks stopped and shuttingDown as well as whether this attempt is still the
            // current one, so a stop() before this point parks this attempt's replay instead of handing it over. A
            // later attempt can have taken over just before this call, and only an attempt that ends its own
            // ownership here counts as completed rather than superseded.
            final boolean subscriptionsWasCancelledOrShutdown = !endReplayIfStillCurrent(subscriptionId);

            // If the delegate is not allowed to subscribe, remove the temporary position written during catch-up now
            // that it's done. Gated on the same atomic decision above (not just checked ahead of it), so a superseded
            // attempt reaching this late cannot delete a later attempt's own temporary position.
            if (delegatedStartAt == null && !subscriptionsWasCancelledOrShutdown) {
                returnIfCheckpointStorageConfigIs(UseCheckpointInStorage.class, cfg -> {
                    try {
                        cfg.storage().delete(subscriptionId);
                    } finally {
                        positionMayHaveMoved(subscriptionId);
                    }
                    return null;
                });
            }

            // Store the global position once catch-up is ready so a subscription that got no new events during
            // replay still resumes from it after a restart, instead of replaying history again. Uses
            // UseCheckpointInStorage rather than PersistCheckpointDuringCatchupPhase because using storage at all
            // implies the wrapped subscription should continue from where this left off.
            StartAt startAtToUse = startAtToUse(subscriptionId, startAt, delegatedStartAt, handoverStart);

            Consumer<CloudEvent> liveConsumer = cloudEvent -> {
                if (!catchupPhaseCache.contains(CatchupEventKey.of(cloudEvent))) {
                    action.accept(cloudEvent);
                }
            };
            return startDelegatedSubscription(subscriptionId, filter, subscriptionsWasCancelledOrShutdown, startAtToUse, liveConsumer);
        });
    }

    @Override
    protected ReplayScope<CatchupReadScope> openScope(@Nullable String notBefore) {
        CatchupReadScope scope = catchupReads.openCatchupReadScope(notBefore);
        return new ReplayScope<>(scope, scope.liveStart(), scope::close);
    }

    // One pass of the time replay from replayStart
    private void replayTimes(String subscriptionId, @Nullable SubscriptionFilter filter, Consumer<CloudEvent> action, TimeReplayStart replayStart, CatchupReadScope scope,
                             BoundedIdCache<CatchupEventKey> catchupPhaseCache, Predicate<CloudEvent> persistDuringCatchup) {
        Filter catchupFilter = deriveFilterToUseDuringCatchupPhase(filter, replayStart.replayFrom());
        // A time below which every event was delivered, kept when an event has no time
        AtomicReference<Checkpoint> watermark = new AtomicReference<>(replayStart.checkpointAt(replayStart.replayFrom()));

        long numberOfEventsBeforeStartingCatchupSubscription = eventStoreQueries.count(catchupFilter);
        deliverCatchupEvents(scope.query(catchupFilter, 0, Integer.MAX_VALUE, config.catchupPhaseSortBy), subscriptionId, action, null, persistDuringCatchup,
                e -> watermark.updateAndGet(previous -> replayStart.watermarkAt(e, bulkReadPhase, previous)));

        // Reconcile events written after the bulk replay started by reading the newest N in insertion order
        // (SortBy.natural descending + limit, no skip) and reversing them for delivery. Live delivery from the live
        // start delivers them too, so this pass is not what keeps them from being lost. It delivers them before the
        // handover and fills the bounded cache that keeps live delivery from delivering them again.
        //
        // The count to read comes from a count query, but more events can be written before the read runs, shifting
        // the window. Re-read until the matching count stops growing. Re-reads are deduped by the cache.
        // Everything the bulk replay was going to deliver has been delivered by now, so what follows is the events
        // written since it started. A recording projection records those and skips the history above it. Skipped when
        // the replay was truncated, since a history that stopped part way through is not a history that was read.
        if (shouldKeepReplaying(subscriptionId)) {
            historyRead(subscriptionId);
        }

        long reconciledThroughCount = numberOfEventsBeforeStartingCatchupSubscription;
        long matchingEventCount = eventStoreQueries.count(catchupFilter);
        while (matchingEventCount > reconciledThroughCount && shouldKeepReplaying(subscriptionId)) {
            long numberOfEventsToReconcile = matchingEventCount - numberOfEventsBeforeStartingCatchupSubscription;
            // Read the delta in bounded windows, newest-window-first (skip counts down from the full delta), instead
            // of materializing the whole delta in one ArrayList, mirroring the position path's window delivery. Each
            // window is still read and reversed in natural-order-descending, so events within and across windows are
            // delivered oldest first.
            long remaining = numberOfEventsToReconcile;
            while (remaining > 0 && shouldKeepReplaying(subscriptionId)) {
                long windowCountAsLong = Math.min(remaining, Math.min(config.dcbCatchupPositionWindowSize, Integer.MAX_VALUE));
                int windowCount = (int) windowCountAsLong;
                long skip = remaining - windowCount;
                List<CloudEvent> window = new ArrayList<>(scope.query(catchupFilter, Math.toIntExact(skip), windowCount, SortBy.natural(DESCENDING)).toList());
                Collections.reverse(window);
                deliverCatchupEvents(window.stream(), subscriptionId, action, catchupPhaseCache, persistDuringCatchup,
                        e -> watermark.updateAndGet(previous -> replayStart.watermarkAt(e, TimeReplayPhase.RECONCILE, previous)));
                remaining -= windowCount;
            }
            reconciledThroughCount = matchingEventCount;
            matchingEventCount = eventStoreQueries.count(catchupFilter);
        }
    }

    private Subscription startDelegatedSubscription(String subscriptionId, @Nullable SubscriptionFilter filter, boolean subscriptionsWasCancelledOrShutdown, StartAt startAtToUse, Consumer<CloudEvent> liveConsumer) {
        final Subscription subscription;
        if (subscriptionsWasCancelledOrShutdown) {
            // startAtToUse is not resolved here, since resolving it stores the live position, which lies past the
            // history a cancel, a stop or a shutdown kept this replay from reading. A restart would then skip that
            // history, and a cancel would get back the position it deleted.
            subscription = new CancelledSubscription(subscriptionId);
        } else {
            subscription = handOver(subscriptionId, withCapabilityScope(filter), startAtToUse, liveConsumer);
        }
        return subscription;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Stream position mode: replay historic stream events by position and resume by position, reading through
    // PositionOrderedReader instead of the legacy time-ordered path above.
    // ---------------------------------------------------------------------------------------------------------------

    private Subscription startPositionCatchupSubscriptionForStream(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, StartAt firstStartAt) {
        Filter streamFilter = withCapabilityScope(plainFilterOf(filter));
        long windowSize = config.dcbCatchupPositionWindowSize;

        StartAt nextStartAt = firstStartAt.get(generateSubscriptionModelContext());
        Checkpoint checkpoint = ((StartAtCheckpoint) Objects.requireNonNull(nextStartAt)).checkpoint;

        // The live start is read before the bulk replay, or kept from the attempt that stored the checkpoint, so an
        // event committed during the replay is still delivered live, like the DCB handover. Fails loudly instead of
        // falling back to "now" when the delegate reports no resume token (captureLiveResumeCheckpoint). A live start
        // that leaves the change stream history during a long replay is not handed over (replayUntilLiveStartHolds).
        Class<? extends SubscriptionModel> delegatedSubscriptionModelType = getWrappedSubscriptionModel().getClass();
        StartAt delegatedStartAt = startAt.get(new SubscriptionModelContext(delegatedSubscriptionModelType));

        // Page through the position sequence from the resume position to the head seen at the start, in windows so a
        // large rebuild does not load the whole matched set at once, then reconcile until the head stops advancing.
        // Re-reads of overlapping windows are deduped by the cache (delivery is at-least-once).
        BoundedIdCache<CatchupEventKey> catchupPhaseCache = new BoundedIdCache<>(config.cacheSize);
        Predicate<CloudEvent> persistDuringCatchup = persistDuringCatchupForOneAttempt();
        PositionReplayStart handoverStart = replayUntilLiveStartHolds(subscriptionId, this::openScope, storedLiveStart(checkpoint),
                liveStart -> positionReplayStart(subscriptionId, checkpoint, liveStart, delegatedStartAt),
                (start, scope) -> {
                    // Reads the head and every window through the scope of this attempt
                    PositionCatchupPipeline.Reader streamReader = new PositionCatchupPipeline.Reader() {
                        @Override
                        public long currentHead() {
                            return scope.currentPosition();
                        }

                        @Override
                        public Stream<CloudEvent> readWindow(long fromExclusive, long toInclusive) {
                            return scope.readInPositionOrder(streamFilter, PositionRange.between(fromExclusive, toInclusive));
                        }
                    };
                    replayPositions(subscriptionId, action, new PositionCatchupPipeline(streamReader, windowSize), streamReader, start, catchupPhaseCache, persistDuringCatchup);
                });

        // Locked from the identity decision through the delegate subscribe call below, same reasoning as the
        // time-based path above. An unlocked gap here is observable two ways, a lost cancellation, or a fresh
        // attempt's checkpoint save wiped out by this attempt's late delete.
        return handOverUnderLock(subscriptionId, () -> {
            // See the time-based path's identical reasoning for why this is the atomic decision itself.
            final boolean subscriptionsWasCancelledOrShutdown = !endReplayIfStillCurrent(subscriptionId);

            // Gated on the atomic decision above, not just checked ahead of it, for the same reason as the time-based
            // path: a superseded attempt reaching this late must not delete a later attempt's own temporary position.
            if (delegatedStartAt == null && !subscriptionsWasCancelledOrShutdown) {
                returnIfCheckpointStorageConfigIs(UseCheckpointInStorage.class, cfg -> {
                    try {
                        cfg.storage().delete(subscriptionId);
                    } finally {
                        positionMayHaveMoved(subscriptionId);
                    }
                    return null;
                });
            }

            StartAt startAtToUse = startAtToUse(subscriptionId, startAt, delegatedStartAt, handoverStart);

            Consumer<CloudEvent> liveConsumer = cloudEvent -> {
                if (!catchupPhaseCache.contains(CatchupEventKey.of(cloudEvent))) {
                    action.accept(cloudEvent);
                }
            };
            return startDelegatedSubscription(subscriptionId, filter, subscriptionsWasCancelledOrShutdown, startAtToUse, liveConsumer);
        });
    }

    // One pass of the position replay from replayStart
    private void replayPositions(String subscriptionId, Consumer<CloudEvent> action, PositionCatchupPipeline pipeline, PositionCatchupPipeline.Reader reader,
                                 PositionReplayStart replayStart, BoundedIdCache<CatchupEventKey> catchupPhaseCache, Predicate<CloudEvent> persistDuringCatchup) {
        // A resume from a stored live start replays only up to the head the attempt that read it read next. Every
        // event above that head was written after the live start and arrives live, so replaying it too would deliver
        // it twice.
        Long storedReplayTo = replayStart.replayTo();
        long replayTo = storedReplayTo == null ? reader.currentHead() : storedReplayTo;
        pipeline.replay(replayStart.replayFrom(), replayTo, storedReplayTo == null, () -> shouldKeepReplaying(subscriptionId),
                (events, cache) -> deliverCatchupEvents(events, subscriptionId, action, cache, persistDuringCatchup, e -> replayStart.checkpointAt(OccurrentCloudEventExtension.getPosition(e), replayTo)),
                catchupPhaseCache, () -> historyRead(subscriptionId));
    }

    private Filter deriveFilterToUseDuringCatchupPhase(@Nullable SubscriptionFilter filter, TimeBasedCheckpoint replayFrom) {
        final Filter timeFilter;
        if (replayFrom.isBeginningOfTime()) {
            timeFilter = Filter.all();
        } else {
            // Inclusive, since events can share a time and a stored time says only that one of them was handled. The
            // events at that time are delivered again, which at-least-once delivery allows.
            OffsetDateTime offsetDateTime = OffsetDateTime.parse(replayFrom.asString(), RFC_3339_DATE_TIME_FORMATTER);
            timeFilter = time(gte(offsetDateTime));
        }

        final Filter catchupFilter;
        if (filter == null) {
            catchupFilter = timeFilter;
        } else {
            Filter userSuppliedFilter = plainFilterOf(filter);
            catchupFilter = timeFilter.and(userSuppliedFilter);
        }
        return withCapabilityScope(catchupFilter);
    }

    // Unwraps the plain Filter from the (possibly null) subscription filter, accepting both the stream marker
    // (StreamSubscriptionFilter) and the capability-agnostic marker (AgnosticSubscriptionFilter). A null filter means
    // "no constraint", i.e. Filter.all().
    private static Filter plainFilterOf(@Nullable SubscriptionFilter filter) {
        if (filter == null) {
            return Filter.all();
        } else if (filter instanceof StreamSubscriptionFilter streamSubscriptionFilter) {
            return streamSubscriptionFilter.filter();
        } else if (filter instanceof AgnosticSubscriptionFilter agnosticSubscriptionFilter) {
            return agnosticSubscriptionFilter.filter();
        }
        throw new UnsupportedSubscriptionFilterException(filter.getClass(), "Only StreamSubscriptionFilter or AgnosticSubscriptionFilter is supported!");
    }

    // ANDs the capability scope onto the caller's filter, so a stream subscription on a store that also has the DCB
    // capability never returns a DCB-tagged event. When the scope is null (a capability-agnostic subscription) the
    // caller's filter is returned unchanged, so events of every capability are delivered. Since Filter.all() means "no
    // constraint", ANDing the scope onto it is exactly the scope filter alone.
    private Filter withCapabilityScope(Filter filter) {
        if (capabilityScope == null) {
            return filter;
        }
        return filter instanceof Filter.All ? capabilityScope : filter.and(capabilityScope);
    }

    // Wraps the caller's (possibly null) subscription filter into a capability-scoped StreamSubscriptionFilter to
    // hand to the delegated live subscription, so live delivery after handover applies the same capability scope as the
    // replay. It always produces a StreamSubscriptionFilter (never the agnostic marker) because the live subscription
    // models only understand StreamSubscriptionFilter and DcbSubscriptionFilter.
    private StreamSubscriptionFilter withCapabilityScope(@Nullable SubscriptionFilter filter) {
        return StreamSubscriptionFilter.filter(withCapabilityScope(plainFilterOf(filter)));
    }

    // One per catch-up attempt, shared by all its windows, so an EveryN configured for the whole model counts this
    // attempt's events only and still fires when n is larger than a window
    private Predicate<CloudEvent> persistDuringCatchupForOneAttempt() {
        return returnIfCheckpointStorageConfigIs(PersistCheckpointDuringCatchupPhase.class, PersistCheckpointDuringCatchupPhase::persistCloudEventPositionPredicate).map(EveryN::forOneSubscription).orElse(__ -> false);
    }

    @Override
    public void shutdown() {
        shutDownInTurn(this, this::markShuttingDown, subscriptionModel::shutdown);
    }

    static boolean isTimeBasedCheckpoint(StartAt startAt, Class<?> contextType) {
        StartAt start = startAt.get(new SubscriptionModelContext(contextType));
        if (!(start instanceof StartAtCheckpoint position)) {
            return false;
        }

        Checkpoint checkpoint = position.checkpoint;
        return isTimeBasedCheckpoint(checkpoint);
    }

    // A CatchupTimeCheckpoint counts too, since it is the time a time-based catch-up stored with its live start
    static boolean isTimeBasedCheckpoint(Checkpoint checkpoint) {
        return checkpoint instanceof TimeBasedCheckpoint ||
                (checkpoint instanceof StringBasedCheckpoint && isRfc3339Timestamp(checkpoint.asString())) ||
                (CatchupTimeCheckpoint.isCatchupTimeCheckpoint(checkpoint) && isRfc3339Timestamp(CatchupTimeCheckpoint.parse(checkpoint).time()));
    }

    private static boolean isRfc3339Timestamp(String string) {
        try {
            OffsetDateTime.parse(string, RFC_3339_DATE_TIME_FORMATTER);
            return true;
        } catch (Exception exception) {
            return false;
        }
    }

    private static boolean isBeginningOfTime(Checkpoint checkpoint) {
        return checkpoint instanceof TimeBasedCheckpoint && ((TimeBasedCheckpoint) checkpoint).isBeginningOfTime();
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", StreamCatchupSubscriptionModel.class.getSimpleName() + "[", "]")
                .add("subscriptionModel=" + subscriptionModel)
                .add("eventStoreQueries=" + eventStoreQueries)
                .add("config=" + config)
                .add("runningCatchupSubscriptions=" + runningCatchupSubscriptions)
                .add("shuttingDown=" + shuttingDown)
                .toString();
    }
}
