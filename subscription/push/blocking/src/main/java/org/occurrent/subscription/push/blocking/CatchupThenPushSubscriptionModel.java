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

package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.api.blocking.internal.CompleteHistoryReads;
import org.occurrent.eventstore.api.blocking.internal.PairableEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.DurationToTimeoutConverter.Timeout;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.CheckpointWriteVersionSource;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.RegisteringSubscribable;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.internal.CatchupListeners;
import org.occurrent.subscription.internal.CatchupMarkers;
import org.occurrent.subscription.internal.HandoverMessages;
import org.occurrent.subscription.internal.LiveFeedKeepingShutdown;
import org.occurrent.subscription.internal.ReplayFilters;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * A one-time <strong>catch-up</strong> in front of a {@link PushSubscriptionModel}: on first subscribe it
 * replays a projection's history from the event store, then hands over to the live push feed, so a brand-new or rebuilt
 * projection is backfilled before it starts consuming the broker. It exists because a broker is not a log, so the push
 * feed alone cannot backfill a projection that started after events were already written.
 * <p>
 * A replay doesn't start until the feeder of the {@link PushSubscriptionModel} has called
 * {@link PushSubscriptionModel#liveFeedReady()}. The shipped RabbitMQ and Kafka sources make that call when they are
 * built, so a source built after this model's {@code subscribe}, while the replay is still waiting, still gets every
 * event the replay doesn't read. A source whose call comes after the replay was let through fails its build, as
 * {@link PushSubscriptionModel#liveFeedReady()} describes, so build every source before the catch-up starts. A
 * Kafka source whose {@code auto.offset.reset} is set to {@code latest} or {@code by_duration:<duration>} is the
 * exception, since it skips the records published before its first poll, or before that duration back from it, as the
 * {@code KafkaCloudEventSource} builder's javadoc says. While
 * it waits, this model logs a warning every 10 seconds that names the call, and
 * {@link #isReadyForLiveDelivery(String)} answers {@code false}. A {@link #cancelSubscription(String)} or a
 * {@link #shutdown()} ends the wait without a replay or a marker. So does a {@link #stop()} the wait reaches, and a
 * replay launched again after that waits again. The wait checks for a stop every 50 ms, and a
 * {@link #start(boolean)}, {@code start(false)} included, or a {@link #resumeSubscription(String)} made before the
 * stopped wait has given up its subscription id overtakes the stop, so the replay runs once {@code liveFeedReady()}
 * is called. It loses no events. The subscription is on the live feed while it waits, so events fed
 * through {@link PushSubscriptionModel#accept(Iterable)} meanwhile are buffered, and one that finds the buffer full
 * fails the catch-up the way it does during a replay, as below. An interrupt while it waits is retried and given up
 * like a replay that fails on an interrupt. See ADR 189.
 * <p>
 * Contract (the "broker owns live-resume" model, see ADR 62):
 * <ul>
 *   <li><strong>Catch-up</strong> is Occurrent's job and runs once per subscription id. On subscribe this model
 *       registers on the live feed first and buffers, replays the store {@code position}-ordered up to the head at read
 *       time via {@link PositionOrderedReader}, then delivers what it buffered and goes live. A write to the in-memory
 *       event store waits on the writing thread while those buffered events are delivered, so the catch-up goes live
 *       however fast events are written. So a handler must not wait for a lock that the writing thread holds, or for
 *       another thread that writes to the event store, such as a write it submits to an executor. An event that commits during a replay that runs to the end, while the buffer has room, is delivered either by the
 *       replay or by the buffered feed. One that finds the buffer full fails the catch-up, which writes no marker,
 *       and the write that found it full throws once the store has committed the event. The same goes for one that
 *       finds it full before the replay has started. The overlap between the replay and the
 *       buffered feed is de-duplicated by the
 *       CloudEvent id and source together (not by a position watermark: Occurrent positions can commit late and have permanent gaps, so a watermark would
 *       drop a late-committing low-position event, see ADR 62). Because buffering starts before the head is read, no
 *       reconcile pass is needed. A catch-up that fails on an interrupted thread is not a failed catch-up. This model
 *       clears the interrupt and replays the history again on the same thread, after waiting 100 ms, then 200 ms, then
 *       400 ms. After 3 such retries in a row that read no further into the history than an earlier attempt, it gives
 *       up, and the handle {@code subscribe} returned throws the failure. The catch-up is then left for
 *       {@link #resumeSubscription(String)} or {@code start(true)}, like a catch-up that {@link #stop()} interrupted,
 *       and they count the retries from zero again. Unless the store is paired, a write to the in-memory event store
 *       that reaches the subscription during those waits, after it gives up, or after
 *       {@link #resumeSubscription(String)} or {@code start(true)} before the new replay starts, throws once the store
 *       has committed the event. The next replay delivers that event, so the writer must not write it again.
 *       <p>
 *       The history here ends at the head of the store as the first attempt that reaches the replay reads it, so
 *       events written since do not count as getting further. When an attempt fails before the replay, while it
 *       checks whether the catch-up already completed or while it reads the head, the next attempt reads the head
 *       instead.
 *       <p>
 *       How far an attempt got is taken from the position of the events
 *       {@link PositionOrderedReader#readInPositionOrder} returns, so those events must have a position, as the event
 *       store conformance tests require. An event without a position, from a reader that rebuilds each CloudEvent for
 *       example, never counts as getting further, so with such a reader the retries stop after the third.</li>
 *   <li><strong>Live resume</strong> is not Occurrent's job. This model persists no live position, so what becomes of
 *       an event nothing handled depends on what feeds the {@link PushSubscriptionModel}.
 *       <ul>
 *         <li>Fed from a broker, the listener calls {@link PushSubscriptionModel#acceptOrDefer(CloudEvent)} and
 *             acknowledges the message only when the outcome it returns is
 *             {@link org.occurrent.subscription.RoutingOutcome#DELIVERED} or
 *             {@link org.occurrent.subscription.RoutingOutcome#FILTERED}. During the replay it refuses the event instead of buffering it, so the listener has the broker deliver it
 *             again, as {@link org.occurrent.subscription.RoutingOutcome.Disposition#HOLD} describes, and a delivery
 *             after this model has gone live applies it. Once the catch-up has failed it returns
 *             {@link org.occurrent.subscription.RoutingOutcome#REFUSED} for every event, and the listener stops.
 *             Delivery is at-least-once, so applying the same event twice
 *             must leave the projection as applying it once would, the same contract as the change-stream path.</li>
 *         <li>Fed from an {@code InMemoryEventStore} whose listener is the {@link PushSubscriptionModel} this model
 *             wraps, as in {@code new InMemoryEventStore(feed::accept)}, with that same store as the reader, a
 *             caught-up subscription reads the store itself. This is the paired mode described below.</li>
 *         <li>Fed from an event store's write path through {@link PushSubscriptionModel#accept(Iterable)} in any
 *             other way, which is supported only for the in-memory event store, nothing records which live events the
 *             subscription has handled, and an event fed while the subscription is stopped or paused is never
 *             handled. A crash before the handler has run loses the event from the in-memory event store too, so
 *             after a crash the store never holds an event the subscription missed. With a durable event store,
 *             such as MongoDB, use a durable subscription, or a broker as described above. The amendment to ADR 133
 *             records why.</li>
 *       </ul></li>
 *   <li>A one-shot <strong>catch-up-complete marker</strong> (an optional {@link CheckpointStorage}) records that the
 *       replay finished, so a restart skips it and lets the broker resume. The stored value marks completion, it is not
 *       a live resume position. Correctness across a restart then depends on the broker retaining the backlog for an
 *       offline consumer (a durable queue with a preserved offset). If the marker is lost or absent, the projection is
 *       caught up again. The marker is written twice, first as {@code unconfirmed:position:<n>}, which a start reads
 *       as no marker and so replays the history, and then as {@code position:<n>}. An error from the first write fails
 *       the catch-up, and an error from the second is logged and doesn't. The marker is stored under the subscription
 *       id alone, and apart from the unconfirmed form any checkpoint stored under that id counts as the marker, a
 *       durable subscription's for example, so do not give a durable subscription and this model the same id in the
 *       same storage.
 *       {@link #cancelSubscription(String)} deletes the marker, as clean-up. It deletes the marker before anything
 *       else, so a delete that throws cancels nothing, and the cancel can be tried again. A delete the store loses, or
 *       a marker write it applies after the delete, can leave {@code position:<n>} stored, and the next subscribe of
 *       the id then skips its replay. So a projection that has to be rebuilt, or whose filter changes, subscribes under a new id.
 *       Under a new id the subscription starts from the beginning of the history and repeats everything its handler
 *       does, the records it writes, the commands it dispatches and the messages it sends. Stop every instance on the
 *       old id before the first one on the new id starts. Stopping them doesn't prevent the repeats. With more than one
 *       instance, what else a new id needs depends on where each instance keeps what it builds and which broker queue
 *       or consumer group it consumes, as
 *       <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
 *       upgrade guide</a> describes.
 *       ADR 179 decides that the reactor stack reads its marker as a position to resume after instead of as done.</li>
 * </ul>
 * <strong>Paired mode.</strong> Building this model on an {@code InMemoryEventStore} calls that store's listener once
 * with an empty list. When that call reaches the {@link PushSubscriptionModel} this model wraps, every subscription
 * of this model reads the store itself once its catch-up is done:
 * <ul>
 *   <li>It keeps the position of the last event it handled, reads the events after it in position order, and moves
 *       past an event only once its handler has returned. An event written while the subscription is stopped or
 *       paused is handled once {@link #start(boolean) start(true)} or {@link #resumeSubscription(String)} lets it
 *       run again. Two events with the same id and source in two streams are two events, and the handler gets
 *       both.</li>
 *   <li>The handler runs on a thread of its own, and a write to the store doesn't wait for it. The handler can run
 *       before or after the write returns, so wait for its effect rather than expect it once the write returns.</li>
 *   <li>A handler that throws after the catch-up gets the same event again 100 ms later at the earliest, then twice
 *       as long each time up to 10 seconds, and the events after it wait. The subscription looks for work on every
 *       commit, start and resume and every 500 ms, so a retry can come up to 500 ms after its delay. Each failure
 *       is logged. A handler that throws during the catch-up fails the catch-up instead, and nothing is retried. The
 *       subscription handles nothing more until you cancel it and subscribe again.</li>
 *   <li>{@link #stop()}, {@link #pauseSubscription(String)} and {@link #cancelSubscription(String)} don't wait for
 *       the handler, and {@link #shutdown()} waits for it only during the catch-up, for up to 5 seconds, the same as
 *       when the push feed delivers. So a handler call can still be running when one of them returns, and a call for
 *       an event the subscription read just before can start after it returns. A subscribe after {@link #shutdown()}
 *       throws an {@link IllegalStateException}.</li>
 *   <li>The replay of a subscription always reads its whole history. A catch-up-complete marker doesn't skip it,
 *       since the marker doesn't say how far the subscription read.</li>
 *   <li>A {@link PushObserver} on the push feed is told {@link org.occurrent.subscription.RoutingOutcome#DELIVERED}
 *       once the handler has handled an event the subscription reads after its catch-up. When a running subscription is
 *       replaced and the filter matches an event written while the replacement registers, the observer can be told
 *       {@link org.occurrent.subscription.RoutingOutcome#DEFERRED} at the write or told nothing. The observer isn't
 *       told when the handler gets such an event during the catch-up, as for every event the catch-up hands over.</li>
 *   <li>While the subscription is registered, the store throws an {@link IllegalStateException} from
 *       {@code deleteAll}, {@code deleteEventStream}, {@code deleteEvent}, {@code delete} and {@code updateEvent}
 *       before it changes anything, and the push feed throws one from {@code accept} and {@code acceptOrDefer}. A
 *       write from a second store whose listener reaches the same push feed throws too, once that store has stored
 *       the events.</li>
 *   <li>A {@link org.occurrent.filtermatching.DataFieldReader} given to the store or to the push feed must not call
 *       the store or a subscription model, this model included. The store holds its lock while it calls its reader,
 *       and a subscribe, a cancel or a shutdown of this model holds the model's lock while it waits for the store's
 *       lock, so a call from the store's reader can deadlock. A write to the store from the push feed's reader can
 *       also make the write it runs inside throw once the store has stored that write's events.</li>
 * </ul>
 * A reader that is not the store whose listener feeds the push feed, a wrapper around the store for example, keeps
 * the subscription fed by the push feed as described above.
 * <p>
 * Only stream and capability-agnostic subscription filters can be replayed (their plain {@link Filter} drives the
 * position-ordered read). A DCB subscription filter is rejected, since a DCB boundary needs a different replay read.
 * <p>
 * The catch-up-then-live coordination itself (the buffer, the de-dup cache, and the drain-then-mark ordering) is
 * delegated per-subscription to {@link BlockingHandover}, shared with {@code CatchupProjectionFeed}.
 */
@NullMarked
public class CatchupThenPushSubscriptionModel implements SubscriptionModel, IntrospectableSubscriptions, ReplayAwareSubscriptions,
        LiveFeedKeepingShutdown {

    private static long readablePosition(CloudEvent event) {
        try {
            return OccurrentCloudEventExtension.getPosition(event);
        } catch (RuntimeException e) {
            return 0;
        }
    }

    // Named so subscribe(..) can build the action before taking the monitor and register it inside, rather than
    // spelling a multi-line lambda out in the middle of a synchronized block.
    private interface RoutingSubscribeAction extends RegisteringSubscribable.RoutingAction {
    }

    private static final Logger log = LoggerFactory.getLogger(CatchupThenPushSubscriptionModel.class);

    // How often in a row a replay that failed on an interrupt is retried when no attempt reads further into the
    // history than the ones before it, and how long it waits before the first of those retries. Each one waits twice
    // as long as the one before it.
    private static final int MAX_RETRIES_AFTER_INTERRUPTED_FAILURE = 3;
    private static final Duration FIRST_RETRY_DELAY_AFTER_INTERRUPTED_FAILURE = Duration.ofMillis(100);

    // Long enough that a replay noticing the shutdown at its next event always makes it, short enough that a parked
    // fold cannot hold a closing context open. Matches how SagaSubscription bounds its own poller shutdown.
    private static final Duration SHUTDOWN_REPLAY_TIMEOUT = Duration.ofSeconds(5);

    // How often every paired reader is woken without a commit, see startTickIfNeeded
    private static final Duration PAIRED_READER_TICK = Duration.ofMillis(500);

    private final PositionOrderedReader reader;
    private final PushSubscriptionModel liveFeed;
    private final @Nullable CheckpointStorage catchupMarker;
    private final CatchupThenLiveOptions options;
    private final @Nullable CheckpointWriteVersionSource writeVersionSource;
    // The store every subscription of this model reads from a cursor of its own once it is caught up, set when the
    // live feed is that store's listener. Null when the live feed is fed any other way, and a caught-up subscription
    // then takes the events the feed routes to it.
    private final @Nullable PairableEventStore pairedStore;
    // The cursor reader of each subscription id while the store is paired, see PairedReader
    private final ConcurrentMap<String, PairedReader> pairedReaders = new ConcurrentHashMap<>();
    private final AtomicBoolean tickStarted = new AtomicBoolean();

    // Set by stop(), cleared by start(...) and resumeSubscription(..). Read by the replay so stopping the model interrupts
    // a replay in flight, not just the live feed the replay has not handed over to yet.
    private volatile boolean stopped = false;
    private volatile boolean shuttingDown = false;
    // Subscriptions whose replay is running. The live feed cannot answer for them: it knows the id (this model
    // registers there first) but it is buffering rather than delivering, so it would report a subscription that is
    // not yet folding anything as running.
    private final ConcurrentMap<String, Future<Boolean>> replayingSubscriptions = new ConcurrentHashMap<>();
    // One turn per id for telling its listener, so a listener that blocks holds up only its own id. The map drops an id
    // once no call holds or waits for its turn.
    private final ConcurrentMap<String, ListenerTurn> listenerTurns = new ConcurrentHashMap<>();
    // Who to tell about each id's catch-up boundaries, registered before the subscription that produces them. Kept
    // until this model shuts down, removed or replaced by a listener registered for a later subscribe, since the
    // registration outlives any one catch-up: a stop and start, a resume, or a cancel and re-subscribe all run another
    // catch-up for the same id, and a recorder that stopped being told would record that catch-up's history as though
    // it were live.
    private final CatchupListeners catchupListeners = new CatchupListeners();
    // A pause asked for while a replay is in flight. The replay itself keeps running, since resuming it would mean
    // persisting the exact replay cursor, which this model does not do. Applied at the handover instead.
    private final ConcurrentMap<String, Boolean> pauseRequestedDuringReplay = new ConcurrentHashMap<>();
    // How to launch a subscription's replay again, kept only while there is a replay worth launching. Removed once one
    // finishes (nothing left to replay), once one fails (it is refusing, not stopped, and restarting it would turn a
    // loud refusal into a restart loop), and on cancel or shutdown. What is left is exactly the replays a stop
    // interrupted and those given up after failing on an interrupt, which start(true) and resumeSubscription bring
    // back. Without this a stop during a replay was permanent, because the replay is the only thing that reaches the
    // handover (ADR 104).
    private final ConcurrentMap<String, Supplier<FutureTask<Boolean>>> interruptibleReplays = new ConcurrentHashMap<>();
    // The handover backing each subscription id currently registered here, so isReadyForLiveDelivery(String) can ask
    // the one component that actually owns the buffer rather than track readiness separately. Populated once, in
    // subscribe(), and kept for the id's whole lifetime (a stop-then-relaunch reuses the same handover), removed only
    // by cancelSubscription and shutdown.
    private final ConcurrentMap<String, BlockingHandover<CloudEvent, Object>> handoversBySubscriptionId = new ConcurrentHashMap<>();
    // One lock per registered subscription id, so the marker write and the lifecycle calls that move the id are
    // one step against each other without the model monitor being held across a checkpoint store call.
    // Entries are created only by a registration and outlive the subscription, which is the same trade ADR 131
    // made, since a subscription id is application-defined and low-cardinality, so slow growth over a model's
    // lifetime is cheaper than reference counting a key space that does not need it.
    private final ConcurrentMap<String, ReentrantLock> markerLocks = new ConcurrentHashMap<>();
    // Runs just before a successful catch-up's guarded completion step. Exists so a test can stand there, which
    // nothing outside this model can.
    private volatile Runnable beforeCompletingCatchup = () -> {
    };
    // Runs between the live feed being asked whether it is running and being told to pause. Exists so a test can
    // put a stop exactly there, which nothing outside this model can.
    private volatile Runnable betweenPauseCheckAndPause = () -> {
    };
    // Runs inside a lifecycle call that found no marker lock for its id, before it moves the id. Exists so a test
    // can stand there, which nothing outside this model can.
    private volatile Runnable betweenMarkerLockLookupAndAction = () -> {
    };

    /**
     * @param reader          Reads the projection's history in position order for the catch-up replay.
     * @param liveFeed        The push model this model wraps. The in-memory event store's listener feeds it through
     *                        {@code accept(...)}, and a broker listener through
     *                        {@link PushSubscriptionModel#acceptOrDefer(CloudEvent)}.
     * @param catchupMarker Records that the one-time catch-up finished so a restart skips it, or {@code null} to
     *                        catch up on every subscribe. Any checkpoint stored under the subscription id counts as
     *                        the marker, so do not share an id with a durable subscription that uses this storage.
     */
    public CatchupThenPushSubscriptionModel(PositionOrderedReader reader, PushSubscriptionModel liveFeed, @Nullable CheckpointStorage catchupMarker) {
        this(reader, liveFeed, catchupMarker, CatchupThenLiveOptions.defaults());
    }

    /**
     * @param options De-dup cache size and live-buffer cap for the catch-up-to-live handover.
     */
    public CatchupThenPushSubscriptionModel(PositionOrderedReader reader, PushSubscriptionModel liveFeed, @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        this(reader, liveFeed, catchupMarker, options, null);
    }

    /**
     * @param catchupMarker      Records that the one-time catch-up finished so a restart skips it, or {@code null} to
     *                           catch up on every subscribe. Any checkpoint stored under the subscription id counts as
     *                           the marker, so do not share an id with a durable subscription that uses this storage.
     * @param writeVersionSource Asked for a version before the one-shot marker write and every checkpoint write this
     *                           model makes. A version stamps the write {@code notOlderThan} it, an empty answer or
     *                           no source at all stamps it {@code any()}.
     */
    public CatchupThenPushSubscriptionModel(PositionOrderedReader reader, PushSubscriptionModel liveFeed, @Nullable CheckpointStorage catchupMarker,
                                            @Nullable CheckpointWriteVersionSource writeVersionSource) {
        this(reader, liveFeed, catchupMarker, CatchupThenLiveOptions.defaults(), writeVersionSource);
    }

    /**
     * @param options            De-dup cache size and live-buffer cap for the catch-up-to-live handover.
     * @param writeVersionSource Asked for a version before the one-shot marker write and every checkpoint write this
     *                           model makes. A version stamps the write {@code notOlderThan} it, an empty answer or
     *                           no source at all stamps it {@code any()}.
     */
    public CatchupThenPushSubscriptionModel(PositionOrderedReader reader, PushSubscriptionModel liveFeed, @Nullable CheckpointStorage catchupMarker,
                                            CatchupThenLiveOptions options, @Nullable CheckpointWriteVersionSource writeVersionSource) {
        this.reader = Objects.requireNonNull(reader, "reader cannot be null");
        if (!reader.writesPosition()) {
            throw new IllegalArgumentException(HandoverMessages.POSITIONED_READER_REQUIRED);
        }
        this.liveFeed = Objects.requireNonNull(liveFeed, "liveFeed cannot be null");
        this.catchupMarker = catchupMarker;
        this.options = Objects.requireNonNull(options, "options cannot be null");
        this.writeVersionSource = writeVersionSource;
        this.pairedStore = pairedStoreOf(reader, liveFeed);
    }

    // A history read that a store's query options let return fewer events than match would have the replay move past
    // events it never read, so a store that can turn that off is read through the method that does
    private Stream<CloudEvent> readHistory(Filter filter, PositionRange range) {
        return reader instanceof CompleteHistoryReads complete ? complete.readCompleteInPositionOrder(filter, range) : reader.readInPositionOrder(filter, range);
    }

    // The store announces itself through its listener, so the feed is paired only when that listener reaches it. A
    // reader that can be paired is not enough on its own, since its listener may feed something else.
    private static @Nullable PairableEventStore pairedStoreOf(PositionOrderedReader reader, PushSubscriptionModel liveFeed) {
        if (!(reader instanceof PairableEventStore store)) {
            return null;
        }
        store.announceToListener();
        return liveFeed.isPairedWith(store) ? store : null;
    }

    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, startAt, action, false);
    }

    /**
     * Registers the subscription paused on the live feed and keeps its replay waiting to run, as a replay that
     * {@link #stop()} interrupted waits, so nothing is read or delivered until {@link #resumeSubscription(String)} or
     * {@link #start(boolean) start(true)} runs the replay. Waiting on the returned handle returns {@code false}, as it
     * does for a replay that a stop interrupted.
     */
    @Override
    public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, startAt, action, true);
    }

    private Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, boolean holdPaused) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(startAt, "startAt cannot be null");
        Objects.requireNonNull(action, "action cannot be null");
        if (!startAt.isDefault()) {
            throw new UnsupportedStartAtException(startAt, HandoverMessages.NON_DEFAULT_START_AT_NOT_SUPPORTED);
        }

        // Fail fast on a filter that cannot be replayed, before registering anything on the live feed.
        Filter replayFilter = ReplayFilters.replayFilterFor(filter);

        // A paired subscription takes every event from the store, which can hold two events with the same id and
        // source in two streams, so it tells events apart by the position the store gave them
        BlockingHandover<CloudEvent, Object> handover = pairedStore == null
                ? BlockingHandover.<CloudEvent, Object>create(action, CloudEventKey::of, options, "subscription", subscriptionId)
                : BlockingHandover.<CloudEvent, Object>create(action, StoredPosition::of, options, "subscription", subscriptionId);
        // Register on the live feed first, so any event that commits during the replay is captured (buffered) and not
        // lost in the gap between the replay head and going live. Registers a delivery-reporting action rather than
        // a plain Consumer, so PushSubscriptionModel.accept(..) (the write path, bufferIfNotLive true) buffers during
        // the replay and waits while the catch-up delivers what it held, while PushSubscriptionModel.acceptOrDefer(..) (a broker path that can redeliver,
        // bufferIfNotLive false) refuses instead of buffering, reported as RoutingOutcome.DEFERRED. A RuntimeException
        // the call throws is reported as a RoutingAction.Refusal only in the two cases below. Anything else
        // propagates as a handler failure, reported DELIVERED for a RuntimeException or an AssertionError. Route and
        // routeReportingMatch unwrap the Refusal, so accept(..) throws what the call threw, whether or not a
        // PushObserver is configured. acceptOrDefer(..) goes through routeRedeliverable, which returns the refusal's
        // outcome instead.
        RoutingSubscribeAction routingAction = (cloudEvent, bufferIfNotLive) -> {
                    try {
                        return bufferIfNotLive ? handover.acceptReportingDelivery(cloudEvent) : handover.acceptIfLive(cloudEvent);
                    } catch (RuntimeException e) {
                        if (handover.refusesPermanently()) {
                            // The catch-up failed for good, before or while the handler ran, so any RuntimeException
                            // is a refusal. REFUSED stops a source, so it's reported only while this handover is still
                            // registered for the id, not after a cancel, a shutdown or a new subscribe
                            boolean stillRegistered = handoversBySubscriptionId.get(subscriptionId) == handover;
                            throw new RegisteringSubscribable.RoutingAction.Refusal(e, stillRegistered);
                        }
                        if (e instanceof BlockingHandover.PreDispatchRefusalException refusal && refusal.refusedCallTo(handover)) {
                            // Refused before the handler ran, so the event can be offered again
                            throw new RegisteringSubscribable.RoutingAction.Refusal(e, false);
                        }
                        // The handler's own failure, reported DELIVERED, whether or not the subscription was cancelled
                        // while it ran
                        throw e;
                    }
                };
        // Hands nothing to the handover, since the replay and then the reader read every stored event from the store.
        // Only a commit from before the reader is attached is routed here. Anything else was fed some other way and is
        // refused. False reports the commit DEFERRED, since the replay delivers it later, or never after a cancel
        RoutingSubscribeAction pairedRoutingAction = (cloudEvent, bufferIfNotLive) -> {
            try {
                liveFeed.refuseUnlessRoutingPairedCommit(cloudEvent);
            } catch (IllegalStateException e) {
                throw new RegisteringSubscribable.RoutingAction.Refusal(e, false);
            }
            return false;
        };

        // Kept rather than launched once, so a replay a stop interrupts can be launched again over the same handover.
        // The handover has to be the same one: it holds the live buffer and the de-dup cache, so a second one would
        // replay into a projection that had already seen part of the history.
        //
        // ownLaunch closes over itself through this reference for the same reason self does for the Future below:
        // launchReplay needs to name its own launcher to remove it from interruptibleReplays by identity, so a
        // cancelSubscription(id) immediately followed by a subscribe(id, ...) never lets the old replay's completion
        // evict the new subscription's launcher out from under it, silently leaving that subscription un-relaunchable
        // by a later stop() plus start(true).
        AtomicReference<Supplier<FutureTask<Boolean>>> ownLaunch = new AtomicReference<>();
        final Supplier<FutureTask<Boolean>> launch;
        final @Nullable FutureTask<Boolean> replay;
        // Held across the live-feed registration and everything this subscribe installs, so a cancelSubscription
        // running at the same time sees either all of it or none of it. Without it a cancel landing in the middle
        // left the handover, the launcher and the replay itself behind for a subscription that is already gone.
        // The start listener is told and the replay thread started after it is released, see announceAndStart.
        synchronized (this) {
            PairedReader pairedReader = pairedStore == null ? null : claimPairedReader(subscriptionId, handover, replayFilter);
            launch = () -> launchReplay(subscriptionId, handover, replayFilter, pairedReader, ownLaunch);
            ownLaunch.set(launch);
            try {
                liveFeed.subscribeCatchupThenPush(subscriptionId, filter, StartAt.subscriptionModelDefault(),
                        pairedReader == null ? routingAction : pairedRoutingAction, holdPaused);
            } catch (RuntimeException | Error e) {
                if (pairedReader != null) {
                    pairedReader.close();
                }
                throw e;
            }
            // The id is this subscription's from here, and its catch-up has not started yet
            catchupListeners.subscriptionAccepted(subscriptionId);
            if (pairedReader != null) {
                // After the registration, so a refused subscribe never takes the wake of the subscription already
                // there. A commit in between reaches pairedRoutingAction, and the replay or this reader reads it from the store.
                liveFeed.attachPairedReader(pairedReader.wake);
                pairedReaders.put(subscriptionId, pairedReader);
                startTickIfNeeded();
            }
            handoversBySubscriptionId.put(subscriptionId, handover);
            interruptibleReplays.put(subscriptionId, launch);
            // A launcher with nothing replaying is what relaunchInterruptedReplay runs, so a replay held back here
            // runs on a resume or a start(true) as an interrupted one does
            try {
                replay = holdPaused ? null : launch.get();
            } catch (RuntimeException | Error e) {
                uninstallUnlessReplaced(subscriptionId, launch, e);
                throw e;
            }
        }
        if (replay == null) {
            return new CatchingUpSubscription(subscriptionId, CompletableFuture.completedFuture(false));
        }
        try {
            announceAndStart(subscriptionId, replay);
        } catch (RuntimeException | Error e) {
            uninstallUnlessReplaced(subscriptionId, launch, e);
            throw e;
        }
        return new CatchingUpSubscription(subscriptionId, replay);
    }

    // For a subscribe that fails, so the caller gets no Subscription and nothing stays installed for a later start to
    // run. The marker is left alone, since the subscribe did not write it. A start listener can cancel the id and
    // subscribe it again before it throws. That replacement is someone else's, so it stays.
    private synchronized void uninstallUnlessReplaced(String subscriptionId, Supplier<FutureTask<Boolean>> launch, Throwable failure) {
        if (interruptibleReplays.get(subscriptionId) == launch) {
            try {
                uninstall(subscriptionId);
            } catch (RuntimeException | Error uninstallFailure) {
                failure.addSuppressed(uninstallFailure);
            }
        }
    }

    // Call holding the monitor, the one shutdown() sets shuttingDown under. So a shutdown closes every reader claimed
    // before it, and no reader is claimed after it
    private PairedReader claimPairedReader(String subscriptionId, BlockingHandover<CloudEvent, Object> handover, Filter replayFilter) {
        PairableEventStore store = Objects.requireNonNull(pairedStore);
        if (shuttingDown) {
            throw new IllegalStateException("The catch-up subscription '" + subscriptionId + "' was refused because this "
                    + CatchupThenPushSubscriptionModel.class.getSimpleName() + " is shut down.");
        }
        return new PairedReader(subscriptionId, handover, replayFilter, store.claimAppendOnly("the catch-up subscription '" + subscriptionId + "'"));
    }

    /**
     * Whether a live event fed to {@code subscriptionId}'s registration right now would actually reach the
     * projection, rather than only being buffered against a replay still in flight or not yet started. Delegates
     * straight to the {@link BlockingHandover} this subscription's catch-up owns. See
     * {@link BlockingHandover#isReadyForLiveDelivery()} for exactly what that answers and why. In short, {@code true}
     * only once the catch-up has reached live, {@code false} while replaying or delivering the events it held, and
     * {@code false} forever after a catch-up failure on a thread that was not interrupted.
     * <p>
     * A CloudEvent-level broker source that feeds the live {@link PushSubscriptionModel} this model wraps through
     * {@link PushSubscriptionModel#acceptOrDefer(io.cloudevents.CloudEvent)} needs no call to this method to
     * decide whether to acknowledge. That call already refuses, rather than buffers, a message this catch-up would
     * only have buffered, reported {@link org.occurrent.subscription.RoutingOutcome#DEFERRED} so the source
     * redelivers it instead of acknowledging. This method exists only for a source that wants to pace itself,
     * skipping a fetch it can predict would come back {@code DEFERRED} rather than pulling the message off the broker
     * and immediately handing it back. It is an optional throughput optimization, never a correctness dependency,
     * since a source that never calls this acknowledges the same messages, just after a few more refuse-and-redeliver
     * round trips than one that does. {@code false} for a {@code subscriptionId} this model never subscribed, or
     * already cancelled, the safe answer for an id nothing here is tracking.
     *
     * @param subscriptionId The subscription to ask about.
     */
    public boolean isReadyForLiveDelivery(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        BlockingHandover<CloudEvent, Object> handover = handoversBySubscriptionId.get(subscriptionId);
        return handover != null && handover.isReadyForLiveDelivery();
    }

    /**
     * Whether {@link PushSubscriptionModel#liveFeedReady()} has been called on the {@link PushSubscriptionModel} this
     * model wraps. Until it has, a replay waits before it reads the event store, so a caller that would otherwise wait
     * for a subscription to start can ask this first and decide not to wait. Once {@code true}, it stays {@code true}.
     *
     * @return {@code true} once {@link PushSubscriptionModel#liveFeedReady()} has been called.
     */
    public final boolean isLiveFeedReady() {
        return liveFeed.isLiveFeedReady();
    }

    // Starts one replay for subscriptionId and returns its handle. Called by subscribe, and again by start(true) or
    // resumeSubscription for a replay that a stop interrupted or that was given up after failing on an interrupt.
    // The replay comes back unstarted, for the caller to hand to announceAndStart after releasing the monitor.
    private FutureTask<Boolean> launchReplay(String subscriptionId, BlockingHandover<CloudEvent, Object> handover, Filter replayFilter,
                                             @Nullable PairedReader pairedReader, AtomicReference<Supplier<FutureTask<Boolean>>> ownLaunch) {
        // The task needs to name itself to forget(), so the entry it removes is its own rather than whatever holds
        // the id by then. Without that, a cancel followed by a re-subscribe of the same id lets this replay keep
        // going against the new subscription's entry and then delete it, silently killing the new subscription.
        AtomicReference<Future<Boolean>> self = new AtomicReference<>();
        // The head of the store as the first attempt of this launch that reaches the replay reads it, and the highest
        // position up to that head the current attempt has read, so a retry after an interrupt can tell whether it got
        // further into the history it was launched to replay. Reading further into events written since does not
        // count, since a history that keeps growing would otherwise make every attempt look like progress, and the
        // retries would never end.
        AtomicLong historyHead = new AtomicLong(-1);
        AtomicLong readByAttempt = new AtomicLong();
        // The position the latest attempt replayed up to, when the store is paired
        AtomicLong replayCut = new AtomicLong();
        BlockingHandover.Source<CloudEvent> source = new BlockingHandover.Source<>() {
            @Override
            public boolean isAlreadyCaughtUp() {
                // A paired subscription keeps no record of how far it read, so a marker alone cannot tell it where
                // to resume, and it replays its whole history again
                return pairedReader == null && CatchupThenPushSubscriptionModel.this.isAlreadyCaughtUp(subscriptionId);
            }

            @Override
            public Stream<CloudEvent> replay() {
                if (historyHead.get() < 0) {
                    historyHead.set(reader.currentPosition());
                }
                long head = historyHead.get();
                // A paired store makes every position up to its current one readable at once, so this attempt's
                // replay covers exactly the positions up to the cut, and the paired cursor continues after it
                PositionRange range = PositionRange.fromBeginning();
                if (pairedReader != null) {
                    long cut = reader.currentPosition();
                    replayCut.set(cut);
                    range = PositionRange.upToPosition(cut);
                }
                return readHistory(replayFilter, range)
                        .peek(event -> {
                            long position = readablePosition(event);
                            if (position <= head) {
                                readByAttempt.accumulateAndGet(position, Math::max);
                            }
                        });
            }

            @Override
            public boolean keepReplaying() {
                return shouldKeepReplaying(subscriptionId, self.get());
            }

            @Override
            public void markCaughtUp() {
                markIfStillOwned(subscriptionId, self.get());
            }

            @Override
            public void historyDone() {
                // The replay itself is the episode, so a listener a later attempt for this id has since started
                // ignores this and no lock is needed to keep this attempt from speaking for that one. In the id's
                // turn, so it reaches the listener after the catchupStarted of this attempt and in order with the
                // calls of a later one.
                inListenerTurn(subscriptionId, () -> {
                    CatchupListener listener = catchupListeners.get(subscriptionId);
                    if (listener != null) {
                        listener.historyRead(self.get());
                    }
                    return null;
                });
            }

            @Override
            public void alreadyDeliveredByReplay(CloudEvent event) {
                CatchupListener listener = catchupListeners.get(subscriptionId);
                if (listener != null) {
                    listener.alreadyDeliveredByReplay(event);
                }
            }
        };

        FutureTask<Boolean> replay = new FutureTask<>(() -> {
            boolean caughtUp;
            // Attempts in a row that failed on an interrupt and read no further into the history than the furthest one
            // before them.
            int interruptedFailures = 0;
            long furthestRead = -1;
            // Before the replay's first read, so the head it records is read only once the broker queue is bound.
            // An event published before the bind would otherwise reach neither the replay nor the queue (ADR 189).
            while (true) {
                try {
                    if (!awaitLiveFeedReady(subscriptionId, handover, self.get()) && !handover.refusesPermanently()) {
                        return leaveStoppedReplay(subscriptionId, self.get());
                    }
                    break;
                } catch (InterruptedException e) {
                    // Nothing in this model interrupts a replay thread, so this came from outside. Retried and given up
                    // like a replay that fails on an interrupt, and a wait reads nothing, so it never counts as
                    // getting further. The interrupt is put back on every outcome but a retry.
                    interruptedFailures++;
                    AfterInterruptedFailure outcome = afterInterruptedFailure(subscriptionId, self.get(), ownLaunch.get(),
                            interruptedFailures, e);
                    if (outcome != AfterInterruptedFailure.RETRY) {
                        Thread.currentThread().interrupt();
                    }
                    switch (outcome) {
                        case RETRY -> {
                        }
                        case LEFT -> {
                            return false;
                        }
                        case GIVEN_UP -> throw new IllegalStateException("The catch-up of subscription " + subscriptionId
                                + " was interrupted while it waited for liveFeedReady() and replayed nothing.", e);
                    }
                }
            }
            try {
                // A live buffer that filled up while this waited fails the catch-up here, the way it fails a replay
                handover.throwIfRefusesPermanently();
                while (true) {
                    readByAttempt.set(0);
                    try {
                        caughtUp = handover.catchUp(source);
                        break;
                    } catch (Throwable e) {
                        if (handover.refusesPermanently()) {
                            throw e;
                        }
                        // The failure came on an interrupted thread, so the handover recorded none and refuses
                        // nothing. Only a replay applies the history for this id, including the live events the
                        // stopped handover refuses meanwhile, so it is retried here, where the handle subscribe returned
                        // still waits for it. An attempt that read further into the history than every one before it
                        // starts the count again. The history ends at a head read once, so that happens a bounded
                        // number of times.
                        if (readByAttempt.get() > furthestRead) {
                            furthestRead = readByAttempt.get();
                            interruptedFailures = 0;
                        }
                        interruptedFailures++;
                        switch (afterInterruptedFailure(subscriptionId, self.get(), ownLaunch.get(),
                                interruptedFailures, e)) {
                            case RETRY -> {
                            }
                            case LEFT -> {
                                return false;
                            }
                            case GIVEN_UP -> throw e;
                        }
                    }
                }
            } catch (Throwable e) {
                if (!handover.refusesPermanently()) {
                    // Given up after failing on an interrupt too often. afterInterruptedFailure forgot the entry and
                    // kept the launcher, so resumeSubscription or start(true) replays again.
                    throw e;
                }
                // Throwable rather than RuntimeException and Error, because a handler written in Kotlin can throw a
                // checked exception without declaring it, and a replay that ended on one ended just as surely. One
                // that got past here left the replay entry behind, so isCatchingUp(id) answered true for a replay
                // that was over, and said nothing about the failure anywhere.
                //
                // The registration stays. The handover was registered before the replay and recorded this failure, so
                // every later live event is refused rather than acknowledged, and the broker keeps holding them
                // (ADR 104). Releasing it here used to be the point, and it was the wrong trade: it freed the id at
                // the cost of acknowledging every later event into a subscription that handled nothing. Recovery is
                // cancelSubscription(id), which frees both the id and the slot, followed by a fresh subscribe.
                // Only the replay entry is forgotten, so isCatchingUp(id) stops answering true for a replay that
                // ended, while isRunning(id) answers true for the registration that is now refusing.
                // Logged because under startupMode = BACKGROUND nobody waits, and the failure would otherwise reach
                // no one.
                // A cancelSubscription(id) that ended the wait for liveFeedReady() while the live buffer filled up
                // gets here with the registration already removed, as does a shutdown() that stopped waiting for this
                // replay, so the log says that rather than that it is kept.
                if (handoversBySubscriptionId.get(subscriptionId) == handover) {
                    log.error("Catch-up failed for subscription {}. Its registration on the live feed is kept and now "
                            + "refuses every event, so the source redelivers rather than losing them. Cancel the "
                            + "subscription and subscribe again once the cause is fixed. "
                            + SharedStorageMessages.MARKER_WHEN_SEVERAL_INSTANCES_RUN_IT, subscriptionId, e);
                } else {
                    log.error("Catch-up failed for subscription {} after cancelSubscription(id) or shutdown() had "
                            + "already removed its registration from the live feed.", subscriptionId, e);
                }
                // Dropped before the replay entry, so a start(true) racing this never sees a launcher with no replay
                // running and relaunches a catch-up that failed. By identity, never by key alone, so this replay's
                // own completion can never evict a newer launcher a cancelSubscription(id) plus subscribe(id, ...)
                // already put there for a different attempt.
                interruptibleReplays.remove(subscriptionId, ownLaunch.get());
                forget(subscriptionId, self.get());
                throw e;
            }
            if (!caughtUp) {
                return leaveStoppedReplay(subscriptionId, self.get());
            }
            // By identity, for the same reason the failure path above is: this replay's own completion must never
            // evict a newer launcher a cancelSubscription(id) plus subscribe(id, ...) already put there. Forgetting
            // the entry and applying the pending pause are one guarded step with markCaughtUp's own check, so a
            // cancelSubscription(id) plus subscribe(id, ...) landing between the last keepReplaying() check inside
            // catchUp(..), the one right before the handover goes live, and here still finds this replay's ownership
            // already gone and does neither.
            interruptibleReplays.remove(subscriptionId, ownLaunch.get());
            // Package-private and a no-op in production. Lets a test stand immediately before the guarded
            // completion step, which is where a lifecycle call racing it has to be ordered against it.
            beforeCompletingCatchup.run();
            completeIfStillOwned(subscriptionId, self.get(), () -> {
                // Through forget, so this replay's catch-up state goes with its registration. Removing only the
                // registration leaves the reconciliation marker behind, and a later replay for the same id would
                // then read its own history as if it were past it.
                forget(subscriptionId, self.get());
                applyPendingPauseIfAny(subscriptionId);
                if (pairedReader != null) {
                    pairedReader.caughtUpThrough(replayCut.get());
                }
            });
            return true;
        });
        self.set(replay);
        // Registered before the thread starts, so isRunning(id) answers for it the moment subscribe returns rather than
        // whenever the replay thread happens to get scheduled. Synchronized with completeIfStillOwned's own check, so
        // a new registration here can never land in the middle of an old replay's late, id-scoped completion. The
        // per-attempt catch-up state is set inside the same guarded step, so this attempt starts in the history part
        // of its catch-up whatever the previous attempt for the same id left behind.
        synchronized (this) {
            // Created before the id is published and under this monitor, so every later lookup for this id finds
            // it and no write can be the thing that brings it into existence (ADR 131 does the same).
            markerLocks.computeIfAbsent(subscriptionId, id -> new ReentrantLock());
            // On this id's marker lock too, so a fresh attempt cannot take the id while the previous attempt's
            // marker write is still running. Monitor first and the lock second, matching cancelSubscription.
            whileHoldingMarkerLock(subscriptionId, () -> replayingSubscriptions.put(subscriptionId, replay));
        }
        return replay;
    }

    // Called by whoever launched the replay, after it has released this model's monitor, so a start listener that
    // blocks doesn't hold up the lifecycle calls of other ids. Sent before the replay's thread starts, so it precedes
    // anything this attempt delivers. The replay itself is the episode, so a later attempt for the same id starts its
    // own. An attempt that no longer owns the id sends nothing, or its start would arrive after its replacement's.
    private void announceAndStart(String subscriptionId, FutureTask<Boolean> replay) {
        inListenerTurn(subscriptionId, () -> {
            boolean started = false;
            try {
                CatchupListener startListener = startCatchup(subscriptionId, replay);
                if (startListener != null) {
                    startListener.catchupStarted(replay);
                }
                Thread.ofVirtual().name("occurrent-push-catchup-" + subscriptionId).start(replay);
                started = true;
            } finally {
                // A replay that never gets a thread gives the id up for a later start or resume to relaunch
                if (!started) {
                    synchronized (this) {
                        forget(subscriptionId, replay);
                    }
                }
            }
            return null;
        });
    }

    // Null when the attempt no longer owns the id or no listener is registered. After a stop or a shutdown the attempt
    // gives the id up here, so its thread reads no history. A later start(true) or resumeSubscription(id) finds nothing
    // replaying and relaunches the id with its own catchupStarted.
    private synchronized @Nullable CatchupListener startCatchup(String subscriptionId, Future<Boolean> replay) {
        if (!shouldKeepReplaying(subscriptionId, replay)) {
            forget(subscriptionId, replay);
            return null;
        }
        catchupListeners.catchupStarting(subscriptionId);
        return catchupListeners.get(subscriptionId);
    }

    // Decides what to tell under the monitor and tells it after the monitor is released, so a listener that blocks
    // doesn't hold up the lifecycle calls of other ids. The id's turn is taken before the monitor, and calls for one
    // id reach its listener one at a time and in the order they were decided. A caller that holds the monitor would
    // take the two in the opposite order.
    private <T> T inListenerTurn(String subscriptionId, Supplier<T> decideAndTell) {
        assert !Thread.holdsLock(this) : "The listener turn of " + subscriptionId + " is taken while holding the model monitor";
        ListenerTurn turn = listenerTurns.compute(subscriptionId, (__, existing) -> (existing == null ? new ListenerTurn() : existing).enter());
        try {
            synchronized (turn) {
                return decideAndTell.get();
            }
        } finally {
            listenerTurns.computeIfPresent(subscriptionId, (__, current) -> current.leave() ? null : current);
        }
    }

    // Counted only inside the map's compute for the id
    private static final class ListenerTurn {
        private int calls;

        private ListenerTurn enter() {
            calls++;
            return this;
        }

        // Answers whether no call is left
        private boolean leave() {
            return --calls == 0;
        }
    }

    // Waits on the replay's own thread and without the monitor, so a stop(), a start(..), a cancelSubscription(id) or
    // a shutdown() is never held up by it. False once one of them has taken the replay from this attempt, or once the
    // handover refuses for good, which happens when accept(..) fills its live buffer meanwhile. Either is noticed
    // within LiveFeedFence.CHECK_INTERVAL_MILLIS.
    private boolean awaitLiveFeedReady(String subscriptionId, BlockingHandover<CloudEvent, Object> handover,
                                       @Nullable Future<Boolean> replay) throws InterruptedException {
        return liveFeed.liveFeedFence().awaitPass(
                () -> shouldKeepReplaying(subscriptionId, replay) && !handover.refusesPermanently(), LiveFeedFence.WARNING_INTERVAL,
                () -> log.warn("The catch-up of subscription {} is still waiting for liveFeedReady() on the "
                        + "PushSubscriptionModel it wraps, and replays nothing until it is called. The RabbitMQ and "
                        + "Kafka sources call it when they are built. A feeder written by hand calls it once whatever "
                        + "feeds the model is in place. {}", subscriptionId, LiveFeedFence.RETRY_CALLBACK_WARNING));
    }

    // Stopped rather than failed, so the handover is intact, nothing is marked, and the registration is kept. The
    // launcher is kept too, so start(true) replays the whole history again, which is the answer
    // CatchupProjectionFeed.stopCatchUp() already records (ADR 104). Live events in the meantime are dropped rather
    // than refused, per ADR 85: the operator stopped this, and the window closes at start(). Forgetting the replay
    // entry last is what makes "launcher present, nothing replaying" mean stopped. The same holds for a replay stopped
    // while it waited for liveFeedReady(), whose relaunch waits again.
    private boolean leaveStoppedReplay(String subscriptionId, @Nullable Future<Boolean> replay) {
        // Giving up the id and deciding whether a start came first are one step under the monitor. A start(..) or a
        // resumeSubscription(id) either finds the entry still here and leaves the relaunch to this step, or finds it
        // gone and relaunches itself. One that came after the stop and before this step would otherwise return while
        // nothing replays and nothing relaunches.
        FutureTask<Boolean> relaunched = null;
        synchronized (this) {
            // Owned is what completeIfStillOwned checks. A replay a cancelSubscription(id) ended no longer holds the
            // id, and launching here would run a replay a later subscribePaused(id, ..) holds back
            boolean owned = replay != null && replayingSubscriptions.get(subscriptionId) == replay;
            forget(subscriptionId, replay);
            // A start(..), start(false) included, or a resumeSubscription(id) came after the stop, so it overtakes the stop
            if (owned && !stopped && !shuttingDown) {
                relaunched = relaunchInterruptedReplay(subscriptionId);
            }
        }
        if (relaunched != null) {
            announceAndStart(subscriptionId, relaunched);
        }
        return false;
    }

    // Relaunches the replay for subscriptionId if a stop interrupted it, and returns its handle, or null if there was
    // nothing to relaunch. A replay is restartable when its launcher survived and nothing is replaying under that id,
    // which is exactly the state a stop leaves behind.
    //
    // Synchronized because the check and the launch have to be one step. Two callers reaching this together (start and
    // resumeSubscription, or two starts) would otherwise both see nothing replaying and put two replays on one
    // handover, and the replay path folds every event without consulting the de-dup cache, so the history would be
    // applied twice. Lifecycle calls are rare enough that the lock costs nothing.
    // The caller announces and starts the returned replay after releasing the monitor, see announceAndStart.
    private synchronized @Nullable FutureTask<Boolean> relaunchInterruptedReplay(String subscriptionId) {
        Supplier<FutureTask<Boolean>> launch = interruptibleReplays.get(subscriptionId);
        if (launch == null || replayingSubscriptions.containsKey(subscriptionId)) {
            return null;
        }
        // Unpaused here rather than by the caller, so a caller that loses the race above does not leave the
        // subscription unpaused and then try to resume it a second time, which the live feed refuses. A no-op under
        // start(true), which cleared every pause before calling this.
        if (liveFeed.isPaused(subscriptionId)) {
            liveFeed.resumeSubscription(subscriptionId);
        }
        return launch.get();
    }

    private enum AfterInterruptedFailure {RETRY, LEFT, GIVEN_UP}

    // Waits before the retry, twice as long each time, so an interrupt that keeps coming does not spin the thread. The
    // retry runs on the same thread with the interrupt cleared. It is left, with the launcher kept, under a stop or a
    // shutdown, so start(true) or resumeSubscription replays it as it does a replay a stop interrupted, and when a
    // cancelSubscription(id), maybe followed by a subscribe(id, ...), has taken the id or the launcher from it.
    //
    // Bounded, because a handler that interrupts its own thread at the same event on every replay would otherwise
    // apply the history again and again. After that many failures in a row it is given up, with the launcher kept, so
    // the handle subscribe returned throws the failure and resumeSubscription or start(true) replays again.
    private AfterInterruptedFailure afterInterruptedFailure(String subscriptionId, @Nullable Future<Boolean> replay,
                                                            @Nullable Supplier<FutureTask<Boolean>> launch, int failures,
                                                            Throwable failure) {
        boolean retry = failures <= MAX_RETRIES_AFTER_INTERRUPTED_FAILURE;
        if (retry) {
            Duration delay = FIRST_RETRY_DELAY_AFTER_INTERRUPTED_FAILURE.multipliedBy(1L << (failures - 1));
            log.warn("The catch-up of subscription {} failed on an interrupt and is retried in {} ms.",
                    subscriptionId, delay.toMillis(), failure);
            Thread.interrupted();
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                // Cleared by the throw, so the retry still runs on a thread that is not interrupted.
            }
        }
        synchronized (this) {
            boolean owned = replay != null && replayingSubscriptions.get(subscriptionId) == replay
                    && launch != null && interruptibleReplays.get(subscriptionId) == launch;
            if (owned && retry && !stopped && !shuttingDown) {
                return AfterInterruptedFailure.RETRY;
            }
            forget(subscriptionId, replay);
            if (!owned || stopped || shuttingDown) {
                return AfterInterruptedFailure.LEFT;
            }
        }
        log.error("The catch-up of subscription {} failed on an interrupt {} times in a row without reading further "
                + "into the history, and is not retried again. Live events are not applied until "
                + "resumeSubscription or start(true) replays the history.", subscriptionId, failures, failure);
        return AfterInterruptedFailure.GIVEN_UP;
    }

    // Removes this replay's own entry, never one a later subscribe put there under the same id.
    private void forget(String subscriptionId, @Nullable Future<Boolean> replay) {
        if (replay != null) {
            replayingSubscriptions.remove(subscriptionId, replay);
        }
    }

    // The ownership check and the id-scoped write or side effect it guards have to be one step, or a stale replay's
    // own late completion can still act on an id a cancelSubscription(id) plus subscribe(id, ...) already gave to a
    // newer one, even though every keepReplaying() check inside catchUp(..) passed.
    // Synchronized on the same monitor launchReplay's own replayingSubscriptions.put(..) and cancelSubscription's
    // replayingSubscriptions.remove(..) use, for the same reason relaunchInterruptedReplay already is: lifecycle
    // calls are rare enough that the lock costs nothing.
    private synchronized void completeIfStillOwned(String subscriptionId, @Nullable Future<Boolean> replay, Runnable completion) {
        if (replay != null && replayingSubscriptions.get(subscriptionId) == replay) {
            completion.run();
        }
    }

    // The ownership check and the marker write as one step, on this id's lock rather than on the model monitor.
    // Same atomicity, since cancelSubscription and subscribe take the same lock before they move the id. What the
    // model monitor no longer does is hold every other lifecycle call for as long as a checkpoint store takes to
    // answer, so stop, start, pause and resume get through while a write is in flight. A cancelSubscription for
    // the same id is the exception, since it waits for the write and holds the monitor while waiting, so anything
    // arriving behind such a cancel waits with it.
    //
    // A ReentrantLock rather than the monitor, because this runs on the replay's virtual thread and the write can
    // block on storage. Blocking inside synchronized holds the platform thread underneath for that whole span
    // (ADR 131). The lock is taken without the model monitor held, and every lifecycle call takes the monitor
    // first and this second, so the two are always acquired in that order.
    private void markIfStillOwned(String subscriptionId, @Nullable Future<Boolean> replay) {
        ReentrantLock lock = markerLocks.get(subscriptionId);
        if (lock == null) {
            // Only a registration creates one, and a replay cannot reach this without having been registered, so
            // there is nothing this attempt could be entitled to mark.
            return;
        }
        lock.lock();
        try {
            if (replay != null && !shuttingDown && !stopped && replayingSubscriptions.get(subscriptionId) == replay) {
                markCaughtUp(subscriptionId);
            }
        } finally {
            lock.unlock();
        }
    }

    // Held across a lifecycle call that moves an id, so it waits for a marker write already running for that id
    // rather than taking the id from under it. Takes a lock only when one exists and never creates one, so an id
    // this model has never registered adds nothing to the registry. A registration creates the lock before it
    // publishes the id, both under this monitor, so a missing lock here means the id was never registered and
    // there is nothing to wait for. Creating it lazily at the write instead would not be safe: a get can return
    // null while a computeIfAbsent for the same key is still in flight, and the two would then run unserialized.
    private void whileHoldingMarkerLock(String subscriptionId, Runnable action) {
        ReentrantLock lock = markerLocks.get(subscriptionId);
        if (lock == null) {
            // Package-private and a no-op in production. Lets a test stand where a lock does not exist yet, which
            // is the only moment a write could start behind a lifecycle call's back if the write did not take the
            // monitor to start.
            betweenMarkerLockLookupAndAction.run();
            action.run();
            return;
        }
        lock.lock();
        try {
            action.run();
        } finally {
            lock.unlock();
        }
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this
    // model's contract.
    void runBeforeCompletingCatchup(Runnable hook) {
        this.beforeCompletingCatchup = Objects.requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes.
    void runBetweenMarkerLockLookupAndAction(Runnable hook) {
        this.betweenMarkerLockLookupAndAction = Objects.requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes.
    void runBetweenPauseCheckAndPause(Runnable hook) {
        this.betweenPauseCheckAndPause = Objects.requireNonNull(hook, "hook cannot be null");
    }

    // An unconfirmed marker can be left by a catch-up that failed, so a start that finds one replays the history
    private boolean isAlreadyCaughtUp(String subscriptionId) {
        if (catchupMarker == null) {
            return false;
        }
        Checkpoint stored = catchupMarker.read(subscriptionId);
        return stored != null && !CatchupMarkers.isUnconfirmed(stored);
    }

    // Saved unconfirmed first, since a save that throws may still have stored the marker. The drain delivered every
    // held live event before this runs, so an error from the confirming save is only logged.
    private void markCaughtUp(String subscriptionId) {
        if (catchupMarker != null) {
            // The stored position marks that the catch-up replay completed at this head, not a live resume watermark.
            long head = reader.currentPosition();
            CheckpointWriteCondition writeCondition = writeConditionFor(subscriptionId);
            catchupMarker.save(subscriptionId, CatchupMarkers.unconfirmed(head), writeCondition);
            try {
                catchupMarker.save(subscriptionId, GlobalCheckpoint.of(head), writeCondition);
            } catch (Exception e) {
                log.warn("Could not confirm the catch-up marker of subscription {}, so the next catch-up of it may replay its whole history.", subscriptionId, e);
            }
        }
    }

    // A version from writeVersionSource stamps notOlderThan. An empty answer or no source stamps any(). Always the
    // 3-arg save, never a choice between two.
    private CheckpointWriteCondition writeConditionFor(String subscriptionId) {
        if (writeVersionSource == null) {
            return CheckpointWriteCondition.any();
        }
        OptionalLong version = writeVersionSource.writeVersion(subscriptionId);
        return version.isPresent() ? CheckpointWriteCondition.notOlderThan(version.getAsLong()) : CheckpointWriteCondition.any();
    }

    /**
     * Whether the replay for {@code subscriptionId} should keep going: the model is neither shutting down nor stopped,
     * and the subscription has not been cancelled out from under it.
     */
    private boolean shouldKeepReplaying(String subscriptionId, @Nullable Future<Boolean> replay) {
        return !shuttingDown && !stopped && replay != null && replayingSubscriptions.get(subscriptionId) == replay;
    }

    // Checked against the live feed rather than applied blindly. A stop landing between the last replayed event and
    // here already paused everything, and pausing again throws, which would report a catch-up that actually finished
    // as a failure.
    private void applyPendingPauseIfAny(String subscriptionId) {
        if (pauseRequestedDuringReplay.remove(subscriptionId) != null && liveFeed.isRunning(subscriptionId)) {
            // Stands between the check and the call it guards, which is the only place a stop could get between
            // them. A no-op in production.
            betweenPauseCheckAndPause.run();
            liveFeed.pauseSubscription(subscriptionId);
        }
    }

    // --- Life cycle. The live feed owns delivery, so most of this is a fan-out; what this model adds is an answer for
    // the window where a replay is in flight, which the live feed cannot give because it is buffering rather than
    // delivering. ---

    /**
     * Stops the live feed and any catch-up replay still in flight. Reversible: a stopped replay keeps its registration
     * on the live feed and is replayed from the beginning by {@link #start(boolean) start(true)} or
     * {@link #resumeSubscription(String)}, because a stop is not a failure.
     * That is the decision {@code CatchupProjectionFeed.stopCatchUp()} already records, ported here rather than
     * re-derived (ADR 104).
     * <p>
     * A replay this interrupts marks nothing, and neither does one that had already read its last event, since the
     * marker step asks whether this model is stopped before it writes. What a stop cannot do is call off a write
     * that has already begun, because that would mean waiting for a checkpoint store here. Such a marker stands,
     * and the subscription it belongs to is caught up rather than replayed again, since the attempt that wrote it
     * had read the whole history and held the id when the write began.
     * <p>
     * The events buffered during the replay are delivered before the marker is written, and the delivery asks whether
     * this model is stopped before each event and once more before it goes live. A stop it finds ends the delivery and
     * writes no marker. The events not yet delivered stay buffered for the catch-up that
     * {@link #start(boolean) start(true)} or {@link #resumeSubscription(String)} runs.
     * <p>
     * A replay that waits for {@link PushSubscriptionModel#liveFeedReady()} sees the stop at its next check, within
     * 50 ms, and ends without a replay or a marker. A {@link #start(boolean)}, {@code start(false)} included, or a
     * {@link #resumeSubscription(String)} made before a replay this stop reached has given up its subscription id
     * overtakes the stop, and the subscription is caught up without another call.
     * <p>
     * Live events fed while stopped are dropped rather than refused, the dropped-not-deferred contract every stopped
     * subscription model has (ADR 85). That is bounded here only because the stop is reversible: the window closes at
     * {@code start(..)} or {@code resumeSubscription(..)}. In paired mode, described on this class,
     * nothing is dropped, and a subscription handles the events written while it was stopped once it runs again.
     */
    @Override
    public synchronized void stop() {
        stopped = true;
        liveFeed.stop();
    }

    /**
     * Starts the live feed and, when {@code resumeSubscriptionsAutomatically}, replays the history again for every
     * subscription whose catch-up {@link #stop()} interrupted.
     * <p>
     * A replay that a {@link #stop()} reached and that hasn't given up its subscription id yet is overtaken by this
     * call, {@code start(false)} included, and replays again, once {@link PushSubscriptionModel#liveFeedReady()} has
     * been called.
     * <p>
     * A stop is not a failure, so nothing was marked and the replay starts from the beginning rather than from a
     * cursor this model does not keep. Under {@code start(false)} the replays that gave up their id before this call
     * are left for {@link #resumeSubscription(String)} to pick up one at a time, which is what "do not resume
     * subscriptions automatically" has to mean for a subscription whose catch-up is the thing that was stopped.
     * <p>
     * If the {@link CatchupListener} throws while a replay is relaunched, this call throws that exception and that
     * replay doesn't run. The other relaunched replays still run. A later {@code start(true)} or
     * {@link #resumeSubscription(String)} tries the failed one again.
     */
    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        Map<String, FutureTask<Boolean>> relaunched = new LinkedHashMap<>();
        synchronized (this) {
            stopped = false;
            // Before the replays, so the registrations they hand over to are unpaused by the time one finishes.
            liveFeed.start(resumeSubscriptionsAutomatically);
            if (resumeSubscriptionsAutomatically) {
                // Skips an id already replaying, so a start() while a replay is in flight does not put a second replay
                // on the same handover.
                for (String subscriptionId : interruptibleReplays.keySet()) {
                    FutureTask<Boolean> replay = relaunchInterruptedReplay(subscriptionId);
                    if (replay != null) {
                        relaunched.put(subscriptionId, replay);
                    }
                }
            }
            pairedReaders.values().forEach(PairedReader::wake);
        }
        // Every relaunched replay holds its id by now, so one whose listener throws doesn't stop the others from running
        Throwable firstFailure = null;
        var pending = relaunched.entrySet().iterator();
        try {
            while (pending.hasNext()) {
                Map.Entry<String, FutureTask<Boolean>> replay = pending.next();
                try {
                    announceAndStart(replay.getKey(), replay.getValue());
                } catch (RuntimeException | Error e) {
                    if (firstFailure == null) {
                        firstFailure = e;
                    } else if (e != firstFailure) {
                        // Two listeners can throw the same instance, and addSuppressed refuses to add an exception to itself
                        firstFailure.addSuppressed(e);
                    }
                }
            }
        } finally {
            // A listener written in Kotlin can throw a checked exception that ends the loop early. The ids the loop
            // never reached are given up here, for a later start(true) or resumeSubscription(id) to relaunch
            synchronized (this) {
                pending.forEachRemaining(replay -> forget(replay.getKey(), replay.getValue()));
            }
        }
        if (firstFailure instanceof Error error) {
            throw error;
        }
        if (firstFailure != null) {
            throw (RuntimeException) firstFailure;
        }
    }

    @Override
    public boolean isRunning() {
        return !replayingSubscriptions.isEmpty() || liveFeed.isRunning();
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return replayingSubscriptions.containsKey(subscriptionId) || liveFeed.isRunning(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        return pauseRequestedDuringReplay.containsKey(subscriptionId) || liveFeed.isPaused(subscriptionId);
    }

    @Override
    public Set<String> subscriptionIds() {
        // A subscription is registered on the live feed before its replay is recorded, and the replay is only forgotten
        // when the live feed either keeps the registration or loses it too, so the live feed knows every id this model
        // knows. That is why this does not also read replayingSubscriptions, unlike isRunning.
        return liveFeed.subscriptionIds();
    }

    /**
     * This model calls {@code catchupStarted} and {@code historyRead} without holding its own lock, one call at a time
     * for each id. {@code catchupStarted} runs on the thread that called {@code subscribe}, {@code start} or
     * {@code resumeSubscription}, before the replay starts, and an exception it throws comes back from that call. When
     * a {@code start} or a {@code resumeSubscription} overtakes a replay that a {@code stop} reached, the relaunch and
     * its {@code catchupStarted} run on that replay's own thread instead.
     * <p>
     * A listener that blocks holds up the call that launched the replay and the catch-up of its own id, and the
     * lifecycle methods for other ids go on. A {@code start} that relaunches several replays tells their listeners one
     * after the other, so a listener that blocks there also holds up the replays after it. A call can reach the
     * listener after a {@code cancelSubscription} or a {@code stop} that started later has returned.
     */
    @Override
    public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        // A stopped or paused id counts as not running here, also while a replay from before the stop or the pause holds it
        catchupListeners.add(subscriptionId, listener, !stopped && !isPaused(subscriptionId) && isRunning(subscriptionId));
        return true;
    }

    @Override
    public void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        catchupListeners.remove(subscriptionId, listener);
    }

    /**
     * Whether {@code subscriptionId} is still replaying history and has not yet handed over to the live feed. Here
     * {@link #isRunning(String)} is {@code true} throughout the replay, matching what an event-store catch-up model
     * reports, which is why the handover needs an answer of its own.
     */
    @Override
    public boolean isCatchingUp(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        return replayingSubscriptions.containsKey(subscriptionId);
    }

    /**
     * Pauses {@code subscriptionId}, or records that a pause was asked for when its replay is still running, since
     * a replay does not go through the live feed and pausing there would report a subscription paused while its
     * history keeps being handled. A recorded pause is applied at the handover.
     */
    @Override
    public synchronized void pauseSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        if (replayingSubscriptions.containsKey(subscriptionId)) {
            // The live feed would accept the pause, but the replay does not go through it, so pausing there now would
            // report the subscription paused while its history keeps folding. Record it and apply it at the handover.
            pauseRequestedDuringReplay.put(subscriptionId, true);
        } else {
            liveFeed.pauseSubscription(subscriptionId);
        }
    }

    /**
     * Resumes {@code subscriptionId}. When {@link #stop()} interrupted its catch-up, or it was subscribed while this
     * model was stopped, its history is replayed from the beginning.
     * <p>
     * After a {@link #stop()} this also starts this model again, so no {@link #start(boolean)} is needed first.
     * <p>
     * A call made before a replay the stop reached has given up its subscription id overtakes the stop, as
     * {@link #start(boolean)} does. Waiting on the handle returned then doesn't tell when that replay has ended. Ask
     * {@link #isCatchingUp(String)}.
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        FutureTask<Boolean> relaunched;
        synchronized (this) {
            relaunched = relaunchInterruptedReplay(subscriptionId);
            @Nullable Subscription resumed = relaunched == null ? resumeWithoutReplay(subscriptionId) : null;
            // The live feed runs again once it has resumed the subscription, so this model does too, or the replay would
            // end at once while the subscription reads as running. After the resume, so one the live feed refuses leaves
            // the model stopped. The live feed takes one subscription, so no other one is let run by this.
            stopped = false;
            if (resumed != null) {
                return resumed;
            }
            // Its catch-up was interrupted by a stop, so resuming it means replaying the history again, since this
            // model keeps no replay cursor to resume from.
            pauseRequestedDuringReplay.remove(subscriptionId);
        }
        announceAndStart(subscriptionId, relaunched);
        return new CatchingUpSubscription(subscriptionId, relaunched);
    }

    private synchronized Subscription resumeWithoutReplay(String subscriptionId) {
        if (pauseRequestedDuringReplay.remove(subscriptionId) != null) {
            // Paused and resumed while its replay was still running, so the live feed was never told and has nothing to
            // resume. Dropping the request is the whole of it, but hand back a handle that still tracks the replay
            // rather than one that claims to be started.
            Future<Boolean> replay = replayingSubscriptions.get(subscriptionId);
            if (replay != null) {
                // Only a stop() after the pause has paused it there, and the replay hands over to the live feed
                if (liveFeed.isPaused(subscriptionId)) {
                    liveFeed.resumeSubscription(subscriptionId);
                }
                return new CatchingUpSubscription(subscriptionId, replay);
            }
            // The replay finished between dropping the request and looking it up, so whether the handover managed to
            // apply the pause first is a race. Resume only if it actually landed, since the live feed refuses to
            // resume a subscription it never paused.
            return liveFeed.isPaused(subscriptionId)
                    ? liveFeed.resumeSubscription(subscriptionId)
                    : new CatchingUpSubscription(subscriptionId, CompletableFuture.completedFuture(true));
        }
        Subscription resumed = liveFeed.resumeSubscription(subscriptionId);
        PairedReader pairedReader = pairedReaders.get(subscriptionId);
        if (pairedReader != null) {
            pairedReader.wake();
        }
        return resumed;
    }

    @Override
    public synchronized void cancelSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        // On this id's marker lock as well as the monitor, so a cancel arriving while that id's marker write is
        // running waits for the write rather than taking the id from under it. Monitor first and the lock second,
        // the one order every caller uses.
        whileHoldingMarkerLock(subscriptionId, () -> {
            // First, so a delete that throws changes nothing, the subscription stays as it was, and a cancel tried
            // again does all of it. Under the monitor, which is what orders it before any subscribe for the id, whose
            // replay then finds no marker. So stop() and every other lifecycle call wait for one delete, as they wait
            // behind a cancel that waits for a marker write already running. Under the same lock as the replay's own marker write, which finds the
            // replay gone once this cancel is done and writes nothing.
            if (catchupMarker != null) {
                catchupMarker.delete(subscriptionId);
            }
            uninstall(subscriptionId);
        });
    }

    // Removes everything subscribe installs for the id. Call holding the monitor, so no subscribe for the id sees it
    // half removed
    private void uninstall(String subscriptionId) {
        // Removing the replay entry is what stops a replay in flight, since shouldKeepReplaying reads this map
        replayingSubscriptions.remove(subscriptionId);
        pauseRequestedDuringReplay.remove(subscriptionId);
        // Nothing is kept to launch again. For a cancel this is also the recovery from a failed catch-up, freeing the
        // id and releasing the registration that was refusing (ADR 104)
        interruptibleReplays.remove(subscriptionId);
        handoversBySubscriptionId.remove(subscriptionId);
        liveFeed.cancelSubscription(subscriptionId);
        PairedReader pairedReader = pairedReaders.remove(subscriptionId);
        if (pairedReader != null) {
            pairedReader.close();
        }
    }

    /**
     * Stops every replay still in flight and waits for them to unwind before shutting the live feed down.
     * <p>
     * The waiting is the point. A replay runs on its own thread, so without it a context that is closing would leave
     * one folding into a store that is closing with it, surfacing as an error from a thread nobody owns. A replay
     * notices the shutdown at its next event, so the wait is normally brief. It gives up after five seconds anyway,
     * because the fold is application code and may never return.
     * <p>
     * In paired mode, described on this class, it releases the store for deletes and updates before it returns.
     */
    @Override
    public void shutdown() {
        stopReplaysThen(() -> {
            handoversBySubscriptionId.clear();
            liveFeed.shutdown();
        });
    }

    @Override
    public void shutdownKeepingLiveFeed() {
        stopReplaysThen(() -> {
            // Under the monitor, so a subscribe has either added its id here or has not registered on the feed yet
            synchronized (this) {
                handoversBySubscriptionId.keySet().forEach(liveFeed::cancelSubscription);
                handoversBySubscriptionId.clear();
            }
        });
    }

    private void stopReplaysThen(Runnable releaseLiveFeed) {
        // Under the monitor a paired subscribe claims the store under, so a subscribe has either installed its reader,
        // which is closed below, or is refused before it claims the store
        synchronized (this) {
            shuttingDown = true;
        }
        awaitReplays(SHUTDOWN_REPLAY_TIMEOUT);
        replayingSubscriptions.clear();
        catchupListeners.clear();
        pauseRequestedDuringReplay.clear();
        // Unlike stop(), a shutdown keeps nothing to launch again: it drops the registrations too.
        interruptibleReplays.clear();
        // markerLocks is deliberately not cleared. A replay that outlived the wait above may still hold one, and
        // dropping the map would not release it, it would only hand the next caller for that id a different lock
        // and lose the exclusion the write is relying on.
        releaseLiveFeed.run();
        // Under the monitor, which a cancel holds while it removes and closes a reader, so a reader a cancel has
        // removed is closed before this returns
        synchronized (this) {
            pairedReaders.values().forEach(PairedReader::close);
            pairedReaders.clear();
        }
    }

    private void awaitReplays(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        for (Future<Boolean> replay : replayingSubscriptions.values()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return;
            }
            try {
                replay.get(remaining, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (TimeoutException e) {
                return;
            } catch (ExecutionException e) {
                // Already reported to whoever waited on this subscription, and a shutdown has nowhere useful to put it.
            }
        }
    }

    // One thread for the whole model wakes every paired reader each PAIRED_READER_TICK, so a commit whose notification
    // never came, or a fold that failed, is read again without waiting for the next write. It ends at shutdown.
    private void startTickIfNeeded() {
        if (!tickStarted.compareAndSet(false, true)) {
            return;
        }
        Thread.ofVirtual().name("occurrent-paired-reader-tick").start(() -> {
            while (!shuttingDown) {
                try {
                    Thread.sleep(PAIRED_READER_TICK);
                } catch (InterruptedException e) {
                    return;
                }
                pairedReaders.values().forEach(PairedReader::wake);
            }
        });
    }

    // Reads one paired subscription's events from the store once its catch-up is done, in position order, from a
    // cursor of its own, and folds them through the subscription's handover. Only this reader moves the cursor, and
    // only past an event that is folded, or that the filter leaves out, so an event committed while the subscription is
    // stopped or paused is read as soon as it runs again, and a fold that throws is tried again rather than skipped.
    // Every position up to the store's current one is readable when it is read, so a read up to it leaves no event
    // behind. A commit from the store, a start, a resume and the tick all wake it, and one thread at a time scans.
    private final class PairedReader {
        private static final int READ_BATCH = 1000;
        private static final Duration MAX_RETRY_DELAY = Duration.ofSeconds(10);

        private final String subscriptionId;
        private final BlockingHandover<CloudEvent, Object> handover;
        private final Filter filter;
        private final Runnable releaseClaim;
        private final AtomicBoolean requested = new AtomicBoolean();
        private final AtomicBoolean scanning = new AtomicBoolean();
        final Runnable wake = this::wake;
        // The position up to which every event is folded or filtered out, or -1 until the catch-up hands over the
        // position it replayed up to. Guarded by this
        private long cursor = -1;
        // Written and read only by the scanning thread
        private int failuresInARow;
        private long retryAtNanos;
        private volatile boolean closed;

        PairedReader(String subscriptionId, BlockingHandover<CloudEvent, Object> handover, Filter filter, Runnable releaseClaim) {
            this.subscriptionId = subscriptionId;
            this.handover = handover;
            this.filter = filter;
            this.releaseClaim = releaseClaim;
            this.retryAtNanos = System.nanoTime();
        }

        void caughtUpThrough(long replayedUpTo) {
            synchronized (this) {
                cursor = Math.max(cursor, replayedUpTo);
            }
            wake();
        }

        void wake() {
            requested.set(true);
            if (!closed && scanning.compareAndSet(false, true)) {
                Thread.ofVirtual().name("occurrent-paired-reader-" + subscriptionId).start(this::scanWhileRequested);
            }
        }

        // A wake that comes while a scan runs makes it scan again, and one that comes as it ends starts it again
        private void scanWhileRequested() {
            while (true) {
                try {
                    while (requested.getAndSet(false) && !closed) {
                        scan();
                    }
                } finally {
                    scanning.set(false);
                }
                if (closed || !requested.get() || !scanning.compareAndSet(false, true)) {
                    return;
                }
            }
        }

        private void scan() {
            while (mayFold()) {
                long from;
                synchronized (this) {
                    from = cursor;
                }
                long cut = reader.currentPosition();
                if (cut <= from) {
                    return;
                }
                long upTo = Math.min(cut, from + READ_BATCH);
                List<CloudEvent> events;
                try (Stream<CloudEvent> read = readHistory(filter, PositionRange.between(from, upTo))) {
                    events = read.toList();
                }
                for (CloudEvent event : events) {
                    if (!fold(event)) {
                        return;
                    }
                    advanceTo(readablePosition(event));
                }
                advanceTo(upTo);
            }
        }

        // False leaves the event at the cursor, for a later wake to fold
        private boolean fold(CloudEvent event) {
            if (!mayFold()) {
                return false;
            }
            try {
                // Live by the time this runs, so the handover folds the event on this thread, answers false when the
                // same event is being folded elsewhere, or refuses when a catch-up stopped it in between
                boolean folded = handover.acceptReportingDelivery(event);
                if (folded) {
                    failuresInARow = 0;
                    liveFeed.observePairedDelivery(event);
                }
                return folded;
            } catch (Throwable e) {
                if (e instanceof BlockingHandover.PreDispatchRefusalException refusal && refusal.refusedCallTo(handover)
                        && !handover.isReadyForLiveDelivery()) {
                    // Stopped since mayFold, so the event stays at the cursor for the catch-up that takes over
                    return false;
                }
                if (handover.refusesPermanently()) {
                    // The catch-up failed for good and logged why, and nothing folds from now on
                    return false;
                }
                failuresInARow++;
                Duration delay = FIRST_RETRY_DELAY_AFTER_INTERRUPTED_FAILURE.multipliedBy(1L << Math.min(failuresInARow - 1, 16));
                if (delay.compareTo(MAX_RETRY_DELAY) > 0) {
                    delay = MAX_RETRY_DELAY;
                }
                retryAtNanos = System.nanoTime() + delay.toNanos();
                log.error("Subscription {} failed to handle the event with id {} at position {}, and it is tried again in {} ms. "
                                + "Events after it wait until it is handled.", subscriptionId, event.getId(), readablePosition(event),
                        delay.toMillis(), e);
                return false;
            }
        }

        private void advanceTo(long position) {
            synchronized (this) {
                cursor = Math.max(cursor, position);
            }
        }

        private boolean mayFold() {
            boolean cursorKnown;
            synchronized (this) {
                cursorKnown = cursor >= 0;
            }
            // The live feed's own state, so a subscription resumed while the model is stopped runs again
            return cursorKnown && !closed && !shuttingDown && System.nanoTime() - retryAtNanos >= 0
                    && liveFeed.isRunning(subscriptionId) && handover.isReadyForLiveDelivery();
        }

        // A handler call already past mayFold still runs, as a live delivery already routed does
        void close() {
            closed = true;
            releaseClaim.run();
            liveFeed.detachPairedReader(wake);
        }
    }

    /**
     * A subscription whose catch-up is running on its own thread. {@code waitUntilStarted} is the only thing that joins
     * it, which is what lets a caller choose to keep the replay off the startup path.
     * <p>
     * It tracks the one replay it was created for. A replay that {@link #stop()} interrupted answers {@code false}
     * here and keeps answering {@code false} after {@link #start(boolean)} or {@link #resumeSubscription(String)}
     * launches a fresh one, since this handle cannot see it. Ask {@link #isCatchingUp(String)} or
     * {@link #isRunning(String)} about a restarted replay. The handle {@link #resumeSubscription(String)} hands back
     * tracks the fresh replay only when the stopped one had already given up the subscription id.
     */
    private record CatchingUpSubscription(String id, Future<Boolean> replay) implements Subscription {
        @Override
        public boolean waitUntilStarted(Duration timeout) {
            Timeout safeTimeout = DurationToTimeoutConverter.convertDurationToTimeout(timeout);
            try {
                // false when the replay was stopped rather than finished: not started, but not a failure either.
                return replay.get(safeTimeout.timeout(), safeTimeout.timeUnit());
            } catch (TimeoutException e) {
                return false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } catch (ExecutionException e) {
                // Rethrown rather than reported as false, unlike the event-store catch-up's handle. A projection's
                // runner discards this return value, so swallowing a replay failure would start an application whose
                // read model is silently empty.
                switch (e.getCause()) {
                    case RuntimeException cause -> throw cause;
                    case Error cause -> throw cause;
                    case null, default -> throw new IllegalStateException("The catch-up for subscription '" + id + "' failed", e.getCause());
                }
            }
        }
    }

    // A CloudEvent is identified by its id and source together, so the same id from two producers is two events.
    // Null for an event with no id, which the handover refuses.
    private record CloudEventKey(String id, URI source) {
        private static @Nullable CloudEventKey of(CloudEvent event) {
            String id = event.getId();
            return id == null ? null : new CloudEventKey(id, event.getSource());
        }
    }

    // A paired store gives each event it holds a position of its own, while its id and source are unique only within
    // a stream. Null for an event with no position, which the handover refuses.
    private record StoredPosition(long position) {
        private static @Nullable StoredPosition of(CloudEvent event) {
            long position = readablePosition(event);
            return position <= 0 ? null : new StoredPosition(position);
        }
    }
}
