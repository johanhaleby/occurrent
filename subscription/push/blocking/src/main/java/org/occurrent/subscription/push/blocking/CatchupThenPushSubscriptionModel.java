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
import org.occurrent.subscription.internal.HandoverMessages;
import org.occurrent.subscription.internal.ReplayFilters;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.*;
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
 * built, so a source built after this model's {@code subscribe} still gets every event the replay doesn't read. A
 * Kafka source whose {@code auto.offset.reset} is set to {@code latest} is the exception, since it skips the records
 * published before its first poll, as the {@code KafkaCloudEventSource} builder's javadoc says. While
 * it waits, this model logs a warning every 10 seconds that names the call, and
 * {@link #isReadyForLiveDelivery(String)} answers {@code false}. A {@link #stop()}, a
 * {@link #cancelSubscription(String)} or a {@link #shutdown()} ends the wait without a replay or a marker, and a
 * replay launched again after that waits again. The subscription is on the live feed while it waits, so events fed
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
 *       and they count the retries from zero again.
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
 *         <li>Fed from an event store's write path through {@link PushSubscriptionModel#accept(Iterable)}, which is
 *             supported only for the in-memory event store, nothing records which live events the subscription has
 *             handled. A crash before the handler has run loses the event from the in-memory event store too, so
 *             after a crash the store never holds an event the subscription missed. With a durable event store,
 *             such as MongoDB, use a durable subscription, or a broker as described above. The amendment to ADR 133
 *             records why.</li>
 *       </ul></li>
 *   <li>A one-shot <strong>catch-up-complete marker</strong> (an optional {@link CheckpointStorage}) records that the
 *       replay finished, so a restart skips it and lets the broker resume. The stored value marks completion, it is not
 *       a live resume position. Correctness across a restart then depends on the broker retaining the backlog for an
 *       offline consumer (a durable queue with a preserved offset). If the marker is lost or absent, the projection is
 *       caught up again. The marker is stored under the subscription id alone, and any checkpoint stored under that id
 *       counts as the marker, a durable subscription's for example, so do not give a durable subscription and this
 *       model the same id in the same storage.
 *       {@link #cancelSubscription(String)} deletes the marker, as clean-up. It deletes the marker before anything
 *       else, so a delete that throws cancels nothing, and the cancel can be tried again. A delete the store loses, or
 *       a marker write it applies after the delete, leaves a marker stored, and the next subscribe of the id then skips
 *       its replay. So a projection that has to be rebuilt, or whose filter changes, subscribes under a new id.
 *       Under a new id the subscription starts from the beginning of the history and repeats everything its handler
 *       does, the records it writes, the commands it dispatches and the messages it sends. Stop every instance on the
 *       old id before the first one on the new id starts. Stopping them doesn't prevent the repeats. With more than one
 *       instance, what else a new id needs depends on where each instance keeps what it builds and which broker queue
 *       or consumer group it consumes, as
 *       <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
 *       upgrade guide</a> describes.
 *       ADR 179 decides that the reactor stack reads its marker as a position to resume after instead of as done.</li>
 * </ul>
 * Only stream and capability-agnostic subscription filters can be replayed (their plain {@link Filter} drives the
 * position-ordered read). A DCB subscription filter is rejected, since a DCB boundary needs a different replay read.
 * <p>
 * The catch-up-then-live coordination itself (the buffer, the de-dup cache, and the drain-then-mark ordering) is
 * delegated per-subscription to {@link BlockingHandover}, shared with {@code CatchupProjectionFeed}.
 */
@NullMarked
public class CatchupThenPushSubscriptionModel implements SubscriptionModel, IntrospectableSubscriptions, ReplayAwareSubscriptions {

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

    // Launches a subscription's replay. A replay launched in place of one a stop reached is given that one, and waits
    // for it to end before it reads anything.
    private interface ReplayLauncher {
        Future<Boolean> launch(@Nullable Future<Boolean> stoppedReplay);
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

    private final PositionOrderedReader reader;
    private final PushSubscriptionModel liveFeed;
    private final @Nullable CheckpointStorage catchupMarker;
    private final CatchupThenLiveOptions options;
    private final @Nullable CheckpointWriteVersionSource writeVersionSource;

    // Set by stop(), cleared by start(...). Read by the replay so stopping the model interrupts a replay in flight, not
    // just the live feed the replay has not handed over to yet.
    private volatile boolean stopped = false;
    // Every replay a stop() found in flight, kept until it ends or a resumeSubscription(id) takes its id. Nothing takes
    // the mark back, since the replay's read of the history can predate an event the stopped live feed dropped. The
    // flag above can't tell a replay a stop reached from one launched after it, since a start(..) clears it, so a
    // replay parked between two checks, in its wait for liveFeedReady() or in a slow handler, would otherwise run on
    // after a stop() and a start(false) that both came while it was parked. Added and removed under the monitor.
    private final Set<Future<Boolean>> replaysAStopReached = ConcurrentHashMap.newKeySet();
    // Whether the most recent start(..) asked for subscriptions to be resumed automatically. A replay that a stop
    // interrupted relaunches itself only when that answer is yes, since start(false) means the operator wants to
    // pick each subscription back up through resumeSubscription rather than have them all come back at once.
    private boolean startResumesSubscriptionsAutomatically = false;
    private volatile boolean shuttingDown = false;
    // Subscriptions whose replay is running. The live feed cannot answer for them: it knows the id (this model
    // registers there first) but it is buffering rather than delivering, so it would report a subscription that is
    // not yet folding anything as running.
    private final ConcurrentMap<String, Future<Boolean>> replayingSubscriptions = new ConcurrentHashMap<>();
    // Who to tell about each id's catch-up boundaries, registered before the subscription that produces them. Kept
    // until this model shuts down, since the registration outlives any one catch-up: a stop and start, a resume, or
    // a cancel and re-subscribe all run another catch-up for the same id, and a recorder that stopped being told
    // would record that catch-up's history as though it were live.
    private final ConcurrentMap<String, CatchupListener> catchupListeners = new ConcurrentHashMap<>();
    // A pause asked for while a replay is in flight. The replay itself keeps running, since resuming it would mean
    // persisting the exact replay cursor, which this model does not do. Applied at the handover instead.
    private final ConcurrentMap<String, Boolean> pauseRequestedDuringReplay = new ConcurrentHashMap<>();
    // How to launch a subscription's replay again, kept only while there is a replay worth launching. Removed once one
    // finishes (nothing left to replay), once one fails (it is refusing, not stopped, and restarting it would turn a
    // loud refusal into a restart loop), and on cancel or shutdown. What is left is exactly the replays a stop
    // interrupted and those given up after failing on an interrupt, which start(true) and resumeSubscription bring
    // back. Without this a stop during a replay was permanent, because the replay is the only thing that reaches the
    // handover (ADR 104).
    private final ConcurrentMap<String, ReplayLauncher> interruptibleReplays = new ConcurrentHashMap<>();
    // The handover backing each subscription id currently registered here, so isReadyForLiveDelivery(String) can ask
    // the one component that actually owns the buffer rather than track readiness separately. Populated once, in
    // subscribe(), and kept for the id's whole lifetime (a stop-then-relaunch reuses the same handover), removed only
    // by cancelSubscription and shutdown.
    private final ConcurrentMap<String, BlockingHandover<CloudEvent, CloudEventKey>> handoversBySubscriptionId = new ConcurrentHashMap<>();
    // One lock per subscription id, so the marker read, write and delete and the lifecycle calls that move the id are
    // one step against each other without the model monitor being held across a checkpoint store call. The first
    // call that touches an id creates its lock, a cancel included, so a cancel and a first subscribe of the same id
    // always meet on it. The order is this lock first and the model monitor second, never the other way round.
    // Entries outlive the subscription, which is the same trade ADR 131 made, since a subscription id is
    // application-defined and low-cardinality, so slow growth over a model's lifetime is cheaper than reference
    // counting a key space that does not need it.
    private final ConcurrentMap<String, ReentrantLock> markerLocks = new ConcurrentHashMap<>();
    // Ids whose stored marker doesn't count, because a stop reached the replay that wrote it before the write had
    // finished. The stopped live feed can have dropped an event since that replay's read, so the replay that takes its
    // place reads the history again. Added and removed on the id's marker lock. Kept in memory only, since after a
    // restart a broker redelivers what the stopped feed refused, and the in-memory event store, the one store whose
    // writes are fed straight in, is empty again.
    private final Set<String> markersWrittenAcrossAStop = ConcurrentHashMap.newKeySet();
    // Each id's latest catchupStarted call, done or still to come. A replay waits for the one before its own before it
    // makes its own, so the listener hears the replays of an id in the order they took it, with no lock held.
    private final ConcurrentMap<String, CompletableFuture<Void>> catchupStartedCalls = new ConcurrentHashMap<>();
    // Runs just before a successful catch-up's guarded completion step. Exists so a test can stand there, which
    // nothing outside this model can.
    private volatile Runnable beforeCompletingCatchup = () -> {
    };
    // Runs between the live feed being asked whether it is running and being told to pause. Exists so a test can
    // put a stop exactly there, which nothing outside this model can.
    private volatile Runnable betweenPauseCheckAndPause = () -> {
    };
    // Runs when a stopped replay has decided to leave and still holds its id. Exists so a test can stand there, which
    // nothing outside this model can.
    private volatile Runnable beforeLeavingStoppedReplay = () -> {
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

        BlockingHandover<CloudEvent, CloudEventKey> handover = BlockingHandover.create(action, CloudEventKey::of, options, "subscription", subscriptionId);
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

        // Kept rather than launched once, so a replay a stop interrupts can be launched again over the same handover.
        // The handover has to be the same one: it holds the live buffer and the de-dup cache, so a second one would
        // replay into a projection that had already seen part of the history.
        //
        // ownLaunch closes over itself through this reference for the same reason self does for the Future below:
        // launchReplay needs to name its own launcher to remove it from interruptibleReplays by identity, so a
        // cancelSubscription(id) immediately followed by a subscribe(id, ...) never lets the old replay's completion
        // evict the new subscription's launcher out from under it, silently leaving that subscription un-relaunchable
        // by a later stop() plus start(true).
        AtomicReference<ReplayLauncher> ownLaunch = new AtomicReference<>();
        ReplayLauncher launch = stoppedReplay -> launchReplay(subscriptionId, handover, replayFilter, ownLaunch, stoppedReplay);
        ownLaunch.set(launch);
        final Future<Boolean> replay;
        // Held across the live-feed registration and everything this subscribe installs, so a cancelSubscription
        // running at the same time sees either all of it or none of it. Without it a cancel landing in the middle
        // left the handover, the launcher and the replay itself behind for a subscription that is already gone.
        // The replay thread this starts needs the monitor only at its own boundaries, and nothing here waits for
        // it, so starting it under the monitor cannot deadlock.
        synchronized (this) {
            liveFeed.subscribeCatchupThenPush(subscriptionId, filter, StartAt.subscriptionModelDefault(), routingAction, holdPaused);
            handoversBySubscriptionId.put(subscriptionId, handover);
            interruptibleReplays.put(subscriptionId, launch);
            // A launcher with nothing replaying is what relaunchInterruptedReplay runs, so a replay held back here
            // runs on a resume or a start(true) as an interrupted one does
            replay = holdPaused ? CompletableFuture.completedFuture(false) : launch.launch(null);
        }
        return new CatchingUpSubscription(subscriptionId, replay);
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
        BlockingHandover<CloudEvent, CloudEventKey> handover = handoversBySubscriptionId.get(subscriptionId);
        return handover != null && handover.isReadyForLiveDelivery();
    }

    /**
     * Whether {@link PushSubscriptionModel#liveFeedReady()} has been called on the {@link PushSubscriptionModel} this
     * model wraps. Until it has, a replay waits before it reads the event store, so a caller that would otherwise wait
     * for a subscription to start can ask this first and decide not to wait. Once {@code true}, it stays {@code true}.
     *
     * @return {@code true} once {@link PushSubscriptionModel#liveFeedReady()} has been called.
     */
    public boolean isLiveFeedReady() {
        return liveFeed.isLiveFeedReady();
    }

    // Starts one replay for subscriptionId and returns its handle. Called by subscribe, and again by start(true) or
    // resumeSubscription for a replay that a stop interrupted or that was given up after failing on an interrupt.
    // stoppedReplay is the replay a stop reached that resumeSubscription launches this replay in place of, null
    // otherwise.
    private Future<Boolean> launchReplay(String subscriptionId, BlockingHandover<CloudEvent, CloudEventKey> handover, Filter replayFilter,
                                          AtomicReference<ReplayLauncher> ownLaunch, @Nullable Future<Boolean> stoppedReplay) {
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
        BlockingHandover.Source<CloudEvent> source = new BlockingHandover.Source<>() {
            @Override
            public boolean isAlreadyCaughtUp() {
                // On this id's marker lock and this replay's own thread, so a marker write an earlier attempt began,
                // with the check after it, and a cancel's delete have all ended before this reads, and no lifecycle
                // call but a cancel of this id waits for the read
                return whileHoldingMarkerLock(subscriptionId, () -> CatchupThenPushSubscriptionModel.this.isAlreadyCaughtUp(subscriptionId));
            }

            @Override
            public Stream<CloudEvent> replay() {
                if (historyHead.get() < 0) {
                    historyHead.set(reader.currentPosition());
                }
                long head = historyHead.get();
                return reader.readInPositionOrder(replayFilter, PositionRange.fromBeginning())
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
                // ignores this and no lock is needed to keep this attempt from speaking for that one.
                CatchupListener listener = catchupListeners.get(subscriptionId);
                if (listener != null) {
                    listener.historyRead(self.get());
                }
            }

            @Override
            public void alreadyDeliveredByReplay(CloudEvent event) {
                CatchupListener listener = catchupListeners.get(subscriptionId);
                if (listener != null) {
                    listener.alreadyDeliveredByReplay(event);
                }
            }
        };

        // This replay's catchupStarted call, and the one made for the replay that took the id before it
        CompletableFuture<Void> catchupStartedCall = new CompletableFuture<>();
        AtomicReference<@Nullable CompletableFuture<Void>> previousCatchupStartedCall = new AtomicReference<>();
        FutureTask<Boolean> replay = new FutureTask<>(() -> {
            // First, so it precedes anything this attempt delivers
            tellCatchupStarted(subscriptionId, self.get(), previousCatchupStartedCall.get(), catchupStartedCall);
            boolean caughtUp;
            // Attempts in a row that failed on an interrupt and read no further into the history than the furthest one
            // before them.
            int interruptedFailures = 0;
            long furthestRead = -1;
            // Before the replay's first read, so the head it records is read only once the broker queue is bound.
            // An event published before the bind would otherwise reach neither the replay nor the queue (ADR 189).
            while (true) {
                try {
                    // First, so this replay and the one a stop reached never call the handler at the same time. How
                    // that one ended proves nothing, since it can go live after a stop made it skip its marker, and
                    // the stopped live feed can have dropped an event since its read. Only a marker it finished writing
                    // before the stop reached it lets the catch-up below skip the history.
                    if (stoppedReplay != null) {
                        awaitEnd(stoppedReplay);
                    }
                    if (!awaitLiveFeedReady(subscriptionId, handover, self.get()) && !handover.refusesPermanently()) {
                        return leaveStoppedReplay(subscriptionId, self.get());
                    }
                    break;
                } catch (InterruptedException e) {
                    // Nothing in this model interrupts a replay thread, so this came from outside. Retried and given up
                    // like a replay that fails on an interrupt, and a wait, for the replay a stop reached or for
                    // liveFeedReady(), reads nothing, so it never counts as getting further. The interrupt is put back
                    // on every outcome but a retry.
                    interruptedFailures++;
                    switch (afterInterruptedFailure(subscriptionId, self.get(), ownLaunch.get(), interruptedFailures, e)) {
                        case RETRY -> {
                        }
                        case LEFT -> {
                            return leaveAfterInterruptedFailure(subscriptionId, self.get(), true);
                        }
                        case GIVEN_UP -> {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("The catch-up of subscription " + subscriptionId
                                    + " was interrupted while it waited for liveFeedReady() and replayed nothing.", e);
                        }
                    }
                }
            }
            try {
                // A live buffer that filled up while this waited fails the catch-up here, the way it fails a replay
                handover.throwIfRefusesPermanently();
                while (true) {
                    readByAttempt.set(0);
                    // A catch-up that starts on a live handover goes live again when a stop ends it, and would then
                    // hand live events to the handler ahead of history the replay after it has not read. An attempt
                    // retried after it went live is one such catch-up.
                    handover.leaveLiveUntilNextCatchUp();
                    try {
                        caughtUp = handover.catchUp(source);
                        break;
                    } catch (Throwable e) {
                        if (handover.refusesPermanently()) {
                            throw e;
                        }
                        // The failure came on an interrupted thread, so the handover recorded none and refuses
                        // nothing. Only a replay applies the history for this id, including the live events the
                        // stopped handover drops meanwhile, so it is retried here, where the handle subscribe returned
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
                                return leaveAfterInterruptedFailure(subscriptionId, self.get(), false);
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
            // Package-private and a no-op in production. Lets a test stand immediately before the guarded
            // completion step, which is where a lifecycle call racing it has to be ordered against it.
            beforeCompletingCatchup.run();
            if (!completeUnlessAStopReached(subscriptionId, self.get(), ownLaunch.get())) {
                // The handover went live, but a stop can have reached this replay after its last check and before
                // its marker was written, so the marker can be missing or not count, and an event the stopped live
                // feed dropped is in no history it read. It ends as a stopped replay does, and the replay that takes
                // its place reads the history again unless this replay finished writing its marker before the stop.
                return leaveStoppedReplay(subscriptionId, self.get());
            }
            return true;
        });
        self.set(replay);
        // Registered before the thread starts, so isRunning(id) answers for it the moment subscribe returns rather than
        // whenever the replay thread happens to get scheduled. Synchronized with completeUnlessAStopReached's own
        // check, so a new registration here can never land in the middle of an old replay's late, id-scoped
        // completion. The per-attempt catch-up state is set inside the same guarded step, so this attempt starts in
        // the history part of its catch-up whatever the previous attempt for the same id left behind.
        synchronized (this) {
            // The id's marker lock isn't taken here. A marker write holds it across a checkpoint store call, and a
            // caller of this method can't take it while holding this monitor. The replay takes it where it reads
            // the marker, so it still can't read past a write already running.
            replayingSubscriptions.put(subscriptionId, replay);
            // A replay launched while this model is stopped is one that stop reached too, so a start(false) that
            // clears the flag before the replay's first check doesn't let it run
            if (stopped) {
                replaysAStopReached.add(replay);
            }
            // Queued where the id is taken, so the listener hears this attempt after every earlier one for the id.
            // The call itself is made on the replay's thread, since a listener that called back into this model
            // from under the monitor could wait for a marker lock that a cancel holds while it waits for the monitor.
            previousCatchupStartedCall.set(catchupStartedCalls.put(subscriptionId, catchupStartedCall));
        }
        Thread.ofVirtual().name("occurrent-push-catchup-" + subscriptionId).start(replay);
        return replay;
    }

    // Waits on the replay's own thread and without the monitor, so a stop(), a start(..), a cancelSubscription(id) or
    // a shutdown() is never held up by it. False once one of them has taken the replay from this attempt, or once the
    // handover refuses for good, which happens when accept(..) fills its live buffer meanwhile. Either is noticed
    // within LiveFeedFence.CHECK_INTERVAL_MILLIS.
    private boolean awaitLiveFeedReady(String subscriptionId, BlockingHandover<CloudEvent, CloudEventKey> handover,
                                       @Nullable Future<Boolean> replay) throws InterruptedException {
        return liveFeed.liveFeedFence().awaitOpen(
                () -> shouldKeepReplaying(subscriptionId, replay) && !handover.refusesPermanently(), LiveFeedFence.WARNING_INTERVAL,
                () -> log.warn("The catch-up of subscription {} is still waiting for liveFeedReady() on the "
                        + "PushSubscriptionModel it wraps, and replays nothing until it is called. The RabbitMQ and "
                        + "Kafka sources call it when they are built. A feeder written by hand calls it once whatever "
                        + "feeds the model is in place.", subscriptionId));
    }

    // Waits on the replay's own thread for the replay a stop reached that this replay was launched in place of to end,
    // however it ends. One that threw left the handover refusing for good, which fails this replay at once.
    private static void awaitEnd(Future<Boolean> stoppedReplay) throws InterruptedException {
        try {
            stoppedReplay.get();
        } catch (ExecutionException | CancellationException e) {
            // Ended all the same
        }
    }

    // Tells the id's CatchupListener that this replay started, once the call for the replay that took the id before
    // it has been made, and only while this replay still holds the id. One that lost it delivers nothing, and telling
    // the listener about it would hide the replay that took its place. No lock is held, so a listener that calls back
    // into this model waits for nothing this replay holds.
    private void tellCatchupStarted(String subscriptionId, @Nullable Future<Boolean> replay,
                                    @Nullable CompletableFuture<Void> previousCall, CompletableFuture<Void> call) {
        try {
            if (previousCall != null) {
                // Brief, since a listener returns promptly and the replay that held the id before makes its call first
                previousCall.join();
            }
            CatchupListener listener = catchupListeners.get(subscriptionId);
            if (listener != null && replay != null && replayingSubscriptions.get(subscriptionId) == replay) {
                listener.catchupStarted(replay);
            }
        } catch (RuntimeException e) {
            // Logged rather than thrown, since a replay that ended here would keep its id and never be relaunched
            log.error("The CatchupListener of subscription {} threw from catchupStarted, which it must not do.",
                    subscriptionId, e);
        } finally {
            call.complete(null);
        }
    }

    // Stopped rather than failed, so the handover is intact, nothing is marked, and the registration is kept. The
    // launcher is kept too, so start(true) replays the whole history again, which is the answer
    // CatchupProjectionFeed.stopCatchUp() already records (ADR 104). Live events in the meantime are dropped rather
    // than refused, per ADR 85: the operator stopped this, and the window closes at start(). Forgetting the replay
    // entry last is what makes "launcher present, nothing replaying" mean stopped. The same holds for a replay stopped
    // while it waited for liveFeedReady(), whose relaunch waits again.
    private boolean leaveStoppedReplay(String subscriptionId, @Nullable Future<Boolean> replay) {
        // Package-private and a no-op in production. Lets a test stand where this replay has decided to leave and
        // still holds its id.
        beforeLeavingStoppedReplay.run();
        // Under the monitor with the relaunch check, so a start(true) racing this either finds the entry still here
        // and leaves it alone, or finds it gone and relaunches. Without that the start could see a replay still
        // running, do nothing, and leave a launcher no one ever calls again.
        synchronized (this) {
            forget(subscriptionId, replay);
        }
        // The lifecycle state is read where the replay is installed rather than here, because a stop() or a
        // start(false) taking the monitor in between would make an answer read here stale by the time it was acted on.
        relaunchInterruptedReplay(subscriptionId, true);
        return false;
    }

    // A replay that afterInterruptedFailure left goes the way a stopped one does, so a start(true) that came while it
    // waited to retry still gets a new replay. The interrupt is off while it leaves, so a CatchupListener the relaunch
    // tells never runs on an interrupted thread, and is back afterwards when it was set or interruptAfterwards asks.
    private boolean leaveAfterInterruptedFailure(String subscriptionId, @Nullable Future<Boolean> replay, boolean interruptAfterwards) {
        boolean interrupted = Thread.interrupted();
        try {
            return leaveStoppedReplay(subscriptionId, replay);
        } finally {
            if (interrupted || interruptAfterwards) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // Relaunches the replay for subscriptionId if a stop interrupted it, and returns its handle, or null if there was
    // nothing to relaunch. A replay is restartable when its launcher survived and nothing is replaying under that id,
    // which is exactly the state a stop leaves behind.
    //
    // Synchronized because the check and the launch have to be one step. Two callers reaching this together (start and
    // resumeSubscription, or two starts) would otherwise both see nothing replaying and put two replays on one
    // handover, and the replay path folds every event without consulting the de-dup cache, so the history would be
    // applied twice. Lifecycle calls are rare enough that the lock costs nothing.
    private @Nullable Future<Boolean> relaunchInterruptedReplay(String subscriptionId) {
        return relaunchInterruptedReplay(subscriptionId, false);
    }

    // onlyWhenStartResumesSubscriptionsAutomatically is for a replay relaunching itself after a stop. It asks the
    // lifecycle state here, where the replay is installed, so a stop() or a start(false) cannot slip in between
    // the question and the answer being acted on. An explicit resumeSubscription passes false and is unaffected.
    private synchronized @Nullable Future<Boolean> relaunchInterruptedReplay(String subscriptionId,
                                                                             boolean onlyWhenStartResumesSubscriptionsAutomatically) {
        if (onlyWhenStartResumesSubscriptionsAutomatically
                && (stopped || shuttingDown || !startResumesSubscriptionsAutomatically)) {
            return null;
        }
        ReplayLauncher launch = interruptibleReplays.get(subscriptionId);
        if (launch == null || replayingSubscriptions.containsKey(subscriptionId)) {
            return null;
        }
        leaveLiveUntilReplayedAgain(subscriptionId);
        // Unpaused here rather than by the caller, so a caller that loses the race above does not leave the
        // subscription unpaused and then try to resume it a second time, which the live feed refuses. A no-op under
        // start(true), which cleared every pause before calling this.
        if (liveFeed.isPaused(subscriptionId)) {
            liveFeed.resumeSubscription(subscriptionId);
        }
        return launch.launch(null);
    }

    // Called under the monitor before a registration whose replay runs again is unpaused. A replay that went live
    // before a stop reached it left its handover live, and the stopped live feed can have dropped an event since its
    // read. Live events from here on are buffered, or refused to a broker, until the new replay has read the history,
    // so the handler gets this id's events in store order. Waits for nothing. Only once the replay a stop reached has
    // lost its say over the handover, which the stop's mark or its forgotten id does, so it can't go live again after.
    private void leaveLiveUntilReplayedAgain(String subscriptionId) {
        BlockingHandover<CloudEvent, CloudEventKey> handover = handoversBySubscriptionId.get(subscriptionId);
        if (handover != null) {
            handover.leaveLiveUntilNextCatchUp();
        }
    }

    private enum AfterInterruptedFailure {RETRY, LEFT, GIVEN_UP}

    // Waits before the retry, twice as long each time, so an interrupt that keeps coming does not spin the thread. The
    // retry runs on the same thread with the interrupt cleared. It is left, with the launcher kept, under a stop or a
    // shutdown, so start(true) or resumeSubscription replays it as it does a replay a stop interrupted, and when a
    // cancelSubscription(id), maybe followed by a subscribe(id, ...), has taken the id or the launcher from it. A stop
    // that reached it during the wait leaves it too, also when a start(..) has cleared the flag since, and the caller
    // then leaves it the way leaveStoppedReplay does, so a start(true) that came meanwhile still gets a new replay.
    //
    // Bounded, because a handler that interrupts its own thread at the same event on every replay would otherwise
    // apply the history again and again. After that many failures in a row it is given up, with the launcher kept, so
    // the handle subscribe returned throws the failure and resumeSubscription or start(true) replays again.
    private AfterInterruptedFailure afterInterruptedFailure(String subscriptionId, @Nullable Future<Boolean> replay,
                                                            @Nullable ReplayLauncher launch, int failures,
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
            boolean keepsGoing = shouldKeepReplaying(subscriptionId, replay)
                    && launch != null && interruptibleReplays.get(subscriptionId) == launch;
            if (keepsGoing && retry) {
                return AfterInterruptedFailure.RETRY;
            }
            forget(subscriptionId, replay);
            if (!keepsGoing) {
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
            replaysAStopReached.remove(replay);
        }
    }

    // Completes a catch-up whose handover went live, and answers false, completing nothing, when a stop reached the
    // replay, which then leaves as a stopped one does. The ownership check and what it guards have to be one step, or
    // a stale replay's own late completion can still act on an id a cancelSubscription(id) plus subscribe(id, ...) or
    // a resumeSubscription(id) already gave to a newer one, even though every keepReplaying() check inside
    // catchUp(..) passed. Such a replay completes nothing and keeps its launcher out of it, since the newer replay a
    // resume launched runs on the same one. Synchronized on the same monitor launchReplay's own
    // replayingSubscriptions.put(..) and cancelSubscription's replayingSubscriptions.remove(..) use, so a start(true)
    // never sees the launcher gone with the replay still in place, or the other way round.
    private synchronized boolean completeUnlessAStopReached(String subscriptionId, @Nullable Future<Boolean> replay,
                                                            @Nullable ReplayLauncher launch) {
        if (replay == null || replayingSubscriptions.get(subscriptionId) != replay) {
            return true;
        }
        if (replaysAStopReached.contains(replay)) {
            return false;
        }
        // By identity, so this replay's own completion never evicts a newer launcher a cancelSubscription(id) plus
        // subscribe(id, ...) already put there
        interruptibleReplays.remove(subscriptionId, launch);
        // Through forget, so this replay's catch-up state goes with its registration. Removing only the registration
        // leaves the reconciliation marker behind, and a later replay for the same id would then read its own history
        // as if it were past it.
        forget(subscriptionId, replay);
        applyPendingPauseIfAny(subscriptionId);
        return true;
    }

    // The ownership check and the marker write as one step, on this id's lock rather than on the model monitor.
    // Same atomicity, since cancelSubscription takes the same lock before it moves the id, and a replay takes it
    // before it reads the marker. The model monitor is never held for as long as a checkpoint store takes to answer,
    // so subscribe, stop, start, pause, resume and cancel get through while a write is in flight. Only a cancel of
    // the same id waits for the write, and it waits without the monitor.
    //
    // A ReentrantLock rather than the monitor, because this runs on the replay's virtual thread and the write can
    // block on storage. Blocking inside synchronized holds the platform thread underneath for that whole span
    // (ADR 131). Nothing takes this lock while it holds the model monitor, and cancelSubscription takes the monitor
    // while it holds this lock, so the two are always acquired in that order.
    //
    // A write counts only when this replay still holds the id once it has finished. A stop that reached the replay
    // while the write ran can have dropped an event the replay never read, so the replay that takes its place reads
    // the history again whatever the store now holds. Asked in a finally, since a write that threw can still have
    // been stored.
    private void markIfStillOwned(String subscriptionId, @Nullable Future<Boolean> replay) {
        whileHoldingMarkerLock(subscriptionId, () -> {
            if (!shouldKeepReplaying(subscriptionId, replay)) {
                return;
            }
            try {
                markCaughtUp(subscriptionId);
            } finally {
                if (shouldKeepReplaying(subscriptionId, replay)) {
                    markersWrittenAcrossAStop.remove(subscriptionId);
                } else {
                    markersWrittenAcrossAStop.add(subscriptionId);
                }
            }
        });
    }

    // Held across a cancel, so it waits for a marker write already running for that id rather than taking the id from
    // under it, and across a replay's read of the marker and its write. The first caller for an id creates its lock,
    // and every caller goes through computeIfAbsent, so two callers for the same id always get the same lock.
    private void whileHoldingMarkerLock(String subscriptionId, Runnable action) {
        whileHoldingMarkerLock(subscriptionId, () -> {
            action.run();
            return null;
        });
    }

    private <T> T whileHoldingMarkerLock(String subscriptionId, Supplier<T> action) {
        ReentrantLock lock = markerLocks.computeIfAbsent(subscriptionId, id -> new ReentrantLock());
        lock.lock();
        try {
            return action.get();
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
    void runBetweenPauseCheckAndPause(Runnable hook) {
        this.betweenPauseCheckAndPause = Objects.requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes.
    void runBeforeLeavingStoppedReplay(Runnable hook) {
        this.beforeLeavingStoppedReplay = Objects.requireNonNull(hook, "hook cannot be null");
    }

    private boolean isAlreadyCaughtUp(String subscriptionId) {
        return catchupMarker != null && !markersWrittenAcrossAStop.contains(subscriptionId)
                && catchupMarker.exists(subscriptionId);
    }

    private void markCaughtUp(String subscriptionId) {
        if (catchupMarker != null) {
            // The stored position marks that the catch-up replay completed at this head, not a live resume watermark.
            catchupMarker.save(subscriptionId, GlobalCheckpoint.of(reader.currentPosition()), writeConditionFor(subscriptionId));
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
     * no stop has reached this replay since it launched, and it still holds its id, which a cancel or a
     * {@link #resumeSubscription(String)} launching a fresh replay in its place takes from it. The wait for
     * {@code liveFeedReady()}, each event, the go-live, the marker write and the retry after an interrupt all ask this.
     */
    private boolean shouldKeepReplaying(String subscriptionId, @Nullable Future<Boolean> replay) {
        return !shuttingDown && !stopped && replay != null && !replaysAStopReached.contains(replay)
                && replayingSubscriptions.get(subscriptionId) == replay;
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
     * on the live feed and is replayed from the beginning by {@link #start(boolean)}, because a stop is not a failure.
     * That is the decision {@code CatchupProjectionFeed.stopCatchUp()} already records, ported here rather than
     * re-derived (ADR 104).
     * <p>
     * A replay this interrupts marks nothing, and neither does one that had already read its last event, since the
     * marker step asks whether this model is stopped before it writes. A stop doesn't wait for a write that has
     * already begun, since that would mean waiting for a checkpoint store here, but a write it reaches before the write
     * has finished doesn't count. This model asks again once the write is done, and the replay that takes its place
     * reads the history again whatever the store holds. A replay this reaches after its last check goes live all the
     * same, but it doesn't count as caught up. It ends as a stopped replay does, and the replay that takes its place
     * reads the history again unless the stopped one finished writing its marker before this stop.
     * <p>
     * The events buffered during the replay are delivered before the marker is written, and the delivery asks whether
     * this model is stopped before each event and once more before it goes live. A stop it finds ends the delivery and
     * writes no marker. The events not yet delivered stay buffered for the catch-up {@link #start(boolean)} runs.
     * <p>
     * Live events fed while stopped are dropped rather than refused, the dropped-not-deferred contract every stopped
     * subscription model has (ADR 85). That is bounded here only because the stop is reversible: the window closes at
     * {@code start(..)}.
     */
    @Override
    public synchronized void stop() {
        stopped = true;
        // Under the monitor every launch puts its replay in under, so each replay is either marked here or launched
        // after this stop
        replaysAStopReached.addAll(replayingSubscriptions.values());
        liveFeed.stop();
    }

    /**
     * Starts the live feed and, when {@code resumeSubscriptionsAutomatically}, replays the history again for every
     * subscription whose catch-up {@link #stop()} interrupted.
     * <p>
     * A stop is not a failure, so nothing was marked and the replay starts from the beginning rather than from a
     * cursor this model does not keep. Under {@code start(false)} the interrupted replays are left for
     * {@link #resumeSubscription(String)} to pick up one at a time, which is what "do not resume subscriptions
     * automatically" has to mean for a subscription whose catch-up is the thing that was stopped.
     * <p>
     * That holds for a replay the stop reached before it noticed, one waiting for
     * {@link PushSubscriptionModel#liveFeedReady()} or running a handler. It doesn't go on once it does notice, even
     * when this start came first. It stops at its next check without a handler call, a marker or going live, or,
     * when the stop came after its last check, goes live and then ends all the same. Under {@code start(true)} a new
     * replay takes its place. Under {@code start(false)}, {@link #resumeSubscription(String)} launches the new
     * replay, which reads the history once the stopped one has ended, so an event the stopped live feed dropped is in
     * what it reads. It skips the history only when the stopped one finished writing its marker before the stop
     * reached it. Until the new replay has read the history, its live events are buffered, or refused to a broker,
     * rather than handed to the handler, so the handler gets them in store order.
     */
    @Override
    public synchronized void start(boolean resumeSubscriptionsAutomatically) {
        stopped = false;
        startResumesSubscriptionsAutomatically = resumeSubscriptionsAutomatically;
        if (resumeSubscriptionsAutomatically) {
            // Before the live feed unpauses them. Every id with a launcher replays again, now or when the replay a
            // stop reached ends, except one whose replay is running and no stop reached, which goes live itself.
            interruptibleReplays.keySet().forEach(subscriptionId -> {
                Future<Boolean> running = replayingSubscriptions.get(subscriptionId);
                if (running == null || replaysAStopReached.contains(running)) {
                    leaveLiveUntilReplayedAgain(subscriptionId);
                }
            });
        }
        // Before the replays, so the registrations they hand over to are unpaused by the time one finishes.
        liveFeed.start(resumeSubscriptionsAutomatically);
        if (resumeSubscriptionsAutomatically) {
            // Skips an id already replaying, so a start() while a replay is in flight does not put a second replay on
            // the same handover.
            interruptibleReplays.keySet().forEach(this::relaunchInterruptedReplay);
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
     * Whether {@code subscriptionId} is still replaying history and has not yet handed over to the live feed. Here
     * {@link #isRunning(String)} is {@code true} throughout the replay, matching what an event-store catch-up model
     * reports, which is why the handover needs an answer of its own.
     */
    @Override
    public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        catchupListeners.put(subscriptionId, listener);
        return true;
    }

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

    @Override
    public synchronized Subscription resumeSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        // A replay a stop reached never goes on, since what it read of the history can predate an event the stopped
        // live feed dropped. One that still holds its id, because it hasn't noticed or is on its way out, gets a fresh
        // replay in its place, which reads the history once that one has ended. Only a start(true) relaunches a replay
        // that ends on its own, so under start(false) nothing else would launch one and the subscription would never
        // catch up.
        Future<Boolean> stoppedReplay = replayingSubscriptions.get(subscriptionId);
        if (stoppedReplay != null && replaysAStopReached.contains(stoppedReplay)) {
            pauseRequestedDuringReplay.remove(subscriptionId);
            ReplayLauncher launch = interruptibleReplays.get(subscriptionId);
            if (launch == null) {
                // A replay a stop reached drops its launcher only when it fails, and its own handle throws that failure
                if (liveFeed.isPaused(subscriptionId)) {
                    liveFeed.resumeSubscription(subscriptionId);
                }
                return new CatchingUpSubscription(subscriptionId, stoppedReplay);
            }
            // Taking the id from it ends it at its next check, as a cancel does, so it calls no handler after the one
            // it may be running and starts no marker write. The new replay waits for it to end, so a marker write it
            // began before the stop reached it has ended too, and counts only if it ended before the stop. Nothing
            // here waits, so this holds the monitor for no store call.
            forget(subscriptionId, stoppedReplay);
            // Before the registration is unpaused, so no live event reaches the handler ahead of the history the
            // new replay reads
            leaveLiveUntilReplayedAgain(subscriptionId);
            if (liveFeed.isPaused(subscriptionId)) {
                liveFeed.resumeSubscription(subscriptionId);
            }
            return new CatchingUpSubscription(subscriptionId, launch.launch(stoppedReplay));
        }
        Future<Boolean> relaunched = relaunchInterruptedReplay(subscriptionId);
        if (relaunched != null) {
            // Its catch-up was interrupted by a stop, so resuming it means replaying the history again, since this
            // model keeps no replay cursor to resume from.
            pauseRequestedDuringReplay.remove(subscriptionId);
            return new CatchingUpSubscription(subscriptionId, relaunched);
        }
        if (pauseRequestedDuringReplay.remove(subscriptionId) != null) {
            // Paused and resumed while its replay was still running, so the live feed was never told and has nothing to
            // resume. Dropping the request is the whole of it, but hand back a handle that still tracks the replay
            // rather than one that claims to be started.
            Future<Boolean> replay = replayingSubscriptions.get(subscriptionId);
            if (replay != null) {
                return new CatchingUpSubscription(subscriptionId, replay);
            }
            // The replay finished between dropping the request and looking it up, so whether the handover managed to
            // apply the pause first is a race. Resume only if it actually landed, since the live feed refuses to
            // resume a subscription it never paused.
            return liveFeed.isPaused(subscriptionId)
                    ? liveFeed.resumeSubscription(subscriptionId)
                    : new CatchingUpSubscription(subscriptionId, CompletableFuture.completedFuture(true));
        }
        return liveFeed.resumeSubscription(subscriptionId);
    }

    @Override
    public void cancelSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        // On this id's marker lock, so a cancel arriving while that id's marker write is running waits for the write
        // rather than taking the id from under it. The lock first and the monitor second, and only for the removal,
        // so a slow checkpoint store holds up this cancel and this id's replay, never a lifecycle call for another id.
        // The cancel creates the lock when no call has yet, so a first subscribe of the id racing it meets it there.
        whileHoldingMarkerLock(subscriptionId, () -> {
            // First, so a delete that throws changes nothing, the subscription stays as it was, and a cancel tried
            // again does all of it. Before the removal, which takes the id from every replay registered before it,
            // and a replay registered after the removal reads the marker on this lock and finds none. Under the same
            // lock as the replay's own marker write, which finds the replay gone once this cancel is done and writes
            // nothing.
            if (catchupMarker != null) {
                catchupMarker.delete(subscriptionId);
            }
            markersWrittenAcrossAStop.remove(subscriptionId);
            synchronized (this) {
                // Removing the replay entry is what stops a replay in flight, since shouldKeepReplaying reads this
                // map. All of it under the monitor, so a subscribe running at the same time installs everything or
                // nothing.
                Future<Boolean> cancelled = replayingSubscriptions.remove(subscriptionId);
                if (cancelled != null) {
                    replaysAStopReached.remove(cancelled);
                }
                pauseRequestedDuringReplay.remove(subscriptionId);
                // A cancel is not a stop, so nothing is kept to launch again. This is also the recovery from a failed
                // catch-up, freeing the id and releasing the registration that was refusing (ADR 104).
                interruptibleReplays.remove(subscriptionId);
                handoversBySubscriptionId.remove(subscriptionId);
                liveFeed.cancelSubscription(subscriptionId);
            }
        });
    }

    /**
     * Stops every replay still in flight and waits for them to unwind before shutting the live feed down.
     * <p>
     * The waiting is the point. A replay runs on its own thread, so without it a context that is closing would leave
     * one folding into a store that is closing with it, surfacing as an error from a thread nobody owns. A replay
     * notices the shutdown at its next event, so the wait is normally brief. It gives up after five seconds anyway,
     * because the fold is application code and may never return.
     */
    @Override
    public void shutdown() {
        shuttingDown = true;
        awaitReplays(SHUTDOWN_REPLAY_TIMEOUT);
        replayingSubscriptions.clear();
        replaysAStopReached.clear();
        catchupListeners.clear();
        pauseRequestedDuringReplay.clear();
        // Unlike stop(), a shutdown keeps nothing to launch again: it drops the registrations too.
        interruptibleReplays.clear();
        handoversBySubscriptionId.clear();
        // markerLocks is deliberately not cleared. A replay that outlived the wait above may still hold one, and
        // dropping the map would not release it, it would only hand the next caller for that id a different lock
        // and lose the exclusion the write is relying on.
        liveFeed.shutdown();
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

    /**
     * A subscription whose catch-up is running on its own thread. {@code waitUntilStarted} is the only thing that joins
     * it, which is what lets a caller choose to keep the replay off the startup path.
     * <p>
     * It tracks the one replay it was created for. A replay that {@link #stop()} interrupted answers {@code false}
     * here and keeps answering {@code false} after {@link #start(boolean)} launches a fresh one, since this handle
     * cannot see it. Ask {@link #isCatchingUp(String)} or {@link #isRunning(String)} about a restarted replay, or take
     * the handle {@link #resumeSubscription(String)} hands back.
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
}
