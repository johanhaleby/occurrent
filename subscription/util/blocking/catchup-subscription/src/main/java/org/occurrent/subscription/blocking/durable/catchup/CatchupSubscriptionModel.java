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
import jakarta.annotation.PreDestroy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStore;
import org.occurrent.subscription.*;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RedeliveringSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.api.blocking.internal.DrainingSubscriptions;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.StringJoiner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * A {@link SubscriptionModel} that can read historic cloud events from the all event streams (see {@link EventStoreQueries#all()}) until caught up with the
 * {@link CheckpointAwareSubscriptionModel#globalCheckpoint()} of the {@code subscription} (you probably want to narrow the historic set events of events
 * by using a {@link org.occurrent.filter.Filter} when subscribing). It'll automatically switch over to the wrapped {@code subscription model} when all history events are read and the subscription has caught-up.
 * <br><b>Important:</b>&nbsp;The subscription model will only stream historic events if started with a {@link TimeBasedCheckpoint}, by default (i.e. if {@code StartAt.subscriptionModelDefault() is used}),
 * it'll NOT replay historic events, but instead delegate to the wrapped subscription model. Thus, to start the {@link CatchupSubscriptionModel} and make it replay historic events you can start it like this:
 * <pre>
 * var subscriptionModel = new CatchupSubscriptionModel(..);
 * // All examples below are equivalent:
 * subscriptionModel.subscribeFromBeginningOfTime("subscriptionId", e -> System.out.println("Event: " + e);
 * subscriptionModel.subscribe("subscriptionId", StartAtTime.beginningOfTime(), e -> System.out.println("Event: " + e);
 * subscriptionModel.subscribe("subscriptionId", StartAt.checkpoint(TimeBasedSubscription.beginningOfTime()), e -> System.out.println("Event: " + e);
 * </pre>
 * <p>
 * If you're using Kotlin you can import the extension functions from {@code org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelExtensions.kt} and do:
 * <pre>
 * subscriptionModel.subscribe("subscriptionId", StartAt.beginningOfTime()) { e ->
 *      println("Event: $e")
 * }
 * </pre>
 *
 * <p>
 * Note that the implementation uses an in-memory cache (default size is {@value #DEFAULT_CACHE_SIZE} but this can be configured using a {@link CatchupSubscriptionModelConfig})
 * to reduce the number of duplicate event when switching from historic events to the current cloud event position. It's highly recommended that the application logic is idempotent if the
 * cache size doesn't cover all duplicate events.
 * </p>
 * <br>
 * <p>
 * Delivery is at-least-once. When the catch-up goes live afterwards, events written while the catch-up phase runs are delivered live from the live resume token read before the
 * replay, including events whose {@code time} is earlier than what the replay has already read. A catch-up whose {@code StartAt} answers {@code null} for the wrapped
 * subscription model never goes live, so it reads no live resume token.
 * </p>
 * <br>
 * <p>
 * Also note that the if a the subscription crashes during catch-up mode it'll continue where it left-off on restart, given the no specific `StartAt` position is supplied (i.e. if {@code StartAt.subscriptionModelDefault() is used}).
 * For this to work, the subscription must store the checkpoint in a {@link org.occurrent.subscription.api.blocking.CheckpointStorage} implementation periodically. It's possible to configure
 * how often this should happen in the {@link CatchupSubscriptionModelConfig}.
 * </p>
 * <br>
 * <p>
 * During catch-up the live resume token is captured before the bulk replay, so an event committed during the replay
 * is still delivered live. A replay that runs longer than the database change stream history (the MongoDB oplog
 * window) leaves the token behind. The token is checked again once the replay is done, and one the wrapped model no
 * longer has the history from is not handed over. The replay runs again from the position or time the first attempt
 * started from, with a token read then, and redelivers the events in between. When the token leaves the history during 4
 * replays in a row, the subscription fails with an {@code IllegalStateException} instead of replaying a fifth time,
 * so size the oplog for very large rebuilds.
 * </p>
 * <br>
 * <p>
 * The catch-up phase reads historic events by {@code position} when the backing store writes one. A DCB store always
 * does. A stream store does when {@code writesPosition()} is true, otherwise the catch-up falls back to the older
 * time-ordered replay. If a stream store starts writing position after previously running the time-based catch-up, a
 * stored time token is re-resolved to the model default instead of being read as a position.
 * </p>
 * <p>
 * This is the general catch-up entry point. It routes each subscription to stream or DCB replay by the subscription
 * filter and start position, dispatching over {@link StreamCatchupSubscriptionModel} (stream catch-up) and
 * {@code DcbCatchupSubscriptionModel} (DCB catch-up, ADR 20) so a single model can serve stream, DCB, or dual-mode
 * stores. A single-mode instance only depends on the module for that mode's store; a stream-only application does
 * not need {@code eventstore-api-dcb} on its classpath, since {@link StreamCatchupSubscriptionModel} lives in the
 * separate {@code stream-catchup-subscription} module this class depends on. A stream-only store that wants to avoid
 * the DCB dependency altogether can use {@link StreamCatchupSubscriptionModel} directly as the DCB-free variant.
 * </p>
 * <p>
 * A dual-mode model refuses a subscription that has no filter and starts at a position checkpoint, with an {@link IllegalArgumentException}, since the position could belong to stream events or to DCB events. Pass a {@link StreamSubscriptionFilter}, a {@link DcbSubscriptionFilter}, or an {@link AgnosticSubscriptionFilter} for both. A start at a time, at the beginning of time, or at the marked time form of a checkpoint needs no filter.
 * Behind a {@code CompetingConsumerSubscriptionModel} this model is subscribed when the node first acquires the lease, or straight away as a paused subscription when the competing consumer model is stopped, and the refusal comes at that point.
 * </p>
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
 * </p>
 */
@NullMarked
public class CatchupSubscriptionModel implements SubscriptionModel, SubscriptionModelWrapper, ReplayAwareSubscriptions, RepositionableSubscriptions, StartRefusalReportingSubscriptions, RedeliveringSubscriptions, DrainingSubscriptions {

    private static final int DEFAULT_CACHE_SIZE = CatchupSubscriptionModelConfig.DEFAULT_HANDOVER_CACHE_SIZE;

    private final CheckpointAwareSubscriptionModel subscriptionModel;
    private final @Nullable StreamCatchupSubscriptionModel streamCatchupSubscriptionModel;
    private final @Nullable DcbCatchupSubscriptionModel dcbCatchupSubscriptionModel;
    // The capability-agnostic position catch-up: the same position/time catch-up as the stream model but with no
    // capability scope, so it replays and delivers events of every capability, filtered only by the caller's plain
    // Filter. Present whenever a position/time-capable store (EventStoreQueries) is wired, i.e. in the stream-only and
    // dual-mode configurations. Null in the DCB-only configuration, where an AgnosticSubscriptionFilter routes to the
    // DCB model instead (a DCB-only store has only DCB events).
    private final @Nullable StreamCatchupSubscriptionModel agnosticCatchupSubscriptionModel;

    /**
     * Create a new instance of {@link CatchupSubscriptionModel} the uses a default {@link CatchupSubscriptionModelConfig} with a cache size of
     * {@value #DEFAULT_CACHE_SIZE} but store the checkpoint during the <i>catch-up</i> phase (i.e. if the application crashes or is shutdown during the
     * catch-up phase then the subscription will start from the beginning on application restart). After the catch-up phase has completed, the {@link CheckpointAwareSubscriptionModel}
     * will dictate how often the checkpoint is stored.
     *
     * @param subscriptionModel The subscription that'll be used to subscribe to new events <i>after</i> catch-up is completed.
     * @param eventStoreQueries The API that will be used for catch-up
     */
    public CatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries) {
        this(subscriptionModel, eventStoreQueries, new CatchupSubscriptionModelConfig(DEFAULT_CACHE_SIZE));
    }

    /**
     * Create a new instance of {@link CatchupSubscriptionModel} the uses the supplied {@link CatchupSubscriptionModelConfig}.
     * After catch-up mode has completed, the {@link CheckpointAwareSubscriptionModel} will dictate how often the checkpoint is stored.
     *
     * @param subscriptionModel The subscription that'll be used to subscribe to new events <i>after</i> catch-up is completed.
     * @param eventStoreQueries The API that will be used for catch-up
     * @param config            The configuration to use
     */
    public CatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, CatchupSubscriptionModelConfig config) {
        this.subscriptionModel = Objects.requireNonNull(subscriptionModel, "subscriptionModel cannot be null");
        // Shared so a same id routed to the stream child on one call and the agnostic child on another (an
        // AgnosticSubscriptionFilter versus a StreamSubscriptionFilter) still serializes through one handover, and
        // both still see the same current owner for that id, even though both children share this same delegate
        // and checkpoint storage.
        AbstractCatchupSubscriptionModel.SharedCatchupState sharedState = new AbstractCatchupSubscriptionModel.SharedCatchupState();
        this.streamCatchupSubscriptionModel = new StreamCatchupSubscriptionModel(subscriptionModel, eventStoreQueries, config, CatchupSubscriptionModel.class, sharedState);
        this.dcbCatchupSubscriptionModel = null;
        this.agnosticCatchupSubscriptionModel = new StreamCatchupSubscriptionModel(subscriptionModel, eventStoreQueries, config, CatchupSubscriptionModel.class, null, sharedState);
    }

    /**
     * Create a new instance of {@link CatchupSubscriptionModel} in DCB mode using a default {@link CatchupSubscriptionModelConfig}.
     * In DCB mode the catch-up phase replays historic DCB events ordered by their {@code position} (rather than stream
     * events ordered by time), and the subscription resumes by {@code position}. Only events matching {@code dcbQuery}
     * are delivered, in both the replay and the live phase.
     *
     * @param subscriptionModel The subscription that'll be used to subscribe to new events <i>after</i> catch-up is completed.
     * @param dcbEventStore     The DCB event store that will be used for the DCB catch-up replay.
     * @param dcbQuery          The DCB query that selects the events this subscription delivers.
     */
    public CatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, DcbCriteria dcbQuery) {
        this(subscriptionModel, dcbEventStore, dcbQuery, new CatchupSubscriptionModelConfig(DEFAULT_CACHE_SIZE));
    }

    /**
     * Create a new instance of {@link CatchupSubscriptionModel} in DCB mode using the supplied {@link CatchupSubscriptionModelConfig}.
     * In DCB mode the catch-up phase replays historic DCB events ordered by their {@code position} (rather than stream
     * events ordered by time), and the subscription resumes by {@code position}. Only events matching {@code dcbQuery}
     * are delivered, in both the replay and the live phase.
     *
     * @param subscriptionModel The subscription that'll be used to subscribe to new events <i>after</i> catch-up is completed.
     * @param dcbEventStore     The DCB event store that will be used for the DCB catch-up replay.
     * @param dcbQuery          The DCB query that selects the events this subscription delivers.
     * @param config            The configuration to use.
     */
    public CatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, DcbEventStore dcbEventStore, DcbCriteria dcbQuery, CatchupSubscriptionModelConfig config) {
        this.subscriptionModel = Objects.requireNonNull(subscriptionModel, "subscriptionModel cannot be null");
        this.streamCatchupSubscriptionModel = null;
        // No sharing needed here. This configuration constructs exactly one child, so there is no other route the
        // same id could take.
        this.dcbCatchupSubscriptionModel = new DcbCatchupSubscriptionModel(subscriptionModel, dcbEventStore, dcbQuery, config, CatchupSubscriptionModel.class);
        this.agnosticCatchupSubscriptionModel = null;
    }

    /**
     * Create a dual-mode instance that catches up both stream subscriptions (by {@code position} when the stream store
     * writes one, otherwise by time) and DCB subscriptions (by {@code position}). Each subscription is routed by its
     * filter and start position, so a single model serves an application that uses both streams and DCB.
     *
     * @param subscriptionModel The subscription that'll be used to subscribe to new events <i>after</i> catch-up is completed.
     * @param eventStoreQueries The API that will be used for stream catch-up.
     * @param dcbEventStore     The DCB event store that will be used for DCB catch-up replay.
     * @param dcbQuery          The DCB query that selects the events a DCB subscription delivers.
     * @param config            The configuration to use.
     */
    public CatchupSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, EventStoreQueries eventStoreQueries, DcbEventStore dcbEventStore, DcbCriteria dcbQuery, CatchupSubscriptionModelConfig config) {
        this.subscriptionModel = Objects.requireNonNull(subscriptionModel, "subscriptionModel cannot be null");
        // Shared across all three children. A subscriptionId can route to any one of them on a given call
        // (routesToDcb, or an AgnosticSubscriptionFilter), and a later call for the same id can route to a
        // different one, so one handover and one current-owner record has to cover all three, not one each.
        AbstractCatchupSubscriptionModel.SharedCatchupState sharedState = new AbstractCatchupSubscriptionModel.SharedCatchupState();
        this.streamCatchupSubscriptionModel = new StreamCatchupSubscriptionModel(subscriptionModel, eventStoreQueries, config, CatchupSubscriptionModel.class, sharedState);
        this.dcbCatchupSubscriptionModel = new DcbCatchupSubscriptionModel(subscriptionModel, dcbEventStore, dcbQuery, config, CatchupSubscriptionModel.class, sharedState);
        this.agnosticCatchupSubscriptionModel = new StreamCatchupSubscriptionModel(subscriptionModel, eventStoreQueries, config, CatchupSubscriptionModel.class, null, sharedState);
    }

    /**
     * Shortcut to start subscribing to events matching the supplied filter from begging of time. Same as doing:
     *
     * <pre>
     * subscriptionModel.subscribe(&lt;subscriptionId&gt;, &lt;filter&gt;, StartAtTime.beginningOfTime(), &lt;action&gt;);
     * </pre>
     */
    public Subscription subscribeFromBeginningOfTime(String subscriptionId, SubscriptionFilter filter, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, StartAtTime.beginningOfTime(), action);
    }

    /**
     * Shortcut to start subscribing to <i>all</i> events from begging of time. Same as doing:
     *
     * <pre>
     * subscriptionModel.subscribe(&lt;subscriptionId&gt;, StartAtTime.beginningOfTime(), &lt;action&gt;);
     * </pre>
     */
    public Subscription subscribeFromBeginningOfTime(String subscriptionId, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, StartAtTime.beginningOfTime(), action);
    }

    // The child gets the caller's own StartAt, but it resolves that under this class rather than its own, since
    // every child is built with CatchupSubscriptionModel.class as its context type. This layer's answer is
    // therefore the one acted on, which is why decidesWhereTheSubscriptionStarts() stays true here.
    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, @Nullable StartAt startAt, Consumer<CloudEvent> action) {
        Objects.requireNonNull(startAt, "Start at supplier cannot be null");
        return acceptedEverywhere(subscriptionId, route(subscriptionId, filter, startAt).subscribe(subscriptionId, filter, startAt, action));
    }

    /**
     * Holds the subscription paused in the catch-up model it is routed to, as {@link SubscriptionModel#subscribePaused}
     * describes.
     */
    @Override
    public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        Objects.requireNonNull(startAt, "Start at supplier cannot be null");
        return acceptedEverywhere(subscriptionId, route(subscriptionId, filter, startAt).subscribePaused(subscriptionId, filter, startAt, action));
    }

    // listenForCatchup registers on every child, so every child takes the listeners, not only the one routed to
    private Subscription acceptedEverywhere(String subscriptionId, Subscription subscription) {
        presentCatchupModels().forEach(model -> model.catchupSubscriptionAcceptedBySibling(subscriptionId));
        return subscription;
    }

    // Route to the DCB, stream, or capability-agnostic catch-up model. A single-mode model has only one inner model and
    // always routes there. A dual-mode model routes by filter type first, since a global position start is ambiguous
    // between the position-ordered replays. An AgnosticSubscriptionFilter routes to the unscoped agnostic model so both
    // stream and DCB events are delivered; if there is no agnostic model (a DCB-only store) it falls back to the DCB
    // model, whose store has only DCB events anyway. Only an already-resolved start is inspected, so routing reads no
    // position storage. A null filter with a position start is refused instead of guessed.
    private SubscriptionModel route(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt) {
        if (filter instanceof AgnosticSubscriptionFilter) {
            if (agnosticCatchupSubscriptionModel != null) {
                return agnosticCatchupSubscriptionModel;
            }
            return Objects.requireNonNull(dcbCatchupSubscriptionModel);
        }
        return routesToDcb(subscriptionId, filter, startAt)
                ? Objects.requireNonNull(dcbCatchupSubscriptionModel)
                : Objects.requireNonNull(streamCatchupSubscriptionModel);
    }

    private boolean routesToDcb(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt) {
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
        boolean positionStart = StreamCatchupSubscriptionModel.startsAtExplicitGlobalPosition(startAt, CatchupSubscriptionModel.class);
        // Without a filter the position could be a stream position or a DCB position, and routing it to DCB would
        // silently drop the stream events after it
        if (positionStart && filter == null) {
            throw new IllegalArgumentException("Subscription '" + subscriptionId + "' has no subscription filter and starts at a position checkpoint, which a model with both a stream and a DCB store cannot route. Pass a "
                    + StreamSubscriptionFilter.class.getSimpleName() + " for stream events, a " + DcbSubscriptionFilter.class.getSimpleName() + " for DCB events, or an "
                    + AgnosticSubscriptionFilter.class.getSimpleName() + " for both.");
        }
        return positionStart;
    }

    // Whichever catch-up children this configuration wired. Only the live delegate is always present.
    private Stream<AbstractCatchupSubscriptionModel> presentCatchupModels() {
        return Stream.of(streamCatchupSubscriptionModel, dcbCatchupSubscriptionModel, agnosticCatchupSubscriptionModel)
                .filter(Objects::nonNull);
    }

    // stopReplayLeavingTheActions() rather than a child's own stop(), which would reach the shared live delegate once
    // per child. The children have to be told so a replay already in flight stops delivering and is parked. A child
    // that fails to park a replay doesn't keep the others or the live delegate from stopping. The stop then waits once,
    // up to a second in all, for the actions the children's replays let through, before the live delegate stops. The
    // children share one model lock, so the whole stop runs alone against a start or a shutdown of any of them. Called
    // from inside the action of a live call or a replay, it takes effect once the action has returned, as runInTurn
    // describes.
    /**
     * Stops the live delegate and parks the replays in flight of every catch-up child this model wired, as
     * {@link AbstractCatchupSubscriptionModel#stop()} describes for one child. A child that fails to park a replay
     * doesn't keep the others or the live delegate from stopping. The stop waits once, up to a second in all, for the
     * events the children's replays already handed to the subscriber's action, before the live delegate stops.
     * <p>
     * Called from inside the action of a live call or a replay of these children, it returns at once, before anything
     * is stopped, so a subscription that runs doesn't read as paused yet when it returns. It takes effect on another
     * thread once the action has returned, after the calls that action handed over before it, and what it throws there
     * is logged at {@code ERROR}. Until then the live delegate can go on delivering to the action, and other replays
     * can go on to their next event. The replay whose action made the call parks once the action has returned and
     * delivers no further event until a {@code start(true)} or a resume runs it again, also when the call hasn't taken
     * effect by then. Once a {@code shutdown()} has begun by the time the call gets there, it changes nothing.
     * <p>
     * From any other thread it runs alone against a start, a stop or a shutdown of any child, waits for the calls such
     * actions handed over before it and takes effect after them, or changes nothing when a {@code shutdown()} has begun
     * by then.
     *
     * @throws IllegalStateException as {@link AbstractCatchupSubscriptionModel#stop()} describes, and when the live
     *                               delegate's {@code shutdown()}, run on the thread that runs the calls handed over
     *                               from an action, calls it without the model lock. That shutdown has no lock only while
     *                               a start is in the live delegate's own {@code start(..)} or the thread that holds the
     *                               lock waits for one subscription. Under the lock the call isn't refused for that.
     *                               Nothing was changed when it throws.
     */
    @Override
    public void stop() {
        anyCatchupModel().runInTurn(this, "stop()", presentCatchupModels().toList(), this::stopTheReplaysAndTheLiveDelegate);
    }

    // Under the model lock. Also run by a start(..) once more for a stop() made from inside it
    private void stopTheReplaysAndTheLiveDelegate() {
        anyCatchupModel().stopBegins();
        List<AbstractCatchupSubscriptionModel.ActionInFlight> admitted = new ArrayList<>();
        List<Runnable> steps = new ArrayList<>();
        presentCatchupModels().forEach(model -> steps.add(() -> model.stopReplayLeavingTheActions(admitted)));
        steps.add(() -> AbstractCatchupSubscriptionModel.awaitTheAdmittedActions(admitted, "stop"));
        steps.add(getWrappedSubscriptionModel()::stop);
        AbstractCatchupSubscriptionModel.runEach(steps, Runnable::run);
    }

    // The claim is shared by every child, so any of them hands it out
    private AbstractCatchupSubscriptionModel.Claim claim(String subscriptionId) {
        return anyCatchupModel().claim(subscriptionId);
    }

    // Any child, for what every child shares
    private AbstractCatchupSubscriptionModel anyCatchupModel() {
        return presentCatchupModels().findFirst().orElseThrow();
    }

    // Package-private for the test that stands where AbstractCatchupSubscriptionModel.runBetweenTheHandedCallsAndTheLock
    // describes, on the child that runs the lifecycle calls of this model. Not public, and not part of its contract
    void runBetweenTheHandedCallsAndTheLock(Runnable hook) {
        anyCatchupModel().runBetweenTheHandedCallsAndTheLock(hook);
    }

    // Package-private for the test that stands where AbstractCatchupSubscriptionModel.runBetweenStoppedAndTheList
    // describes, on every child. Not public, and not part of its contract
    void runBetweenStoppedAndTheList(Runnable hook) {
        presentCatchupModels().forEach(model -> model.runBetweenStoppedAndTheList(hook));
    }

    // Package-private for the test that stands where AbstractCatchupSubscriptionModel.runBetweenTheParkAndTheCheck
    // describes, on every child. Not public, and not part of its contract
    void runBetweenTheParkAndTheCheck(Runnable hook) {
        presentCatchupModels().forEach(model -> model.runBetweenTheParkAndTheCheck(hook));
    }

    // Package-private for the test that stands where
    // AbstractCatchupSubscriptionModel.runBetweenTheHandoverLockAndTheHandover describes, on every child. Not public,
    // and not part of its contract
    void runBetweenTheHandoverLockAndTheHandover(Runnable hook) {
        presentCatchupModels().forEach(model -> model.runBetweenTheHandoverLockAndTheHandover(hook));
    }

    // Package-private for the test that stands where
    // AbstractCatchupSubscriptionModel.runWhenACallWaitsForTheHandoverLock describes, on every child. Not public, and not
    // part of its contract
    void runWhenACallWaitsForTheHandoverLock(Consumer<String> hook) {
        presentCatchupModels().forEach(model -> model.runWhenACallWaitsForTheHandoverLock(hook));
    }

    // beginStart() rather than a child's own start(), for the same reason stop() uses stopReplay(). The parked replays
    // run again only once the live delegate is started, so each hands over to a delegate that runs, and only when
    // resuming automatically, as the delegate itself resumes only then. When the delegate's start throws, each child
    // that was stopped stops again, unless the delegate runs, or a resume of the delegate came in the meantime. When
    // the delegate runs after it threw, no child stops again, and the start resumes what a start that returned resumes
    // before it throws, as a child's own start does. The
    // whole start runs alone under the model lock the children share, and called from inside the action of a live call or
    // a replay it takes effect once the action has returned, as runInTurn describes. A shutdown under way when its turn
    // begins, or one that begins after it was called, keeps it from starting the delegate, and one that comes while the delegate starts doesn't wait for it, as startTheLiveDelegate
    // describes. The delegate is asked whether it runs once,
    // before any child takes its lock.
    // When a subscription the delegate holds paused would replay on resumeSubscription(..), a replay that a cancel ended
    // for one hasn't returned yet, or a cancel is under way, the delegate starts without resuming anything and each
    // subscription it holds paused, or that a cancel is under way for while they are listed, is resumed as
    // resumeSubscription(..) resumes it, one at a time, as a child's own start does. The children share the
    // count of cancels started, so each child's check sees a cancel under way while that child reads.
    // Reading the stored positions to decide that is part of starting, so a read that throws stops each child again as
    // a delegate that throws does.
    /**
     * Starts the live delegate and, when {@code resumeSubscriptionsAutomatically} is {@code true}, runs the parked
     * replays of every catch-up child this model wired again, as {@link AbstractCatchupSubscriptionModel#start(boolean)}
     * describes for one child. The whole start runs alone against a start, a stop or a shutdown of any child.
     * <p>
     * Called from inside the action of a live call or a replay of these children, it returns at once, before anything
     * is started. It takes effect on another thread once the action has returned, after the calls that action handed
     * over before it, and what it throws there is logged at {@code ERROR}. Once a {@code shutdown()} has begun by the
     * time it gets there, it reads nothing and changes nothing.
     * <p>
     * From any other thread it waits for the calls such actions handed over before it and takes effect after them, or
     * changes nothing when a {@code shutdown()} has begun by then.
     *
     * @throws IllegalStateException as {@link AbstractCatchupSubscriptionModel#start(boolean)} describes, and when the
     *                               live delegate's {@code shutdown()}, run on the thread that runs the calls handed
     *                               over from an action, calls it without the model lock. That shutdown has no lock only
     *                               while a start is in the live delegate's own {@code start(..)} or the thread that
     *                               holds the lock waits for one subscription. Under the lock the call isn't refused for
     *                               that. Nothing was changed when it throws.
     */
    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        // Read before the wait for the lock, as a child's own start does
        long shutdownsBegunBefore = anyCatchupModel().shutdownsBegun(this);
        AbstractCatchupSubscriptionModel.StartResumes startResumes = anyCatchupModel().new StartResumes(this, presentCatchupModels().toList(), this::resumeFromStart);
        anyCatchupModel().runStartInTurn(this, resumeSubscriptionsAutomatically, startResumes,
                () -> startInTurn(resumeSubscriptionsAutomatically, startResumes, shutdownsBegunBefore, false));
    }

    // start(false) for a resume, from the count of shutdowns the resume read as it began, so the resume's decision to
    // start and the start count a shutdown() as begun from the same moment. Answers whether the start marked the
    // children started, which it doesn't once a shutdown() has begun since
    private boolean startForTheResume(long shutdownsBegunBefore) {
        AbstractCatchupSubscriptionModel.StartResumes startResumes = anyCatchupModel().new StartResumes(this, presentCatchupModels().toList(), this::resumeFromStart);
        AtomicBoolean began = new AtomicBoolean();
        anyCatchupModel().runStartInTurn(this, false, startResumes, () -> began.set(startInTurn(false, startResumes, shutdownsBegunBefore, true)));
        return began.get();
    }

    // The turn of a start(..). With unlessShutDownSince it marks the children started only when no shutdown() has begun
    // since shutdownsBegunBefore, and answers whether it did
    private boolean startInTurn(boolean resumeSubscriptionsAutomatically, AbstractCatchupSubscriptionModel.StartResumes startResumes, long shutdownsBegunBefore,
                                boolean unlessShutDownSince) {
        record Begun(AbstractCatchupSubscriptionModel.LifecycleCall call, Map<AbstractCatchupSubscriptionModel, AbstractCatchupSubscriptionModel.StartAttempt> attempts) {
        }
        Supplier<Begun> begin = () -> {
            AbstractCatchupSubscriptionModel.LifecycleCall call = anyCatchupModel().startBegins();
            Map<AbstractCatchupSubscriptionModel, AbstractCatchupSubscriptionModel.StartAttempt> attempts = new LinkedHashMap<>();
            presentCatchupModels().forEach(model -> attempts.put(model, model.beginStart(call)));
            return new Begun(call, attempts);
        };
        Begun begun = unlessShutDownSince ? anyCatchupModel().beginUnlessShutDownSince(this, shutdownsBegunBefore, begin) : begin.get();
        if (begun == null) {
            return false;
        }
        AbstractCatchupSubscriptionModel.LifecycleCall call = begun.call();
        Map<AbstractCatchupSubscriptionModel, AbstractCatchupSubscriptionModel.StartAttempt> attempts = begun.attempts();
        startResumes.began(attempts);
        try {
            // Walking the stored positions counts as part of starting the delegate, as a child's own start does. A failure
            // of one subscription doesn't throw here, its own resume throws it. What it answers decides nothing, since a
            // start(true) resumes each subscription the delegate holds paused either way
            if (resumeSubscriptionsAutomatically) {
                presentCatchupModels().anyMatch(model -> model.anyResumeReplays(startResumes.reads()));
            }
        } catch (Throwable e) {
            undoStart(attempts, attempts.values().stream().anyMatch(AbstractCatchupSubscriptionModel.StartAttempt::wasStopped)
                    && AbstractCatchupSubscriptionModel.runsAfterFailedStart(getWrappedSubscriptionModel(), e), e);
            throw e;
        }
        anyCatchupModel().startUnlessStoppedFromInside(this, call, shutdownsBegunBefore, this::stopTheReplaysAndTheLiveDelegate, getWrappedSubscriptionModel()::stop, () -> {
            try {
                // Never asked to resume, as a child's own start does, see resumeAsTheStartAsked
                anyCatchupModel().startTheLiveDelegate(this, shutdownsBegunBefore, () -> getWrappedSubscriptionModel().start(false));
            } catch (Throwable e) {
                // Resumes run only when the delegate runs after the failed start, and then no child stops again, so
                // resuming a subscription starts no stopped child. Otherwise the parked replays stay parked. The delegate
                // isn't asked when the answer changes nothing, as a start(false) of started children. A delegate that
                // already ran before this start answers that it runs also when it threw before it did anything, so such
                // a start resumes as one that took effect
                boolean liveDelegateRuns = (resumeSubscriptionsAutomatically || attempts.values().stream().anyMatch(AbstractCatchupSubscriptionModel.StartAttempt::wasStopped))
                        && AbstractCatchupSubscriptionModel.runsAfterFailedStart(getWrappedSubscriptionModel(), e);
                undoStart(attempts, liveDelegateRuns, e);
                if (liveDelegateRuns) {
                    try {
                        resumeOnceTheLiveDelegateStarted(resumeSubscriptionsAutomatically, startResumes, call, attempts, shutdownsBegunBefore);
                    } catch (Throwable resumeFailed) {
                        AbstractCatchupSubscriptionModel.addSuppressed(e, resumeFailed);
                    }
                }
                throw e;
            }
            attempts.forEach(AbstractCatchupSubscriptionModel::liveStartReturned);
            resumeOnceTheLiveDelegateStarted(resumeSubscriptionsAutomatically, startResumes, call, attempts, shutdownsBegunBefore);
        });
        return true;
    }

    // In the turn of a start(..), once the delegate's start(..) has returned or thrown
    private void resumeOnceTheLiveDelegateStarted(boolean resumeSubscriptionsAutomatically, AbstractCatchupSubscriptionModel.StartResumes startResumes,
                                                  AbstractCatchupSubscriptionModel.LifecycleCall call,
                                                  Map<AbstractCatchupSubscriptionModel, AbstractCatchupSubscriptionModel.StartAttempt> attempts, long shutdownsBegunBefore) {
        try {
            resumeAsTheStartAsked(resumeSubscriptionsAutomatically, startResumes, call, attempts, shutdownsBegunBefore);
        } finally {
            attempts.forEach(AbstractCatchupSubscriptionModel::forgetTheResumesMadeInside);
        }
    }

    private void resumeAsTheStartAsked(boolean resumeSubscriptionsAutomatically, AbstractCatchupSubscriptionModel.StartResumes startResumes,
                                       AbstractCatchupSubscriptionModel.LifecycleCall call,
                                       Map<AbstractCatchupSubscriptionModel, AbstractCatchupSubscriptionModel.StartAttempt> attempts, long shutdownsBegunBefore) {
        // A shutdown that didn't wait for this start has forgotten the catch-ups by now, so nothing is resumed after it.
        // A stop() made from inside this start has stopped the delegate, so nothing is resumed after it either
        if (anyCatchupModel().shutDownSince(this, shutdownsBegunBefore) || anyCatchupModel().lastCallSince(call).liveDelegateStopped()) {
            return;
        }
        // Each also when an earlier one throws, so a parked replay whose claim fails holds up no other subscription
        List<Runnable> resumes = new ArrayList<>();
        // A start(true) runs every parked replay and resumes every subscription the delegate holds paused, also those a
        // resume from inside the delegate's start left parked, but none a pause, a stop() or a stopReplay() since the
        // start began kept paused or parked
        if (resumeSubscriptionsAutomatically) {
            resumes.add(() -> AbstractCatchupSubscriptionModel.runEach(presentCatchupModels().toList(),
                    model -> model.relaunchParkedReplays(subscriptionId -> startStillResumes(attempts, subscriptionId), startResumes)));
            resumes.add(() -> AbstractCatchupSubscriptionModel.resumeEach(anyCatchupModel().subscriptionsTheLiveDelegateHoldsPaused(), id -> {
                if (!anyCatchupModel().shutDownSince(this, shutdownsBegunBefore) && !anyCatchupModel().lastCallSince(call).liveDelegateStopped()
                        && startStillResumes(attempts, id)) {
                    startResumes.resumeAsReadOrAfterTheTurn(id);
                }
            }));
        } else {
            resumes.add(() -> AbstractCatchupSubscriptionModel.runEach(attempts.entrySet(), started -> started.getKey().relaunchTheReplaysResumedInside(started.getValue())));
        }
        try {
            AbstractCatchupSubscriptionModel.runEach(resumes, Runnable::run);
        } finally {
            startResumes.turnEnds(call, shutdownsBegunBefore);
        }
    }

    // Whether the start of attempts still resumes subscriptionId, asked of every child, since a pause through this model
    // counts on the child that takes it and on anyCatchupModel(), and a stopReplay() of any child counts
    private static boolean startStillResumes(Map<AbstractCatchupSubscriptionModel, AbstractCatchupSubscriptionModel.StartAttempt> attempts, String subscriptionId) {
        return attempts.entrySet().stream().allMatch(started -> started.getKey().startStillResumes(started.getValue(), subscriptionId));
    }

    // Each child that was stopped stops again, unless the delegate runs or a resume of it came in the meantime
    private static void undoStart(Map<AbstractCatchupSubscriptionModel, AbstractCatchupSubscriptionModel.StartAttempt> attempts, boolean liveDelegateRuns, Throwable e) {
        attempts.forEach((model, attempt) -> model.undoStart(attempt, liveDelegateRuns, e));
    }

    // Asks the catch-up children too, because a replay is running before the live delegate has registered the
    // subscription. Repeating the delegate's answer per child is harmless here, unlike in stop() and start().
    @Override
    public boolean isRunning() {
        return presentCatchupModels().anyMatch(AbstractCatchupSubscriptionModel::isRunning)
                || getWrappedSubscriptionModel().isRunning();
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return presentCatchupModels().anyMatch(model -> model.isRunning(subscriptionId))
                || getWrappedSubscriptionModel().isRunning(subscriptionId);
    }

    /**
     * A subscription lives in exactly one of the inner catch-up models, so asking all of them is the same as asking
     * the one that owns it, and the delegate is not asked at all: it only ever sees a subscription that has already
     * handed over.
     */
    @Override
    public boolean isCatchingUp(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        return presentCatchupModels().anyMatch(model -> model.isCatchingUp(subscriptionId));
    }

    /**
     * Registered on every mode-specific model, since which one ends up running this id is not known until it
     * subscribes. Answers true only when every present one accepts, so a model that cannot report its boundaries
     * makes the whole registration false and the caller falls back to polling, rather than leaving the id able to
     * land on a model that says nothing.
     */
    @Override
    public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        // A paused id counts as not running here, as it does in each child
        boolean idRunning = !isPaused(subscriptionId) && isRunning(subscriptionId);
        return presentCatchupModels().map(model -> model.listenForCatchup(subscriptionId, listener, idRunning))
                .reduce(Boolean.TRUE, (a1, b1) -> a1 && b1);
    }

    @Override
    public void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        presentCatchupModels().forEach(model -> model.stopListeningForCatchup(subscriptionId, listener));
    }

    // Not paused while resumeSubscription(String, StartAt) runs for a subscription that ran, which reads as running until then
    @Override
    public boolean isPaused(String subscriptionId) {
        return !anyCatchupModel().isRepositioning(subscriptionId) && (presentCatchupModels().anyMatch(model -> model.isPaused(subscriptionId))
                || (presentCatchupModels().noneMatch(model -> model.isReplayingToResume(subscriptionId)) && getWrappedSubscriptionModel().isPaused(subscriptionId)));
    }

    // Every child wraps the same live delegate and shares the record of replayed events under way, so each answers for
    // all of them, and empty when any child is
    @Override
    public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
        Optional<CompletableFuture<Void>> drained = Optional.empty();
        for (AbstractCatchupSubscriptionModel model : presentCatchupModels().toList()) {
            drained = model.drained(subscriptionId);
            if (drained.isEmpty()) {
                return Optional.empty();
            }
        }
        return drained;
    }

    /**
     * Runs a replay a stop parked, or that was subscribed while this model was stopped, and passes any other
     * subscription to the live delegate. When this model is stopped and the subscription is paused, this first starts
     * the model without resuming anything else, as resuming a subscription starts the live delegate, so a subscription
     * made afterwards replays at once, whichever mode it uses. It starts the model the same way when a replay of the
     * subscription that a {@link #stop()} missed or gave up on still runs on a stopped catch-up, so that replay goes on
     * instead of parking.
     * <p>
     * When the position stored for the subscription is one a catch-up replays from, such as the position another
     * node's catch-up stored while it replayed, the catch-up the subscription was made through replays from there
     * before the live delegate resumes it. The live delegate can't open its live feed at such a position, and would
     * resume from its own position instead, past events nobody delivered to the subscription. The replay can deliver
     * events this node already delivered.
     * <p>
     * After a {@link #cancelSubscription(String)} that threw, the replay that cancel ended can still be in the
     * subscription's action or in a read of the history, also when a {@link #stop()} came before or after the cancel. A
     * replay this starts waits on its own thread until that replay has returned. When this doesn't replay, it waits up
     * to ten seconds for that replay to return before the live delegate resumes the subscription, and throws
     * {@link IllegalStateException} without resuming it when the replay hasn't returned by then. It runs alone, so a
     * {@link #pauseSubscription(String)} or {@link #cancelSubscription(String)} for the subscription that comes meanwhile
     * doesn't run until it returns, and neither does a {@link #stop()}.
     * <p>
     * A resume while a replay for the subscription runs returns the handle of that replay. A pause asked while the replay
     * still reads history is dropped, so the replay hands over and the subscription runs.
     * <p>
     * When another call for the subscription still runs after ten seconds, this throws {@link IllegalStateException}
     * without resuming the subscription. A model that was stopped is started by then, unless a {@code shutdown()} has
     * begun since this resume began, or a catch-up replay of the subscription holds its handover lock for ten seconds
     * more.
     * <p>
     * It runs alone against the {@link #start(boolean)}, {@link #stop()} and {@code shutdown()} calls of this model, so
     * none of them takes effect between the moment it finds the model stopped or running and the moment it starts the
     * model or the live delegate resumes the subscription. It reads the positions stored for the subscription before
     * that, without the model lock unless the calling thread holds it, such as in code a start runs, and reads them
     * again when a stop, or a write of the subscription's position by this model, came in between, so a checkpoint
     * storage that doesn't answer holds up this resume alone. A write by another node, or by another model instance
     * over the same storage, isn't seen, and the resume goes on from what it read. It waits with no deadline for one
     * of them under way, and one of them made while it runs waits for it the same way. It also waits with no deadline for the calls that actions
     * handed over before it, so a resume made after an action's {@code stop()} takes effect after that stop. When it
     * waited for such calls and a {@code shutdown()} began meanwhile, it changes nothing, and the
     * {@code waitUntilStarted} of the handle it returns answers {@code false}. When a {@code shutdown()} begins while it
     * waits for a replay of the subscription to hand over or park, or for a cancelled replay to return, it resumes
     * nothing, and {@code waitUntilStarted} answers {@code false} the same way. While code a caller supplied, such as a
     * {@code StartAt.dynamic} function a {@code start(true)} or a resume asks, runs under the model lock, either wait
     * ends ten seconds after it began, or after that code began if later, and this throws
     * {@link IllegalStateException} and changes nothing, since that code may be waiting for this resume. The same holds
     * for {@link #start(boolean)}, {@link #stop()} and {@link #resumeSubscription(String, StartAt)}. A
     * {@code shutdown()} waiting that way throws {@link IllegalStateException} too, after it has ended the catch-up
     * replays and marked the model as shutting down, and the wrapped model is shut down once that code has returned,
     * with no further call. That also holds when a closing Spring context makes the {@code shutdown()}, through the
     * {@code @PreDestroy} of this model or of a model wrapping it, and nothing calls it again. While that code never
     * returns, the wrapped model goes on running.
     * <p>
     * A paused subscription that a {@code start(true)} still has to resume, because the start's read of its stored
     * position hadn't answered by the end of the start's turn, counts as resumed by that start, as
     * {@link #pauseSubscription(String)} describes. Resuming it throws {@link SubscriptionAlreadyRunningException} and
     * changes nothing, and the start then resumes it. After a {@link #stop()} that began since that start's turn, it is
     * resumed as any other paused subscription is.
     * <p>
     * On a thread that runs a replay of this model outside the action, such as in a {@link CatchupListener}, or that is
     * in the middle of a call for one of its subscriptions, it neither waits nor runs alone, so it takes effect before
     * the calls actions handed over, and a {@link #stop()} from another thread can take effect while it runs. When the
     * model was stopped by then and the subscription is paused, it throws {@link IllegalStateException} there as
     * {@link #start(boolean)} does, and changes nothing.
     * <p>
     * Called from inside the action of a live call or a replay of this model, it returns at once and changes nothing
     * yet, also when the model runs. Once the action has returned, the lifecycle thread resumes the subscription as
     * described above, after every call the action handed over before it, apart from a call for a single subscription
     * that hasn't begun within ten seconds. The lifecycle thread goes on without that call then, and when the call holds
     * the claim of this subscription, the resume waits up to ten seconds more for it and then throws. So {@code stop()} and then
     * {@code resumeSubscription(id)} from one action leave the model running and the subscription resumed. A
     * {@link #pauseSubscription(String)}, {@link #resumeSubscription(String, StartAt)}, {@link #cancelSubscription(String)}
     * or subscribe the action makes afterwards takes effect after it too, unless the resume has entered its turn and
     * not finished within ten seconds, such as when it reads again from a checkpoint storage that doesn't answer. The
     * lifecycle thread then goes on with those calls, and the resume takes effect once it finishes. The handle it
     * returns starts once the lifecycle thread has resumed the subscription, so don't wait for it inside the action. A
     * wait there never sees it start, since the resume runs only once the action has returned. Its
     * {@code waitUntilStarted} answers {@code false} when a {@code shutdown()} has begun by then, and
     * throws what the resume threw there, which is also logged at {@code ERROR}. In 0.34.0 the resume ran on the
     * action's thread before the action returned.
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        Subscription handedOver = anyCatchupModel().resumeOnceTheActionHasReturned(this, "resumeSubscription(" + subscriptionId + ")", subscriptionId, () -> resumeSubscription(subscriptionId));
        if (handedOver != null) {
            return handedOver;
        }
        return anyCatchupModel().resumeReadingFirst(this, subscriptionId, presentCatchupModels().toList(), read -> resumeAlone(subscriptionId, read));
    }

    // Run in turn with the lifecycle calls, see AbstractCatchupSubscriptionModel.resumeInTurn, so no start, stop or
    // shutdown completes between the reads of stopped below and the start or the live delegate's resume they decide.
    // Reads no storage, see AbstractCatchupSubscriptionModel.ResumeRead
    private @Nullable Subscription resumeAlone(String subscriptionId, AbstractCatchupSubscriptionModel.ResumeRead read) {
        anyCatchupModel().refuseWhileAStartOwesTheResume(subscriptionId);
        return resumeAlone(subscriptionId, read, true, null, null, null);
    }

    private @Nullable Subscription resumeFromStart(String subscriptionId, AbstractCatchupSubscriptionModel.ResumeRead read, boolean mayStart,
                                                   AbstractCatchupSubscriptionModel.@Nullable OwedResume owed,
                                                   Map<AbstractCatchupSubscriptionModel, Long> pausesAsTheStartBegan,
                                                   @Nullable BooleanSupplier registrationKept) {
        return resumeAlone(subscriptionId, read, mayStart, owed, pausesAsTheStartBegan, registrationKept);
    }

    // With mayStart false a stopped child stays stopped, so a replay this starts parks itself. With owed set, see
    // AbstractCatchupSubscriptionModel.ResumeAlone. Changes nothing when, by the time it holds the claim, a shutdown() is
    // under way or has begun since this resume began, since the wait for the claim counts as a wait for one subscription,
    // and a shutdown() can shut the delegate down meanwhile without the lock. pausesAsTheStartBegan is null unless a
    // start(..) resumes. A registrationKept that answers false under the claim changes nothing either
    private @Nullable Subscription resumeAlone(String subscriptionId, AbstractCatchupSubscriptionModel.ResumeRead read, boolean mayStart,
                                               AbstractCatchupSubscriptionModel.@Nullable OwedResume owed,
                                               @Nullable Map<AbstractCatchupSubscriptionModel, Long> pausesAsTheStartBegan,
                                               @Nullable BooleanSupplier registrationKept) {
        boolean fromStart = pausesAsTheStartBegan != null;
        if (owed != null && !owed.stillOwed(anyCatchupModel())) {
            return null;
        }
        long shutdownsBegunBefore = anyCatchupModel().shutdownsBegun(this);
        AbstractCatchupSubscriptionModel.ShutdownSnapshot since = new AbstractCatchupSubscriptionModel.ShutdownSnapshot(this, shutdownsBegunBefore);
        boolean started = false;
        boolean startsFirst = false;
        while (true) {
            // Started with no claim held, since a start that fails parks the replays of other ids under their claims. A
            // shutdown() begun since this resume began keeps the start from changing anything, and the resume changes
            // nothing either then
            if (startsFirst) {
                if (!startForTheResume(shutdownsBegunBefore)) {
                    return null;
                }
                started = true;
            }
            String whatChanged = started ? AbstractCatchupSubscriptionModel.STARTED_BUT_NOT_RESUMED : AbstractCatchupSubscriptionModel.NOTHING_CHANGED;
            boolean startedSoFar = started;
            try (AbstractCatchupSubscriptionModel.Claim ignored = fromStart ? anyCatchupModel().claimForStartResume(subscriptionId)
                    : anyCatchupModel().claim(subscriptionId, whatChanged,
                    () -> !startedSoFar && startsAsTheResumeGivesUp(subscriptionId, mayStart, shutdownsBegunBefore) ? AbstractCatchupSubscriptionModel.STARTED_BUT_NOT_RESUMED : whatChanged)) {
                // Asked again under the claim, which a pause or a cancel that takes the resume off holds
                if (anyCatchupModel().shutDownSince(this, shutdownsBegunBefore) || owed != null && !owed.stillOwed(anyCatchupModel())
                        || registrationKept != null && !registrationKept.getAsBoolean()
                        || pausesAsTheStartBegan != null && AbstractCatchupSubscriptionModel.pausedSinceTheStartBegan(pausesAsTheStartBegan, subscriptionId)) {
                    return null;
                }
                presentCatchupModels().forEach(model -> model.forgetThePause(subscriptionId));
                // A child a stopReplay() came after leaves a replay parked or owing its park as it is, as that stopReplay()
                // would have left the replay the resume started
                Predicate<AbstractCatchupSubscriptionModel> parks = model -> owed != null && owed.parksOn(model);
                // Decided under the handover lock the children share, which every park holds, so the replay stays parked
                // or running as found here. The children are started first when one is stopped, since the claim and this
                // lock are given back for the start, and once they run and the owed park is cleared on every child parks
                // answers false for, a running replay goes on there
                try (AbstractCatchupSubscriptionModel.HandoverLock alsoIgnored = anyCatchupModel().lockHandover(subscriptionId)) {
                    // Asked again once the lock is held, since a shutdown() can clear the replays and shut the live
                    // delegate down while this waits for it
                    if (anyCatchupModel().shutDownSince(this, shutdownsBegunBefore)) {
                        return null;
                    }
                    startsFirst = startsTheChildren(subscriptionId, mayStart, started);
                    // And once the wrapped model has answered, since a shutdown() can shut the live delegate down while
                    // it is asked
                    if (anyCatchupModel().shutDownSince(this, shutdownsBegunBefore)) {
                        return null;
                    }
                    if (!startsFirst) {
                        // A replay a stop gave up on goes on once this resume is asked, as one it runs again does
                        presentCatchupModels().filter(parks.negate()).forEach(model -> model.clearTheParkOwedBy(subscriptionId));
                    }
                }
                if (startsFirst) {
                    continue;
                }
                AbstractCatchupSubscriptionModel parkedIn = presentCatchupModels().filter(model -> model.hasParkedReplay(subscriptionId)).findFirst().orElse(null);
                if (parkedIn != null) {
                    if (parks.test(parkedIn)) {
                        return null;
                    }
                    Subscription relaunched = parkedIn.relaunchParkedReplay(subscriptionId, owed, since);
                    if (relaunched != null) {
                        return relaunched;
                    }
                }
                // A pause asked during a replay is taken off under the handover lock the children share, so the replay's
                // handover either applies the pause before this, and the live delegate then resumes the subscription, or
                // finds no pause and hands over with the subscription running
                try (AbstractCatchupSubscriptionModel.HandoverLock alsoIgnored = anyCatchupModel().lockHandover(subscriptionId)) {
                    presentCatchupModels().forEach(model -> model.pauseRequestedDuringCatchup.remove(subscriptionId));
                    for (AbstractCatchupSubscriptionModel model : presentCatchupModels().toList()) {
                        Subscription replaying = model.replayToResume(subscriptionId, whatChanged, read, parks.test(model), owed, since);
                        if (replaying != null) {
                            return replaying;
                        }
                        // Asked again after the StartAt.dynamic(..) function the child asked, which can pause or cancel
                        // the subscription on this thread, since the claim is reentrant
                        if (owed != null && !owed.stillOwed(anyCatchupModel())) {
                            return null;
                        }
                    }
                }
                anyCatchupModel().awaitTheCancelledReplay(subscriptionId, whatChanged);
                // Whether a shutdown() began while this waited for a cancelled replay, or for a handover lock above, since
                // a shutdown() can shut the live delegate down meanwhile
                if (anyCatchupModel().shutDownSince(this, shutdownsBegunBefore)) {
                    return null;
                }
                Subscription resumed = anyCatchupModel().resumeTheLiveDelegateAsRead(read);
                // And once the delegate has resumed it, since a shutdown() can shut the delegate down meanwhile
                if (anyCatchupModel().shutDownSince(since)) {
                    return null;
                }
                presentCatchupModels().forEach(AbstractCatchupSubscriptionModel::liveDelegateResumed);
                return resumed;
            }
        }
    }

    // Whether a resume that hasn't started the children yet starts them, which it does once per resume. Also when a
    // replay a stop missed or gave up on still runs on a stopped child, since that replay parks once it finds the child
    // stopped. Decided from the children's own state first, so a resume of running children asks the wrapped model
    // nothing. The isPaused(id) calls count as a wait for one subscription, so a shutdown() shuts the live delegate down
    // while they wait. A resume from inside the live start of a start that found the children stopped starts nothing,
    // see stoppedForAResume
    private boolean startsTheChildren(String subscriptionId, boolean mayStart, boolean started) {
        return mayStart && !started && (presentCatchupModels().anyMatch(AbstractCatchupSubscriptionModel::stoppedForAResume) && anyCatchupModel().whileWaitingForOneSubscription(() -> isPaused(subscriptionId))
                || presentCatchupModels().anyMatch(model -> model.stoppedForAResume() && model.runsAReplayOfItsOwn(subscriptionId)));
    }

    // Run once a resume that hasn't started the children gives up waiting for the claim, with the claim not held. Starts
    // them when startsTheChildren says the resume starts them, so a stopped model is started by the time the resume
    // throws, as resumeSubscription(id) says, unless a shutdown() has begun since the resume began. Starts nothing and
    // waits for nothing more when no child is stopped, or on a thread without the model lock, such as a
    // CatchupListener's, which can't start them. Under the model lock the wait for the handover lock gives up after
    // LIFECYCLE_WAIT, and the start waits for no other lifecycle call. Decided under the handover lock, as in
    // resumeAlone. The wait for that lock and the isPaused(id) calls count as waits for one subscription, since the call
    // that kept the claim can hold either up, so a shutdown() goes on past them
    private boolean startsAsTheResumeGivesUp(String subscriptionId, boolean mayStart, long shutdownsBegunBefore) {
        if (!mayStart || presentCatchupModels().noneMatch(AbstractCatchupSubscriptionModel::stoppedForAResume) || !anyCatchupModel().holdsTheModelLock()
            || anyCatchupModel().shutDownSince(this, shutdownsBegunBefore)) {
            return false;
        }
        boolean starts;
        try (AbstractCatchupSubscriptionModel.HandoverLock ignored = anyCatchupModel().lockHandoverWithoutTheClaim(subscriptionId, AbstractCatchupSubscriptionModel.NOTHING_CHANGED)) {
            starts = !anyCatchupModel().shutDownSince(this, shutdownsBegunBefore) && startsTheChildren(subscriptionId, mayStart, false);
        }
        return starts && startForTheResume(shutdownsBegunBefore);
    }

    /**
     * Resumes the subscription the wrapped model holds paused at {@code startAt}, as
     * {@link StreamCatchupSubscriptionModel#resumeSubscription(String, StartAt)} describes, with the wrapped model as the
     * live delegate. The catch-up of this model that made the subscription decides what is stored and subscribes in
     * place of a replay held because the wrapped model lost its live start, and a replay in the way on any catch-up of
     * this model is held or waited for as that description says.
     * <p>
     * Called from inside the action of a live call or a replay of this model after that action handed a call over, such
     * as a {@link #stop()} or a {@link #resumeSubscription(String)}, it returns at once a handle and resumes the
     * subscription on the lifecycle thread, once the action has returned and that call has run.
     * The lifecycle thread waits up to ten seconds for a call for a single subscription handed over before this call,
     * such as a resume, to begin, and then goes on to this call. Such a call that hadn't entered its turn or taken its
     * claim by then changes nothing. One that had runs on, and when it holds the claim of the same subscription, this
     * waits up to ten seconds more for that claim and then throws. The handle's
     * {@code waitUntilStarted} throws what the resume threw there, which is also logged at {@code ERROR}.
     * <p>
     * {@link RepositionableSubscriptions#findIn} finds this model only when the wrapped model is repositionable.
     *
     * @throws UnsupportedOperationException if the wrapped model is not itself repositionable.
     * @throws org.occurrent.subscription.SubscriptionAlreadyRunningException if a catch-up of this model made the
     *         subscription and it runs, as that description says. In 0.34.0 the wrapped model was asked to resume it and
     *         threw its own exception.
     * @throws IllegalStateException if a replay in the way, or a position store a stopped replay began, doesn't return
     *         within ten seconds, as that description says. Nothing is stored then, so the caller can call this again.
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
        Subscription handedOver = anyCatchupModel().subscriptionBehindTheCallsTheActionHandedOver(this, "resumeSubscription(" + subscriptionId + ", " + startAt + ")", subscriptionId,
                () -> resumeSubscription(subscriptionId, startAt));
        if (handedOver != null) {
            return handedOver;
        }
        return anyCatchupModel().resumeSubscription(subscriptionId, startAt, presentCatchupModels().toList(), () -> isRunning(subscriptionId), () -> isPaused(subscriptionId));
    }

    /**
     * Tells {@code listener} about each subscription a catch-up of this model holds paused because the wrapped model lost
     * the live start its replay would go live from, and passes it on to the wrapped model, so a start position the
     * wrapped model refuses still reaches it. This model is found before the wrapped model when a caller looks the
     * capability up, so without passing it on, those refusals would never reach the listener.
     */
    @Override
    public void addStartRefusalListener(StartRefusalListener listener) {
        Objects.requireNonNull(listener, StartRefusalListener.class.getSimpleName() + " cannot be null");
        presentCatchupModels().forEach(model -> model.addHeldPausedListener(listener));
        StartRefusalReportingSubscriptions.findIn(subscriptionModel).ifPresent(wrapped -> wrapped.addStartRefusalListener(listener));
    }

    @Override
    public void removeStartRefusalListener(StartRefusalListener listener) {
        Objects.requireNonNull(listener, StartRefusalListener.class.getSimpleName() + " cannot be null");
        presentCatchupModels().forEach(model -> model.removeHeldPausedListener(listener));
        StartRefusalReportingSubscriptions.findIn(subscriptionModel).ifPresent(wrapped -> wrapped.removeStartRefusalListener(listener));
    }

    /**
     * True while a catch-up of this model still holds the replay it reported with {@code refusal}, or the wrapped model
     * still holds the subscription for it, since listeners are passed on to the wrapped model too.
     */
    @Override
    public boolean isHeldPausedFor(String subscriptionId, CatchupCannotResumeException refusal) {
        return presentCatchupModels().anyMatch(model -> model.holdsTheReplayHeldFor(subscriptionId, refusal))
               || StartRefusalReportingSubscriptions.findIn(subscriptionModel).map(wrapped -> wrapped.isHeldPausedFor(subscriptionId, refusal)).orElse(false);
    }

    /**
     * Answers what the wrapped model answers, since only the wrapped model holds a subscription paused for want of a
     * position at the present, and listeners are passed on to it.
     */
    @Override
    public boolean isHeldPausedFor(String subscriptionId, UnsupportedStartAtException refusal) {
        return StartRefusalReportingSubscriptions.findIn(subscriptionModel).map(wrapped -> wrapped.isHeldPausedFor(subscriptionId, refusal)).orElse(false);
    }

    /**
     * Answers what the wrapped model answers, since only the wrapped model refuses a start position after
     * {@code subscribe} has returned, and {@code false} when it doesn't report its refusals.
     */
    @Override
    public boolean reportsStartRefusals() {
        return StartRefusalReportingSubscriptions.findIn(subscriptionModel).map(StartRefusalReportingSubscriptions::reportsStartRefusals).orElse(false);
    }

    /**
     * What the wrapped model answers, and {@code false} when it doesn't declare it. A stream or DCB catch-up runs a replay
     * whose action threw {@code AttemptNotMade} again from the last position it stored, and the wrapped model delivers a
     * live event again.
     */
    @Override
    public boolean redeliversAnAttemptNotMade() {
        return RedeliveringSubscriptions.findIn(getWrappedSubscriptionModel()).map(RedeliveringSubscriptions::redeliversAnAttemptNotMade).orElse(false);
    }

    /**
     * Answers {@link RepositionableSubscriptions} and {@link RedeliveringSubscriptions} only when the wrapped model has
     * it, since {@link #resumeSubscription(String, StartAt)} resumes the subscription there, and a live event is delivered
     * again only when the wrapped model delivers it again. So this model is found where the wrapped model would be, and
     * nothing is found where nothing was. Answers every other capability as any model does.
     */
    @Override
    public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
        if ((type == RepositionableSubscriptions.class || type == RedeliveringSubscriptions.class) && !getWrappedSubscriptionModel().hasCapability(type)) {
            return Optional.empty();
        }
        return SubscriptionModel.super.capability(type);
    }

    /**
     * Pauses the subscription in the catch-up of this model that runs or holds its replay, or that has answered the
     * wrapped model that it takes the subscription over after the wrapped model lost its history, or in the wrapped
     * model otherwise.
     * <p>
     * A replay that still runs is held at once, so it lets no event through to the subscriber's action once this
     * returns, and runs again from the last position it stored once the subscription is resumed or {@code start(true)}
     * is called. A call to the action it let through before is waited for up to a second, apart from when this is
     * called from that action.
     * <p>
     * A paused subscription that a {@code start(true)} still has to resume, because the start's read of its stored
     * position hadn't answered by the end of the start's turn, counts as resumed by that start. Pausing it returns, and
     * the start then leaves it paused. After a {@link #stop()} that began since that start's turn, pausing it throws
     * {@link org.occurrent.subscription.SubscriptionNotRunningException}.
     * <p>
     * Called from inside the action of a live call or a replay of this model after that action handed a call over, such
     * as a {@link #stop()} or a {@link #resumeSubscription(String)}, it returns at once and pauses the subscription on
     * the lifecycle thread, once the action has returned and that call has run.
     * The lifecycle thread waits up to ten seconds for a call for a single subscription handed over before this call,
     * such as a resume, to begin, and then goes on to this call. Such a call that hadn't entered its turn or taken its
     * claim by then changes nothing. One that had runs on, and when it holds the claim of the same subscription, this
     * waits up to ten seconds more for that claim and then throws. What it throws there is logged at
     * {@code ERROR}.
     * Called on a thread that runs no action of the catch-up children, it isn't ordered behind the calls an action handed
     * over that haven't run yet, as a {@link #resumeSubscription(String)} is, so it can take effect before them.
     */
    @Override
    public void pauseSubscription(String subscriptionId) {
        if (anyCatchupModel().handedOverBehindTheCallsTheActionHandedOver(this, subscriptionId, "pauseSubscription(" + subscriptionId + ")", () -> pauseSubscription(subscriptionId))) {
            return;
        }
        // The live delegate doesn't have the subscription of a replay a subscribe started, and holds the one of a replay a
        // resume started paused, so the catch-up that runs or holds the replay takes the pause. Decided under the claim
        // the children share, so no other call for the subscription moves the replay between the decision and the
        // pause, and under the handover lock they share, so a pause that comes while the replay hands over waits until
        // the live delegate has the subscription or the handover has failed. A replay a subscribe started stops
        // counting as one this model runs before the live delegate has the subscription.
        try (AbstractCatchupSubscriptionModel.Claim ignored = claim(subscriptionId);
             AbstractCatchupSubscriptionModel.HandoverLock alsoIgnored = anyCatchupModel().lockHandover(subscriptionId)) {
            anyCatchupModel().pauseTakingOffTheOwedResume(subscriptionId, () -> {
                AbstractCatchupSubscriptionModel replaying = presentCatchupModels().filter(model -> model.runsReplayHere(subscriptionId)).findFirst().orElse(null);
                if (replaying != null) {
                    replaying.pauseSubscription(subscriptionId);
                } else {
                    getWrappedSubscriptionModel().pauseSubscription(subscriptionId);
                }
            });
        }
    }

    /**
     * Cancels the subscription in the catch-up of this model that runs or holds its replay and in the wrapped model, and
     * deletes its stored position. A cancel that throws keeps the stored position, and so does one during which a
     * subscribe of the same id made on this thread is kept.
     * <p>
     * Called from inside the action of a live call or a replay of this model after that action handed a call over, such
     * as a {@link #stop()} or a {@link #resumeSubscription(String)}, it returns at once and cancels the subscription on
     * the lifecycle thread, once the action has returned and that call has run.
     * The lifecycle thread waits up to ten seconds for a call for a single subscription handed over before this call,
     * such as a resume, to begin, and then goes on to this call. Such a call that hadn't entered its turn or taken its
     * claim by then changes nothing. One that had runs on, and when it holds the claim of the same subscription, this
     * waits up to ten seconds more for that claim and then throws. What it throws there is logged at
     * {@code ERROR}. A subscribe made there waits the same way, in the catch-up of this model it is routed to.
     * Called on a thread that runs no action of the catch-up children, it isn't ordered behind the calls an action handed
     * over that haven't run yet, as a {@link #resumeSubscription(String)} is, so it can take effect before them.
     * Neither is a subscribe made on such a thread.
     */
    @Override
    public void cancelSubscription(String subscriptionId) {
        if (anyCatchupModel().handedOverBehindTheCallsTheActionHandedOver(this, subscriptionId, "cancelSubscription(" + subscriptionId + ")", () -> cancelSubscription(subscriptionId))) {
            return;
        }
        // Neither mode is known ahead of time for a bare subscriptionId, so tell both inner models to drop their own
        // bookkeeping for it (a no-op on whichever one wasn't running it) and cancel the shared live delegate once. The
        // child that runs the replay waits up to a second for an action it let through before the delegate's cancel.
        try (AbstractCatchupSubscriptionModel.Claim ignored = anyCatchupModel().claimWithoutWaitingForAsks(subscriptionId)) {
            Runnable cancelAskedSubscribes = anyCatchupModel().askedSubscribesToCancel(subscriptionId);
            boolean nothingKept = anyCatchupModel().cancelKeepingWhatWasSubscribedOnFailure(subscriptionId, () -> {
                presentCatchupModels().forEach(model -> model.cancelRunningCatchup(subscriptionId));
                try {
                    subscriptionModel.cancelSubscription(subscriptionId);
                } finally {
                    anyCatchupModel().positionMayHaveMoved(subscriptionId);
                }
            });
            // Each child, as a pause through this model counts on the child that takes it too
            presentCatchupModels().forEach(model -> model.forgetThePause(subscriptionId));
            if (nothingKept) {
                // Position storage is shared config, not per-mode state. Either inner model's config deletes the same
                // storage entry, so delegate to whichever is present instead of deleting twice.
                if (streamCatchupSubscriptionModel != null) {
                    streamCatchupSubscriptionModel.deletePositionFromStorage(subscriptionId);
                } else if (dcbCatchupSubscriptionModel != null) {
                    dcbCatchupSubscriptionModel.deletePositionFromStorage(subscriptionId);
                }
            }
            cancelAskedSubscribes.run();
        }
    }

    /**
     * Shuts the live delegate down once every catch-up child this model wired is flagged as shutting down and has
     * forgotten what its catch-ups hold, so a call handed over from an action that hasn't run yet changes nothing.
     * It runs in turn with a start, a stop or a shutdown of any child. When a start is in the live delegate's own
     * {@code start(..)}, it also shuts the live delegate down at once, without waiting for that start.
     * <p>
     * Called from inside the action of a live call or a replay of these children, or on a thread that holds the claim
     * of one of their subscriptions, it doesn't wait. It returns once the children are flagged and have forgotten their
     * catch-ups, and another thread shuts the live delegate down once the action has returned, and logs an
     * {@code ERROR} for what that throws. So the live delegate can still run when this returns there. A
     * {@code start(..)}, {@code stop()}, {@code resumeSubscription(id)} or {@code resumeSubscription(id, startAt)}
     * that the live delegate's {@code shutdown()} makes on that thread without the model lock throws
     * {@link IllegalStateException} and changes nothing. The live delegate's {@code shutdown()} has no lock there only
     * while a start is in the live delegate's own {@code start(..)} or the thread that holds the lock waits for one
     * subscription, and a call it makes under the lock isn't refused for that.
     * <p>
     * From any other thread, while code a caller supplied, such as a {@code StartAt.dynamic} function, holds the model
     * lock for ten seconds, it hands the rest of the shutdown to a thread of its own and throws
     * {@link IllegalStateException}, with the children flagged and their catch-ups forgotten. That thread shuts the
     * live delegate down once the code has returned. While the thread that holds the lock waits for one subscription,
     * such as a {@code stop()} waiting for a replay whose checkpoint storage doesn't answer, it shuts the live delegate
     * down once without the lock, and once this and that wait have both run for ten seconds, it hands the rest over
     * and throws the same way.
     * <p>
     * When the live delegate lost the history from the live start a catch-up handed over, and a child answered that it
     * replays the subscription again, this stores where that replay would start from in place of the lost live start.
     * From any thread other than the ones above, it waits for that
     * save for at most ten seconds once the live delegate is shut down, and throws {@link IllegalStateException} naming
     * the subscription when the save throws or doesn't return in time.
     */
    @PreDestroy
    @Override
    public void shutdown() {
        anyCatchupModel().shutDownInTurn(this, () -> {
            // Every child flagged before any forgets the state they share, see flagShuttingDown
            presentCatchupModels().forEach(AbstractCatchupSubscriptionModel::flagShuttingDown);
            presentCatchupModels().forEach(AbstractCatchupSubscriptionModel::markShuttingDown);
        }, subscriptionModel::shutdown);
    }

    static boolean isTimeBasedCheckpoint(StartAt startAt) {
        return StreamCatchupSubscriptionModel.isTimeBasedCheckpoint(startAt, CatchupSubscriptionModel.class);
    }

    static boolean isTimeBasedCheckpoint(Checkpoint checkpoint) {
        return StreamCatchupSubscriptionModel.isTimeBasedCheckpoint(checkpoint);
    }

    @Override
    public SubscriptionModel getWrappedSubscriptionModel() {
        return subscriptionModel;
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", CatchupSubscriptionModel.class.getSimpleName() + "[", "]")
                .add("subscriptionModel=" + subscriptionModel)
                .add("streamCatchupSubscriptionModel=" + streamCatchupSubscriptionModel)
                .add("dcbCatchupSubscriptionModel=" + dcbCatchupSubscriptionModel)
                .toString();
    }
}
