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

package org.occurrent.dsl.projection.blocking;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.projection.internal.ProjectionFilters;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ReplayAware;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.occurrent.subscription.internal.HandoverMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Feeds a projection with <strong>domain events</strong> and gives it a one-time <strong>catch-up</strong>,
 * without the double encode/decode of routing domain events through the CloudEvent push feed.
 * <p>
 * The live path is conversion-free: {@link #acceptAndWait(Object)} folds a domain event straight into the view. Only the
 * catch-up reads the event store, which holds CloudEvents, so the replay decodes each once with the
 * {@link CloudEventConverter}. On {@link #catchUp()} it registers the live feed first (buffering), replays the
 * projection's history from the store in position order, folds each replayed event, then drains the buffer and goes
 * live, de-duplicating the replay-to-live overlap by an event-id extracted from the <em>domain</em> event (so the
 * de-dup does not depend on the CloudEvent id). A one-shot marker (an optional {@link CheckpointStorage}) makes a
 * restart skip the replay. The marker is stored under the feed's id alone, so give a feed whose projection or replay
 * filter changes a new id. Under the old id the stored marker skips the replay, and the new filter never sees the
 * history. Any checkpoint stored under the id counts as the marker, a durable subscription's for example, so do not
 * give a durable subscription and this feed the same id in the same storage.
 * Under a new id the subscription starts from the beginning of the history and repeats everything its handler does, the
 * records it writes, the commands it dispatches and the messages it sends. Stop every instance on the old id before the
 * first one on the new id starts. Stopping them doesn't prevent the repeats. With more than one instance, what else a
 * new id needs depends on where each instance keeps what it builds and which broker queue or consumer group it
 * consumes, as
 * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
 * upgrade guide</a> describes.
 * <p>
 * A replayed event has a CloudEvent behind it, so the replay always folds with real {@link EventMetadata}. A live event
 * does not, so metadata on the live path is something the source supplies. Use {@link #acceptAndWait(EventMetadata, Object)}
 * when the broker message carries the stream id, version or position, which is what a projection keyed on metadata
 * needs to work live as well as during the replay. {@link #acceptAndWait(Object)} folds with no metadata, and a projection
 * keyed on metadata fed that way fails loud rather than silently skipping the event.
 * <p>
 * Contract (see ADR 62): catch-up is Occurrent's job, live-resume is the broker's (acknowledge after
 * {@link #acceptAndWait(Object)} returns). No live position watermark is kept, so delivery is at-least-once and the fold
 * must be idempotent. The de-dup cache and the live buffer are bounded. The buffer fails loud on overflow.
 * {@link #acceptAndWait(Object)} returns only once the event has been folded, during the catch-up as well as after it.
 * An event fed during the replay waits in the buffer, and the call waits with it until the drain folds it. One fed
 * while the drain runs waits for the drain to take the feed live, and is then folded on the calling thread. A
 * catch-up stopped before the feed went live, a failed catch-up or an interrupt throws instead, so the listener never
 * acknowledges an event that is only held in memory. A replay stopped after a {@link #goLive()} drains the buffer
 * instead, and the call returns normally.
 * {@link #acceptOrDefer(Object)} never waits. It folds the event only once the feed is live and otherwise returns
 * {@link RoutingOutcome#DEFERRED}, for a listener that can have the message delivered again.
 * <p>
 * A listener that gets an exception from {@link #acceptAndWait(Object)}, or {@link RoutingOutcome#DEFERRED} from
 * {@link #acceptOrDefer(Object)}, does not acknowledge the message and has the broker deliver it again, as
 * {@link RoutingOutcome.Disposition#HOLD} describes. Not acknowledging is not enough on its own.
 * <p>
 * The catch-up-then-live coordination itself (the buffer, the de-dup cache, and the drain-then-mark ordering) is
 * delegated to {@link BlockingHandover}, shared with {@code CatchupThenPushSubscriptionModel}.
 */
@NullMarked
public final class CatchupProjectionFeed<E> {
    private static final Logger log = LoggerFactory.getLogger(CatchupProjectionFeed.class);

    private final MaterializedView<E> view;
    private final Filter replayFilter;
    private final PositionOrderedReader reader;
    private final CloudEventConverter<E> converter;
    private final Function<E, String> eventId;
    private final @Nullable CheckpointStorage catchupMarker;
    private final String id;

    private final BlockingHandover<Delivered<E>, String> handover;
    // Counts stopCatchUp() calls. A replay stops at its next event once a stop arrives after its catch-up was asked
    // for, so an ask from the view's own code cannot undo a stop the running replay has not seen yet.
    private final AtomicLong stops = new AtomicLong();
    private final LiveFeedFence liveFeedFence;

    private CatchupProjectionFeed(String id, MaterializedView<E> view, Filter replayFilter, PositionOrderedReader reader,
                                        CloudEventConverter<E> converter, Function<E, String> eventId,
                                        @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options,
                                        LiveFeedFence liveFeedFence) {
        this.id = id;
        this.liveFeedFence = liveFeedFence;
        this.view = view;
        this.replayFilter = replayFilter;
        this.reader = reader;
        if (!reader.writesPosition()) {
            throw new IllegalArgumentException(HandoverMessages.POSITIONED_READER_REQUIRED);
        }
        this.converter = converter;
        this.eventId = eventId;
        this.catchupMarker = catchupMarker;
        this.handover = BlockingHandover.create(
                this::deliver, delivered -> eventKey(delivered.event()), options, "projection feed", id);
    }

    /**
     * Create a feed materializing {@code projection} into {@code repository}.
     *
     * @param id              The projection's id, used as the single-instance key and the catch-up-marker key.
     * @param projection      The projection to feed.
     * @param repository      The read-model store.
     * @param reader          Reads the projection's history in position order for the catch-up replay.
     * @param converter       Decodes replayed CloudEvents to domain events (replay only, never the live path).
     * @param eventId         Extracts a stable id from a domain event, the replay-to-live de-dup key. Must be
     *                        thread-safe if several threads deliver to the feed.
     * @param catchupMarker Records that the catch-up finished so a restart skips it, or {@code null} to always
     *                        catch up. Any checkpoint stored under the feed's id counts as the marker, so do not share
     *                        an id with a durable subscription that uses this storage.
     */
    public static <S extends @Nullable Object, E, ID> CatchupProjectionFeed<E> create(
            String id, Projection<S, E, ID> projection, ViewStateRepository<S, ID> repository,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
        Objects.requireNonNull(projection, "projection cannot be null");
        Objects.requireNonNull(repository, "repository cannot be null");
        return create(id, projection, repository, reader, converter, eventId, catchupMarker, CatchupThenLiveOptions.defaults());
    }

    /**
     * As {@link #create(String, Projection, ViewStateRepository, PositionOrderedReader, CloudEventConverter, Function, CheckpointStorage)},
     * with explicit handover {@code options}.
     */
    public static <S extends @Nullable Object, E, ID> CatchupProjectionFeed<E> create(
            String id, Projection<S, E, ID> projection, ViewStateRepository<S, ID> repository,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        Objects.requireNonNull(projection, "projection cannot be null");
        Objects.requireNonNull(repository, "repository cannot be null");
        MaterializedView<E> view = Projections.materializedView(projection, repository, id);
        Filter filter = ProjectionFilters.filterFor(converter, projection);
        return create(id, view, filter, reader, converter, eventId, catchupMarker, options);
    }

    /**
     * Create a feed driving an existing {@link MaterializedView} (for example one built with the view DSL's
     * {@code materialized(...)} with its own retry/locking policy). {@code replayFilter} selects which stored events to
     * replay, use {@link Filter#all()} to replay everything and let the fold ignore unhandled types.
     */
    public static <E> CatchupProjectionFeed<E> create(
            String id, MaterializedView<E> view, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
        return create(id, view, replayFilter, reader, converter, eventId, catchupMarker, CatchupThenLiveOptions.defaults());
    }

    /**
     * As {@link #create(String, MaterializedView, Filter, PositionOrderedReader, CloudEventConverter, Function, CheckpointStorage)},
     * with explicit handover {@code options}.
     */
    public static <E> CatchupProjectionFeed<E> create(
            String id, MaterializedView<E> view, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(view, "view cannot be null");
        Objects.requireNonNull(replayFilter, "replayFilter cannot be null");
        Objects.requireNonNull(reader, "reader cannot be null");
        Objects.requireNonNull(converter, "converter cannot be null");
        Objects.requireNonNull(eventId, "eventId cannot be null");
        Objects.requireNonNull(options, "options cannot be null");
        return create(id, view, replayFilter, reader, converter, eventId, catchupMarker, options, new LiveFeedFence());
    }

    // Package-private, so the feed a DomainEventFeed registers waits on the fence the DomainEventFeed's sources open
    static <E> CatchupProjectionFeed<E> create(
            String id, MaterializedView<E> view, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options, LiveFeedFence liveFeedFence) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(view, "view cannot be null");
        Objects.requireNonNull(replayFilter, "replayFilter cannot be null");
        Objects.requireNonNull(reader, "reader cannot be null");
        Objects.requireNonNull(converter, "converter cannot be null");
        Objects.requireNonNull(eventId, "eventId cannot be null");
        Objects.requireNonNull(options, "options cannot be null");
        Objects.requireNonNull(liveFeedFence, "liveFeedFence cannot be null");
        return new CatchupProjectionFeed<>(id, view, replayFilter, reader, converter, eventId, catchupMarker, options, liveFeedFence);
    }

    /**
     * Feed a live domain event and return once it has been folded. Call this from the broker listener, acknowledging
     * the message only once it returns. Once the feed is live the event is folded on the calling thread. Before the
     * feed goes live, and while a catch-up runs on a feed that already went live, the event waits in the buffer and
     * this call waits with it until the drain after the replay folds it. A call that comes while that drain runs
     * waits for the drain to end instead, and then folds the event on the calling thread when the drain took the feed
     * live, or throws as described below when the catch-up was stopped or failed.
     * <p>
     * A long replay can keep this call waiting for minutes. A Kafka consumer waiting past its
     * {@code max.poll.interval.ms}, five minutes by default, is taken out of its group and the record is delivered
     * again, which costs a redelivery rather than the event. Never call this on the thread that is about to call
     * {@link #catchUp()} or {@link #goLive()}. It waits until another thread runs the catch-up, takes the feed live,
     * calls {@link #stopCatchUp()} or interrupts it.
     * <p>
     * The projection, a view or the event ID extractor of this feed, and the projection, view, event ID extractor or
     * handler of another blocking catch-up feed or subscription, can't feed this feed an event with this method while
     * this feed isn't live, since the call is refused as described below. Code that lets the refusal escape while it applies a replayed event, or one its
     * catch-up held, can fail that catch-up for good, and its feed or subscription then refuses every later event.
     * Feeding the event from another thread instead can lose it, since nothing feeds it again when that call throws.
     * <a href="https://occurrent.org/docs/layer-0/push-subscription/#writing-a-refused-event-to-the-event-store">Writing
     * a refused event to the event store</a> says what to do instead.
     *
     * @param event The domain event received from the external source.
     * @throws IllegalStateException if the event was not folded, because the catch-up was stopped before the feed
     *                               went live, the catch-up failed, the waiting thread was interrupted, the live
     *                               buffer is full, another delivery of the same event was still running, or the
     *                               replay had folded the event already and the view's
     *                               {@code ReplayAware.alreadyDeliveredByReplay(..)} threw for it. The
     *                               listener must not acknowledge it, and has the broker deliver it again, as
     *                               {@link RoutingOutcome.Disposition#HOLD} describes. Also thrown when this is called
     *                               while the feed is not live from inside the feed's own folds or callbacks, the
     *                               projection's or a view's included, since the wait could only end once that same
     *                               thread moved on. It is thrown too for a call from inside the projection, view,
     *                               event ID extractor or handler of another blocking catch-up feed or subscription,
     *                               since a catch-up of that one can be waiting for the calling thread, and two of
     *                               them feeding each other would wait for each other. The feed is not live yet while
     *                               it folds the events it held during the replay.
     */
    public void acceptAndWait(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        handover.accept(Delivered.live(event));
    }

    /**
     * Feed a live domain event together with the {@link EventMetadata} the source knows about it, so a projection keyed on
     * the stream id, version or position works on the live path and not only during the catch-up replay. Use this when the
     * broker message carries those values (as headers, say) and your listener can read them. Otherwise call
     * {@link #acceptAndWait(Object)}, which folds with no metadata.
     *
     * <p>
     * Waits for the catch-up and throws when the event was not folded, for the reasons {@link #acceptAndWait(Object)} gives.
     *
     * @param metadata The metadata the source has for this event.
     * @param event    The domain event received from the external source.
     */
    public void acceptAndWait(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        handover.accept(Delivered.live(metadata, event));
    }

    /**
     * Feed a live domain event without waiting for the catch-up. Once the feed is live the event is folded on the
     * calling thread and this returns {@link RoutingOutcome#DELIVERED}. Before that it returns
     * {@link RoutingOutcome#DEFERRED} and the event is not kept anywhere. Call this from a listener that can have a
     * message delivered again. Acknowledge the message on {@link RoutingOutcome#DELIVERED}. On
     * {@link RoutingOutcome#DEFERRED}, do not acknowledge it, and have the broker deliver it again, as
     * {@link RoutingOutcome.Disposition#HOLD} describes.
     * <p>
     * {@link RoutingOutcome#DEFERRED} covers an event fed before {@link #catchUp()} or {@link #goLive()} has taken the
     * feed live, while a replay runs, while the events held during it are folded, after {@link #stopCatchUp()} stopped a
     * replay before the feed went live, and while
     * another delivery of the same event is still being folded. {@link RoutingOutcome#DELIVERED} also covers an event
     * the replay or an earlier delivery already folded, which is not folded again while its id is among the latest
     * {@link CatchupThenLiveOptions#dedupCacheSize()} ids this feed remembers. An event older than that is folded a
     * second time, and this returns {@link RoutingOutcome#DELIVERED} once that fold has returned.
     * <p>
     * Called from inside this feed's fold once the feed is live, it folds the event on that same thread, before this
     * returns. Before the feed is live it returns {@link RoutingOutcome#DEFERRED} there too.
     * <p>
     * Unlike {@link #acceptAndWait(Object)}, this never waits for a replay and never runs one itself, so a Kafka
     * consumer keeps polling while the catch-up runs. {@link #catchUp()} says on which thread a catch-up the view asks
     * for while this call runs its code replays, and when it does not replay at all. It folds with no metadata, see
     * {@link #acceptOrDefer(EventMetadata, Object)}.
     *
     * @param event The domain event received from the external source.
     * @return {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#DEFERRED}.
     * @throws IllegalStateException if the catch-up failed. That refusal never clears, so delivering the event again
     *                               gets the same answer. An exception from the projection's fold propagates as well.
     */
    public RoutingOutcome acceptOrDefer(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        return outcome(handover.acceptIfLive(Delivered.live(event)));
    }

    /**
     * As {@link #acceptOrDefer(Object)}, together with the {@link EventMetadata} the source knows about the event, for
     * a projection keyed on the stream id, version or position.
     *
     * @param metadata The metadata the source has for this event.
     * @param event    The domain event received from the external source.
     * @return {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#DEFERRED}.
     * @throws IllegalStateException for the reasons {@link #acceptOrDefer(Object)} gives.
     */
    public RoutingOutcome acceptOrDefer(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        return outcome(handover.acceptIfLive(Delivered.live(metadata, event)));
    }

    private static RoutingOutcome outcome(boolean delivered) {
        return delivered ? RoutingOutcome.DELIVERED : RoutingOutcome.DEFERRED;
    }

    // Two routes on purpose. MaterializedView.update(E) and update(EventMetadata, E) are separate interface methods a
    // caller's view may implement differently, so an event fed without metadata must still take the one-argument route
    // rather than the metadata one carrying EventMetadata.empty(). A replayed delivery always has metadata, so it always
    // takes the metadata route.
    private void deliver(Delivered<E> delivered) {
        @Nullable EventMetadata metadata = delivered.metadata();
        if (metadata == null) {
            view.update(delivered.event());
        } else {
            view.update(metadata, delivered.event());
        }
    }

    // Package-private: lets DomainEventFeed.catchUp(String) check that the id it was given is the one registered.
    String id() {
        return id;
    }

    // Package-private. Delegates to the handover instead of tracking a second copy of its own live/failed state,
    // since every past attempt at keeping that copy in sync found another way it could drift from the original.
    // See BlockingHandover.isReadyForLiveDelivery()'s own javadoc for exactly what this answers.
    boolean isReadyForLiveDelivery() {
        return handover.isReadyForLiveDelivery();
    }

    // Package-private, beside isReadyForLiveDelivery() and for the same reason: the handover owns this state, so
    // asking it beats tracking a second copy. False until this feed's own catch-up throws for a cause other than an
    // interrupt and true forever after, which is what makes it safe to read after catching the refusal rather than at
    // the moment it was thrown.
    boolean refusesPermanently() {
        return handover.refusesPermanently();
    }

    /**
     * Records that whatever feeds this feed is in place, so every event published from now on reaches it. A feeder you
     * write yourself, such as a broker listener or an HTTP endpoint, calls it once, as soon as it is ready to receive
     * events. Calling it again does nothing, until a {@link #catchUp()} has been let through to read the store. From
     * then on every call throws an {@link IllegalStateException}, because an event stored after that read and fed only
     * by the feeder making the call would reach neither the catch-up nor this feed. So every feeder makes its call
     * before the catch-up starts. A feed that a {@link DomainEventFeed} registers shares that
     * {@link DomainEventFeed}'s readiness, so a {@link DomainEventFeed#liveFeedReady()} call counts for it.
     * <p>
     * {@link #catchUp()} doesn't read the store until this call, so an event published before a broker queue was bound
     * is still in the history the replay reads. {@link #goLive()} doesn't wait for it.
     */
    public void liveFeedReady() {
        liveFeedFence.open();
    }

    /**
     * @return {@code true} once {@link #liveFeedReady()} has been called successfully. It stays {@code true}.
     */
    public boolean isLiveFeedReady() {
        return liveFeedFence.isOpen();
    }

    /**
     * Run the one-time catch-up: replay the projection's history from the store (decoding each event once), then drain
     * the buffered live events and go live. Skipped if the catch-up marker already records completion, and then the
     * call waits as {@link #goLive()} describes. Call this once,
     * after wiring the live feed, so events arriving during the replay are captured.
     * <p>
     * It doesn't read the store until {@link #liveFeedReady()} has been called. Until then the replay waits on the
     * thread it runs on and logs a warning every 10 seconds that names that method. This feed handles the events it is
     * fed during the wait the way it does during a replay, and a {@link #goLive()} waits for it. A catch-up that finds
     * its marker written replays nothing and doesn't wait. A {@link #stopCatchUp()} made while it waits ends the wait
     * without a replay or a marker, even when {@link #liveFeedReady()} is called right after the stop, unless the
     * view's code asked for this replay after the stop. A {@code catchUp()} on another thread that waits for this
     * catch-up to end doesn't keep this catch-up waiting. A failure this
     * feed records while it waits ends the wait too, and the call throws it the way {@link #acceptAndWait(Object)}
     * would. When the thread is interrupted while it waits, or is already interrupted when the wait starts, it throws
     * an {@link IllegalStateException} with the {@link InterruptedException} as its cause, replays nothing, writes no
     * marker, records no failure and leaves the thread interrupted. A later {@code catchUp()} waits again.
     * A call the view makes from its fold returns without waiting, as described below, and the replay it asks for
     * waits once the fold has returned. So a feeder that delivers events with {@link #acceptAndWait(Object)} without
     * having called {@link #liveFeedReady()} waits in that call until it does. See ADR 189.
     * <p>
     * A call from another blocking catch-up's callback queues the request without reading this feed's marker or
     * changing its readiness. The request runs on a virtual thread after the outermost callback on the calling thread
     * returns. This feed runs requests in the order callbacks submit them as they return. A failure is logged and handled as a failure
     * of the requested activation. A call that finds 1000 requests already queued for this feed throws an
     * {@link IllegalStateException} and queues nothing.
     * <p>
     * Outside a callback, this runs on the calling thread. A caller that wants the replay on another thread runs it
     * on a thread it owns and can stop it with {@link #stopCatchUp()}. Before it replays, it waits for every event this feed is still
     * applying to the view and for a catch-up already running, so don't call it while holding a lock that the view takes, as
     * {@link #goLive()} describes. When the thread is interrupted during that wait, or during the wait of a call that
     * finds its marker written, the call throws an {@link IllegalStateException}, replays nothing and leaves the thread
     * interrupted. When {@link #stopCatchUp()} was called after the call was made, it returns instead.
     * <p>
     * A catch-up whose failure reaches this feed on an interrupted thread throws that failure but is not recorded as a
     * failed catch-up, since a store client can fail its reads once the thread is interrupted, the MongoDB driver
     * among them. This feed does not refuse later events for it, and leaves the thread interrupted. Only the thread's
     * interrupt flag counts, so a failure on a thread that is not interrupted is recorded even with an
     * {@link InterruptedException} as its cause. A replay it cut short is abandoned like a stopped one, and a later
     * {@code catchUp()} replays the history it did not finish. When the interrupt fails the delivery of the events
     * buffered during the replay, this feed is not live afterwards, and the events it had not delivered are handled
     * as they are when a catch-up is stopped before this feed goes live. When it fails the marker write, every event
     * has been delivered and this feed stays live, and a later {@code catchUp()} replays the whole history again.
     * <p>
     * A call the view makes while this feed is calling it, from its fold or from a callback such as
     * {@code replayStarted()}, returns without waiting for the replay, since that replay cannot start before the view's
     * code returns. Returning then means the catch-up was asked for, not that it has run. The replay runs once the
     * view's code has returned, on the thread that asked first, and before the feed call made on that thread from
     * outside this feed's own code returns, such as the {@link #acceptAndWait(Object)} that delivered the event, unless
     * an interrupt makes that thread give it up, leave it or hand it off as described below. When that feed call is
     * {@link #acceptOrDefer(Object)}, the replay
     * runs on a virtual thread that call starts instead, before {@link #acceptOrDefer(Object)} returns without waiting
     * for it. A call from another thread that asks before that replay starts
     * asks for the same replay, and can return before it has run. A view that hands the call to another thread and
     * waits for it is not recognized, and waits for a replay that cannot start while it waits.
     * <p>
     * That replay can still be stopped by a {@link #stopCatchUp()} called after every call that asked for it, or
     * refused because another catch-up on this feed failed after every such call and before the replay started, or,
     * when the history turned out to be caught up already, before this feed went live. Another catch-up that fails
     * while the replay runs does not refuse it. The view's code is not told, though a stopped replay calls
     * {@code replayStarted()} and {@code replayAbandoned()} on a replay aware view like any other stopped replay. When
     * the replay fails, this feed refuses every later event, the same as after any other failed catch-up, unless it
     * failed on an interrupted thread. A {@code catchUp()} or {@link #goLive()} that runs the replay throws the
     * failure, and an {@link #acceptAndWait(Object)} that runs it, or the thread an {@link #acceptOrDefer(Object)}
     * started for it, logs the failure instead of throwing it.
     * <p>
     * An interrupt keeps the thread that runs such a replay from waiting. When that thread is interrupted where the
     * replay would wait for another fold or replay, it gives up the calls made on it and logs a warning. When the
     * replay fails on an interrupted thread, as above, the thread puts back every call the replay stands for and logs a
     * warning, and throws nothing for that failure. The calls it puts back, and the calls on other threads when it gives
     * up, stay asked for. A later call takes them over when it is a {@code catchUp()} or {@link #goLive()}, or an
     * {@link #acceptAndWait(Object)} that folds its event live, made outside the view's code on any thread. Before that call
     * returns or throws, their replay has run, been refused, or been given up or put back again. An
     * {@link #acceptOrDefer(Object)} made outside the view's code, and a {@code catchUp()} or {@link #goLive()}
     * interrupted as described below, start a virtual thread for them instead, and return without waiting for that
     * replay. A call on another
     * thread that finds them taken over returns without waiting for that replay. The call that takes them over can be
     * on a thread where the view never asked, and a {@code catchUp()} or {@link #goLive()} throws the failure of that
     * replay. Calls left this way replay only when such a call comes, so if none comes, the replay does not run.
     * <p>
     * A {@code catchUp()} or {@link #goLive()} interrupted while it waits for an event this feed is still applying or
     * for a catch-up already running runs none of these replays on its thread, since a fold it ran after the wait can
     * have cleared the flag, and a replay would then wait for {@link #liveFeedReady()} as if the thread had never been
     * interrupted. It starts a virtual thread for the calls made on its thread the way {@link #acceptOrDefer(Object)}
     * does, and throws or returns as described above without waiting for their replay. So does a {@code catchUp()}
     * that throws on an interrupted thread, one interrupted while it waits for {@link #liveFeedReady()} say. That thread
     * waits for {@link #liveFeedReady()} when it hasn't been called, and replays once it is. When it does not start,
     * the calls stay asked for as above, and the call throws what the start threw, or adds it as suppressed to what it
     * throws.
     * <p>
     * A view that calls this for an event a replay delivers asks for another catch-up each time a replay delivers that
     * event again. Each of those catch-ups replays again unless it finds the catch-up marker written, so a feed built
     * without a {@link CheckpointStorage} for that marker replays without end.
     */
    public void catchUp() {
        catchUp(this, () -> true);
    }

    // DomainEventFeed supplies its queue key and whether its registration is still wanted.
    void catchUp(Object target, BooleanSupplier stillWanted) {
        long stopsWhenAsked = stops.get();
        if (!handover.deferForeignActivation(target, () -> catchUp(stopsWhenAsked, stillWanted))) {
            catchUp(stopsWhenAsked, stillWanted);
        }
    }

    private void catchUp(long stopsWhenAsked, BooleanSupplier stillWanted) {
        // Asked after the count is taken, so code that withdraws the registration before it stops the feed never has its
        // stop missed. Either the withdrawal is seen here or the stop is newer than the count
        if (!stillWanted.getAsBoolean()) {
            return;
        }
        // A catch-up asked for on a feed whose catch-up had already failed still replays, the way the handover runs
        // one, so only a failure recorded during the wait ends it, such as one of a catchUp() on another thread whose
        // marker lookup throws
        boolean refusedWhenAsked = handover.refusesPermanently();
        BlockingHandover.CatchUpOutcome outcome = handover.catchUpReportingOutcome(new BlockingHandover.Source<>() {
            // Set once the view has been told the replay started, which happens only after the wait in replay()
            private boolean viewToldReplayStarted;

            @Override
            public boolean isAlreadyCaughtUp() {
                return CatchupProjectionFeed.this.isAlreadyCaughtUp();
            }

            @Override
            public Stream<Delivered<E>> replay() {
                // Waits here rather than before handover.catchUp(..), so a catch-up the view asks for from its fold is
                // deferred by the handover before anything waits. The history then ends no earlier than what reaches
                // the broker queue once it is bound (ADR 189).
                if (!awaitLiveFeedReady(refusedWhenAsked)) {
                    if (!refusedWhenAsked) {
                        handover.throwIfRefusesPermanently();
                    }
                    // The stop that ended the wait is newer than every call in this replay, so keepReplaying() answers
                    // false for each and nothing is marked
                    return Stream.empty();
                }
                if (view instanceof ReplayAware replayAware) {
                    replayAware.replayStarted();
                }
                viewToldReplayStarted = true;
                return reader.readInPositionOrder(replayFilter, PositionRange.fromBeginning())
                        // Replay decodes CloudEvents, so metadata is available here (unlike the live acceptAndWait(E) path).
                        .map(cloudEvent -> Delivered.replayed(EventMetadata.from(cloudEvent), converter.toDomainEvent(cloudEvent)));
            }

            @Override
            public boolean keepReplaying() {
                return stops.get() == stopsWhenAsked;
            }

            @Override
            public void markCaughtUp() {
                CatchupProjectionFeed.this.markCaughtUp();
            }

            @Override
            public void replayCompleted() {
                if (view instanceof ReplayAware replayAware) {
                    replayAware.replayCompleted();
                }
            }

            @Override
            public void replayAbandoned() {
                if (viewToldReplayStarted && view instanceof ReplayAware replayAware) {
                    replayAware.replayAbandoned();
                }
            }

            @Override
            public void alreadyDeliveredByReplay(Delivered<E> delivered) {
                if (view instanceof ReplayAware replayAware) {
                    @Nullable EventMetadata metadata = delivered.metadata();
                    replayAware.alreadyDeliveredByReplay(metadata == null ? EventMetadata.empty() : metadata);
                }
            }
        });
        // Decided from the outcome rather than the thread's flag, since a view fold the handover ran after the wait can
        // clear the flag or set it. Thrown for the same reason as in awaitLiveFeedReady. A call with a stop made since
        // it asked returns as a stop does, interrupted or not.
        if (outcome == BlockingHandover.CatchUpOutcome.INTERRUPTED && stops.get() == stopsWhenAsked) {
            throw new IllegalStateException("The catch-up of projection feed " + id + " was interrupted before it "
                    + "went live. Call catchUp() again to catch up.");
        }
    }

    // False when a stop newer than every catchUp() call in this replay ends the wait, or a failure recorded during it
    // unless the handover had already failed when the catch-up was asked for. The handover runs the calls it deferred
    // from the view's own code as one replay, through the replay() of the call that reached it last, which can be
    // older than another call in it, so the handover is asked rather than this call. A call waiting for a later turn
    // isn't in this replay, and waits at the fence in a replay of its own. A stop made while the thread is parked is seen once
    // the fence opens, since awaitPass asks once more then.
    private boolean awaitLiveFeedReady(boolean refusedWhenAsked) {
        try {
            return liveFeedFence.awaitPass(() -> handover.runningReplayKeepsReplaying() && (refusedWhenAsked || !handover.refusesPermanently()),
                    LiveFeedFence.WARNING_INTERVAL,
                    () -> log.warn("The catch-up of projection feed {} is still waiting for liveFeedReady(), and replays "
                            + "nothing until it is called. The RabbitMQ and Kafka sources call it on the "
                            + "DomainEventFeed when they are built. A feeder written by hand calls it once whatever "
                            + "feeds this feed is in place. {}", id, LiveFeedFence.RETRY_CALLBACK_WARNING));
        } catch (InterruptedException e) {
            // Thrown rather than returned, so a caller that records a returned catch-up as live, or retries only a
            // thrown one, never takes this for a replay that ran. The handover records no failure on an interrupted
            // thread.
            Thread.currentThread().interrupt();
            throw new IllegalStateException("The catch-up of projection feed " + id + " was interrupted while it "
                    + "waited for liveFeedReady() and replayed nothing. A later catchUp() replays the history.", e);
        }
    }

    /**
     * Go live without a catch-up: drain whatever live events have buffered since {@link #acceptAndWait(Object)} was
     * first called, then deliver events directly from here on. Use this instead of {@link #catchUp()} for a feed whose
     * events are not in the local event store, so there is nothing to replay. No completion marker is written, since
     * nothing was replayed, so a later {@link #catchUp()} still replays the full history.
     * <p>
     * Outside a callback, a call while {@link #catchUp()} is still replaying, draining or writing its marker
     * returns once that catch-up has ended and this feed is live, unless another replay has started
     * since. When a catch-up on
     * this feed failed while it waited, it throws an {@link IllegalStateException} whose cause is a catch-up failure
     * recorded while it waited. An interrupt ends the wait early and stays on the thread. A call the view makes while
     * this feed is calling it, from its fold or from a callback such as {@code replayStarted()}, returns without
     * waiting for the replay, since that replay cannot end before the call returns. During a replay, a call the view
     * hands to another thread waits for that replay, which cannot end while the view waits for the call.
     * <p>
     * Don't make the call while holding a lock that the view takes. The call waits for this feed to apply an event to
     * the view, and applying it waits for the lock, so neither returns. Release the lock before the call, or make the
     * call from another thread without waiting for it while you hold the lock.
     * <p>
     * From another blocking catch-up's callback, a call goes live before it returns when this feed has no request
     * queued, no replay or delivery of held events running, and no events held. Otherwise it queues the request the
     * way {@link #catchUp()} does, and the feed can still be offline when the call returns. A call made while the last
     * request queued for this feed is a {@code goLive()} adds nothing to the queue.
     * <p>
     * Delivery is still at-least-once here, so the view has to tolerate the same event arriving twice. A redelivery
     * of an event this feed already delivered to the view is skipped only while its id is among the latest
     * {@link CatchupThenLiveOptions#dedupCacheSize()} ids this feed remembers.
     */
    public void goLive() {
        goLive(this);
    }

    void goLive(Object target) {
        if (handover.deferForeignGoLive(target, () -> goLive(target))) {
            return;
        }
        handover.catchUp(new BlockingHandover.Source<>() {
            @Override
            public boolean isAlreadyCaughtUp() {
                return true;
            }

            @Override
            public Stream<Delivered<E>> replay() {
                throw new AssertionError("isAlreadyCaughtUp() is true, so this must never be called.");
            }

            @Override
            public void markCaughtUp() {
                throw new AssertionError("isAlreadyCaughtUp() is true, so nothing here was caught up to mark.");
            }
        });
    }

    boolean goLiveWhile(BooleanSupplier stillWanted) {
        return handover.goLiveWhile(stillWanted);
    }

    /**
     * Stop a replay still in flight. It notices at its next event and unwinds without writing the completion marker, so
     * a partial replay is never recorded as a finished one and the next {@link #catchUp()} replays the whole history
     * again. A stop is not a failure: the feed stays usable rather than rejecting every later event.
     * <p>
     * It stops a catch-up asked for before it, whether its replay has started or not, and none asked for after it,
     * also when the view asks for one while the replay it stops is still running. The replay looks for a stop before
     * each event and once more after the last one, also when the history is empty. The feed then looks again before
     * each live event it held during the replay and once more right before it goes live, so a stop that comes while a
     * view that buffers during a replay writes that buffer in {@code replayCompleted()} is noticed too. A stop after
     * that last look is not noticed, and neither is a stop before a catch-up that finds the marker already written,
     * since that catch-up replays nothing. A catch-up that misses the stop goes live.
     * <p>
     * What a stop the replay notices does with the live events depends on where the feed stood when the replay
     * started. One that had not gone live delivers no more of what it held and does not go live, and {@link #acceptAndWait(Object)} throws both
     * for an event waiting on the replay and for one fed after the stop, so the listener has the broker deliver them
     * again, as {@link RoutingOutcome.Disposition#HOLD} describes. One
     * replaying after a {@link #goLive()} delivers what it held while the replay ran and goes on delivering, since
     * those events were accepted by a feed that was already live.
     * <p>
     * A {@link #catchUp()} on a live feed waits for the events the view is still applying before it replays. A stop ends
     * that wait. The {@link #catchUp()} returns without replaying, and the feed delivers what it held and goes on
     * delivering, also while the view is still applying an event from before the {@link #catchUp()}.
     * <p>
     * A feed with no catch-up running that has not gone live stops the same way, so an event fed before a catch-up
     * that a shutting-down application never starts does not wait for it.
     * <p>
     * A view that buffers during a replay discards that buffer on a stop, so after a {@link #goLive()} the live copy
     * of an event the stopped replay delivered is delivered again rather than skipped as a duplicate. A view that
     * wrote the event through receives it twice, which at-least-once delivery allows.
     */
    public void stopCatchUp() {
        stops.incrementAndGet();
        handover.stopIfNotCatchingUp();
    }

    // A null id would collapse every such event to one de-dup key and silently drop deliveries, so fail loud instead.
    private String eventKey(E event) {
        return Objects.requireNonNull(eventId.apply(event), "The eventId function returned null; every domain event must have a stable non-null id for de-duplication.");
    }

    private boolean isAlreadyCaughtUp() {
        return catchupMarker != null && catchupMarker.exists(id);
    }

    private void markCaughtUp() {
        if (catchupMarker != null) {
            // The stored position marks that the catch-up replay completed, not a live resume watermark.
            catchupMarker.save(id, GlobalCheckpoint.of(reader.currentPosition()));
        }
    }

    /**
     * One delivery, live or replayed, with whatever metadata it had. Null metadata means none was given, which is what
     * picks the one-argument {@link MaterializedView} overload in {@link #deliver}.
     * <p>
     * Construct through the three factories rather than the canonical constructor. That keeps "a replayed delivery
     * always has metadata" checkable, because {@link #replayed} takes a non-null {@link EventMetadata} under
     * {@code @NullMarked} while the canonical constructor accepts a nullable one, so JSpecify flags a replayed delivery
     * built without metadata. That guarantee used to come from having two separate carrier types.
     * <p>
     * The reactor feed's sibling carrier spells "none given" as {@link EventMetadata#empty()} rather than null, so the
     * two are not interchangeable despite both engines now taking one type parameter. Reconciling them is tracked
     * separately, see the 2026-07-27 amendment in ADR 62.
     */
    private record Delivered<E>(@Nullable EventMetadata metadata, E event) {

        /** A live delivery the source gave no metadata for. */
        static <E> Delivered<E> live(E event) {
            return new Delivered<>(null, event);
        }

        /** A live delivery the source supplied metadata for. */
        static <E> Delivered<E> live(EventMetadata metadata, E event) {
            return new Delivered<>(metadata, event);
        }

        /** A replayed delivery, which always has the metadata decoded from its CloudEvent. */
        static <E> Delivered<E> replayed(EventMetadata metadata, E event) {
            return new Delivered<>(metadata, event);
        }
    }
}
