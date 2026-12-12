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
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.occurrent.subscription.internal.HandoverMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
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
    // for, so an ask from code any feed is running cannot undo a stop the running replay has not seen yet.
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
     * @param eventId         Extracts a stable id from a domain event, the replay-to-live de-dup key.
     *                        Runs on the thread that feeds a live event, as the event arrives and outside the
     *                        feed's lock, and on the replay's thread for a replayed one, so it must be a pure
     *                        function of the event. A throw or a {@code null} for a live event refuses that event
     *                        alone, and the feed goes on taking every other one.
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
     * The projection or a view of this feed, and the projection, view or handler of another blocking catch-up feed or
     * subscription, can't feed this feed an event with this method while this feed isn't live, since the call is
     * refused as described below. Code that lets the refusal escape while it applies a replayed event, or one its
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
     *                               thread moved on. It is thrown too for a call from inside the projection, view or
     *                               handler of another blocking catch-up feed or subscription, since a catch-up of
     *                               that one can be waiting for the calling thread, and two of them feeding each
     *                               other would wait for each other. The feed is not live yet while it folds the
     *                               events it held during the replay.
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

    // The failure refusesPermanently() answers true for, null while it answers false
    @Nullable Throwable permanentFailure() {
        return handover.permanentFailure();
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
     * A call made from code a feed is running returns without waiting, as described below, and the catch-up it asks
     * for waits once that code has returned. So a feeder that delivers events with {@link #acceptAndWait(Object)} without
     * having called {@link #liveFeedReady()} waits in that call until it does. See ADR 189.
     * <p>
     * Runs on the calling thread. A caller that wants it off that thread runs it on a thread it owns, and calls
     * {@link #stopCatchUp()} to bring it back down. Before it replays, it waits for every event this feed is still
     * applying to the view and for a catch-up already running, so don't call it while holding a lock that the view takes, as
     * {@link #goLive()} describes. When the thread is interrupted during that wait, or during the wait of a call that
     * finds its marker written, the call throws an {@link IllegalStateException}, replays nothing and leaves the thread
     * interrupted. When {@link #stopCatchUp()} was called after the call was made, it returns instead. A
     * {@link #stopCatchUp()} made during that wait ends it too, while the event being applied is still being applied, and
     * the call returns without a replay and without applying anything. A feed that was live then delivers what it held
     * meanwhile and goes live again once the event being applied is applied, on the thread that applied it, so it never
     * ends stopped. When nothing is being applied any more by the time the call returns, the call delivers it itself.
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
     * A call made from code that a {@code CatchupProjectionFeed} or a {@code CatchupThenPushSubscriptionModel} is
     * running, this feed or another, returns at once. It doesn't wait, read the marker or change anything on this
     * feed, since a replay, a drain or a {@link #goLive()} on this feed can be waiting for that code to return. That
     * code is a view's fold, a callback such as {@code replayStarted()}, or an action a
     * {@code CatchupThenPushSubscriptionModel} runs. Returning then means the catch-up was asked for, not that it has
     * run, and that goes for a call that finds the marker written too.
     * <p>
     * Nothing changes on this feed for the catch-up until the fold or callback that called and every one around it on
     * the thread have returned, so that code can still deliver to this feed while it is live. Until then neither this
     * call nor any call made after it on this feed runs. A call made from code
     * another feed is running, and not this feed, then starts a virtual thread for the catch-up, before a replay of that
     * other feed on the thread reads or folds anything more, so that replay doesn't hold it up. That includes a call
     * from a replay aware view's {@code replayStarted()}, which runs before the replay reads its history. When the thread
     * instead leaves the code of every feed through a {@code catchUp()}, {@link #goLive()} or
     * {@link #acceptAndWait(Object)} on this feed, such as the {@link #acceptAndWait(Object)} that delivered the event,
     * it runs on that thread before that call returns, unless an interrupt makes the thread give it up, leave it or
     * hand it off as described below. It runs on a virtual thread instead when the code of a call made before it has
     * not returned yet. When the thread leaves the code of every feed through
     * {@link #acceptOrDefer(Object)} on this feed, or through a call on another feed, it runs on a virtual thread
     * started for it, and that call returns without waiting for it. A view
     * that hands the call to another thread and waits for it is not recognized, and waits for a replay that cannot
     * start while it waits.
     * <p>
     * The calls made this way on this feed, from any thread, run in the order they were made. A call joins the replay
     * of the calls just before it when its code has returned before the catch-up marker is read for that replay, and a
     * call on another thread can return before it has run. A {@link #goLive()} asked for this way after the call, on
     * any thread, runs once this catch-up has ended, so the history is replayed before this feed goes live. A call
     * whose code has not returned holds up the calls made after it on this feed, and no other feed. Each call behind
     * it whose code has returned is given up without running once 10 seconds have passed since that call was made,
     * and a call made later doesn't change that time. An error is logged, and a later {@code catchUp()} or
     * {@link #goLive()} asks again. The call whose code had not returned runs once that code
     * returns. A call that a {@link #stopCatchUp()} or a failed catch-up has ended, as the next paragraph describes,
     * holds up nothing, even while its code has not returned.
     * <p>
     * The catch-up ends without replaying or writing a marker when a {@link #stopCatchUp()} is called after the call
     * that asked for it and before its replay starts, or when another catch-up on this feed fails before the replay
     * takes its turn, or, when the history turned out to be caught up already, when either comes before this feed went
     * live. A feed that was live delivers what it held meanwhile and stays live. A {@link #stopCatchUp()} called once
     * the replay has started stops it like any other catch-up, before it goes live too. Another catch-up that fails
     * once the replay holds its turn does not refuse it, and neither does a catch-up that failed before the call, also
     * while that catch-up still delivers the events it held. The view's code is not told, though a stopped replay calls
     * {@code replayStarted()} and {@code replayAbandoned()} on a replay aware view like any other stopped replay. When
     * the catch-up fails, this feed refuses every later event, the same as after any other failed catch-up, unless it
     * failed on an interrupted thread. A {@code catchUp()} or {@link #goLive()} that runs it throws the failure, and
     * every other call that runs it, and the virtual thread started for it, logs the failure instead of throwing it.
     * A failure that comes after a {@link #stopCatchUp()} called after every call the catch-up runs for ends it the
     * way that stop does, and is logged instead of recorded.
     * <p>
     * An interrupt keeps the thread that runs such a replay from waiting. When that thread is interrupted where the
     * replay would wait for another fold or replay, it gives up the calls made on it and logs a warning. When the
     * replay fails on an interrupted thread, as above, the thread puts back every call the replay stands for and logs a
     * warning, and throws nothing for that failure. The calls it puts back, and the calls on other threads when it gives
     * up, stay asked for. A later call takes them over when it is a {@code catchUp()} or {@link #goLive()}, or an
     * {@link #acceptAndWait(Object)} that folds its event live, made outside the code of every feed on any thread. Before that call
     * returns or throws, their replay has run, been refused, or been given up or put back again. An
     * {@link #acceptOrDefer(Object)} made outside the code of every feed, and a {@code catchUp()} or {@link #goLive()}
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
        catchUp(() -> true, null);
    }

    // Package-private: DomainEventFeed passes whether its registration is still wanted, and the stops counted when a
    // caller accepted this catch-up on another thread, null to count them here, see CatchUpWanted.
    // Answers whether this call ran the catch-up to the end and went live. False for one a stop or the withdrawal
    // refused or ended, and for one asked from handover code, which only asks
    boolean catchUp(BooleanSupplier stillWanted, @Nullable Long stopsCounted) {
        long stopsWhenAsked = stopsCounted != null ? stopsCounted : stops.get();
        boolean onlyAsks = BlockingHandover.calledFromHandoverCode();
        // Asked after the count is taken, so code that withdraws the registration before it stops the feed never has its
        // stop missed. Either the withdrawal is seen here or the stop is newer than the count
        if (!stillWanted.getAsBoolean()) {
            return false;
        }
        // A stop made since a caller accepted this catch-up on another thread ends it here, before the handover reads
        // the marker, so a stopped catch-up a caller queued touches no storage
        if (stops.get() != stopsWhenAsked) {
            return false;
        }
        BlockingHandover.CatchUpOutcome outcome = handover.catchUpReportingOutcome(new BlockingHandover.Source<>() {
            // Set right before the view is told the replay started, which happens only after the wait in
            // replayStarted(). Before the call, so a view that throws from it is told the replay was abandoned
            private boolean viewToldReplayStarted;

            @Override
            public boolean isAlreadyCaughtUp() {
                return CatchupProjectionFeed.this.isAlreadyCaughtUp();
            }

            // The wait and the view's replayStarted() go here rather than in replay(), so a catch-up the view asks for
            // from replayStarted() is handed off before replay() opens the history, and a store that stalls doesn't
            // hold it up
            @Override
            public void replayStarted() {
                // Waits here rather than before handover.catchUp(..), so a catch-up asked for from code any feed is
                // running is deferred by the handover before anything waits. The history then ends no earlier than what reaches
                // the broker queue once it is bound (ADR 189).
                if (!awaitLiveFeedReady()) {
                    return;
                }
                viewToldReplayStarted = true;
                if (view instanceof ReplayAware replayAware) {
                    replayAware.replayStarted();
                }
            }

            @Override
            public Stream<Delivered<E>> replay() {
                if (!viewToldReplayStarted) {
                    // The wait in replayStarted() ended without the fence opening
                    handover.throwIfFailedSinceRunningReplayTookItsTurn();
                    // The stop that ended the wait is newer than every call in this replay, so keepReplaying() answers
                    // false for each and nothing is marked
                    return Stream.empty();
                }
                return reader.readInPositionOrder(replayFilter, PositionRange.fromBeginning())
                        // Replay decodes CloudEvents, so metadata is available here (unlike the live acceptAndWait(E) path).
                        .map(cloudEvent -> Delivered.replayed(EventMetadata.from(cloudEvent), converter.toDomainEvent(cloudEvent)));
            }

            @Override
            public boolean keepReplaying() {
                // The registration too, so the catch-up of a withdrawn one ends the way a stopped one does. The handover
                // itself admits no fold once withdrawn, see closesOnWithdrawalOf(..)
                return stops.get() == stopsWhenAsked && stillWanted.getAsBoolean();
            }

            @Override
            public void markCaughtUp() {
                CatchupProjectionFeed.this.markCaughtUp();
            }

            // The listener retries refused or deferred events. The view may already have committed the replay.
            @Override
            public boolean marksCaughtUpAfterAStoppedDrain() {
                return true;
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
        return outcome == BlockingHandover.CatchUpOutcome.CAUGHT_UP && !onlyAsks;
    }

    // False when a stop newer than every catchUp() call in this replay ends the wait, or a failure of the handover after
    // this replay took its turn. A failure from before then ends nothing, so a catchUp() asked for during the drain of a
    // failed replay replays. The handover runs the calls it deferred
    // from code any feed is running as one replay, through the replayStarted() of the call made last, which can be
    // older than another call in it, so the handover is asked rather than this call. A call waiting for a later turn
    // isn't in this replay, and waits at the fence in a replay of its own. A stop made while the thread is parked is seen once
    // the fence opens, since awaitPass asks once more then.
    private boolean awaitLiveFeedReady() {
        try {
            return liveFeedFence.awaitPass(handover::runningReplayKeepsReplaying,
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
     * A call while {@link #catchUp()} is still replaying, or while this feed delivers the events it held or writes its
     * marker, waits for that catch-up and for every one that starts meanwhile, and then delivers what this feed holds
     * and returns with this feed live. When a catch-up on
     * this feed failed while it waited, it throws an {@link IllegalStateException} whose cause is a catch-up failure
     * recorded while it waited. An interrupt ends the wait early and stays on the thread. During a replay, a call the
     * view hands to another thread waits for that replay, which cannot end while the view waits for the call.
     * <p>
     * Don't make the call while holding a lock that the view takes. The call waits for this feed to apply an event to
     * the view, and applying it waits for the lock, so neither returns. Release the lock before the call, or make the
     * call from another thread without waiting for it while you hold the lock.
     * <p>
     * A call made from code that a {@code CatchupProjectionFeed} or a {@code CatchupThenPushSubscriptionModel} is
     * running, this feed or another, returns at once. That includes a call from the view's fold and one from the fold
     * of another feed's view. This feed goes live later, at the time {@link #catchUp()} describes,
     * so {@link #acceptOrDefer(Object)} can still return {@link RoutingOutcome#DEFERRED} right after the call, and a
     * failure of a catch-up on this feed is not thrown to it. A {@link #stopCatchUp()} called after the call and
     * before this feed goes live keeps the call from taking this feed live. When a {@link #catchUp()} was asked for
     * this way before the call, on any thread, this feed goes live only once that catch-up has ended. When the code
     * that asked for that catch-up still hasn't returned once 10 seconds have passed since the call was made and the
     * code that made the call has returned, the call is given up and doesn't take this feed live, as
     * {@link #catchUp()} describes. A catch-up that a {@link #stopCatchUp()} or a
     * failed catch-up has ended doesn't hold up the call.
     * <p>
     * Delivery is still at-least-once here, so the view has to tolerate the same event arriving twice. A redelivery
     * of an event this feed already delivered to the view is skipped only while its id is among the latest
     * {@link CatchupThenLiveOptions#dedupCacheSize()} ids this feed remembers.
     */
    public void goLive() {
        handover.goLive();
    }

    // Package-private: DomainEventFeed passes whether its registration is still wanted, and the stops counted when a
    // caller accepted this go-live on another thread, null to count them here, see CatchUpWanted. Stops the way
    // catchUp(BooleanSupplier, Long) does, so a stop made after the count is taken ends the drain of what this feed
    // holds before its next delivery. A direct goLive() call drains the rest through such a stop.
    // Answers whether this call drained what the feed held and went live, as catchUp(BooleanSupplier, Long) does.
    // The feed can be live without it, since another call made it live, so isReadyForLiveDelivery() cannot tell
    boolean goLive(BooleanSupplier stillWanted, @Nullable Long stopsCounted) {
        long stopsWhenAsked = stopsCounted != null ? stopsCounted : stops.get();
        // Asked after the count is taken, for the reason catchUp(BooleanSupplier, Long) gives
        if (!stillWanted.getAsBoolean() || stops.get() != stopsWhenAsked) {
            return false;
        }
        // From handover code it only asks, and the go-live it asks for passes this count to the drain it claims,
        // so a stop made after the count was taken keeps it from going live
        boolean onlyAsks = BlockingHandover.calledFromHandoverCode();
        return handover.goLiveWhile(() -> stops.get() == stopsWhenAsked) && !onlyAsks;
    }

    /**
     * Stop a catch-up without failing the feed. If the replay stops before completion, the next
     * {@link #catchUp()} replays the whole history.
     * <p>
     * It stops a catch-up asked for before it, whether its replay has started or not, and none asked for after it,
     * also when the view asks for one while the replay it stops is still running. The replay looks for a stop before
     * each event and once more after the last one, also when the history is empty, and a stop it notices writes no
     * marker. The feed then looks again before each live event it held during the replay and once more right before
     * it goes live, so a stop that comes while a view that buffers during a replay writes that buffer in
     * {@code replayCompleted()} is noticed too.
     * <p>
     * Once {@code replayCompleted()} returns, a stopped drain still writes the marker if you configured marker
     * storage. The next catch-up skips the history the view may have committed. The listener must retry refused
     * or deferred events. A drain that throws writes no marker.
     * <p>
     * A stop after that last look is not noticed, and neither is a stop before a
     * catch-up that finds the marker already written,
     * since that catch-up replays nothing. A catch-up that misses the stop goes live. A {@link #goLive()} and a
     * catch-up that finds the marker written are stopped too when they were called from code a feed is running and
     * have not gone live yet, see {@link #catchUp()}.
     * <p>
     * What a stop the replay notices does with the live events depends on where the feed stood when the replay
     * started. One that had not gone live delivers no more of what it held and does not go live, and {@link #acceptAndWait(Object)} throws both
     * for an event waiting on the replay and for one fed after the stop, so the listener has the broker deliver them
     * again, as {@link RoutingOutcome.Disposition#HOLD} describes. One
     * replaying after a {@link #goLive()} delivers what it held while the replay ran and goes on delivering, since
     * those events were accepted by a feed that was already live.
     * <p>
     * A feed with no catch-up running that has not gone live stops the same way, so an event fed before a catch-up
     * that a shutting-down application never starts does not wait for it.
     * <p>
     * A view that buffers during a replay discards that buffer if the replay stops before completion.
     * After a {@link #goLive()} the feed delivers the live copy of an event the stopped replay delivered.
     * A view that wrote the event immediately receives it twice, which at-least-once delivery allows.
     */
    public void stopCatchUp() {
        stops.incrementAndGet();
        handover.stopIfNotCatchingUp();
    }

    // Package-private, DomainEventFeed counts the stops of its registration with it, see CatchUpWanted. Reads the
    // counter and nothing else, since CatchUpWanted keeps it in a static map. A supplier that reached this feed would
    // keep the feed, its view and whatever the view holds in memory for good.
    LongSupplier stopCounter() {
        return stops::get;
    }

    // Package-private, DomainEventFeed has its registration's withdrawal close this feed's handover to every fold, see
    // CatchUpWanted
    void closesOnWithdrawalOf(Object registrationKey) {
        CatchUpWanted.closesOnWithdrawal(registrationKey, handover);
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
