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

package org.occurrent.dsl.projection.reactor;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.projection.internal.ProjectionFilters;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.internal.LiveFeedFence;
import org.occurrent.subscription.api.reactor.internal.ReactiveHandover;
import org.occurrent.subscription.internal.CatchupMarkers;
import org.occurrent.subscription.internal.HandoverMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongConsumer;

/**
 * The reactor counterpart of the blocking {@code CatchupProjectionFeed}: feeds a projection with
 * <strong>domain events</strong> and gives it a <strong>catch-up</strong> from the event store, without the
 * double encode/decode of routing domain events through the CloudEvent push feed.
 * <p>
 * The live path is conversion-free: {@link #acceptAndWait(Object)} folds a domain event straight into the read model. Only the
 * catch-up reads the event store (CloudEvents) and decodes each replayed event once with the {@link CloudEventConverter}.
 * The catch-up folds the replayed events first, then the events a replayed fold, {@code replayStarted()} or
 * {@code replayCompleted()} fed, and only then can store the catch-up marker. Live events that arrive meanwhile
 * wait in a bounded unicast sink and are folded after that.
 * <p>
 * Contract (see ADR 62): catch-up is Occurrent's job, live-resume is the broker's. The {@link Mono} from
 * {@link #acceptAndWait(Object)} called by a listener completes only after the fold has run, and so has the fold of
 * every event fed from it, so the listener can acknowledge after processing. {@link #acceptAndWait(Object)} says which
 * events count as fed from a fold. Called from inside this feed's own code, its fold or a callback such as
 * {@code replayStarted()}, it completes once the event is queued, before the event is folded, so that completion is
 * no point to acknowledge at. {@link #acceptOrDefer(Object)} completes with {@link RoutingOutcome#DEFERRED} instead of
 * waiting while the feed is not live, or while a replay holds back an event fed from the fold. Delivery is
 * at-least-once, so folding the same event twice must give the same result as folding it once. Once the feed is
 * live, a call errors when the live events taken in and not yet folded, the one being folded included, reach
 * {@link CatchupThenLiveOptions#maxBufferedEvents()}.
 * <p>
 * A catch-up that resumes after a stored marker replays only the events at positions above it. When an earlier catch-up
 * reads the head of the store, an append that has reserved a position at or below that head can still be in flight. If
 * that append commits after the earlier catch-up's replay has read the store, no restart that resumes after the marker
 * returns its events, and they reach the feed only through the feeder. So the feeder must deliver again what was published while the feed was down,
 * as a broker queue that keeps an offline consumer's backlog does. See the "Why H is safe to resume after" section of
 * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md">ADR 179</a>.
 * <p>
 * A listener whose {@link Mono} errors, or completes with {@link RoutingOutcome#DEFERRED}, does not acknowledge the
 * message and has the broker deliver it again, as {@link RoutingOutcome.Disposition#HOLD} describes. Not acknowledging
 * is not enough on its own.
 * <p>
 * An event the fold writes to the event store and feeds back through {@link #acceptAndWait(Object)} is an early copy,
 * and it needs a durable path as well. Either the application's forwarder publishes it to the broker queue this feed's
 * listener reads, or the fold feeds it again whenever the event that triggered it is delivered again, also when the
 * write is already stored. Replicas of one projection share its catch-up marker, and another replica's catch-up can
 * store a marker at or above an event this replica fed back and has not yet folded. Without either path, a projection
 * that runs on more than one replica can lose such an event, and ADR 179's "Fed-back events on the reactor stack"
 * lists when.
 * <p>
 * The replay decodes CloudEvents, so {@link EventMetadata} is available there and is folded with the event. A live
 * domain event arrives with no CloudEvent behind it and is folded with {@link EventMetadata#empty()}. A projection
 * keyed by metadata therefore resolves its instance from the metadata during the replay and from the event alone once
 * live, the same split as the blocking {@code CatchupProjectionFeed}.
 * <p>
 * The catch-up-then-live coordination itself (the bounded live sink, the de-dup cache, and the
 * replay-then-marker-then-live pipeline shape) is delegated to {@link ReactiveHandover}, shared with
 * {@code CatchupThenPushSubscriptionModel}.
 */
@NullMarked
public final class CatchupProjectionFeed<E> {

    private static final Logger log = LoggerFactory.getLogger(CatchupProjectionFeed.class);

    private final BiFunction<EventMetadata, E, Mono<Void>> fold;
    private final Filter replayFilter;
    private final PositionOrderedReader reader;
    private final CloudEventConverter<E> converter;
    private final Function<E, String> eventId;
    private final @Nullable CheckpointStorage catchupMarker;
    private final String id;

    private final ReactiveHandover<DeliveredEvent<E>, String> handover;
    // Counts stopCatchUp() calls. Read by the replay once per event, so a stop takes effect at the next event rather
    // than at the end.
    private final AtomicLong stops = new AtomicLong();
    // Its own, or the one the DomainEventFeed that registered this feed shares, so a call on either counts for both
    private final LiveFeedFence liveFeedFence;
    // Held while reading or changing the two fields below, so a marker change is queued and counted in one step
    private final Object markerOperationLock = new Object();
    // Counts the marker writes and forgets queued, so a confirm knows whether one was queued after its own write
    private long markerChanges;
    // The last marker save, confirm or forget queued, or an empty Mono once it ended
    private Mono<Void> lastMarkerOperation = Mono.empty();

    private CatchupProjectionFeed(String id, BiFunction<EventMetadata, E, Mono<Void>> fold, Filter replayFilter, PositionOrderedReader reader,
                                        CloudEventConverter<E> converter, Function<E, String> eventId,
                                        @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options,
                                        LiveFeedFence liveFeedFence) {
        this.id = id;
        this.liveFeedFence = liveFeedFence;
        this.fold = fold;
        this.replayFilter = replayFilter;
        this.reader = reader;
        if (!reader.writesPosition()) {
            throw new IllegalArgumentException(HandoverMessages.POSITIONED_READER_REQUIRED);
        }
        this.converter = converter;
        this.eventId = eventId;
        this.catchupMarker = catchupMarker;
        this.handover = ReactiveHandover.create(
                delivered -> fold.apply(delivered.metadata(), delivered.event()), delivered -> eventKey(delivered.event()),
                options, "projection feed");
    }

    /**
     * Create a feed materializing {@code projection} into the blocking {@code repository} (folded on
     * {@code boundedElastic}). See the blocking {@code CatchupProjectionFeed} for the parameter contract.
     */
    public static <S extends @Nullable Object, E, ID> CatchupProjectionFeed<E> create(
            String id, Projection<S, E, ID> projection, ViewStateRepository<S, ID> repository,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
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
        // The metadata-aware fold, so a projection keyed by metadata (a stream id, say) resolves the same instance during
        // the replay as it does live. reactiveUpdate(...) would hardwire EventMetadata.empty() and mis-key every
        // replayed event.
        BiFunction<EventMetadata, E, Mono<Void>> fold = Projections.reactiveUpdateWithMetadata(projection, repository, id);
        Filter filter = ProjectionFilters.filterFor(converter, projection);
        return create(id, fold, filter, reader, converter, eventId, catchupMarker, options);
    }

    /**
     * Create a feed driving an existing reactive {@code fold}, replaying stored events matching {@code replayFilter}.
     * The reactor analog of the blocking {@code create(id, MaterializedView, Filter, ...)}: the caller supplies the fold
     * (for example {@code Projections.reactiveUpdate(materializedView)}) and the filter that selects the events to replay.
     */
    public static <E> CatchupProjectionFeed<E> create(
            String id, Function<E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
        return create(id, fold, replayFilter, reader, converter, eventId, catchupMarker, CatchupThenLiveOptions.defaults());
    }

    /**
     * As {@link #create(String, Function, Filter, PositionOrderedReader, CloudEventConverter, Function, CheckpointStorage)},
     * with explicit handover {@code options}.
     */
    public static <E> CatchupProjectionFeed<E> create(
            String id, Function<E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        Objects.requireNonNull(fold, "fold cannot be null");
        // A caller-supplied one-argument fold has no metadata channel, so the replay drops the metadata it decoded.
        return create(id, (metadata, event) -> fold.apply(event), replayFilter, reader, converter, eventId, catchupMarker, options);
    }

    /**
     * Create a feed driving a metadata-aware {@code fold}, the form that can key or fold on the event's
     * {@link EventMetadata}. Prefer this over
     * {@link #create(String, Function, Filter, PositionOrderedReader, CloudEventConverter, Function, CheckpointStorage)}
     * when the fold reads metadata: the replay always supplies the metadata it decoded from the CloudEvent, and the live
     * path supplies whatever the source passed to {@link #acceptAndWait(EventMetadata, Object)}.
     */
    public static <E> CatchupProjectionFeed<E> create(
            String id, BiFunction<EventMetadata, E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker) {
        return create(id, fold, replayFilter, reader, converter, eventId, catchupMarker, CatchupThenLiveOptions.defaults());
    }

    /**
     * As {@link #create(String, BiFunction, Filter, PositionOrderedReader, CloudEventConverter, Function, CheckpointStorage)},
     * with explicit handover {@code options}.
     */
    public static <E> CatchupProjectionFeed<E> create(
            String id, BiFunction<EventMetadata, E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(fold, "fold cannot be null");
        Objects.requireNonNull(replayFilter, "replayFilter cannot be null");
        Objects.requireNonNull(reader, "reader cannot be null");
        Objects.requireNonNull(converter, "converter cannot be null");
        Objects.requireNonNull(eventId, "eventId cannot be null");
        Objects.requireNonNull(options, "options cannot be null");
        return create(id, fold, replayFilter, reader, converter, eventId, catchupMarker, options, new LiveFeedFence());
    }

    // Package-private, so the feed a DomainEventFeed registers waits on the fence the DomainEventFeed's feeders open
    static <E> CatchupProjectionFeed<E> create(
            String id, BiFunction<EventMetadata, E, Mono<Void>> fold, Filter replayFilter,
            PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId,
            @Nullable CheckpointStorage catchupMarker, CatchupThenLiveOptions options, LiveFeedFence liveFeedFence) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(fold, "fold cannot be null");
        Objects.requireNonNull(replayFilter, "replayFilter cannot be null");
        Objects.requireNonNull(reader, "reader cannot be null");
        Objects.requireNonNull(converter, "converter cannot be null");
        Objects.requireNonNull(eventId, "eventId cannot be null");
        Objects.requireNonNull(options, "options cannot be null");
        Objects.requireNonNull(liveFeedFence, "liveFeedFence cannot be null");
        return new CatchupProjectionFeed<>(id, fold, replayFilter, reader, converter, eventId, catchupMarker, options, liveFeedFence);
    }

    /**
     * Feed a live domain event. Called by a listener, the returned {@link Mono} completes once the event has been
     * folded, and so has every event fed from its fold, so the listener can acknowledge after processing. When the
     * event repeats one the replay folded and is not folded again, the {@link Mono} waits instead for
     * {@link ReactiveReplayAware#alreadyDeliveredByReplay(EventMetadata)} of a fold that implements it, and for every
     * event fed from there. Events fed before or during the catch-up are buffered and delivered after the replay, and
     * their {@link Mono} completes only then.
     * <p>
     * An event counts as fed from a fold when the fold calls this feed for it on the thread this feed called the fold
     * on, or returns the call's {@link Mono} as part of its own. One called there and subscribed on another thread
     * counts too, as long as the {@link Mono} of the event whose fold made the call has not completed, or for a
     * replayed event, until the catch-up has folded the events its replay fed. An event fed from the fold of such an
     * event counts as fed from the first fold as well. A call the fold's code makes on another thread after the fold
     * has returned is a call from outside, answered on its own like a listener's.
     * <p>
     * It errors with an {@link IllegalStateException} instead when the event was not folded, because the catch-up was
     * stopped before the feed went live, {@link #stopCatchUp()} was called while the feed had not gone live and no
     * catch-up was running, the event was fed after either of those stops and before the next {@link #catchUp()} or
     * {@link #goLive()}, the feed is failing or has failed, or the live buffer is full. It also errors when an event
     * fed from its fold fails or is refused, with the first such failure. That covers a chain of events each fed from
     * the fold of the one before, which this feed refuses once it is longer than
     * {@link CatchupThenLiveOptions#maxBufferedEvents()}. The event is then not recorded as folded. Another copy of
     * the event fed while it waits gets the same answer. The listener must not acknowledge it, as
     * {@link RoutingOutcome.Disposition#HOLD} describes. An event fed from its fold that fails to fold makes this feed
     * start failing too, as below, so a redelivery is refused rather than folded again.
     * <p>
     * Called from inside this feed's own code, its fold or a callback such as {@code replayStarted()}, it completes
     * once the event is queued instead, before the event is folded, so that completion is no point to acknowledge at.
     * This feed folds one event at a time, and the event cannot be folded before that code returns. Such a call is
     * recognized when the returned {@link Mono} is part of a {@link Mono} that code returns, or is subscribed, blocking
     * or not, on the thread this feed called that code on. The event is folded after that code returns, in the order it
     * was fed. When the {@code eventId} function throws for it, the call errors with what it threw, and that counts as
     * a refusal. What a failure or a refusal of such an event does depends on where it was fed from.
     * <ul>
     *     <li>From the fold of an event a listener waits for, or from {@code alreadyDeliveredByReplay(..)} called for
     *     such an event, it errors that listener's {@link Mono}, as above, when that listener is still waiting. A
     *     refusal does nothing more. A failed fold also makes this feed start failing, whether or not anyone was
     *     still told. That listener can already have been answered, as {@link #acceptIfLive(Object)} answers
     *     {@code false} while a replay holds the event back, or have stopped waiting, and its broker then holds no
     *     copy of the event that failed. Only a source that keeps that exact event, the history a replacement
     *     replays or a delivery path of its own, brings it back.</li>
     *     <li>From the fold of a replayed event, or from {@code replayStarted()} or {@code replayCompleted()} of a
     *     catch-up that replays, or from {@code alreadyDeliveredByReplay(..)} called for an event fed from there, the
     *     event is folded after the history and before the catch-up writes its marker. A
     *     failure or a refusal fails the catch-up, also when the fold that fed the event swallowed it, see
     *     {@link #catchUp()}. A replay that is stopped or fails before that hands such events to the live feed.
     *     After a stop they are folded once the feed is live, with no further catch-up when it already was, and after
     *     a failure before this feed fails for good.</li>
     *     <li>From code nothing waits for, {@code replayAbandoned()} say, or the fold of an event fed from there, a
     *     failed fold makes this feed start failing.</li>
     * </ul>
     * A failing feed deletes its catch-up marker, refuses every later event that does not come from its fold, folds the
     * events it has already taken in and those its fold feeds it meanwhile, and then fails for good. A failed catch-up
     * starts it failing the same way, and also refuses each event from anywhere else that is still waiting, and does
     * not fold it. When deleting the marker still fails after 3 retries, the feed logs an error naming the feed id. A
     * catch-up that reads a marker the store still holds resumes after it and does not replay a failed event at or
     * below it. Deleting the marker by hand is best effort, so only a new feed under a new id is sure to replay from
     * the beginning, see the "Cancel" section of
     * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0179-a-catch-up-marker-means-done-on-blocking-and-a-resume-position-on-reactor.md">ADR 179</a>.
     * Under a new id the subscription starts from the beginning of the history and repeats everything its handler does,
     * the records it writes, the commands it dispatches and the messages it sends. Stop every instance on the old id
     * before the first one on the new id starts. Stopping them doesn't prevent the repeats. With more than one
     * instance, what else a new id needs depends on where each instance keeps what it builds and which broker queue or
     * consumer group it consumes, as
     * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
     * upgrade guide</a> describes.
     * <p>
     * An event fed from code nothing waits for has no caller to tell, so when no replay can bring it back, it is lost
     * if its fold fails or the process stops before it is folded. An event the fold's code feeds on another thread
     * after the fold has returned is answered to whatever subscribed it there.
     *
     * @param event The domain event received from the external source.
     * @return A {@link Mono} that completes when the event has been folded, and every event fed from its fold, or once
     * it is queued when called from inside this feed's own code.
     */
    public Mono<Void> acceptAndWait(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        return handover.accept(new DeliveredEvent<>(EventMetadata.empty(), event));
    }

    /**
     * Feed a live domain event together with the {@link EventMetadata} the source knows about it, so a projection keyed on
     * the stream id, version or position works on the live path and not only during the catch-up replay. Use this when the
     * broker message carries those values (as headers, say) and your listener can read them. Otherwise call
     * {@link #acceptAndWait(Object)}, which folds with {@link EventMetadata#empty()}.
     *
     * <p>
     * Completes and errors for the same reasons {@link #acceptAndWait(Object)} does.
     *
     * @param metadata The metadata the source has for this event.
     * @param event    The domain event received from the external source.
     * @return A {@link Mono} that completes when the event has been folded, and every event fed from its fold, or once
     * it is queued when called from inside this feed's own code.
     */
    public Mono<Void> acceptAndWait(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        return handover.accept(new DeliveredEvent<>(metadata, event));
    }

    /**
     * Feed a live domain event without waiting for the catch-up. Once the feed is live the event is queued for its fold,
     * and the returned {@link Mono} completes with {@link RoutingOutcome#DELIVERED} once it has been folded, and so has
     * every event fed from its fold, see {@link #acceptAndWait(Object)}. Before that it completes with
     * {@link RoutingOutcome#DEFERRED} right away, and the event is not kept anywhere. Call this from a
     * listener that can have a message delivered again. Acknowledge the message on {@link RoutingOutcome#DELIVERED}. On
     * {@link RoutingOutcome#DEFERRED}, do not acknowledge it, and have the broker deliver it again, as
     * {@link RoutingOutcome.Disposition#HOLD} describes.
     * <p>
     * {@link RoutingOutcome#DEFERRED} covers an event fed before {@link #catchUp()} or {@link #goLive()} has taken the
     * feed live, while a replay runs, and after {@link #stopCatchUp()} stopped a replay before the feed went live. It
     * also covers an event queued before a replay started and not yet being folded, which that replay takes back out
     * of the queue, so this never waits for a replay. For the same reason it covers an event whose fold has run when a
     * replay holds back an event fed from that fold. Its id is still recorded as folded once the events fed from its
     * fold are folded, so a redelivery after that completes with {@link RoutingOutcome#DELIVERED} without folding it
     * again. When its own fold failed, the {@link Mono} errors with that failure instead. When an event fed from its
     * fold fails to fold, this feed starts failing whether that answer went out or not, so a redelivery is refused, as
     * {@link #acceptAndWait(Object)} describes. {@link RoutingOutcome#DELIVERED} also covers an event the replay or an earlier delivery already folded, which is
     * not folded again while its id is among the latest {@link CatchupThenLiveOptions#dedupCacheSize()} ids this feed
     * remembers. An event older than that is folded a second time, and the {@link Mono} completes with
     * {@link RoutingOutcome#DELIVERED} once that fold has completed. An earlier delivery of the same event that is
     * still queued or being folded finishes first, since this feed folds one event at a time.
     * <p>
     * The returned {@link Mono} errors with an {@link IllegalStateException} instead when the feed is failing or has
     * failed, and, once the feed is live, when the live events taken in and not yet folded reach
     * {@link CatchupThenLiveOptions#maxBufferedEvents()}, the event being folded included. Do not acknowledge the
     * message on either error, and have the broker deliver it again, as {@link RoutingOutcome.Disposition#HOLD}
     * describes. A full queue empties as the fold catches up, while a failed feed never accepts again. An error from
     * the projection's fold is passed on as well, and so is the failure or refusal of an event fed from it.
     * <p>
     * Called from inside this feed's own code, its fold or a callback, live or not, it errors with an
     * {@link IllegalStateException} too. This feed folds one event at a time, so the event could not be folded before
     * the answer, and {@link RoutingOutcome#DELIVERED} would report an event as folded that is only queued. Call
     * {@link #acceptAndWait(Object)} from there instead. Such a call is recognized the way
     * {@link #acceptAndWait(Object)} describes. The error goes to this call only. The event whose fold made the call is
     * not failed with it, and a catch-up fails only when the fold or callback passes the error on.
     *
     * @param event The domain event received from the external source.
     * @return A {@link Mono} that completes with {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#DEFERRED}.
     */
    public Mono<RoutingOutcome> acceptOrDefer(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        return outcome(handover.acceptIfLive(new DeliveredEvent<>(EventMetadata.empty(), event)));
    }

    /**
     * As {@link #acceptOrDefer(Object)}, together with the {@link EventMetadata} the source knows about the event, for
     * a projection keyed on the stream id, version or position.
     *
     * @param metadata The metadata the source has for this event.
     * @param event    The domain event received from the external source.
     * @return A {@link Mono} that completes and errors for the reasons {@link #acceptOrDefer(Object)} gives.
     */
    public Mono<RoutingOutcome> acceptOrDefer(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        return outcome(handover.acceptIfLive(new DeliveredEvent<>(metadata, event)));
    }

    private static Mono<RoutingOutcome> outcome(Mono<Boolean> delivered) {
        return delivered.map(folded -> folded ? RoutingOutcome.DELIVERED : RoutingOutcome.DEFERRED);
    }

    /**
     * Run the catch-up. It replays the projection's history from the store, decoding each event once, then starts
     * delivering the live feed. The returned {@link Mono} completes when the replay and marker step are done. Call
     * once, after wiring the live feed.
     * <p>
     * With no catch-up marker stored, the replay starts from the beginning and a {@link ReactiveReplayAware} fold gets
     * its callbacks. With one stored, the replay reads only the events after the stored position and the fold gets
     * them the way it gets live events, with none of the {@link ReactiveReplayAware} callbacks. ADR 179's "What a
     * reactor catch-up start replays" says what the catch-up stores as its marker, and when.
     * <p>
     * Before it writes the marker, the catch-up folds every event fed from the fold of a replayed event, or from
     * {@code replayStarted()} or {@code replayCompleted()}, and every event fed from their folds in turn. When one of
     * them fails or is refused, also when the fold or callback that fed it swallowed the error, the rest are still
     * folded, and then the catch-up fails. The returned {@link Mono} errors, no marker is written, and this feed starts
     * failing the way {@link #acceptAndWait(Object)} describes for a failed catch-up.
     * <p>
     * A call the view makes while this feed is calling it, from its fold or from a callback such as
     * {@code replayStarted()}, completes without waiting for the replay, since that replay cannot start before the
     * view's code returns. The call is recognized when the returned {@link Mono} is part of the {@link Mono} the view's
     * code returns, or is subscribed, blocking or not, on the thread this feed called that code on. A view that blocks
     * on it from a thread it switched to is not recognized, and waits for a replay that cannot start while it blocks.
     * Completing then means the catch-up was asked for, not that it has run. It does not start before the view's code
     * returns, and it can still be stopped by {@link #stopCatchUp()}, or refused because another catch-up on this feed
     * failed, and neither reaches the view. When its replay fails, this feed refuses every later event that does not
     * come from the view's fold, the same as after any failed catch-up. When the view makes several such calls
     * before the replay they asked for starts, that replay runs once for all of them.
     * <p>
     * A view that calls this for an event a replay delivers asks for another catch-up each time a replay delivers that
     * event again. ADR 179's "What a reactor catch-up start replays" says what such a catch-up replays. A feed built
     * without a {@link CheckpointStorage} for the marker replays the whole history each time, and so without end.
     * <p>
     * Once an event fed from code this feed runs failed to fold, during a replay or live, this call errors, also after
     * the feed failed for good, since the view lacks that event and a replay into it would either skip the event after
     * a marker that could not be deleted or fold the history again on top of what the view holds. Build a new feed
     * into an empty view under a new id, or with no {@link CheckpointStorage} for the marker. A catch-up that failed
     * with no such event failing leaves the feed open to another call once it has failed for good.
     *
     * @return A {@link Mono} that completes when the catch-up replay has finished, the events fed from it have been
     *         folded and the feed has gone live, or, for a call the view makes while this feed is calling it, once the
     *         catch-up has been asked for.
     */
    public Mono<Void> catchUp() {
        // A stop before this call does not stop this catch-up, and a stop after it does, even when the view makes
        // this call while a replay runs. Clearing a shared flag here would undo a stop the running replay has not
        // noticed yet. Deliberately NOT wrapped in Mono.defer: the handover subscribes its own pipeline as soon as
        // this call is made, so deferring would let a re-subscription of the returned Mono start a second catch-up
        // over the same one-subscriber live sink, which fails it permanently.
        long stopsWhenAsked = stops.get();
        // A catch-up asked for once this feed refused for good still gets its replay, so only a failure that starts
        // during the wait ends it
        boolean refusedWhenAsked = handover.refusesPermanently();
        // then() drops whether the catch-up finished or was stopped. A stop here is always one this feed's own owner
        // asked for, so it already knows.
        return handover.catchUp(new ReactiveHandover.Source<>() {
            // Set in isAlreadyCaughtUp(), which the handover calls before replayStarted() and replay(). Volatile
            // because a live delivery's thread reads it when it reports a duplicate (ADR 179).
            private volatile ReplayStart start = ReplayStart.FROM_BEGINNING_UNMARKED;

            @Override
            public boolean passLiveFeedNow() {
                return liveFeedFence.passIfOpen();
            }

            @Override
            public Mono<Boolean> awaitLiveFeed() {
                return awaitLiveFeedReady(() -> stops.get() == stopsWhenAsked, refusedWhenAsked);
            }

            @Override
            public Mono<Boolean> isAlreadyCaughtUp() {
                return readReplayStart(() -> stops.get() == stopsWhenAsked).map(read -> {
                    start = read;
                    return false;
                });
            }

            @Override
            public Flux<DeliveredEvent<E>> replay() {
                return reader.readInPositionOrder(replayFilter, start.range())
                        .map(CatchupProjectionFeed.this::replayedItem);
            }

            @Override
            public boolean keepReplaying() {
                return stops.get() == stopsWhenAsked;
            }

            // The marker change this source's write was queued as, -1 until it was queued, which no change is
            private volatile long ownMarkerWrite = -1;

            @Override
            public Mono<Void> markCaughtUp() {
                return CatchupProjectionFeed.this.markCaughtUp(start, queuedAs -> ownMarkerWrite = queuedAs);
            }

            @Override
            public Mono<Void> confirmCaughtUp() {
                return Mono.defer(() -> CatchupProjectionFeed.this.confirmCaughtUp(start, ownMarkerWrite));
            }

            @Override
            public Mono<Void> forgetCaughtUp() {
                return CatchupProjectionFeed.this.forgetCaughtUp();
            }

            // The replay callbacks reach the view only for a replay from the beginning. A replay after a stored
            // marker delivers its events the way the live feed does.
            @Override
            public void replayStarted() {
                if (start.fromBeginning() && fold instanceof ReactiveReplayAware replayAware) {
                    replayAware.replayStarted();
                }
            }

            @Override
            public Mono<Void> replayCompleted() {
                if (start.fromBeginning() && fold instanceof ReactiveReplayAware replayAware) {
                    return replayAware.replayCompleted();
                }
                return Mono.empty();
            }

            @Override
            public void replayAbandoned() {
                if (start.fromBeginning() && fold instanceof ReactiveReplayAware replayAware) {
                    replayAware.replayAbandoned();
                }
            }

            @Override
            public Mono<Void> alreadyDeliveredByReplay(DeliveredEvent<E> delivered) {
                if (start.fromBeginning() && fold instanceof ReactiveReplayAware replayAware) {
                    return replayAware.alreadyDeliveredByReplay(delivered.metadata());
                }
                return Mono.empty();
            }
        }).then();
    }

    /**
     * Go live without a catch-up: skip the replay and start delivering buffered live events. Use this
     * instead of {@link #catchUp()} for a feed whose events are not in the local event store, so there is nothing to
     * replay. No catch-up marker is written, since nothing was replayed.
     * <p>
     * A second call, or a call after {@link #catchUp()} has finished, finds the feed already live and changes nothing.
     * A live copy of an event that catch-up applied is still de-duplicated and still recorded.
     * <p>
     * A call while {@link #catchUp()} is still replaying completes only once that replay has ended. When a catch-up on
     * this feed failed while it waited, it errors with an {@link IllegalStateException} whose cause is a catch-up
     * failure recorded while it waited. A call the view makes while this feed is calling it, from its fold or from a
     * callback such as {@code replayStarted()}, completes without waiting for the replay, since that replay cannot end
     * before the call does.
     * <p>
     * Delivery is still at-least-once here, so the view has to tolerate the same event arriving twice. A redelivery
     * of an event this feed already delivered to the view is skipped only while its id is among the latest
     * {@link CatchupThenLiveOptions#dedupCacheSize()} ids this feed remembers.
     * <p>
     * Once an event fed from code this feed runs failed to fold, this call errors the way {@link #catchUp()} does.
     *
     * @return A {@link Mono} that completes once the feed is live.
     */
    public Mono<Void> goLive() {
        return handover.catchUp(new ReactiveHandover.Source<>() {
            @Override
            public Mono<Boolean> isAlreadyCaughtUp() {
                return Mono.just(true);
            }

            @Override
            public Flux<DeliveredEvent<E>> replay() {
                throw new AssertionError("isAlreadyCaughtUp() is true, so this must never be called.");
            }

            @Override
            public Mono<Void> markCaughtUp() {
                throw new AssertionError("isAlreadyCaughtUp() is true, so nothing here was caught up to mark.");
            }

            // A catchUp() after this call can record its marker, and this source can still be the one that delivers
            // live, so it forgets that marker the same way.
            @Override
            public Mono<Void> forgetCaughtUp() {
                return CatchupProjectionFeed.this.forgetCaughtUp();
            }
        }).then();
    }

    /**
     * Stop a replay still in flight. It notices at its next event and unwinds without writing the catch-up marker. A
     * stop is not a failure, so the feed stays usable rather than failing every later event.
     * <p>
     * A replay notices a stop at the next event it hands to the view, and notices only a stop that came after its own
     * {@link #catchUp()} call. A catch-up asked for before the stop still notices it when another {@link #catchUp()}
     * comes after the stop, from the view or from anywhere else. A catch-up with no event left to hand to the view does
     * not notice a stop, and finishes as if there had been none, so the feed goes live. That is a {@link #goLive()},
     * even one called before the stop and waiting for the stopped replay, one whose history is empty, one that finds
     * no event after its stored marker, and one whose replay has handed its last event to the view, for example while
     * a view that buffers during a replay writes that buffer in {@code replayCompleted()}. A catch-up reads its marker
     * only once the marker writes queued before it have ended, such as an earlier catch-up's confirmation, and a stop
     * made after its {@link #catchUp()} call ends that wait with no replay and no marker, the same as the wait for
     * {@link #liveFeedReady()}.
     * <p>
     * What a stop the replay notices does with the live events depends on where the feed stood when the replay started.
     * One that had not gone live drains nothing and does not go live, and the {@link Mono} {@link #acceptAndWait(Object)}
     * returned for each event it held errors rather than completing, the same as for an event fed after the stop, so
     * the listener does not acknowledge it and has the broker deliver it again, as
     * {@link RoutingOutcome.Disposition#HOLD} describes. One replaying after a {@link #goLive()}
     * delivers what it held while the replay ran and goes on delivering, since those events were accepted by a feed
     * that was already live.
     * <p>
     * A feed with no catch-up running that has not gone live stops the same way. The {@link Mono}
     * {@link #acceptAndWait(Object)} returned for an event fed before the stop, or after it and before the next
     * {@link #catchUp()} or {@link #goLive()}, errors, so a shutting-down application that never starts a catch-up does
     * not leave it waiting. When this method finds no catch-up running and stops the feed, the error handling of
     * each event still waiting runs on the calling thread, unless the listener's own pipeline moves it. A catch-up
     * started after the stop does not fold that event, so it comes back only when the listener has the broker deliver
     * it again. A catch-up counts as running
     * from the {@link #catchUp()} or {@link #goLive()} call until the feed goes live, its replay notices a stop, or it
     * fails. A stop that comes during a {@link #catchUp()} call that then throws, for example because reading the
     * catch-up marker threw, still errors the {@link Mono} of each waiting event, unless another catch-up takes the
     * feed live and applies that event. That error handling runs where the last of the catch-ups running then ends, on
     * the thread whose {@link #catchUp()} call threw or on a thread that runs another catch-up.
     * <p>
     * A view that buffers during a replay discards that buffer on a stop, so after a {@link #goLive()} the live copy
     * of an event the stopped replay delivered is delivered again rather than skipped as a duplicate. A view that
     * wrote the event through receives it twice, which at-least-once delivery allows.
     */
    public void stopCatchUp() {
        stops.incrementAndGet();
        handover.stopIfNotCatchingUp();
    }

    // Package-private: lets DomainEventFeed check the id it was given and name the projection it already has.
    String id() {
        return id;
    }

    /**
     * Records that whatever feeds this feed is in place, so every event published from now on reaches it. A feeder you
     * write yourself, such as a broker listener or an HTTP endpoint, calls it once, as soon as it is ready to receive
     * events. It must also deliver again what was published while the feed was down, as the class javadoc explains.
     * Calling this method again does nothing, until a {@link #catchUp()} has been let through to read the store. From
     * then on every call throws an {@link IllegalStateException}, because an event stored after that read and fed only
     * by the feeder making the call would reach neither the catch-up nor this feed. So every feeder makes its call
     * before the catch-up starts. A feed that a {@link DomainEventFeed} registers shares that
     * {@link DomainEventFeed}'s readiness, so a {@link DomainEventFeed#liveFeedReady()} call counts for it.
     * <p>
     * {@link #catchUp()} doesn't read the store, not even the marker, until this call, so an event published before
     * the feeder was in place is still in the history the replay reads. The wait parks no thread. It logs a warning
     * every 10 seconds that names this method, and a {@link #stopCatchUp()} made after the {@link #catchUp()} ends it
     * with no replay and no marker. Meanwhile {@link #acceptAndWait(Object)} buffers the events for the catch-up, and
     * once they fill the live buffer the next one fails the catch-up without a read. {@link #goLive()} doesn't wait
     * for this call.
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

    // False when a stop made after this catch-up was asked for ends the wait. Errors when this feed starts refusing for
    // good during the wait, which a full live buffer does, unless it already refused when the catch-up was asked for.
    // Either is noticed within LiveFeedFence.CHECK_INTERVAL_MILLIS.
    private Mono<Boolean> awaitLiveFeedReady(BooleanSupplier notStopped, boolean refusedWhenAsked) {
        BooleanSupplier failedMeanwhile = () -> !refusedWhenAsked && handover.refusesPermanently();
        return liveFeedFence.awaitPass(() -> notStopped.getAsBoolean() && !failedMeanwhile.getAsBoolean(),
                        LiveFeedFence.WARNING_INTERVAL,
                        () -> log.warn("The catch-up of projection feed {} is still waiting for liveFeedReady(), and replays "
                                + "nothing until it is called. A feeder calls it once whatever feeds this feed is in place.", id))
                .flatMap(passed -> !passed && failedMeanwhile.getAsBoolean()
                        ? Mono.<Boolean>error(new IllegalStateException("The catch-up of projection feed " + id
                        + " failed while it waited for liveFeedReady(), because the events accepted meanwhile filled its "
                        + "live buffer."))
                        : Mono.just(passed));
    }

    // A null id would collapse every such event to one de-dup key and silently drop deliveries, so fail loud instead.
    private String eventKey(E event) {
        return Objects.requireNonNull(eventId.apply(event), "The eventId function returned null; every domain event must have a stable non-null id for de-duplication.");
    }

    // Empty, with nothing read, when a stop ends the wait for the marker operations queued before the read
    private Mono<ReplayStart> readReplayStart(BooleanSupplier notStopped) {
        if (catchupMarker == null) {
            return Mono.just(ReplayStart.FROM_BEGINNING_UNMARKED);
        }
        // An unconfirmed marker reads as none, so a catch-up whose held live events were not all delivered replays from
        // the beginning
        return afterTheMarkerOperationsQueuedSoFar(notStopped, catchupMarker.read(id)
                .map(stored -> CatchupMarkers.isUnconfirmed(stored) ? Optional.<Long>empty() : Optional.of(CatchupMarkers.positionOf(id, stored)))
                .defaultIfEmpty(Optional.empty())
                .flatMap(storedPosition -> reader.currentPosition()
                        .map(head -> new ReplayStart(storedPosition.orElse(null), head))));
    }

    // Reads once every marker operation queued before the read has ended, so a confirm still saving is read as
    // confirmed and not as the unconfirmed marker before it. Not queued itself, so no marker operation waits for a read.
    // Completes empty without reading once notStopped answers false, asked every LiveFeedFence.CHECK_INTERVAL_MILLIS
    // while it waits. The queued operations run on either way, since this only subscribes to the cached last one.
    private <T> Mono<T> afterTheMarkerOperationsQueuedSoFar(BooleanSupplier notStopped, Mono<T> read) {
        return Mono.defer(() -> {
            Mono<Void> queued;
            synchronized (markerOperationLock) {
                queued = lastMarkerOperation;
            }
            Mono<Boolean> ended = queued.onErrorResume(__ -> Mono.empty()).thenReturn(true);
            Mono<Boolean> stopped = Flux.interval(Duration.ZERO, Duration.ofMillis(LiveFeedFence.CHECK_INTERVAL_MILLIS))
                    .filter(tick -> !notStopped.getAsBoolean())
                    .next()
                    .publishOn(Schedulers.boundedElastic())
                    .thenReturn(false);
            return Mono.firstWithValue(ended, stopped)
                    .filter(endedFirst -> endedFirst)
                    .flatMap(__ -> read);
        });
    }

    // Stores the head read before the replay, not the head now (ADR 179). Stores it unconfirmed, which a catch-up reads
    // as none, because a held live event can still fail and the delete after that failure can fail too. A rollback goes
    // back to 0.34.0, which reads any stored marker as a finished catch-up, so it still starts with this form stored.
    private Mono<Void> markCaughtUp(ReplayStart start, LongConsumer queuedAs) {
        CheckpointStorage marker = catchupMarker;
        return marker == null ? Mono.empty() : Mono.defer(() -> queueMarkerChange(queuedAs,
                Mono.defer(() -> marker.save(id, CatchupMarkers.unconfirmed(start.head())).then())));
    }

    // Stores the head as one a catch-up resumes after, once the handover delivered every live event it held. Stores
    // nothing when a write or a forget was queued after ownWrite, so a forget is never undone. After an error the
    // unconfirmed marker stays, and the next start replays the whole history.
    private Mono<Void> confirmCaughtUp(ReplayStart start, long ownWrite) {
        CheckpointStorage marker = catchupMarker;
        return marker == null ? Mono.empty() : Mono.defer(() -> confirmIfUnchangedSince(ownWrite,
                        Mono.defer(() -> marker.save(id, GlobalCheckpoint.of(start.head())).then())))
                .onErrorResume(error -> {
                    log.warn("Could not confirm the catch-up marker of projection feed {}, so its next start may replay "
                            + "its whole history", id, error);
                    return Mono.empty();
                });
    }

    private Mono<Void> queueMarkerChange(LongConsumer queuedAs, Mono<Void> change) {
        synchronized (markerOperationLock) {
            queuedAs.accept(++markerChanges);
            return afterTheLastMarkerOperation(change);
        }
    }

    private Mono<Void> confirmIfUnchangedSince(long ownWrite, Mono<Void> confirm) {
        synchronized (markerOperationLock) {
            return markerChanges == ownWrite ? afterTheLastMarkerOperation(confirm) : Mono.empty();
        }
    }

    // Runs operation once every marker operation queued before it has ended, whatever its outcome, so the stored marker
    // is what the last of them wrote. Called under markerOperationLock.
    private Mono<Void> afterTheLastMarkerOperation(Mono<Void> operation) {
        AtomicReference<Mono<Void>> self = new AtomicReference<>();
        Mono<Void> next = lastMarkerOperation.onErrorResume(__ -> Mono.empty())
                .then(operation)
                .doFinally(__ -> {
                    synchronized (markerOperationLock) {
                        if (lastMarkerOperation == self.get()) {
                            lastMarkerOperation = Mono.empty();
                        }
                    }
                })
                .cache();
        self.set(next);
        lastMarkerOperation = next;
        return next;
    }

    // The stored position a catch-up resumes after, null when there is none, and the head read before its replay
    private record ReplayStart(@Nullable Long storedPosition, long head) {
        static final ReplayStart FROM_BEGINNING_UNMARKED = new ReplayStart(null, -1);

        boolean fromBeginning() {
            return storedPosition == null;
        }

        PositionRange range() {
            return storedPosition == null ? PositionRange.fromBeginning() : PositionRange.afterPosition(storedPosition);
        }
    }

    // Reads what is stored when asked, since the source a forget runs for can be the one delivering live while another
    // catch-up failed, and a marker read it made earlier says nothing about what is stored now. Deletes nothing when
    // that is not a catch-up marker, such as a durable subscription's resume token, since it is not this feed's to
    // delete. Names the id, since the handover logs this when every attempt failed, and an operator needs to know
    // which marker can still be stored. Queued behind any marker write still running, so that write cannot store the
    // marker again after this deletes it, and counted as a marker change, so no confirm queued after it stores one.
    private Mono<Void> forgetCaughtUp() {
        CheckpointStorage marker = catchupMarker;
        if (marker == null) {
            return Mono.empty();
        }
        return Mono.defer(() -> queueMarkerChange(__ -> {
                }, Mono.defer(() -> marker.read(id)
                        .filter(this::isCatchupMarker)
                        .flatMap(stored -> marker.delete(id)))))
                .onErrorMap(error -> new IllegalStateException("Could not delete the catch-up marker of projection "
                        + "feed " + id + ".", error));
    }

    private boolean isCatchupMarker(Checkpoint stored) {
        if (CatchupMarkers.isUnconfirmed(stored)) {
            return true;
        }
        try {
            CatchupMarkers.positionOf(id, stored);
            return true;
        } catch (CatchupMarkers.NotACatchupMarkerException notAMarker) {
            return false;
        }
    }

    private DeliveredEvent<E> replayedItem(CloudEvent cloudEvent) {
        return new DeliveredEvent<>(EventMetadata.from(cloudEvent), converter.toDomainEvent(cloudEvent));
    }

    // Carries whatever metadata the delivery had: decoded from the CloudEvent on the replay, supplied by the source
    // on the live path, or empty when the source gave none. Live and replay share this because the reactor fold is a
    // single BiFunction, unlike the blocking stack where MaterializedView has two separate update overloads.
    private record DeliveredEvent<E>(EventMetadata metadata, E event) {
    }
}
