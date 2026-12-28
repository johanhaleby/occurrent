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
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.SubscriptionFilterMatcher;
import org.occurrent.subscription.UnreadableLiveFilterException;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.internal.LiveFeedFence;
import org.occurrent.subscription.internal.SingleConsumerMessages;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The reactor counterpart of the blocking {@code DomainEventFeed}: a register-only sink the application owns and feeds
 * with <strong>domain events</strong>, giving one projection a catch-up and then a live feed, without any CloudEvent
 * conversion on the live path, through {@link #acceptAndWait(Object)} and {@link #acceptOrDefer(Object)}.
 * {@link #acceptAndWaitCloudEvent(CloudEvent)} and {@link #acceptOrDeferCloudEvent(CloudEvent)} are the exception, for
 * a listener that has a {@link CloudEvent} to rebuild rather than an already-decoded domain event. The method name
 * decides whether the returned {@link Mono} waits until the event is folded or completes with
 * {@link RoutingOutcome#DEFERRED} while the projection is not live. See the blocking {@code DomainEventFeed} for the
 * full contract.
 * <p>
 * A listener that can wait for a catch-up calls {@link #acceptAndWait(Object)} and acknowledges the message once the
 * returned {@link Mono} completes. That holds for a call the listener makes. A call from inside this feed's own code,
 * the projection's fold or a callback such as {@code replayStarted()}, completes once the event is queued, before it
 * is folded, so that completion is no point to acknowledge at. A listener that should not wait for a catch-up calls
 * {@link #acceptOrDefer(Object)} instead, and acknowledges the message when the {@link Mono} completes with
 * {@link RoutingOutcome#DELIVERED}.
 * <p>
 * When the {@link Mono} from either method errors, or the one from {@link #acceptOrDefer(Object)} completes with
 * {@link RoutingOutcome#DEFERRED}, the listener does not acknowledge the message and has the broker deliver it again,
 * as {@link RoutingOutcome.Disposition#HOLD} describes. Not acknowledging is not enough on its own. Once the projection
 * is live, {@link #acceptOrDefer(Object)} errors rather than completing with {@link RoutingOutcome#DEFERRED} when the
 * live events taken in and not yet folded, the one being folded included, reach
 * {@link CatchupThenLiveOptions#maxBufferedEvents()}, see {@link CatchupProjectionFeed#acceptOrDefer(Object)}.
 * <p>
 * <strong>One feed feeds one projection</strong>, and a second {@link #register} is refused. The acknowledgement is
 * what forces it: the listener has exactly one decision per received message, so several projections on one feed would
 * share it, and a projection that keeps failing would hold up every projection behind it. Declare one feed per
 * projection, each fed by its own queue. See ADR 90.
 * <p>
 * Given a {@link CheckpointStorage}, a later catch-up of a projection can resume after a position an earlier catch-up
 * stored as its catch-up marker. Without one, every catch-up replays the whole history. ADR 179's "What a reactor
 * catch-up start replays" says what a start replays. The marker is stored under the projection's id alone, so a
 * projection whose filter or logic changes is registered under a new id.
 * Under a new id the subscription starts from the beginning of the history and repeats everything its handler does, the
 * records it writes, the commands it dispatches and the messages it sends. Stop every instance on the old id before the
 * first one on the new id starts. Stopping them doesn't prevent the repeats. With more than one instance, what else a
 * new id needs depends on where each instance keeps what it builds and which broker queue or consumer group it
 * consumes, as
 * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
 * upgrade guide</a> describes.
 * <p>
 * An event the projection's fold writes to the event store and feeds back through {@link #acceptAndWait(Object)} is an early copy,
 * and it needs a durable path as well. Either the application's forwarder publishes it to the broker queue this feed's
 * listener reads, or the fold feeds it again whenever the event that triggered it is delivered again, also when the
 * write is already stored. Replicas of one projection share its catch-up marker, and another replica's catch-up can
 * store a marker at or above an event this replica fed back and has not yet folded. Without either path, a projection
 * that runs on more than one replica can lose such an event, and ADR 179's "Fed-back events on the reactor stack"
 * lists when.
 * <p>
 * The {@code occurrent.subscription.catchup-then-live.*} properties do <strong>not</strong> reach this feed. Your
 * application declares this bean, so tune its catch-up by passing {@link CatchupThenLiveOptions} to the constructor.
 */
@NullMarked
public final class DomainEventFeed<E> {

    private final PositionOrderedReader reader;
    private final CloudEventConverter<E> converter;
    private final Function<E, String> eventId;
    private final @Nullable CheckpointStorage catchupMarker;
    private final CatchupThenLiveOptions options;
    private final DataFieldReader dataFieldReader;
    // The one projection registered on this feed, or null while it is free. Paired with the Filter it was
    // registered with, so the CloudEvent accept methods always read the two together.
    private final AtomicReference<@Nullable Registered<E>> feed = new AtomicReference<>();
    // Shared with the feed every registration builds, so a liveFeedReady() before or after register(..) counts for it
    private final LiveFeedFence liveFeedFence = new LiveFeedFence();

    public DomainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter,
                           Function<E, String> eventId, @Nullable CheckpointStorage catchupMarker) {
        this(reader, converter, eventId, catchupMarker, CatchupThenLiveOptions.defaults());
    }

    /**
     * As {@link #DomainEventFeed(PositionOrderedReader, CloudEventConverter, Function, CheckpointStorage)}, with
     * explicit handover {@code options} applied to every projection registered on this feed.
     */
    public DomainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter,
                           Function<E, String> eventId, @Nullable CheckpointStorage catchupMarker,
                           CatchupThenLiveOptions options) {
        this(reader, converter, eventId, catchupMarker, options, DataFieldReader.refusing());
    }

    /**
     * As {@link #DomainEventFeed(PositionOrderedReader, CloudEventConverter, Function, CheckpointStorage, CatchupThenLiveOptions)},
     * additionally answering a {@code data} payload condition on a registration's replay filter by reading it
     * through {@code dataFieldReader} instead of refusing it. Only {@link #acceptAndWaitCloudEvent(CloudEvent)} and
     * {@link #acceptOrDeferCloudEvent(CloudEvent)} consult this, since they are the entry points that evaluate a filter
     * live rather than only during the replay.
     */
    public DomainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter,
                           Function<E, String> eventId, @Nullable CheckpointStorage catchupMarker,
                           CatchupThenLiveOptions options, DataFieldReader dataFieldReader) {
        this.reader = Objects.requireNonNull(reader, "reader cannot be null");
        this.converter = Objects.requireNonNull(converter, "converter cannot be null");
        this.eventId = Objects.requireNonNull(eventId, "eventId cannot be null");
        this.catchupMarker = catchupMarker;
        this.options = Objects.requireNonNull(options, "options cannot be null");
        this.dataFieldReader = Objects.requireNonNull(dataFieldReader, DataFieldReader.class.getSimpleName() + " cannot be null");
    }

    public DomainEventFeed(PositionOrderedReader reader, CloudEventConverter<E> converter, Function<E, String> eventId) {
        this(reader, converter, eventId, null);
    }

    /**
     * Register the projection this feed drives, materializing into the blocking {@code repository} (folded on
     * {@code boundedElastic}).
     *
     * @throws IllegalArgumentException if a projection is already registered on this feed
     */
    public <S extends @Nullable Object, ID> void register(String id, Projection<S, E, ID> projection, ViewStateRepository<S, ID> repository) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(projection, "projection cannot be null");
        Objects.requireNonNull(repository, "repository cannot be null");
        // Derived once, here, and passed into the Filter-taking create(..) overload below rather than the
        // Projection-taking one, which would derive it again from the same converter and projection. Two
        // derivations can drift if the converter is not a pure function of its input, and even a pure one is the
        // "two copies that nothing compares" shape this class exists to avoid.
        Filter filter = ProjectionFilters.filterFor(converter, projection);
        BiFunction<EventMetadata, E, Mono<Void>> fold = Projections.reactiveUpdateWithMetadata(projection, repository, id);
        claim(id, filter, CatchupProjectionFeed.create(id, fold, filter, reader, converter, eventId, catchupMarker, options, liveFeedFence));
    }

    /**
     * Register the projection this feed drives, as an existing reactive {@code fold} (for example
     * {@code Projections.reactiveUpdate(materializedView)}) replaying stored events matching {@code replayFilter}. The
     * reactor analog of the blocking {@code register(id, MaterializedView, Filter)}.
     * <p>
     * {@code replayFilter} is also what {@link #acceptAndWaitCloudEvent(CloudEvent)} and
     * {@link #acceptOrDeferCloudEvent(CloudEvent)} match live events against, wrapped as an
     * {@link AgnosticSubscriptionFilter}. The one filter given here is the only one this feed ever holds, so the
     * replay and the live path can never disagree about which events are this projection's. This does not build that
     * matcher, or otherwise change which {@code replayFilter} this method accepts. The store still evaluates it during
     * the replay however it always has, including a {@code data} payload condition this feed has no
     * {@link DataFieldReader} for, since that evaluation has nothing to do with this feed's own
     * {@link DataFieldReader}. The two CloudEvent methods are what need one, and only refuse such a filter there, the
     * first time either is called, permanently, so a caller that never touches the live CloudEvent path keeps
     * registering exactly the filters it always could.
     *
     * @throws IllegalArgumentException if a projection is already registered on this feed
     */
    public void register(String id, Function<E, Mono<Void>> fold, Filter replayFilter) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(fold, "fold cannot be null");
        // A one-argument fold has no metadata channel, so the replay drops the metadata it decoded
        claim(id, replayFilter, CatchupProjectionFeed.create(id, (EventMetadata metadata, E event) -> fold.apply(event), replayFilter,
                reader, converter, eventId, catchupMarker, options, liveFeedFence));
    }

    /**
     * Register the projection this feed drives, as a metadata-aware reactive {@code fold}, the form that can key or
     * fold on the event's {@link EventMetadata}. The replay always supplies the metadata it decoded from the
     * CloudEvent, and the live path supplies whatever the source passed to {@link #acceptAndWait(EventMetadata, Object)}.
     * <p>
     * {@code replayFilter} is also what {@link #acceptAndWaitCloudEvent(CloudEvent)} and
     * {@link #acceptOrDeferCloudEvent(CloudEvent)} match live events against, for the reason
     * {@link #register(String, Function, Filter)} gives.
     *
     * @throws IllegalArgumentException if a projection is already registered on this feed
     */
    public void register(String id, BiFunction<EventMetadata, E, Mono<Void>> fold, Filter replayFilter) {
        Objects.requireNonNull(id, "id cannot be null");
        claim(id, replayFilter, CatchupProjectionFeed.create(id, fold, replayFilter, reader, converter, eventId, catchupMarker, options, liveFeedFence));
    }

    // The projection feed is built by the caller before this runs, so a registration that fails validation (an
    // unpositioned reader, say) leaves the feed free rather than permanently taken by a projection that never
    // existed.
    private void claim(String id, Filter replayFilter, CatchupProjectionFeed<E> registering) {
        if (!feed.compareAndSet(null, new Registered<>(registering, replayFilter))) {
            Registered<E> existing = feed.get();
            throw new IllegalArgumentException(SingleConsumerMessages.singleConsumerOnly(
                    "DomainEventFeed", "projection", existing == null ? "<unknown>" : existing.catchupFeed().id(), id));
        }
    }

    /**
     * Whether a projection is registered on this feed, so a listener can ask before it feeds one rather than finding
     * out from {@link #acceptAndWait(Object)}. The feed's answer to {@code RegisteringSubscribable.hasSubscriptions()} on the
     * push subscription model.
     */
    public boolean hasProjection() {
        return feed.get() != null;
    }

    /**
     * Records that whatever feeds this feed is in place, so every event published from now on reaches it. Occurrent
     * ships no reactor source, so the feeder you write yourself, such as a broker listener or an HTTP endpoint, calls
     * it once, as soon as it is ready to receive events. That feeder must also deliver again what was published while
     * the feed was down, as the {@link CatchupProjectionFeed} class javadoc explains. The call can come before or after
     * {@link #register}. Calling it again does nothing, until a catch-up has been let through to read the store.
     * <p>
     * {@link #catchUpAll()} and {@link #catchUp(String)} don't read the store until this call, so a feeder that
     * becomes ready after the catch-up was asked for, while it is still waiting, still gets every event the replay
     * doesn't read. A call after a catch-up was let through throws an {@link IllegalStateException}, as
     * {@link CatchupProjectionFeed#liveFeedReady()} describes, so make the call before the catch-up starts.
     * {@link #goLive(String)} doesn't wait for it.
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
     * Feed a live domain event to the registered projection. Called by a listener, the returned {@link Mono} completes
     * once the projection has folded it, and every event fed from its fold, so the listener can acknowledge after
     * processing. It errors when one of those fails or is refused. {@link CatchupProjectionFeed#acceptAndWait(Object)}
     * says which events count as fed from the fold. Before the projection goes live it completes only once the
     * catch-up has folded the event, and errors when it does not fold it, a stopped or failed catch-up say. Called from
     * inside the registered projection's fold or a callback this feed runs, it completes once the event is queued,
     * before the event is folded, so that completion is no point to acknowledge at, see
     * {@link CatchupProjectionFeed#acceptAndWait(Object)}.
     * <p>
     * The returned {@link Mono} fails with an {@link IllegalStateException} when no projection is registered. Refused
     * rather than completed empty, because the listener acknowledges on completion and the broker discards what it
     * acknowledges, so completing would lose the event. See ADR 104.
     */
    public Mono<Void> acceptAndWait(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        return registeredProjection().flatMap(registered -> registered.catchupFeed().acceptAndWait(event));
    }

    /**
     * Feed a live domain event to the registered projection together with the {@link EventMetadata} the source knows
     * about it, so a projection keyed on the stream id, version or position works on the live path and not only during
     * the catch-up replay. Use this when the broker message carries those values and your listener can read them.
     * Otherwise call {@link #acceptAndWait(Object)}, which folds with {@link EventMetadata#empty()}.
     * <p>
     * Fails with an {@link IllegalStateException} when no projection is registered, for the reason
     * {@link #acceptAndWait(Object)} gives.
     */
    public Mono<Void> acceptAndWait(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        return registeredProjection().flatMap(registered -> registered.catchupFeed().acceptAndWait(metadata, event));
    }

    /**
     * Feed a live domain event to the registered projection without waiting for its catch-up. The returned
     * {@link Mono} completes with {@link RoutingOutcome#DELIVERED} once the event is folded, and every event fed from
     * its fold, and with {@link RoutingOutcome#DEFERRED} right away while the projection is not live, without keeping
     * the event anywhere. It never waits for a replay, so it also completes with {@link RoutingOutcome#DEFERRED} when a
     * replay holds back an event fed from the fold, see {@link CatchupProjectionFeed#acceptOrDefer(Object)}.
     * Acknowledge the message on {@link RoutingOutcome#DELIVERED}. On {@link RoutingOutcome#DEFERRED}, have the broker
     * deliver it again, as {@link RoutingOutcome.Disposition#HOLD} describes. No {@link Filter} is applied, the same
     * as for {@link #acceptAndWait(Object)}.
     * <p>
     * Once the projection is live the returned {@link Mono} can error with an {@link IllegalStateException} when the
     * live events taken in and not yet folded, the one being folded included, reach
     * {@link CatchupThenLiveOptions#maxBufferedEvents()}. It also errors when the projection's catch-up has failed, and
     * when no projection is registered, for the reason {@link #acceptAndWait(Object)} gives. Do not acknowledge the
     * message on any of these errors, and have the broker deliver it again, as {@link RoutingOutcome.Disposition#HOLD}
     * describes. Called from inside the registered projection's fold or a callback this feed runs, it errors with an
     * {@link IllegalStateException} as well, since the event could only be queued by then, not folded.
     * {@link CatchupProjectionFeed#acceptOrDefer(Object)} has the details.
     */
    public Mono<RoutingOutcome> acceptOrDefer(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        return registeredProjection().flatMap(registered -> registered.catchupFeed().acceptOrDefer(event));
    }

    /**
     * As {@link #acceptOrDefer(Object)}, together with the {@link EventMetadata} the source knows about the event, for
     * the reason {@link #acceptAndWait(EventMetadata, Object)} gives. Completes and errors for the reasons
     * {@link #acceptOrDefer(Object)} gives.
     */
    public Mono<RoutingOutcome> acceptOrDefer(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        return registeredProjection().flatMap(registered -> registered.catchupFeed().acceptOrDefer(metadata, event));
    }

    /**
     * Feed a live event as a {@link CloudEvent}, the {@link CloudEvent} counterpart of
     * {@link #acceptAndWait(EventMetadata, Object)}. It matches {@code cloudEvent} against the {@link Filter}
     * {@link #register} was called with, and decodes only a match with this feed's {@link CloudEventConverter}, the
     * same way {@link #acceptOrDeferCloudEvent(CloudEvent)} does. For an event that does not match, the returned
     * {@link Mono} completes without the event being decoded or folded. A matching event is folded with the
     * {@link EventMetadata} from {@link EventMetadata#from(CloudEvent)}, and the returned {@link Mono} completes once
     * it is folded and errors when it is not, the way {@link #acceptAndWait(Object)} does, rather than completing with
     * {@link RoutingOutcome#DEFERRED}. A listener acknowledges the message once it completes, whether the event matched
     * or not, and has the broker deliver it again when it errors, as {@link RoutingOutcome.Disposition#HOLD} describes.
     * Called from inside the registered projection's fold or a callback this feed runs, it completes once a matching
     * event is queued, before the event is folded, so that completion is no point to acknowledge at, see
     * {@link CatchupProjectionFeed#acceptAndWait(Object)}.
     * <p>
     * Fails with an {@link IllegalStateException} when no projection is registered, for the reason
     * {@link #acceptAndWait(Object)} gives, and with {@link UnreadableLiveFilterException} for the reasons
     * {@link #acceptOrDeferCloudEvent(CloudEvent)} gives.
     */
    public Mono<Void> acceptAndWaitCloudEvent(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        return decodeIfMatching(cloudEvent, Mono.empty(),
                (catchupFeed, event) -> catchupFeed.acceptAndWait(EventMetadata.from(cloudEvent), event));
    }

    /**
     * Feed a live event as a {@link CloudEvent} rather than an already-decoded domain event. This matches it against
     * the {@link Filter} {@link #register} was called with, decodes it with this feed's {@link CloudEventConverter}
     * only if it matches, delivers it, and completes with which of the three {@link RoutingOutcome}s happened. Call
     * this from a broker listener that has a CloudEvent to rebuild rather than a domain event and an
     * {@link EventMetadata} already in hand. Acknowledge on {@link RoutingOutcome#DELIVERED}, once the returned
     * {@link Mono} completes, and on {@link RoutingOutcome#FILTERED}, where redelivering would loop forever against
     * this same registration, since the event is not this projection's under the {@link Filter} currently
     * registered. On {@link RoutingOutcome#DEFERRED}, never acknowledge it, and have the broker deliver it again, as
     * {@link RoutingOutcome.Disposition#HOLD} describes, which is safe arbitrarily many times. Named distinctly from
     * {@link #acceptOrDefer(Object)} rather than overloaded onto it, since a {@code DomainEventFeed<CloudEvent>} would
     * otherwise let the compiler silently pick between two overloads with different behavior for the same argument.
     * <p>
     * A non-matching event is never decoded, so a converter that only knows how to decode this projection's own
     * event types never sees one it was not built for. {@link EventMetadata} for a matched event comes from
     * {@link EventMetadata#from(CloudEvent)} on {@code cloudEvent} itself, the same way a replayed delivery's does.
     * <p>
     * This feed holds no filter of its own beyond the one {@link #register} was called with. The live match is
     * always evaluated against that same filter, so the replay and the live path can never disagree about which
     * events are this projection's. That matcher is built from the registered {@link Filter} the first time this
     * method is called rather than at {@link #register}, so a {@code data} payload condition this feed has no
     * {@link DataFieldReader} for is refused here instead of blocking {@link #register} for a caller that never
     * calls this method at all.
     * <p>
     * Whichever of the two this first call produces, a working matcher or the refusal below, is then cached and
     * reused for every call after that against the same registration, rather than rebuilt each time.
     * <p>
     * Completes with {@link RoutingOutcome#DEFERRED} rather than {@link RoutingOutcome#DELIVERED} for a matching
     * event that arrives while the registered projection is not live yet. That covers an event fed before
     * {@link #catchUpAll()}/{@link #catchUp(String)} or {@link #goLive(String)} has been called at all, one fed
     * while a replay is still running, and one fed after {@link #stopCatchUp()} interrupted a replay before the
     * projection went live. The
     * underlying {@code ReactiveHandover.acceptIfLive} refuses such an event outright rather than buffering it, so
     * the returned {@link Mono} completes with {@link RoutingOutcome#DEFERRED} right away, never waiting on a
     * replay or a drain that might resolve it only much later. A replay that starts while the event is being handed
     * over, or after it was queued and before its fold started, makes it complete with
     * {@link RoutingOutcome#DEFERRED} too, and the event is not kept. So does a replay that holds back an event fed
     * from the fold of a matching event that was already folded. Redelivering a {@link RoutingOutcome#DEFERRED} event
     * is always safe. The attempt that reported it either folded nothing or folded an event whose id this feed records
     * once the events fed from its fold are folded, so a redelivery after that completes with
     * {@link RoutingOutcome#DELIVERED} without folding it again. When an event fed from that fold fails to fold
     * instead, the feed starts failing and refuses the redelivery, as
     * {@link CatchupProjectionFeed#acceptAndWait(Object)} describes. Retrying is safe until it completes with
     * {@link RoutingOutcome#DELIVERED}, the same way a caller with nowhere else to
     * redeliver from, {@link #goLive(String)} exists precisely for a registration whose events are not in the local
     * store, gets the same outcome either way, since this feed has no way to know in advance which kind of
     * registration it is fielding an event for. That safety does not extend past a genuine
     * {@link RoutingOutcome#DELIVERED}: delivery is still at-least-once overall, so the fold itself must stay
     * idempotent, the de-dup cache {@link CatchupThenLiveOptions} bounds absorbs only the replay-to-live overlap
     * this handover already tracks, not an unbounded broker redelivery window. For a {@link #catchUpAll()}/
     * {@link #catchUp(String)} registration, an interrupted attempt writes no catch-up marker. A
     * {@link RoutingOutcome#DEFERRED} event after the marker a later catch-up reads, or any such event when it reads
     * none, comes back from the store even when the broker never delivers it again, and one at or below that marker
     * comes back only through the broker. That guarantee
     * does not extend to a {@link #goLive(String)} registration, which has no store replay behind it at all
     * (see {@link #goLive(String)}'s own javadoc). A {@link RoutingOutcome#DEFERRED} event there is only safe if
     * the caller's own source, the broker or listener feeding this method, actually redelivers it. Losing it there
     * is a caller-side loss, not this feed's.
     * <p>
     * Called from inside the registered projection's fold or a callback this feed runs, it errors with an
     * {@link IllegalStateException} for a matching event, see {@link CatchupProjectionFeed#acceptOrDefer(Object)}. Call
     * {@link #acceptAndWaitCloudEvent(CloudEvent)} from there instead.
     * <p>
     * Fails with an {@link IllegalStateException} when no projection is registered, for the reason
     * {@link #acceptAndWait(Object)} gives, rather than completing with {@link RoutingOutcome#NOT_DELIVERABLE}. This feed,
     * unlike a push subscription model, has no write path to protect, and ADR 104 already refuses here for
     * {@link #acceptAndWait(Object)} and {@link #acceptAndWait(EventMetadata, Object)}.
     * <p>
     * Fails with an {@link IllegalStateException} for a matching event when the projection's catch-up has failed, and,
     * once the projection is live, when the live events taken in and not yet folded, the one being folded included,
     * reach {@link CatchupThenLiveOptions#maxBufferedEvents()}, see
     * {@link CatchupProjectionFeed#acceptOrDefer(Object)}. Do not acknowledge the message then, and have the broker
     * deliver it again, as {@link RoutingOutcome.Disposition#HOLD} describes.
     * <p>
     * Fails with {@link UnreadableLiveFilterException} the first time this is called on a registration whose
     * {@link Filter} references a {@code data} field this feed's {@link DataFieldReader} cannot read, and again with
     * the exact same exception instance on every later call on that registration. This is a permanent configuration
     * error, not a transient one, a caller catching it must stop or park the registration rather than retry, and
     * must never acknowledge and redeliver the event that triggered it expecting a different answer. Register a new
     * {@code DomainEventFeed} with a {@link Filter} that does not reference the field, or with a
     * {@link DataFieldReader} that can read it.
     */
    public Mono<RoutingOutcome> acceptOrDeferCloudEvent(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        return decodeIfMatching(cloudEvent, Mono.just(RoutingOutcome.FILTERED),
                (catchupFeed, event) -> catchupFeed.acceptOrDefer(EventMetadata.from(cloudEvent), event));
    }

    // A non-matching event completes with filtered and is never decoded.
    private <R> Mono<R> decodeIfMatching(CloudEvent cloudEvent, Mono<R> filtered,
                                         BiFunction<CatchupProjectionFeed<E>, E, Mono<R>> matched) {
        return registeredProjection().flatMap(registered -> {
            LiveMatcher liveMatcher = liveMatcherFor(registered);
            if (liveMatcher.refusal() != null) {
                return Mono.error(liveMatcher.refusal());
            }
            if (!liveMatcher.matcher().test(cloudEvent)) {
                return filtered;
            }
            return matched.apply(registered.catchupFeed(), converter.toDomainEvent(cloudEvent));
        });
    }

    // The one place the "nothing registered" refusal is spelled, so every accept overload and catchUpAll cannot
    // drift apart on it. Deferred, so a projection registered between assembling the returned Mono and subscribing to
    // it is still found, which is the lateness catchUp(String) and goLive(String) already have.
    private Mono<Registered<E>> registeredProjection() {
        return Mono.defer(() -> {
            Registered<E> registered = feed.get();
            return registered == null
                    ? Mono.error(new IllegalStateException(SingleConsumerMessages.noConsumerRegistered("DomainEventFeed", "projection")))
                    : Mono.just(registered);
        });
    }

    // Builds the live matcher for a registration on the first CloudEvent accept call, then reuses it, whether that
    // build succeeded or refused. A benign race between two concurrent first calls can build it twice, but
    // matcherFor is pure for the same Filter and DataFieldReader, so the loser's copy, success or refusal, is just
    // discarded work: every caller ends up with the same winner, which is what makes a cached refusal always the
    // same exception instance rather than a fresh one built per call.
    private LiveMatcher liveMatcherFor(Registered<E> registered) {
        LiveMatcher cached = registered.liveMatcher.get();
        if (cached != null) {
            return cached;
        }
        LiveMatcher built;
        try {
            built = LiveMatcher.matched(SubscriptionFilterMatcher.matcherFor(AgnosticSubscriptionFilter.filter(registered.replayFilter), dataFieldReader));
        } catch (UnsupportedOperationException e) {
            String id = registered.catchupFeed().id();
            built = LiveMatcher.refused(new UnreadableLiveFilterException("The Filter registered for '" + id
                    + "' references a data field this feed's DataFieldReader cannot read, so its live CloudEvent "
                    + "match can never succeed. Register with a Filter that does not reference a data field, or "
                    + "build this feed with a DataFieldReader that can read it.", e));
        }
        registered.liveMatcher.compareAndSet(null, built);
        return registered.liveMatcher.get();
    }

    // The outcome of the first CloudEvent accept call for one registration, either a working matcher or the
    // permanent refusal every later call on that same registration replays instead of rebuilding.
    private static final class LiveMatcher {
        private final @Nullable Predicate<CloudEvent> matcher;
        private final @Nullable UnreadableLiveFilterException refusal;

        private LiveMatcher(@Nullable Predicate<CloudEvent> matcher, @Nullable UnreadableLiveFilterException refusal) {
            this.matcher = matcher;
            this.refusal = refusal;
        }

        private static LiveMatcher matched(Predicate<CloudEvent> matcher) {
            return new LiveMatcher(matcher, null);
        }

        private static LiveMatcher refused(UnreadableLiveFilterException refusal) {
            return new LiveMatcher(null, refusal);
        }

        private Predicate<CloudEvent> matcher() {
            return matcher;
        }

        private @Nullable UnreadableLiveFilterException refusal() {
            return refusal;
        }
    }

    // Pairs a registration with the Filter it was registered with, so the CloudEvent accept methods always match
    // against the one filter this feed was actually given. See the Filter-taking register(..) overloads' javadoc for why there
    // is only ever one filter here, and its own javadoc for why it is not turned into a matcher until then.
    // liveMatcher caches the outcome of that first build, one cache per registration since a new register() call
    // creates a new Registered with a fresh, empty cache.
    private static final class Registered<E> {
        private final CatchupProjectionFeed<E> catchupFeed;
        private final Filter replayFilter;
        private final AtomicReference<@Nullable LiveMatcher> liveMatcher = new AtomicReference<>();

        private Registered(CatchupProjectionFeed<E> catchupFeed, Filter replayFilter) {
            this.catchupFeed = catchupFeed;
            this.replayFilter = replayFilter;
        }

        private CatchupProjectionFeed<E> catchupFeed() {
            return catchupFeed;
        }
    }

    /**
     * Run the catch-up of the registered projection. The returned {@link Mono} completes once it has caught
     * up and gone live, and fails with an {@link IllegalStateException} when nothing is registered. It used to complete
     * empty in that case, which meant a feed nobody registered on caught up "successfully" and then silently fed
     * nothing.
     * <p>
     * An error on the returned {@link Mono} is terminal for this feed, so let it reach the caller and do not start the
     * application. The projection rejects every later event afterwards. Unlike a subscription model, the feed does not
     * drop it: the application asked for this projection, so running on without it is worse than not running. Fix the
     * cause and build a new feed. It also errors when an event fed by a replayed fold, {@code replayStarted()} or
     * {@code replayCompleted()} fails or is refused, as {@link CatchupProjectionFeed#catchUp()} describes, and once an
     * event fed from code the feed runs failed to fold, also after the feed failed for good.
     * <p>
     * A call the projection makes while this feed is calling it completes once the catch-up has been asked for,
     * without waiting for the replay. {@link CatchupProjectionFeed#catchUp()} says which calls those are, and what a
     * call for an event a replay delivers again leads to.
     * <p>
     * Named for when a feed could carry several projections. It carries one.
     */
    public Mono<Void> catchUpAll() {
        return registeredProjection().flatMap(registered -> registered.catchupFeed().catchUp());
    }

    /**
     * Stop a catch-up replay that is still in flight, so a shutting-down application does not leave one folding into
     * a store that is closing with it. The replay notices at its next event and unwinds without writing the catch-up
     * marker. The {@link Mono} {@link #acceptAndWait(Object)} returned for an event waiting on a replay that started
     * before the feed went live errors rather than completing when that replay notices the stop, so its listener does
     * not acknowledge the event. A replay with no event left
     * to hand to the projection does not notice it, see {@link CatchupProjectionFeed#stopCatchUp()}, and the feed goes
     * live and folds the event. One waiting on a replay started after {@link #goLive(String)} completes once the event
     * is folded, since the feed still applies the events that arrived while that replay ran.
     * <p>
     * A feed with no catch-up running that has not gone live stops too. The {@link Mono} {@link #acceptAndWait(Object)}
     * returned for an event fed before the stop, or after it and before the next catch-up or {@link #goLive(String)},
     * errors, and a catch-up started after the stop does not fold that event. When this method finds no catch-up
     * running and stops the feed, the error handling of each event still waiting runs on the calling thread, unless
     * the listener's own pipeline moves it. A catch-up counts as running from the subscription to the {@link Mono} that
     * {@link #catchUpAll()}, {@link #catchUp(String)} or {@link #goLive(String)} returned, not from the call, until the
     * feed goes live, its replay notices a stop, or it fails. A stop that comes during a catch-up whose {@link Mono}
     * then errors, for example because reading the catch-up marker threw, still errors the {@link Mono}
     * {@link #acceptAndWait(Object)} returned for each waiting event, unless another catch-up takes the feed live and applies
     * that event. That error handling runs where the last of the catch-ups running then ends, on the thread that
     * subscribed to the {@link Mono} that errored or on a thread that runs another catch-up.
     * <p>
     * Stopping is what a caller cannot do for itself. Backgrounding is not, since the returned {@link Mono} from
     * {@link #catchUpAll()} is the caller's to compose or not.
     */
    public void stopCatchUp() {
        Registered<E> registered = feed.get();
        if (registered != null) {
            registered.catchupFeed().stopCatchUp();
        }
    }

    /**
     * Run the catch-up of the single projection registered under {@code id}. Use this instead of
     * {@link #catchUpAll()} when a projection is registered well after the others on this feed already went live, so
     * that catching it up does not re-run the catch-up of a projection that already ran it.
     *
     * The lookup happens when the returned {@link Mono} is subscribed, so a projection registered between building
     * this {@link Mono} and subscribing to it is found. An id that matches nothing fails the {@link Mono} with an
     * {@link IllegalArgumentException} rather than throwing here. A call the projection makes while this feed is
     * calling it completes once the catch-up has been asked for, without waiting for the replay.
     * {@link CatchupProjectionFeed#catchUp()} says which calls those are, and what a call for an event a replay
     * delivers again leads to.
     *
     * @return A {@link Mono} that completes once that projection has caught up and gone live, or, for a call that
     *         projection makes while this feed is calling it, once the catch-up has been asked for.
     */
    public Mono<Void> catchUp(String id) {
        Objects.requireNonNull(id, "id cannot be null");
        return Mono.defer(() -> {
            Registered<E> registered = feed.get();
            if (registered == null || !registered.catchupFeed().id().equals(id)) {
                return Mono.error(new IllegalArgumentException("No projection with id '" + id + "' is registered on this feed."));
            }
            return registered.catchupFeed().catchUp();
        });
    }

    /**
     * Go live without a catch-up: skip the replay for the single projection registered under {@code id}.
     * Use this instead of {@link #catchUp(String)} when this feed's events are not in the local event store, so
     * there is nothing to replay. No catch-up marker is written.
     * <p>
     * The lookup happens when the returned {@link Mono} is subscribed, the same as {@link #catchUp(String)}. An id
     * that matches nothing fails the {@link Mono} with an {@link IllegalArgumentException} rather than throwing here.
     * <p>
     * A call while {@link #catchUp(String)} or {@link #catchUpAll()} is still replaying that projection completes only
     * once the replay has ended, so {@link #acceptOrDeferCloudEvent(CloudEvent)} completes with
     * {@link RoutingOutcome#DELIVERED} for a matching event after that, unless another replay has started since. When a
     * catch-up of that projection failed while it waited, the {@link Mono} errors with an {@link IllegalStateException}
     * whose cause is a catch-up failure recorded while it waited. A call the view makes while this feed is calling it,
     * from its fold or from a callback such as {@code replayStarted()}, completes without waiting for the replay, since
     * that replay cannot end before the call does.
     *
     * @return A {@link Mono} that completes once that projection is live.
     */
    public Mono<Void> goLive(String id) {
        Objects.requireNonNull(id, "id cannot be null");
        return Mono.defer(() -> {
            Registered<E> registered = feed.get();
            if (registered == null || !registered.catchupFeed().id().equals(id)) {
                return Mono.error(new IllegalArgumentException("No projection with id '" + id + "' is registered on this feed."));
            }
            return registered.catchupFeed().goLive();
        });
    }
}
