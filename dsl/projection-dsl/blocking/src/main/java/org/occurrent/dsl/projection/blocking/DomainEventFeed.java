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

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.projection.blocking.internal.DomainEventFeedFailures;
import org.occurrent.dsl.projection.internal.ProjectionFilters;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.SubscriptionFilterMatcher;
import org.occurrent.subscription.UnreadableLiveFilterException;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.occurrent.subscription.internal.SingleConsumerMessages;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * The domain-event twin of {@code PushSubscriptionModel}: a register-only sink the application owns and feeds with
 * <strong>domain events</strong>, giving one projection a catch-up and then a live feed. It lets an external source
 * (a RabbitMQ or Kafka listener with its own message converter) drive a projection without any CloudEvent conversion
 * on the live path, through {@link #acceptAndWait(Object)} and {@link #acceptOrDefer(Object)}.
 * {@link #acceptAndWaitCloudEvent(CloudEvent)} and {@link #acceptOrDeferCloudEvent(CloudEvent)} are the exception, for a
 * listener that has a {@link CloudEvent} to rebuild rather than an already-decoded domain event. The method name
 * decides whether a call waits until the event is folded or returns {@link RoutingOutcome#DEFERRED} while the
 * projection is not live, whichever kind of event the listener holds.
 * <p>
 * The application declares it as a bean with the domain-specific {@code eventId} function (the catch-up de-dup key)
 * plus the CloudEvent-layer collaborators (the store {@link PositionOrderedReader}, the {@link CloudEventConverter} used
 * only to decode replayed history, and an optional {@link CheckpointStorage} catch-up marker), registers a projection on
 * it (directly, or through {@code @Projection(source = PUSH)}), and feeds each received domain event to it from its
 * listener. The registration is a {@link CatchupProjectionFeed}, which owns the contract: the broker decides where the
 * live feed resumes, an event can arrive more than once so the fold has to be safe to repeat, and the buffer holding
 * live events during the replay has a fixed size.
 * <p>
 * A listener that can wait for a catch-up calls {@link #acceptAndWait(Object)} and acknowledges the message once it
 * returns. A long replay keeps it waiting, and {@link CatchupProjectionFeed#acceptAndWait(Object)} says what that
 * does to a Kafka consumer. A listener that should not wait for one calls {@link #acceptOrDefer(Object)} instead, and
 * acknowledges the message on {@link RoutingOutcome#DELIVERED}.
 * <p>
 * When {@link #acceptAndWait(Object)} throws, or {@link #acceptOrDefer(Object)} returns
 * {@link RoutingOutcome#DEFERRED}, the listener does not acknowledge the message and has the broker deliver it again,
 * as {@link RoutingOutcome.Disposition#HOLD} describes. Not acknowledging is not enough on its own.
 * <p>
 * <strong>One feed feeds one projection</strong>, and a second {@link #register} is refused. The acknowledgement is
 * what forces it: the listener has exactly one decision per received message, so several projections on one feed would
 * share it, and a projection that keeps failing would hold up every projection behind it. Declare one feed per
 * projection, each fed by its own queue. See ADR 90.
 * <p>
 * The {@code occurrent.subscription.catchup-then-live.*} properties do <strong>not</strong> reach this feed. Your
 * application declares this bean, so tune its catch-up by passing {@link CatchupThenLiveOptions} to the constructor.
 */
@NullMarked
public final class DomainEventFeed<E> {

    static {
        // The starter's PushCatchupStatus reads the failure through the internal package, so it is no public method
        DomainEventFeedFailures.readWith(DomainEventFeed::permanentFailure);
    }

    private final PositionOrderedReader reader;
    private final CloudEventConverter<E> converter;
    private final Function<E, String> eventId;
    private final @Nullable CheckpointStorage catchupMarker;
    private final CatchupThenLiveOptions options;
    private final DataFieldReader dataFieldReader;
    // The one projection registered on this feed, or null while it is free. Cleared by nothing today: a feed has no
    // unregister, so this is only ever set once in practice, but reading it is what names the collision. Paired with
    // the Filter it was registered with, so the CloudEvent accept methods always read the two together.
    private final AtomicReference<@Nullable Registered<E>> feed = new AtomicReference<>();
    private final LiveFeedFence liveFeedFence = new LiveFeedFence();

    /**
     * @param reader          The store read used to replay history during the projection's catch-up.
     * @param converter       Decodes replayed CloudEvents to domain events. {@link #acceptAndWait(Object)} and
     *                        {@link #acceptOrDefer(Object)} never use it on the live path, unlike
     *                        {@link #acceptAndWaitCloudEvent(CloudEvent)} and
     *                        {@link #acceptOrDeferCloudEvent(CloudEvent)}, which do.
     * @param eventId         Extracts a stable id from a domain event, the replay-to-live de-dup key.
     *                        Runs on the thread that feeds a live event, as the event arrives and outside the
     *                        feed's lock, and on the replay's thread for a replayed one, so it must be a pure
     *                        function of the event. A throw or a {@code null} for a live event refuses that event
     *                        alone, and the feed goes on taking every other one.
     * @param catchupMarker Records catch-up completion so a restart skips the replay, or {@code null}
     *                        to always catch up. The marker is stored under the projection's id alone, so
     *                        register a projection whose filter or logic changes under a new id. Under the old id
     *                        the stored marker skips the replay, and the changed projection never sees the history.
     *                        Any checkpoint stored under the id counts as the marker, so do not share an id with a
     *                        durable subscription that uses this storage.
     *                        Under a new id the subscription starts from the beginning of the history and repeats
     *                        everything its handler does, the records it writes, the commands it dispatches and the
     *                        messages it sends. Stop every instance on the old id before the first one on the new id
     *                        starts. Stopping them doesn't prevent the repeats. With more than one instance, what else
     *                        a new id needs depends on where each instance keeps what it builds and which broker queue
     *                        or consumer group it consumes, as
     *                        <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
     *                        upgrade guide</a> describes.
     */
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
     * additionally answering a {@code data} payload condition on the replay filter given to {@link #register} by
     * reading it through {@code dataFieldReader} instead of refusing it. Only {@link #acceptAndWaitCloudEvent(CloudEvent)}
     * and {@link #acceptOrDeferCloudEvent(CloudEvent)} consult this, since they are the entry points that evaluate the
     * filter live rather than only during the replay.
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
     * Register the projection this feed drives, materializing into {@code repository}.
     *
     * @throws IllegalArgumentException if a projection is already registered on this feed
     */
    public <S extends @Nullable Object, ID> void register(String id, Projection<S, E, ID> projection, ViewStateRepository<S, ID> repository) {
        Objects.requireNonNull(projection, "projection cannot be null");
        Objects.requireNonNull(repository, "repository cannot be null");
        MaterializedView<E> view = Projections.materializedView(projection, repository, id);
        Filter filter = ProjectionFilters.filterFor(converter, projection);
        register(id, view, filter);
    }

    /**
     * Register the projection this feed drives, as an existing {@link MaterializedView} replaying stored events
     * matching {@code replayFilter}.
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
    public void register(String id, MaterializedView<E> view, Filter replayFilter) {
        // Taken before the reader runs, so a register(..) the reader makes on this thread doesn't take it
        @Nullable Object registrationKey = CatchUpWanted.registrationKey();
        Objects.requireNonNull(id, "id cannot be null");
        // Built before the slot is claimed, so a registration that fails validation (an unpositioned reader, say)
        // leaves the feed free rather than permanently taken by a projection that never existed.
        CatchupProjectionFeed<E> registering = CatchupProjectionFeed.create(id, view, replayFilter, reader, converter, eventId, catchupMarker, options, liveFeedFence);
        if (!feed.compareAndSet(null, new Registered<>(registering, registrationKey, replayFilter))) {
            Registered<E> existing = feed.get();
            throw new IllegalArgumentException(SingleConsumerMessages.singleConsumerOnly(
                    "DomainEventFeed", "projection", existing == null ? "<unknown>" : existing.catchupFeed().id(), id));
        }
        if (registrationKey != null) {
            CatchUpWanted.countsStopsWith(registrationKey, registering.stopCounter());
            // After the slot is claimed, so only the registration made here is closed, at once when the key was
            // withdrawn while this ran
            registering.closesOnWithdrawalOf(registrationKey);
        }
    }

    /**
     * Records that whatever feeds this feed is in place, so every event published from now on reaches it.
     * {@code RabbitMqDomainEventSource} calls it once it has declared and bound its queue, and
     * {@code KafkaDomainEventSource} once it has subscribed to its topics. A feeder you write yourself, such as an HTTP
     * endpoint, calls it once, as soon as it is ready to receive events. It can come before or after
     * {@link #register}. Calling it again does nothing, until a catch-up has been let through to read the store.
     * <p>
     * {@link #catchUpAll()} and {@link #catchUp(String)} don't read the store until this call, so a source built after
     * the catch-up was asked for, while it is still waiting, still gets every event the replay doesn't read. A call
     * after a catch-up was let through throws an {@link IllegalStateException}, as
     * {@link CatchupProjectionFeed#liveFeedReady()} describes, so build every source before the catch-up starts. A
     * {@code KafkaDomainEventSource}
     * whose {@code auto.offset.reset} is set to {@code latest} or {@code by_duration:<duration>} is the exception,
     * since it skips the records published before its first poll, or before that duration back from it, as its
     * builder's javadoc says. {@link #goLive(String)} doesn't wait for it.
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
     * Whether a projection is registered on this feed, so a listener can ask before it feeds one rather than finding
     * out from {@link #acceptAndWait(Object)}. The feed's answer to {@code RegisteringSubscribable.hasSubscriptions()} on the
     * push subscription model.
     */
    public boolean hasProjection() {
        return feed.get() != null;
    }

    /**
     * Whether the registered projection can safely be fed a live event right now, so a listener can gate its own
     * consumption on more than just {@link #hasProjection()}. Delegates to the underlying catch-up-then-live
     * handover rather than tracking this separately, so it is {@code true} only once
     * {@link #catchUpAll()}/{@link #catchUp(String)} or {@link #goLive(String)} has actually reached live,
     * {@code false} while either is still replaying or delivering the events it held, and {@code false} forever
     * once either has thrown, since that failure is permanent and a later call reaching live does not clear it. It is
     * {@code false} for good too once the Spring Boot starter has withdrawn the registration it made, see
     * {@link #catchUpAll()}. A
     * live event fed through {@link #acceptOrDefer(Object)} or {@link #acceptOrDeferCloudEvent(CloudEvent)} while this
     * answers {@code false} is never buffered. It is refused outright, and
     * {@link #acceptOrDeferCloudEvent(CloudEvent)}'s own javadoc covers what it reports for that, and for a
     * permanently failed catch-up. {@code false} for an unregistered feed, the same as
     * {@link #hasProjection()} rather than the {@link IllegalStateException} {@link #acceptAndWait(Object)} throws, so a
     * listener can check both together before it has anything registered at all.
     */
    public boolean isReadyForLiveDelivery() {
        Registered<E> registered = feed.get();
        return registered != null && registered.catchupFeed().isReadyForLiveDelivery();
    }

    /**
     * Whether the registered projection's catch-up has permanently failed, so every later accept call on this
     * registration, {@link #acceptAndWait(Object)} and {@link #acceptOrDeferCloudEvent(CloudEvent)} alike, refuses
     * the event and will go on refusing.
     * {@code false} until a {@link #catchUpAll()}, {@link #catchUp(String)} or {@link #goLive(String)} attempt has
     * thrown a failure on a thread that was not interrupted, and never {@code false} again after that, since the
     * failure it records is never cleared. {@link CatchupProjectionFeed#catchUp()} says why an interrupted thread is
     * the exception.
     * <p>
     * Distinct from {@link #isReadyForLiveDelivery()}, which is also {@code false} while a replay that is going to
     * succeed is still running. A listener deciding whether to stop consuming for good needs to tell those two
     * apart, and because this only ever goes from {@code false} to {@code true} it is safe to read after catching
     * a refusal rather than at the moment the refusal was thrown.
     * <p>
     * A refusal that escaped a handler which reached into some other projection feed or subscription model leaves
     * this {@code false}, which is what lets a listener tell its own feed's permanent refusal from one that is not
     * its own. {@code false} for an unregistered feed, the same as {@link #isReadyForLiveDelivery()}, so a listener
     * can ask both together before it has anything registered at all.
     */
    public boolean refusesPermanently() {
        Registered<E> registered = feed.get();
        return registered != null && registered.catchupFeed().refusesPermanently();
    }

    // The failure refusesPermanently() answers true for, the one decided first, or null while it answers false. Read
    // through DomainEventFeedFailures, see the static initializer
    private static @Nullable Throwable permanentFailure(DomainEventFeed<?> domainEventFeed) {
        Registered<?> registered = domainEventFeed.feed.get();
        return registered == null ? null : registered.catchupFeed().permanentFailure();
    }

    /**
     * Feed a live domain event to the registered projection. Call this from a broker listener that can wait for the
     * catch-up, acknowledging the message only once it returns.
     * <p>
     * Once the projection is live the event is folded on the calling thread, and an exception from the projection
     * propagates. Before the projection goes live, and while a catch-up runs on a projection that already went live,
     * this waits until the drain after the replay has folded the event. When it comes while that drain runs, it waits
     * for the drain to take the projection live and then folds the event on the calling thread. It throws when the
     * event is not folded, a
     * catch-up stopped or failed before the projection went live, say. {@link CatchupProjectionFeed#acceptAndWait(Object)}
     * has the details, including what a long wait does to a Kafka consumer.
     *
     * @throws IllegalStateException if the event was not folded, for the reasons
     *                               {@link CatchupProjectionFeed#acceptAndWait(Object)} lists, or if no projection is
     *                               registered on this feed. The latter is refused rather than accepted,
     *                               because the listener acknowledges once this returns and the broker discards what
     *                               it acknowledges, so returning normally would lose the event. See ADR 104.
     */
    public void acceptAndWait(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        registeredProjection().catchupFeed().acceptAndWait(event);
    }

    /**
     * Feed a live domain event to the registered projection together with the {@link EventMetadata} the source knows
     * about it, so a projection keyed on the stream id, version or position works on the live path and not only during
     * the catch-up replay. Use this when the broker message carries those values and your listener can read them.
     * Otherwise call {@link #acceptAndWait(Object)}, which folds with no metadata.
     * <p>
     * Waits for the catch-up and throws when the event was not folded, for the reasons {@link #acceptAndWait(Object)} gives.
     *
     * @throws IllegalStateException if the event was not folded, or if no projection is registered on this feed, for
     *                               the reasons {@link #acceptAndWait(Object)} gives.
     */
    public void acceptAndWait(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        registeredProjection().catchupFeed().acceptAndWait(metadata, event);
    }

    /**
     * Feed a live domain event to the registered projection without waiting for its catch-up. Returns
     * {@link RoutingOutcome#DELIVERED} once the event is folded, and {@link RoutingOutcome#DEFERRED} while the
     * projection is not live, without keeping the event anywhere. Acknowledge the message on
     * {@link RoutingOutcome#DELIVERED}. On {@link RoutingOutcome#DEFERRED}, have the broker deliver it again, as
     * {@link RoutingOutcome.Disposition#HOLD} describes. {@link CatchupProjectionFeed#acceptOrDefer(Object)} has the
     * details. No {@link Filter} is applied, the same as for {@link #acceptAndWait(Object)}.
     *
     * @throws IllegalStateException if no projection is registered on this feed, for the reason
     *                               {@link #acceptAndWait(Object)} gives, or for the reasons
     *                               {@link CatchupProjectionFeed#acceptOrDefer(Object)} gives.
     */
    public RoutingOutcome acceptOrDefer(E event) {
        Objects.requireNonNull(event, "event cannot be null");
        return registeredProjection().catchupFeed().acceptOrDefer(event);
    }

    /**
     * As {@link #acceptOrDefer(Object)}, together with the {@link EventMetadata} the source knows about the event, for
     * the reason {@link #acceptAndWait(EventMetadata, Object)} gives.
     *
     * @throws IllegalStateException for the reasons {@link #acceptOrDefer(Object)} gives.
     */
    public RoutingOutcome acceptOrDefer(EventMetadata metadata, E event) {
        Objects.requireNonNull(metadata, "metadata cannot be null");
        Objects.requireNonNull(event, "event cannot be null");
        return registeredProjection().catchupFeed().acceptOrDefer(metadata, event);
    }

    /**
     * Feed a live event as a {@link CloudEvent} and return once it has been folded, the {@link CloudEvent} counterpart
     * of {@link #acceptAndWait(EventMetadata, Object)}. It matches {@code cloudEvent} against the {@link Filter}
     * {@link #register} was called with, and decodes only a match with this feed's {@link CloudEventConverter}, the
     * same way {@link #acceptOrDeferCloudEvent(CloudEvent)} does. An event that does not match returns without being
     * decoded or folded. A matching event is folded with the {@link EventMetadata} from
     * {@link EventMetadata#from(CloudEvent)}, and this call waits for the catch-up the way {@link #acceptAndWait(Object)}
     * does rather than returning {@link RoutingOutcome#DEFERRED}. Acknowledge the message once this returns normally,
     * whether the event matched or not.
     *
     * @throws IllegalStateException if the event was not folded, or if no projection is registered on this feed, for
     *                               the reasons {@link #acceptAndWait(Object)} gives. Once this registration's
     *                               catch-up has failed it throws {@code BlockingHandover.PreDispatchRefusalException},
     *                               the same refusal {@link #acceptOrDeferCloudEvent(CloudEvent)} throws, and every
     *                               later call throws it too.
     * @throws UnreadableLiveFilterException for the reasons {@link #acceptOrDeferCloudEvent(CloudEvent)} gives.
     * @throws RuntimeException whatever {@link CloudEventConverter#toDomainEvent(CloudEvent)} throws for a matching
     *                               event it cannot decode, uncaught.
     */
    public void acceptAndWaitCloudEvent(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        Registered<E> registered = registeredProjection();
        if (!matchesLive(registered, cloudEvent)) {
            return;
        }
        E event = converter.toDomainEvent(cloudEvent);
        registered.catchupFeed().acceptAndWait(EventMetadata.from(cloudEvent), event);
    }

    /**
     * Feed a live event as a {@link CloudEvent} rather than an already-decoded domain event. This matches it against
     * the {@link Filter} {@link #register} was called with, decodes it with this feed's {@link CloudEventConverter}
     * only if it matches, delivers it, and reports which {@link RoutingOutcome} happened. Call this from a broker
     * listener that has a CloudEvent to rebuild rather than a domain event and an {@link EventMetadata} already in
     * hand. Acknowledge on {@link RoutingOutcome#DELIVERED}, once this has returned normally, and on
     * {@link RoutingOutcome#FILTERED}, where redelivering would loop forever against this same registration, since
     * the event is not this projection's under the {@link Filter} currently registered. On
     * {@link RoutingOutcome#DEFERRED}, never acknowledge it, and have the broker deliver it again, as
     * {@link RoutingOutcome.Disposition#HOLD} describes, which is safe arbitrarily many times. Named distinctly from
     * {@link #acceptOrDefer(Object)} rather than overloaded onto it, since a {@code DomainEventFeed<CloudEvent>} would otherwise let the compiler silently pick between
     * two overloads with different behavior for the same argument.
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
     * Reports {@link RoutingOutcome#DEFERRED} rather than {@link RoutingOutcome#DELIVERED} for a matching event
     * that this call does not fold, whatever the reason, and never buffers it. One evaluation decides both the live
     * check and the accept together, under the same lock the underlying handover already holds for that decision, so
     * there is no window between "is it live" and "hand it over" for a concurrent {@link #goLive(String)} to land
     * in. That covers an event fed before {@link #catchUpAll()}/{@link #catchUp(String)} or
     * {@link #goLive(String)} has been called at all, one fed while a replay is still running or the catch-up
     * delivers the events it held, one fed after {@link #stopCatchUp()} interrupted a replay before the projection went live,
     * and one fed while another thread is still folding the same event. Redelivering a
     * {@link RoutingOutcome#DEFERRED} event is always safe. This feed's own de-dup key absorbs a repeat that
     * already landed, and a caller with nowhere else to redeliver from, {@link #goLive(String)} exists precisely
     * for a registration whose events are not in the local store, gets the same outcome either way, since this
     * feed has no way to know in advance which kind of registration it is fielding an event for.
     *
     * @throws IllegalStateException if no projection is registered on this feed, for the reason
     *                               {@link #acceptAndWait(Object)} gives. Refused rather than reported as
     *                               {@link RoutingOutcome#NOT_DELIVERABLE}, since this feed, unlike a push
     *                               subscription model, has no write path to protect and ADR 104 already refuses
     *                               here for {@link #acceptAndWait(Object)} and {@link #acceptAndWait(EventMetadata, Object)}.
     *                               Also thrown, unwrapped, as {@code BlockingHandover.PreDispatchRefusalException}
     *                               (an {@code IllegalStateException} subtype, in
     *                               {@code org.occurrent.subscription.api.blocking.internal}) once this
     *                               registration's catch-up-then-live handover has permanently failed. That
     *                               failure never clears, so every later call on the same registration throws the
     *                               same way.
     * @throws UnreadableLiveFilterException the first time this is called on a registration whose {@link Filter}
     *                               references a {@code data} field this feed's {@link DataFieldReader} cannot
     *                               read, and again with the exact same exception instance on every later call on
     *                               that registration. This is a permanent configuration error, not a transient
     *                               one, a caller catching it must stop or park the registration rather than
     *                               retry, and must never acknowledge and redeliver the event that triggered it
     *                               expecting a different answer. Register a new {@code DomainEventFeed} with a
     *                               {@link Filter} that does not reference the field, or with a
     *                               {@link DataFieldReader} that can read it.
     * @throws RuntimeException whatever {@link CloudEventConverter#toDomainEvent(CloudEvent)} throws for a matching
     *                               event it cannot decode, uncaught. Reachable for a filter no more selective than
     *                               the event type, {@link Filter#all()} in particular, against a source carrying
     *                               event types this feed's converter was never built to decode.
     */
    public RoutingOutcome acceptOrDeferCloudEvent(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        Registered<E> registered = registeredProjection();
        if (!matchesLive(registered, cloudEvent)) {
            return RoutingOutcome.FILTERED;
        }
        E event = converter.toDomainEvent(cloudEvent);
        return registered.catchupFeed().acceptOrDefer(EventMetadata.from(cloudEvent), event);
    }

    // Throws the registration's cached refusal rather than answering, since that refusal is permanent.
    private boolean matchesLive(Registered<E> registered, CloudEvent cloudEvent) {
        LiveMatcher liveMatcher = liveMatcherFor(registered);
        if (liveMatcher.refusal() != null) {
            throw liveMatcher.refusal();
        }
        return liveMatcher.matcher().test(cloudEvent);
    }

    // The one place the "nothing registered" refusal is spelled, so every accept overload and catchUpAll cannot
    // drift apart on it.
    private Registered<E> registeredProjection() {
        Registered<E> registered = feed.get();
        if (registered == null) {
            throw new IllegalStateException(SingleConsumerMessages.noConsumerRegistered("DomainEventFeed", "projection"));
        }
        return registered;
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
    // against the one filter this feed was actually given. See the register(String, MaterializedView, Filter) javadoc for why
    // there is only ever one filter here, and its own javadoc for why it is not turned into a matcher until then.
    // liveMatcher caches the outcome of that first build, one cache per registration since a new register() call
    // creates a new Registered with a fresh, empty cache.
    // key is the one the register(..) call that made this registration took, which a catch-up and a go-live name to
    // CatchUpWanted, null for a registration nothing withdraws
    private static final class Registered<E> {
        private final CatchupProjectionFeed<E> catchupFeed;
        private final @Nullable Object key;
        private final Filter replayFilter;
        private final AtomicReference<@Nullable LiveMatcher> liveMatcher = new AtomicReference<>();

        private Registered(CatchupProjectionFeed<E> catchupFeed, @Nullable Object key, Filter replayFilter) {
            this.catchupFeed = catchupFeed;
            this.key = key;
            this.replayFilter = replayFilter;
        }

        private CatchupProjectionFeed<E> catchupFeed() {
            return catchupFeed;
        }

        private void catchUp() {
            catchupFeed.catchUp(this::stillWanted, stopsCountedEarlier());
        }

        // Stopped the way a catch-up is, whoever made the registration, so a stop ends a call that waits behind another
        // replay or drain, and one made after a caller accepted the go-live on another thread
        private void goLive() {
            catchupFeed.goLive(this::stillWanted, stopsCountedEarlier());
        }

        private @Nullable Long stopsCountedEarlier() {
            return key == null ? null : CatchUpWanted.stopsCountedEarlier(key);
        }

        // False once the Spring Boot starter has withdrawn the registration it made, see CatchUpWanted
        private boolean stillWanted() {
            return key == null || CatchUpWanted.stillWanted(key);
        }
    }

    /**
     * Run the one-time catch-up of the registered projection (replay history, then go live). Call once, after the
     * projection is registered and the live feed is wired.
     * <p>
     * It doesn't read the store until {@link #liveFeedReady()} has been called, and until then waits on the calling
     * thread and logs a warning every 10 seconds that names that method. A {@link #stopCatchUp()} made while it waits
     * ends the wait without a replay or a marker, even when {@link #liveFeedReady()} is called right after the stop,
     * unless the projection's code asked for this replay after the stop. A call on another thread that waits for this
     * catch-up to end doesn't keep this catch-up waiting.
     * A failure the feed records while it waits ends the wait too, and the call throws it. A call made from code any
     * feed is running, the projection's fold say, returns without waiting, and the catch-up it asks for waits instead,
     * where {@link CatchupProjectionFeed#catchUp()} says it runs. When the thread is interrupted while it waits, or is
     * already interrupted when the wait starts, it throws an {@link IllegalStateException} with the
     * {@link InterruptedException} as its cause, replays nothing, records no
     * failure and leaves the thread interrupted, so a later call replays the history. A call interrupted while it waits
     * for a catch-up already running throws an {@link IllegalStateException} too and leaves the thread interrupted,
     * unless {@link #stopCatchUp()} was called after it was made, and then it returns.
     * <p>
     * When the Spring Boot starter that registered a {@code @Projection} on this feed closes its context, it withdraws
     * that registration, and a call made after that returns at once without a replay or a marker, whoever makes it and
     * on whatever thread, the projection's own fold included. A projection you registered yourself is never withdrawn,
     * also when it is the same view the starter tried to register. The starter doesn't wait for a call made before the
     * withdrawal unless the starter made it, so stop one of your own with {@link #stopCatchUp()}. Once the withdrawal
     * has returned, the feed applies no further event to that projection, live, replayed or held, and
     * {@link #isReadyForLiveDelivery()} answers {@code false}. An event the projection is applying when the withdrawal
     * comes still finishes, and the withdrawal doesn't wait for it. So does the flush of a catch-up that has made its
     * last {@code keepReplaying()} call and has not called {@code replayCompleted()} yet. An event offered while
     * {@code register(..)} is still running, before the feed is tied to the registration, is still applied. An
     * {@link #acceptAndWait(Object)} that waits when
     * the withdrawal comes returns if a finished replay already applied its event, and throws an
     * {@link IllegalStateException} otherwise, so the broker delivers it again.
     * <p>
     * A failure here is terminal for this feed, so let it reach the caller and do not start the application. The
     * projection rejects every later event afterwards. Unlike a subscription model, the feed does not drop it: the
     * application asked for this projection, so running on without it is worse than not running. Fix the cause and
     * build a new feed. The exception is a failure on an interrupted thread, which reaches the caller too but is not
     * recorded, so the projection does not reject later events for it and a later call replays the history.
     * <p>
     * A call made from code any feed is running, this feed or another, returns once the catch-up has been asked for,
     * without reading the marker or waiting. The catch-up runs later, and {@link #isReadyForLiveDelivery()} answers
     * whether the projection has gone live. A {@link #stopCatchUp()} called after the call and before the replay
     * starts, or before the projection goes live when there is nothing to replay, ends that catch-up without replaying
     * or writing a marker.
     * {@link CatchupProjectionFeed#catchUp()} says which calls those are, where the catch-up runs, and what a call for
     * an event a replay delivers again leads to.
     * <p>
     * Named for when a feed could carry several projections. It carries one, so this and {@link #catchUp(String)} do
     * the same thing whenever the id matches.
     *
     * @throws IllegalStateException if no projection is registered on this feed. It used to be a no-op, which meant a
     *                               feed nobody registered on caught up "successfully" and then silently fed nothing.
     */
    public void catchUpAll() {
        registeredProjection().catchUp();
    }

    /**
     * Run the one-time catch-up of the projection registered under {@code id}. Use this over {@link #catchUpAll()}
     * when the caller knows which projection it means and wants a mismatch to fail rather than pass silently. It waits
     * for {@link #liveFeedReady()} as {@link #catchUpAll()} does, and a stop, a failure or an interrupt ends that wait
     * the same way. Once the Spring Boot starter has withdrawn the registration it made on this feed, it returns at once
     * as {@link #catchUpAll()} does.
     * <p>
     * A call made from code any feed is running, this feed or another, returns once the catch-up has been asked for,
     * without reading the marker or waiting. The catch-up runs later, and {@link #isReadyForLiveDelivery()} answers
     * whether the projection has gone live. A {@link #stopCatchUp()} called after the call and before the replay
     * starts, or before the projection goes live when there is nothing to replay, ends that catch-up without replaying
     * or writing a marker.
     * {@link CatchupProjectionFeed#catchUp()} says which calls those are, where the catch-up runs, and what a call for
     * an event a replay delivers again leads to.
     *
     * @throws IllegalArgumentException if no projection with that id is registered on this feed
     */
    public void catchUp(String id) {
        Objects.requireNonNull(id, "id cannot be null");
        Registered<E> registered = feed.get();
        if (registered == null || !registered.catchupFeed().id().equals(id)) {
            throw new IllegalArgumentException("No projection with id '" + id + "' is registered on this feed.");
        }
        registered.catchUp();
    }

    /**
     * Go live without a catch-up: skip straight past the one-time replay for the projection registered under
     * {@code id}, draining whatever live events it already buffered. Use this over {@link #catchUp(String)} when this
     * feed's events are not in the local event store, so there is nothing to replay. No completion marker is written,
     * so a later {@link #catchUp(String)} on the same projection still replays the full history. With nothing
     * replayed, the projection gets only what its feeder hands over, so with a RabbitMQ source built after this call,
     * an event published before the source bound its queue never reaches the projection.
     * <p>
     * A call while {@link #catchUp(String)} or {@link #catchUpAll()} is still replaying that projection, or while this
     * feed delivers the events it held or writes its marker, returns only once that catch-up has ended and the
     * projection is live, so {@link #acceptOrDeferCloudEvent(CloudEvent)} returns {@link RoutingOutcome#DELIVERED} for
     * a matching event after that, unless another replay has started since. Don't make the call while holding a lock
     * that the projection takes, since the call waits for this feed to apply an event to the
     * projection, and applying it waits for that lock. When a catch-up of that projection failed
     * while it waited, this throws an {@link IllegalStateException} whose cause is a catch-up failure recorded while it
     * waited. An interrupt ends the wait early and stays on the thread. During a replay, a call the view hands to
     * another thread waits for that replay, which cannot end while the view waits for the call.
     * <p>
     * A {@link #stopCatchUp()} called after the call and before the projection goes live ends the call, also while it
     * waits for another catch-up or delivers the events this feed held, and the call doesn't take the projection live.
     * The events it had not delivered are handled as {@link CatchupProjectionFeed#stopCatchUp()} describes for a feed
     * that had not gone live.
     * <p>
     * A call made from code any feed is running, this feed or another, returns at once, and the projection goes live
     * later. So {@link #acceptOrDeferCloudEvent(CloudEvent)} can still return
     * {@link RoutingOutcome#DEFERRED} right after it, and {@link #isReadyForLiveDelivery()} answers whether it has gone
     * live. A {@link #stopCatchUp()} called after the call and before the projection goes live keeps the call from
     * taking it live. {@link CatchupProjectionFeed#goLive()} has the details.
     * <p>
     * When the Spring Boot starter closes the context that registered a {@code @Projection} on this feed, it withdraws
     * that registration, and a call made after that returns at once without delivering anything, the way
     * {@link #catchUpAll()} does. A projection you registered yourself is never withdrawn.
     *
     * @throws IllegalArgumentException if no projection with that id is registered on this feed
     */
    public void goLive(String id) {
        Objects.requireNonNull(id, "id cannot be null");
        Registered<E> registered = feed.get();
        if (registered == null || !registered.catchupFeed().id().equals(id)) {
            throw new IllegalArgumentException("No projection with id '" + id + "' is registered on this feed.");
        }
        registered.goLive();
    }

    /**
     * Stop a catch-up replay that is still in flight, so a shutting-down application does not leave one folding into
     * a store that is closing with it. A stop during replay writes no marker. After {@code replayCompleted()}
     * returns, a stopped drain still writes the marker if configured, so the next start skips the history the
     * view may have committed. See {@link CatchupProjectionFeed#stopCatchUp()}.
     * <p>
     * An {@link #acceptAndWait(Object)} waiting on a
     * replay that started before the feed went live throws rather than returning, so its listener does not
     * acknowledge the event, and so does one waiting on a catch-up that has not started yet. One waiting on a replay
     * started after {@link #goLive(String)} returns normally, since the feed still applies the events that arrived
     * while that replay ran. A catch-up still waiting for {@link #liveFeedReady()} stops waiting and replays nothing,
     * even when {@link #liveFeedReady()} is called right after this.
     * <p>
     * Stopping is what a caller cannot do for itself. Backgrounding is not, since a caller that wants the replay off
     * its own thread can run {@link #catchUpAll()} on a thread it owns, which is what the Spring starter does for
     * {@code startupMode = BACKGROUND}.
     */
    public void stopCatchUp() {
        Registered<E> registered = feed.get();
        if (registered != null) {
            registered.catchupFeed().stopCatchUp();
        }
    }
}
