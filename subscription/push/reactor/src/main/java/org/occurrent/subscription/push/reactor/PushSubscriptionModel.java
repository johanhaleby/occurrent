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

package org.occurrent.subscription.push.reactor;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.Pushable;
import org.occurrent.subscription.api.reactor.RegisteringSubscribable;
import org.occurrent.subscription.api.reactor.Subscribable;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.internal.LiveFeedFence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The reactive counterpart of the blocking {@code PushSubscriptionModel}: a register-only reactive {@link Subscribable}
 * fed by an external push source rather than by an event-store change stream.
 * <p>
 * It exists so a projection can be driven from any transport that already forwards Occurrent cloud events. The
 * application registers handlers through the projection DSL. A source that can deliver the event again, such as a
 * RabbitMQ or Kafka listener, or an HTTP endpoint whose caller retries a failed request, hands each received event to
 * {@link #acceptOrDefer(CloudEvent)}. Only a listener on the blocking {@code InMemoryEventStore} should hand
 * its events to {@link #accept(Iterable)} instead, and wait for the {@link Mono} it returns, as described below.
 * Both route each event to the
 * handler if its {@link SubscriptionFilter} matches, and a handler error propagates through the returned {@link Mono}.
 * <p>
 * Feeding this model from an event store's write path, through {@link #accept(Iterable)}, is supported only for the
 * in-memory event store. Occurrent has no reactive in-memory event store, so that means a listener on the blocking
 * {@code InMemoryEventStore} that subscribes to the returned {@link Mono} and waits for it, such as
 * {@code events -> model.accept(events).block()}. The {@link Mono} does nothing until something subscribes, so
 * {@code new InMemoryEventStore(model::accept)} compiles but delivers nothing. The store calls that listener once it
 * has kept the events, one commit at a time in the order they were stored. A write that finds no other call running
 * makes the call on its own thread. A write made during another call returns at once, and the thread already calling
 * makes the call for it, so write only from threads that may block. On a Reactor non-blocking
 * thread, such as a WebFlux event loop, {@code block()} throws, and the write call fails although the store holds the
 * events. Occurrent ships no reactive {@code PositionOrderedReader} over the in-memory event store for a
 * {@link CatchupThenPushSubscriptionModel} in front to replay.
 * <p>
 * This model keeps no record of what it has delivered and holds nothing back, so an event it did not hand to the
 * handler when the event arrived, whatever the reason, is never handed over later. A crash before the handler has run
 * loses the event from the in-memory event store too, so after a crash the store never holds an event the subscription
 * missed. Without a crash the event stays in the store, where a later read of the store can still find it. With a
 * durable event store, such as MongoDB, the subscription never sees an event when the application crashes after the
 * write has committed but before the handler has run. Use a durable subscription there, or forward the events to a
 * broker whose listener calls {@link #acceptOrDefer(CloudEvent)}. The amendment to ADR 133 records why.
 * <p>
 * Fed from a broker, call {@link #acceptOrDefer(CloudEvent)} and acknowledge the message only when its
 * {@link Mono} completes with {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#FILTERED}. That method says
 * what each of the other outcomes asks for, {@link RoutingOutcome#REFUSED} being the one that means stop consuming.
 * <p>
 * <strong>One model feeds one subscription</strong>, and a second {@code subscribe} is refused. The acknowledgement is
 * what forces it: this model has exactly one per received event, so several handlers on it would share the decision to
 * acknowledge or redeliver. A handler that keeps failing would then hold up every handler behind it when the listener
 * redelivers, or lose the event for them when the listener acknowledges. Declare one model per projection or saga,
 * each fed by its own queue. See ADR 90.
 * <p>
 * Occurrent stays transport-neutral: this model has no dependency on any broker. The pushed events must carry the
 * Occurrent cloud-event extensions the handlers rely on (at minimum {@code streamid} and {@code streamversion}, add
 * {@code position} when a catch-up model reads them). The shared register-and-route machinery lives in
 * {@link RegisteringSubscribable}.
 */
@NullMarked
public class PushSubscriptionModel extends RegisteringSubscribable implements Pushable {

    private static final Logger log = LoggerFactory.getLogger(PushSubscriptionModel.class);

    private final PushObserver observer;
    // Precomputed once rather than compared on every accept(..). Identity against PushObserver.noop()'s singleton is
    // how "nobody is observing" is told from "an observer that happens to do nothing", so the match check this model
    // does purely for the observer's benefit is skipped for every existing caller that configured none.
    private final boolean observing;
    private final LiveFeedFence liveFeedFence = new LiveFeedFence();

    /**
     * Creates a model that refuses a subscription filter on a {@code data} payload field, which is what it has always
     * done.
     */
    public PushSubscriptionModel() {
        this(DataFieldReader.refusing(), PushObserver.noop());
    }

    /**
     * Creates a model that can answer a subscription filter on a {@code data} payload field by reading it through
     * {@code dataFieldReader}. Occurrent ships a Jackson-backed one in
     * {@code occurrent-common-inmemory-filter-matching-jackson}. Without one, such a filter is refused.
     */
    public PushSubscriptionModel(DataFieldReader dataFieldReader) {
        this(dataFieldReader, PushObserver.noop());
    }

    /**
     * Creates a model that both answers a subscription filter on a {@code data} payload field through
     * {@code dataFieldReader} and reports to {@code observer} what {@link #accept(CloudEvent)} decided for an
     * event it was asked to deliver, see {@link PushObserver} for the failures that skip that report altogether.
     * Pass {@link DataFieldReader#refusing()} to get the observer without also answering a payload filter.
     */
    public PushSubscriptionModel(DataFieldReader dataFieldReader, PushObserver observer) {
        super(Consumers.ONE, dataFieldReader);
        this.observer = Objects.requireNonNull(observer, PushObserver.class.getSimpleName() + " cannot be null");
        this.observing = observer != PushObserver.noop();
    }

    /**
     * Records that whatever feeds this model is in place, so every event published from now on reaches this model.
     * Occurrent ships no reactor source, so the feeder you write yourself, such as a broker listener or an HTTP
     * endpoint, calls it once, as soon as it is ready to receive events. Calling it again does nothing, until a
     * catch-up in front of this model has been let through to read the event store.
     * <p>
     * From then on every call throws an {@link IllegalStateException}, because an event stored after that read and
     * routed only to the feeder making the call would reach neither the catch-up nor the feeder. So every feeder of
     * this model makes its call before the catch-up starts. The exception's message says how to recover.
     * <p>
     * A {@link CatchupThenPushSubscriptionModel} in front of this model doesn't read the event store until this call
     * has been made, so an event that its replay doesn't read is one the feeder receives. The catch-up waits without
     * parking a thread. Until this call it logs a warning every 10 seconds that names this method, and a stop, a cancel
     * or a shutdown ends the wait without a replay. Meanwhile {@link #accept(CloudEvent)} buffers the events for that
     * catch-up, and {@link #acceptOrDefer(CloudEvent)} reports them {@link RoutingOutcome#DEFERRED}. Once the buffer
     * holds the {@code maxBufferedEvents} that catch-up was built with, 100,000 by default, the next event fails the
     * catch-up for good, and the {@link Mono} {@link #accept(CloudEvent)} returns errors for that event and every later
     * one the subscription would receive.
     */
    public final void liveFeedReady() {
        liveFeedFence.open();
    }

    /**
     * @return {@code true} once {@link #liveFeedReady()} has been called successfully. It stays {@code true}.
     */
    public final boolean isLiveFeedReady() {
        return liveFeedFence.isOpen();
    }

    // Package-private, so CatchupThenPushSubscriptionModel can wait for liveFeedReady() before it replays. Final, so
    // the fence a replay passes is the one liveFeedReady() opens
    final LiveFeedFence liveFeedFence() {
        return liveFeedFence;
    }

    /**
     * Feed a single event to the model, routing it to the registered handler if its filter matches.
     * <p>
     * <strong>An event fed before any subscription is registered is dropped, and the returned {@link Mono} completes
     * normally.</strong> A listener that acknowledges on completion therefore acknowledges an event nothing consumed,
     * so a broker listener calls {@link #acceptOrDefer(CloudEvent)} instead, which reports
     * {@link RoutingOutcome#UNAVAILABLE} for that event. This
     * method cannot refuse the event on your behalf, because this model is also fed from the in-memory event store's
     * write path, through {@link #accept(Iterable)}, which routes each event the same way, by a listener that waits
     * for the returned {@link Mono}. The store has already kept the event by then, so refusing
     * would only fail the write call, without protecting anything. See ADR 104, and the amendment to ADR 133 for why
     * the in-memory event store is the only write path this covers. A configured
     * {@link PushObserver} is told the event's {@link RoutingOutcome}, and that is where to get visibility into it
     * instead. It is not told at all when the filter or the matched action fails in a way this model does not
     * catch, which {@link PushObserver} names. Told about the event even when a subscription's filter itself throws
     * a {@link RuntimeException} or {@link AssertionError} while being evaluated (a supplied {@link DataFieldReader}
     * can), reported as {@link RoutingOutcome#NOT_DELIVERABLE}, before that exception propagates as it always has.
     * An undeclared checked exception or another {@link Error} from that filter bypasses the observer and
     * propagates directly, see {@link PushObserver}.
     *
     * @param cloudEvent The event received from the external source.
     * @return A {@link Mono} that does not complete before every handler the event reaches has completed. With a
     * {@link CatchupThenPushSubscriptionModel} in front, it also waits for the events that subscription's handler
     * wrote while handling the event, and errors when one of them fails or is refused, as that class describes. Called
     * from inside that handler, it does not wait for that handler's subscription to apply the event, only for the
     * event to be queued there. It still waits for every other subscription the event reaches.
     */
    public Mono<Void> accept(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        return acceptEvent(cloudEvent);
    }

    /**
     * Feed a single event from a broker, or from any other source that can deliver the event again when it is not
     * acknowledged. As {@link #accept(CloudEvent)}, except an event that would only buffer, a
     * {@link CatchupThenPushSubscriptionModel} in front still replaying, say, is refused instead of buffered. An event
     * queued just before a replay starts on an already live catch-up model is refused the same way. The replay takes
     * it out of the queue unless its handler has started on it, and the returned {@link Mono} completes with
     * {@link RoutingOutcome#DEFERRED} instead of waiting for the replay.
     * <p>
     * Act on the {@link RoutingOutcome#disposition()} of the outcome the returned {@link Mono} completes with.
     * Acknowledge the message on {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#FILTERED}, the two outcomes
     * for which {@link RoutingOutcome#mayAcknowledge()} is true.
     * <ul>
     *     <li>{@link RoutingOutcome#DELIVERED} once the registered handler has applied the event, and with a
     *     {@link CatchupThenPushSubscriptionModel} in front, the events its handler wrote while handling it, or once
     *     that model finds it had already applied it, from its replay or from an earlier delivery. With a
     *     {@link CatchupThenPushSubscriptionModel} in front, an event offered while an
     *     earlier delivery of the same event is still running waits behind that delivery.</li>
     *     <li>{@link RoutingOutcome#FILTERED} when the subscription's filter declined the event. Redelivering it to
     *     the same filter would only be declined again.</li>
     *     <li>{@link RoutingOutcome#DEFERRED} when a {@link CatchupThenPushSubscriptionModel} in front has not gone
     *     live, because its replay is still running, say, or starts a replay before its handler has started on the
     *     event, since this never waits for a replay. The handler never ran then. It is also reported after the
     *     handler ran, when a replay holds back an event the handler wrote while handling the event. That model adds
     *     this event's id and source to an in-memory set it keeps for that handover once the written events are
     *     applied, and skips a later delivery whose id and source are in the set. The set holds the last
     *     {@code dedupCacheSize} entries added and drops the oldest first, so a delivery after that many later events
     *     were added, after a restart, or to a new handover runs the handler again, and a handler with side effects
     *     has to tolerate that. Either way, have the broker deliver it again later, as
     *     {@link RoutingOutcome.Disposition#HOLD} describes.</li>
     *     <li>{@link RoutingOutcome#UNAVAILABLE} when no subscription is registered, this model is stopped, or the
     *     subscription is paused. Stopping a {@link CatchupThenPushSubscriptionModel} in front stops this model too,
     *     whether or not its replay had finished. Have the broker deliver it again later, as
     *     {@link RoutingOutcome.Disposition#HOLD} describes.</li>
     *     <li>{@link RoutingOutcome#REFUSED} when the subscription is failing or has failed, which a failed catch-up
     *     in front starts, and so does a failed event its handler wrote that nothing waits for, as
     *     {@link CatchupThenPushSubscriptionModel} describes. No redelivery gets past that, so stop consuming.</li>
     *     <li>{@link RoutingOutcome#NOT_DELIVERABLE} for any other refusal decided before the handler would run, a
     *     full live buffer in the catch-up in front, say. Apply the listener's failure policy. The catch-up in front
     *     also reports a refusal of an event its handler wrote while handling the event as
     *     {@link RoutingOutcome#NOT_DELIVERABLE}, or as {@link RoutingOutcome#REFUSED} when the subscription is
     *     failing, after the handler has run. A call from inside the
     *     handler of a {@link CatchupThenPushSubscriptionModel} in front is refused this way for that model's
     *     subscription, live or not, since the event could only be queued behind that handler, not applied.</li>
     * </ul>
     * <p>
     * The {@link Mono} errors instead of completing with an outcome only when the subscription's filter or the
     * handler failed, with that failure. With a {@link CatchupThenPushSubscriptionModel} in front, that includes the
     * handler failing on an event it wrote while handling the event. {@link #accept(CloudEvent)} still errors for a
     * failed catch-up or a full
     * live buffer.
     * <p>
     * Never call this from a write path. An event it refuses there is lost, since nothing delivers it again. The same
     * holds for a call from inside another subscription's handler, so act on the outcome the returned {@link Mono}
     * completes with there. Error on anything but {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#FILTERED},
     * say, so the outer handler fails instead of completing as if the event had been handled. Calling
     * {@link #accept(CloudEvent)} there instead is no safer, since its {@link Mono} also completes normally for an
     * event no running subscription takes, with nothing registered, this model stopped or the subscription paused.
     * A configured {@link PushObserver} is told the event's {@link RoutingOutcome} on the same terms as for
     * {@link #accept(CloudEvent)}.
     *
     * @param cloudEvent The event received from the broker, which the listener has delivered again when this refuses it.
     * @return A {@link Mono} that completes with the event's {@link RoutingOutcome}, which decides whether to
     * acknowledge the message.
     */
    public Mono<RoutingOutcome> acceptOrDefer(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        return Mono.defer(() -> {
            AtomicReference<@Nullable RoutingOutcome> reported = new AtomicReference<>();
            return routeRedeliverable(cloudEvent, (event, outcome) -> {
                reported.set(outcome);
                notifyObserver(event, outcome);
            }).then(Mono.defer(() -> reportedOutcome(cloudEvent, reported.get())));
        });
    }

    // Only reached when routing completed without an error
    private static Mono<RoutingOutcome> reportedOutcome(CloudEvent cloudEvent, @Nullable RoutingOutcome outcome) {
        if (outcome == null) {
            // A routing action that completes empty reports nothing, and nothing reported proves nothing was applied
            return Mono.error(new IllegalStateException("No routing outcome was reported for event with id '" + cloudEvent.getId() + "', so it cannot be acknowledged."));
        }
        return Mono.just(outcome);
    }

    /**
     * Feed a batch of events to the model, routing each in iteration order, sequentially.
     * <p>
     * Drops the batch when no subscription is registered, with the caveat {@link #accept(CloudEvent)} describes. The
     * batch stops at the first event whose routing errors, because its handler or its filter failed or a
     * {@link CatchupThenPushSubscriptionModel} in front refused it, and no later event is observed or routed. An
     * observer throwing stops nothing, apart from an {@link Error} other than an {@link AssertionError}, which
     * stops the batch the way a handler's would, see {@link PushObserver}.
     *
     * @param cloudEvents The events received from the external source.
     * @return A {@link Mono} that does not complete before every event has been routed.
     */
    public Mono<Void> accept(Iterable<CloudEvent> cloudEvents) {
        Objects.requireNonNull(cloudEvents, "cloudEvents cannot be null");
        return Flux.fromIterable(cloudEvents)
                .concatMap(this::acceptEvent)
                .then();
    }

    // Package-private pass-through, deliberately not named subscribeReportingDelivery. That name collides with the
    // protected final superclass method as an illegal override attempt across packages, even though this is not
    // really an override, just a same-named method with the same erasure. CatchupThenPushSubscriptionModel is
    // same-package but not a subclass, so it cannot reach the protected RegisteringSubscribable method directly.
    // Lets it register an action that reports whether an event genuinely landed, instead of the plain
    // Function<CloudEvent, Mono<Void>> subscribe(..) takes.
    Subscription subscribeCatchupThenPush(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, RegisteringSubscribable.RoutingAction action) {
        return super.subscribeReportingDelivery(subscriptionId, filter, startAt, action);
    }

    // Never call the overridable accept(CloudEvent) from here. This class is public and not final, and a subclass
    // overriding accept(CloudEvent) by delegating to accept(Iterable) for a single event would recurse indefinitely
    // if the batch pipeline called back into it. route(..) itself is already final, so before this observer feature
    // existed the batch path never touched an overridable method at all, and this helper keeps it that way.
    private Mono<Void> acceptEvent(CloudEvent cloudEvent) {
        if (!observing) {
            return route(cloudEvent);
        }
        return routeReportingMatch(cloudEvent, true, this::notifyObserver);
    }

    // Keeps a broken observer from masquerading as a handler failure. accept(...) erroring is what tells a broker
    // listener to redeliver (ADR 104), so an observer exception must never trigger that for an event that was, or
    // would have been, delivered normally. Any Exception is caught, checked ones included, since an observer
    // written in Kotlin can throw one without declaring it, and so is an AssertionError, because an observer used
    // as a test spy is likely to throw that. Another Error still propagates, since nothing here can keep running
    // after one.
    private void notifyObserver(CloudEvent cloudEvent, RoutingOutcome outcome) {
        try {
            observer.observe(cloudEvent, outcome);
        } catch (Exception | AssertionError e) {
            // Catching an Exception means catching an InterruptedException, so the interrupt is set again. Unlike
            // the blocking stack, this is not always the thread that called accept(..), and PushObserver's javadoc
            // says which report runs on which thread. Setting the flag beats swallowing it, but the caller may
            // never see it. Schedulers.boundedElastic() and Schedulers.parallel() are backed by a
            // ScheduledThreadPoolExecutor, whose runWorker clears a stray interrupt flag before each task, so at
            // least it cannot reach the unrelated work that worker runs next.
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("A PushObserver threw while observing an event pushed to {}. The observer failure did not affect routing.",
                    getClass().getSimpleName(), e);
        }
    }
}
