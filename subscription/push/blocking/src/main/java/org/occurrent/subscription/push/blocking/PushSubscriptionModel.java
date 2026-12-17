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
import org.occurrent.eventstore.api.blocking.internal.CommitNotification;
import org.occurrent.eventstore.api.blocking.internal.PairableEventStore;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.Pushable;
import org.occurrent.subscription.api.blocking.RegisteringSubscribable;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * A register-only {@link Subscribable} fed by an external push source rather than by an event-store change stream.
 * <p>
 * It exists so a projection can be driven from any transport that already forwards Occurrent cloud events. The
 * application registers handlers with
 * {@link #subscribe(String, SubscriptionFilter, org.occurrent.subscription.StartAt, Consumer) subscribe} (directly, or
 * through the projection DSL). A source that can deliver the event again, such as a RabbitMQ or Kafka listener, or an
 * HTTP endpoint whose caller retries a failed request, hands each received event to
 * {@link #acceptOrDefer(CloudEvent)}. Only the listener of an {@code InMemoryEventStore} should hand its
 * events to {@link #accept(Iterable)} instead. Both route each event to the
 * handler if its {@link SubscriptionFilter} matches, on the calling thread. A handler exception propagates to the
 * caller.
 * <p>
 * Feeding this model from an event store's write path, through {@link #accept(Iterable)}, is supported only for the
 * in-memory event store. This model keeps no record of what it has delivered and holds nothing back, so an event it
 * did not hand to the handler when the event arrived, whatever the reason, is never handed over later. A crash before
 * the handler has run loses the event from the in-memory event store too, so after a crash the store never holds an
 * event the subscription missed. Without a crash the event stays in the store, where a catch-up replay that runs later
 * can still read it. With a durable event store, such as MongoDB, the subscription never sees an
 * event when the application crashes after the write has committed but before the handler has run. Use a durable
 * subscription there, or forward the events to a broker whose listener calls {@link #acceptOrDefer(CloudEvent)}.
 * The amendment to ADR 133 records why.
 * <p>
 * Fed from a broker, call {@link #acceptOrDefer(CloudEvent)} and acknowledge the message only when the
 * {@link RoutingOutcome} it returns is {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#FILTERED}.
 * <p>
 * <strong>One model feeds one subscription</strong>, and a second {@code subscribe} is refused. The acknowledgement is
 * what forces it: this model has exactly one per received event, so several handlers on it would share the decision to
 * acknowledge or redeliver. A handler that keeps failing would then hold up every handler behind it when the listener
 * redelivers, or lose the event for them when the listener acknowledges. Declare one model per projection or saga,
 * each fed by its own queue. See ADR 90.
 * <p>
 * Occurrent stays transport-neutral: this model has no dependency on any broker. The pushed events must carry the
 * Occurrent cloud-event extensions the handlers rely on (at minimum {@code streamid} and {@code streamversion}, add
 * {@code position} when a catch-up model reads them). Forward the stored cloud event as CloudEvents JSON and
 * reconstruct it on the listener side.
 * <p>
 * A {@link CatchupThenPushSubscriptionModel} built on the {@code InMemoryEventStore} whose listener calls
 * {@link #accept(Iterable)} pairs with this model. Its subscription then reads the store itself, and {@link #accept(CloudEvent)},
 * {@link #acceptOrDefer(CloudEvent)} and an {@link #accept(Iterable)} of anything but that store's events throw an
 * {@link IllegalStateException} while it is registered, as that class describes.
 * <p>
 * Like {@code SynchronousSubscriptionModel}, it has no start position, checkpoint, catch-up, or replay. It only
 * ever reacts to events fed to it here and now. It is a full {@link org.occurrent.subscription.api.blocking.SubscriptionModel}, so stopping it, or pausing
 * a subscription, drops rather than defers events that arrive in the meantime (ADR 85). {@link #accept(CloudEvent)}
 * returns normally either way, so a listener that acknowledges on its return acknowledges those events too, and
 * stopping this model while the push feed keeps running loses them for good. A subscription made on this model
 * directly gets only what its feeder hands over, so with a RabbitMQ source built after the subscription, an event
 * published before the source bound its queue never reaches the subscription. For catch-up from the event store
 * before attaching the push feed, wrap it in the replay-then-push catch-up model. The shared register-and-route
 * machinery lives in {@link RegisteringSubscribable}.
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

    private static final String SECOND_STORE_ON_PAIRED_FEED = "This push feed is paired with the InMemoryEventStore that announced itself to it first, "
            + "so it refuses the events of another store. Give each InMemoryEventStore a push feed of its own.";
    private static final String MANUAL_INGRESS_ON_PAIRED_FEED = "The catch-up subscription on this push feed reads its events from the "
            + "InMemoryEventStore it is paired with, so it refuses events fed to it any other way. Feed it only through that store's listener, "
            + "or build the CatchupThenPushSubscriptionModel on a PositionOrderedReader that is not that store to feed it yourself.";

    // Guards the pairing, see acceptCommitNotification
    private final Object pairing = new Object();
    // The store whose announcement reached this feed first. Set once and never cleared
    private volatile @Nullable PairableEventStore pairedStore;
    // Wakes the cursor reader of the paired catch-up subscription while one is registered
    private volatile @Nullable Runnable pairedReaderWake;
    // The paired store's event this thread is routing, cleared while the observer is told. A paired subscription
    // refuses any other event routed to it
    private final ThreadLocal<@Nullable CloudEvent> routingPairedCommit = new ThreadLocal<>();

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
     * {@code RabbitMqCloudEventSource} calls it once it has declared and bound its queue, and
     * {@code KafkaCloudEventSource} once it has subscribed to its topics. A feeder you write yourself, such as an
     * HTTP endpoint or an {@code InMemoryEventStore} listener, calls it once, as soon as it is ready to receive events.
     * Calling it again does nothing, until a catch-up in front of this model has been let through to read the event
     * store.
     * <p>
     * From then on every call throws an {@link IllegalStateException}, because an event stored after that read and
     * routed only to the feeder making the call would reach neither the catch-up nor the feeder. So every feeder of
     * this model, every source built on it included, makes its call before the catch-up starts. The shipped sources
     * make it as the last step of their {@code build()}, which then throws with the source's name in front of the
     * message. The exception's message says how to recover.
     * <p>
     * A {@link CatchupThenPushSubscriptionModel} in front of this model doesn't read the event store until this call
     * has been made, so an event that its replay doesn't read is one the feeder receives. A
     * {@code KafkaCloudEventSource} whose {@code auto.offset.reset} is set to {@code latest} or
     * {@code by_duration:<duration>} is the exception, since it skips the records published before its first poll, or
     * before that duration back from it. Until this call the catch-up logs a warning
     * every 10 seconds that names this method, and a stop, a cancel or a shutdown ends the wait without a replay.
     * Meanwhile {@link #accept(CloudEvent)} buffers the events for that catch-up. Once the buffer holds the
     * {@code maxBufferedEvents} that catch-up was built with, 100,000 by default, the next event fails the catch-up for
     * good, and {@link #accept(CloudEvent)} throws for that event and every later one the subscription would receive.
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
     * Feed a single event to the model, routing it to the registered handler if its filter matches, on the calling
     * thread.
     * <p>
     * <strong>An event fed before any subscription is registered is dropped, and this returns normally.</strong> A
     * listener that acknowledges once this returns therefore acknowledges an event nothing consumed. A broker
     * listener calls {@link #acceptOrDefer(CloudEvent)} instead and acknowledges on the outcome it returns.
     * This method cannot refuse the event on your behalf, because this model is also fed from the in-memory event
     * store's write path, through {@link #accept(Iterable)} as an {@code InMemoryEventStore} listener, which routes
     * each event the same way. The store has already kept the event by then, so refusing
     * would only make the write call throw, without protecting anything. See ADR 104, and the amendment to ADR 133
     * for why the in-memory event store is the only write path this covers. A configured {@link PushObserver} is told
     * the event's {@link RoutingOutcome}, and that is where to get
     * visibility into it instead. It is not told at all when the filter or the matched action fails in a way this
     * model does not catch, which {@link PushObserver} names. Told about the event even when a
     * subscription's filter itself throws a {@link RuntimeException} or {@link AssertionError} while being evaluated
     * (a supplied {@link DataFieldReader} can), reported as {@link RoutingOutcome#NOT_DELIVERABLE}, before that
     * exception propagates as it always has. An undeclared checked exception or another {@link Error} from that
     * filter bypasses the observer and propagates directly, see {@link PushObserver}.
     *
     * @param cloudEvent The event received from the external source.
     */
    @Override
    public void accept(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        refuseIfPaired();
        acceptEvent(cloudEvent);
    }

    /**
     * As {@link #accept(CloudEvent)}, except an event that would only buffer, a catch-up-then-live subscription
     * still replaying, say, is refused instead: reported {@link RoutingOutcome#DEFERRED} rather than buffered, and
     * never delivered by this call. Call this instead of {@link #accept(CloudEvent)} from a broker listener that
     * can redeliver the same event later, never from a write path that cannot, since a write-path event this call
     * refuses is lost rather than protected, which is why {@link #accept(CloudEvent)} buffers such an event instead,
     * or waits while the catch-up delivers what it buffered, unless the buffer is full or the catch-up has been
     * stopped. The
     * same holds for a call from inside another subscription's handler, so act on the returned outcome there. Throw on
     * anything but {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#FILTERED}, say, so the outer handler
     * fails instead of returning as if the event had been handled. Calling {@link #accept(CloudEvent)} there instead
     * is no safer, since it also returns normally for an event no running subscription takes, with nothing
     * registered, this model stopped or the subscription paused.
     * <p>
     * Act on the {@link RoutingOutcome#disposition()} of what this returns. It returns {@link RoutingOutcome#DELIVERED}
     * once the handler has run, or once a {@code CatchupThenPushSubscriptionModel} in front finds it had already
     * applied the event, from its replay or from an earlier delivery. It returns {@link RoutingOutcome#FILTERED} when
     * the subscription's filter declines the event. Those two are the outcomes for which
     * {@link RoutingOutcome#mayAcknowledge()} is true. It returns
     * {@link RoutingOutcome#UNAVAILABLE} when no subscription is registered, this model is stopped or the subscription
     * is paused, and {@link RoutingOutcome#DEFERRED} for an event refused during the replay or, with a
     * {@code CatchupThenPushSubscriptionModel} in front, whose earlier delivery is still running on another thread.
     * Have the broker redeliver the message for those two, as {@link RoutingOutcome.Disposition#HOLD} describes. It
     * returns {@link RoutingOutcome#REFUSED} when the catch-up
     * in front has failed for good, which no redelivery can get past, so stop consuming. Any other refusal comes back as
     * {@link RoutingOutcome#NOT_DELIVERABLE}, for the listener's failure policy.
     * <p>
     * It throws instead of returning only when the handler throws or the subscription's filter throws, in each case
     * with that failure. With a {@code CatchupThenPushSubscriptionModel} in front whose catch-up has failed for good, a
     * {@link RuntimeException} from the handler is not thrown. This method returns {@link RoutingOutcome#REFUSED} instead, or
     * {@link RoutingOutcome#NOT_DELIVERABLE} when the subscription was cancelled or the model shut down while the
     * handler ran.
     * {@link #accept(CloudEvent)} still throws for a failed catch-up.
     * <p>
     * Always evaluates the full routing decision, even when this model was built with no {@link PushObserver},
     * rather than taking {@link #accept(CloudEvent)}'s fast path for that case. A configured {@link PushObserver} is
     * told the outcome on the same terms {@link #accept(CloudEvent)} tells it.
     *
     * @param cloudEvent The event received from the external source, which the caller can redeliver if this refuses it.
     * @return The event's {@link RoutingOutcome}, which decides whether to acknowledge the message.
     */
    public RoutingOutcome acceptOrDefer(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        refuseIfPaired();
        AtomicReference<@Nullable RoutingOutcome> reported = new AtomicReference<>();
        routeRedeliverable(cloudEvent, (event, outcome) -> {
            reported.set(outcome);
            notifyObserver(event, outcome);
        });
        RoutingOutcome outcome = reported.get();
        if (outcome == null) {
            // routeRedeliverable reports an outcome on every path that returns, so this is reached only if that changes
            throw new IllegalStateException("No routing outcome was reported for event with id '" + cloudEvent.getId() + "'.");
        }
        return outcome;
    }

    /**
     * Feed a batch of events to the model, routing each in iteration order.
     * <p>
     * Drops the batch when no subscription is registered, with the caveat {@link #accept(CloudEvent)} describes. The
     * batch stops at the first event whose routing throws, because its handler or its filter threw or a
     * {@link CatchupThenPushSubscriptionModel} in front refused it, and no later event is observed or routed. An
     * observer throwing stops nothing, apart from an {@link Error} other than an {@link AssertionError}, which
     * stops the batch the way a handler's would, see {@link PushObserver}.
     *
     * @param cloudEvents The events received from the external source.
     */
    public void accept(Iterable<CloudEvent> cloudEvents) {
        Objects.requireNonNull(cloudEvents, "cloudEvents cannot be null");
        if (cloudEvents instanceof CommitNotification notification && acceptCommitNotification(notification)) {
            return;
        }
        refuseIfPaired();
        for (CloudEvent cloudEvent : cloudEvents) {
            acceptEvent(cloudEvent);
        }
    }

    // True when the notification is handled here. A store announcing itself pairs this feed with it, a commit from that
    // store wakes the paired cursor reader, and a commit from another store is refused. A commit from that store with
    // no paired reader attached routes as an ordinary batch does, and false hands an unpaired feed's batch back to the caller.
    private boolean acceptCommitNotification(CommitNotification notification) {
        PairableEventStore store = notification.store();
        synchronized (pairing) {
            if (pairedStore == null && notification.isAnnouncement()) {
                pairedStore = store;
                return true;
            }
        }
        PairableEventStore paired = pairedStore;
        if (paired == null) {
            return false;
        }
        if (paired != store) {
            throw new IllegalStateException(SECOND_STORE_ON_PAIRED_FEED);
        }
        if (notification.isAnnouncement()) {
            return true;
        }
        Runnable wake = pairedReaderWake;
        if (wake != null) {
            wake.run();
            return true;
        }
        // Routed here, since a reader attached after the wake check above would make refuseIfPaired throw at the writer
        for (CloudEvent cloudEvent : notification) {
            acceptPairedCommit(cloudEvent);
        }
        return true;
    }

    // Marks the event for the paired subscription's decision only, and clears the mark while the observer is told.
    // Each restores the mark it found, since the paired filter can read a payload field with a DataFieldReader that
    // writes to the store, and that nested commit is routed here while the outer one still waits for its decision
    private void acceptPairedCommit(CloudEvent cloudEvent) {
        CloudEvent outer = routingPairedCommit.get();
        routingPairedCommit.set(cloudEvent);
        try {
            if (observing) {
                routeReportingMatch(cloudEvent, true, this::notifyObserverUnmarked);
            } else {
                route(cloudEvent);
            }
        } finally {
            markRoutingPairedCommit(outer);
        }
    }

    private void notifyObserverUnmarked(CloudEvent cloudEvent, RoutingOutcome outcome) {
        CloudEvent marked = routingPairedCommit.get();
        routingPairedCommit.remove();
        try {
            notifyObserver(cloudEvent, outcome);
        } finally {
            markRoutingPairedCommit(marked);
        }
    }

    private void markRoutingPairedCommit(@Nullable CloudEvent cloudEvent) {
        if (cloudEvent == null) {
            routingPairedCommit.remove();
        } else {
            routingPairedCommit.set(cloudEvent);
        }
    }

    private void refuseIfPaired() {
        if (pairedReaderWake != null) {
            throw new IllegalStateException(MANUAL_INGRESS_ON_PAIRED_FEED);
        }
    }

    // Package-private. Lets the paired catch-up subscription refuse an event that passed refuseIfPaired before its
    // reader was attached. Reads the mark without clearing it, since acceptPairedCommit sets and restores it
    void refuseUnlessRoutingPairedCommit(CloudEvent cloudEvent) {
        if (routingPairedCommit.get() != cloudEvent) {
            throw new IllegalStateException(MANUAL_INGRESS_ON_PAIRED_FEED);
        }
    }

    // Package-private, so CatchupThenPushSubscriptionModel can tell whether its reader's announcement reached this feed
    boolean isPairedWith(PairableEventStore store) {
        return pairedStore == store;
    }

    // Package-private. Registers the cursor reader of the paired catch-up subscription, which a commit from the paired
    // store then wakes instead of routing its events, and until it is detached every other way of feeding this model
    // throws.
    void attachPairedReader(Runnable wake) {
        Objects.requireNonNull(wake, "wake cannot be null");
        synchronized (pairing) {
            if (pairedStore == null) {
                throw new IllegalStateException("This push feed is not paired with an event store.");
            }
            pairedReaderWake = wake;
        }
    }

    // Package-private. Tells a configured observer about an event the paired reader has folded, since such an event
    // never passes through accept
    void observePairedDelivery(CloudEvent cloudEvent) {
        if (observing) {
            notifyObserver(cloudEvent, RoutingOutcome.DELIVERED);
        }
    }

    // Package-private. Detaches the reader, only when it is still the one attached
    void detachPairedReader(Runnable wake) {
        synchronized (pairing) {
            if (pairedReaderWake == wake) {
                pairedReaderWake = null;
            }
        }
    }

    // Never call the overridable accept(CloudEvent) from here. This class is public and not final, and a subclass
    // overriding accept(CloudEvent) by delegating to accept(Iterable) for a single event would recurse indefinitely
    // if the batch loop called back into it. route(..) itself is already final, so before this observer feature
    // existed the batch path never touched an overridable method at all, and this helper keeps it that way.
    private void acceptEvent(CloudEvent cloudEvent) {
        if (observing) {
            routeReportingMatch(cloudEvent, true, this::notifyObserver);
        } else {
            route(cloudEvent);
        }
    }

    // Package-private pass-through, deliberately not named subscribeReportingDelivery: that name collides with the
    // protected final superclass method as an illegal override attempt across packages, even though this is not
    // really an override, just a same-named method with the same erasure. CatchupThenPushSubscriptionModel is
    // same-package but not a subclass, so it cannot reach the protected RegisteringSubscribable method directly.
    // Lets it register an action that reports whether an event genuinely landed, instead of the plain
    // Consumer<CloudEvent> subscribe(..) takes.
    // Registered paused when holdPaused is set, as subscribePaused registers a subscription
    Subscription subscribeCatchupThenPush(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, RegisteringSubscribable.RoutingAction action, boolean holdPaused) {
        return super.subscribeReportingDelivery(subscriptionId, filter, startAt, action, holdPaused);
    }

    // Keeps a broken observer from masquerading as a handler failure. accept(...) throwing is what tells a broker
    // listener to redeliver (ADR 104), so an observer exception must never trigger that for an event that was, or
    // would have been, delivered normally. Any Exception is caught, checked ones included, since an observer
    // written in Kotlin can throw one without declaring it, and so is an AssertionError, because an observer used
    // as a test spy is likely to throw that. Another Error still propagates, since nothing here can keep running
    // after one.
    private void notifyObserver(CloudEvent cloudEvent, RoutingOutcome outcome) {
        try {
            observer.observe(cloudEvent, outcome);
        } catch (Exception | AssertionError e) {
            // Catching an Exception means catching an InterruptedException, so the interrupt is set again
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("A PushObserver threw while observing an event pushed to {}. The observer failure did not affect routing.",
                    getClass().getSimpleName(), e);
        }
    }
}
