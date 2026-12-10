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

package org.occurrent.subscription.api.blocking;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilterMatcher;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.internal.HandlerFailures;
import org.occurrent.subscription.internal.SingleConsumerMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * Shared base for register-only {@link Subscribable}s that dispatch in-process: handlers register with a
 * {@link SubscriptionFilter}, and events fed in by the subclass are routed to every handler whose filter matches.
 * <p>
 * It owns id uniqueness, the filter-to-{@link Predicate} translation (via {@link SubscriptionFilterMatcher}), and
 * ordered dispatch. It has no start position, checkpoint, catch-up, or replay. {@link StartAt} is accepted for
 * interface compatibility but ignored, since "where to start" is meaningless when the subclass decides which events
 * reach {@link #route(CloudEvent)} and when.
 * <p>
 * It is a full {@link SubscriptionModel}, so a stopped model or a paused subscription is skipped by
 * {@link #route(CloudEvent)}. Read that as <i>dropped, not deferred</i>: nothing is holding the events back, so an
 * event fed in while a subscription is paused never reaches that handler, and resuming does not replay it. This is
 * how {@code InMemorySubscriptionModel} already behaves for events fed to it while stopped, and it is what lets a
 * test stop everything and opt back in per subscription. A subclass whose action can keep such an event until the
 * subscription runs again gets it through {@link RoutingAction#holdWhileNotRunning(CloudEvent)} instead.
 * <p>
 * Subclasses expose their own ingestion API (for example a synchronous at-write-time {@code dispatch(List)} or an
 * externally driven {@code accept(CloudEvent)}) and delegate to {@link #route(CloudEvent)} to deliver each event.
 * <p>
 * <strong>One consumer unless a subclass says otherwise.</strong> A subclass declares its {@link Consumers} through
 * the constructor, and the no-argument constructor means {@link Consumers#ONE}. That default is the safe one: an
 * externally driven sink delivers one message under one acknowledgement, so several consumers on it would mean one
 * failing consumer holding up the rest, which the isolation rule in {@code AGENTS.md} forbids. Only a subclass with
 * a reason for fan-out, as the synchronous write-path dispatcher has, passes {@link Consumers#MANY}. See ADR 90.
 */
@NullMarked
public abstract class RegisteringSubscribable implements SubscriptionModel, IntrospectableSubscriptions {

    /**
     * How many consumers a subclass accepts, fixed at construction.
     */
    public enum Consumers {
        /**
         * One consumer. A second {@code subscribe} is refused, naming the consumer already registered. Cancelling
         * the registered one frees the sink for another, since this counts what is registered now rather than
         * whether anything ever was.
         */
        ONE,
        /**
         * Several consumers, each offered every matching event, though a failure can strand the ones behind it. The
         * synchronous models use this. {@link #route(Iterable)} stops at a handler's failure, and
         * {@link #routeIsolated(Iterable)} offers the event to the other handlers too, unless a handler throws an
         * {@link Error}.
         */
        MANY
    }

    // holdsWhileNotRunning is false for a plain Consumer, whose action can't hold anything, so its filter isn't asked
    // about an event it would only drop
    private record Registration(String id, Predicate<CloudEvent> matcher, RoutingAction action, boolean holdsWhileNotRunning) {
    }

    /**
     * What a registration does with a matched event, and whether it genuinely landed rather than only being
     * offered. {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} reports
     * {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#DEFERRED} from this return value, evaluated after
     * this method runs rather than guessed beforehand, so a caller wrapping a catch-up-then-live engine can refuse
     * without buffering when {@code bufferIfNotLive} is {@code false} and report that refusal accurately.
     * <p>
     * Dispatch, in this class, means handing the event to the handler behind the action. Calling the action is not
     * dispatch, since the action may refuse the event, or decline it, before it gets that far. An action may throw
     * a {@link Refusal} before dispatch or after its handler ran.
     * <p>
     * Public so a same-package-but-not-a-subclass caller reached through a {@code protected} pass-through, the
     * shape {@link org.occurrent.subscription.push.blocking.PushSubscriptionModel} exposes to
     * {@code CatchupThenPushSubscriptionModel} for exactly this, can still name the type. The registration entry
     * point this feeds, {@link #subscribeReportingDelivery(String, SubscriptionFilter, StartAt, RoutingAction)},
     * stays {@code protected}; only the shape of the action is public.
     */
    public interface RoutingAction {
        /**
         * @param cloudEvent      The matched event to route.
         * @param bufferIfNotLive What to do when the target this action feeds is not ready right now: buffer the
         *                        event for later if {@code true}, refuse it without buffering if {@code false}.
         *                        An implementation with only one behavior, no buffering distinction to make, is
         *                        free to ignore this parameter.
         * @return {@code true} once {@code cloudEvent} has genuinely landed, {@code false} when this call declined
         *         to hand it over at all (never when it was accepted and then failed; an exception is how that
         *         propagates instead).
         * @throws Refusal when the action refused the event, before any dispatch or after its handler threw, which
         *                 {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} never reports as
         *                 {@link RoutingOutcome#DELIVERED}. Any other exception this method throws, a checked one it
         *                 does not declare included, is taken to mean that dispatch was attempted and the handler
         *                 behind it failed.
         */
        boolean route(CloudEvent cloudEvent, boolean bufferIfNotLive);

        /**
         * Called with a matched event instead of {@link #route(CloudEvent, boolean)} while the model is stopped or
         * this registration is paused, so an action that can keep the event until the registration runs again gets
         * the chance to. The default does nothing, which drops the event for this registration.
         * <p>
         * Only {@link #route(CloudEvent)} and {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} with
         * {@code bufferIfNotLive} set call it, and only for an action registered through
         * {@link #subscribeReportingDelivery(String, SubscriptionFilter, StartAt, RoutingAction)}. The redeliverable
         * path doesn't, since its caller keeps the event and offers it again. The reported outcome stays
         * {@link RoutingOutcome#UNAVAILABLE} either way.
         * <p>
         * Runs on the thread that fed the event, so it must return promptly, and it must not throw.
         *
         * @param cloudEvent The matched event, fed in while this registration doesn't run.
         */
        default void holdWhileNotRunning(CloudEvent cloudEvent) {
        }

        /**
         * Thrown by {@link #route(CloudEvent, boolean)} to report a refusal decided before any dispatch was
         * attempted or after its handler ran, wrapping the real failure as {@link #getCause()}.
         * {@code routeReportingMatch} never reports {@link RoutingOutcome#DELIVERED} for one of these, and rethrows
         * the wrapped cause unchanged, exactly as it would have propagated without this wrapper.
         * {@code routeRedeliverable} reports it the same way and returns instead of throwing.
         * <p>
         * {@code permanent} is the action's promise about its own refusal, and it decides which outcome is
         * reported. Pass {@code true} only when offering the same event to this same registration again is certain
         * to be refused the same way, which reports {@link RoutingOutcome#REFUSED} and tells a caller to stop.
         * A refusal that clears on its own, a reactor catch-up-then-live engine whose live buffer is full while its
         * replay is still running, say, passes {@code false} and reports {@link RoutingOutcome#NOT_DELIVERABLE}, which
         * sends the event through the caller's failure policy instead.
         */
        final class Refusal extends RuntimeException {
            private final RuntimeException refusal;
            private final boolean permanent;

            /**
             * @param refusal   The real failure, rethrown unchanged once the outcome has been reported.
             * @param permanent Whether offering the same event to this same registration again is certain to be
             *                  refused the same way.
             */
            public Refusal(RuntimeException refusal, boolean permanent) {
                super(refusal);
                this.refusal = refusal;
                this.permanent = permanent;
            }

            RuntimeException unwrap() {
                return refusal;
            }

            RoutingOutcome outcome() {
                return permanent ? RoutingOutcome.REFUSED : RoutingOutcome.NOT_DELIVERABLE;
            }
        }
    }

    private final Logger log = LoggerFactory.getLogger(getClass());
    private final Set<String> subscriptionIds = ConcurrentHashMap.newKeySet();
    private final Set<String> pausedSubscriptions = ConcurrentHashMap.newKeySet();
    private final CopyOnWriteArrayList<Registration> registrations = new CopyOnWriteArrayList<>();
    private final Consumers consumers;
    // The sole consumer's id under Consumers.ONE, or null while the sink is free. An AtomicReference rather than a
    // registrations.isEmpty() check so claiming the slot is one atomic step, and cleared on cancel so the id can be
    // re-subscribed (which a failed push catch-up relies on).
    private final AtomicReference<@Nullable String> soleSubscriptionId = new AtomicReference<>();
    // Held only while subscribe and cancelSubscription rearrange the four collections above, never by route, which
    // reads a CopyOnWriteArrayList snapshot. Without it a cancel landing between the slot claim and the registration
    // frees the slot while leaving the handler registered, and a second id could then claim it and fan out.
    private final Object registrationLock = new Object();
    private volatile boolean running = true;
    private final DataFieldReader dataFieldReader;
    // The writes openWriteWindow admitted that have not closed yet, by the epoch they were admitted in, with the pauses
    // and the stop held back until they have. A pause landing between a write's check and its dispatch would skip the
    // events of a write the check let through. A pause waits only for the writes admitted before it, since the check
    // refuses a later one whose events it matches, so writes that keep coming can't hold it back for good. A stop
    // waits for every open write, and admits no new one meanwhile. Guarded by writeWindows, except the count per thread.
    private final Object writeWindows = new Object();
    private long writeWindowEpoch;
    private final TreeMap<Long, Integer> openWriteWindowsByEpoch = new TreeMap<>();
    // Each subscription whose pause waits, with the last epoch it waits for
    private final Map<String, Long> pausing = new HashMap<>();
    private boolean stopping;
    // The thread that opened each write, which a pause or a stop on it must not wait for
    private final Map<Thread, Integer> openWriteWindowsByThread = new HashMap<>();

    /**
     * Accepts a single consumer. The default because a sink that fans out cannot keep its consumers isolated from one
     * another, so opting into that has to be deliberate.
     */
    protected RegisteringSubscribable() {
        this(Consumers.ONE);
    }

    /**
     * @param consumers How many consumers this subclass accepts. Pass {@link Consumers#MANY} only with a reason for
     *                  fan-out, since one consumer's failure can strand another.
     */
    protected RegisteringSubscribable(Consumers consumers) {
        this(consumers, DataFieldReader.refusing());
    }

    /**
     * @param consumers       How many consumers this subclass accepts. Pass {@link Consumers#MANY} only with a reason
     *                        for fan-out, since one consumer's failure can strand another.
     * @param dataFieldReader Reads a field out of an event's payload, so a subscription can filter on one. Occurrent
     *                        ships a Jackson-backed reader in {@code occurrent-common-inmemory-filter-matching-jackson}.
     *                        {@link DataFieldReader#refusing()} refuses such a filter, which is the default.
     */
    protected RegisteringSubscribable(Consumers consumers, DataFieldReader dataFieldReader) {
        this.consumers = Objects.requireNonNull(consumers, "consumers cannot be null");
        this.dataFieldReader = Objects.requireNonNull(dataFieldReader, DataFieldReader.class.getSimpleName() + " cannot be null");
    }

    @Override
    public final Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        Objects.requireNonNull(action, "action cannot be null");
        return doSubscribe(subscriptionId, filter, startAt, deliveringTo(action), false, false);
    }

    /**
     * Registers the subscription paused whether or not this model is running, as a registration on a stopped model is,
     * so nothing is routed to it until it is resumed.
     */
    @Override
    public final Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        Objects.requireNonNull(action, "action cannot be null");
        return doSubscribe(subscriptionId, filter, startAt, deliveringTo(action), true, false);
    }

    private static RoutingAction deliveringTo(Consumer<CloudEvent> action) {
        return (cloudEvent, bufferIfNotLive) -> {
            action.accept(cloudEvent);
            return true;
        };
    }

    /**
     * As {@link #subscribe(String, SubscriptionFilter, StartAt, Consumer)}, except the registered action reports
     * back whether the event it was given genuinely landed, so {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)}
     * can report {@link RoutingOutcome#DELIVERED} or {@link RoutingOutcome#DEFERRED} accurately instead of assuming
     * delivery ahead of it. {@link Consumers#ONE} only, the same restriction
     * {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} itself already enforces at routing time.
     */
    protected final Subscription subscribeReportingDelivery(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, RoutingAction action) {
        return doSubscribe(subscriptionId, filter, startAt, action, false, true);
    }

    /**
     * As {@link #subscribeReportingDelivery(String, SubscriptionFilter, StartAt, RoutingAction)}, registered paused
     * when {@code holdPaused} is set, as {@link #subscribePaused} registers it.
     */
    protected final Subscription subscribeReportingDelivery(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, RoutingAction action, boolean holdPaused) {
        return doSubscribe(subscriptionId, filter, startAt, action, holdPaused, true);
    }

    private Subscription doSubscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, RoutingAction action, boolean holdPaused,
                                     boolean holdsWhileNotRunning) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(startAt, "startAt cannot be null");
        Objects.requireNonNull(action, "action cannot be null");
        // Build the matcher before reserving the id, so an unsupported filter does not leave the id permanently taken.
        Predicate<CloudEvent> matcher = SubscriptionFilterMatcher.matcherFor(filter, dataFieldReader);
        synchronized (registrationLock) {
            if (!subscriptionIds.add(subscriptionId)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            if (consumers == Consumers.ONE && !soleSubscriptionId.compareAndSet(null, subscriptionId)) {
                // Release the id again: the duplicate-id check above took it, and this registration is not happening.
                subscriptionIds.remove(subscriptionId);
                throw new IllegalArgumentException(SingleConsumerMessages.singleConsumerOnly(
                        getClass().getSimpleName(), "subscription", String.valueOf(soleSubscriptionId.get()), subscriptionId));
            }
            registrations.add(new Registration(subscriptionId, matcher, action, holdsWhileNotRunning));
            // Registering on a stopped model yields a paused subscription, so a caller that stopped the model before
            // wiring its handlers can resume them one at a time.
            if (!running || holdPaused) {
                pausedSubscriptions.add(subscriptionId);
                return new RegisteredSubscription(subscriptionId, false);
            }
        }
        return new RegisteredSubscription(subscriptionId, true);
    }

    /**
     * Cancels the subscription. Unlike a pause or a stop, this doesn't wait for a write {@link #openWriteWindow()}
     * admitted before it, so a write running at the same time as the cancel may or may not reach the handler.
     */
    @Override
    public final void cancelSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        synchronized (registrationLock) {
            // Drop the registration before releasing the id, so the id is never free while its handler can still be routed to.
            registrations.removeIf(registration -> registration.id().equals(subscriptionId));
            subscriptionIds.remove(subscriptionId);
            pausedSubscriptions.remove(subscriptionId);
            soleSubscriptionId.compareAndSet(subscriptionId, null);
        }
    }

    /**
     * Synchronized on {@link #registrationLock} because {@link #subscribe}, {@link #cancelSubscription} and
     * {@link #shutdown()} rearrange {@code subscriptionIds} and {@code registrations} in more than one step under
     * that same lock, so a reader taking it too cannot land between those steps and disagree with
     * {@link #hasSubscriptions()} about whether a given id is currently registered.
     */
    @Override
    public final Set<String> subscriptionIds() {
        synchronized (registrationLock) {
            return Set.copyOf(subscriptionIds);
        }
    }

    /**
     * Stops routing to every subscription. A write {@link #openWriteWindow()} admitted and has not closed yet still
     * reaches them, and this waits for it and admits no new write meanwhile. On a thread that has a write open itself,
     * a handler's say, it returns at once instead, and the stop applies when the last open write closes.
     */
    @Override
    public final void stop() {
        synchronized (writeWindows) {
            if (openWriteWindowsByEpoch.isEmpty()) {
                applyStop();
                return;
            }
            stopping = true;
            awaitWriteWindowsClosed(() -> stopping);
        }
    }

    private void applyStop() {
        running = false;
        pausedSubscriptions.addAll(subscriptionIds);
    }

    // Called holding writeWindows. Holds the pause of each subscription back until the writes open now have closed.
    private void pauseAfterOpenWrites(Collection<String> subscriptionIdsToPause) {
        for (String subscriptionId : subscriptionIdsToPause) {
            pausing.putIfAbsent(subscriptionId, writeWindowEpoch);
        }
        writeWindowEpoch++;
    }

    @Override
    public final void start(boolean resumeSubscriptionsAutomatically) {
        synchronized (writeWindows) {
            // A stop still waiting for writes becomes the pauses it would have left behind
            if (stopping && !resumeSubscriptionsAutomatically) {
                pauseAfterOpenWrites(subscriptionIds);
            }
            stopping = false;
            running = true;
            if (resumeSubscriptionsAutomatically) {
                pausing.clear();
                pausedSubscriptions.clear();
            }
            writeWindows.notifyAll();
        }
    }

    @Override
    public final boolean isRunning() {
        return running;
    }

    @Override
    public final boolean isRunning(String subscriptionId) {
        return running && subscriptionIds.contains(subscriptionId) && !pausedSubscriptions.contains(subscriptionId);
    }

    @Override
    public final boolean isPaused(String subscriptionId) {
        return pausedSubscriptions.contains(subscriptionId);
    }

    @Override
    public final Subscription resumeSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireKnown(subscriptionId);
        synchronized (writeWindows) {
            // A pause or a stop still waiting for writes is called off for this subscription
            if (stopping) {
                stopping = false;
                pauseAfterOpenWrites(subscriptionIds);
                pausing.remove(subscriptionId);
                writeWindows.notifyAll();
                return new RegisteredSubscription(subscriptionId, true);
            }
            if (pausing.remove(subscriptionId) != null) {
                writeWindows.notifyAll();
                return new RegisteredSubscription(subscriptionId, true);
            }
        }
        if (!isPaused(subscriptionId)) {
            throw new SubscriptionAlreadyRunningException(subscriptionId);
        }
        running = true;
        pausedSubscriptions.remove(subscriptionId);
        return new RegisteredSubscription(subscriptionId, true);
    }

    /**
     * Pauses the subscription. A write {@link #openWriteWindow()} admitted before this call and not closed yet still
     * reaches it, and this waits for it. On a thread that has a write open itself, a handler's say, it returns at once
     * instead, the subscription stays running until those writes close, and {@link #isPaused(String)} answers
     * {@code false} until then.
     */
    @Override
    public final void pauseSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireKnown(subscriptionId);
        if (!isRunning(subscriptionId)) {
            throw new SubscriptionNotRunningException(subscriptionId);
        }
        synchronized (writeWindows) {
            if (openWriteWindowsByEpoch.isEmpty()) {
                pausedSubscriptions.add(subscriptionId);
                return;
            }
            pauseAfterOpenWrites(List.of(subscriptionId));
            awaitWriteWindowsClosed(() -> pausing.containsKey(subscriptionId));
        }
    }

    // Called holding writeWindows. A thread with a write open would wait for itself, so it doesn't wait, and neither
    // does an interrupted one. The writes closing apply what is held back either way.
    private void awaitWriteWindowsClosed(BooleanSupplier heldBack) {
        if (openWriteWindowsByThread.containsKey(Thread.currentThread())) {
            return;
        }
        while (heldBack.getAsBoolean()) {
            try {
                writeWindows.wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Admits a write whose events this model is about to route. A {@link #pauseSubscription(String)} or a
     * {@link #stop()} that comes after it is held back until it closes, so the subscriptions the write was checked
     * against still get its events.
     *
     * @return What closes the window, to run once the events have been routed or the write failed, and running it more
     * than once closes it once. {@code null} when the model is stopped or stopping, and nothing was admitted.
     */
    protected final @Nullable Runnable openWriteWindow() {
        Thread opener = Thread.currentThread();
        long epoch;
        synchronized (writeWindows) {
            if (!running || stopping) {
                return null;
            }
            epoch = writeWindowEpoch;
            openWriteWindowsByEpoch.merge(epoch, 1, Integer::sum);
            openWriteWindowsByThread.merge(opener, 1, Integer::sum);
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                closeWriteWindow(epoch, opener);
            }
        };
    }

    // Applies each pause whose writes have all closed, and the stop once every write has
    private void closeWriteWindow(long epoch, Thread opener) {
        synchronized (writeWindows) {
            openWriteWindowsByEpoch.computeIfPresent(epoch, (__, open) -> open == 1 ? null : open - 1);
            openWriteWindowsByThread.computeIfPresent(opener, (__, open) -> open == 1 ? null : open - 1);
            if (stopping && openWriteWindowsByEpoch.isEmpty()) {
                stopping = false;
                applyStop();
            }
            long oldestOpen = openWriteWindowsByEpoch.isEmpty() ? Long.MAX_VALUE : openWriteWindowsByEpoch.firstKey();
            Iterator<Map.Entry<String, Long>> heldBack = pausing.entrySet().iterator();
            while (heldBack.hasNext()) {
                Map.Entry<String, Long> pause = heldBack.next();
                if (pause.getValue() < oldestOpen) {
                    if (subscriptionIds.contains(pause.getKey())) {
                        pausedSubscriptions.add(pause.getKey());
                    }
                    heldBack.remove();
                }
            }
            writeWindows.notifyAll();
        }
    }

    // Separates "no such subscription here" from "wrong state for this call", which a caller holding several models
    // needs in order to tell "keep looking" from "this is the owner and the answer is no".
    private void requireKnown(String subscriptionId) {
        if (!subscriptionIds.contains(subscriptionId)) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
    }

    /**
     * Drop every registration and stop routing. Unlike {@link #stop()} this is not reversible: the ids are released
     * and the handlers are gone, so a shut-down model delivers nothing even after {@link #start(boolean)}.
     * <p>
     * Overridden because the interface default does nothing, which left a shut-down model still delivering every
     * event fed to it.
     */
    @Override
    public final void shutdown() {
        running = false;
        synchronized (registrationLock) {
            registrations.clear();
            subscriptionIds.clear();
            pausedSubscriptions.clear();
            soleSubscriptionId.set(null);
        }
        synchronized (writeWindows) {
            stopping = false;
            pausing.clear();
            writeWindows.notifyAll();
        }
    }

    /**
     * Synchronized on {@link #registrationLock} for the same reason as {@link #subscriptionIds()}: it keeps this
     * answer from disagreeing with that one about an id whose registration is mid-flight.
     *
     * @return {@code true} if at least one handler is registered.
     */
    public final boolean hasSubscriptions() {
        synchronized (registrationLock) {
            return !registrations.isEmpty();
        }
    }

    /**
     * The paused subscriptions whose filter matches at least one of {@code cloudEvents}, counting one whose pause
     * waits for open writes. Routing skips a paused subscription, so a caller about to write these events can refuse
     * the write instead of letting those handlers miss it.
     *
     * @param cloudEvents The events to match
     * @return The ids of the paused subscriptions that match, empty when none does
     */
    protected final Set<String> pausedSubscriptionsMatching(List<CloudEvent> cloudEvents) {
        Set<String> beingPaused;
        synchronized (writeWindows) {
            beingPaused = new HashSet<>(pausing.keySet());
        }
        Set<String> matching = new HashSet<>();
        for (Registration registration : registrations) {
            String id = registration.id();
            if ((pausedSubscriptions.contains(id) || beingPaused.contains(id)) && cloudEvents.stream().anyMatch(registration.matcher())) {
                matching.add(registration.id());
            }
        }
        return matching;
    }

    /**
     * For a subclass declared {@link Consumers#ONE}: evaluate its at-most-one registration's eligibility exactly
     * once, call that registration's action if the matcher accepted, then tell {@code matchObserver} the
     * {@link RoutingOutcome}, deciding between {@link RoutingOutcome#DELIVERED} and {@link RoutingOutcome#DEFERRED}
     * from what the action itself reports rather than assuming delivery ahead of it.
     * <p>
     * Sharing one evaluation between the matcher and the report, unlike a separate pre-check ahead of
     * {@link #route(CloudEvent)}, means the two can never disagree about whether the event matched, even for a
     * matcher that is not a deterministic pure function of the event. The report never checks again whether the
     * model is running or the subscription is paused, so it describes the decision this call acted on, even when a
     * concurrent {@code stop()}, {@code pauseSubscription} or {@code resumeSubscription} runs between that decision
     * and the report. Nothing registered, the model not running and the sole subscription being paused all
     * report {@link RoutingOutcome#UNAVAILABLE} and throw nothing, the same three states
     * {@link #route(CloudEvent)} already skips for dispatch. The one exception is a registration whose action keeps
     * events while it doesn't run, see {@link RoutingAction#holdWhileNotRunning(CloudEvent)}. With
     * {@code bufferIfNotLive} set its filter is asked, and a filter that throws there is reported and propagates as
     * described next. A filter that declines the event reports
     * {@link RoutingOutcome#FILTERED}. The matcher itself throwing a {@link RuntimeException} or an
     * {@link AssertionError} reports {@link RoutingOutcome#NOT_DELIVERABLE}, never
     * {@link RoutingOutcome#FILTERED}, since a filter that failed to answer did not decline the event, and that
     * throwing matcher's exception still propagates to the caller once {@code matchObserver} has been told. A
     * matcher that fails any other way, an undeclared checked exception or an {@link Error} other than an
     * {@link AssertionError}, propagates without {@code matchObserver} being told at all. What {@code matchObserver}
     * itself then throws while being told,
     * a checked exception included, is suppressed onto the matcher's original exception rather than replacing it,
     * except when it throws that same instance, which attaches nothing. A badly behaved {@code matchObserver} can
     * therefore never change which exception, or whose, a caller sees for a matcher that threw.
     * <p>
     * A matched registration's {@link RoutingAction} throwing an exception other than a
     * {@link RoutingAction.Refusal}, an undeclared checked one included, or an {@link AssertionError}, is still
     * reported {@link RoutingOutcome#DELIVERED}, since the action was genuinely
     * invoked, which is what {@link RoutingOutcome#DELIVERED} has always meant regardless of what the action does
     * with the event afterward, and that exception then still propagates to the caller once {@code matchObserver}
     * has been told. An action that throws an {@link Error} other than an {@link AssertionError} propagates without
     * {@code matchObserver} being told at all. An action that
     * declines the event deliberately, by
     * returning {@code false} rather than throwing, is a different thing entirely and is what decides
     * {@link RoutingOutcome#DEFERRED} instead.
     * <p>
     * A {@link RoutingAction.Refusal} is a third thing again. The action was reached but refused before attempting
     * any dispatch, or refused after its handler ran, so it is never {@link RoutingOutcome#DELIVERED},
     * and the wrapped cause propagates once {@code matchObserver} has been told. Which outcome is reported comes from
     * the refusal itself, {@link RoutingOutcome#REFUSED} when the action promises refusing is permanent for that
     * registration and {@link RoutingOutcome#NOT_DELIVERABLE} when it does not.
     * <p>
     * Restricted to {@link Consumers#ONE} because sharing one evaluation across more than one registration would
     * mean deciding every registration's eligibility before offering the event to any of them, changing which
     * registration's exception a caller sees first. With at most one registration that reordering cannot happen, which is what
     * makes this safe where restructuring {@link #route(CloudEvent)} itself would not be.
     *
     * @param cloudEvent      The event to route.
     * @param bufferIfNotLive Passed through to the matched registration's {@link RoutingAction#route(CloudEvent, boolean)}
     *                        unchanged, and this method itself has no opinion on what it means.
     * @param matchObserver   Told this event's {@link RoutingOutcome} at most once, after its registration's
     *                        action (if any) has run, whether that action returned or threw. The paragraphs above
     *                        name the three failures it is not told about at all, two from the matcher and one
     *                        from the action. What it throws is suppressed onto the exception this method
     *                        is already propagating, a matcher that threw, an action that threw or a refusal, and
     *                        propagates on its own when there is no such exception. When it throws the very
     *                        instance that exception is, nothing is attached, since a throwable cannot suppress
     *                        itself.
     *                        {@link RoutingOutcome#DELIVERED} arrives both ways.
     */
    protected final void routeReportingMatch(CloudEvent cloudEvent, boolean bufferIfNotLive, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
        routeReportingMatch(cloudEvent, bufferIfNotLive, true, matchObserver);
    }

    /**
     * As {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} with {@code bufferIfNotLive} {@code false},
     * for a caller that can offer the event again later, a broker listener say. The one difference is a
     * {@link RoutingAction.Refusal}. It is reported to {@code matchObserver} as {@link RoutingOutcome#REFUSED} or
     * {@link RoutingOutcome#NOT_DELIVERABLE}, the same as there, and then this method returns normally instead of
     * throwing the refusal's cause. A caller stops on
     * {@link RoutingOutcome#REFUSED} and applies its failure policy on {@link RoutingOutcome#NOT_DELIVERABLE}. A matcher
     * or an action that throws still throws, exactly as it does there.
     *
     * @param cloudEvent    The event to route.
     * @param matchObserver Told this event's {@link RoutingOutcome} at most once, on the same terms as
     *                      {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)}.
     */
    protected final void routeRedeliverable(CloudEvent cloudEvent, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
        routeReportingMatch(cloudEvent, false, false, matchObserver);
    }

    private void routeReportingMatch(CloudEvent cloudEvent, boolean bufferIfNotLive, boolean throwRefusal, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        Objects.requireNonNull(matchObserver, "matchObserver cannot be null");
        if (consumers != Consumers.ONE) {
            throw new IllegalStateException(getClass().getSimpleName() + " must declare Consumers.ONE to call routeReportingMatch(..)");
        }
        boolean running = this.running;
        for (Registration registration : registrations) {
            // Stopped and paused are lifecycle states, not filter answers, so they are checked before the matcher
            // runs at all. Reporting FILTERED here would tell the caller the event was this subscription's and it
            // declined it, when in truth the filter was never asked. A registration that holds events meanwhile
            // is asked, and still reported UNAVAILABLE.
            boolean notRunning = !running || pausedSubscriptions.contains(registration.id());
            boolean holds = notRunning && bufferIfNotLive && registration.holdsWhileNotRunning();
            if (notRunning && !holds) {
                matchObserver.accept(cloudEvent, RoutingOutcome.UNAVAILABLE);
                return;
            }
            boolean eligible;
            try {
                eligible = registration.matcher().test(cloudEvent);
            } catch (RuntimeException | AssertionError e) {
                try {
                    matchObserver.accept(cloudEvent, RoutingOutcome.NOT_DELIVERABLE);
                } catch (Throwable observerFailure) {
                    // Skip the instance itself. A shared exception object thrown by both the matcher and the
                    // observer would otherwise hit addSuppressed's self-suppression guard, an
                    // IllegalArgumentException that would replace the matcher failure this is here to protect.
                    // Same hazard HandlerFailures.combined(..) already guards against.
                    if (observerFailure != e) {
                        e.addSuppressed(observerFailure);
                    }
                }
                throw e;
            }
            if (holds) {
                if (eligible) {
                    registration.action().holdWhileNotRunning(cloudEvent);
                }
                matchObserver.accept(cloudEvent, RoutingOutcome.UNAVAILABLE);
                return;
            }
            if (!eligible) {
                matchObserver.accept(cloudEvent, RoutingOutcome.FILTERED);
                return;
            }
            boolean landed;
            try {
                landed = registration.action().route(cloudEvent, bufferIfNotLive);
            } catch (RoutingAction.Refusal refusal) {
                // Decided before any dispatch was attempted, or after it. Never DELIVERED. The
                // action's own promise about whether refusing is permanent picks REFUSED or NOT_DELIVERABLE.
                // The wrapped cause is what the caller sees, unchanged, unless the caller takes the outcome instead.
                if (!throwRefusal) {
                    // The outcome does not say why, so the cause is logged here instead
                    log.debug("Subscription \"{}\" refused event {}, reported as {}.",
                            registration.id(), cloudEvent.getId(), refusal.outcome(), refusal.unwrap());
                    matchObserver.accept(cloudEvent, refusal.outcome());
                    return;
                }
                RuntimeException cause = refusal.unwrap();
                try {
                    matchObserver.accept(cloudEvent, refusal.outcome());
                } catch (Throwable observerFailure) {
                    // Same self-suppression guard as the matcher-throw branch above: skip the instance itself.
                    if (observerFailure != cause) {
                        cause.addSuppressed(observerFailure);
                    }
                }
                throw cause;
            } catch (Exception | AssertionError e) {
                // The action was invoked, which is what DELIVERED has always meant; whether the eventual fold
                // succeeds or throws is a separate signal (RoutingOutcome's own javadoc says so). AssertionError
                // is caught here for the same reason the matcher-throw branch above catches it: a matched
                // handler is observed regardless of how it fails. Exception rather than RuntimeException, since a
                // handler written in Kotlin can throw a checked exception it does not declare, rethrown unchanged.
                try {
                    matchObserver.accept(cloudEvent, RoutingOutcome.DELIVERED);
                } catch (Throwable observerFailure) {
                    if (observerFailure != e) {
                        e.addSuppressed(observerFailure);
                    }
                }
                throw e;
            }
            matchObserver.accept(cloudEvent, landed ? RoutingOutcome.DELIVERED : RoutingOutcome.DEFERRED);
            return;
        }
        matchObserver.accept(cloudEvent, RoutingOutcome.UNAVAILABLE);
    }

    /**
     * Route a single event to every registered handler whose filter matches, in registration order, on the calling
     * thread. A handler exception propagates to the caller, unwrapped exactly as it always has even for an action
     * that throws {@link RoutingAction.Refusal}: that wrapper only ever matters to
     * {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)}, which can act on it before rethrowing the same
     * unwrapped cause, and a caller here gets that cause directly since this path has no observer to tell first.
     * <p>
     * A stopped model routes nothing, and a paused subscription is skipped. The event is dropped for that handler,
     * so resuming later does not deliver it, unless its action keeps it, see
     * {@link RoutingAction#holdWhileNotRunning(CloudEvent)}.
     *
     * @param cloudEvent The event to dispatch.
     */
    protected final void route(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        boolean running = this.running;
        for (Registration registration : registrations) {
            if (!running || pausedSubscriptions.contains(registration.id())) {
                if (registration.holdsWhileNotRunning() && registration.matcher().test(cloudEvent)) {
                    registration.action().holdWhileNotRunning(cloudEvent);
                }
            } else if (registration.matcher().test(cloudEvent)) {
                try {
                    registration.action().route(cloudEvent, true);
                } catch (RoutingAction.Refusal refusal) {
                    throw refusal.unwrap();
                }
            }
        }
    }

    /**
     * Route every event to every matching handler, like {@link #route(Iterable)}, except that one handler throwing does
     * not stop the others. Each failure is collected and rethrown once the whole batch has been offered.
     * <p>
     * A handler that throws is skipped for the rest of this batch, so isolation is between handlers and never within
     * one handler's own event order. One failure is rethrown exactly as it was, several as the first with the rest in
     * {@link Throwable#addSuppressed(Throwable)}. Any {@link Exception} is caught, checked ones included, because a
     * handler written in Kotlin, or one that rethrows without declaring it, can throw a checked exception through a
     * {@link Consumer}. An {@link Error} still propagates immediately.
     * <p>
     * See the 2026-08-04 amendment to ADR 57 for why a dispatch without a transaction works this way.
     *
     * @param cloudEvents The events to dispatch.
     */
    protected final void routeIsolated(Iterable<CloudEvent> cloudEvents) {
        Objects.requireNonNull(cloudEvents, "cloudEvents cannot be null");
        // Which handlers have failed is tracked by identity, not by id and not by Registration equality: cancelling
        // frees an id for re-subscription, and a handler registered under a freed id must not inherit the failure of
        // the one that released it. The failures themselves go in a list, so they are reported in the order they
        // happened.
        Set<Registration> failed = Collections.newSetFromMap(new IdentityHashMap<>());
        List<Exception> failures = new ArrayList<>();
        for (CloudEvent cloudEvent : cloudEvents) {
            if (!running) {
                break;
            }
            for (Registration registration : registrations) {
                if (failed.contains(registration) || pausedSubscriptions.contains(registration.id())) {
                    continue;
                }
                // The matcher is inside the try, not just the action: a supplied DataFieldReader that itself fails to
                // read can still throw from here, and one subscription's filter must not cost the others theirs. A
                // model given no reader at all refuses a payload filter earlier, at subscribe time.
                try {
                    if (registration.matcher().test(cloudEvent)) {
                        registration.action().route(cloudEvent, true);
                    }
                } catch (Exception e) {
                    failed.add(registration);
                    failures.add(e);
                }
            }
        }
        HandlerFailures.combined(failures).ifPresent(RegisteringSubscribable::sneakyThrow);
    }

    // Rethrows a checked exception unchanged, without wrapping it, so the caller sees what the handler threw
    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneakyThrow(Throwable throwable) throws T {
        throw (T) throwable;
    }

    /**
     * Route each event in turn via {@link #route(CloudEvent)}, in iteration order.
     *
     * @param cloudEvents The events to dispatch.
     */
    protected final void route(Iterable<CloudEvent> cloudEvents) {
        Objects.requireNonNull(cloudEvents, "cloudEvents cannot be null");
        for (CloudEvent cloudEvent : cloudEvents) {
            route(cloudEvent);
        }
    }

    // Answers for the one registration it was created for. There is no background thread to wait for, so registering
    // on a running model starts the subscription there and then, and registering on a stopped model does not.
    // A subscription started later takes its handle from resumeSubscription.
    private record RegisteredSubscription(String id, boolean started) implements Subscription {
        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return started;
        }
    }
}
