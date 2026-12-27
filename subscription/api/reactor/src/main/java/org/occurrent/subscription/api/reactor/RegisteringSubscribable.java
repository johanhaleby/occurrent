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

package org.occurrent.subscription.api.reactor;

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
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The reactive counterpart of the blocking {@code RegisteringSubscribable}: shared base for register-only reactive
 * {@link Subscribable}s that compose their handlers into the caller's reactive chain rather than driving them off a
 * change stream. Handlers register with a {@link SubscriptionFilter}, and events fed in by the subclass are routed to
 * every handler whose filter matches, sequentially (the next handler does not start until the previous handler's
 * {@link Mono} completes).
 * <p>
 * It owns id uniqueness, the filter-to-{@link Predicate} translation (via {@link SubscriptionFilterMatcher}), and
 * ordered dispatch. It has no start position, checkpoint, catch-up, or replay. {@link StartAt} is accepted for
 * interface compatibility but ignored.
 * <p>
 * It does implement {@link SubscriptionModelLifeCycle}, so a stopped model or a paused subscription is skipped by
 * {@link #route(CloudEvent)}. Read that as <i>dropped, not deferred</i>: nothing is holding the events back, so an
 * event fed in while a subscription is paused never reaches that handler, and resuming does not replay it.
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

    private record Registration(String id, Predicate<CloudEvent> matcher, RoutingAction action) {
    }

    /**
     * What a registration does with a matched event, and whether it genuinely landed rather than only being
     * offered. {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} reports {@link RoutingOutcome#DELIVERED}
     * or {@link RoutingOutcome#DEFERRED} from this return value, evaluated after this method runs rather than guessed
     * beforehand, so a caller wrapping a catch-up-then-live engine can refuse without buffering when
     * {@code bufferIfNotLive} is {@code false} and report that refusal accurately. Mirrors the blocking
     * {@code RegisteringSubscribable.RoutingAction}.
     * <p>
     * Dispatch, in this class, means handing the event to the handler behind the action. Calling the action is not
     * dispatch, since the action may refuse the event, or decline it, before it gets that far, so a
     * {@link Refusal} is decided before dispatch, apart from the case it names where the handler already ran for the
     * event.
     * <p>
     * Public so a same-package-but-not-a-subclass caller reached through a {@code protected} pass-through, the
     * shape {@code org.occurrent.subscription.push.reactor.PushSubscriptionModel} exposes to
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
         * @return A {@link Mono} that completes with {@code true} once {@code cloudEvent} has genuinely landed,
         *         {@code false} when this call declined to hand it over at all (never when it was accepted and then
         *         failed; an error is how that propagates instead), or errors with {@link Refusal} to report a
         *         refusal decided before any dispatch was attempted (an engine-level guard, not a handler running
         *         at all), so {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} can tell it apart from a
         *         handler that errored after genuinely being invoked. {@link Refusal} names the one other case it
         *         reports. Any other error is taken to mean the opposite: dispatch was attempted and the handler
         *         behind it failed. A {@link Mono} that completes empty is treated as an action failure.
         */
        Mono<Boolean> route(CloudEvent cloudEvent, boolean bufferIfNotLive);

        /**
         * Thrown or emitted by {@link #route(CloudEvent, boolean)} to report a refusal decided before any dispatch was
         * attempted, wrapping the real failure as {@link #getCause()}. {@code routeReportingMatch} never reports
         * {@link RoutingOutcome#DELIVERED} for one of these, and propagates the wrapped cause unchanged, exactly as
         * it would have propagated without this wrapper. {@code routeRedeliverable} reports it the same way and
         * completes instead of erroring.
         * <p>
         * {@code permanent} is the action's promise about its own refusal, and it decides which outcome is
         * reported. Pass {@code true} only when offering the same event to this same registration again is certain
         * to be refused the same way, which reports {@link RoutingOutcome#REFUSED} and tells a caller to stop.
         * A refusal that clears on its own, a catch-up-then-live engine whose live buffer is full while its replay
         * is still running, say, passes {@code false} and reports {@link RoutingOutcome#NOT_DELIVERABLE}, which
         * sends the event through the caller's failure policy instead.
         * <p>
         * A catch-up-then-live engine on this stack also emits one after its handler has run on the routed event,
         * when it refused an event that handler fed back into the same engine. So {@link RoutingOutcome#REFUSED}
         * or {@link RoutingOutcome#NOT_DELIVERABLE} does not always mean the handler never ran.
         */
        final class Refusal extends RuntimeException {
            private final RuntimeException refusal;
            private final boolean permanent;

            /**
             * @param refusal   The real failure, propagated unchanged once the outcome has been reported.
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
    // frees the slot while leaving the handler registered, and a second id could then claim it and fan out. A method
    // that holds both this and writeWindows takes writeWindows first.
    private final Object registrationLock = new Object();
    private volatile boolean running = true;
    private final DataFieldReader dataFieldReader;
    // The writes openWriteWindow admitted that have not closed yet, by the epoch they were admitted in, with the pauses
    // and the stop held back until they have. A pause landing between a write's check and its dispatch would skip the
    // events of a write the check let through. A pause waits only for the writes admitted before it, since the check
    // refuses a later one whose events it matches, so writes that keep coming can't hold it back for good. A stop
    // waits for every open write, and admits no new one meanwhile. Guarded by writeWindows.
    private final Object writeWindows = new Object();
    private long writeWindowEpoch;
    private final TreeMap<Long, Integer> openWriteWindowsByEpoch = new TreeMap<>();
    // Each subscription whose pause waits, with the last epoch it waits for
    private final Map<String, Long> pausing = new HashMap<>();
    private boolean stopping;
    // Numbers each pending stop, so a stop() waits only for the one it joined
    private long stopEpoch;
    // The thread that opened each write, which a pause or a stop on it must not wait for
    private final Map<Thread, Integer> openWriteWindowsByThread = new HashMap<>();
    // How many routings of written events are under way. A handler runs on whatever thread the store calls back on, so
    // a pause or a stop made meanwhile may come from a handler whose own write is open, and must not wait for it.
    private int writesRouting;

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
    public final Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
        Objects.requireNonNull(action, "action cannot be null");
        // Every event this released signature's action handles is reported delivered, matching what DELIVERED has
        // always meant here. The handler was genuinely invoked, whether it then completes or errors.
        return doSubscribe(subscriptionId, filter, startAt, (cloudEvent, bufferIfNotLive) -> action.apply(cloudEvent).thenReturn(true));
    }

    /**
     * As {@link #subscribe(String, SubscriptionFilter, StartAt, Function)}, except the registered action reports
     * back whether the event it was given genuinely landed, so
     * {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} can report {@link RoutingOutcome#DELIVERED} or
     * {@link RoutingOutcome#DEFERRED} accurately instead of assuming delivery ahead of it. {@link Consumers#ONE}
     * only, the same restriction {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} itself already
     * enforces at routing time.
     */
    protected final Subscription subscribeReportingDelivery(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, RoutingAction action) {
        return doSubscribe(subscriptionId, filter, startAt, action);
    }

    private Subscription doSubscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, RoutingAction action) {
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
            registrations.add(new Registration(subscriptionId, matcher, action));
            // Registering on a stopped model yields a paused subscription, so a caller that stopped the model before
            // wiring its handlers can resume them one at a time.
            if (!running) {
                pausedSubscriptions.add(subscriptionId);
                return new RegisteredSubscription(subscriptionId, false);
            }
        }
        return new RegisteredSubscription(subscriptionId, true);
    }

    /**
     * Cancels the subscription. Unlike a pause or a stop, this doesn't wait for a write {@link #openWriteWindow()}
     * admitted before it, so a write running at the same time as the cancel may or may not reach the handler. A pause
     * still waiting for writes is dropped, and the call waiting on it returns.
     */
    @Override
    public final Mono<Void> cancelSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        synchronized (writeWindows) {
            synchronized (registrationLock) {
                // Drop the registration before releasing the id, so the id is never free while its handler can still be routed to.
                registrations.removeIf(registration -> registration.id().equals(subscriptionId));
                subscriptionIds.remove(subscriptionId);
                pausedSubscriptions.remove(subscriptionId);
                soleSubscriptionId.compareAndSet(subscriptionId, null);
            }
            // A held-back pause belongs to the cancelled registration, not to a later one with the same id
            pausing.remove(subscriptionId);
            writeWindows.notifyAll();
        }
        return Mono.empty();
    }

    /**
     * Stops routing to every subscription. A write {@link #openWriteWindow()} admitted and has not closed yet still
     * reaches them, and this waits for it and admits no new write meanwhile. On a thread that may not block, on one
     * that opened a write itself, or while written events are being routed, it returns at once instead, and the stop
     * applies when the last open write closes.
     */
    @Override
    public final void stop() {
        synchronized (writeWindows) {
            if (openWriteWindowsByEpoch.isEmpty()) {
                applyStop();
                return;
            }
            if (!stopping) {
                stopping = true;
                stopEpoch++;
            }
            long joined = stopEpoch;
            awaitWriteWindowsClosed(() -> stopping && stopEpoch == joined);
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
     * reaches it, and this waits for it. On a thread that may not block, on one that opened a write itself, or while
     * written events are being routed, it returns at once instead, the subscription stays running until those writes
     * close, and {@link #isPaused(String)} answers {@code false} until then.
     */
    @Override
    public final void pauseSubscription(String subscriptionId) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        synchronized (writeWindows) {
            // Checked in the same block that records the pause, so a cancel can't run between the two
            requireKnown(subscriptionId);
            if (!isRunning(subscriptionId)) {
                throw new SubscriptionNotRunningException(subscriptionId);
            }
            if (openWriteWindowsByEpoch.isEmpty()) {
                pausedSubscriptions.add(subscriptionId);
                return;
            }
            pauseAfterOpenWrites(List.of(subscriptionId));
            // Waits for the pause held back now. A later one of the same id has a later epoch.
            Long heldBackAt = pausing.get(subscriptionId);
            awaitWriteWindowsClosed(() -> Objects.equals(pausing.get(subscriptionId), heldBackAt));
        }
    }

    // Called holding writeWindows. A thread with a write open would wait for itself, so it doesn't wait, and neither
    // does one that may not block, an interrupted one, or any thread while written events are being routed, since it
    // may be the handler the routing waits for. The writes closing apply what is held back either way.
    private void awaitWriteWindowsClosed(BooleanSupplier heldBack) {
        if (writesRouting > 0 || openWriteWindowsByThread.containsKey(Thread.currentThread()) || Schedulers.isInNonBlockingThread()) {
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
     * @return What closes the window, to run once the events have been routed or the write failed, on any thread, and
     * running it more than once closes it once. {@code null} when the model is stopped or stopping, and nothing was
     * admitted.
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

    /**
     * Routes the events of a write that {@link #openWriteWindow()} admitted. A {@link #pauseSubscription(String)} or a
     * {@link #stop()} made while the routing is under way doesn't wait for the open writes, since it may come from one
     * of the handlers being routed to, on whatever thread the store called back on. It applies when they close instead.
     *
     * @param routing Supplies the routing, called once when the returned {@link Mono} is subscribed.
     * @return The routing, counted as under way from subscription until it terminates or is cancelled.
     */
    protected final Mono<Void> routeWrittenEvents(Supplier<Mono<Void>> routing) {
        Objects.requireNonNull(routing, "routing cannot be null");
        return Mono.defer(() -> {
            synchronized (writeWindows) {
                writesRouting++;
            }
            return routing.get();
        }).doFinally(__ -> {
            synchronized (writeWindows) {
                writesRouting--;
            }
        });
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
     * {@link #route(CloudEvent)} already skips for dispatch. A filter that declines the event reports
     * {@link RoutingOutcome#FILTERED}. The matcher itself throwing a {@link RuntimeException} or an
     * {@link AssertionError} reports {@link RoutingOutcome#NOT_DELIVERABLE}, never
     * {@link RoutingOutcome#FILTERED}, since a filter that failed to answer did not decline the event, and that
     * throwing matcher's exception still propagates once {@code matchObserver} has been told. A matcher that fails
     * any other way, an undeclared checked exception or an {@link Error} other than an {@link AssertionError},
     * propagates without {@code matchObserver} being told at all. What {@code matchObserver} itself then throws while
     * being told, a checked exception included, is suppressed onto the matcher's original exception rather than
     * replacing it, except when it throws that same instance, which attaches nothing. A badly behaved
     * {@code matchObserver} can therefore never change which exception, or whose, a caller sees for a matcher that
     * threw.
     * <p>
     * A matched registration's {@link RoutingAction} erroring with anything but a {@link RoutingAction.Refusal} is
     * still reported {@link RoutingOutcome#DELIVERED}, since the action was genuinely invoked,
     * which is what {@link RoutingOutcome#DELIVERED} has always meant
     * regardless of what the action does with the event afterward, and the original error then still propagates
     * once {@code matchObserver} has been told. An {@link Error} other than an {@link AssertionError} is the one
     * exception. It propagates without {@code matchObserver} being told at all, because an action that ended in an
     * {@link Error} delivered nothing, and the blocking stack reports nothing for it either.
     * <p>
     * A {@link RoutingAction.Refusal} is a different thing again. The action was reached but refused, before
     * attempting any dispatch or, for the case {@link RoutingAction.Refusal} names, after its handler fed back an
     * event it then refused, so it is never {@link RoutingOutcome#DELIVERED}, and the wrapped cause propagates
     * rather than the refusal itself. Which outcome is reported comes from the refusal,
     * {@link RoutingOutcome#REFUSED} when the action promises refusing is permanent for that registration and
     * {@link RoutingOutcome#NOT_DELIVERABLE} when it does not.
     * <p>
     * Restricted to {@link Consumers#ONE} because sharing one evaluation across more than one registration would
     * mean deciding every registration's eligibility before offering the event to any of them, changing which
     * registration's error a caller sees first. With at most one registration that reordering cannot happen, which is what makes
     * this safe where restructuring {@link #route(CloudEvent)} itself would not be. That check runs eagerly, not
     * deferred, since it is a caller error rather than model state.
     *
     * @param cloudEvent      The event to route.
     * @param bufferIfNotLive Passed through to the matched registration's {@link RoutingAction#route(CloudEvent, boolean)}
     *                        unchanged, and this method itself has no opinion on what it means.
     * @param matchObserver   Told this event's {@link RoutingOutcome} at most once, after its registration's action
     *                        (if any) has run, whether that action completed, declined, or errored. The paragraphs
     *                        above name the three failures it is not told about at all, two from the matcher and
     *                        one from the action. An action whose {@link Mono} completes empty, which its contract
     *                        rules out, fails like any other action error, so it is reported
     *                        {@link RoutingOutcome#DELIVERED} and the {@link IllegalStateException} propagates. What it throws is suppressed onto the failure this method is
     *                        already propagating, a matcher that threw, an action that errored or a refusal, and
     *                        propagates on its own when there is no such failure. When it throws the very instance
     *                        that failure is, nothing is attached, since a throwable cannot suppress itself.
     *                        {@link RoutingOutcome#DELIVERED} arrives both ways.
     * @return A {@link Mono} that completes when the action, if any ran, has completed.
     */
    protected final Mono<Void> routeReportingMatch(CloudEvent cloudEvent, boolean bufferIfNotLive, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
        return routeReportingMatch(cloudEvent, bufferIfNotLive, true, matchObserver);
    }

    /**
     * As {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)} with {@code bufferIfNotLive} {@code false},
     * for a caller that can offer the event again later, a broker listener say. The one difference is a
     * {@link RoutingAction.Refusal}. It is reported to {@code matchObserver} as {@link RoutingOutcome#REFUSED} or
     * {@link RoutingOutcome#NOT_DELIVERABLE}, the same as there, and then the returned {@link Mono} completes
     * instead of erroring with the refusal's cause. A caller stops on
     * {@link RoutingOutcome#REFUSED} and applies its failure policy on {@link RoutingOutcome#NOT_DELIVERABLE}. A matcher
     * that throws or an action that errors any other way still errors, exactly as it does there.
     *
     * @param cloudEvent    The event to route.
     * @param matchObserver Told this event's {@link RoutingOutcome} at most once, on the same terms as
     *                      {@link #routeReportingMatch(CloudEvent, boolean, BiConsumer)}.
     * @return A {@link Mono} that completes when the action, if any ran, has completed or refused.
     */
    protected final Mono<Void> routeRedeliverable(CloudEvent cloudEvent, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
        return routeReportingMatch(cloudEvent, false, false, matchObserver);
    }

    private Mono<Void> routeReportingMatch(CloudEvent cloudEvent, boolean bufferIfNotLive, boolean throwRefusal, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        Objects.requireNonNull(matchObserver, "matchObserver cannot be null");
        if (consumers != Consumers.ONE) {
            throw new IllegalStateException(getClass().getSimpleName() + " must declare Consumers.ONE to call routeReportingMatch(..)");
        }
        return Mono.defer(() -> {
            if (running) {
                for (Registration registration : registrations) {
                    // Paused is a lifecycle state, not a filter answer, so it is checked before the matcher runs at
                    // all. Reporting FILTERED here would tell the caller the event was this subscription's and it
                    // declined it, when in truth the filter was never asked.
                    if (pausedSubscriptions.contains(registration.id())) {
                        matchObserver.accept(cloudEvent, RoutingOutcome.UNAVAILABLE);
                        return Mono.<Void>empty();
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
                            // IllegalArgumentException that would replace the matcher failure this is here to
                            // protect. Same hazard HandlerFailures.combined(..) already guards against.
                            if (observerFailure != e) {
                                e.addSuppressed(observerFailure);
                            }
                        }
                        throw e;
                    }
                    if (!eligible) {
                        matchObserver.accept(cloudEvent, RoutingOutcome.FILTERED);
                        return Mono.<Void>empty();
                    }
                    // Deferred so a synchronous error from route(..) itself, not just one signalled on the returned
                    // Mono, is still caught by the classification below rather than escaping this assembly step.
                    // Scoped to the action call alone, before the observer notification is attached, so a
                    // matchObserver failure on the success path below can never re-enter this same handler and be
                    // misclassified as an action failure.
                    return Mono.defer(() -> routeAction(registration, cloudEvent, bufferIfNotLive))
                            .onErrorResume(error -> {
                                // An action that ended in an Error delivered nothing, so matchObserver is told
                                // nothing rather than DELIVERED, and the Error propagates on its own. The blocking
                                // stack arrives at the same place by catching RuntimeException | AssertionError,
                                // which an Error misses. onErrorResume takes any Throwable, so it is skipped here
                                // explicitly instead. AssertionError is excluded for the same reason the blocking
                                // catch includes it, so a matched handler written as a test spy is observed
                                // whatever it throws.
                                if (error instanceof Error && !(error instanceof AssertionError)) {
                                    return Mono.<Boolean>error(error);
                                }
                                // A RoutingAction.Refusal is decided before the event was dispatched
                                // (ReactiveHandover's catch-up failure, say), apart from the case it names, and is never
                                // a delivery, so this reports whichever of NOT_DELIVERABLE or REFUSED
                                // refusal.outcome() decided, never
                                // DELIVERED, and the wrapped cause is what propagates, unchanged, unless the caller takes the
                                // outcome instead. Any other error
                                // means the action was invoked, which is what DELIVERED has always meant; whether the
                                // eventual fold succeeds or errors is a separate signal (RoutingOutcome's own javadoc
                                // says so).
                                RoutingOutcome outcome;
                                Throwable propagate;
                                if (error instanceof RoutingAction.Refusal refusal) {
                                    if (!throwRefusal) {
                                        // The caller takes the outcome instead of the cause, so the cause is logged here
                                        log.debug("Subscription \"{}\" refused event {} before dispatch, reported as {}.",
                                                registration.id(), cloudEvent.getId(), refusal.outcome(), refusal.unwrap());
                                        matchObserver.accept(cloudEvent, refusal.outcome());
                                        return Mono.<Boolean>empty();
                                    }
                                    outcome = refusal.outcome();
                                    propagate = refusal.unwrap();
                                } else {
                                    outcome = RoutingOutcome.DELIVERED;
                                    propagate = error;
                                }
                                try {
                                    matchObserver.accept(cloudEvent, outcome);
                                } catch (Throwable observerFailure) {
                                    // Same self-suppression guard as the matcher-throw branch above. Skip the
                                    // instance itself.
                                    if (observerFailure != propagate) {
                                        propagate.addSuppressed(observerFailure);
                                    }
                                }
                                return Mono.<Boolean>error(propagate);
                            })
                            .flatMap(landed -> {
                                // Told once, on the success path, with no suppression guard. A failure here is the
                                // observer's own, propagating as itself rather than being attached to anything,
                                // mirroring the blocking stack's success path.
                                matchObserver.accept(cloudEvent, Boolean.TRUE.equals(landed) ? RoutingOutcome.DELIVERED : RoutingOutcome.DEFERRED);
                                return Mono.<Void>empty();
                            });
                }
            }
            matchObserver.accept(cloudEvent, RoutingOutcome.UNAVAILABLE);
            return Mono.<Void>empty();
        });
    }

    // The one place an action is called. An action that completes empty reported nothing, so it fails like any other
    // action error, and no caller can see a completion it did not earn.
    private static Mono<Boolean> routeAction(Registration registration, CloudEvent cloudEvent, boolean bufferIfNotLive) {
        return registration.action().route(cloudEvent, bufferIfNotLive)
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("The action of subscription \"" + registration.id()
                        + "\" completed without reporting whether event " + cloudEvent.getId() + " landed.")));
    }

    /**
     * Route a single event to every registered handler whose filter matches, in registration order and sequentially.
     * A handler error propagates through the returned {@link Mono}.
     *
     * @param cloudEvent The event to dispatch.
     * @return A {@link Mono} that completes when every matching handler has completed.
     */
    protected final Mono<Void> route(CloudEvent cloudEvent) {
        Objects.requireNonNull(cloudEvent, "cloudEvent cannot be null");
        // Deferred so the running check happens on subscribe, not when the Mono is assembled.
        return Mono.defer(() -> {
            if (!running) {
                return Mono.empty();
            }
            return Flux.fromIterable(registrations)
                    .filter(registration -> !pausedSubscriptions.contains(registration.id()) && registration.matcher().test(cloudEvent))
                    // Unwrapped exactly as it always has been, even for an action that errors with
                    // RoutingAction.Refusal. That wrapper only ever matters to routeReportingMatch(..), which can act
                    // on it before propagating the same unwrapped cause, and a caller here gets that cause directly
                    // since this path has no observer to tell first.
                    .concatMap(registration -> routeAction(registration, cloudEvent, true)
                            .onErrorMap(RoutingAction.Refusal.class, RoutingAction.Refusal::unwrap))
                    .then();
        });
    }

    /**
     * Route every event to every matching handler, like {@link #route(Iterable)}, except that one handler erroring does
     * not stop the others. Each error is collected and the returned {@link Mono} errors once the whole batch has been
     * offered.
     * <p>
     * A handler that errors is skipped for the rest of this batch, so isolation is between handlers and never within
     * one handler's own event order. One error is emitted exactly as it was, several as the first with the rest in
     * {@link Throwable#addSuppressed(Throwable)}. An {@link Error} still stops the batch.
     * <p>
     * See the 2026-08-04 amendment to ADR 57 for why a dispatch without a transaction works this way.
     *
     * @param cloudEvents The events to dispatch.
     * @return A {@link Mono} that completes when dispatch is done, or errors if any handler failed.
     */
    protected final Mono<Void> routeIsolated(Iterable<CloudEvent> cloudEvents) {
        Objects.requireNonNull(cloudEvents, "cloudEvents cannot be null");
        return Mono.defer(() -> {
            // Created per subscription rather than per model, and every stage below is sequential through concatMap,
            // so these need no synchronisation. Which handlers have failed is tracked by identity, not by id and not by
            // Registration equality: cancelling frees an id for re-subscription, and a handler registered under a freed
            // id must not inherit the failure of the one that released it. The failures themselves go in a list, so
            // they are reported in the order they happened.
            Set<Registration> failed = Collections.newSetFromMap(new IdentityHashMap<>());
            List<Throwable> failures = new ArrayList<>();
            return Flux.fromIterable(cloudEvents)
                    .takeWhile(ignored -> running)
                    .concatMap(cloudEvent -> Flux.fromIterable(registrations)
                            .filter(registration -> !failed.contains(registration)
                                    && !pausedSubscriptions.contains(registration.id()))
                            // The matcher and the apply both go inside the defer. Outside it, a throw happens while
                            // concatMap is invoking the mapper, which terminates the whole batch and records nothing,
                            // and a supplied DataFieldReader that itself fails to read can still throw from the
                            // matcher. A model given no reader at all refuses a payload filter earlier, at subscribe
                            // time.
                            .concatMap(registration -> Mono.defer(() -> registration.matcher().test(cloudEvent)
                                            ? routeAction(registration, cloudEvent, true)
                                            : Mono.<Boolean>empty())
                                    .onErrorResume(error -> {
                                        // An Error is not a recoverable situation, so it keeps going. A checked
                                        // exception is an ordinary handler failure and is collected. Both match the
                                        // blocking stack.
                                        if (error instanceof Error) {
                                            return Mono.error(error);
                                        }
                                        failed.add(registration);
                                        failures.add(error);
                                        return Mono.empty();
                                    }))
                            .then())
                    // Deferred so the failures are read after the batch has run, not when this chain is assembled.
                    .then(Mono.defer(() -> HandlerFailures.combined(failures)
                            .map(Mono::<Void>error)
                            .orElseGet(Mono::empty)));
        });
    }

    /**
     * Route each event in turn via {@link #route(CloudEvent)}, in iteration order and sequentially.
     *
     * @param cloudEvents The events to dispatch.
     * @return A {@link Mono} that completes when every event has been dispatched.
     */
    protected final Mono<Void> route(Iterable<CloudEvent> cloudEvents) {
        Objects.requireNonNull(cloudEvents, "cloudEvents cannot be null");
        return Flux.fromIterable(cloudEvents)
                .concatMap(this::route)
                .then();
    }

    // Answers for the one registration it was created for. Nothing runs in the background, so registering on a running
    // model starts the subscription there and then. A registration made while the model was stopped never completes,
    // the way the reactor Mongo and durable models park theirs, and a later start hands back its own handle.
    private record RegisteredSubscription(String id, boolean started) implements Subscription {
        @Override
        public Mono<Void> waitUntilStarted() {
            return started ? Mono.empty() : Mono.never();
        }
    }
}
