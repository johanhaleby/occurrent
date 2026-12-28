/*
 * Copyright 2021 Johan Haleby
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

package org.occurrent.subscription.inmemory;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.retry.internal.RetryExecution.Outcome;
import org.occurrent.subscription.DurationToTimeoutConverter;
import org.occurrent.subscription.DurationToTimeoutConverter.Timeout;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.ForwardingSubscription;
import org.occurrent.subscription.api.blocking.internal.UnsettledWorkSubscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.occurrent.retry.internal.RetryExecution.executeReportingOutcome;

/**
 * An in-memory subscription, run by its own worker thread.
 * <p>
 * The subscription is admitted every event it is offered, and its own thread runs the matcher on each one once it is
 * first in line. It keeps them in order, and an event stays first in line until its matcher answers {@code false}, its
 * action returns, or its action throws {@link AttemptNotMade}. Both the matcher and the action are retried by the
 * subscription's {@link RetryStrategy}.
 * <p>
 * When those retries give up, the subscription holds the event until {@link Hold#recover()} is called, and
 * {@link #hold()} returns the held event and the failure. A hold on the action calls no action, but the matcher still
 * runs on the events admitted after the held one. Those it rejects are dropped at once, and those it accepts wait, in
 * order, behind the held one. A hold on the matcher calls nothing more and keeps the events admitted after it.
 * <p>
 * An event whose action throws {@link AttemptNotMade} is dropped, logged at debug, and the subscription goes on to the
 * next one, since this model keeps no position and delivers no event again. A catch-up model wrapping this one withdraws
 * an event only once a cancel, a failed subscribe or a shutdown has forgotten the subscription it belongs to. An
 * {@link AttemptNotMade} thrown by the matcher, or by a callback of the retry strategy, is a failure like any other.
 */
@NullMarked
public class InMemorySubscription implements Subscription, UnsettledWorkSubscription, Runnable {
    private static final Logger log = LoggerFactory.getLogger(InMemorySubscription.class);

    private final String id;
    private final Consumer<CloudEvent> consumer;
    private final Predicate<CloudEvent> matcher;
    private final RetryStrategy retryStrategy;

    /** Lock for the fields below it. The worker never holds it while it calls the matcher, the action or a retry callback. */
    private final Object lock = new Object();
    /** Events the matcher has not answered yet, in the order they were admitted. */
    private final ArrayDeque<CloudEvent> admitted = new ArrayDeque<>();
    /** Events the matcher accepted, in order, waiting for the action. All of them were admitted before those in {@link #admitted}. */
    private final ArrayDeque<CloudEvent> matched = new ArrayDeque<>();
    private long admittedCount;
    private long settledCount;
    private @Nullable Hold hold;
    /** Whether the matcher's retries gave up on the first event in {@link #admitted} while another event was held. */
    private boolean matcherGaveUpWhileHeld;
    /** Each wait for this subscription, with the settled count that ends it. */
    private final Map<DrainWait, Long> drains = new HashMap<>();
    private volatile boolean cancelled;
    private volatile @Nullable Throwable retryCause;
    /**
     * The accept(..) calls that took this subscription part and haven't offered it their whole batch yet, and the
     * hand-overs in {@link #handedOver}.
     */
    private final AtomicInteger offersUnderWay = new AtomicInteger();
    /**
     * Held batches a start or resume handed over, in commit order, not yet in {@link #admitted}. Added without
     * {@link #lock}, and moved to {@link #admitted} ahead of the next event offered.
     */
    private final Queue<Collection<List<CloudEvent>>> handedOver = new ConcurrentLinkedQueue<>();

    /** Counted down once, by whichever of {@link #run()} and {@link #shutdown()} comes first. */
    private final CountDownLatch startSettled = new CountDownLatch(1);

    /** Whether {@link #run()} began before {@link #shutdown()}. Written under {@link #lock} before {@link #startSettled} is counted down. */
    private volatile boolean started;

    InMemorySubscription(String id, Consumer<CloudEvent> consumer, Predicate<CloudEvent> matcher, RetryStrategy retryStrategy) {
        this.id = id;
        this.consumer = consumer;
        this.matcher = matcher;
        this.retryStrategy = retryStrategy;
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public boolean waitUntilStarted(Duration timeout) {
        Timeout safeTimeout = DurationToTimeoutConverter.convertDurationToTimeout(timeout);
        try {
            return startSettled.await(safeTimeout.timeout(), safeTimeout.timeUnit()) && started;
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * The event this subscription holds because its retries gave up, or empty when it holds none. A held subscription
     * calls no action until {@link Hold#recover()} is called, and no matcher either when the hold is on the matcher. A
     * cancelled one holds nothing.
     */
    public Optional<Hold> hold() {
        synchronized (lock) {
            return Optional.ofNullable(hold);
        }
    }

    /**
     * The event held by the in-memory subscription that {@code subscription} stands for, as {@link #hold()} returns
     * it. Use this when an {@link InMemorySubscriptionModel} is the live delegate of a catch-up model, whose
     * {@code subscribe(..)} returns its own handle rather than this subscription. Once the catch-up has handed over,
     * that handle stands for the in-memory subscription that runs it at the moment of the call, and recovering the hold
     * returned here retries the held event on that subscription, with no checkpoint read and no new subscribe.
     *
     * @param subscription A handle {@link InMemorySubscriptionModel} returned, or one a model wrapping it returned.
     * @return The hold, or empty when the subscription holds nothing, or when the handle stands for no in-memory
     * subscription yet, as before a catch-up replay has handed over.
     */
    public static Optional<Hold> holdOf(Subscription subscription) {
        return ForwardingSubscription.find(subscription, InMemorySubscription.class).flatMap(InMemorySubscription::hold);
    }

    @Override
    public boolean hasUnsettledWork() {
        // Read before the counts, since an offer admits its event before it ends
        boolean offering = offersUnderWay.get() > 0;
        synchronized (lock) {
            return !cancelled && (offering || hold != null || settledCount != admittedCount);
        }
    }

    // Called under the model's lifecycle lock, by accept(..) once it has taken this subscription part and by handOver(..)
    void offeringBegins() {
        offersUnderWay.incrementAndGet();
    }

    // Called once accept(..) has offered its whole batch to this subscription, or a hand-over is in admitted
    void offeringEnded() {
        offersUnderWay.decrementAndGet();
    }

    // Called by a start or resume under the model's lifecycle lock. Takes no lock and copies no event, so it costs the same for any number of held events
    void handOver(Collection<List<CloudEvent>> heldBatches) {
        offeringBegins();
        handedOver.add(heldBatches);
    }

    // Called by a start or resume once it has released the lifecycle lock
    void admitHandedOver() {
        synchronized (lock) {
            admitHandedOverUnderLock();
        }
    }

    // Called under the lock before anything else is admitted, so the held events come before those offered after the resume
    private void admitHandedOverUnderLock() {
        Collection<List<CloudEvent>> heldBatches;
        while ((heldBatches = handedOver.poll()) != null) {
            try {
                if (!cancelled) {
                    heldBatches.forEach(this::admit);
                }
            } finally {
                offeringEnded();
            }
        }
    }

    // Called under the lock
    private void admit(List<CloudEvent> batch) {
        admitted.addAll(batch);
        admittedCount += batch.size();
        lock.notifyAll();
    }

    /**
     * The latest failure of the event this subscription is retrying, or empty when no retry is in progress. With the
     * default {@code RetryStrategy} of {@link InMemorySubscriptionModel}, which retries without a limit, a failing
     * event shows up here and never as a {@link #hold()}.
     */
    public Optional<Throwable> retryCause() {
        return Optional.ofNullable(retryCause);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", InMemorySubscription.class.getSimpleName() + "[", "]")
                .add("id='" + id + "'")
                .add("matcher=" + matcher)
                .add("retryStrategy=" + retryStrategy)
                .add("cancelled=" + cancelled)
                .toString();
    }

    /**
     * Admits {@code event}, which this subscription's thread matches once it is first in line. Called on the publishing
     * thread, which runs no matcher, so a matcher that blocks holds up only this subscription.
     */
    void offer(CloudEvent event) {
        synchronized (lock) {
            admitHandedOverUnderLock();
            if (cancelled) {
                return;
            }
            admitted.add(event);
            admittedCount++;
            lock.notifyAll();
        }
    }

    /**
     * The number of events admitted to this subscription and not yet settled, the held one included.
     */
    int queued() {
        synchronized (lock) {
            return admitted.size() + matched.size();
        }
    }

    boolean isHeld() {
        synchronized (lock) {
            return hold != null;
        }
    }

    /**
     * Makes {@code drain} wait for every event admitted so far to settle, or fails it at once when this subscription
     * holds one of them.
     */
    void cover(DrainWait drain) {
        synchronized (lock) {
            if (cancelled || settledCount == admittedCount) {
                return;
            }
            if (hold != null) {
                drain.fail(heldMessage(hold), hold.cause);
                return;
            }
            drain.expect(this);
            drains.put(drain, admittedCount);
        }
    }

    void uncover(DrainWait drain) {
        synchronized (lock) {
            drains.remove(drain);
        }
    }

    void shutdown() {
        synchronized (lock) {
            if (cancelled) {
                return;
            }
            cancelled = true;
            // A subscription that never ran has now settled as not started. One that ran already settled, and this is a no-op.
            startSettled.countDown();
            String message = "Subscription " + id + " was cancelled with " + (admittedCount - settledCount) + " admitted event(s) not processed.";
            drains.keySet().forEach(drain -> drain.fail(message, null));
            drains.clear();
            admitted.clear();
            matched.clear();
            hold = null;
            retryCause = null;
            lock.notifyAll();
        }
    }

    @Override
    public void run() {
        // Start and shutdown() are decided under one lock, so exactly one of them wins. A subscription cancelled before
        // it ran never reports started, and one that started keeps reporting it after a later cancel.
        synchronized (lock) {
            if (cancelled) {
                return;
            }
            started = true;
            startSettled.countDown();
        }
        while (true) {
            CloudEvent next;
            boolean actionDue;
            @Nullable Hold behind;
            synchronized (lock) {
                while (!cancelled && !isActionDue() && !isMatcherDue()) {
                    try {
                        lock.wait();
                    } catch (InterruptedException ignored) {
                        // Only a cancel ends the worker, and a cancel wakes it
                    }
                }
                if (cancelled) {
                    return;
                }
                // The action goes first, so with no hold the matcher runs only once every accepted event was handled
                actionDue = isActionDue();
                next = actionDue ? matched.getFirst() : admitted.getFirst();
                behind = hold;
            }
            if (actionDue) {
                handle(next);
            } else {
                match(next, behind);
            }
        }
    }

    // Called under "lock"
    private boolean isActionDue() {
        return hold == null && !matched.isEmpty();
    }

    // Called under "lock". A hold on the action stops only the action, so the events behind the held one are still
    // filtered and those the matcher rejects settle at once. A hold on the matcher stops the matcher too.
    private boolean isMatcherDue() {
        return !admitted.isEmpty() && !matcherGaveUpWhileHeld && (hold == null || hold.stage == Stage.HANDLING);
    }

    // "behind" is the hold on the action this match started behind, or null. Once that hold is recovered the match
    // stops at its next retry, so the held event's action runs before this event can be held.
    private void match(CloudEvent next, @Nullable Hold behind) {
        Outcome<Boolean> outcome = executeReportingOutcome(__ -> recordingFailure(() -> matcher.test(next)), () -> stillBehind(behind), retryStrategy);
        switch (outcome) {
            case Outcome.Returned<Boolean> returned -> {
                warnIfHookFailed(next, returned.afterRetryHookFailure());
                if (returned.value()) {
                    markMatched();
                } else {
                    settle(admitted);
                }
            }
            case Outcome.Withdrawn<Boolean> withdrawn -> matcherGaveUp(next, behind, withdrawn.withdrawal());
            case Outcome.GaveUp<Boolean> gaveUp -> matcherGaveUp(next, behind, gaveUp.cause());
            case Outcome.Stopped<Boolean> stopped -> matchAgainLater();
        }
    }

    private boolean stillBehind(@Nullable Hold behind) {
        synchronized (lock) {
            return !cancelled && hold == behind;
        }
    }

    // The event stays first among those the matcher has not answered, so it is matched again in its place
    private void matchAgainLater() {
        synchronized (lock) {
            if (!cancelled) {
                retryCause = null;
            }
        }
    }

    private void matcherGaveUp(CloudEvent next, @Nullable Hold behind, Throwable cause) {
        synchronized (lock) {
            if (cancelled) {
                return;
            }
            if (hold != behind) {
                // The hold this match started behind was recovered during its last attempt, so the event is matched again instead
                retryCause = null;
                return;
            }
            if (hold != null) {
                // The hold stays on the held event, and this event is matched again after the hold is recovered
                matcherGaveUpWhileHeld = true;
                retryCause = null;
                log.error("The retries of the matcher of subscription {} gave up on event {} while it holds event {}. The event is matched again once the hold is recovered.", id, next.getId(), hold.event.getId(), cause);
                return;
            }
        }
        enterHold(next, Stage.MATCHING, cause);
    }

    private void handle(CloudEvent head) {
        Outcome<@Nullable Object> outcome = executeReportingOutcome(__ -> recordingFailure(() -> {
            consumer.accept(head);
            return null;
        }), this::stillWanted, retryStrategy);
        switch (outcome) {
            case Outcome.Returned<@Nullable Object> returned -> {
                settle(matched);
                warnIfHookFailed(head, returned.afterRetryHookFailure());
            }
            case Outcome.Withdrawn<@Nullable Object> withdrawn -> {
                // A wrapping model withdrew the event, as a catch-up model does once a cancel or shutdown has
                // forgotten the subscription. Nothing here stores a position or delivers it again.
                settle(matched);
                log.debug("Event {} of subscription {} was withdrawn before its action was called: {}", head.getId(), id, withdrawn.withdrawal().getMessage());
            }
            case Outcome.GaveUp<@Nullable Object> gaveUp -> enterHold(head, Stage.HANDLING, gaveUp.cause());
            case Outcome.Stopped<@Nullable Object> stopped -> {
            }
        }
    }

    private <T extends @Nullable Object> T recordingFailure(Supplier<T> call) {
        try {
            return call.get();
        } catch (Throwable e) {
            retryCause = e;
            throw e;
        }
    }

    private boolean stillWanted() {
        return !cancelled;
    }

    private void markMatched() {
        synchronized (lock) {
            if (!cancelled) {
                matched.add(admitted.removeFirst());
            }
        }
    }

    private void settle(ArrayDeque<CloudEvent> line) {
        synchronized (lock) {
            // A cancel discards whatever the claimed call returned
            if (cancelled) {
                return;
            }
            line.removeFirst();
            settledCount++;
            retryCause = null;
            drains.entrySet().removeIf(entry -> {
                if (entry.getValue() > settledCount) {
                    return false;
                }
                entry.getKey().settled(this);
                return true;
            });
        }
    }

    private void enterHold(CloudEvent head, Stage stage, Throwable cause) {
        Hold entered = new Hold(this, stage, head, cause);
        synchronized (lock) {
            if (cancelled) {
                return;
            }
            hold = entered;
            retryCause = null;
            String message = heldMessage(entered);
            drains.keySet().forEach(drain -> drain.fail(message, cause));
            drains.clear();
        }
        log.error("Subscription {} holds event {} because the retries of its {} gave up. It handles no more events until the hold is recovered.", id, head.getId(), stage.description, cause);
    }

    private void warnIfHookFailed(CloudEvent head, @Nullable Throwable hookFailure) {
        if (hookFailure != null) {
            log.warn("The after-retry listener of subscription {} threw once event {} succeeded. The success stands.", id, head.getId(), hookFailure);
        }
    }

    private Recovery recover(Hold observed) {
        synchronized (lock) {
            if (cancelled) {
                return Recovery.CANCELLED;
            }
            // A hold is only ever cleared by a recovery or a cancel, so one that is not current was recovered already
            if (hold != observed) {
                return Recovery.ALREADY_REQUESTED;
            }
            hold = null;
            matcherGaveUpWhileHeld = false;
            lock.notifyAll();
            return Recovery.ACCEPTED;
        }
    }

    private static String heldMessage(Hold hold) {
        return "Subscription " + hold.subscription.id + " holds event " + hold.event.getId() + " because the retries of its "
                + hold.stage.description + " gave up. Call recover() on the subscription's hold() once the cause is fixed.";
    }

    /**
     * The part of the work on an event that failed.
     */
    public enum Stage {
        /** The subscription filter's matcher threw. */
        MATCHING("matcher"),
        /** The action threw. */
        HANDLING("action");

        private final String description;

        Stage(String description) {
            this.description = description;
        }
    }

    /**
     * What a call of {@link Hold#recover()} did.
     */
    public enum Recovery {
        /** The subscription retries the held event with a fresh round of its retry strategy. */
        ACCEPTED,
        /** An earlier call already recovered this hold. */
        ALREADY_REQUESTED,
        /** The subscription was cancelled, so nothing is retried. */
        CANCELLED
    }

    /**
     * An event that one subscription holds because the retries of its matcher or its action gave up. The hold belongs
     * to the subscription instance it came from, so recovering it never acts on a later subscription with the same id.
     */
    public static final class Hold {
        private final InMemorySubscription subscription;
        private final Stage stage;
        private final CloudEvent event;
        private final Throwable cause;

        private Hold(InMemorySubscription subscription, Stage stage, CloudEvent event, Throwable cause) {
            this.subscription = subscription;
            this.stage = stage;
            this.event = event;
            this.cause = cause;
        }

        public String subscriptionId() {
            return subscription.id;
        }

        public Stage stage() {
            return stage;
        }

        /**
         * The held event. The events admitted after it wait behind it.
         */
        public CloudEvent event() {
            return event;
        }

        /**
         * What the last attempt threw, after the retry strategy's error mapper, or what a callback of the retry
         * strategy threw.
         */
        public Throwable cause() {
            return cause;
        }

        /**
         * Retries the held event with a fresh round of the subscription's retry strategy, at the stage that failed. An
         * event the matcher already accepted goes straight to the action.
         *
         * @return {@link Recovery#ACCEPTED} for the first call, {@link Recovery#ALREADY_REQUESTED} for a later one, and
         * {@link Recovery#CANCELLED} once the subscription is cancelled.
         */
        public Recovery recover() {
            return subscription.recover(this);
        }

        @Override
        public String toString() {
            return new StringJoiner(", ", Hold.class.getSimpleName() + "[", "]")
                    .add("subscriptionId='" + subscription.id + "'")
                    .add("stage=" + stage)
                    .add("eventId='" + event.getId() + "'")
                    .add("cause=" + cause)
                    .toString();
        }
    }
}
