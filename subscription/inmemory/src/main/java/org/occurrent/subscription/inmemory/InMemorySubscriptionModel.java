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
import jakarta.annotation.PreDestroy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.blocking.internal.AdmitsUnderCommitLock;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.DurationToTimeoutConverter.Timeout;
import org.occurrent.subscription.DurationToTimeoutConverter;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilterMatcher;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.internal.ProcessLocalSubscriptions;
import org.occurrent.subscription.inmemory.internal.WorkerThreads;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * An in-memory subscription model, fed by the listener of an {@code InMemoryEventStore}.
 * <p>
 * A subscription gets only the events written while this model runs and the subscription isn't paused. An event
 * written while this model is stopped, or while the subscription is paused, stays in the store and is never handed to
 * the subscription, and neither {@link #start(boolean)} nor {@link #resumeSubscription(String)} brings it back. To
 * handle those events, use a {@code CatchupThenPushSubscriptionModel} built on the store, with a
 * {@code PushSubscriptionModel} as the store's listener.
 * <p>
 * Pass the model itself to the store, as in {@code new InMemoryEventStore(model)}. The store then admits a write's
 * events to the subscriptions before the write returns, so pausing a subscription after the write returned doesn't
 * keep them from it. Passing {@code model::accept}, or a lambda that calls the model, makes it an ordinary listener to
 * the store, and a write can then return before its events are admitted. The store calls an override of
 * {@link #accept(List)} like any other listener, and a pause after the write still doesn't keep the events from the
 * subscription when the override calls {@code super.accept} on the thread the store calls it on. A subscription that
 * ran when the write was committed, and is paused or stopped by the time the override calls {@code super.accept}, gets
 * the write's events once {@link #resumeSubscription(String)} or {@link #start(boolean) start(true)} resumes it.
 * <p>
 * Each subscription runs on its own platform thread and keeps the events admitted to it, however many, until each one
 * settles. A subscription whose retries give up on an event holds it, as {@link InMemorySubscription} describes, and the
 * other subscriptions go on.
 * <p>
 * A {@code CompetingConsumerSubscriptionModel} built on this model throws when a subscription would compete for its
 * lease, since a consumer that takes the lease over gets none of the events the previous owner had not handled. A
 * subscription whose {@code StartAt} answers {@code null} for the competing consumer model doesn't compete, and runs
 * on every node.
 */
@NullMarked
public class InMemorySubscriptionModel implements SubscriptionModel, IntrospectableSubscriptions, ProcessLocalSubscriptions, AdmitsUnderCommitLock {

    /** How long {@link #shutdown()} waits for the worker threads to end before it interrupts them. */
    private static final long WORKER_SHUTDOWN_GRACE_NANOS = TimeUnit.SECONDS.toNanos(5);

    /**
     * Lock for every change to which subscriptions exist or are paused, and for the choice of the subscriptions a
     * batch is offered to, so a batch reaches each subscription wholly before or wholly after such a
     * change.
     */
    private final Object lifecycle = new Object();
    private final ConcurrentMap<String, InMemorySubscription> subscriptions;
    private final ConcurrentMap<String, Boolean> pausedSubscriptions;
    // Used only under the lifecycle lock. The batches each paused subscription holds until it is resumed, in commit order
    private final Map<InMemorySubscription, SortedMap<Long, List<CloudEvent>>> heldBatches = new IdentityHashMap<>();
    // Used only under the lifecycle lock. The number of the latest recorded commit
    private long recordedCommits = 0;
    private final Set<Thread> workers = ConcurrentHashMap.newKeySet();
    private final RetryStrategy retryStrategy;
    private final WorkerThreads workerThreads;

    private volatile boolean shutdown = false;
    private volatile boolean running = true;
    private final DataFieldReader dataFieldReader;
    // Whether a subclass overrides accept, whose code must not run under the store's commit lock
    private final boolean acceptOverridden;
    // The commit this thread is calling the accept override with, set only while that call runs
    private final ThreadLocal<RecordedCommit> delivering = new ThreadLocal<>();


    /**
     * Create a new {@link InMemorySubscriptionModel} with a retry strategy with fixed delay of 200 millis and no limit
     * on the number of attempts.
     */
    public InMemorySubscriptionModel() {
        this(RetryStrategy.fixed(200));
    }

    /**
     * Create a new {@link InMemorySubscriptionModel} with the supplied {@link RetryStrategy}.
     */
    public InMemorySubscriptionModel(RetryStrategy retryStrategy) {
        this(retryStrategy, DataFieldReader.refusing());
    }

    /**
     * Create a new {@link InMemorySubscriptionModel} with the same defaults as {@link #InMemorySubscriptionModel()},
     * that can also answer a subscription filter on a {@code data} payload field by reading it through
     * {@code dataFieldReader}. Occurrent ships a Jackson-backed one in
     * {@code occurrent-common-inmemory-filter-matching-jackson}.
     */
    public InMemorySubscriptionModel(DataFieldReader dataFieldReader) {
        this(RetryStrategy.fixed(200), dataFieldReader);
    }

    /**
     * Create an instance of {@link InMemorySubscriptionModel} that can answer a subscription filter on a
     * {@code data} payload field by reading it through the supplied reader. Without one, such a filter is refused
     * rather than silently matching nothing.
     *
     * @param retryStrategy   The retry strategy for both the matcher and the action of each subscription
     * @param dataFieldReader Reads a field out of an event's payload. Occurrent ships a Jackson-backed one in
     *                        {@code occurrent-common-inmemory-filter-matching-jackson}.
     */
    public InMemorySubscriptionModel(RetryStrategy retryStrategy, DataFieldReader dataFieldReader) {
        this(retryStrategy, dataFieldReader, WorkerThreads.platform());
    }

    /**
     * For Occurrent's own tests, which need to delay a subscription's worker thread or wait for it to end.
     */
    protected InMemorySubscriptionModel(RetryStrategy retryStrategy, DataFieldReader dataFieldReader, WorkerThreads workerThreads) {
        if (retryStrategy == null) {
            throw new IllegalArgumentException(RetryStrategy.class.getSimpleName() + " cannot be null");
        } else if (dataFieldReader == null) {
            throw new IllegalArgumentException(DataFieldReader.class.getSimpleName() + " cannot be null");
        } else if (workerThreads == null) {
            throw new IllegalArgumentException(WorkerThreads.class.getSimpleName() + " cannot be null");
        }
        this.retryStrategy = retryStrategy;
        this.dataFieldReader = dataFieldReader;
        this.workerThreads = workerThreads;
        this.subscriptions = new ConcurrentHashMap<>();
        this.pausedSubscriptions = new ConcurrentHashMap<>();
        this.acceptOverridden = overridesAccept(getClass());
    }

    private static boolean overridesAccept(Class<?> modelType) {
        try {
            return modelType.getMethod("accept", List.class).getDeclaringClass() != InMemorySubscriptionModel.class;
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, startAt, action, false);
    }

    /**
     * Holds the subscription paused as a subscription made while this model is stopped. It is given the events fed to
     * this model once {@link #resumeSubscription(String)} or {@link #start(boolean) start(true)} resumes it.
     */
    @Override
    public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, startAt, action, true);
    }

    private Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, boolean holdPaused) {
        requireSubscribable(subscriptionId);
        if (action == null) {
            throw new IllegalArgumentException("action cannot be null");
        } else if (startAt == null) {
            throw new IllegalArgumentException(StartAt.class.getSimpleName() + " cannot be null");
        }

        // Resolved before taking the lifecycle lock, since a dynamic StartAt runs caller code that may wait for a write,
        // and every write needs that lock in accept
        StartAt startAtToUse = startAt.get(new SubscriptionModelContext(InMemorySubscriptionModel.class));
        if (startAtToUse == null || (!startAtToUse.isNow() && !startAtToUse.isDefault())) {
            throw new UnsupportedStartAtException(startAt, InMemorySubscriptionModel.class.getSimpleName() + " only supports starting from 'now' and 'default' (StartAt.now() or StartAt.subscriptionModelDefault())");
        }

        final Predicate<CloudEvent> matcher = SubscriptionFilterMatcher.matcherFor(filter, dataFieldReader);

        InMemorySubscription subscription = new InMemorySubscription(subscriptionId, action, matcher, retryStrategy);
        // Asked for before taking the lifecycle lock, since WorkerThreads may run caller code that writes to the store,
        // and a write takes this lock in accept while it holds the store's own
        Thread worker = newWorker(subscription);
        synchronized (lifecycle) {
            try {
                // Checked again, since a shutdown or a subscribe with the same id may have come in meanwhile
                requireSubscribable(subscriptionId);
            } catch (Throwable e) {
                subscription.shutdown();
                throw e;
            }
            start(worker, subscription);
            // Published only once its worker runs, so a worker that fails to start leaves no subscription and admits nothing
            subscriptions.put(subscriptionId, subscription);
            if (!running || holdPaused) {
                pausedSubscriptions.put(subscriptionId, true);
            }
            return subscription;
        }
    }

    private void requireSubscribable(String subscriptionId) {
        if (shutdown) {
            throw new IllegalStateException("Cannot subscribe when shutdown");
        } else if (subscriptionId == null) {
            throw new IllegalArgumentException("subscriptionId cannot be null");
        } else if (isKnown(subscriptionId)) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        }
    }

    private Thread newWorker(InMemorySubscription subscription) {
        try {
            return workerThreads.newWorker(subscription.id(), () -> {
                try {
                    subscription.run();
                } finally {
                    workers.remove(Thread.currentThread());
                }
            });
        } catch (Throwable e) {
            // Settles the start as not started for anyone holding the instance
            subscription.shutdown();
            throw e;
        }
    }

    private void start(Thread worker, InMemorySubscription subscription) {
        workers.add(worker);
        try {
            worker.start();
        } catch (Throwable e) {
            workers.remove(worker);
            // Settles the start as not started for anyone holding the instance
            subscription.shutdown();
            throw e;
        }
    }

    @Override
    public void cancelSubscription(String subscriptionId) {
        // Shut down too, so its thread stops handing the events it had admitted to the action and the id is not served
        // by two threads once it is subscribed again
        synchronized (lifecycle) {
            InMemorySubscription subscription = subscriptions.remove(subscriptionId);
            if (subscription != null) {
                subscription.shutdown();
                heldBatches.remove(subscription);
            }
            pausedSubscriptions.remove(subscriptionId);
        }
    }

    /**
     * Admits {@code cloudEvents} to every subscription that is not paused, while this model runs. A held subscription
     * still admits them, behind the event it holds.
     * <p>
     * The subscriptions that take part are those not paused when this is called, and each of them is offered the whole
     * batch, even if it is paused while the batch is offered. A subscription subscribed or resumed meanwhile is offered
     * none of it. An {@code InMemoryEventStore} given this model as its listener admits a write's events in the same
     * way while it commits the write, without calling this method, so for a write to that store they are the
     * subscriptions not paused when the write was committed.
     * <p>
     * An override of this method gets its commits from that store once it has released its commit lock, in commit
     * order, so a write can return before the override gets its events. While the store calls the override, a call to
     * {@code super.accept} on the same thread with the same list the override was given admits the events to the
     * subscriptions not paused when the write was committed. One of them that is paused by then, as {@link #stop()}
     * pauses every subscription, gets the events once {@link #resumeSubscription(String)} or
     * {@link #start(boolean) start(true)} resumes it, ahead of any event admitted after the resume. A subscription
     * cancelled since the commit gets none of them, and neither does a new subscription with the same id.
     * Any other call to {@code super.accept} admits its events to the subscriptions not paused when it is called, for
     * example a call from another thread, a call with a copy of the list, or a call with the events of another store
     * the override writes to.
     * <p>
     * The calling thread runs no filter. Each subscription's own thread applies its filter to an event once that event
     * is first in line, under the subscription's retry strategy, so a filter that blocks holds up only its own
     * subscription. An event the filter rejects settles there and never reaches the action. While a subscription holds
     * an event whose action failed, its filter still runs on the events behind it, until the filter's own retries give
     * up on one of them. While it holds one whose filter failed, the events behind it wait unfiltered until the hold is recovered.
     */
    @Override
    public void accept(List<CloudEvent> cloudEvents) {
        RecordedCommit commit = delivering.get();
        // Compared by identity, so the events of another store the override writes to go to the subscriptions not paused now
        admit(cloudEvents, commit != null && commit.cloudEvents() == cloudEvents ? commit : null);
    }

    /**
     * Internal, not part of the public API. Admits {@code cloudEvents} as {@link #accept(List)} does, for an
     * {@code InMemoryEventStore} that still holds its commit lock, and returns {@code null}. When a subclass overrides
     * {@link #accept(List)} it admits nothing. It records the subscriptions not paused now and returns the call to the
     * override, which the store runs once the lock is released.
     */
    @Override
    public final @Nullable Runnable admitUnderCommitLock(List<CloudEvent> cloudEvents) {
        if (!acceptOverridden) {
            admit(cloudEvents, null);
            return null;
        }
        RecordedCommit commit;
        synchronized (lifecycle) {
            commit = new RecordedCommit(++recordedCommits, cloudEvents, notPaused());
        }
        return () -> callOverride(cloudEvents, commit);
    }

    private void callOverride(List<CloudEvent> cloudEvents, RecordedCommit commit) {
        RecordedCommit outer = delivering.get();
        delivering.set(commit);
        try {
            accept(cloudEvents);
        } finally {
            if (outer == null) {
                delivering.remove();
            } else {
                delivering.set(outer);
            }
        }
    }

    private void admit(List<CloudEvent> cloudEvents, @Nullable RecordedCommit commit) {
        List<CloudEvent> batch = List.copyOf(cloudEvents);
        if (batch.isEmpty()) {
            return;
        }
        List<InMemorySubscription> takingPart;
        synchronized (lifecycle) {
            if (commit == null) {
                takingPart = notPaused();
            } else {
                takingPart = new ArrayList<>();
                for (InMemorySubscription subscription : stillSubscribed(commit)) {
                    if (isAdmitting(subscription.id())) {
                        takingPart.add(subscription);
                    } else {
                        // Paused or stopped since the commit, so it gets the batch once resumed
                        heldBatches.computeIfAbsent(subscription, ignored -> new TreeMap<>()).put(commit.sequence(), batch);
                    }
                }
            }
            // Under the lock, so a pause that returns before this sees the subscription as offered to
            takingPart.forEach(InMemorySubscription::offeringBegins);
        }
        // Offered outside the lifecycle lock, and a cancelled subscription drops what it is offered
        int ended = 0;
        try {
            for (InMemorySubscription subscription : takingPart) {
                try {
                    batch.forEach(subscription::offer);
                } finally {
                    subscription.offeringEnded();
                    ended++;
                }
            }
        } finally {
            // An offer that threw ends the call, so the subscriptions after it are offered nothing
            takingPart.subList(ended, takingPart.size()).forEach(InMemorySubscription::offeringEnded);
        }
    }

    // Called under the lifecycle lock
    private List<InMemorySubscription> notPaused() {
        if (!running) {
            return List.of();
        }
        return subscriptions.values().stream()
                .filter(subscription -> !pausedSubscriptions.containsKey(subscription.id()))
                .toList();
    }

    // Called under the lifecycle lock. Skips a subscription cancelled or replaced since the commit
    private List<InMemorySubscription> stillSubscribed(RecordedCommit commit) {
        return commit.subscriptions().stream()
                .filter(subscription -> subscriptions.get(subscription.id()) == subscription)
                .toList();
    }

    // The commit's number, the batch the store hands the override for it, and the subscriptions not paused when it was committed
    private record RecordedCommit(long sequence, List<CloudEvent> cloudEvents, List<InMemorySubscription> subscriptions) {
    }

    /**
     * Block until every subscription has settled the events admitted to it so far, so a test can write events and then
     * assert on the read model without polling the assertion.
     * <p>
     * The wait covers the subscriptions that exist and the events admitted to them at the moment it is called, the one
     * each subscription is working on included. Events admitted later do not extend it. An event settles when the
     * subscription's filter rejects it, its action returns, or its action throws {@code AttemptNotMade}. A normal return
     * says nothing more about what the action did with it.
     * <p>
     * Pausing does not exclude a subscription from the wait. A pause only stops {@code accept(...)} from admitting
     * anything new, and the subscription's own thread keeps settling whatever was already admitted. A handler that keeps
     * throwing is retried by the subscription's {@code RetryStrategy}, and this waits for those retries, which is why it
     * takes a timeout. The wait doesn't cover the events a paused subscription gets only once it is resumed, as
     * {@link #accept(List)} describes.
     * <p>
     * This exists because delivery here is asynchronous. {@code accept(...)} admits on the caller's thread and the
     * subscription's own thread runs the handler. It has no equivalent on a change-stream model, where the cursor is
     * unbounded and there is no point at which everything written has arrived.
     * <p>
     * Returning normally is the only way this reports success, so the usual "wait, then assert" shape cannot fall
     * through a timeout into the assertion. A timeout throws and names the subscriptions still busy, with the latest
     * failure of any that are retrying.
     *
     * @param timeout How long to wait.
     * @throws IllegalStateException If a covered subscription holds an event, with the hold's cause as the cause, if a
     *                               covered subscription is cancelled before it settles its events, if the timeout
     *                               expires first, or if the waiting thread is interrupted.
     */
    public void waitUntilAllEventsProcessed(Duration timeout) {
        Timeout safeTimeout = DurationToTimeoutConverter.convertDurationToTimeout(timeout);
        long timeoutNanos = safeTimeout.timeUnit().toNanos(safeTimeout.timeout());
        DrainWait drain = new DrainWait();
        List<InMemorySubscription> covered;
        synchronized (lifecycle) {
            covered = List.copyOf(subscriptions.values());
            covered.forEach(subscription -> subscription.cover(drain));
        }
        List<InMemorySubscription> stillBusy;
        try {
            stillBusy = drain.await(timeoutNanos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for " + InMemorySubscriptionModel.class.getSimpleName()
                    + " to process all events.", e);
        } finally {
            covered.forEach(subscription -> subscription.uncover(drain));
        }
        if (!stillBusy.isEmpty()) {
            throw new IllegalStateException("Timed out after " + timeout + " waiting for "
                    + InMemorySubscriptionModel.class.getSimpleName() + " to process all events. Still processing: "
                    + describe(stillBusy) + ".");
        }
    }

    private static String describe(List<InMemorySubscription> busy) {
        return busy.stream()
                .sorted(Comparator.comparing(InMemorySubscription::id))
                .map(subscription -> subscription.id() + subscription.retryCause().map(cause -> " (retrying after " + cause + ")").orElse(""))
                .collect(Collectors.joining(", "));
    }

    /**
     * Block until every subscription has handled the events fed to it so far, waiting up to 10 seconds.
     *
     * @throws IllegalStateException If the wait expires before every subscription is done, or if the waiting thread is
     *                               interrupted.
     * @see #waitUntilAllEventsProcessed(Duration)
     */
    public void waitUntilAllEventsProcessed() {
        waitUntilAllEventsProcessed(Duration.ofSeconds(10));
    }

    /**
     * Cancels every subscription, then waits up to five seconds for their worker threads to end and interrupts the ones
     * still running. A worker that calls this from its own action is not waited for.
     */
    @PreDestroy
    @Override
    public void shutdown() {
        synchronized (lifecycle) {
            shutdown = true;
            subscriptions.values().forEach(InMemorySubscription::shutdown);
            subscriptions.clear();
            pausedSubscriptions.clear();
            heldBatches.clear();
        }
        awaitWorkers();
    }

    private void awaitWorkers() {
        long start = System.nanoTime();
        for (Thread worker : List.copyOf(workers)) {
            if (worker == Thread.currentThread()) {
                continue;
            }
            long remaining = WORKER_SHUTDOWN_GRACE_NANOS - (System.nanoTime() - start);
            try {
                if (remaining > 0) {
                    TimeUnit.NANOSECONDS.timedJoin(worker, remaining);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (worker.isAlive()) {
                worker.interrupt();
            }
        }
    }

    @Override
    public Set<String> subscriptionIds() {
        return Set.copyOf(subscriptions.keySet());
    }

    @Override
    public void stop() {
        synchronized (lifecycle) {
            running = false;
            subscriptions.values().forEach(subscription -> pausedSubscriptions.put(subscription.id(), true));
        }
    }

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        List<InMemorySubscription> handedOver;
        synchronized (lifecycle) {
            running = true;
            if (resumeSubscriptionsAutomatically) {
                pausedSubscriptions.clear();
            }
            handedOver = handOverHeldBatches();
        }
        handedOver.forEach(InMemorySubscription::admitHandedOver);
    }

    // Called under the lifecycle lock, so a subscription gets its held batches before anything admitted after its resume.
    // It copies no event, so a write waiting on the lock waits the same however many events are held.
    private List<InMemorySubscription> handOverHeldBatches() {
        List<InMemorySubscription> handedOver = new ArrayList<>();
        for (InMemorySubscription subscription : List.copyOf(heldBatches.keySet())) {
            if (!isAdmitting(subscription.id())) {
                continue;
            }
            subscription.handOver(heldBatches.remove(subscription).values());
            handedOver.add(subscription);
        }
        return handedOver;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * {@code false} while the subscription holds an event, as well as while it is paused, unknown or this model is
     * stopped.
     */
    @Override
    public boolean isRunning(String subscriptionId) {
        if (!running || pausedSubscriptions.containsKey(subscriptionId)) {
            return false;
        }
        InMemorySubscription subscription = subscriptions.get(subscriptionId);
        return subscription != null && !subscription.isHeld();
    }

    private boolean isAdmitting(String subscriptionId) {
        return running && subscriptions.containsKey(subscriptionId) && !pausedSubscriptions.containsKey(subscriptionId);
    }

    /**
     * Whether the subscription is paused by {@link #pauseSubscription(String)}, {@link #stop()} or
     * {@link #subscribePaused(String, SubscriptionFilter, StartAt, Consumer)}. A held event does not pause a
     * subscription.
     */
    @Override
    public boolean isPaused(String subscriptionId) {
        return pausedSubscriptions.containsKey(subscriptionId);
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        List<InMemorySubscription> handedOver;
        InMemorySubscription resumed;
        synchronized (lifecycle) {
            requireKnown(subscriptionId);
            if (!isPaused(subscriptionId)) {
                throw new SubscriptionAlreadyRunningException(subscriptionId);
            }
            running = true;
            pausedSubscriptions.remove(subscriptionId);
            handedOver = handOverHeldBatches();
            resumed = subscriptions.get(subscriptionId);
        }
        handedOver.forEach(InMemorySubscription::admitHandedOver);
        return resumed;
    }

    @Override
    public void pauseSubscription(String subscriptionId) {
        synchronized (lifecycle) {
            requireKnown(subscriptionId);
            // A held subscription can be paused too, which stops admitting events behind the held one
            if (!isRunning(subscriptionId) && !isAdmitting(subscriptionId)) {
                throw new SubscriptionNotRunningException(subscriptionId);
            }
            pausedSubscriptions.put(subscriptionId, true);
        }
    }

    private boolean isKnown(String subscriptionId) {
        return subscriptions.containsKey(subscriptionId) || pausedSubscriptions.containsKey(subscriptionId);
    }

    // Separates "no such subscription here" from "wrong state for this call", which a caller holding several models
    // needs in order to tell "keep looking" from "this is the owner and the answer is no".
    private void requireKnown(String subscriptionId) {
        if (!isKnown(subscriptionId)) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", InMemorySubscriptionModel.class.getSimpleName() + "[", "]")
                .add("subscriptions=" + subscriptions)
                .add("pausedSubscriptions=" + pausedSubscriptions)
                .add("retryStrategy=" + retryStrategy)
                .add("shutdown=" + shutdown)
                .add("running=" + running)
                .toString();
    }
}
