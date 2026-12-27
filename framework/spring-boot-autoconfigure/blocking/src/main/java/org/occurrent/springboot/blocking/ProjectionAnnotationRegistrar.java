/*
 *
 *  Copyright 2024 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.springboot.blocking;

import kotlin.Unit;
import kotlin.jvm.functions.Function2;
import org.jspecify.annotations.Nullable;
import org.occurrent.annotation.ResumeBehavior;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.dcb.blocking.DcbSubscriptions;
import org.occurrent.dsl.projection.AppliedAppendRecorder;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.projection.DcbProjection;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.projection.blocking.ProjectionRunner;
import org.occurrent.dsl.projection.blocking.Projections;
import org.occurrent.dsl.projection.blocking.RecordingMaterializedView;
import org.occurrent.dsl.projection.blocking.internal.LiveOnlyFeedActivation;
import org.occurrent.dsl.projection.internal.ProjectionFilters;
import org.occurrent.dsl.subscription.blocking.StreamSubscriptions;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.internal.StartupSubscribes;
import org.occurrent.springboot.common.internal.AppliedAppendRecordingRegistry;
import org.occurrent.springboot.common.internal.PolledCatchupSignals;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.occurrent.springboot.common.SubscriptionResumePoints;
import org.occurrent.springboot.common.OccurrentProperties.SubscriptionProperties.CatchupThenLiveProperties;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.internal.SubscriptionAnnotations;
import org.occurrent.springboot.common.internal.HandlerScan;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.DcbStartAt;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.CancellableSubscriptions;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.context.ApplicationContext;
import org.springframework.data.repository.CrudRepository;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.occurrent.subscription.StreamSubscriptionFilter.filter;

/**
 * Registers {@code @Projection} factory methods: resolves the read-model store, routes push/domain-push feeds, and
 * subscribes the materialized view. Invoked from the coordinator's {@code afterSingletonsInstantiated}, after all
 * subscription ids are collected. Domain-push feeds registered here are caught up once through
 * {@link #catchUpCollectedFeeds()} after all projections are registered.
 */
class ProjectionAnnotationRegistrar {

    private static final Logger log = LoggerFactory.getLogger(ProjectionAnnotationRegistrar.class);

    // How long close() waits for the catch-ups it started itself, after the push models have already stopped theirs.
    // Long enough for a replay to notice the stop at its next event, short enough that a parked fold cannot hold a
    // closing context open.
    private static final Duration SHUTDOWN_CATCHUP_TIMEOUT = Duration.ofSeconds(5);
    // How often a background domain-feed catch-up that failed on an interrupt is retried, and how long it waits before
    // the first retry. Each retry waits twice as long as the one before it. The same values as
    // CatchupThenPushSubscriptionModel uses.
    private static final int MAX_RETRIES_AFTER_INTERRUPTED_FAILURE = 3;
    private static final Duration FIRST_RETRY_DELAY_AFTER_INTERRUPTED_FAILURE = Duration.ofMillis(100);

    private final ApplicationContext applicationContext;
    private final StartPositionSupport startPositionSupport;
    private final StartupSubscribes startupSubscribes;
    // Resolves the competing-consumer strategy lazily, on the first checkpoint write a catch-up-then-push projection
    // makes, so this registrar does not force the strategy bean into existence while singletons are still being
    // instantiated (ADR 116).
    private final CompetingConsumerCheckpointWriteVersionSource writeVersionSource;
    // Domain-push feeds collected during projection registration, caught up once after every projection is registered.
    // A list rather than a set now that a feed carries one projection: each entry is one projection's catch-up, and
    // each carries its own startupMode, so there is nothing left to de-duplicate.
    // Concurrent and drained by polling rather than by iterating and then clearing. Two lazily built beans can
    // register on two threads at once, an unsynchronised append can drop an entry, and a dropped entry here is a
    // feed that never catches up. Iterate-then-clear drops one just as surely, since an entry added between the
    // two is cleared without being processed.
    private final Queue<DomainFeedCatchUp> domainFeedsToCatchUp = new ConcurrentLinkedQueue<>();
    // Push catch-up models created here, kept so the context can stop their replay threads on the way down.
    private final Queue<CatchupThenPushSubscriptionModel> pushModels = new ConcurrentLinkedQueue<>();
    // One cancel per catchup = NONE subscription made on a push feed bean, run by close(). That bean can belong to a
    // parent context, where it keeps running after this context has closed.
    private final Queue<Runnable> bareFeedCancellations = new ConcurrentLinkedQueue<>();
    // Catch-ups this registrar started on a thread of its own, plus how to stop each one. Concurrent because under
    // occurrent.subscription.mode = manual these are added from whichever thread calls ManualStartPushSources.start,
    // which can run long after refresh and alongside close().
    private final Queue<BackgroundCatchUp> backgroundCatchUps = new ConcurrentLinkedQueue<>();
    // The CatchUpWanted key of every register(..) call this registrar makes on a DomainEventFeed for a catching-up
    // projection, withdrawn by close(), see registeredForCatchUp. Kept rather than drained, since a feed's catch-up can
    // be asked for again long after its first one ended.
    private final Queue<Object> domainFeedRegistrations = new ConcurrentLinkedQueue<>();
    private final List<LiveOnlyFeedActivation> liveOnlyActivations = new ArrayList<>();
    // Set by close(). A background catch-up checks it before starting, because stopping a feed only takes effect once
    // the replay is running: a stop that lands before the thread gets scheduled would otherwise be cleared by the
    // catch-up itself and the replay would run into a closing store.
    private volatile boolean closing = false;
    // Test hook, never set in production. A test blocks in it to hold one thread at a point where an entry of
    // backgroundCatchUps is about to leave the queue, and runs close() meanwhile.
    volatile Consumer<Handoff> handoffTestHook = handoff -> {
    };

    // The points the test hook is called at, see handoffTestHook.
    enum Handoff {
        // close(), after it set closing and withdrew the keys it holds, before it stops anything.
        CLOSE_AFTER_TRANSITION,
        // close(), after it set closing and before it drains backgroundCatchUps.
        CLOSE_BEFORE_DRAIN,
        // A feed's register(), after it has built the registration and before it takes the lock that publishes it.
        BEFORE_PUBLICATION,
        // registeredForCatchUp and registerLiveOnly, after the feed is registered, before the caller starts anything.
        FEED_REGISTERED,
        // A start that queued its entry, before it reads closing or hands the entry over.
        START_QUEUED,
        // A start that did not defer, after its placeholder would have left the queue and before the work that
        // replaces it is registered.
        START_BEFORE_REPLACEMENT,
        // An entry that is about to be stopped by the thread that added it, before the stop.
        ENTRY_BEFORE_STOP
    }

    // A live-only feed registration can outlive the registrar and keeps a reference to this flag.
    private final AtomicBoolean liveOnlyContextOpen = new AtomicBoolean(true);

    // The applied-append recording poll's pacing (ADR 132 decision 7), the timer that fires each projection's due
    // tick, and the executor that actually runs one. All three created lazily on the first recordAppliedAppends =
    // true projection, so an application that never uses the feature pays for none of them. Split in two because
    // AppliedAppendStore's default retry is unbounded (a stuck clear() can run for a long time): a single small
    // timer keeps every projection's schedule on time regardless of what is currently blocked, and each fired tick
    // runs on its own virtual thread, so a stuck clear costs one cheap unmounted thread rather than a pooled
    // platform thread this registrar would otherwise have to size for the whole registration count.
    // recordingLock guards all three fields' initialization together with close()'s shutdown of the two executors,
    // since a manually started push projection can register concurrently with another one, or with close() itself.
    // close() sets closing under it, so registeredForCatchUp holds it too.
    private final Object recordingLock = new Object();
    private @Nullable AppliedAppendRecordingRegistry recordingRegistry;
    private @Nullable ScheduledExecutorService recordingPollScheduler;
    private @Nullable ExecutorService recordingTickExecutor;

    // registration is the entry registeredForCatchUp queued when it registered the feed, handed to the start that
    // follows, see startDomainFeedCatchUp.
    private record DomainFeedCatchUp(String id, DomainEventFeed<?> feed, boolean waitUntilStarted, BackgroundCatchUp registration) {
    }

    private record BackgroundCatchUp(Future<?> task, Runnable stop, @Nullable Thread skipJoinOnClose) {
        private BackgroundCatchUp(Future<?> task, Runnable stop) {
            this(task, stop, null);
        }
    }

    ProjectionAnnotationRegistrar(ApplicationContext applicationContext, StartPositionSupport startPositionSupport, StartupSubscribes startupSubscribes) {
        this.startupSubscribes = startupSubscribes;
        this.applicationContext = applicationContext;
        this.startPositionSupport = startPositionSupport;
        this.writeVersionSource = new CompetingConsumerCheckpointWriteVersionSource(applicationContext.getBeanProvider(CompetingConsumerStrategy.class),
                () -> CheckpointFencingConfigurationCheck.fenceCheckpoints(applicationContext.getBeanProvider(OccurrentProperties.class)));
    }

    // Stop every catch-up this registrar started or created a model for, waiting for any replay still in flight to
    // unwind, so no replay thread it started survives the context that owns the store it is folding into. A catch-up
    // the application started on a feed before close() withdrew this registrar's registration on it is not waited
    // for, see registeredForCatchUp.
    void close() {
        // Stopped before the push models: a poll tick still in flight when shutdownNow() is called is interrupted,
        // and there is no in-flight replay of its own to wait for the way the push models below have. Setting
        // closing and shutting down share recordingLock with scheduleRecordingPoll's own use of it below, so a
        // registration racing this either creates the executors before this sees them (and this shuts down what it
        // just created) or sees closing already set (and creates nothing this would have to know about).
        //
        // shutdownNow() alone only requests interruption. A tick already blocked in AppliedAppendStore.clear() can
        // still be running once close() returns, against a store the context is tearing down. Both executors are
        // awaited outside recordingLock afterward, capped at the same deadline the catch-ups below use, so a stuck
        // clear cannot hold this method open forever.
        ScheduledExecutorService pollSchedulerToClose;
        ExecutorService tickExecutorToClose;
        List<LiveOnlyFeedActivation> activationsToCancel;
        synchronized (recordingLock) {
            liveOnlyContextOpen.set(false);
            closing = true;
            activationsToCancel = List.copyOf(liveOnlyActivations);
            liveOnlyActivations.clear();
            // Withdrawn in the same step as closing is set, so no catch-up of a registration this registrar made is let
            // in once closing is set, see registeredForCatchUp. A registration published later is withdrawn by its gate.
            domainFeedRegistrations.forEach(CatchUpWanted::withdraw);
            activationsToCancel.forEach(CatchUpWanted::withdraw);
            pollSchedulerToClose = recordingPollScheduler;
            if (pollSchedulerToClose != null) {
                pollSchedulerToClose.shutdownNow();
            }
            tickExecutorToClose = recordingTickExecutor;
            if (tickExecutorToClose != null) {
                tickExecutorToClose.shutdownNow();
            }
        }
        handoffTestHook.accept(Handoff.CLOSE_AFTER_TRANSITION);
        // Before anything is stopped
        activationsToCancel.forEach(LiveOnlyFeedActivation::cancel);
        awaitTermination(pollSchedulerToClose);
        awaitTermination(tickExecutorToClose);
        // The models first, because shutting them down is what stops a push replay and so releases the watcher joined
        // below. Each model waits for its own replays, so this can take that long again before the join starts.
        CatchupThenPushSubscriptionModel pushModel;
        // Poll until empty, never iterate then clear, since an entry added between those two is dropped.
        while ((pushModel = pushModels.poll()) != null) {
            pushModel.shutdownKeepingLiveFeed();
        }
        Runnable cancellation;
        while ((cancellation = bareFeedCancellations.poll()) != null) {
            cancellation.run();
        }
        // Drained by polling before anything is stopped, so an entry added while this runs is either taken here or
        // left in the queue, never cleared without being stopped and waited for. Everything is stopped before
        // anything is waited for, which is why they come out into a list first rather than one at a time.
        handoffTestHook.accept(Handoff.CLOSE_BEFORE_DRAIN);
        List<BackgroundCatchUp> draining = new ArrayList<>();
        BackgroundCatchUp polled;
        while ((polled = backgroundCatchUps.poll()) != null) {
            draining.add(polled);
        }
        // One stop is enough. Each catch-up drained here asks whether its registration is withdrawn after it has taken
        // the stop count it compares against, see registeredForCatchUp, so either it sees the withdrawal above or this
        // stop is newer than its count.
        draining.forEach(background -> background.stop().run());
        long deadline = System.nanoTime() + SHUTDOWN_CATCHUP_TIMEOUT.toNanos();
        for (BackgroundCatchUp background : draining) {
            if (background.skipJoinOnClose() == Thread.currentThread()) {
                continue;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                break;
            }
            try {
                background.task().get(remaining, TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                break;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (CancellationException | ExecutionException e) {
                // A failure was already recorded and logged where it happened, and a shutdown has nowhere useful to
                // put it. A cancellation is a registration that refused itself after this drain had taken its entry,
                // which is the outcome this loop wanted anyway. Keep unwinding the rest.
            }
        }
    }

    // Registers a catching-up projection on the feed, refusing with false once close() has begun. A new key names this
    // one register() call, and is added to the ones close() withdraws before register() runs. The check and the add
    // run under recordingLock, which close() sets closing under, so either close() sets closing after the add and
    // withdraws the key with the others, or this sees closing set and the projection is never registered. Adding after
    // register() would let close() return in between, and a catch-up the application asks for then would read history
    // into a store the context has torn down.
    // register() runs with no lock held, since it calls the feed's PositionOrderedReader, which is the application's.
    // A reader that stalls doesn't hold close() up, and a reader that closes the context on this thread has the key
    // withdrawn before register() publishes the registration that holds it.
    // Only the registration this register() call makes holds the key, see CatchUpWanted. A register() that throws makes
    // none and takes the key back out, so a registration the application made on the feed is never withdrawn, the same
    // view this registrar resolved included, and neither is one on a feed a manual start(id) never registered on.
    // The check of closing before a catch-up this registrar runs is not enough on its own, because a feed's stop counts
    // only for a catch-up that took its stop count before it, and the feed takes that count only once the catch-up is
    // under way. A catch-up that passed that check just before close() set closing and takes its count after close()'s
    // stop would wait for liveFeedReady() for good, or replay into a store the context has torn down. The feed asks
    // whether its registration is withdrawn right after it takes the count, and close() withdraws the key before it
    // stops the feed, so either the feed sees the withdrawal or close()'s stop is newer than the count.
    // Asked of the registration rather than the thread, so a catch-up that the feed's own fold or the application asks
    // for after the withdrawal returns at once too. One the application started before it is the application's to stop.
    // close() waits only for the catch-ups it runs itself, and stops another only by stopping one of its own on the
    // same feed.
    // Registering puts the feed into buffering mode, so a delivery can wait in acceptAndWait from then on, and only a
    // stop of the feed releases it. The entry close() stops it with is therefore queued before register() runs, under
    // the same lock as the closing check, and the caller hands it to the start that follows, see
    // startDomainFeedCatchUp. A feed with no registration ignores a stop, so the key is a PublicationGate. close() sets
    // closing and withdraws every key it holds in one step under recordingLock, so once closing is set no catch-up of a
    // registration it holds a key for is let in. The feed publishes the registration through the gate, under that lock.
    // If closing is set the gate has the registration withdrawn and stopped before it is visible, so no thread sees one
    // that a catch-up could still run on. Otherwise close() runs after the registration is visible and withdraws it with
    // the others. The entry stops the feed only if this registration was published, since a register() that throws
    // because the application registered a projection already must not stop that one.
    // Answers the queued entry, or null when the context was closing before anything was queued.
    private <E> @Nullable BackgroundCatchUp registeredForCatchUp(DomainEventFeed<E> feed, String id, MaterializedView<E> view, Filter replayFilter) {
        PublicationGate gate = new PublicationGate();
        FutureTask<Void> notRun = new FutureTask<>(() -> null);
        notRun.cancel(false);
        BackgroundCatchUp registration = new BackgroundCatchUp(notRun, () -> {
            if (gate.published) {
                feed.stopCatchUp();
            }
        });
        synchronized (recordingLock) {
            if (closing) {
                return null;
            }
            domainFeedRegistrations.add(gate);
            backgroundCatchUps.add(registration);
        }
        boolean registered = false;
        try {
            CatchUpWanted.registerAs(gate, () -> feed.register(id, view, replayFilter));
            registered = true;
        } finally {
            if (!registered) {
                domainFeedRegistrations.remove(gate);
                backgroundCatchUps.remove(registration);
            }
        }
        handoffTestHook.accept(Handoff.FEED_REGISTERED);
        return registration;
    }

    // The key of one register() call on a DomainEventFeed, see registeredForCatchUp and registerLiveOnly. The feed
    // publishes its registration through publish, which holds recordingLock, the lock close() sets closing under, and
    // refuses first if closing is set.
    private final class PublicationGate implements CatchUpWanted.PublicationGuard {
        private volatile boolean published = false;

        @Override
        public void publish(Runnable publish, Runnable refuse) {
            handoffTestHook.accept(Handoff.BEFORE_PUBLICATION);
            synchronized (recordingLock) {
                if (closing) {
                    refuse.run();
                }
                publish.run();
                published = true;
            }
        }
    }

    // Stop one entry of a queue close() drains, then take it out. Stopping happens whether or not close() already took
    // the entry, because close() may have taken and stopped it before this registration activated anything, and an
    // activation after that shutdown starts a replay nothing is left to stop. Every stop here is safe to call twice.
    // The entry stays in the queue until the stop has returned. Taking it out first lets a close() that drains find
    // nothing to stop, and return while a delivery on that feed still waits for this activation.
    //
    // Named rather than inlined because https://github.com/johanhaleby/occurrent/issues/987 needs this same undo of
    // a single activation if it compensates rather than validating everything up front.
    private <T> void stopThenRemove(Queue<T> entries, T entry, Consumer<T> stop) {
        try {
            handoffTestHook.accept(Handoff.ENTRY_BEFORE_STOP);
            stop.accept(entry);
        } finally {
            entries.remove(entry);
        }
    }

    // Run a catch-up on the calling thread, tracked exactly as a background one is, so close() can stop it and wait
    // for it to unwind instead of returning while it is still applying history to a store the context is disposing. Checking a flag
    // and then starting an untracked replay narrows that window without closing it, because close() can set the flag
    // and drain in between and never learn this replay exists.
    // Answers whether the work ran, so a caller that has to report what it started can tell an abandoned catch-up
    // from a finished one.
    private boolean runTrackedOnThisThread(Runnable work, Runnable stop) {
        return runTrackedOnThisThread(work, stop, null);
    }

    private boolean runTrackedOnThisThread(Runnable work, Runnable stop, @Nullable Thread skipJoinOnClose) {
        return runTrackedOnThisThread(work, stop, skipJoinOnClose, null);
    }

    // replaced is the entry the new one takes over from, removed once the new one is queued, see startDomainFeedCatchUp.
    private boolean runTrackedOnThisThread(Runnable work, Runnable stop, @Nullable Thread skipJoinOnClose, @Nullable BackgroundCatchUp replaced) {
        FutureTask<Void> task = new FutureTask<>(() -> {
            work.run();
            return null;
        });
        BackgroundCatchUp tracked = new BackgroundCatchUp(task, stop, skipJoinOnClose);
        backgroundCatchUps.add(tracked);
        if (replaced != null) {
            backgroundCatchUps.remove(replaced);
        }
        if (closing) {
            stopThenRemove(backgroundCatchUps, tracked, entry -> entry.stop().run());
            // Cancelled rather than left unstarted, because a close() that drained this entry between the add and
            // this read is already waiting on it and would otherwise sit out the whole shutdown budget for a task
            // nothing is going to run. Cancelling releases that wait at once.
            task.cancel(false);
            return false;
        }
        try {
            task.run();
        } finally {
            backgroundCatchUps.remove(tracked);
        }
        // Rethrown rather than left in the task, since this is the WAIT path and its caller is what reports a
        // catch-up that failed at startup.
        try {
            task.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            switch (e.getCause()) {
                case RuntimeException runtime -> throw runtime;
                case Error error -> throw error;
                case null, default -> throw new IllegalStateException(e.getCause());
            }
        }
        return true;
    }

    // Whether close() has begun, undoing what this registration built on the way out when it has. The feed is a bean
    // the application supplied and may keep running past the context, so a catch-up model is shut down without it,
    // and under catchup = NONE only the subscription this registration added is cancelled.
    // Cancelling rather than leaving it is what keeps the refusal honest, since a registration left on a feed that
    // outlives the context goes on handling pushed events while startAll() reports the id as never started.
    private boolean stopIfClosing(@Nullable ReplayAwareSubscriptions catchupModel, Subscribable subscribable, String id) {
        if (!closing) {
            return false;
        }
        if (catchupModel instanceof CatchupThenPushSubscriptionModel model) {
            stopThenRemove(pushModels, model, CatchupThenPushSubscriptionModel::shutdownKeepingLiveFeed);
        } else if (subscribable instanceof CancellableSubscriptions cancellable) {
            cancellable.cancelSubscription(id);
        }
        return true;
    }


    // Catch up each domain-push feed once, after every projection is registered.
    void catchUpCollectedFeeds() {
        DomainFeedCatchUp polled;
        // Poll until empty, never iterate then clear, since an entry added between those two is dropped.
        while ((polled = domainFeedsToCatchUp.poll()) != null) {
            startDomainFeedCatchUp(polled.feed(), polled.id(), polled.waitUntilStarted(), polled.feed()::catchUpAll, polled.registration());
        }
    }

    // registration is the entry registeredForCatchUp queued, taken out once this start's own entry is queued.
    private boolean startDomainFeedCatchUp(DomainEventFeed<?> feed, String id, boolean waitUntilStarted, Runnable catchUp, BackgroundCatchUp registration) {
        Runnable backgroundReplay = recordingProgress(id, feed, retryingAfterInterruptedFailure(id, feed, catchUp));
        // Tracked from the moment the start is queued, not when it runs. A start requested from inside another
        // handler waits for that handler to return, which can be after close(), and a delivery waiting on this feed
        // is released only by the stop close() sends. See https://github.com/johanhaleby/occurrent/issues/1685.
        AtomicBoolean claimed = new AtomicBoolean();
        FutureTask<Void> queuedTask = new FutureTask<>(() -> {
            backgroundReplay.run();
            return null;
        });
        BackgroundCatchUp queued = new BackgroundCatchUp(queuedTask, () -> {
            feed.stopCatchUp();
            // A start that has not run never will, and a close() waiting on it need not sit out its budget.
            if (claimed.compareAndSet(false, true)) {
                queuedTask.cancel(false);
            }
        });
        backgroundCatchUps.add(queued);
        backgroundCatchUps.remove(registration);
        boolean deferred;
        try {
            deferred = deferDomainFeedActivation(feed, id, () -> {
                try {
                    if (!closing && claimed.compareAndSet(false, true)) {
                        queuedTask.run();
                        try {
                            queuedTask.get();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        } catch (ExecutionException e) {
                            switch (e.getCause()) {
                                case RuntimeException runtime -> throw runtime;
                                case Error error -> throw error;
                                case null, default -> throw new IllegalStateException(e.getCause());
                            }
                        }
                    }
                } finally {
                    // An activation that does not run leaves its entry for close() to stop. If close() has not
                    // drained yet it must still find the entry until the feed is stopped.
                    stopThenRemove(backgroundCatchUps, queued, entry -> {
                        if (queuedTask.isCancelled() || !queuedTask.isDone()) {
                            entry.stop().run();
                        }
                    });
                }
            });
        } catch (RuntimeException | Error e) {
            // Nothing was queued, deferActivation throws before it adds the activation, so no delivery waits on it.
            backgroundCatchUps.remove(queued);
            throw e;
        }
        handoffTestHook.accept(Handoff.START_QUEUED);
        if (deferred) {
            if (closing) {
                // close() may have drained before the add above, so stop what it could not see.
                stopThenRemove(backgroundCatchUps, queued, entry -> entry.stop().run());
            }
            return true;
        }
        // The placeholder stays in the queue until the work that replaces it is, so a close() that drains in between
        // finds something to stop. The replacements refuse on closing and stop the feed themselves.
        handoffTestHook.accept(Handoff.START_BEFORE_REPLACEMENT);
        if (waitUntilStarted && BackgroundStartup.waitsForCatchUp("@Projection", id, feed.isLiveFeedReady())) {
            return runTrackedOnThisThread(recordingProgress(id, feed, catchUp), feed::stopCatchUp, null, queued);
        }
        return runInBackground("occurrent-domain-feed-catchup", id, backgroundReplay, feed::stopCatchUp, true, queued);
    }

    private <E> @Nullable LiveOnlyFeedActivation registerLiveOnly(DomainEventFeed<E> feed, String id,
                                                                   MaterializedView<E> view, Filter replayFilter) {
        LiveOnlyFeedActivation activation = new LiveOnlyFeedActivation(liveOnlyContextOpen::get, new PublicationGate());
        synchronized (recordingLock) {
            if (closing) {
                return null;
            }
            liveOnlyActivations.add(activation);
        }
        try {
            CatchUpWanted.registerAs(activation, () -> feed.register(id, view, replayFilter));
            handoffTestHook.accept(Handoff.FEED_REGISTERED);
            return activation;
        } catch (Throwable failure) {
            forgetLiveOnly(activation);
            throw failure;
        }
    }

    private void forgetLiveOnly(LiveOnlyFeedActivation activation) {
        synchronized (recordingLock) {
            liveOnlyActivations.remove(activation);
        }
    }

    // A live-only start that finished has nothing for close() to cancel, but its registration stays on the feed and the
    // application can still ask it for a catch-up, so close() must withdraw its key like any other. Moved under the same
    // lock close() reads both collections under, so close() has it in one of them or already withdrew it.
    private void retireLiveOnly(LiveOnlyFeedActivation activation) {
        synchronized (recordingLock) {
            if (liveOnlyActivations.remove(activation) && !closing) {
                domainFeedRegistrations.add(activation);
            }
        }
    }

    private boolean goLive(DomainEventFeed<?> feed, String id, LiveOnlyFeedActivation registered) {
        Runnable activation = () -> {
            if (registered.goLive()) {
                withPushCatchupStatus(status -> {
                    synchronized (recordingLock) {
                        if (!closing) {
                            status.recordLive(id);
                        }
                    }
                });
            }
        };
        BooleanSupplier start = () -> {
            try {
                return runTrackedOnThisThread(activation, registered::cancel, Thread.currentThread());
            } finally {
                retireLiveOnly(registered);
            }
        };
        return deferDomainFeedActivation(feed, id, start::getAsBoolean) || start.getAsBoolean();
    }

    private boolean deferDomainFeedActivation(DomainEventFeed<?> feed, String id, Runnable activation) {
        return BlockingHandover.deferActivation(feed, () -> {
            try {
                activation.run();
            } catch (Throwable failure) {
                log.error("The deferred activation of projection {} failed.", id, failure);
                withPushCatchupStatus(status -> status.recordFailure(id, failure));
            }
        });
    }

    // Run catch-up work on a virtual thread this registrar owns, recording a failure where the application can see it.
    // Nobody joins the task except close(), which is the whole point of BACKGROUND, so the failure has to be put
    // somewhere rather than thrown.
    // Answers whether the thread was started, so a caller that has to report what it started can tell a catch-up
    // close() refused at launch from one that is running. It cannot answer more than that, because startAll() returns
    // before the task has run.
    // A domainFeed failure is logged here with the state it puts the feed in. A push model logs its own catch-up
    // failure with what recovers the subscription, so for one of those this logs only that the catch-up failed.
    private boolean runInBackground(String threadName, String id, Runnable work, Runnable stop, boolean domainFeed) {
        return runInBackground(threadName, id, work, stop, domainFeed, null);
    }

    // replaced is the entry the new one takes over from, removed once the new one is queued, see startDomainFeedCatchUp.
    private boolean runInBackground(String threadName, String id, Runnable work, Runnable stop, boolean domainFeed, @Nullable BackgroundCatchUp replaced) {
        FutureTask<Void> task = new FutureTask<>(() -> {
            try {
                // Read again here, and not only before the thread was started, because stopCatchUp() only takes effect
                // on a replay that is already running. close() can stop this entry while the thread is still waiting to
                // be scheduled, and catchUp() sets that stop back to false before it replays, so the replay would run
                // into a closing store.
                if (closing) {
                    return null;
                }
                work.run();
            } catch (Throwable e) {
                // Throwable rather than RuntimeException and Error, because a projection written in Kotlin can throw a
                // checked exception from its fold without declaring it. Nobody joins this task except close(), so one
                // that got past here was recorded nowhere: no log, and a status that still read as catching up.
                if (!domainFeed) {
                    log.error("The background catch-up of projection {} failed.", id, e);
                } else if (Thread.currentThread().isInterrupted()) {
                    // A domain-feed catch-up that failed on an interrupt after its retries, or when close() ended them.
                    // The feed records no failure for that, so it does not refuse events for good.
                    log.error("The background catch-up of projection {} failed on an interrupt and is not retried "
                            + "again. Unless it went live before the failure, it receives no live events until the "
                            + "application is restarted or something calls catchUpAll(), catchUp(id) or goLive(id) on "
                            + "its feed.",
                            id, e);
                } else {
                    log.error("The background catch-up of projection {} failed. It will receive no live events until "
                            + "the application is restarted.", id, e);
                }
                // getIfAvailable rather than getBean: the starter contributes this bean, but a context that wires the
                // post processor directly has no reason to, and losing the record is better than losing the log too.
                withPushCatchupStatus(status -> status.recordFailure(id, e));
            }
            return null;
        });
        // Rechecked after the add, the same order runTrackedOnThisThread uses. close() sets closing before it drains,
        // so an add that happens after that drain is one close() never sees. Such an entry used to stay in the queue
        // holding a task that returns without replaying, while its caller had already reported the id as started.
        // Removing and stopping it instead answers false, so the caller reports only the catch-ups it got running. Two
        // changes break the rest of that ordering, close() setting closing after a drain, and starting the thread
        // before the add.
        BackgroundCatchUp tracked = new BackgroundCatchUp(task, stop);
        backgroundCatchUps.add(tracked);
        if (replaced != null) {
            backgroundCatchUps.remove(replaced);
        }
        if (closing) {
            stopThenRemove(backgroundCatchUps, tracked, entry -> entry.stop().run());
            // Cancelled for the same reason runTrackedOnThisThread cancels, a close() that drained this entry
            // between the add and this read waiting out the shutdown budget on a task no thread was ever started for.
            task.cancel(false);
            return false;
        }
        Thread.ofVirtual().name(threadName + "-" + id).start(task);
        return true;
    }

    // getIfAvailable rather than getBean: the starter contributes this bean, but a context that wires the post
    // processor directly has no reason to, and losing the record is better than losing the log too.
    private void withPushCatchupStatus(Consumer<PushCatchupStatusImpl> action) {
        PushCatchupStatusImpl status = applicationContext.getBeanProvider(PushCatchupStatusImpl.class).getIfAvailable();
        if (status != null) {
            action.accept(status);
        }
    }

    // A domain-feed catch-up that fails on an interrupt records no failure, so the feed can replay again. Nothing else
    // runs a background catch-up again, so it is retried here, with the interrupt cleared, after waiting 100 ms,
    // then 200 ms, then 400 ms. After that the failure goes to runInBackground with the thread interrupted again,
    // which is how it tells this case from a failure the feed records. A close() ends the retries the same way.
    private Runnable retryingAfterInterruptedFailure(String id, DomainEventFeed<?> feed, Runnable catchUp) {
        return () -> {
            for (int failures = 1; ; failures++) {
                try {
                    catchUp.run();
                    return;
                } catch (Throwable e) {
                    if (closing || feed.refusesPermanently() || failures > MAX_RETRIES_AFTER_INTERRUPTED_FAILURE
                            || !Thread.currentThread().isInterrupted()) {
                        throw e;
                    }
                    Duration delay = FIRST_RETRY_DELAY_AFTER_INTERRUPTED_FAILURE.multipliedBy(1L << (failures - 1));
                    log.warn("The background catch-up of projection {} failed on an interrupt and is retried in {} ms.",
                            id, delay.toMillis(), e);
                    Thread.interrupted();
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException interrupted) {
                        // Cleared by the throw, so the retry still runs on a thread that is not interrupted.
                    }
                    // Read again after the wait, because close() stops only a replay that is running, and a retry
                    // started after it would replay into a closing store.
                    if (closing) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                }
            }
        };
    }

    // Wrap a domain-feed replay so an application can see where it is. A DomainEventFeed is not a subscription model,
    // so unlike the push-model path there is nothing to ask afterwards and the state has to be recorded as it happens.
    // A stopped replay returns normally without going live, so only the feed can say which of the two to record. The
    // NotStarted record keeps asking the feed, since a later catchUpAll() by the application does not pass through here.
    // A replay that throws records neither, leaving runInBackground to record the failure instead.
    private Runnable recordingProgress(String id, DomainEventFeed<?> feed, Runnable replay) {
        return () -> {
            withPushCatchupStatus(status -> status.recordCatchingUp(id));
            replay.run();
            boolean live = feed.isReadyForLiveDelivery();
            withPushCatchupStatus(status -> {
                if (live) {
                    status.recordLive(id);
                } else {
                    status.recordNotStarted(id, feed::isReadyForLiveDelivery);
                }
            });
        };
    }

    // ADR 132 decision 9's third case: a composition that can replay and can report its phase, but is wired so it
    // is never asked to (the resolved start position never replays, or the composition has no catch-up layer at
    // all). Recording still proceeds, since decision 9 allows it, but nothing ever clears it automatically.
    // verifiedNeverReplays must already be a fact this registrar can stand behind (see verifiedNeverReplays(...)
    // below), never an inference from an unobservable composition's assumed behavior, so a false positive here
    // never happens.
    private void warnIfRecordingNeverResets(String id, boolean recordAppliedAppends, boolean verifiedNeverReplays) {
        if (recordAppliedAppends && verifiedNeverReplays) {
            log.warn(AppliedAppendRecordingRegistry.recordAppliedAppendsNeverResetsAutomatically(id));
        }
    }

    // The one sound case the recordAppliedAppends-never-resets warning may fire on for a DCB/agnostic/stream
    // projection: NOW with resumeBehavior SAME_AS_START_AT, whose start keeps no position on Occurrent's durable and
    // competing consumer models and bypasses the catch-up layer, so neither a restart nor a resume reads a position a
    // catch-up stored. An application-supplied model of another type that keeps a position is not told to opt out, and
    // this check cannot see one. DEFAULT starts at the model default and NOW with the default resumeBehavior resumes
    // from a stored position, so a restart of either that finds a catch-up's checkpoint in storage resumes from it and
    // replays (issue 1418, ADR 166 on the reactor stack). A SubscriptionResumePoints bean can replace the start with a
    // checkpoint, so the case does not hold while one is declared.
    private boolean verifiedNeverReplays(org.occurrent.annotation.Projection annotation) {
        if (applicationContext.getBeanProvider(SubscriptionResumePoints.class).getIfAvailable() != null) {
            return false;
        }
        return annotation.startAt() == org.occurrent.annotation.StartPosition.NOW && annotation.resumeBehavior() == ResumeBehavior.SAME_AS_START_AT;
    }

    // Wraps materializedView in the applied-append recorder when the annotation asks for it, told about its
    // catch-ups by the same model instance the caller's own subscription actually runs on rather than an
    // independently resolved bean of the same type, since a context can have more than one and the two could
    // disagree about which is catching up. ReplayAwareSubscriptions.findIn(...) unwraps whatever wrapper chain sits
    // in front of the catch-up model (ADR 132 decision 8), the same lookup SagaAnnotationRegistrar already relies on
    // for its timer gate. Empty means the composition cannot say, and the projection is wrapped with nothing
    // watching it. Returns materializedView unchanged when recording is off.
    private <E> MaterializedView<E> wrapForRecordingIfNeeded(org.occurrent.annotation.Projection annotation, String id, MaterializedView<E> materializedView, SubscriptionModelCapability capability) {
        if (!annotation.recordAppliedAppends()) {
            return materializedView;
        }
        warnIfRecordingNeverResets(id, true, verifiedNeverReplays(annotation));
        return wrapForRecording(annotation, id, materializedView, ReplayAwareSubscriptions.findIn(capability).orElse(null), true);
    }

    // Wraps materializedView in the applied-append recorder when the annotation asks for it, listening to
    // catchupModel for the catch-up boundaries. A null catchupModel is a composition whose catch-ups nothing can
    // learn about, which is also every composition that never has any. Returns materializedView unchanged when
    // recording is off.
    private <E> MaterializedView<E> wrapForRecording(org.occurrent.annotation.Projection annotation, String id, MaterializedView<E> materializedView, @Nullable ReplayAwareSubscriptions catchupModel, boolean hasCatchups) {
        if (!annotation.recordAppliedAppends()) {
            return materializedView;
        }
        AppliedAppendStore store = resolveAppliedAppendStore(id);
        RecordingMaterializedView<E> recordingView = Projections.recordingAppliedAppends(materializedView, id, store);
        if (catchupModel != null) {
            // Registered before the subscription that produces the catch-ups is started below, so a catch-up that
            // begins the moment it starts is heard rather than recorded as though it were live.
            if (catchupModel.listenForCatchup(id, recordingView)) {
                recordingRegistry().register(id, recordingView);
            } else {
                recordingRegistry().register(id, new PolledCatchupSignals(recordingView, () -> catchupModel.isCatchingUp(id)));
            }
            scheduleRecordingPoll(id);
        } else if (hasCatchups) {
            // A pull feed drives its own replay and needs no watching, but the clear that replay owes can still fail,
            // and a feed that then goes quiet has nothing left to retry it. The poll does.
            recordingRegistry().register(id, recordingView);
            scheduleRecordingPoll(id);
        }
        return recordingView;
    }

    private AppliedAppendStore resolveAppliedAppendStore(String id) {
        AppliedAppendStore store = applicationContext.getBeanProvider(AppliedAppendStore.class).getIfAvailable();
        if (store == null) {
            throw AppliedAppendRecordingRegistry.noAppliedAppendStoreConfigured(id);
        }
        return store;
    }

    private AppliedAppendRecordingRegistry recordingRegistry() {
        synchronized (recordingLock) {
            if (recordingRegistry == null) {
                OccurrentProperties.ProjectionProperties.AppliedAppendProperties.ReplayPollProperties pollProperties =
                        applicationContext.getBean(OccurrentProperties.class).getProjection().getAppliedAppend().getReplayPoll();
                recordingRegistry = new AppliedAppendRecordingRegistry(pollProperties.getInitial(), pollProperties.getMax(), pollProperties.getMultiplier());
            }
            return recordingRegistry;
        }
    }

    // Self-rescheduling: each tick asks the registry how long until the projection is next due (an interval the
    // tick itself may have just changed) and schedules exactly one more tick at that delay, rather than running a
    // shared fixed-rate loop that wakes up for every registered projection whether or not it is due.
    //
    // The closing check, both executors' lazy creation, and the actual schedule() call all share recordingLock with
    // close()'s own shutdown, for the same reason the reactor registrar's equivalent method does: checking closing
    // or creating an executor outside that lock leaves a window where an executor created after close() ran is
    // never shut down.
    private void scheduleRecordingPoll(String id) {
        AppliedAppendRecordingRegistry registry = recordingRegistry();
        synchronized (recordingLock) {
            if (closing) {
                return;
            }
            // Timing only, kept deliberately small. This thread never runs a tick itself, only fires the moment one
            // is due and hands it to recordingTickExecutor, so a stuck clear() on one projection never delays
            // another's timer.
            if (recordingPollScheduler == null) {
                recordingPollScheduler = Executors.newSingleThreadScheduledExecutor(daemonThreadFactory("occurrent-applied-append-poll-timer"));
            }
            // Where a fired tick actually runs. A platform-thread pool sized for the registration count would either
            // sit near-idle most of the time (every healthy projection's clear returns fast) or, sized down, let one
            // stuck clear (AppliedAppendStore's default retry is unbounded, decision 7) queue up every other
            // projection's tick behind it. Virtual threads sidestep both, cheap enough to hand out one per fired
            // tick, so a stuck clear occupies only its own and every other projection's tick still runs on time.
            if (recordingTickExecutor == null) {
                recordingTickExecutor = Executors.newVirtualThreadPerTaskExecutor();
            }
            ExecutorService tickExecutor = recordingTickExecutor;
            recordingPollScheduler.schedule(() -> tickExecutor.execute(() -> {
                try {
                    // Throwable, and the next tick scheduled in a finally, because this tick is the only thing that
                    // schedules the one after it. An AppliedAppendStore written in Kotlin can throw a checked
                    // exception from clear() without declaring it, and anything this catch missed ended the poll for
                    // this projection for good, with a clear still owed and nothing left to retry it.
                    registry.tick(id);
                } catch (Throwable e) {
                    log.error("The applied-append recording poll for projection '{}' failed. It will be retried at the next tick.", id, e);
                } finally {
                    scheduleRecordingPoll(id);
                }
            }), registry.dueInNanos(id), TimeUnit.NANOSECONDS);
        }
    }

    // Waits for an already-shutdownNow() executor to actually finish whatever it was running, capped at
    // SHUTDOWN_CATCHUP_TIMEOUT so a tick stuck in a blocking clear() cannot hold close() open forever.
    private static void awaitTermination(@Nullable ExecutorService executor) {
        if (executor == null) {
            return;
        }
        try {
            executor.awaitTermination(SHUTDOWN_CATCHUP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static ThreadFactory daemonThreadFactory(String namePrefix) {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, namePrefix + "-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    @SuppressWarnings("unchecked")
    <E, S, ID> void processProjectionAnnotation(Object bean, Method method, org.occurrent.annotation.Projection annotation) {
        String id = annotation.id();
        if (method.getParameterCount() != 0) {
            throw new IllegalArgumentException("@Projection factory method %s#%s must take no parameters and return a Projection or DcbProjection.".formatted(bean.getClass().getName(), method.getName()));
        }
        boolean synchronous = annotation.mode() == org.occurrent.annotation.Mode.SYNCHRONOUS;
        SubscriptionAnnotations.validateModeStartKnobs("@Projection", id, synchronous,
                annotation.startAt() != org.occurrent.annotation.StartPosition.DEFAULT,
                annotation.startAtGlobalPosition() >= 0,
                annotation.resumeBehavior() != ResumeBehavior.DEFAULT,
                annotation.startupMode() != StartupMode.DEFAULT);
        if (annotation.recordAppliedAppends()) {
            if (synchronous) {
                throw AppliedAppendRecordingRegistry.recordAppliedAppendsWithSynchronousMode(id);
            }
            // Failing fast here, rather than lazily the first time a recording projection would need the store,
            // reports the misconfiguration at startup instead of leaving the projection running unrecorded.
            resolveAppliedAppendStore(id);
        }

        CloudEventConverter<E> converter = applicationContext.getBean(CloudEventConverter.class);
        Object descriptor = SubscriptionAnnotations.invokeDescriptorFactory("@Projection", bean, method);
        Class<?> implementation = HandlerScan.implementationClassOf(bean);

        if (annotation.source() == org.occurrent.annotation.Source.PUSH) {
            // The feed bean's type decides the flavor: a PushSubscriptionModel feeds CloudEvents, a DomainEventFeed
            // feeds domain events directly.
            Object feedBean = SubscriptionAnnotations.resolveFeedBean(applicationContext, "@Projection", annotation.subscriptionModel(), annotation.subscriptionModelName(), id, PushSubscriptionModel.class, DomainEventFeed.class);
            if (feedBean instanceof PushSubscriptionModel pushModel) {
                registerPushProjection(method, implementation, annotation, id, converter, descriptor, synchronous, pushModel);
            } else if (feedBean instanceof DomainEventFeed<?> domainFeed) {
                registerDomainPushProjection(method, implementation, annotation, id, converter, descriptor, synchronous, domainFeed);
            } else {
                throw new IllegalArgumentException("@Projection '%s' with source=PUSH resolved a %s, which is neither a PushSubscriptionModel nor a DomainEventFeed.".formatted(id, feedBean.getClass().getName()));
            }
            return;
        }
        if (annotation.catchup() != org.occurrent.annotation.Catchup.FROM_EVENT_STORE) {
            // Ignoring it would be the expensive kind of silence: someone reaching for catchup=NONE means "don't read
            // the history", and an event-store projection left on its default start position reads all of it.
            throw new IllegalArgumentException("@Projection '%s' sets catchup, which only applies to source=PUSH, where it decides whether the projection replays the event store before going live. An event-store projection chooses its history with startAt instead (startAt = NOW to skip it).".formatted(id));
        }

        if (descriptor instanceof DcbProjection<?, ?, ?> raw) {
            DcbProjection<S, E, ID> dcbProjection = (DcbProjection<S, E, ID>) raw;
            // Resolved once, in the same place it always was, before any subscription bean: a raw return type with
            // no store bean has to fail here regardless of which subscription bean this projection would go on to need.
            MaterializedView<E> resolvedView = resolveStoreView(annotation, method, implementation, dcbProjection.projection(), id);
            boolean replaysHistory = annotation.startAtGlobalPosition() >= 0 || annotation.startAt() == org.occurrent.annotation.StartPosition.BEGINNING;
            if (synchronous) {
                // The synchronous subscription model is capability-neutral and applies no DCB criteria, so a DCB
                // projection receives every synchronously dispatched event and the fold no-ops on unhandled types.
                // recordAppliedAppends is refused earlier whenever mode = SYNCHRONOUS, so wrapForRecordingIfNeeded
                // is always a no-op here, but resolving the bean first still keeps this path shaped like the one
                // below rather than a special case that happens to be safe only by that refusal holding.
                Subscriptions<E> synchronousSubscriptions = applicationContext.getBean(OccurrentBlockingBeanNames.SYNCHRONOUS_SUBSCRIPTION_DSL_BEAN_NAME, Subscriptions.class);
                MaterializedView<E> materializedView = wrapForRecordingIfNeeded(annotation, id, resolvedView, synchronousSubscriptions.getSubscriptionModel());
                synchronousSubscriptions.subscribe(id, AgnosticSubscriptionFilter.filter(Filter.all()), StartAt.subscriptionModelDefault(), false, (metadata, event) -> {
                    materializedView.update(metadata, event);
                    return Unit.INSTANCE;
                });
                return;
            }
            // Resolved before wrapping the view, so the recording phase (when recordAppliedAppends is set) comes
            // from the exact model this subscription runs on, not an independently resolved bean of the same type.
            DcbSubscriptions<E> dcbSubscriptions = applicationContext.getBean(DcbSubscriptions.class);
            BackgroundStartup.refuseDcbUnderCatchupThenPush("@Projection", id, dcbSubscriptions.subscriptionModel());
            MaterializedView<E> materializedView = wrapForRecordingIfNeeded(annotation, id, resolvedView, dcbSubscriptions.subscriptionModel());
            DcbStartAt startAt = startPositionSupport.generateDcbStartAt(id, annotation.startAt(), annotation.startAtGlobalPosition(), annotation.resumeBehavior());
            startPositionSupport.applyStartupWorkarounds();
            BackgroundStartup.subscribe(startupSubscribes, annotation.startupMode(), () -> {
                var subscription = dcbSubscriptions.subscribeWithMetadata(id, dcbProjection.criteria(), startAt, (dcbMetadata, event) -> materializedView.update(dcbMetadata.eventMetadata(), event));
                if (SubscriptionAnnotations.subscriptionsStartOnTheirOwn(applicationContext) && SubscriptionAnnotations.shouldWaitUntilStarted(replaysHistory, annotation.startupMode())) {
                    subscription.waitUntilStarted();
                }
            });
        } else if (descriptor instanceof Projection<?, ?, ?> raw) {
            Projection<S, E, ID> projection = (Projection<S, E, ID>) raw;
            // Resolved once, in the same place it always was, before any subscription bean: a raw return type with
            // no store bean has to fail here regardless of which subscription bean this projection would go on to need.
            MaterializedView<E> resolvedView = resolveStoreView(annotation, method, implementation, projection, id);
            Filter eventFilter = ProjectionFilters.filterFor(converter, (Projection<?, E, ?>) projection);
            boolean stream = annotation.capability() == org.occurrent.annotation.Capability.STREAM;
            boolean replaysHistory = annotation.startAtGlobalPosition() >= 0 || annotation.startAt() == org.occurrent.annotation.StartPosition.BEGINNING;
            if (synchronous) {
                // recordAppliedAppends is refused earlier whenever mode = SYNCHRONOUS, so wrapForRecordingIfNeeded
                // is always a no-op here, for the same reason the DCB branch above resolves the bean first anyway.
                Subscriptions<E> synchronousSubscriptions = applicationContext.getBean(OccurrentBlockingBeanNames.SYNCHRONOUS_SUBSCRIPTION_DSL_BEAN_NAME, Subscriptions.class);
                MaterializedView<E> materializedView = wrapForRecordingIfNeeded(annotation, id, resolvedView, synchronousSubscriptions.getSubscriptionModel());
                synchronousSubscriptions.subscribe(id, AgnosticSubscriptionFilter.filter(eventFilter), StartAt.subscriptionModelDefault(), false, (metadata, event) -> {
                    materializedView.update(metadata, event);
                    return Unit.INSTANCE;
                });
                return;
            }
            StartAt startAt = startPositionSupport.generateAgnosticStartAt(id, annotation.startAt(), annotation.startAtGlobalPosition(), annotation.resumeBehavior());
            boolean waitUntilStarted = SubscriptionAnnotations.subscriptionsStartOnTheirOwn(applicationContext) && SubscriptionAnnotations.shouldWaitUntilStarted(replaysHistory, annotation.startupMode());
            startPositionSupport.applyStartupWorkarounds();
            // Resolved before wrapping the view, so the recording phase (when recordAppliedAppends is set) comes
            // from the exact model this subscription runs on, not an independently resolved bean of the same type.
            if (stream) {
                StreamSubscriptions<E> streamSubscriptions = applicationContext.getBean(StreamSubscriptions.class);
                MaterializedView<E> materializedView = wrapForRecordingIfNeeded(annotation, id, resolvedView, streamSubscriptions.getSubscriptionModel());
                BackgroundStartup.subscribe(startupSubscribes, annotation.startupMode(), () -> streamSubscriptions.subscribe(id, filter(eventFilter), startAt,
                        waitUntilStarted && BackgroundStartup.waitsForCatchUp("@Projection", id, streamSubscriptions.getSubscriptionModel()), (metadata, event) -> {
                    materializedView.update(metadata, event);
                    return Unit.INSTANCE;
                }));
            } else {
                Subscriptions<E> subscriptions = applicationContext.getBean(Subscriptions.class);
                MaterializedView<E> materializedView = wrapForRecordingIfNeeded(annotation, id, resolvedView, subscriptions.getSubscriptionModel());
                BackgroundStartup.subscribe(startupSubscribes, annotation.startupMode(), () -> subscriptions.subscribe(id, AgnosticSubscriptionFilter.filter(eventFilter), startAt,
                        waitUntilStarted && BackgroundStartup.waitsForCatchUp("@Projection", id, subscriptions.getSubscriptionModel()), (metadata, event) -> {
                    materializedView.update(metadata, event);
                    return Unit.INSTANCE;
                }));
            }
        } else {
            throw new IllegalArgumentException("@Projection '%s' method %s#%s must return a Projection or DcbProjection, but returned %s.".formatted(id, bean.getClass().getName(), method.getName(), descriptor.getClass().getName()));
        }
    }

    // Register a @Projection(source = PUSH) fed by a bare PushSubscriptionModel. Wrapped in a replay-then-push
    // catch-up so a new or rebuilt projection is backfilled from the event store first, unless catchup = NONE, where
    // the bare model is used directly and no event store is touched at all.
    @SuppressWarnings("unchecked")
    private <E, S, ID> void registerPushProjection(Method method, Class<?> implementation, org.occurrent.annotation.Projection annotation, String id, CloudEventConverter<E> converter, Object descriptor, boolean synchronous, PushSubscriptionModel pushModel) {
        Projection<S, E, ID> projection = validatePushDescriptor(annotation, id, descriptor, synchronous);
        MaterializedView<E> resolvedView = resolveStoreView(annotation, method, implementation, projection, id);
        boolean catchesUp = annotation.catchup() == org.occurrent.annotation.Catchup.FROM_EVENT_STORE;
        Subscribable subscribable;
        ReplayAwareSubscriptions catchupModel;
        if (catchesUp) {
            PositionOrderedReader reader = SubscriptionAnnotations.resolveCatchupBean(applicationContext, "@Projection", PositionOrderedReader.class, id);
            CheckpointStorage catchupMarker = SubscriptionAnnotations.resolveCatchupBean(applicationContext, "@Projection", CheckpointStorage.class, id);
            CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, pushModel, catchupMarker,
                    catchupThenLiveOptions(applicationContext.getBean(OccurrentProperties.class)), writeVersionSource);
            // Published so a CloudEvent-level broker source, wired in a separate starter module that never depends
            // on this one, can look this exact object up and gate its own consumption on
            // model::isReadyForLiveDelivery. See CatchupThenPushSubscriptionModelPublisher.
            // Publishing claims the feed, so a model whose claim is refused is never kept for close()
            CatchupThenPushSubscriptionModelPublisher.publish(applicationContext, "@Projection", id, pushModel, model, log);
            // Retained so close() can stop it. Its replay runs on its own thread, so a context that closes without
            // stopping it leaves that replay folding into a store that is closing with it.
            pushModels.add(model);
            // Asked rather than recorded, so a model that is stopped and started again, replaying a second time,
            // reports catching up again instead of staying at whatever it reached the first time.
            withPushCatchupStatus(status -> status.register(id, () -> model.isCatchingUp(id), () -> model.isRunning(id)));
            subscribable = model;
            catchupModel = model;
        } else {
            // Recorded with no wrapper, so a second projection or saga on this feed in this context still fails refresh.
            CatchupThenPushWrapperRegistry.register(applicationContext, "@Projection", id, pushModel, null);
            // catchup = NONE never replays, so it is live as soon as it is running. Asked rather than recorded because
            // occurrent.subscription.mode = manual defers the subscription, and a recorded Live would tell a readiness
            // probe that a projection nobody has started yet is ready to serve.
            withPushCatchupStatus(status -> status.register(id, () -> false, () -> pushModel.isRunning(id)));
            subscribable = pushModel;
            catchupModel = null;
        }
        // Listens for catch-ups only when catchesUp, since catchup = NONE has none to hear about.
        warnIfRecordingNeverResets(id, annotation.recordAppliedAppends(), !catchesUp);
        MaterializedView<E> materializedView = wrapForRecording(annotation, id, resolvedView, catchupModel, catchesUp);
        boolean stream = annotation.capability() == org.occurrent.annotation.Capability.STREAM;
        ProjectionRunner<E> runner = stream ? ProjectionRunner.stream(subscribable, converter) : ProjectionRunner.agnostic(subscribable, converter);
        // No catchesUp guard needed: with catchup = NONE, validatePushDescriptor already rejected any startupMode but
        // the default, so this is true there too, and a bare push subscription with nothing to replay resolves it
        // immediately either way.
        boolean waitUntilStarted = SubscriptionAnnotations.pushCatchUpShouldWaitUntilStarted(annotation.startupMode());
        if (SubscriptionAnnotations.subscriptionsStartOnTheirOwn(applicationContext)) {
            // Held until the startup scan is done, like every other asynchronous start
            startupSubscribes.run(() -> {
                boolean waits = waitUntilStarted && BackgroundStartup.waitsForCatchUp("@Projection", id, subscribable);
                // With waits the catch-up replay finishes here before handing over to the live push feed. Without it
                // the replay runs on its own thread and this returns straight away.
                Subscription subscription = runner.project(id, projection, materializedView, null, waits);
                if (catchupModel == null) {
                    bareFeedCancellations.add(() -> pushModel.cancelSubscription(id));
                }
                // Checked after project(), because that is what subscribes, and the model does not refuse a subscribe
                // once close() has shut it down. It starts a replay instead, and by then the model is out of the queue
                // and close() cannot stop it a second time.
                if (stopIfClosing(catchupModel, subscribable, id)) {
                    return;
                }
                if (!waits) {
                    // Nobody is left to see this replay fail, so join it on a thread of this registrar's own purely to
                    // record the failure. Stopping it is close()'s job through the model, so this needs no stop of its own.
                    runInBackground("occurrent-push-catchup-watch", id, subscription::waitUntilStarted, () -> {
                    }, false);
                }
            });
            return;
        }
        // This feed bypasses the SubscriptionModel bean entirely, so manual mode's own withholding never reaches it.
        // Defer the same work instead, to run once the application starts this projection itself. It has to be the
        // same work: ManualStartPushSources.start returns void, so the application never sees the handle and could
        // not watch a background replay for itself.
        applicationContext.getBean(ManualStartPushSources.class).register(id, () -> {
            boolean waits = waitUntilStarted && BackgroundStartup.waitsForCatchUp("@Projection", id, subscribable);
            Subscription deferred = runner.project(id, projection, materializedView, null, waits);
            if (catchupModel == null) {
                bareFeedCancellations.add(() -> pushModel.cancelSubscription(id));
            }
            // Runs on whichever thread called ManualStartPushSources.start, so close() may have gone past long ago.
            // Checked after project(), which is what subscribes, so a refusal here is taken with the subscribe
            // already done.
            if (stopIfClosing(catchupModel, subscribable, id)) {
                return false;
            }
            if (!waits) {
                // Answer ignored. This watches a replay the project() above already started, so a watcher close()
                // refused says nothing about whether the projection itself started.
                runInBackground("occurrent-push-catchup-watch", id, deferred::waitUntilStarted, () -> {
                }, false);
            }
            return true;
        });
    }


    // Common validation for a source=PUSH projection: no synchronous mode, no catch-up start knobs, must be a Projection.
    @SuppressWarnings("unchecked")
    private <S, E, ID> Projection<S, E, ID> validatePushDescriptor(org.occurrent.annotation.Projection annotation, String id, Object descriptor, boolean synchronous) {
        if (synchronous) {
            throw new IllegalArgumentException("@Projection '%s' cannot combine source=PUSH with mode=SYNCHRONOUS: a push feed is asynchronous.".formatted(id));
        }
        boolean catchesUp = annotation.catchup() == org.occurrent.annotation.Catchup.FROM_EVENT_STORE;
        if (annotation.startAt() != org.occurrent.annotation.StartPosition.DEFAULT || annotation.startAtGlobalPosition() >= 0
                || annotation.resumeBehavior() != ResumeBehavior.DEFAULT) {
            // The startupMode hint only makes sense under the default catchup. With catchup=NONE there is no replay to
            // move off the startup path, and startupMode is rejected there anyway (checked below).
            String reason = catchesUp
                    ? "It catches up before going live, but always from the beginning, so there is no start position to choose. Use startupMode = BACKGROUND to keep that replay off the startup path"
                    : "With catchup=NONE it takes live events only, so there is no history to position into";
            throw new IllegalArgumentException("@Projection '%s' with source=PUSH cannot set startAt, startAtGlobalPosition or resumeBehavior. %s, and live-resume is the broker's responsibility.".formatted(id, reason));
        }
        if (!catchesUp && annotation.startupMode() != StartupMode.DEFAULT) {
            throw new IllegalArgumentException("@Projection '%s' combines source=PUSH with catchup=NONE, so it replays nothing and there is no startup work for startupMode to decide about. Remove startupMode, or drop catchup=NONE if you meant the projection to catch up first.".formatted(id));
        }
        if (!(descriptor instanceof Projection<?, ?, ?> raw)) {
            throw new IllegalArgumentException("@Projection '%s' with source=PUSH must return a Projection. A DcbProjection push source is not supported, since a DCB boundary cannot be catch-up-replayed in position order.".formatted(id));
        }
        return (Projection<S, E, ID>) raw;
    }

    // Register a source=PUSH projection whose feed bean is a DomainEventFeed: the projection folds domain events directly
    // (no CloudEvent conversion on the live path). Catches up from the event store unless catchup = NONE, where it goes
    // live immediately instead and touches no event store at all.
    @SuppressWarnings("unchecked")
    private <E, S, ID> void registerDomainPushProjection(Method method, Class<?> implementation, org.occurrent.annotation.Projection annotation, String id, CloudEventConverter<E> converter, Object descriptor, boolean synchronous, DomainEventFeed<?> feedBean) {
        Projection<S, E, ID> projection = validatePushDescriptor(annotation, id, descriptor, synchronous);
        // Computed early: catchesUp is what actually decides whether this projection replays (it drives the view-DSL
        // replay lifecycle below, not a subscription model), so warnIfRecordingNeverResets
        // needs it before the view is wrapped.
        boolean catchesUp = annotation.catchup() == org.occurrent.annotation.Catchup.FROM_EVENT_STORE;
        warnIfRecordingNeverResets(id, annotation.recordAppliedAppends(), !catchesUp);
        // Listens to no model: a domain feed's own ReplayAware lifecycle (forwarded to the recording wrapper
        // through CatchupProjectionFeed's instanceof probe) is this composition's only replay signal, and there is
        // no subscription model behind it to hear the same catch-up from twice (ADR 132 decisions 8 and 12).
        MaterializedView<E> materializedView = wrapForRecording(annotation, id, resolveStoreView(annotation, method, implementation, projection, id), null, catchesUp);
        DomainEventFeed<E> feed = (DomainEventFeed<E>) feedBean;
        Filter eventFilter = ProjectionFilters.filterFor(converter, (Projection<?, E, ?>) projection);
        // Only read below where catchesUp is true, where a goLive() branch runs instead.
        boolean waitUntilStarted = SubscriptionAnnotations.pushCatchUpShouldWaitUntilStarted(annotation.startupMode());
        if (SubscriptionAnnotations.subscriptionsStartOnTheirOwn(applicationContext)) {
            if (catchesUp) {
                // Refused once close() has begun, as a manual start is, see registeredForCatchUp
                BackgroundCatchUp registration = registeredForCatchUp(feed, id, materializedView, eventFilter);
                if (registration != null) {
                    domainFeedsToCatchUp.add(new DomainFeedCatchUp(id, feed, waitUntilStarted, registration));
                }
            } else {
                LiveOnlyFeedActivation activation = registerLiveOnly(feed, id, materializedView, eventFilter);
                // Nothing to replay, so there is nothing to defer to catchUpCollectedFeeds(). Live once the startup
                // scan is done, like every other asynchronous start.
                if (activation != null) {
                    startupSubscribes.run(() -> goLive(feed, id, activation));
                }
            }
        } else {
            // register(...) alone puts the feed into buffering mode immediately, so deferring only the catch-up would
            // let acceptAndWait(...) buffer into a bounded buffer rather than fold, and eventually overflow it. Defer both
            // together, so nothing about this projection reaches the feed until the application starts it, and
            // running the deferred work leaves the feed in the same state registering it under auto mode would.
            applicationContext.getBean(ManualStartPushSources.class).register(id, () -> {
                // Refused once close() has begun. register(...) is what puts the feed into buffering mode, and a feed
                // has no unregister, so a start(id) arriving after the context closed would leave it buffering for the
                // life of the bean.
                if (closing) {
                    return false;
                }
                if (!catchesUp) {
                    LiveOnlyFeedActivation activation = registerLiveOnly(feed, id, materializedView, eventFilter);
                    return activation != null && goLive(feed, id, activation);
                }
                // Checked again before the registration, see registeredForCatchUp
                BackgroundCatchUp registration = registeredForCatchUp(feed, id, materializedView, eventFilter);
                if (registration == null) {
                    return false;
                }
                return startDomainFeedCatchUp(feed, id, waitUntilStarted, () -> feed.catchUp(id), registration);
            });
        }
    }

    // Resolve the read-model store into a MaterializedView. Selected by store() type or storeName() when set, otherwise
    // the unique bean of type MaterializedView, then ViewStateRepository, then Spring Data CrudRepository (any backend),
    // and finally the zero-config default the store starter contributes. All non-default options are first-class.
    @SuppressWarnings("unchecked")
    private <E, S, ID> MaterializedView<E> resolveStoreView(org.occurrent.annotation.Projection annotation, Method factoryMethod, Class<?> implementation, Projection<S, E, ID> projection, String id) {
        Object referencedStore = resolveStoreBeanByReference(annotation, id);
        if (referencedStore != null) {
            return toMaterializedView(referencedStore, projection, id);
        }
        Object materializedView = uniqueStoreBeanOrThrow(MaterializedView.class, id);
        if (materializedView != null) {
            return (MaterializedView<E>) materializedView;
        }
        Object repository = uniqueStoreBeanOrThrow(ViewStateRepository.class, id);
        if (repository != null) {
            return Projections.materializedView(projection, (ViewStateRepository<S, ID>) repository, id);
        }
        Object crudRepository = uniqueStoreBeanOrThrow(CrudRepository.class, id);
        if (crudRepository != null) {
            return Projections.materializedView(projection, crudBackedRepository((CrudRepository<S, ID>) crudRepository), id);
        }
        // No candidate store bean of any type exists, so fall back to the store starter's zero-config default. The
        // state type is reflected first, so a factory that declares none reports that (the actionable fix) rather than
        // a missing provider.
        Class<S> stateType = (Class<S>) reflectStateType(factoryMethod, implementation, id);
        return Projections.materializedView(projection, defaultProjectionStore(stateType, id), id);
    }

    private <S, ID> ViewStateRepository<S, ID> defaultProjectionStore(Class<S> stateType, String id) {
        // getIfAvailable() applies @Primary and @Fallback resolution and only throws when the container genuinely
        // cannot pick, so an ambiguous seam is reported with the annotation id rather than as a bare Spring failure.
        final DefaultProjectionStoreProvider provider;
        try {
            provider = applicationContext.getBeanProvider(DefaultProjectionStoreProvider.class).getIfAvailable();
        } catch (NoUniqueBeanDefinitionException e) {
            String[] providerNames = applicationContext.getBeanNamesForType(DefaultProjectionStoreProvider.class);
            throw new IllegalStateException(("@Projection '%s' found %d DefaultProjectionStoreProvider beans (%s) and cannot pick one to create the zero-config default read-model store. " +
                    "Declare a MaterializedView, ViewStateRepository or CrudRepository bean, select one with store/storeName, or mark one provider @Primary.").formatted(id, providerNames.length, String.join(", ", providerNames)), e);
        }
        if (provider == null) {
            throw new IllegalStateException(("@Projection '%s' found no read-model store bean and this starter contributes no zero-config default. " +
                    "Declare a MaterializedView, ViewStateRepository or CrudRepository bean, or select one with store/storeName.").formatted(id));
        }
        return provider.createDefaultProjectionStore(id, stateType);
    }

    // Resolve the store bean referenced by store() (bean type) or storeName() (bean name), or null when neither is set
    // so the caller applies convention-based resolution. store() and storeName() together pick one bean of the type
    // when several exist.
    private Object resolveStoreBeanByReference(org.occurrent.annotation.Projection annotation, String id) {
        Class<?> storeType = annotation.store();
        String storeName = annotation.storeName();
        boolean byType = storeType != Void.class;
        boolean byName = !storeName.isBlank();
        if (byType) {
            if (byName) {
                try {
                    return applicationContext.getBean(storeName, storeType);
                } catch (BeansException e) {
                    throw new IllegalArgumentException("@Projection '%s' could not resolve a store bean named '%s' of type %s: %s".formatted(id, storeName, storeType.getName(), e.getMessage()), e);
                }
            }
            String[] names = applicationContext.getBeanNamesForType(storeType);
            if (names.length == 0) {
                throw new IllegalStateException("@Projection '%s' found no bean of type %s. Declare one, or leave store unset to resolve by convention.".formatted(id, storeType.getName()));
            }
            if (names.length > 1) {
                throw new IllegalStateException("@Projection '%s' found %d beans of type %s (%s) and cannot pick one. Disambiguate with storeName = \"beanName\".".formatted(id, names.length, storeType.getName(), String.join(", ", names)));
            }
            return applicationContext.getBean(names[0]);
        }
        if (byName) {
            try {
                return applicationContext.getBean(storeName);
            } catch (BeansException e) {
                throw new IllegalArgumentException("@Projection '%s' could not resolve a store bean named '%s': %s".formatted(id, storeName, e.getMessage()), e);
            }
        }
        return null;
    }

    // Returns the single bean of the given store type, or null when there is none so the caller tries the next type
    // (and finally the zero-config default). Throws when several beans of the type exist, since the application
    // provided store beans but none is uniquely selectable, and silently materializing elsewhere would hide that.
    private Object uniqueStoreBeanOrThrow(Class<?> storeType, String id) {
        String[] names = applicationContext.getBeanNamesForType(storeType);
        if (names.length == 0) {
            return null;
        }
        if (names.length > 1) {
            throw new IllegalStateException(("@Projection '%s' found %d %s beans (%s) and cannot pick one. Name the store bean with storeName = \"beanName\".").formatted(id, names.length, storeType.getSimpleName(), String.join(", ", names)));
        }
        return applicationContext.getBean(names[0]);
    }

    @SuppressWarnings("unchecked")
    private <E, S, ID> MaterializedView<E> toMaterializedView(Object storeBean, Projection<S, E, ID> projection, String id) {
        if (storeBean instanceof MaterializedView<?> materializedView) {
            return (MaterializedView<E>) materializedView;
        }
        if (storeBean instanceof ViewStateRepository<?, ?> repository) {
            return Projections.materializedView(projection, (ViewStateRepository<S, ID>) repository, id);
        }
        if (storeBean instanceof CrudRepository<?, ?> crudRepository) {
            return Projections.materializedView(projection, crudBackedRepository((CrudRepository<S, ID>) crudRepository), id);
        }
        throw new IllegalArgumentException("@Projection '%s' store bean must be a MaterializedView, a ViewStateRepository, or a Spring Data CrudRepository, but was %s.".formatted(id, storeBean.getClass().getName()));
    }

    private <S, ID> ViewStateRepository<S, ID> crudBackedRepository(CrudRepository<S, ID> crudRepository) {
        return ViewStateRepository.create(
                instanceId -> crudRepository.findById(instanceId).orElse(null),
                (instanceId, state) -> crudRepository.save(state));
    }

    private static Class<?> reflectStateType(Method factoryMethod, Class<?> implementation, String id) {
        Class<?> stateType = HandlerScan.returnTypeArgument(factoryMethod, implementation, 0);
        if (stateType != null) {
            return stateType;
        }
        throw new IllegalArgumentException(("@Projection '%s' needs a read-model store: either name one with store=\"beanName\" (a MaterializedView, ViewStateRepository, or CrudRepository), " +
                "or declare the factory return type with a concrete state type (for example Projection<MyView, MyEvent, String>) so the read model can use the store's zero-config default.").formatted(id));
    }

    // Unset knobs keep their own default, so setting one does not reset the other.
    // Package-private for a direct unit test: resolution is easy to get subtly wrong and needs no Spring context.
    static CatchupThenLiveOptions catchupThenLiveOptions(OccurrentProperties properties) {
        CatchupThenLiveProperties configured = properties.getSubscription().getCatchupThenLive();
        Integer dedupCacheSize = configured.getDedupCacheSize();
        Integer maxBufferedEvents = configured.getMaxBufferedEvents();
        if (dedupCacheSize == null && maxBufferedEvents == null) {
            return CatchupThenLiveOptions.defaults();
        }
        return new CatchupThenLiveOptions(
                dedupCacheSize == null ? CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE : dedupCacheSize,
                maxBufferedEvents == null ? CatchupThenLiveOptions.DEFAULT_MAX_BUFFERED_EVENTS : maxBufferedEvents);
    }
}
