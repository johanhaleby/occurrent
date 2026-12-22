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

package org.occurrent.subscription.blocking.durable.catchup;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Opens asynchronously like a MongoDB subscription model, and loses the first live start it opens after running
 * {@code writtenInTheGap}, or every one when asked to. The handle of an open that loses the history never reads as
 * started, and a resume returns the handle of the open it makes. A resume delivers what is written from the moment it
 * was accepted, as a MongoDB subscription model resumes at a position it read before the resume returned, and a resume
 * of a stopped model sets it running again. A resume of a subscription that runs, or whose open is still in flight,
 * throws {@link SubscriptionAlreadyRunningException}, and a subscribe of an id it knows throws
 * {@link DuplicateSubscriptionIdException}. A pause or a cancel takes the place of an open in flight, as a MongoDB
 * subscription model's stops a run whose change stream is still opening. The pause holds the subscription at the
 * position that open was given and keeps what the delegate held back for it, which a resume at that position delivers
 * and a resume anywhere else drops. The handle of an open that a pause took the place of waits for a later open to go
 * live, and never answers once a cancel or an open that gives up forgets the subscription. An open that a pause or a
 * cancel took the place of once {@code writtenInTheGap} ran reports nothing, and the next open at that live start
 * loses it. A listener that takes the subscription over gets it paused, otherwise it restarts from the present or is
 * forgotten. A pause while it restarts holds it paused at the present, and the restart stays current until a resume or
 * a cancel, as a MongoDB subscription model's run does. A stop pauses every subscription the delegate runs.
 * <p>
 * Counts the resumes it is asked for, and can hold the first open and the first pause until the test lets them go.
 * <p>
 * A stop while an open is in flight throws {@code UnsupportedOperationException} before it changes anything, since no
 * test needs it. Once a stop succeeds, no earlier automatic batch can resume a subscription or restart the delegate,
 * even if its start call already returned, timed out or was interrupted.
 * <p>
 * The in-memory delegate keeps no history, so this model differs from a MongoDB one in more than the history it loses
 * on purpose. What is written while the model is stopped is not delivered once the subscription resumes, and neither is
 * what is written while a subscription is paused, unless the pause took the place of the open of a resume and the next
 * resume is at the position it holds. A resume at a checkpoint misses what was written between that checkpoint and the
 * resume.
 */
final class LiveStartLosingSubscriptionModel implements CheckpointAwareSubscriptionModel, HistoryLossReportingSubscriptions, RepositionableSubscriptions {

    private static final Duration AUTOMATIC_OPEN_TIMEOUT = Duration.ofSeconds(15);

    private final InMemorySubscriptionModel delegate;
    private final boolean restartSubscriptionsOnHistoryLost;
    private final boolean opensOnTheCallingThread;
    private final Runnable writtenInTheGap;
    private final AtomicBoolean losesTheNextOpen = new AtomicBoolean(true);
    private final AtomicBoolean firstOpen = new AtomicBoolean(true);
    private final AtomicBoolean firstPause = new AtomicBoolean(true);
    private volatile boolean losesEveryOpen;
    private volatile Runnable beforeTheFirstOpen = () -> {
    };
    private volatile Runnable beforeTheFirstPause = () -> {
    };
    private volatile Runnable beforeTheNextStart = () -> {
    };
    private volatile Runnable beforeTheNextResumedOpen = () -> {
    };
    private volatile @Nullable Runnable resumesWhereItWasHeldOnceThisReturns;
    private volatile @Nullable Runnable startResumesWhereItWasHeldOnceThisReturns;
    private volatile Runnable afterTheNextOpenEnds = () -> {
    };
    private final AtomicBoolean firstTakeOver = new AtomicBoolean(true);
    private final AtomicBoolean firstTakeOverHeld = new AtomicBoolean(true);
    private volatile Runnable beforeTheFirstTakeOverIsHeldPaused = () -> {
    };
    private volatile boolean refusesAPauseOfAHeldSubscription;
    private volatile Runnable betweenTheFirstTakeOverPauseAndWhatFollows = () -> {
    };
    private final AtomicInteger liveStartsRead = new AtomicInteger();
    private final Set<Checkpoint> lost = ConcurrentHashMap.newKeySet();
    private final List<HistoryLossListener> listeners = new CopyOnWriteArrayList<>();
    private final Map<String, Held> paused = new ConcurrentHashMap<>();
    // The open in flight per subscription, from the subscribe or resume that accepted it until it subscribes in the
    // delegate, holds the subscription paused or gives up. The subscription runs meanwhile, as a MongoDB subscription
    // model's does from the resume it accepts. A pause or a cancel meanwhile takes the open's place, as a MongoDB model's
    // stops a run whose change stream is still opening, and the open then changes nothing.
    // Also the lock. It is held for every read and write of this map and the opens in it, paused, the superseded handles
    // and the gates, and for every delegate call. A listener, a takeover's afterPause and a test's hook run without it,
    // since they call into this model from other threads
    private final Map<String, Opening> opening = new ConcurrentHashMap<>();
    private long stopGeneration;
    // The handles of the opens a pause took the place of, until a later open goes live and releases them, as a MongoDB
    // subscription model's handle of a run paused before it started waits for a later run to start
    private final Map<String, List<OpenHandle>> handlesOfSupersededOpens = new ConcurrentHashMap<>();

    final List<Checkpoint> readLiveStarts = new CopyOnWriteArrayList<>();
    final List<Checkpoint> openedAt = new CopyOnWriteArrayList<>();
    final List<Checkpoint> lostLiveStarts = new CopyOnWriteArrayList<>();
    final List<Checkpoint> restartedFromThePresent = new CopyOnWriteArrayList<>();
    final List<Checkpoint> resumeProbes = new CopyOnWriteArrayList<>();
    final AtomicInteger resumeCalls = new AtomicInteger();
    // The subscriptions a resume without a position resumed in the delegate, where the delegate held them paused
    final List<String> resumedInTheDelegate = new CopyOnWriteArrayList<>();
    // One entry per resume refused as already running, whether the subscription was live at that moment
    final List<Boolean> resumesRefusedAsRunning = new CopyOnWriteArrayList<>();
    final AtomicInteger takeOversAsked = new AtomicInteger();
    final AtomicInteger pauseCalls = new AtomicInteger();

    LiveStartLosingSubscriptionModel(InMemorySubscriptionModel delegate, boolean restartSubscriptionsOnHistoryLost, boolean opensOnTheCallingThread, Runnable writtenInTheGap) {
        this.delegate = delegate;
        this.restartSubscriptionsOnHistoryLost = restartSubscriptionsOnHistoryLost;
        this.opensOnTheCallingThread = opensOnTheCallingThread;
        this.writtenInTheGap = writtenInTheGap;
    }

    // A model made after the process that ran the other one restarted. The live starts it can't resume from stay lost, since
    // the history doesn't come back, its live starts go on from where the other one's were, and it keeps every open
    LiveStartLosingSubscriptionModel afterARestartOf(LiveStartLosingSubscriptionModel before) {
        lost.addAll(before.lost);
        liveStartsRead.set(before.liveStartsRead.get());
        return neverLosingAnOpen();
    }

    // The next open keeps its live start too, which it otherwise loses once, as the first open of a model made after a restart
    LiveStartLosingSubscriptionModel neverLosingAnOpen() {
        losesTheNextOpen.set(false);
        losesEveryOpen = false;
        return this;
    }

    LiveStartLosingSubscriptionModel losingEveryOpen() {
        losesEveryOpen = true;
        return this;
    }

    LiveStartLosingSubscriptionModel beforeTheFirstOpen(Runnable beforeTheFirstOpen) {
        this.beforeTheFirstOpen = beforeTheFirstOpen;
        return this;
    }

    // Runs once, on the thread that opens the next resume, before that open does anything
    LiveStartLosingSubscriptionModel beforeTheNextResumedOpen(Runnable beforeTheNextResumedOpen) {
        this.beforeTheNextResumedOpen = beforeTheNextResumedOpen;
        return this;
    }

    // Runs once, on the thread that opened, after the next open went live, held the subscription paused or gave up
    LiveStartLosingSubscriptionModel afterTheNextOpenEnds(Runnable afterTheNextOpenEnds) {
        this.afterTheNextOpenEnds = afterTheNextOpenEnds;
        return this;
    }

    // Runs once, at the start of the next start(..), on the thread that starts it
    LiveStartLosingSubscriptionModel beforeTheNextStart(Runnable beforeTheNextStart) {
        this.beforeTheNextStart = beforeTheNextStart;
        return this;
    }

    // Runs on the thread that found the history lost, once the listener answered that it takes the subscription over and
    // before the subscription is held paused. A pause made there finds a subscription the delegate doesn't know yet
    LiveStartLosingSubscriptionModel beforeTheFirstTakeOverIsHeldPaused(Runnable beforeTheFirstTakeOverIsHeldPaused) {
        this.beforeTheFirstTakeOverIsHeldPaused = beforeTheFirstTakeOverIsHeldPaused;
        return this;
    }

    // A pause of a subscription it holds paused throws SubscriptionNotRunningException, as a MongoDB subscription model does
    LiveStartLosingSubscriptionModel refusingAPauseOfAHeldSubscription() {
        refusesAPauseOfAHeldSubscription = true;
        return this;
    }

    // A resume without a position resumes where the subscription is held, once this returns, instead of at the present
    LiveStartLosingSubscriptionModel resumingWhereItWasHeldOnceThisReturns(Runnable beforeTheResumedOpen) {
        this.resumesWhereItWasHeldOnceThisReturns = beforeTheResumedOpen;
        return this;
    }

    // The next start(true) resumes subscriptions at their held positions once this hook returns. It skips IDs that
    // are no longer paused when claimed and waits up to 15 seconds for the whole batch. If the wait times out or is
    // interrupted, it reports unfinished IDs and completed failures. The batch can continue claiming subscriptions
    // until a stop succeeds.
    LiveStartLosingSubscriptionModel startResumingWhereItWasHeldOnceThisReturns(Runnable beforeTheStartResumes) {
        this.startResumesWhereItWasHeldOnceThisReturns = beforeTheStartResumes;
        return this;
    }

    LiveStartLosingSubscriptionModel betweenTheFirstTakeOverPauseAndWhatFollows(Runnable betweenTheFirstTakeOverPauseAndWhatFollows) {
        this.betweenTheFirstTakeOverPauseAndWhatFollows = betweenTheFirstTakeOverPauseAndWhatFollows;
        return this;
    }

    LiveStartLosingSubscriptionModel beforeTheFirstPause(Runnable beforeTheFirstPause) {
        this.beforeTheFirstPause = beforeTheFirstPause;
        return this;
    }

    // Whether the subscription runs in the delegate with no open in flight, as once an open went live
    boolean isLive(String subscriptionId) {
        synchronized (opening) {
            return !paused.containsKey(subscriptionId) && !opening.containsKey(subscriptionId) && delegate.isRunning(subscriptionId);
        }
    }

    private record Held(@Nullable SubscriptionFilter filter, Consumer<CloudEvent> action, StartAt heldAt, @Nullable Gate heldBack) {
        private Held(@Nullable SubscriptionFilter filter, Consumer<CloudEvent> action, StartAt heldAt) {
            this(filter, action, heldAt, null);
        }
    }

    // Compared by identity, so an open that something took the place of can't settle the open that follows it
    private static final class Opening {
        private final Held from;
        private final OpenHandle handle;
        private boolean wentLive;
        // What a resume subscribed in the delegate once it was accepted, null for the open of a subscribe
        private final @Nullable Gate gate;
        // Where the first takeover holds the subscription while its hook runs, so a pause meanwhile holds it there.
        // Set and cleared only while this open is current, so a later pause finds nothing once a pause or a cancel
        // took its place
        private @Nullable Held heldAtTheLoss;
        // What a pause that took this open's place holds paused, so a restart after a loss stays current until a resume
        // or a cancel replaces it
        private @Nullable Held heldByThePause;

        private Opening(Held from, OpenHandle handle, @Nullable Gate gate) {
            this.from = from;
            this.handle = handle;
            this.gate = gate;
        }

        private void markLive() {
            wentLive = true;
            handle.opened.countDown();
        }
    }

    // Holds back what the delegate gives a resumed subscription until its open settles, so a resume delivers what is
    // written from the moment it was accepted, as a MongoDB subscription model resumes at a position it read before the
    // resume returned. An open that goes live lets it through, one that gives up or that a cancel took the place of drops
    // it, and one that a pause took the place of keeps it held back until the next resume
    private static final class Gate {
        private final CountDownLatch settled = new CountDownLatch(1);
        private volatile boolean letsThrough;

        private Consumer<CloudEvent> around(Consumer<CloudEvent> action) {
            return event -> {
                try {
                    settled.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                if (letsThrough) {
                    action.accept(event);
                }
            };
        }

        private void letThrough() {
            letsThrough = true;
            settled.countDown();
        }

        private void drop() {
            settled.countDown();
        }
    }

    private static final class OpenHandle implements Subscription {
        private final String id;
        private final CountDownLatch opened = new CountDownLatch(1);

        private OpenHandle(String id) {
            this.id = id;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            try {
                return opened.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        OpenHandle handle = new OpenHandle(subscriptionId);
        Opening open = new Opening(new Held(filter, action, startAt), handle, null);
        synchronized (opening) {
            // Refused before the open in flight is replaced, as a MongoDB subscription model refuses an id it knows,
            // running or paused, whether the pause is held here or in the delegate
            if (opening.containsKey(subscriptionId) || paused.containsKey(subscriptionId) || delegate.isRunning(subscriptionId) || delegate.isPaused(subscriptionId)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            opening.put(subscriptionId, open);
        }
        openAccepted(subscriptionId, open, () -> open(subscriptionId, open, filter, startAt, action), null);
        return handle;
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
        return resume(subscriptionId, held -> startAt, () -> {
        }, false, null).orElseThrow();
    }

    private record AutomaticOpen(long stopGeneration, CompletableFuture<@Nullable Throwable> completion) {
    }

    // An automatic resume skips the subscription if a stop succeeded or the subscription is no longer paused.
    private Optional<Subscription> resume(String subscriptionId, Function<Held, StartAt> startAt, Runnable beforeTheOpen,
                                          boolean withoutAPosition, @Nullable AutomaticOpen automaticOpen) {
        Opening open;
        synchronized (opening) {
            if (automaticOpen != null && automaticOpen.stopGeneration() != stopGeneration) {
                return Optional.empty();
            }
            resumeCalls.incrementAndGet();
            Held held = paused.remove(subscriptionId);
            if (held == null) {
                if (automaticOpen != null) {
                    return Optional.empty();
                }
                if (isRunning(subscriptionId)) {
                    // A resume whose open is still in flight counts as running.
                    resumesRefusedAsRunning.add(isLive(subscriptionId));
                    throw new SubscriptionAlreadyRunningException(subscriptionId);
                }
                if (withoutAPosition && delegate.isPaused(subscriptionId)) {
                    resumedInTheDelegate.add(subscriptionId);
                    return Optional.of(delegate.resumeSubscription(subscriptionId));
                }
                throw new IllegalStateException("Subscription " + subscriptionId + " is not paused");
            }
            if (!delegate.isRunning()) {
                // A resume sets a stopped model running and the other subscriptions stay paused, as
                // ChangeStreamSubscriptions.resumeSubscription does, and the delegate's own resume does too
                delegate.start(false);
            }
            Held from = new Held(held.filter(), held.action(), startAt.apply(held));
            Gate gate = held.heldBack();
            if (gate != null && !(held.heldAt() instanceof StartAtCheckpoint at && from.heldAt() instanceof StartAtCheckpoint to && at.checkpoint.equals(to.checkpoint))) {
                dropHeldBack(subscriptionId, gate);
                gate = null;
            }
            if (gate == null) {
                gate = new Gate();
                delegate.subscribe(subscriptionId, from.filter(), StartAt.now(), gate.around(from.action()));
            } else if (delegate.isPaused(subscriptionId)) {
                // A stop paused the delegate's subscription that holds it back, so it is resumed there too
                delegate.resumeSubscription(subscriptionId);
            }
            open = new Opening(from, new OpenHandle(subscriptionId), gate);
            opening.put(subscriptionId, open);
        }
        Held from = open.from;
        Runnable beforeThisResumedOpen = beforeTheNextResumedOpen;
        beforeTheNextResumedOpen = () -> {
        };
        openAccepted(subscriptionId, open, () -> {
            beforeTheOpen.run();
            beforeThisResumedOpen.run();
            open(subscriptionId, open, from.filter(), from.heldAt(), from.action());
        }, automaticOpen == null ? null : automaticOpen.completion());
        return Optional.of(open.handle);
    }

    private void openAccepted(String subscriptionId, Opening open, Runnable opens,
                              @Nullable CompletableFuture<@Nullable Throwable> automaticOpen) {
        Runnable openThenDropFromOpening = () -> {
            try {
                opens.run();
            } finally {
                forgottenUnlessSettled(subscriptionId, open);
                Runnable afterThisOpen = afterTheNextOpenEnds;
                afterTheNextOpenEnds = () -> {
                };
                afterThisOpen.run();
            }
        };
        Runnable task = automaticOpen == null ? openThenDropFromOpening : () -> {
            try {
                openThenDropFromOpening.run();
                if (!open.wentLive) {
                    throw new IllegalStateException("Subscription " + subscriptionId + " did not go live");
                }
                automaticOpen.complete(null);
            } catch (Throwable failure) {
                automaticOpen.complete(failure);
            }
        };
        if (opensOnTheCallingThread) {
            task.run();
        } else {
            Thread.ofVirtual().name("live-start-losing-open-" + subscriptionId).start(task);
        }
    }

    // An open that gave up, or threw, without settling the subscription, which is forgotten
    private void forgottenUnlessSettled(String subscriptionId, Opening open) {
        synchronized (opening) {
            if (opening.remove(subscriptionId, open)) {
                discardGate(subscriptionId, open);
                handlesOfSupersededOpens.remove(subscriptionId);
            }
        }
    }

    // Every change an open makes once accepted goes through here, so an open that a pause, a cancel or a resume took the
    // place of changes nothing. A restart after a loss goes through whileStillCurrent instead. Checked under the lock the
    // change is made under, after any callback that can block. Null once something took the open's place
    private <T> @Nullable T whileCurrent(String subscriptionId, Opening open, Supplier<T> publish) {
        synchronized (opening) {
            return opening.get(subscriptionId) == open ? publish.get() : null;
        }
    }

    // Settles the subscription with change unless something took the open's place
    private boolean settled(String subscriptionId, Opening open, Runnable change) {
        return whileCurrent(subscriptionId, open, () -> {
            opening.remove(subscriptionId);
            change.run();
            return true;
        }) != null;
    }

    private boolean isCurrent(String subscriptionId, Opening open) {
        return whileCurrent(subscriptionId, open, () -> true) != null;
    }

    // For a restart after a loss, which a pause alone doesn't replace, as ChangeStreamSubscriptions' isCurrent answers.
    // Null once a resume or a cancel took the open's place
    private <T> @Nullable T whileStillCurrent(String subscriptionId, Opening open, Supplier<T> publish) {
        synchronized (opening) {
            boolean heldByItsPause = open.heldByThePause != null && paused.get(subscriptionId) == open.heldByThePause;
            return opening.get(subscriptionId) == open || heldByItsPause ? publish.get() : null;
        }
    }

    private boolean isStillCurrent(String subscriptionId, Opening open) {
        return whileStillCurrent(subscriptionId, open, () -> true) != null;
    }

    private void open(String subscriptionId, Opening open, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        if (firstOpen.compareAndSet(true, false)) {
            beforeTheFirstOpen.run();
        }
        if (!isCurrent(subscriptionId, open)) {
            // A pause or a cancel took its place while the hook held it, so the start position is never asked for
            return;
        }
        // Evaluated without the lock, since the function may call into this model, so a pause or a cancel can take the
        // open's place meanwhile
        StartAt resolved = startAt.get(new SubscriptionModelContext(InMemorySubscriptionModel.class));
        if (resolved instanceof StartAtCheckpoint position) {
            Checkpoint at = position.checkpoint;
            Boolean writesInTheGap = whileCurrent(subscriptionId, open, () -> {
                if (losesTheNextOpen.compareAndSet(true, false)) {
                    return true;
                }
                if (losesEveryOpen) {
                    lost.add(at);
                }
                return false;
            });
            if (writesInTheGap == null) {
                return;
            }
            if (writesInTheGap) {
                // The checkpoint is not in lost yet, so an open or a probe meanwhile still finds it resumable
                writtenInTheGap.run();
            }
            Boolean losesItsLiveStart;
            synchronized (opening) {
                // What the gap wrote is lost whether or not the open is still current, and a gap write that throws loses nothing
                if (writesInTheGap) {
                    lost.add(at);
                }
                losesItsLiveStart = whileCurrent(subscriptionId, open, () -> lost.contains(at) && lostLiveStarts.add(at));
            }
            if (losesItsLiveStart == null) {
                return;
            }
            if (losesItsLiveStart) {
                historyLost(subscriptionId, open, at);
                return;
            }
        }
        settled(subscriptionId, open, () -> {
            if (resolved instanceof StartAtCheckpoint position) {
                openedAt.add(position.checkpoint);
            }
            goesLive(subscriptionId, open, filter, action);
            open.markLive();
        });
    }

    // Called with the lock held
    private void goesLive(String subscriptionId, Opening open, @Nullable SubscriptionFilter filter, Consumer<CloudEvent> action) {
        if (open.gate == null) {
            delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        } else {
            open.gate.letThrough();
        }
        releaseTheHandlesOfSupersededOpens(subscriptionId);
    }

    // Called with the lock held
    private void goesLiveFromThePresent(String subscriptionId, Opening open) {
        discardGate(subscriptionId, open);
        delegate.subscribe(subscriptionId, open.from.filter(), StartAt.now(), open.from.action());
        releaseTheHandlesOfSupersededOpens(subscriptionId);
    }

    // Called with the lock held
    private void releaseTheHandlesOfSupersededOpens(String subscriptionId) {
        List<OpenHandle> handles = handlesOfSupersededOpens.remove(subscriptionId);
        if (handles != null) {
            handles.forEach(handle -> handle.opened.countDown());
        }
    }

    // Called with the lock held
    private void superseded(String subscriptionId, Opening open) {
        handlesOfSupersededOpens.computeIfAbsent(subscriptionId, __ -> new CopyOnWriteArrayList<>()).add(open.handle);
    }

    // Called with the lock held
    private void discardGate(String subscriptionId, @Nullable Opening open) {
        if (open != null) {
            dropHeldBack(subscriptionId, open.gate);
        }
    }

    // Called with the lock held. Cancels the delegate's subscription that held back what it was given
    private void dropHeldBack(String subscriptionId, @Nullable Gate gate) {
        if (gate != null) {
            gate.drop();
            delegate.cancelSubscription(subscriptionId);
        }
    }

    private void historyLost(String subscriptionId, Opening open, Checkpoint lostFrom) {
        if (!isCurrent(subscriptionId, open)) {
            // Something took the open's place, so no listener is asked
            return;
        }
        Held heldAtTheLoss = new Held(open.from.filter(), open.from.action(), StartAt.checkpoint(lostFrom));
        for (HistoryLossListener listener : listeners) {
            if (listener.handleHistoryLoss(subscriptionId, lostFrom) instanceof HistoryLossHandling.TakeOver takeOver) {
                if (firstTakeOverHeld.compareAndSet(true, false)) {
                    whileCurrent(subscriptionId, open, () -> open.heldAtTheLoss = heldAtTheLoss);
                    try {
                        beforeTheFirstTakeOverIsHeldPaused.run();
                    } finally {
                        whileCurrent(subscriptionId, open, () -> {
                            open.heldAtTheLoss = null;
                            return true;
                        });
                    }
                }
                boolean heldPaused = settled(subscriptionId, open, () -> {
                    discardGate(subscriptionId, open);
                    paused.put(subscriptionId, heldAtTheLoss);
                });
                if (firstTakeOver.compareAndSet(true, false)) {
                    betweenTheFirstTakeOverPauseAndWhatFollows.run();
                }
                if (!heldPaused) {
                    // A pause or a cancel took the open's place after the answer, so the takeover is dropped without
                    // afterPause, as a MongoDB subscription model drops a takeover of a run it finds no longer current
                    takeOversAsked.incrementAndGet();
                    return;
                }
                takeOver.afterPause().run();
                takeOversAsked.incrementAndGet();
                return;
            }
        }
        if (restartSubscriptionsOnHistoryLost) {
            Checkpoint present = whileStillCurrent(subscriptionId, open, () -> {
                Checkpoint restartedFrom = new StringBasedCheckpoint("present-" + liveStartsRead.incrementAndGet());
                restartedFromThePresent.add(restartedFrom);
                return restartedFrom;
            });
            if (present == null) {
                return;
            }
            // Told without the lock, and asked back whether the restart is still current, as a MongoDB subscription model's
            // listener is
            for (HistoryLossListener listener : listeners) {
                listener.restartingAfterHistoryLoss(subscriptionId, present, () -> isStillCurrent(subscriptionId, open));
            }
            whileStillCurrent(subscriptionId, open, () -> {
                if (opening.remove(subscriptionId, open)) {
                    goesLiveFromThePresent(subscriptionId, open);
                    open.markLive();
                } else {
                    // A pause took the restart's place, so the subscription is held paused at the present it restarts from
                    Held held = paused.get(subscriptionId);
                    dropHeldBack(subscriptionId, held.heldBack());
                    Held atThePresent = new Held(held.filter(), held.action(), StartAt.checkpoint(present));
                    paused.put(subscriptionId, atThePresent);
                    open.heldByThePause = atThePresent;
                }
                return true;
            });
        }
    }

    @Override
    public void addHistoryLossListener(HistoryLossListener listener) {
        listeners.add(listener);
    }

    @Override
    public void removeHistoryLossListener(HistoryLossListener listener) {
        listeners.remove(listener);
    }

    @Override
    public @Nullable Checkpoint globalCheckpoint() {
        Checkpoint liveStart = new StringBasedCheckpoint("live-start-" + liveStartsRead.incrementAndGet());
        readLiveStarts.add(liveStart);
        return liveStart;
    }

    @Override
    public boolean canResumeFrom(Checkpoint checkpoint) {
        resumeProbes.add(checkpoint);
        return !lost.contains(checkpoint);
    }

    // As the MongoDB models answer: it opens at any checkpoint but a catch-up's position, which it doesn't recognize
    @Override
    public boolean restartsAt(Checkpoint checkpoint) {
        return !AbstractCatchupSubscriptionModel.isCatchupCheckpoint(checkpoint);
    }

    @Override
    public void stop() {
        synchronized (opening) {
            Set<String> inFlight = new TreeSet<>(opening.keySet());
            if (!inFlight.isEmpty()) {
                throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't model a stop while the open of " + inFlight + " is in flight");
            }
            delegate.stop();
            stopGeneration++;
        }
    }

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        Runnable beforeThisStart = beforeTheNextStart;
        beforeTheNextStart = () -> {
        };
        beforeThisStart.run();
        Runnable beforeTheStartResumes = startResumesWhereItWasHeldOnceThisReturns;
        boolean resumesWhereHeld = resumeSubscriptionsAutomatically && beforeTheStartResumes != null;
        if (resumesWhereHeld) {
            startResumesWhereItWasHeldOnceThisReturns = null;
            beforeTheStartResumes.run();
        }
        Set<String> subscriptionsToResume;
        long stopGenerationAtStart;
        synchronized (opening) {
            delegate.start(resumeSubscriptionsAutomatically);
            subscriptionsToResume = resumesWhereHeld ? Set.copyOf(paused.keySet()) : Set.of();
            stopGenerationAtStart = stopGeneration;
        }
        if (subscriptionsToResume.isEmpty()) {
            return;
        }
        Map<String, CompletableFuture<@Nullable Throwable>> automaticOpens = new LinkedHashMap<>();
        subscriptionsToResume.forEach(id -> automaticOpens.put(id, new CompletableFuture<>()));
        CompletableFuture<Void> allOpens = CompletableFuture.allOf(automaticOpens.values().toArray(CompletableFuture<?>[]::new));
        long deadline = System.nanoTime() + AUTOMATIC_OPEN_TIMEOUT.toNanos();
        // A hook can block even when the fixture opens subscriptions one at a time.
        Thread.ofVirtual().name("live-start-losing-automatic-opens").start(() -> automaticOpens.forEach((subscriptionId, completion) -> {
            try {
                Optional<Subscription> resumed = resume(subscriptionId, Held::heldAt, () -> {
                }, false, new AutomaticOpen(stopGenerationAtStart, completion));
                if (resumed.isEmpty()) {
                    completion.complete(null);
                }
            } catch (Throwable failure) {
                completion.complete(failure);
            }
        }));
        Throwable waitFailure = null;
        try {
            allOpens.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            waitFailure = interrupted;
        } catch (TimeoutException timedOut) {
            waitFailure = timedOut;
        } catch (ExecutionException impossible) {
            throw new AssertionError("Automatic opens record failures as results", impossible);
        }

        reportAutomaticOpenFailures(automaticOpens, waitFailure);
    }

    private void reportAutomaticOpenFailures(Map<String, CompletableFuture<@Nullable Throwable>> automaticOpens, @Nullable Throwable waitFailure) {
        List<String> unfinished = new ArrayList<>();
        Map<String, Throwable> failures = new LinkedHashMap<>();
        automaticOpens.forEach((subscriptionId, completion) -> {
            if (!completion.isDone()) {
                unfinished.add(subscriptionId);
            } else {
                Throwable failure = completion.getNow(null);
                if (failure != null) {
                    failures.put(subscriptionId, failure);
                }
            }
        });
        if (waitFailure != null) {
            String reason = waitFailure instanceof InterruptedException ? "was interrupted" : "timed out";
            IllegalStateException failure = new IllegalStateException("Start " + reason + " waiting for automatic opens. Unfinished subscriptions "
                    + unfinished + ". Failed subscriptions " + failures.keySet(), waitFailure);
            failures.values().forEach(failure::addSuppressed);
            throw failure;
        }
        if (!failures.isEmpty()) {
            List<Throwable> causes = new ArrayList<>(failures.values());
            IllegalStateException failure = new IllegalStateException("Start failed to open subscriptions " + failures.keySet(), causes.getFirst());
            causes.subList(1, causes.size()).forEach(failure::addSuppressed);
            throw failure;
        }
    }

    @Override
    public boolean isRunning() {
        synchronized (opening) {
            return delegate.isRunning();
        }
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        synchronized (opening) {
            return !paused.containsKey(subscriptionId) && (opening.containsKey(subscriptionId) || delegate.isRunning(subscriptionId));
        }
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        synchronized (opening) {
            return paused.containsKey(subscriptionId) || delegate.isPaused(subscriptionId);
        }
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        Runnable beforeTheResumedOpen = resumesWhereItWasHeldOnceThisReturns;
        if (beforeTheResumedOpen == null) {
            return resume(subscriptionId, held -> StartAt.now(), () -> {
            }, true, null).orElseThrow();
        }
        return resume(subscriptionId, Held::heldAt, beforeTheResumedOpen, true, null).orElseThrow();
    }

    @Override
    public void pauseSubscription(String subscriptionId) {
        pauseCalls.incrementAndGet();
        if (firstPause.compareAndSet(true, false)) {
            beforeTheFirstPause.run();
        }
        synchronized (opening) {
            if (paused.containsKey(subscriptionId)) {
                if (refusesAPauseOfAHeldSubscription) {
                    throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
                }
                return;
            }
            if (!pausedHere(subscriptionId)) {
                delegate.pauseSubscription(subscriptionId);
            }
        }
    }

    // Called with the lock held. Takes the place of the open in flight, if any, and holds the subscription paused where
    // that open would have started it, as a MongoDB subscription model does
    private boolean pausedHere(String subscriptionId) {
        Opening inFlight = opening.remove(subscriptionId);
        if (inFlight == null) {
            return false;
        }
        superseded(subscriptionId, inFlight);
        Held heldWhileLosing = inFlight.heldAtTheLoss;
        if (heldWhileLosing != null) {
            // The first takeover's hook runs, so the subscription is held paused at the position it lost, and the takeover
            // that finds its open replaced is dropped without afterPause
            discardGate(subscriptionId, inFlight);
            paused.put(subscriptionId, heldWhileLosing);
            inFlight.heldByThePause = heldWhileLosing;
            return true;
        }
        // Keeps what the delegate held back for a resume, which the next resume at the same position delivers
        Held held = new Held(inFlight.from.filter(), inFlight.from.action(), inFlight.from.heldAt(), inFlight.gate);
        paused.put(subscriptionId, held);
        inFlight.heldByThePause = held;
        return true;
    }

    @Override
    public void cancelSubscription(String subscriptionId) {
        synchronized (opening) {
            discardGate(subscriptionId, opening.remove(subscriptionId));
            handlesOfSupersededOpens.remove(subscriptionId);
            Held held = paused.remove(subscriptionId);
            if (held != null) {
                dropHeldBack(subscriptionId, held.heldBack());
            } else {
                delegate.cancelSubscription(subscriptionId);
            }
        }
    }
}
