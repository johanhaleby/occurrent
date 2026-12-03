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
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Opens asynchronously like a MongoDB subscription model, and loses the first live start it opens after running
 * {@code writtenInTheGap}, or every one when asked to. The handle of an open that loses the history never reads as
 * started, and a resume returns the handle of the open it makes. A listener that takes the subscription over gets it
 * paused, otherwise it restarts from the present or is forgotten. Counts the resumes it is asked for, and can hold the
 * first open and the first pause until the test lets them go. It can also hold the first takeover between its pause
 * and what it runs after the pause, and resume a subscription without a position where it lost the history, as a
 * MongoDB subscription model does. When asked to, start(true) resumes each subscription it holds paused where it lost
 * the history too, and that subscription then runs until the test reports the loss of that position, as a MongoDB
 * subscription model whose change stream is still opening does.
 */
final class LiveStartLosingSubscriptionModel implements CheckpointAwareSubscriptionModel, HistoryLossReportingSubscriptions, RepositionableSubscriptions {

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
    private volatile Runnable beforeTheNextResumeAt = () -> {
    };
    private volatile Runnable beforeTheNextStart = () -> {
    };
    private volatile Runnable beforeTheNextCancel = () -> {
    };
    private final AtomicBoolean firstTakeOver = new AtomicBoolean(true);
    private final AtomicBoolean firstTakeOverHeld = new AtomicBoolean(true);
    private volatile Runnable beforeTheFirstTakeOverIsHeldPaused = () -> {
    };
    private final Map<String, Held> losingTheHistory = new ConcurrentHashMap<>();
    private final Set<String> pausedBeforeItHeldTheTakeOverPaused = ConcurrentHashMap.newKeySet();
    private volatile boolean refusesAPauseOfAHeldSubscription;
    private volatile Runnable betweenTheFirstTakeOverPauseAndWhatFollows = () -> {
    };
    private volatile Function<String, @Nullable Boolean> answersIsPaused = subscriptionId -> null;
    private volatile @Nullable Runnable resumesWhereItWasHeldOnceThisReturns;
    private volatile @Nullable Runnable startResumesWhereItWasHeldOnceThisReturns;
    private final Map<String, Held> runningWhereItWasHeld = new ConcurrentHashMap<>();
    private final AtomicInteger liveStartsRead = new AtomicInteger();
    private final Set<Checkpoint> lost = ConcurrentHashMap.newKeySet();
    private final Set<Checkpoint> opensElsewhere = ConcurrentHashMap.newKeySet();
    private final List<HistoryLossListener> listeners = new CopyOnWriteArrayList<>();
    private final Map<String, Held> paused = new ConcurrentHashMap<>();
    // Opens accepted and not yet returned, per subscription. A resume meanwhile throws SubscriptionAlreadyRunningException,
    // as the delegate's own resume does for a subscription it doesn't hold paused
    private final Map<String, Integer> opening = new ConcurrentHashMap<>();

    final List<Checkpoint> readLiveStarts = new CopyOnWriteArrayList<>();
    final List<Checkpoint> openedAt = new CopyOnWriteArrayList<>();
    final List<Checkpoint> lostLiveStarts = new CopyOnWriteArrayList<>();
    final List<Checkpoint> restartedFromThePresent = new CopyOnWriteArrayList<>();
    final List<Checkpoint> resumeProbes = new CopyOnWriteArrayList<>();
    final AtomicInteger resumeCalls = new AtomicInteger();
    final List<String> resumedInTheDelegate = new CopyOnWriteArrayList<>();
    final AtomicInteger takeOversAsked = new AtomicInteger();

    LiveStartLosingSubscriptionModel(InMemorySubscriptionModel delegate, boolean restartSubscriptionsOnHistoryLost, boolean opensOnTheCallingThread, Runnable writtenInTheGap) {
        this.delegate = delegate;
        this.restartSubscriptionsOnHistoryLost = restartSubscriptionsOnHistoryLost;
        this.opensOnTheCallingThread = opensOnTheCallingThread;
        this.writtenInTheGap = writtenInTheGap;
    }

    LiveStartLosingSubscriptionModel losingEveryOpen() {
        losesEveryOpen = true;
        return this;
    }

    // Positions it opens somewhere else than at, as a MongoDB model does with a resume token it can't read
    LiveStartLosingSubscriptionModel notRestartingAt(Checkpoint checkpoint) {
        opensElsewhere.add(checkpoint);
        return this;
    }

    // The next open keeps its live start too, which it otherwise loses once, as the first open of a model made after a restart
    LiveStartLosingSubscriptionModel neverLosingAnOpen() {
        losesTheNextOpen.set(false);
        losesEveryOpen = false;
        return this;
    }

    // A model made after the process that ran the other one restarted. The live starts it can't resume from stay lost, since
    // the history doesn't come back, its live starts go on from where the other one's were, and it keeps every open
    LiveStartLosingSubscriptionModel afterARestartOf(LiveStartLosingSubscriptionModel before) {
        lost.addAll(before.lost);
        liveStartsRead.set(before.liveStartsRead.get());
        return neverLosingAnOpen();
    }

    // From now on an open at a live start it has not lost already keeps it, as once the history reaches back far enough
    LiveStartLosingSubscriptionModel keepingEveryOpen() {
        losesEveryOpen = false;
        return this;
    }

    LiveStartLosingSubscriptionModel beforeTheFirstOpen(Runnable beforeTheFirstOpen) {
        this.beforeTheFirstOpen = beforeTheFirstOpen;
        return this;
    }

    // Runs once, at the start of the next resume at a given position and before the subscription is resumed
    LiveStartLosingSubscriptionModel beforeTheNextResumeAt(Runnable beforeTheNextResumeAt) {
        this.beforeTheNextResumeAt = beforeTheNextResumeAt;
        return this;
    }

    // Runs once, at the start of the next cancel, so a step that throws leaves the subscription held as it was
    LiveStartLosingSubscriptionModel beforeTheNextCancel(Runnable beforeTheNextCancel) {
        this.beforeTheNextCancel = beforeTheNextCancel;
        return this;
    }

    // Runs once, at the start of the next start(..), on the thread that starts it
    LiveStartLosingSubscriptionModel beforeTheNextStart(Runnable beforeTheNextStart) {
        this.beforeTheNextStart = beforeTheNextStart;
        return this;
    }

    LiveStartLosingSubscriptionModel beforeTheFirstPause(Runnable beforeTheFirstPause) {
        this.beforeTheFirstPause = beforeTheFirstPause;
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

    LiveStartLosingSubscriptionModel betweenTheFirstTakeOverPauseAndWhatFollows(Runnable betweenTheFirstTakeOverPauseAndWhatFollows) {
        this.betweenTheFirstTakeOverPauseAndWhatFollows = betweenTheFirstTakeOverPauseAndWhatFollows;
        return this;
    }

    // Answers isPaused(id) with what the function returns, and as it does without the function when that returns null, so a
    // test can have a pause land between two asks
    LiveStartLosingSubscriptionModel answeringIsPausedWith(Function<String, @Nullable Boolean> answer) {
        this.answersIsPaused = answer;
        return this;
    }

    LiveStartLosingSubscriptionModel resumingWhereItWasHeldOnceThisReturns(Runnable beforeTheResumedOpen) {
        this.resumesWhereItWasHeldOnceThisReturns = beforeTheResumedOpen;
        return this;
    }

    LiveStartLosingSubscriptionModel startResumingWhereItWasHeldOnceThisReturns(Runnable beforeTheStartResumes) {
        this.startResumesWhereItWasHeldOnceThisReturns = beforeTheStartResumes;
        return this;
    }

    // Each subscription a start resumed at the lost position loses it, as a MongoDB subscription model reports it once
    // the change stream it opens there fails
    void losesWhatAStartResumedAt(Checkpoint lostFrom) {
        runningWhereItWasHeld.forEach((subscriptionId, held) -> {
            if (held.heldAt() instanceof StartAtCheckpoint at && at.checkpoint.equals(lostFrom) && runningWhereItWasHeld.remove(subscriptionId, held)) {
                lostLiveStarts.add(lostFrom);
                historyLost(subscriptionId, held.filter(), lostFrom, held.action(), new OpenHandle(subscriptionId));
            }
        });
    }

    // The run a pause stopped reports late that the position it was held at is gone
    void losesTheHistoryOfWhatItHoldsPaused(String subscriptionId) {
        Held held = paused.get(subscriptionId);
        if (held == null || !(held.heldAt() instanceof StartAtCheckpoint at)) {
            throw new IllegalStateException("Subscription " + subscriptionId + " is not held paused at a checkpoint");
        }
        historyLost(subscriptionId, held.filter(), at.checkpoint, held.action(), new OpenHandle(subscriptionId));
    }

    private record Held(@Nullable SubscriptionFilter filter, Consumer<CloudEvent> action, StartAt heldAt) {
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
        opening.merge(subscriptionId, 1, Integer::sum);
        openAccepted(subscriptionId, () -> open(subscriptionId, filter, startAt, action, handle));
        return handle;
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
        Runnable beforeThisResume = beforeTheNextResumeAt;
        beforeTheNextResumeAt = () -> {
        };
        beforeThisResume.run();
        return resume(subscriptionId, held -> startAt, () -> {
        });
    }

    private Subscription resume(String subscriptionId, Function<Held, StartAt> startAt, Runnable beforeTheOpen) {
        resumeCalls.incrementAndGet();
        Held held;
        synchronized (opening) {
            held = paused.remove(subscriptionId);
            if (held != null) {
                opening.merge(subscriptionId, 1, Integer::sum);
            }
        }
        if (held == null && (opening.containsKey(subscriptionId) || isRunning(subscriptionId))) {
            throw new SubscriptionAlreadyRunningException(subscriptionId);
        } else if (held == null) {
            throw new IllegalStateException("Subscription " + subscriptionId + " is not paused");
        }
        OpenHandle resumed = new OpenHandle(subscriptionId);
        openAccepted(subscriptionId, () -> {
            beforeTheOpen.run();
            open(subscriptionId, held.filter(), startAt.apply(held), held.action(), resumed);
        });
        return resumed;
    }

    private void openAccepted(String subscriptionId, Runnable open) {
        Runnable openThenDropFromOpening = () -> {
            try {
                open.run();
            } finally {
                opening.computeIfPresent(subscriptionId, (id, opens) -> opens == 1 ? null : opens - 1);
            }
        };
        if (opensOnTheCallingThread) {
            openThenDropFromOpening.run();
        } else {
            Thread.ofVirtual().name("live-start-losing-open-" + subscriptionId).start(openThenDropFromOpening);
        }
    }

    private void open(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, OpenHandle handle) {
        if (firstOpen.compareAndSet(true, false)) {
            beforeTheFirstOpen.run();
        }
        StartAt resolved = startAt.get(new SubscriptionModelContext(InMemorySubscriptionModel.class));
        if (resolved instanceof StartAtCheckpoint position) {
            Checkpoint opening = position.checkpoint;
            if (losesTheNextOpen.compareAndSet(true, false)) {
                writtenInTheGap.run();
                lost.add(opening);
            } else if (losesEveryOpen) {
                lost.add(opening);
            }
            if (lost.contains(opening)) {
                lostLiveStarts.add(opening);
                historyLost(subscriptionId, filter, opening, action, handle);
                return;
            }
            openedAt.add(opening);
        }
        delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        handle.opened.countDown();
    }

    private void historyLost(String subscriptionId, @Nullable SubscriptionFilter filter, Checkpoint lostFrom, Consumer<CloudEvent> action, OpenHandle handle) {
        for (HistoryLossListener listener : listeners) {
            if (listener.handleHistoryLoss(subscriptionId, lostFrom) instanceof HistoryLossHandling.TakeOver takeOver) {
                if (firstTakeOverHeld.compareAndSet(true, false)) {
                    losingTheHistory.put(subscriptionId, new Held(filter, action, StartAt.checkpoint(lostFrom)));
                    try {
                        beforeTheFirstTakeOverIsHeldPaused.run();
                    } finally {
                        losingTheHistory.remove(subscriptionId);
                    }
                }
                paused.put(subscriptionId, new Held(filter, action, StartAt.checkpoint(lostFrom)));
                if (firstTakeOver.compareAndSet(true, false)) {
                    betweenTheFirstTakeOverPauseAndWhatFollows.run();
                }
                if (pausedBeforeItHeldTheTakeOverPaused.remove(subscriptionId)) {
                    // A pause came after the answer and before this pause, so the subscription is held paused, and the
                    // takeover is dropped without afterPause, as a MongoDB subscription model drops a takeover of a run it
                    // finds no longer current
                    takeOversAsked.incrementAndGet();
                    return;
                }
                takeOver.afterPause().run();
                takeOversAsked.incrementAndGet();
                return;
            }
        }
        if (restartSubscriptionsOnHistoryLost) {
            Checkpoint present = new StringBasedCheckpoint("present-" + liveStartsRead.incrementAndGet());
            restartedFromThePresent.add(present);
            for (HistoryLossListener listener : listeners) {
                listener.restartingAfterHistoryLoss(subscriptionId, present, () -> true);
            }
            delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
            handle.opened.countDown();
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
        return !AbstractCatchupSubscriptionModel.isCatchupCheckpoint(checkpoint) && !opensElsewhere.contains(checkpoint);
    }

    @Override
    public void stop() {
        delegate.stop();
    }

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        Runnable beforeThisStart = beforeTheNextStart;
        beforeTheNextStart = () -> {
        };
        beforeThisStart.run();
        Runnable beforeTheStartResumes = startResumesWhereItWasHeldOnceThisReturns;
        if (resumeSubscriptionsAutomatically && beforeTheStartResumes != null) {
            startResumesWhereItWasHeldOnceThisReturns = null;
            beforeTheStartResumes.run();
            Set.copyOf(paused.keySet()).forEach(subscriptionId -> {
                Held held = paused.remove(subscriptionId);
                if (held != null) {
                    runningWhereItWasHeld.put(subscriptionId, held);
                }
            });
        }
        delegate.start(resumeSubscriptionsAutomatically);
    }

    @Override
    public boolean isRunning() {
        return delegate.isRunning();
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return runningWhereItWasHeld.containsKey(subscriptionId) || !paused.containsKey(subscriptionId) && delegate.isRunning(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        Boolean answered = answersIsPaused.apply(subscriptionId);
        if (answered != null) {
            return answered;
        }
        return paused.containsKey(subscriptionId) || delegate.isPaused(subscriptionId);
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        // An open the delegate made runs there, so a pause pauses it there and a resume resumes it there
        if (!paused.containsKey(subscriptionId) && delegate.isPaused(subscriptionId)) {
            resumeCalls.incrementAndGet();
            resumedInTheDelegate.add(subscriptionId);
            return delegate.resumeSubscription(subscriptionId);
        }
        Runnable beforeTheResumedOpen = resumesWhereItWasHeldOnceThisReturns;
        return beforeTheResumedOpen == null ? resumeSubscription(subscriptionId, StartAt.now()) : resume(subscriptionId, Held::heldAt, beforeTheResumedOpen);
    }

    @Override
    public void pauseSubscription(String subscriptionId) {
        if (firstPause.compareAndSet(true, false)) {
            beforeTheFirstPause.run();
        }
        if (paused.containsKey(subscriptionId)) {
            if (refusesAPauseOfAHeldSubscription) {
                throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
            }
            return;
        }
        Held heldWhileLosing = losingTheHistory.get(subscriptionId);
        if (heldWhileLosing != null) {
            // Holds the subscription paused from now on, as a MongoDB subscription model does, and the takeover that
            // finds it paused is dropped without afterPause
            paused.put(subscriptionId, heldWhileLosing);
            pausedBeforeItHeldTheTakeOverPaused.add(subscriptionId);
            return;
        }
        Held resumedByAStart = runningWhereItWasHeld.remove(subscriptionId);
        if (resumedByAStart != null) {
            paused.put(subscriptionId, resumedByAStart);
            return;
        }
        delegate.pauseSubscription(subscriptionId);
    }

    @Override
    public void cancelSubscription(String subscriptionId) {
        Runnable beforeThisCancel = beforeTheNextCancel;
        beforeTheNextCancel = () -> {
        };
        beforeThisCancel.run();
        if (paused.remove(subscriptionId) != null | runningWhereItWasHeld.remove(subscriptionId) != null) {
            return;
        }
        delegate.cancelSubscription(subscriptionId);
    }
}
