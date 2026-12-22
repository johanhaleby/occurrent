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
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
 * of a stopped model sets it running again. A resume while an earlier open is in flight throws
 * {@code SubscriptionAlreadyRunningException}, and a subscribe throws {@code DuplicateSubscriptionIdException}. A pause
 * or a cancel takes the place of an open in flight, as a MongoDB subscription model's stops a run whose change stream
 * is still opening. The pause holds the subscription at the position that open was given and keeps what the delegate
 * held back for it, which a resume at that position delivers and a resume anywhere else drops. The handle of an open
 * that a pause took the place of waits for a later open to go live, and never answers once a cancel or an open that
 * gives up forgets the subscription. An open that a pause or a cancel took the place of once {@code writtenInTheGap} ran
 * reports nothing, and the next open at that live start loses it. A listener that takes the subscription over gets it
 * paused, otherwise it restarts from the present or is forgotten. A pause while it restarts holds it paused at the
 * present, and the restart stays current until a resume or a cancel, as a MongoDB subscription model's run does. A stop
 * pauses every subscription the delegate runs.
 * <p>
 * Counts the resumes it is asked for, and can hold the first open and the first pause until the test lets them go. It
 * can also hold the first takeover between its pause and what it runs after the pause, and resume a subscription
 * without a position where it lost the history, as a MongoDB subscription model does. When asked to, start(true)
 * resumes each subscription it holds paused where it lost the history too, and so does the next resume of one it holds
 * paused, at the position that resume gives if any, and that subscription then runs until the
 * test reports the loss of that position, as a MongoDB subscription model whose change stream is still opening does.
 * <p>
 * A stop while an open is in flight, or while a loss of the history is being reported, throws
 * {@code UnsupportedOperationException} before it changes anything, since no test needs it.
 * <p>
 * The in-memory delegate keeps no history, so this model differs from a MongoDB one in more than the history it loses
 * on purpose. What is written while the model is stopped is not delivered once the subscription resumes, and neither is
 * what is written while a subscription is paused, unless the pause took the place of the open of a resume and the next
 * resume is at the position it holds. A resume at a checkpoint misses what was written between that checkpoint and the
 * resume. A resume without a position resumes at the present, and start(true) doesn't resume what this model holds
 * paused itself, unless the test asks either one to resume where the subscription was held.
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
    private volatile Runnable beforeTheNextResumedOpen = () -> {
    };
    private volatile Runnable afterTheNextOpenEnds = () -> {
    };
    private final AtomicBoolean firstTakeOver = new AtomicBoolean(true);
    private final AtomicBoolean firstTakeOverHeld = new AtomicBoolean(true);
    private volatile Runnable beforeTheFirstTakeOverIsHeldPaused = () -> {
    };
    private volatile boolean refusesAPauseOfAHeldSubscription;
    private volatile Runnable betweenTheFirstTakeOverPauseAndWhatFollows = () -> {
    };
    private volatile Function<String, @Nullable Boolean> answersIsPaused = subscriptionId -> null;
    private volatile @Nullable Runnable resumesWhereItWasHeldOnceThisReturns;
    private volatile @Nullable Runnable startResumesWhereItWasHeldOnceThisReturns;
    private final AtomicBoolean nextResumeResumesAsAStart = new AtomicBoolean();
    private volatile boolean resumeReportsTheLossInside;
    private final AtomicInteger liveStartsRead = new AtomicInteger();
    private final Set<Checkpoint> lost = ConcurrentHashMap.newKeySet();
    private final Set<Checkpoint> opensElsewhere = ConcurrentHashMap.newKeySet();
    private final List<HistoryLossListener> listeners = new CopyOnWriteArrayList<>();
    private final Map<String, Held> paused = new ConcurrentHashMap<>();
    // The open in flight per subscription, from the subscribe, resume or start that accepted it until it subscribes in
    // the delegate, holds the subscription paused or gives up. The subscription runs meanwhile, as a MongoDB subscription
    // model's does from the resume it accepts. A pause or a cancel meanwhile takes the open's place, as a MongoDB model's
    // stops a run whose change stream is still opening, and the open then changes nothing. A late loss report is in
    // flight here too, with the subscription held paused until the listeners answer.
    // Also the lock. It is held for every read and write of this map and the opens in it, paused, the superseded handles
    // and the gates, and for every delegate call. A listener, a takeover's afterPause and a test's hook run without it,
    // since they call into this model from other threads
    private final Map<String, Opening> opening = new ConcurrentHashMap<>();
    // The handles of the opens a pause took the place of, until a later open goes live and releases them, as a MongoDB
    // subscription model's handle of a run paused before it started waits for a later run to start
    private final Map<String, List<OpenHandle>> handlesOfSupersededOpens = new ConcurrentHashMap<>();

    final List<Checkpoint> readLiveStarts = new CopyOnWriteArrayList<>();
    final List<Checkpoint> openedAt = new CopyOnWriteArrayList<>();
    final List<Checkpoint> lostLiveStarts = new CopyOnWriteArrayList<>();
    final List<Checkpoint> restartedFromThePresent = new CopyOnWriteArrayList<>();
    final List<Checkpoint> resumeProbes = new CopyOnWriteArrayList<>();
    // Where each resume that nextResumeResumingWhereItWasHeldAsAStartDoes asked for resumed a subscription
    final List<Checkpoint> resumedAsAStartAt = new CopyOnWriteArrayList<>();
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

    // Runs once, on the thread of the next open a resume makes, once the resume was accepted and before the open
    LiveStartLosingSubscriptionModel beforeTheNextResumedOpen(Runnable beforeTheNextResumedOpen) {
        this.beforeTheNextResumedOpen = beforeTheNextResumedOpen;
        return this;
    }

    // Runs once, on the thread of the next open to end, once it went live, held the subscription paused, gave up or
    // found that a pause or a cancel took its place
    LiveStartLosingSubscriptionModel afterTheNextOpenEnds(Runnable afterTheNextOpenEnds) {
        this.afterTheNextOpenEnds = afterTheNextOpenEnds;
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

    // The next resume of a subscription held here resumes it as start(true) does when asked to, where it was held or at
    // the position the resume gives, so that subscription runs until the loss of that position is reported. With
    // reportsTheLossInside the resume reports it before it returns, otherwise the test does
    LiveStartLosingSubscriptionModel nextResumeResumingWhereItWasHeldAsAStartDoes(boolean reportsTheLossInside) {
        this.resumeReportsTheLossInside = reportsTheLossInside;
        this.nextResumeResumesAsAStart.set(true);
        return this;
    }

    // Each subscription a start resumed at the lost position loses it, as a MongoDB subscription model reports it once
    // the change stream it opens there fails. The open stays current while the listeners are asked, so a pause or a cancel
    // meanwhile takes its place and the loss changes nothing, as for any other open. Each open is reported once, so
    // reports from two threads notify the listeners once
    void losesWhatAStartResumedAt(Checkpoint lostFrom) {
        List<Map.Entry<String, Opening>> resumedThere;
        synchronized (opening) {
            // Gone for every open there, so a takeover that probes it finds it lost and reads a live start again
            lost.add(lostFrom);
            resumedThere = opening.entrySet().stream()
                    .filter(entry -> entry.getValue().resumedByAStart && entry.getValue().from.heldAt() instanceof StartAtCheckpoint at && at.checkpoint.equals(lostFrom) && entry.getValue().reported.compareAndSet(false, true))
                    .map(entry -> Map.entry(entry.getKey(), entry.getValue()))
                    .toList();
        }
        resumedThere.forEach(entry -> {
            try {
                if (whileCurrent(entry.getKey(), entry.getValue(), () -> lostLiveStarts.add(lostFrom)) != null) {
                    historyLost(entry.getKey(), entry.getValue(), lostFrom);
                }
            } finally {
                forgottenUnlessSettled(entry.getKey(), entry.getValue());
            }
        });
    }

    // The run a pause stopped reports late that the position it was held at is gone. The report stays in flight as an
    // open while the listeners are asked, so a resume or a cancel meanwhile takes its place and the report changes nothing
    void losesTheHistoryOfWhatItHoldsPaused(String subscriptionId) {
        Opening report;
        Checkpoint lostFrom;
        synchronized (opening) {
            Held held = paused.get(subscriptionId);
            if (held == null || !(held.heldAt() instanceof StartAtCheckpoint at)) {
                throw new IllegalStateException("Subscription " + subscriptionId + " is not held paused at a checkpoint");
            }
            if (held.heldBack() != null) {
                // The position is gone, so what the delegate held back for a resume there is dropped
                dropHeldBack(subscriptionId, held.heldBack());
                held = new Held(held.filter(), held.action(), held.heldAt());
                paused.put(subscriptionId, held);
            }
            lostFrom = at.checkpoint;
            report = new Opening(held, new OpenHandle(subscriptionId), null);
            opening.put(subscriptionId, report);
        }
        try {
            historyLost(subscriptionId, report, lostFrom);
        } finally {
            synchronized (opening) {
                opening.remove(subscriptionId, report);
            }
        }
    }

    // heldBack is what the delegate holds back for a resume a pause took the place of, which a resume at heldAt lets through
    private record Held(@Nullable SubscriptionFilter filter, Consumer<CloudEvent> action, StartAt heldAt, @Nullable Gate heldBack) {
        private Held(@Nullable SubscriptionFilter filter, Consumer<CloudEvent> action, StartAt heldAt) {
            this(filter, action, heldAt, null);
        }
    }

    // Compared by identity, so an open that something took the place of can't settle the open that follows it
    private static final class Opening {
        private final Held from;
        private final OpenHandle handle;
        // What a resume subscribed in the delegate once it was accepted, null for the open of a subscribe or a late report
        private final @Nullable Gate gate;
        // Made by start(true) where the subscription was held, and open until the test reports the loss of that position
        private final boolean resumedByAStart;
        // Claimed under the lock by the first report of a loss of the position this open resumed at
        private final AtomicBoolean reported = new AtomicBoolean();
        // Where the first takeover holds the subscription while its hook runs, so a pause meanwhile holds it there.
        // Set and cleared only while this open is current, so a later pause finds nothing once a pause or a cancel
        // took its place
        private @Nullable Held heldAtTheLoss;
        // What a pause that took this open's place holds paused, so a restart after a loss stays current until a resume
        // or a cancel replaces it
        private @Nullable Held heldByThePause;

        private Opening(Held from, OpenHandle handle, @Nullable Gate gate) {
            this(from, handle, gate, false);
        }

        private Opening(Held from, OpenHandle handle, @Nullable Gate gate, boolean resumedByAStart) {
            this.from = from;
            this.handle = handle;
            this.gate = gate;
            this.resumedByAStart = resumedByAStart;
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
        openAccepted(subscriptionId, open, () -> open(subscriptionId, open, filter, startAt, action, handle));
        return handle;
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
        Runnable beforeThisResume = beforeTheNextResumeAt;
        beforeTheNextResumeAt = () -> {
        };
        beforeThisResume.run();
        Subscription resumedAsAStart = resumedAsAStartDoes(subscriptionId, held -> startAt);
        if (resumedAsAStart != null) {
            return resumedAsAStart;
        }
        return resume(subscriptionId, held -> startAt, () -> {
        }, false);
    }

    // The resume nextResumeResumingWhereItWasHeldAsAStartDoes asked for, at the position startAt gives, or null when none
    // was asked for or the subscription isn't held here
    private @Nullable Subscription resumedAsAStartDoes(String subscriptionId, Function<Held, StartAt> startAt) {
        if (!nextResumeResumesAsAStart.get()) {
            return null;
        }
        Held heldWhenAsked;
        synchronized (opening) {
            heldWhenAsked = paused.get(subscriptionId);
        }
        if (heldWhenAsked == null) {
            return null;
        }
        // Resolved outside the lock, as an open resolves it, so the position the open stands at is the one the loss names
        StartAt asked = startAt.apply(heldWhenAsked);
        StartAt resolved = asked.get(new SubscriptionModelContext(InMemorySubscriptionModel.class));
        StartAt resumedAt = resolved instanceof StartAtCheckpoint ? resolved : asked;
        Opening resumed;
        synchronized (opening) {
            Held held = paused.get(subscriptionId);
            if (held != heldWhenAsked || !nextResumeResumesAsAStart.compareAndSet(true, false)) {
                return null;
            }
            paused.remove(subscriptionId);
            resumeCalls.incrementAndGet();
            resumed = new Opening(new Held(held.filter(), held.action(), resumedAt), new OpenHandle(subscriptionId), held.heldBack(), true);
            opening.put(subscriptionId, resumed);
            if (delegate.isPaused(subscriptionId)) {
                delegate.resumeSubscription(subscriptionId);
            }
        }
        if (resumed.from.heldAt() instanceof StartAtCheckpoint at) {
            resumedAsAStartAt.add(at.checkpoint);
            if (resumeReportsTheLossInside) {
                losesWhatAStartResumedAt(at.checkpoint);
            }
        }
        return resumed.handle;
    }

    // A resume without a position resumes in the delegate a subscription the delegate holds paused
    private Subscription resume(String subscriptionId, Function<Held, StartAt> startAt, Runnable beforeTheOpen, boolean withoutAPosition) {
        resumeCalls.incrementAndGet();
        Opening open;
        synchronized (opening) {
            Held held = paused.remove(subscriptionId);
            if (held == null && isRunning(subscriptionId)) {
                throw new SubscriptionAlreadyRunningException(subscriptionId);
            } else if (held == null && withoutAPosition && delegate.isPaused(subscriptionId)) {
                // An open the delegate made runs there, so a pause pauses it there and a resume resumes it there
                resumedInTheDelegate.add(subscriptionId);
                return delegate.resumeSubscription(subscriptionId);
            } else if (held == null) {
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
            open(subscriptionId, open, from.filter(), from.heldAt(), from.action(), open.handle);
        });
        return open.handle;
    }

    private void openAccepted(String subscriptionId, Opening open, Runnable opens) {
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
        if (opensOnTheCallingThread) {
            openThenDropFromOpening.run();
        } else {
            Thread.ofVirtual().name("live-start-losing-open-" + subscriptionId).start(openThenDropFromOpening);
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

    // Every change an open makes once accepted goes through here, a late report's included, so an open that a pause, a
    // cancel or a resume took the place of changes nothing. A restart after a loss goes through whileStillCurrent
    // instead. Checked under the lock the change is made under, after any callback that can block. Null once something
    // took the open's place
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

    private void open(String subscriptionId, Opening open, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, OpenHandle handle) {
        if (firstOpen.compareAndSet(true, false)) {
            beforeTheFirstOpen.run();
        }
        // An open a pause or a cancel took the place of while the hook ran writes nothing, the function included
        if (!isCurrent(subscriptionId, open)) {
            return;
        }
        // A pause or a cancel can take the open's place while the function runs, as on a MongoDB subscription model, and
        // the open then publishes nothing of what it read
        StartAt resolved = startAt.get(new SubscriptionModelContext(InMemorySubscriptionModel.class));
        if (resolved instanceof StartAtCheckpoint position) {
            Checkpoint at = position.checkpoint;
            // Only an open still in flight loses its live start. One that a pause or a cancel took the place of while a
            // hook ran loses nothing, and the next open loses its own live start instead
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
                // Lost only once the gap is written, so an open or a resume probe at this checkpoint meanwhile finds it
                // still there, and a gap write that throws loses nothing
                writtenInTheGap.run();
            }
            // The written gap loses the checkpoint whether or not a pause or a cancel took the open's place meanwhile, as
            // the history a MongoDB model reads from is gone for every open there. An open that lost its place reports
            // nothing, and the next open at the checkpoint reports the loss
            Boolean losesItsLiveStart;
            synchronized (opening) {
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
            handle.opened.countDown();
        });
    }

    // Lets through what the delegate held back since the resume was accepted, or subscribes there at the present for the
    // open of a subscribe, and releases the handles of the earlier opens a pause replaced
    private void goesLive(String subscriptionId, Opening open, @Nullable SubscriptionFilter filter, Consumer<CloudEvent> action) {
        if (open.gate == null) {
            delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        } else {
            open.gate.letThrough();
        }
        releaseTheHandlesOfSupersededOpens(subscriptionId);
    }

    // Drops what a late report held paused too
    private void goesLiveFromThePresent(String subscriptionId, Opening open) {
        discardGate(subscriptionId, open);
        paused.remove(subscriptionId);
        delegate.subscribe(subscriptionId, open.from.filter(), StartAt.now(), open.from.action());
        releaseTheHandlesOfSupersededOpens(subscriptionId);
    }

    private void releaseTheHandlesOfSupersededOpens(String subscriptionId) {
        List<OpenHandle> handles = handlesOfSupersededOpens.remove(subscriptionId);
        if (handles != null) {
            handles.forEach(handle -> handle.opened.countDown());
        }
    }

    // Called with the lock held, once a pause took the open's place
    private void superseded(String subscriptionId, Opening open) {
        handlesOfSupersededOpens.computeIfAbsent(subscriptionId, __ -> new CopyOnWriteArrayList<>()).add(open.handle);
    }

    // Drops what the delegate holds back for the open of a resume, and the delegate's subscription that holds it back
    private void discardGate(String subscriptionId, @Nullable Opening open) {
        if (open != null) {
            dropHeldBack(subscriptionId, open.gate);
        }
    }

    private void dropHeldBack(String subscriptionId, @Nullable Gate gate) {
        if (gate != null) {
            gate.drop();
            delegate.cancelSubscription(subscriptionId);
        }
    }

    private void historyLost(String subscriptionId, Opening open, Checkpoint lostFrom) {
        if (!isCurrent(subscriptionId, open)) {
            // Paused or cancelled since the open began, so no listener is asked, as a MongoDB subscription model asks none
            // for a run it finds no longer current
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
                    // A pause, a cancel or a resume came after the answer and before this pause, so the subscription is
                    // held as it left it, and the takeover is dropped without afterPause, as a MongoDB subscription model
                    // drops a takeover of a run it finds no longer current
                    takeOversAsked.incrementAndGet();
                    return;
                }
                takeOver.afterPause().run();
                takeOversAsked.incrementAndGet();
                return;
            }
        }
        if (restartSubscriptionsOnHistoryLost) {
            // Once no listener took the subscription over, a pause doesn't stop the restart, as ChangeStreamSubscriptions
            // asks for the present and tells every listener while the run is paused, and a resume or a cancel that came
            // meanwhile doesn't stop it either. The listeners ask isCurrent themselves
            Checkpoint present = new StringBasedCheckpoint("present-" + liveStartsRead.incrementAndGet());
            // DurableSubscriptionModel asks isCurrent under the per-id lock its resume and cancel hold too, so it stores
            // nothing for a restart that a resume or a cancel took the place of
            for (HistoryLossListener listener : listeners) {
                listener.restartingAfterHistoryLoss(subscriptionId, present, () -> isStillCurrent(subscriptionId, open));
            }
            // Stricter than production, which restarts the change stream at the present it told the listeners, so an event
            // written while a listener stores its checkpoint is delivered there. Here the delegate subscribes at its own
            // present once the listeners are told, and that event is dropped. A subscribe in the delegate before the
            // listeners would take the id a resumed open's gate holds there
            // A restart a pause stopped stays held paused at the present, where a resume at the position it holds starts,
            // as ChangeStreamSubscriptions moves a run that no resume replaced to the position it restarts from
            whileStillCurrent(subscriptionId, open, () -> {
                restartedFromThePresent.add(present);
                if (opening.remove(subscriptionId, open)) {
                    goesLiveFromThePresent(subscriptionId, open);
                    open.handle.opened.countDown();
                } else {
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
        return !AbstractCatchupSubscriptionModel.isCatchupCheckpoint(checkpoint) && !opensElsewhere.contains(checkpoint);
    }

    // The delegate pauses every subscription it runs. A stop while an open is in flight, or while a loss of the history
    // is being reported, throws before it changes anything, since no test needs it modelled
    @Override
    public void stop() {
        synchronized (opening) {
            Set<String> inFlight = new TreeSet<>(opening.keySet());
            if (!inFlight.isEmpty()) {
                throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't model a stop while the open of " + inFlight + " is in flight");
            }
            delegate.stop();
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
        synchronized (opening) {
            if (resumesWhereHeld) {
                Set.copyOf(paused.keySet()).forEach(subscriptionId -> {
                    Held held = paused.remove(subscriptionId);
                    opening.put(subscriptionId, new Opening(held, new OpenHandle(subscriptionId), held.heldBack(), true));
                });
            }
            delegate.start(resumeSubscriptionsAutomatically);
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
        Boolean answered = answersIsPaused.apply(subscriptionId);
        if (answered != null) {
            return answered;
        }
        synchronized (opening) {
            return paused.containsKey(subscriptionId) || delegate.isPaused(subscriptionId);
        }
    }

    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        Subscription resumedAsAStart = resumedAsAStartDoes(subscriptionId, Held::heldAt);
        if (resumedAsAStart != null) {
            return resumedAsAStart;
        }
        Runnable beforeTheResumedOpen = resumesWhereItWasHeldOnceThisReturns;
        return beforeTheResumedOpen == null ? resume(subscriptionId, held -> StartAt.now(), () -> {
        }, true) : resume(subscriptionId, Held::heldAt, beforeTheResumedOpen, true);
    }

    @Override
    public void pauseSubscription(String subscriptionId) {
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

    // Called with the lock held. Holds paused a subscription whose open is in flight or whose history is being lost, and
    // answers whether it did. The delegate pauses any other
    private boolean pausedHere(String subscriptionId) {
        Opening inFlight = opening.remove(subscriptionId);
        if (inFlight == null) {
            return false;
        }
        superseded(subscriptionId, inFlight);
        Held heldWhileLosing = inFlight.heldAtTheLoss;
        if (heldWhileLosing != null) {
            // Holds the subscription paused from now on, as a MongoDB subscription model does, and the takeover that
            // finds its open replaced is dropped without afterPause
            discardGate(subscriptionId, inFlight);
            paused.put(subscriptionId, heldWhileLosing);
            inFlight.heldByThePause = heldWhileLosing;
            return true;
        }
        // Held at the position the open was given, so a resume opens it again, as a MongoDB subscription model holds a
        // run whose change stream is still opening. What the delegate holds back for the open of a resume stays held
        // back, so a resume at that position delivers it, as a MongoDB subscription model reads it from there
        Held held = new Held(inFlight.from.filter(), inFlight.from.action(), inFlight.from.heldAt(), inFlight.gate);
        paused.put(subscriptionId, held);
        inFlight.heldByThePause = held;
        return true;
    }

    @Override
    public void cancelSubscription(String subscriptionId) {
        Runnable beforeThisCancel = beforeTheNextCancel;
        beforeTheNextCancel = () -> {
        };
        beforeThisCancel.run();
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
