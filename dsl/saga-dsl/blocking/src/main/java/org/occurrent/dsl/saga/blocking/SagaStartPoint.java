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

package org.occurrent.dsl.saga.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.saga.Saga;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.saga.SagaInput;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.SagaStateStoreActivations;
import org.occurrent.dsl.saga.SagaStateStoreActivations.SagaActivation;
import org.occurrent.dsl.saga.SagaStateStoreQueries;
import org.occurrent.dsl.saga.SagaStatus;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Tells the events a saga's subscription delivers before the saga's start point from the live ones, as
 * {@link SagaStateStoreActivations} describes. A delivery between a catch-up's start and the end of its history read is
 * history while the store records {@link SagaActivation#HISTORY}. Every other delivery is live. A
 * history read also ends when the model starts live delivery in its place. The end of the history read starts the write
 * of {@link SagaActivation#LIVE} on the executor {@link #goLiveOn} names, and a delivery outside a history read records
 * it too if nothing has yet, so every catch-up after that delivers live events only, whether or not a live event arrived
 * before a restart. {@link #pollLive} finds the record another node wrote.
 * <p>
 * A held or skipped record keeps an event of the history with {@link #HISTORY_EXTENSION} on it, so the runner still
 * applies it as history when it applies the record long after the start point. {@link #classify} takes the extension
 * off every delivered event before it decides, so only this class puts it on, and a saga that doesn't apply its history
 * without effects ignores it.
 */
@NullMarked
final class SagaStartPoint implements CatchupListener {

    /**
     * The extension the event of a held or skipped record has when it was delivered before the start point.
     */
    static final String HISTORY_EXTENSION = "occurrentsagahistory";

    private static final Logger log = LoggerFactory.getLogger(SagaStartPoint.class);

    private final String subscriptionId;
    private final @Nullable SagaStateStoreActivations activations;
    // False for a saga that doesn't apply its history without effects, which then ignores the mark on any event
    private final boolean appliesHistory;
    private volatile boolean live;
    private final CountDownLatch wentLive = new CountDownLatch(1);
    // False behind a subscription model that never says when a catch-up begins, since no delivery is history then
    private volatile boolean catchupsDeliverHistory = true;
    // The catch-up whose history read is still delivering, null outside one
    private final AtomicReference<@Nullable Object> replayingHistory = new AtomicReference<>();
    private volatile boolean historyWasRead;
    // Where the go-live write runs once the history is read, null until the runner wires its poller in
    private volatile @Nullable Executor goLiveExecutor;

    private SagaStartPoint(String subscriptionId, @Nullable SagaStateStoreActivations activations, boolean appliesHistory, boolean live) {
        this.subscriptionId = subscriptionId;
        this.activations = activations;
        this.appliesHistory = appliesHistory;
        this.live = live;
        if (live) {
            wentLive.countDown();
        }
    }

    /**
     * A start point every delivery is past, for a saga that doesn't apply its history without effects.
     */
    static SagaStartPoint alwaysLive(String subscriptionId) {
        return new SagaStartPoint(subscriptionId, null, false, true);
    }

    /**
     * The start point of {@code subscriptionId}, read from {@code stateStore} and recorded there first when it holds
     * none. Listens to the catch-ups of {@code subscriptionModel} while the saga is before it, so call it before the saga
     * subscribes.
     */
    static SagaStartPoint open(String subscriptionId, SagaStateStore<?> stateStore, SubscriptionModelCapability subscriptionModel) {
        if (!(stateStore instanceof SagaStateStoreActivations activations)) {
            return alwaysLive(subscriptionId);
        }
        // Live still applies a held or skipped record of the history without effects
        if (activations.activate(subscriptionId) == SagaActivation.LIVE) {
            return new SagaStartPoint(subscriptionId, activations, true, true);
        }
        SagaStartPoint startPoint = new SagaStartPoint(subscriptionId, activations, true, false);
        // A model that doesn't say when its catch-ups begin and end never marks a delivery as history, so the first
        // delivery records the saga live, as in 0.34.0
        startPoint.catchupsDeliverHistory = ReplayAwareSubscriptions.findIn(subscriptionModel).map(model -> model.listenForCatchup(subscriptionId, startPoint)).orElse(false);
        if (startPoint.catchupsDeliverHistory && holdsInstances(subscriptionId, stateStore)) {
            log.warn("Saga '{}' holds instances but its state store hasn't recorded it live, so its catch-up applies the events it reads without effects until the store records it. "
                     + "An event written before then gets no commands, so keep every writer of the saga's events stopped until SagaSubscription.isLive() returns true.", subscriptionId);
        }
        return startPoint;
    }

    // An empty store is a saga's first start, so only a saga that applied something before warns. Only the warning
    // needs the answer, so a failed read doesn't stop the start
    private static boolean holdsInstances(String subscriptionId, SagaStateStore<?> stateStore) {
        if (!(stateStore instanceof SagaStateStoreQueries<?> queries)) {
            return false;
        }
        // The store answers only for instances updated before the instant it gets, and one can have been updated in this
        // millisecond, or by a node whose clock is ahead
        Instant afterEveryUpdate = Instant.now().plus(Duration.ofDays(1));
        try {
            return Stream.of(SagaStatus.values()).anyMatch(status -> !queries.findByStatus(status, afterEveryUpdate, 1).isEmpty());
        } catch (RuntimeException e) {
            log.warn("Saga '{}' could not check whether its state store holds instances, and starts anyway. Its state store hasn't recorded it live, so if it applied events before, "
                     + "keep every writer of the saga's events stopped until SagaSubscription.isLive() returns true.", subscriptionId, e);
            return false;
        }
    }

    /**
     * Whether the state store records the saga live, or no delivery can be history because the subscription model never
     * says when a catch-up begins.
     */
    boolean isLive() {
        return live || !catchupsDeliverHistory;
    }

    /**
     * Blocks until {@link #isLive()} returns {@code true}, up to {@code timeout}, and returns whether it does.
     */
    boolean awaitLive(Duration timeout) throws InterruptedException {
        return isLive() || wentLive.await(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Stops listening to the catch-ups of {@code subscriptionModel}, for a saga run that fails before its subscribe
     * returns or whose subscribe was refused. Does nothing for a start point that never listened.
     */
    void stopListening(SubscriptionModelCapability subscriptionModel) {
        ReplayAwareSubscriptions.findIn(subscriptionModel).ifPresent(model -> model.stopListeningForCatchup(subscriptionId, this));
    }

    @Override
    public void catchupStarted(Object episode) {
        if (!live) {
            replayingHistory.set(episode);
        }
    }

    /**
     * Starts recording the saga live on the executor {@link #goLiveOn} names and returns without waiting for the store,
     * so a slow store doesn't hold up the catch-up. A saga stopped before its first live delivery then doesn't read an
     * event written while it was down as history on restart. A failed write is retried by the next delivery, which
     * fails with it, and by every poll of the saga's timers.
     */
    @Override
    public void historyRead(Object episode) {
        // Compared and set, so a catch-up that starts meanwhile still delivers history
        if (replayingHistory.compareAndSet(episode, null)) {
            historyWasRead = true;
            handOffGoingLive();
        }
    }

    /**
     * Starts recording the saga live, as {@link #historyRead} does, for a start that reads no history. Ignored while a
     * catch-up reads history.
     */
    @Override
    public void startedLive() {
        if (!live && replayingHistory.get() == null) {
            historyWasRead = true;
            handOffGoingLive();
        }
    }

    /**
     * Writes the record of the saga going live on {@code executor} from now on, and starts that write at once when the
     * history is already read.
     */
    void goLiveOn(Executor executor) {
        goLiveExecutor = executor;
        handOffGoingLive();
    }

    // Both historyRead and goLiveOn can submit the write when they race, and the second one finds the saga live
    private void handOffGoingLive() {
        Executor executor = goLiveExecutor;
        if (executor == null || live || !historyWasRead) {
            return;
        }
        try {
            executor.execute(this::pollLive);
        } catch (RejectedExecutionException e) {
            log.debug("Saga '{}' is closed, so it records that it went live on its next start instead.", subscriptionId);
        }
    }

    /**
     * Records the saga live when the history is read and the record is still missing, and otherwise asks the state store
     * whether another node has recorded it. Never throws, so the timer poller can call it on every tick, and a failed
     * call is tried again on the next one.
     */
    void pollLive() {
        if (isLive()) {
            return;
        }
        try {
            // Not before a history read ends, since a catch-up can tell this it started after the first tick
            if (historyWasRead && replayingHistory.get() == null) {
                goLive();
            } else if (activations != null && activations.activate(subscriptionId) == SagaActivation.LIVE) {
                // Also in the middle of a history read here, as after a restart, since the rest of it can hold events
                // written after the other node went live, whose commands are owed
                recordedLive();
            }
        } catch (RuntimeException e) {
            log.warn("Saga '{}' could not record that it went live, or ask its state store whether another node has, so it tries again on its next timer poll.", subscriptionId, e);
        }
    }

    /**
     * Whether the delivery about to be applied is before the start point. A delivery outside a history read records the
     * saga live before this returns if nothing has yet, and a failure to record it propagates, so the delivery is
     * offered again.
     */
    boolean isHistory() {
        if (live) {
            return false;
        }
        if (replayingHistory.get() != null) {
            return true;
        }
        goLive();
        return false;
    }

    private synchronized void goLive() {
        if (!live) {
            if (activations != null) {
                activations.goLive(subscriptionId);
            }
            recordedLive();
        }
    }

    private void recordedLive() {
        live = true;
        wentLive.countDown();
    }

    /**
     * {@code cloudEvent} as this start point classifies it. A saga that applies its history without effects gets it
     * marked with {@link #HISTORY_EXTENSION} when it's before the start point and without that extension otherwise, so
     * only this runner decides the mark, and every other saga gets it as delivered.
     */
    CloudEvent classify(CloudEvent cloudEvent) {
        if (!appliesHistory) {
            return cloudEvent;
        }
        CloudEvent delivered = unmarked(cloudEvent);
        return isHistory() ? markedAsHistory(delivered) : delivered;
    }

    /**
     * Whether {@code cloudEvent}, as {@link #classify} returned it, applies without effects. Always {@code false} for a
     * saga that doesn't apply its history without effects, whatever extensions the event has.
     */
    boolean appliesWithoutEffects(@Nullable CloudEvent cloudEvent) {
        return appliesHistory && cloudEvent != null && isHistory(cloudEvent);
    }

    private static CloudEvent markedAsHistory(CloudEvent cloudEvent) {
        return CloudEventBuilder.from(cloudEvent).withExtension(HISTORY_EXTENSION, "true").build();
    }

    private static boolean isHistory(CloudEvent cloudEvent) {
        return cloudEvent.getExtension(HISTORY_EXTENSION) != null;
    }

    /**
     * {@code cloudEvent} as it was delivered, without the mark {@link #markedAsHistory} put on it, for the converter and
     * the metadata a saga reads.
     */
    static CloudEvent unmarked(CloudEvent cloudEvent) {
        return isHistory(cloudEvent) ? CloudEventBuilder.from(cloudEvent).withoutExtension(HISTORY_EXTENSION).build() : cloudEvent;
    }

    /**
     * {@code saga} without its effects, which is how an event before the start point applies. It updates the state with
     * {@link Saga#evolve} and calls neither {@link Saga#onStart} nor {@link Saga#react}, so it dispatches no command and
     * arms no timer.
     */
    static <E, S extends @Nullable Object, C> Saga<E, S, C> withoutEffects(Saga<E, S, C> saga) {
        return new Saga<>() {
            @Override
            public S initialState() {
                return saga.initialState();
            }

            @Override
            public S evolve(S state, SagaInput<E> input) {
                return saga.evolve(state, input);
            }

            @Override
            public List<SagaEffect<C>> react(S state, SagaInput<E> input) {
                return List.of();
            }

            @Override
            public List<SagaEffect<C>> onStart(S state, EventMetadata metadata, E startEvent) {
                return List.of();
            }

            @Override
            public List<SagaEffect<C>> onStart(S state, E startEvent) {
                return List.of();
            }

            @Override
            public boolean isTerminal(S state) {
                return saga.isTerminal(state);
            }

            @Override
            public @Nullable String sagaId(E event) {
                return saga.sagaId(event);
            }

            @Override
            public Set<Class<? extends E>> startEventTypes() {
                return saga.startEventTypes();
            }

            @Override
            public Set<Class<? extends E>> eventTypes() {
                return saga.eventTypes();
            }

            @Override
            public @Nullable Filter narrowingFilter() {
                return saga.narrowingFilter();
            }

            @Override
            public @Nullable Filter replacementFilter() {
                return saga.replacementFilter();
            }
        };
    }
}
