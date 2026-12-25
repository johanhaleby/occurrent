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
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;

import java.util.List;
import java.util.Set;

/**
 * Tells the events a saga's subscription delivers before the saga's start point from the live ones, as
 * {@link SagaStateStoreActivations} describes. A delivery between a catch-up's start and the end of its history read is
 * history while the store records {@link SagaActivation#HISTORY}. Every other delivery is live. The first one after
 * the subscription model has handed the subscription over to live delivery records {@link SagaActivation#LIVE} before
 * it applies, and every catch-up after that delivers live events only.
 * <p>
 * A held or skipped record keeps an event of the history with {@link #HISTORY_EXTENSION} on it, so the runner still
 * applies it as history when it applies the record long after the start point.
 */
@NullMarked
final class SagaStartPoint implements CatchupListener {

    /**
     * The extension the event of a held or skipped record has when it was delivered before the start point.
     */
    static final String HISTORY_EXTENSION = "occurrentsagahistory";

    private final String subscriptionId;
    private final @Nullable SagaStateStoreActivations activations;
    // Null for a model that can't say whether it's replaying
    private final @Nullable ReplayAwareSubscriptions model;
    private volatile boolean live;
    // The catch-up whose history read is still delivering, null outside one
    private volatile @Nullable Object replayingHistory;

    private SagaStartPoint(String subscriptionId, @Nullable SagaStateStoreActivations activations, @Nullable ReplayAwareSubscriptions model, boolean live) {
        this.subscriptionId = subscriptionId;
        this.activations = activations;
        this.model = model;
        this.live = live;
    }

    /**
     * A start point every delivery is past, for a saga that doesn't apply its history without effects.
     */
    static SagaStartPoint alwaysLive(String subscriptionId) {
        return new SagaStartPoint(subscriptionId, null, null, true);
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
        if (activations.activate(subscriptionId) == SagaActivation.LIVE) {
            return new SagaStartPoint(subscriptionId, activations, null, true);
        }
        ReplayAwareSubscriptions model = ReplayAwareSubscriptions.findIn(subscriptionModel).orElse(null);
        SagaStartPoint startPoint = new SagaStartPoint(subscriptionId, activations, model, false);
        // A model that doesn't say when its catch-ups begin and end never marks a delivery as history, so the first
        // delivery records the saga live, as in 0.34.0
        if (model != null) {
            model.listenForCatchup(subscriptionId, startPoint);
        }
        return startPoint;
    }

    @Override
    public void catchupStarted(Object episode) {
        if (!live) {
            replayingHistory = episode;
        }
    }

    @Override
    public void historyRead(Object episode) {
        if (replayingHistory == episode) {
            replayingHistory = null;
        }
    }

    /**
     * Whether the delivery about to be applied is before the start point. The first delivery after the handover records
     * the saga live before this returns, and a failure to record it propagates, so the delivery is offered again.
     */
    boolean isHistory() {
        if (live) {
            return false;
        }
        if (replayingHistory != null) {
            return true;
        }
        // Not recorded when the history read ends, since a catch-up stores a checkpoint only every so many events, and
        // a restart from one before the end would apply the rest of the history as live. The catch-up models with
        // checkpoint storage store where they go live, or the push catch-up marker, before they stop reporting the
        // catch-up, so a restart after the saga is recorded live reads no history again. A delivery in between is
        // live and records nothing
        if (model != null && model.isCatchingUp(subscriptionId)) {
            return false;
        }
        synchronized (this) {
            if (!live) {
                if (activations != null) {
                    activations.goLive(subscriptionId);
                }
                live = true;
            }
        }
        return false;
    }

    static CloudEvent markedAsHistory(CloudEvent cloudEvent) {
        return CloudEventBuilder.from(cloudEvent).withExtension(HISTORY_EXTENSION, "true").build();
    }

    static boolean isHistory(CloudEvent cloudEvent) {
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
