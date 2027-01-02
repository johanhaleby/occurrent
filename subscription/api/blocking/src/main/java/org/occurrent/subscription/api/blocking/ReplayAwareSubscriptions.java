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

import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.CatchupListener;

import java.util.Objects;
import java.util.Optional;

/**
 * A subscription model that replays history before it delivers live events, and can say which of its subscriptions are
 * still in that replay.
 * <p>
 * Deliberately not answerable from {@link SubscriptionModelLifeCycle#isRunning(String)}, which is {@code true}
 * throughout a replay. A caller that needs the handover specifically has to be able to ask for it: a saga fed by such a
 * model gates its timers on being live, and firing a timeout mid-replay would decide against state that is only half
 * folded up.
 * <p>
 * Not every subscription model replays, so reach it with {@link #findIn(SubscriptionModelCapability)} rather than assuming a concrete class.
 */
@NullMarked
public interface ReplayAwareSubscriptions extends SubscriptionModelCapability {

    /**
     * Whether {@code subscriptionId} is still replaying history and has not yet handed over to live delivery.
     * <p>
     * {@code false} for an id this model has never seen, so never-subscribed and handed-over read the same way, which
     * is what a poll wants. {@code false} once a replay has ended, whether it finished, was stopped, or failed: a
     * failed subscription keeps its registration and refuses events, so ask {@link SubscriptionModelLifeCycle} about
     * that rather than this.
     *
     * @param subscriptionId The subscription to ask about.
     * @return {@code true} while a replay for this id is in flight.
     */
    boolean isCatchingUp(String subscriptionId);

    /**
     * Registers {@code listener} for {@code subscriptionId}'s catch-up boundaries, and answers whether this model
     * sends them at all.
     * <p>
     * The listener waits, and hears nothing, until the next subscribe of the id that this model accepts or the next
     * catch-up of the id that starts. A subscribe that listeners wait for tells them from then on instead of the ones
     * registered before them, since those were told about a subscription of the id that's gone. A subscribe that no
     * listener waits for keeps telling the ones registered before, so a listener registered once is still told after a
     * cancel and a new subscribe.
     * <p>
     * A listener registered while the id doesn't run, because it was never subscribed or is stopped, paused or
     * cancelled, is told from the id's next catch-up start instead of the listeners already told, as in 0.34.0. The id
     * counts as stopped or paused from the moment the stop or the pause takes effect, also while a catch-up of the id
     * that started before it is still finishing. So a caller that stops the id, registers a new listener and starts the id again doesn't have to remove
     * the old listener first. A listener registered while the id runs never replaces the ones already told. A catch-up
     * start other than an accepted subscribe, such as the replay of a start or a resume, tells it after them, and those
     * stay told. Listeners are told in the order they were registered. A listener whose subscribe is refused because
     * the id is taken is told the next catch-up of the subscription that holds the id, unless it's removed with
     * {@link #stopListeningForCatchup(String, CatchupListener)} before that catch-up starts.
     * <p>
     * Told rather than asked, because a caller that samples this model has to work out what happened between two of
     * its own readings, and a catch-up that started and finished in between looks like no catch-up at all. A model
     * that sends them calls {@link CatchupListener#catchupStarted(Object)} before the catch-up delivers anything and
     * {@link CatchupListener#historyRead(Object)} once the history it set out to read has been read, both naming
     * that catch-up. A subscribe that reads no history, such as one from {@code StartAt.now()}, sends
     * {@link CatchupListener#startedLive()} instead on the blocking catch-up models. A subscription registered paused
     * that reads no history sends it on its first resume, and one paused in the middle of its history sends it, after a
     * {@code historyRead} for that catch-up, when a resume at {@code StartAt.now()} starts it live.
     * <p>
     * Register before subscribing. A listener registered once a catch-up of the id has started hears nothing of that
     * catch-up, and a recording projection behind it would record the history of that catch-up as though it were live.
     * <p>
     * The default answers {@code false} and registers nothing, which is the honest answer for a model that cannot
     * tell its catch-ups apart. A caller then falls back to polling {@link #isCatchingUp(String)}, which cannot tell
     * the history a catch-up replays from what was written while it ran, so a recording projection behind such a
     * model records nothing for the whole catch-up
     * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>,
     * decision 6). Override it if your model replays.
     *
     * @param subscriptionId The subscription whose catch-ups the listener wants.
     * @param listener       Told when a catch-up begins and when its history has been read.
     * @return {@code true} when this model sends those, {@code false} when it does not and nothing was registered.
     */
    default boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
        return false;
    }

    /**
     * Removes {@code listener} from {@code subscriptionId}, so it's told no further catch-up boundaries. The listener
     * is compared by identity, and a listener that isn't registered is ignored.
     * <p>
     * Call it as soon as the subscribe the listener was registered for is refused. Otherwise the listener stays
     * registered and the next catch-up of that id tells it, also when that catch-up is a resume of the subscription
     * that holds the id.
     * <p>
     * The default does nothing, which matches the default {@link #listenForCatchup(String, CatchupListener)} that
     * registers nothing. A model that overrides {@code listenForCatchup} overrides both, and a wrapper that forwards
     * one forwards both.
     *
     * @param subscriptionId The subscription the listener was registered for.
     * @param listener       The listener to remove.
     */
    default void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
        Objects.requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Objects.requireNonNull(listener, "listener cannot be null");
    }

    /**
     * The replay-aware model behind {@code subscriptionModel}, unwrapping a {@link SubscriptionModelWrapper} until
     * one is found. An empty result means the model cannot say whether it is replaying, which is not the same as
     * having handed over.
     *
     * @param subscriptionModel A {@link Subscribable}, a {@link SubscriptionModelLifeCycle}, a whole {@link SubscriptionModel},
     *                          or a {@link SubscriptionModelWrapper} around one of these. Typed as {@link SubscriptionModelCapability}
     *                          because callers hold different subsets of a subscription model's capabilities, and no
     *                          existing type names their union.
     * @return The replay-aware model, or empty if nothing in the chain implements this.
     */
    static Optional<ReplayAwareSubscriptions> findIn(SubscriptionModelCapability subscriptionModel) {
        return subscriptionModel.capability(ReplayAwareSubscriptions.class);
    }
}
