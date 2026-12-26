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

import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.Checkpoint;

import static java.util.Objects.requireNonNull;

/**
 * Raised when the history the subscription model reads from no longer reaches back to a position a subscription
 * reads from, and the subscription isn't restarted from the present. It ends the {@code Flux} of
 * {@link HistoryLossReportingSubscriptions#subscribeFailingIfStartLost(org.occurrent.subscription.SubscriptionFilter, org.occurrent.subscription.StartAt)}
 * when the {@code Flux} lost the position it started at, and the {@code Flux} of
 * {@link HistoryLossReportingSubscriptions#subscribeFailingOnHistoryLoss(org.occurrent.subscription.SubscriptionFilter, org.occurrent.subscription.StartAt)}
 * whenever the history is lost. A subscription model configured not to restart after lost history, such as the
 * Reactor MongoDB one with {@code restartSubscriptionsOnChangeStreamHistoryLost} set to {@code false}, also ends a
 * plain {@code subscribe} {@code Flux} with it, and fails {@link Subscription#waitUntilStarted()} of a subscription
 * with an id with it. Its cause is what the model got from the history, such as the MongoDB error.
 */
@NullMarked
public class HistoryLostException extends RuntimeException {
    private final Checkpoint lostFrom;

    /**
     * @param lostFrom The position the subscription read from, which the history no longer reaches back to.
     * @param cause    What the subscription model got when it read from {@code lostFrom}.
     */
    public HistoryLostException(Checkpoint lostFrom, Throwable cause) {
        super("The history the subscription model reads from no longer reaches back to " + requireNonNull(lostFrom, "lostFrom cannot be null").asString(), cause);
        this.lostFrom = lostFrom;
    }

    /**
     * @return The position the subscription read from, which the history no longer reaches back to. It is the position
     * the subscription started at, or the one it had read to when it had read past that one.
     */
    public Checkpoint lostFrom() {
        return lostFrom;
    }
}
