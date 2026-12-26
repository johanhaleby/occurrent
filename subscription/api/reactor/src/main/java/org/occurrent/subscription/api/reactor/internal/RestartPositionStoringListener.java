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

package org.occurrent.subscription.api.reactor.internal;

import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.api.reactor.HistoryLossReportingSubscriptions.HistoryLossListener;
import reactor.core.publisher.Mono;

/**
 * Internal, not part of the public API. A {@link HistoryLossListener} that a model which runs subscriptions in
 * {@link NativeRun}s tells the position a subscription restarts from after its history was lost, before the change
 * stream opens there. A listener that stores it as the subscription's checkpoint keeps a process that stops before the
 * next save from resuming at the lost position and skipping everything written since the restart.
 * <p>
 * Answers {@link HistoryLossHandling#leaveToSubscriptionModel()} to every loss unless
 * {@link #handleHistoryLoss(String, Checkpoint)} is overridden.
 */
@NullMarked
public interface RestartPositionStoringListener extends HistoryLossListener {

    @Override
    default HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
        return HistoryLossHandling.leaveToSubscriptionModel();
    }

    /**
     * Called once the model knows where {@code run} restarts {@code subscriptionId} after its history was lost, and
     * before the change stream opens there. The change stream opens only once the returned {@code Mono} completes. A
     * failure fails that opening, and the model handles it as any other failure of the run, so a
     * {@code NewerCheckpointRefusal} ends the run and another failure opens again from the same moment after the run's
     * backoff, and calls this again.
     *
     * @param subscriptionId The subscription that lost its history.
     * @param restartedFrom  The position the subscription restarts from.
     * @param run            The run that restarts, which a pause, a cancel or a shutdown closes.
     * @return Completes once the position is handled.
     */
    Mono<Void> restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, NativeRun run);
}
