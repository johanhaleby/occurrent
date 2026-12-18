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

/**
 * Internal, not part of the public API. A {@link HistoryLossListener} that a model which runs subscriptions in
 * {@link NativeRun}s tells which run lost the history. The model calls
 * {@link #handleHistoryLoss(String, Checkpoint, NativeRun)} in place of
 * {@link #handleHistoryLoss(String, Checkpoint)}, so a listener can tell a late report of a run that a pause and a
 * resume replaced from one of the run that reads now, even when both opened at the same position.
 */
@NullMarked
public interface RunBoundHistoryLossListener extends HistoryLossListener {

    /**
     * Answers as {@link #handleHistoryLoss(String, Checkpoint)} does, for the loss {@code run} ran into.
     */
    HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom, NativeRun run);
}
