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

package org.occurrent.subscription;

import org.jspecify.annotations.Nullable;

import java.util.Optional;

/**
 * Thrown when a subscription can't start because the history it would read from is gone, and nothing replays it.
 * {@code NativeMongoSubscriptionModel} and {@code SpringMongoSubscriptionModel} throw it when MongoDB answers a resume
 * with error 286 ({@code ChangeStreamHistoryLost}) while {@code restartSubscriptionsOnChangeStreamHistoryLost} is off.
 * MongoDB's error is in its cause chain.
 * <p>
 * The subscription delivers nothing until it is subscribed again from a position the history still has, such as the
 * beginning of a catch-up, or {@link StartAt#now()} when skipping the lost events is acceptable.
 */
public final class StartPositionLostException extends UnsupportedStartAtException {

    private final @Nullable Checkpoint lostFrom;

    /**
     * @param startAt  The start position that was refused
     * @param lostFrom The position the history no longer reaches back to, or {@code null} when the subscription had no
     *                 checkpoint to name, such as one that started at the present
     * @param message  The message to report
     */
    public StartPositionLostException(StartAt startAt, @Nullable Checkpoint lostFrom, String message) {
        super(startAt, message);
        this.lostFrom = lostFrom;
    }

    /**
     * @return The position the history no longer reaches back to, or empty when the subscription had no checkpoint to
     * name
     */
    public Optional<Checkpoint> lostFrom() {
        return Optional.ofNullable(lostFrom);
    }
}
