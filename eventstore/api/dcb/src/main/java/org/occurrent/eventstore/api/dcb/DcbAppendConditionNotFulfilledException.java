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

package org.occurrent.eventstore.api.dcb;

import org.jspecify.annotations.NullMarked;

import java.util.StringJoiner;

/**
 * Thrown when a DCB append condition detects a conflicting event.
 * <p>
 * {@link #appendCondition()} is the condition that was evaluated and
 * {@link #currentPosition()} is a position taken while the append was refused, for diagnostics. It has no ordering guarantee against the conflicting event or
 * against the event store's own current position, so don't resume a read or subscription from it.
 */
@NullMarked
public class DcbAppendConditionNotFulfilledException extends RuntimeException {
    private final DcbAppendCondition appendCondition;
    private final long currentPosition;

    /**
     * Creates an exception with the standard message for a failed DCB append condition. This is the message
     * every Occurrent event store produces, so prefer this constructor over supplying your own message.
     *
     * @param appendCondition The DCB append condition that was not fulfilled
     * @param currentPosition A position taken while the append was refused, for diagnostics, with no ordering guarantee against the conflicting event or against the event store's own current position. Don't resume a read or subscription from it.
     */
    public DcbAppendConditionNotFulfilledException(DcbAppendCondition appendCondition, long currentPosition) {
        this(appendCondition, currentPosition, "Append condition was not fulfilled.");
    }

    /**
     * Creates an exception for a failed DCB append condition.
     */
    public DcbAppendConditionNotFulfilledException(DcbAppendCondition appendCondition, long currentPosition, String message) {
        super(message);
        this.appendCondition = appendCondition;
        this.currentPosition = currentPosition;
    }

    /**
     * The DCB append condition that was not fulfilled.
     */
    public DcbAppendCondition appendCondition() {
        return appendCondition;
    }

    /**
     * A position taken while the append was refused, for diagnostics. It has no ordering guarantee against the conflicting event or against the event store's own current position.
     * Don't resume a read or subscription from it.
     */
    public long currentPosition() {
        return currentPosition;
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", DcbAppendConditionNotFulfilledException.class.getSimpleName() + "[", "]")
                .add("appendCondition=" + appendCondition)
                .add("currentPosition=" + currentPosition)
                .toString();
    }
}
