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

package org.occurrent.subscription.internal;

import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteCondition.NotOlderThan;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;

import static java.util.Objects.requireNonNull;

/**
 * A durable subscription model's own checkpoint save was refused because another writer stored a newer version of the
 * checkpoint than the version the save was made under, or a later generation than the one the save's start began from.
 * <p>
 * No later attempt of the same save can succeed while that newer version or generation is stored, so a subscription
 * model that runs the save ends the run rather than retry it. A refusal by version keeps the refusal the storage raised
 * as the cause.
 * <p>
 * Only the durable model raises this, for a save it made itself with {@link CheckpointWriteCondition#notOlderThan(long)},
 * and a reactor checkpoint storage raises it for a save the durable model made under an older generation, see
 * {@code org.occurrent.subscription.api.reactor.internal.CheckpointGeneration}. A
 * {@link CheckpointWriteConditionNotFulfilledException} thrown by an application handler or a quiet-position listener
 * is not one, and is retried like any other failure of the handler or the listener.
 */
@NullMarked
public final class NewerCheckpointRefusal extends IllegalStateException {

    /**
     * The id of the subscription whose checkpoint save was refused.
     */
    public final String subscriptionId;

    /**
     * {@code true} for a refusal by a later stored generation, see {@link #ofGeneration}, and {@code false} for a
     * refusal by a newer stored version, see {@link #of}. The durable model starts the run again from the stored
     * checkpoint after a refusal by generation, and ends it after a refusal by version.
     */
    public final boolean byGeneration;

    private NewerCheckpointRefusal(CheckpointWriteConditionNotFulfilledException refusal, long storedVersion) {
        super(String.format("Checkpoint save for subscription %s was refused by a newer stored checkpoint. Condition was %s but stored version was %d, so another node holds a newer checkpoint for this id.",
                refusal.subscriptionId, refusal.condition, storedVersion), refusal);
        this.subscriptionId = refusal.subscriptionId;
        this.byGeneration = false;
    }

    private NewerCheckpointRefusal(String subscriptionId, long storedGeneration, long generation) {
        super(String.format("Checkpoint save for subscription %s was refused, since another node moved its checkpoint to an earlier position after this subscription started. The save was made under generation %d but generation %d is stored, and the stored checkpoint is left as that node wrote it.",
                subscriptionId, generation, storedGeneration));
        this.subscriptionId = subscriptionId;
        this.byGeneration = true;
    }

    /**
     * @param subscriptionId   The id the save was made for
     * @param storedGeneration The generation stored when the save was refused
     * @param generation       The generation the save was made under, lower than {@code storedGeneration}
     * @return The refusal of a save made under an older generation than the one stored
     */
    public static NewerCheckpointRefusal ofGeneration(String subscriptionId, long storedGeneration, long generation) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        if (storedGeneration <= generation) {
            throw new IllegalArgumentException("storedGeneration " + storedGeneration + " must be later than generation " + generation);
        }
        return new NewerCheckpointRefusal(subscriptionId, storedGeneration, generation);
    }

    /**
     * @param error          The error the save failed with
     * @param subscriptionId The id the save was made for
     * @param attempted      The condition the save was made under
     * @return {@code true} when {@code error} is a refusal of {@code attempted} for {@code subscriptionId} by a stored
     * version newer than the one {@code attempted} allows
     */
    public static boolean refuses(Throwable error, String subscriptionId, CheckpointWriteCondition attempted) {
        return error instanceof CheckpointWriteConditionNotFulfilledException refusal
                && attempted instanceof NotOlderThan(long writeVersion)
                && refusal.subscriptionId.equals(subscriptionId)
                && refusal.condition.equals(attempted)
                && refusal.storedVersion.isPresent()
                && refusal.storedVersion.getAsLong() > writeVersion;
    }

    /**
     * @param error An error {@link #refuses} answered {@code true} for
     * @return The refusal as a {@code NewerCheckpointRefusal}
     */
    public static NewerCheckpointRefusal of(Throwable error) {
        CheckpointWriteConditionNotFulfilledException refusal = (CheckpointWriteConditionNotFulfilledException) error;
        return new NewerCheckpointRefusal(refusal, refusal.storedVersion.orElseThrow());
    }

    /**
     * @param error Any error
     * @return {@code true} when {@code error} or one of its causes is a {@code NewerCheckpointRefusal}
     */
    public static boolean isIn(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof NewerCheckpointRefusal) {
                return true;
            }
        }
        return false;
    }
}
