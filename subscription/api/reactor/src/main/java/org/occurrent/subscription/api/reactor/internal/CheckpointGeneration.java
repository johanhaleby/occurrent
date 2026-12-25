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
import org.jspecify.annotations.Nullable;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Internal, not part of the public API. The generation of a subscription's stored checkpoint that one start of the
 * reactor durable subscription model began from.
 * <p>
 * A checkpoint storage that keeps a generation per subscription id raises it each time a
 * {@code resolveFirstCheckpointRace} writes its candidate over a stored checkpoint, which moves the position earlier.
 * The model puts one instance per start in the Reactor context of the storage calls that start makes, under
 * {@link #CONTEXT_KEY}, from the read or pin of its first position to its last save, and one per try of the delete a
 * cancel makes, which the write back of a subscribe that took that delete over is made under too. Every try's
 * conditional delete is made under the generation the first try read, so a try after a failed one removes nothing a peer
 * moved earlier in between. The storage records
 * there the generation of the checkpoint a read, a resolve or a successful write answered with. It refuses a save or a
 * conditional delete while it stores a later generation than the one recorded, in the same single-document write,
 * with {@link org.occurrent.subscription.internal.NewerCheckpointRefusal}. So once a peer moved the position earlier, a
 * start or a cancel that read the checkpoint before that neither writes over it nor deletes it.
 * <p>
 * A storage that keeps no generation ignores the context, and nothing is refused then.
 */
@NullMarked
public final class CheckpointGeneration {

    /**
     * The key of the generation in the Reactor context.
     */
    public static final String CONTEXT_KEY = CheckpointGeneration.class.getName();

    private static final long NONE = -1;

    private final AtomicLong generation = new AtomicLong(NONE);

    /**
     * @param generation The generation of the checkpoint a storage call read or wrote
     */
    public void observed(long generation) {
        if (generation < 0) {
            throw new IllegalArgumentException("generation cannot be negative, was " + generation);
        }
        this.generation.set(generation);
    }

    /**
     * Records the generation {@code other} recorded, and nothing when it recorded none.
     *
     * @param other The generation recorded by storage calls made before this start was known
     */
    public void observedAs(CheckpointGeneration other) {
        long recorded = other.generation.get();
        if (recorded != NONE) {
            generation.set(recorded);
        }
    }

    /**
     * @return The generation last recorded, or empty when no storage call recorded one, as for a storage that keeps
     * none
     */
    public OptionalLong current() {
        long recorded = generation.get();
        return recorded == NONE ? OptionalLong.empty() : OptionalLong.of(recorded);
    }

    /**
     * @param context The context to put this generation in
     * @return {@code context} with this generation under {@link #CONTEXT_KEY}
     */
    public Context putIn(Context context) {
        return context.put(CONTEXT_KEY, this);
    }

    /**
     * @param context The context of a storage call
     * @return The generation in {@code context}, or {@code null} when the call wasn't made by a model that puts one
     * there
     */
    public static @Nullable CheckpointGeneration in(ContextView context) {
        return context.getOrDefault(CONTEXT_KEY, null);
    }

    @Override
    public String toString() {
        return "CheckpointGeneration{" + current() + "}";
    }
}
