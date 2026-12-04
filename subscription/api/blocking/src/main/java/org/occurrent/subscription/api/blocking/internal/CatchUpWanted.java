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

package org.occurrent.subscription.api.blocking.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.function.BooleanSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. Lets the code that runs a blocking catch-up on the current thread withdraw it.
 * {@code CatchupProjectionFeed.catchUp()} asks right after it has counted the stops made so far, and when the answer
 * is {@code false} it returns without waiting for {@code liveFeedReady()}, reading the store or replaying, as a stopped
 * catch-up does. A stop made before that count doesn't stop the catch-up, so code that withdraws a catch-up before it
 * stops it always ends it. Either the feed sees the withdrawal, or the stop is newer than the count. The Spring Boot
 * starter withdraws the catch-ups it runs once its context begins to close.
 * <p>
 * Read on the thread that runs the catch-up, and only by the first {@code catchUp()} that thread reaches inside
 * {@link #askedDuring(BooleanSupplier, Runnable)}. That call takes the question for as long as it runs, so a
 * {@code catchUp()} that a fold or callback calls, on the same feed or another, is asked nothing. So the code that
 * asks wraps only the call to the feed it runs. A catch-up nothing asked it for is always wanted.
 */
@NullMarked
public final class CatchUpWanted {

    private static final ThreadLocal<@Nullable BooleanSupplier> WANTED = new ThreadLocal<>();

    private CatchUpWanted() {
    }

    /**
     * Runs {@code catchUp} with {@code stillWanted} asked on this thread, and puts back what was asked before once
     * {@code catchUp} returns or throws.
     */
    public static void askedDuring(BooleanSupplier stillWanted, Runnable catchUp) {
        requireNonNull(stillWanted, "stillWanted cannot be null");
        requireNonNull(catchUp, "catchUp cannot be null");
        @Nullable BooleanSupplier before = WANTED.get();
        WANTED.set(stillWanted);
        try {
            catchUp.run();
        } finally {
            if (before == null) {
                WANTED.remove();
            } else {
                WANTED.set(before);
            }
        }
    }

    /**
     * Takes the question off this thread, so code that {@code catchUp} calls while it runs is asked nothing.
     * {@link #askedDuring(BooleanSupplier, Runnable)} puts back what was asked before once it returns.
     *
     * @return {@code false} when the code that runs the catch-up on this thread has withdrawn it, {@code true}
     * otherwise.
     */
    public static boolean takeStillWanted() {
        @Nullable BooleanSupplier stillWanted = WANTED.get();
        WANTED.remove();
        return stillWanted == null || stillWanted.getAsBoolean();
    }
}
