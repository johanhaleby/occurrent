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

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Internal, not part of the public API. Records that whatever feeds a push model or a domain event feed has its
 * topology in place, such as a broker queue that is declared and bound, so a catch-up in front of it can tell. Once
 * opened it stays open, so it covers the first topology only. A catch-up doesn't wait for a source built later on
 * another queue, as in 0.34.0.
 */
public final class LiveFeedFence {

    /**
     * How long {@link #awaitOpen} waits between two calls to its {@code keepWaiting}, so a stop that answers through
     * it ends the wait within this many milliseconds.
     */
    public static final long CHECK_INTERVAL_MILLIS = 50;

    /**
     * How often a catch-up waiting on a closed fence logs a warning.
     */
    public static final Duration WARNING_INTERVAL = Duration.ofSeconds(10);

    private final CountDownLatch opened = new CountDownLatch(1);

    /**
     * Opens the fence. Calling it again does nothing.
     */
    public void open() {
        opened.countDown();
    }

    /**
     * @return {@code true} once {@link #open()} has been called.
     */
    public boolean isOpen() {
        return opened.getCount() == 0;
    }

    /**
     * Waits until the fence is open. Asks {@code keepWaiting} before the first wait, then every
     * {@value #CHECK_INTERVAL_MILLIS} ms, and once more after the fence has opened, and calls {@code onStillWaiting}
     * once every {@code warnInterval} for as long as it waits.
     *
     * @return {@code true} once the fence is open and {@code keepWaiting} still answers {@code true} after that, or
     * {@code false} as soon as {@code keepWaiting} answers {@code false}, so a stop that comes while the fence opens
     * is not lost.
     * @throws InterruptedException if the thread is interrupted, before or while it waits on a closed fence.
     */
    public boolean awaitOpen(BooleanSupplier keepWaiting, Duration warnInterval, Runnable onStillWaiting) throws InterruptedException {
        long warnIntervalNanos = warnInterval.toNanos();
        long nextWarningAt = System.nanoTime() + warnIntervalNanos;
        while (!isOpen()) {
            if (!keepWaiting.getAsBoolean()) {
                return false;
            }
            if (opened.await(CHECK_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)) {
                break;
            }
            if (System.nanoTime() - nextWarningAt >= 0) {
                onStillWaiting.run();
                nextWarningAt += warnIntervalNanos;
            }
        }
        // Asked after the fence opened, since a stop made while this thread was parked is seen only here
        return keepWaiting.getAsBoolean();
    }
}
