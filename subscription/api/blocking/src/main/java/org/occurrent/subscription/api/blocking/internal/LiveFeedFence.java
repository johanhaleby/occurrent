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
 * topology in place, such as a broker queue that is declared and bound, and records when a catch-up in front of it is
 * let through to read the event store. The first {@link #open()} opens the fence for good. Every {@link #open()} after
 * a catch-up was let through throws, so a feeder that becomes ready after the read fails loudly instead of missing the
 * events stored between the read and its readiness.
 */
public final class LiveFeedFence {

    /**
     * How long {@link #awaitPass} waits between two calls to its {@code keepWaiting}, so a stop that answers through
     * it ends the wait within this many milliseconds.
     */
    public static final long CHECK_INTERVAL_MILLIS = 50;

    /**
     * How often a catch-up waiting on a closed fence logs a warning.
     */
    public static final Duration WARNING_INTERVAL = Duration.ofSeconds(10);

    /**
     * The sentence a catch-up's warning ends with, for a wait that a retry callback of a source still being built
     * can't get out of.
     */
    public static final String RETRY_CALLBACK_WARNING = "If a retry callback of a source that is still being built is "
            + "waiting for this catch-up, neither of them can finish, so start the catch-up after the source's build() "
            + "has returned.";

    static final String MIGRATION_GUIDE = "https://github.com/johanhaleby/occurrent/blob/main/doc/migration/"
            + "upgrading-to-0.35.0.md#a-source-built-after-a-catch-up-started-fails-its-build";

    static final String REFUSED = "liveFeedReady() was called after a catch-up on this model or feed had already been "
            + "let through to read the event store. An event stored after that read and routed only to the feeder that "
            + "made this call reaches neither the catch-up nor the feeder, so the call is refused. Build every source, "
            + "and make every liveFeedReady() call, before the first catch-up starts. To recover, create a new model or "
            + "feed, or restart the application, and build every source on it before its catch-up starts. Then get back "
            + "the events stored since the catch-up read the history, since a subscription whose catch-up marker is "
            + "stored doesn't replay them. See " + MIGRATION_GUIDE + " for the ways to do that.";

    private final CountDownLatch opened = new CountDownLatch(1);
    // Taken by open() and by the pass, and held for nothing but reading or writing passed, so a refused open() and a
    // pass can't both believe they came first
    private final Object lock = new Object();
    private boolean passed;

    /**
     * Opens the fence. Calling it again before a catch-up was let through does nothing.
     *
     * @throws IllegalStateException once a catch-up has been let through by {@link #awaitPass}, for every call made
     *                               after that, and the fence is left as it was.
     */
    public void open() {
        synchronized (lock) {
            if (passed) {
                throw new IllegalStateException(REFUSED);
            }
            opened.countDown();
        }
    }

    /**
     * @return {@code true} once {@link #open()} has been called successfully.
     */
    public boolean isOpen() {
        return opened.getCount() == 0;
    }

    /**
     * Waits until the fence is open and then lets the caller through to read the event store, which every later
     * {@link #open()} refuses. Asks {@code keepWaiting} before the first wait, then every
     * {@value #CHECK_INTERVAL_MILLIS} ms, and once more after the fence has opened, and calls {@code onStillWaiting}
     * once every {@code warnInterval} for as long as it waits.
     *
     * @return {@code true} once the fence is open and {@code keepWaiting} still answers {@code true} after that, and the
     * caller has been let through, or {@code false} as soon as {@code keepWaiting} answers {@code false}, so a stop
     * that comes while the fence opens is not lost and lets nobody through.
     * @throws InterruptedException if the thread is interrupted, before or while it waits on a closed fence. Nobody is
     *                              let through then.
     */
    public boolean awaitPass(BooleanSupplier keepWaiting, Duration warnInterval, Runnable onStillWaiting) throws InterruptedException {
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
        if (!keepWaiting.getAsBoolean()) {
            return false;
        }
        synchronized (lock) {
            passed = true;
        }
        return true;
    }
}
