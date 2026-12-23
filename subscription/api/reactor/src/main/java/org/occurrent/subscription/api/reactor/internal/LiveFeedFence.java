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

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * Internal, not part of the public API. The reactor counterpart of the blocking {@code LiveFeedFence}. Records that
 * whatever feeds a reactor push model or domain event feed has its topology in place, and records when a catch-up in
 * front of it is let through to read the event store. The first {@link #open()} opens the fence for good. Every
 * {@link #open()} after a catch-up was let through throws, so a feeder that becomes ready after the read fails loudly
 * instead of missing the events stored between the read and its readiness. {@link #awaitPass} waits without parking a
 * thread.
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

    static final String MIGRATION_GUIDE = "https://github.com/johanhaleby/occurrent/blob/main/doc/migration/"
            + "upgrading-to-0.35.0.md#a-reactor-catch-up-waits-for-its-live-feed-before-it-replays";

    static final String REFUSED = "liveFeedReady() was called after a catch-up on this model or feed had already been "
            + "let through to read the event store. An event stored after that read and routed only to the feeder that "
            + "made this call reaches neither the catch-up nor the feeder, so the call is refused. Make every "
            + "liveFeedReady() call before the first catch-up starts. To recover, create a new model or feed, or "
            + "restart the application, and make every call on it before its catch-up starts. That catch-up replays the "
            + "events stored after the read, since a reactor catch-up marker is the position read before the replay. See "
            + MIGRATION_GUIDE + ".";

    private final Sinks.Empty<Void> opened = Sinks.empty();
    private volatile boolean open;
    // Taken by open() and by the pass, and held for nothing but reading or writing open and passed, so a refused open()
    // and a pass can't both believe they came first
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
            if (open) {
                return;
            }
            open = true;
        }
        // Outside the lock, since it wakes the waiting catch-ups, which run on a scheduler of their own
        opened.tryEmitEmpty();
    }

    /**
     * @return {@code true} once {@link #open()} has been called successfully.
     */
    public boolean isOpen() {
        return open;
    }

    /**
     * Lets the caller through to read the event store at once when the fence is open, which every later
     * {@link #open()} refuses.
     *
     * @return {@code true} when the caller was let through, and {@code false} when it has to wait in
     * {@link #awaitPass} instead.
     */
    public boolean passIfOpen() {
        return isOpen() && pass(() -> true);
    }

    /**
     * Waits until the fence is open and then lets the subscriber through to read the event store, which every later
     * {@link #open()} refuses. Asks {@code keepWaiting} when subscribed, then every {@value #CHECK_INTERVAL_MILLIS} ms
     * on the parallel scheduler, and once more after the fence has opened, and calls {@code onStillWaiting} once every
     * {@code warnInterval} for as long as it waits. No thread is parked while it waits. A wait that the fence's opening
     * ends emits on {@code boundedElastic}, so the caller of {@link #open()} runs none of the catch-up.
     *
     * @return A {@link Mono} that emits {@code true} once the fence is open and {@code keepWaiting} still answers
     * {@code true} after that, and the subscriber has been let through, or {@code false} as soon as
     * {@code keepWaiting} answers {@code false}, so a stop that comes while the fence opens is not lost and lets nobody
     * through.
     */
    public Mono<Boolean> awaitPass(BooleanSupplier keepWaiting, Duration warnInterval, Runnable onStillWaiting) {
        return Mono.defer(() -> {
            if (isOpen()) {
                return Mono.just(pass(keepWaiting));
            }
            long warnIntervalNanos = warnInterval.toNanos();
            AtomicLong nextWarningAt = new AtomicLong(System.nanoTime() + warnIntervalNanos);
            Mono<Boolean> stopped = Flux.interval(Duration.ZERO, Duration.ofMillis(CHECK_INTERVAL_MILLIS))
                    .filter(tick -> {
                        if (!keepWaiting.getAsBoolean()) {
                            return true;
                        }
                        long now = System.nanoTime();
                        if (now - nextWarningAt.get() >= 0) {
                            onStillWaiting.run();
                            nextWarningAt.addAndGet(warnIntervalNanos);
                        }
                        return false;
                    })
                    .next()
                    .thenReturn(false);
            Mono<Boolean> opening = opened.asMono().thenReturn(true);
            return Mono.firstWithValue(opening, stopped)
                    .publishOn(Schedulers.boundedElastic())
                    // Asked after the fence opened, since a stop made while the wait was pending is seen only here
                    .map(isOpen -> isOpen && pass(keepWaiting));
        });
    }

    private boolean pass(BooleanSupplier keepWaiting) {
        if (!keepWaiting.getAsBoolean()) {
            return false;
        }
        synchronized (lock) {
            passed = true;
        }
        return true;
    }
}
