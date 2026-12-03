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

package org.occurrent.springboot.common.internal;

import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.Queue;

/**
 * Holds back the asynchronous subscriptions the startup scan registers until {@link #start()}, so no delivery runs, and
 * no handler writes through the application service, before every synchronous handler has registered. A subscription
 * registered on the thread running {@link #start()}, while it runs, is held back too. A subscription registered on
 * another thread meanwhile, or after {@link #start()} has returned, starts at once.
 */
public final class StartupSubscribes {

    // Read and changed only while holding its own lock, like started and draining
    private final Queue<Runnable> heldBack = new ArrayDeque<>();
    private boolean started;
    private @Nullable Thread draining;

    /**
     * Runs {@code start} now, or from {@link #start()} when it's held back, see
     * {@link #runTellingWhetherHeldBack(Start)}.
     */
    public void run(Runnable start) {
        runTellingWhetherHeldBack(heldBack -> start.run());
    }

    /**
     * Like {@link #run(Runnable)}, and tells {@code start} whether it was held back. A start is held back when it comes
     * before {@link #start()}, or while {@link #start()} runs and on the thread running it. A start that was held back
     * runs from {@link #start()}, on the thread refreshing the application context, so nothing that runs after that
     * refresh has happened yet.
     */
    public void runTellingWhetherHeldBack(Start start) {
        synchronized (heldBack) {
            if (!started || draining == Thread.currentThread()) {
                heldBack.add(() -> start.run(true));
                return;
            }
        }
        start.run(false);
    }

    /**
     * Runs what was held back, in the order it came, on the calling thread. That includes a start one of them
     * registers on this thread, from a bean its replay builds, which runs after the ones already waiting. A second call
     * runs nothing.
     */
    public void start() {
        synchronized (heldBack) {
            if (started) {
                return;
            }
            started = true;
            draining = Thread.currentThread();
        }
        try {
            Runnable next;
            while ((next = nextHeldBack()) != null) {
                next.run();
            }
        } finally {
            // A start that threw ends the drain, and what is left would never run
            synchronized (heldBack) {
                draining = null;
                heldBack.clear();
            }
        }
    }

    private @Nullable Runnable nextHeldBack() {
        synchronized (heldBack) {
            return heldBack.poll();
        }
    }

    /**
     * A start that is told whether it was held back.
     */
    @FunctionalInterface
    public interface Start {
        void run(boolean heldBack);
    }
}
