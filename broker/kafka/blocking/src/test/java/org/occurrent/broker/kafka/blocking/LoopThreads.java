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

package org.occurrent.broker.kafka.blocking;

import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.kafka.blocking.internal.KafkaAdmissionGate;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;

/**
 * The thread factory a test hands to a source builder, to own the thread of the consume loop. It keeps the thread
 * and the throwable the thread died with. It can hold the build inside {@code Thread.start()} until the loop is
 * parked at the admission gate, which is a state the test reads from the thread, so the build reaches its ready only
 * after the loop is known to be waiting before its first poll. It can also make {@code start()} throw.
 */
public final class LoopThreads implements ThreadFactory {

    private static final Duration PARK_WAIT = Duration.ofSeconds(10);

    private final String name;
    private volatile @Nullable Thread thread;
    private final AtomicReference<Throwable> diedWith = new AtomicReference<>();
    private volatile boolean holdUntilParked;
    private volatile Runnable whileHeld = () -> {
    };
    private volatile @Nullable Throwable startFailure;
    private volatile boolean parkedAtGate;
    private final AtomicReference<Throwable> holdFailure = new AtomicReference<>();

    public LoopThreads(String name) {
        this.name = name;
    }

    /**
     * The build waits in {@code start()} until the loop is parked at the gate, and then runs {@code whileHeld} on the
     * build's thread, before it calls {@code liveFeedReady()}. When the loop never parks, the wait ends after a
     * bound and {@link #parkedAtGate()} stays {@code false}.
     */
    public LoopThreads holdTheBuildUntilTheLoopIsParked(Runnable whileHeld) {
        this.holdUntilParked = true;
        this.whileHeld = whileHeld;
        return this;
    }

    /**
     * {@code start()} throws {@code failure} and starts nothing. It must be a {@link RuntimeException} or an
     * {@link Error}.
     */
    public LoopThreads failToStartWith(Throwable failure) {
        if (!(failure instanceof RuntimeException) && !(failure instanceof Error)) {
            throw new IllegalArgumentException("start() can only throw an unchecked throwable, was " + failure);
        }
        this.startFailure = failure;
        return this;
    }

    /**
     * The thread the source asked for, {@code null} when it asked for none.
     */
    public @Nullable Thread thread() {
        return thread;
    }

    public String threadName() {
        return name;
    }

    /**
     * What the loop thread died with, {@code null} while it has not died of a throwable.
     */
    public @Nullable Throwable diedWith() {
        return diedWith.get();
    }

    /**
     * Whether the build was held at {@code start()} with the loop parked at the gate.
     */
    public boolean parkedAtGate() {
        return parkedAtGate;
    }

    /**
     * What the hook run while the build was held threw, {@code null} when it threw nothing.
     */
    public @Nullable Throwable holdFailure() {
        return holdFailure.get();
    }

    public boolean hasEnded() throws InterruptedException {
        Thread loop = thread;
        if (loop == null) {
            return false;
        }
        loop.join(KafkaSourceContract.TIMEOUT.toMillis());
        return !loop.isAlive();
    }

    @Override
    public Thread newThread(Runnable runnable) {
        Thread created = new LoopThread(runnable);
        created.setDaemon(true);
        created.setUncaughtExceptionHandler((ignored, failure) -> diedWith.set(failure));
        this.thread = created;
        return created;
    }

    private static boolean isParkedAtTheGate(Thread thread) {
        return thread.getState() == Thread.State.WAITING && Arrays.stream(thread.getStackTrace())
                .anyMatch(frame -> frame.getClassName().equals(KafkaAdmissionGate.class.getName()) && frame.getMethodName().equals("awaitDecision"));
    }

    private final class LoopThread extends Thread {

        private LoopThread(Runnable runnable) {
            super(runnable, name);
        }

        @Override
        public void start() {
            Throwable failure = startFailure;
            if (failure instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            super.start();
            if (holdUntilParked) {
                try {
                    await().atMost(PARK_WAIT).pollInterval(Duration.ofMillis(1)).until(() -> isParkedAtTheGate(this));
                    parkedAtGate = true;
                } catch (ConditionTimeoutException e) {
                    parkedAtGate = false;
                }
                try {
                    whileHeld.run();
                } catch (Throwable e) {
                    // Thrown out of start(), the build would take the loop for a thread that never started
                    holdFailure.set(e);
                }
            }
        }
    }
}
