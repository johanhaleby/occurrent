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

package org.occurrent.broker.rabbitmq.blocking.internal;

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumeReturnGate.ThrowingRunnable;

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Holds the consumer recovery's lock on a thread of its own from the moment a test picks, and runs an action under it
 * once the thread that picked the moment waits for that lock. Stands in for the client's consumer thread delivering a
 * callback, or another thread closing the source, at the one point a race needs.
 */
public final class RabbitMqRecoveryLockHolder {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final Object lock;
    private final ThrowingRunnable action;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean ran = new AtomicBoolean();
    private volatile Thread holder;

    public RabbitMqRecoveryLockHolder(RabbitMqConsumerRecovery recovery, ThrowingRunnable action) throws ReflectiveOperationException {
        Field lockField = RabbitMqConsumerRecovery.class.getDeclaredField("lock");
        lockField.setAccessible(true);
        this.lock = lockField.get(recovery);
        this.action = action;
    }

    /**
     * Call it from the thread that is to wait for the lock, while it holds none. Returns once another thread holds the
     * lock. That thread runs the action as soon as the calling thread waits for the lock, and then releases it.
     */
    public void takeLock() {
        Thread waiter = Thread.currentThread();
        CountDownLatch held = new CountDownLatch(1);
        Thread thread = new Thread(() -> {
            synchronized (lock) {
                held.countDown();
                try {
                    awaitUntil(() -> isBlockedOn(waiter, lock), "the thread that took the lock's moment waiting for it");
                    action.run();
                    ran.set(true);
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            }
        }, "recovery-lock-holder");
        holder = thread;
        thread.start();
        try {
            if (!held.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("the holder never took the recovery's lock");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted before the holder took the recovery's lock", e);
        }
    }

    /**
     * Waits for the holder to release the lock, and throws what the action threw, or an {@link AssertionError} when
     * {@link #takeLock()} was never called or the action never ran.
     */
    public void join() throws Exception {
        Thread thread = holder;
        if (thread == null) {
            throw new AssertionError("nothing took the recovery's lock");
        }
        thread.join(TIMEOUT.toMillis());
        Throwable thrown = failure.get();
        if (thrown instanceof Exception exception) {
            throw exception;
        } else if (thrown instanceof Error error) {
            throw error;
        }
        if (!ran.get()) {
            throw new AssertionError("the action under the recovery's lock never ran");
        }
    }

    private static void awaitUntil(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(1);
        }
    }

    private static boolean isBlockedOn(Thread thread, Object monitor) {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
        LockInfo lockInfo = info == null ? null : info.getLockInfo();
        return info != null && info.getThreadState() == Thread.State.BLOCKED && lockInfo != null
                && lockInfo.getClassName().equals(monitor.getClass().getName())
                && lockInfo.getIdentityHashCode() == System.identityHashCode(monitor);
    }
}
