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

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Runs a broker cancel at the first moment {@link RabbitMqConsumerRecovery#consume(RabbitMqConsumerRecovery.Consume)}
 * releases the recovery's lock after {@code basicConsume} returned, the earliest the client's consumer thread could
 * run {@code handleCancel} for the tag it returned.
 * <p>
 * The test holds the lock while {@code basicConsume} returns, then swaps the recovery's lock for a second monitor
 * that the cancelling thread holds. The consuming thread enters its next lock section on the first monitor, and the
 * cancel runs once that thread waits for the second monitor or has finished.
 */
public final class RabbitMqConsumeReturnGate {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private final RabbitMqConsumerRecovery recovery;
    private final CountDownLatch returning = new CountDownLatch(1);
    private final CountDownLatch mayReturn = new CountDownLatch(1);

    public RabbitMqConsumeReturnGate(RabbitMqConsumerRecovery recovery) {
        this.recovery = recovery;
    }

    /**
     * Call it from {@code basicConsume}, right before it returns.
     */
    public void beforeReturn() {
        returning.countDown();
        try {
            if (!mayReturn.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("the test never held the recovery's lock");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted before basicConsume returned", e);
        }
    }

    /**
     * Runs {@code consume} on a thread of its own, which has to call {@link #beforeReturn()}, and {@code cancel} on
     * another, at the first moment the consuming thread holds no lock after {@code basicConsume} returned. Returns
     * once both have finished, and throws what either threw.
     */
    public void run(ThrowingRunnable consume, ThrowingRunnable cancel) throws Exception {
        Field lockField = RabbitMqConsumerRecovery.class.getDeclaredField("lock");
        lockField.setAccessible(true);
        Object lock = lockField.get(recovery);
        Object swapped = new SwappedLock();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread consumer = new Thread(() -> runRecording(consume, failure), "consume-return-gate-consume");
        CountDownLatch swappedHeld = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        AtomicBoolean mayCancel = new AtomicBoolean();
        Thread canceller = new Thread(() -> {
            synchronized (swapped) {
                swappedHeld.countDown();
                try {
                    if (released.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS) && mayCancel.get()) {
                        // Sees what the consuming thread wrote under the first monitor
                        synchronized (lock) {
                            runRecording(cancel, failure);
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }, "consume-return-gate-cancel");
        consumer.start();
        try {
            if (!returning.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("basicConsume was never called");
            }
            synchronized (lock) {
                mayReturn.countDown();
                awaitUntil(() -> isBlockedOn(consumer, lock), "the consuming thread waiting for the recovery's lock");
                lockField.set(recovery, swapped);
                canceller.start();
                awaitUntil(() -> swappedHeld.getCount() == 0, "the cancelling thread holding the second monitor");
            }
            awaitUntil(() -> isBlockedOn(consumer, swapped) || !consumer.isAlive(),
                    "the consuming thread releasing the recovery's lock");
            if (consumer.isAlive() && holdsAnyOf(consumer, lock, swapped)) {
                throw new AssertionError("the consuming thread waits for the second monitor while it holds the first");
            }
            mayCancel.set(true);
        } finally {
            mayReturn.countDown();
            released.countDown();
            consumer.join(TIMEOUT.toMillis());
            canceller.join(TIMEOUT.toMillis());
        }
        Throwable thrown = failure.get();
        if (thrown instanceof Exception exception) {
            throw exception;
        } else if (thrown instanceof Error error) {
            throw error;
        }
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static void runRecording(ThrowingRunnable runnable, AtomicReference<Throwable> failure) {
        try {
            runnable.run();
        } catch (Throwable e) {
            failure.compareAndSet(null, e);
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

    private static boolean holdsAnyOf(Thread thread, Object... monitors) {
        ThreadInfo[] infos = ManagementFactory.getThreadMXBean().getThreadInfo(new long[]{thread.threadId()}, true, false);
        if (infos.length == 0 || infos[0] == null) {
            return false;
        }
        return Arrays.stream(infos[0].getLockedMonitors()).anyMatch(held -> Arrays.stream(monitors).anyMatch(monitor ->
                held.getClassName().equals(monitor.getClass().getName())
                        && held.getIdentityHashCode() == System.identityHashCode(monitor)));
    }

    // A class of its own, so a thread waiting for it can't be mistaken for one waiting for the original lock
    private static final class SwappedLock {
    }
}
