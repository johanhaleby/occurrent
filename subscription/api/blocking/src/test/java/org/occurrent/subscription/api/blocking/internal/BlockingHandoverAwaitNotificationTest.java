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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverAwaitNotificationTest {

    private interface Wait {
        void await(Object monitor) throws InterruptedException;
    }

    private final Object monitor = new Object();

    @Test
    void a_notify_without_an_interrupt_makes_await_notification_return_normally_with_the_interrupt_flag_clear() throws InterruptedException {
        // Given
        Waiter waiter = startWaiterIn(BlockingHandover::awaitNotification);

        // When
        synchronized (monitor) {
            monitor.notifyAll();
        }
        waiter.thread.join();

        // Then
        assertThat(waiter.thrown.get()).isNull();
        assertThat(waiter.returnedNormally.get()).isTrue();
        assertThat(waiter.interruptFlagAfterwards.get()).isFalse();
    }

    @Test
    void an_interrupt_after_a_notify_while_the_waiter_cannot_run_makes_await_notification_throw_interrupted_exception_and_leaves_the_flag_set() throws InterruptedException {
        // Given
        Waiter waiter = startWaiterIn(BlockingHandover::awaitNotification);

        // When
        notifyThenInterruptWhileHoldingTheMonitor(waiter);
        waiter.thread.join();

        // Then
        assertThat(waiter.thrown.get()).as("the wait that was notified and interrupted threw").isInstanceOf(InterruptedException.class);
        assertThat(waiter.returnedNormally.get()).isFalse();
        assertThat(waiter.interruptFlagAfterwards.get()).as("interrupt flag after the exception").isTrue();
    }

    @Test
    void a_bare_wait_returns_normally_with_the_interrupt_flag_set_when_the_interrupt_follows_the_notify() throws InterruptedException {
        // Given
        Waiter waiter = startWaiterIn(Object::wait);

        // When
        notifyThenInterruptWhileHoldingTheMonitor(waiter);
        waiter.thread.join();

        // Then
        assertThat(waiter.thrown.get()).isNull();
        assertThat(waiter.returnedNormally.get()).isTrue();
        assertThat(waiter.interruptFlagAfterwards.get()).isTrue();
    }

    private void notifyThenInterruptWhileHoldingTheMonitor(Waiter waiter) {
        synchronized (monitor) {
            monitor.notifyAll();
            waiter.thread.interrupt();
        }
    }

    private Waiter startWaiterIn(Wait wait) {
        Waiter waiter = new Waiter();
        waiter.thread = new Thread(() -> {
            synchronized (monitor) {
                try {
                    wait.await(monitor);
                    waiter.returnedNormally.set(true);
                } catch (InterruptedException e) {
                    waiter.thrown.set(e);
                }
                waiter.interruptFlagAfterwards.set(Thread.currentThread().isInterrupted());
            }
        }, "await-notification-waiter");
        waiter.thread.setDaemon(true);
        waiter.thread.start();
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (waiter.thread.getState() != Thread.State.WAITING) {
            assertThat(waiter.thread.isAlive()).as("waiter still alive before it reached the wait").isTrue();
            assertThat(System.nanoTime()).as("time when the waiter reached the wait").isLessThan(deadline);
            Thread.yield();
        }
        return waiter;
    }

    private static final class Waiter {
        Thread thread;
        final AtomicReference<InterruptedException> thrown = new AtomicReference<>();
        final AtomicBoolean returnedNormally = new AtomicBoolean();
        final AtomicBoolean interruptFlagAfterwards = new AtomicBoolean();
    }
}
