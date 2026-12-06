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

package org.occurrent.broker.rabbitmq.blocking;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/**
 * The poll seam of a source's builder for the tests that need to know the first poll is waiting at its gate before the
 * source's ready is made. The first scheduled task runs once, on a thread this class made, and
 * {@code scheduleWithFixedDelay} returns to the source's {@code start} only once that thread is {@code WAITING} or
 * has ended. The task is never run a second time, so a consume can only come from the poll that was parked. Shutting it
 * down does not interrupt the thread, so only the gate ends a parked poll.
 */
public final class ParkedPollScheduler extends AbstractExecutorService implements ScheduledExecutorService {

    private volatile Thread pollThread;
    private volatile boolean shutdown;

    /**
     * The thread the poll runs on, or {@code null} until the source scheduled it.
     */
    public Thread pollThread() {
        return pollThread;
    }

    /**
     * {@code true} when the poll had reached its gate and was waiting there when the source's ready was made.
     */
    public boolean pollWasParkedAtItsGate() {
        return parked;
    }

    private volatile boolean parked;
    private volatile ScheduledExecutorService repeater;
    private Duration repeatEvery;

    /**
     * Keeps the poll going every {@code interval} once the parked run has returned, for a source whose readiness
     * for live delivery only comes after its ready was accepted, so the parked run can find it not ready yet.
     */
    public ParkedPollScheduler thenPollingEvery(Duration interval) {
        this.repeatEvery = interval;
        return this;
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(Runnable task, long initialDelay, long delay, TimeUnit unit) {
        if (pollThread != null) {
            throw new IllegalStateException("This scheduler runs one poll, once.");
        }
        Thread thread = new Thread(() -> {
            task.run();
            if (repeatEvery != null && !shutdown) {
                ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
                    Thread repeating = new Thread(runnable, "repeated-poll");
                    repeating.setDaemon(true);
                    return repeating;
                });
                repeater = executor;
                executor.scheduleWithFixedDelay(task, repeatEvery.toMillis(), repeatEvery.toMillis(), TimeUnit.MILLISECONDS);
            }
        }, "parked-poll");
        thread.setDaemon(true);
        pollThread = thread;
        thread.start();
        await().atMost(Duration.ofSeconds(10)).until(() -> thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TERMINATED);
        parked = thread.getState() == Thread.State.WAITING;
        return new DoneFuture();
    }

    @Override
    public void shutdown() {
        shutdown = true;
        stopRepeating();
    }

    @Override
    public List<Runnable> shutdownNow() {
        shutdown = true;
        stopRepeating();
        return List.of();
    }

    private void stopRepeating() {
        ScheduledExecutorService executor = repeater;
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Override
    public boolean isShutdown() {
        return shutdown;
    }

    @Override
    public boolean isTerminated() {
        return shutdown;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
        return shutdown;
    }

    @Override
    public void execute(Runnable command) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
        throw new UnsupportedOperationException();
    }

    @Override
    public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
        throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
        throw new UnsupportedOperationException();
    }

    private static final class DoneFuture implements ScheduledFuture<Object> {
        @Override
        public long getDelay(TimeUnit unit) {
            return 0;
        }

        @Override
        public int compareTo(Delayed other) {
            return 0;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public boolean isDone() {
            return true;
        }

        @Override
        public Object get() throws ExecutionException {
            return null;
        }

        @Override
        public Object get(long timeout, TimeUnit unit) {
            return null;
        }
    }
}
