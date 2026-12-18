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

import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFence;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;

/**
 * The one thread a broker source handles its deliveries on. Shared between {@link RabbitMqCloudEventSource} and
 * {@code RabbitMqDomainEventSource} rather than written twice.
 * <p>
 * The RabbitMQ client calls every consumer on a connection from one shared pool, sized by the number of available
 * processors unless the {@code ConnectionFactory} was given an executor of its own. A source that handled a delivery
 * on that pool's thread would keep it for as long as the handler ran, so a handler waiting on an unavailable database
 * would stop every other source on the same connection from receiving anything once the pool ran out of threads. A
 * source hands each delivery to one of these instead and returns at once, so the client's thread is free again
 * whatever the handler does.
 * <p>
 * One thread per source keeps deliveries handled one at a time, in the order the broker sent them. The broker sends
 * no more than the source's {@code prefetchCount} unacknowledged deliveries to one consumer, the source starts a new
 * consumer only once {@link #isIdle()}, and once its channel shuts down, the fence makes sure no delivery from the
 * channel that died is started. So the queue in front of the thread holds about {@code prefetchCount} deliveries from
 * the current channel, however many pauses or recoveries happen while a handler is blocked. Only about, since
 * {@link #isIdle()} counts what this worker has been handed, and a delivery the client has taken but not yet handed
 * over is not counted when a consumer starts.
 * <p>
 * A delivery this worker never starts, because the fence refused it, the source stopped or its channel shut down say,
 * is left unacknowledged. RabbitMQ puts every unacknowledged delivery on a closed channel back on the queue, and the
 * source closes its channel when it stops, so nothing is lost.
 */
public final class RabbitMqDeliveryWorker {

    private final String queue;
    private final Logger log;
    private final ThreadPoolExecutor executor;
    private final AtomicInteger unfinishedDeliveries = new AtomicInteger();
    private final RabbitMqDeliveryFence fence;
    private volatile @Nullable Thread thread;
    private volatile boolean stopped;
    private final List<Runnable> recoveryListenerRemovals = new ArrayList<>();

    /**
     * @param threadName The name of the worker thread, so a thread dump shows which source a stuck handler belongs to.
     * @param queue      The queue the source consumes from, only used in log messages.
     * @param log        The source's own logger.
     */
    public RabbitMqDeliveryWorker(String threadName, String queue, Logger log) {
        this(threadName, queue, log, RabbitMqDeliveryFence.withoutShutdownCount());
    }

    /**
     * @param threadName The name of the worker thread, so a thread dump shows which source a stuck handler belongs to.
     * @param queue      The queue the source consumes from, only used in log messages.
     * @param log        The source's own logger.
     * @param fence      Read once before each delivery starts, and a delivery it refuses is not started. The source
     *                   reports its stop and its channel's shutdowns to it, and the listeners
     *                   {@link #discardOnRecovery(Channel)} adds raise its cutoff.
     */
    public RabbitMqDeliveryWorker(String threadName, String queue, Logger log, RabbitMqDeliveryFence fence) {
        requireNonNull(threadName, "threadName cannot be null");
        this.queue = requireNonNull(queue, "queue cannot be null");
        this.log = requireNonNull(log, "log cannot be null");
        this.fence = requireNonNull(fence, "fence cannot be null");
        this.executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), runnable -> {
            Thread workerThread = new Thread(runnable, threadName);
            workerThread.setDaemon(true);
            thread = workerThread;
            return workerThread;
        });
    }

    /**
     * Queues {@code work} for the worker thread and returns without waiting for it. Called from the RabbitMQ client's
     * consumer callback.
     *
     * A delivery the fence already refuses is dropped here rather than queued, one from a channel that shut down or
     * arriving after the source stopped, say, and so is one arriving after {@link #stopAcceptingWork()}. Each stays
     * unacknowledged, and RabbitMQ puts it back on the queue when its channel closes.
     * <p>
     * That drop is covered by {@code RabbitMqDomainEventSourceRecoveryDiscardTest}. The recheck after the queueing is
     * not, and that test passes without it. It covers only a shutdown between the two, which would otherwise hold one
     * delivery here until the handler ahead of it finishes. Nothing is acknowledged wrongly either way, since the
     * worker reads the fence again before it starts the delivery.
     *
     * @param deliveryTag The delivery {@code work} handles.
     * @param work        Handles the delivery, including acknowledging it, and deals with its own failures. Anything
     *                    escaping it ends this worker's thread, which the executor then replaces.
     */
    public void submit(long deliveryTag, Runnable work) {
        long shutdownsAtArrival = fence.shutdownsSoFar();
        if (fence.isFenced(deliveryTag, shutdownsAtArrival)) {
            // Dropped here rather than queued, so one that arrives while a handler is blocked does not wait in memory
            // until that handler finishes
            log.debug("Dropping delivery tag {} on queue \"{}\", the source stopped or the channel it came from shut " +
                    "down. RabbitMQ delivers it again.", deliveryTag, queue);
            return;
        }
        unfinishedDeliveries.incrementAndGet();
        DeliveryTask task = new DeliveryTask(deliveryTag, shutdownsAtArrival, work, true);
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            unfinishedDeliveries.decrementAndGet();
            // Throwing back into the client would make its exception handler close the channel.
            log.debug("Delivery tag {} on queue \"{}\" arrived after the source stopped. It stays unacknowledged, " +
                    "and closing the channel puts it back on the queue.", deliveryTag, queue);
            return;
        }
        // A shutdown between the check above and the queueing would otherwise keep the task here, so take it back. One
        // already running is dropped by run() instead. No test covers these three lines, see the javadoc.
        if (fence.isFenced(deliveryTag, shutdownsAtArrival) && executor.getQueue().remove(task)) {
            unfinishedDeliveries.decrementAndGet();
        }
    }

    /**
     * Queues {@code work} behind every delivery submitted so far, whatever the fence says, and returns without waiting
     * for it. For bookkeeping that must see those deliveries first, such as the end of the consumer they came from.
     * Counts toward {@link #isIdle()} like a delivery, and does nothing once this worker has stopped.
     */
    public void submitAfterDeliveries(Runnable work) {
        unfinishedDeliveries.incrementAndGet();
        try {
            // The highest tag, so discardUpTo never drops it
            executor.execute(new DeliveryTask(Long.MAX_VALUE, 0, work, false));
        } catch (RejectedExecutionException e) {
            unfinishedDeliveries.decrementAndGet();
        }
    }

    /**
     * Makes sure that no delivery from a channel that shut down is started, on the client's own channel of a
     * connection with automatic recovery. Does nothing for any other channel.
     * <p>
     * RabbitMQ has already put every unacknowledged delivery from the dead channel back on the queue, and the
     * recovered channel delivers each of them again. Without this a handler would start on a delivery whose
     * acknowledgement can't reach the broker, and one blocked across several recoveries would find a copy of the same
     * message waiting for it from every one of them.
     * <p>
     * When the channel shuts down, the last tag it issued is read off the dying channel and raised on the fence, and
     * every delivery at or below it still waiting here is dropped. The channel reports each delivery to the client
     * before the client calls the consumer, so a callback from the dead channel that only reaches this worker later is
     * dropped too. A recovery numbers the deliveries of the replacement after that tag, so nothing from the
     * replacement ever is. The same tag is read again off the replacement when a recovery starts, after the client
     * has created the replacement and before it registers the source's consumer on it. A channel that is not the
     * client's own {@code AutorecoveringChannel} over a {@code RecoveryAwareChannelN} gives no such guarantee about its
     * tags, and the source's own shutdown listener feeds the fence for it instead.
     * <p>
     * The listeners stay on the channel until {@link #stopAcceptingWork()} or {@link #stop(Duration)} runs, which
     * removes them. After that this adds none.
     */
    public void discardOnRecovery(Channel channel) {
        if (channel instanceof Recoverable recoverable) {
            RecoveryListener listener = new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                    if (channel instanceof AutorecoveringChannel recovering && recovering.getDelegate() instanceof RecoveryAwareChannelN replacement) {
                        discardUpTo(replacement.getActiveDeliveryTagOffset());
                    }
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                }
            };
            // An open delegate is a replacement, so the client ran this listener late. Its offset is past every tag of
            // the dying channel and below every tag of its own, and a late old delivery can reach the fence before
            // handleRecoveryStarted raises the cutoff
            ShutdownListener shutdownListener = cause -> {
                if (channel instanceof AutorecoveringChannel recovering && recovering.getDelegate() instanceof RecoveryAwareChannelN delegate) {
                    discardUpTo(delegate.isOpen()
                            ? delegate.getActiveDeliveryTagOffset()
                            : delegate.getActiveDeliveryTagOffset() + delegate.getMaxSeenDeliveryTag());
                }
            };
            synchronized (recoveryListenerRemovals) {
                if (stopped) {
                    return;
                }
                recoverable.addRecoveryListener(listener);
                recoveryListenerRemovals.add(() -> recoverable.removeRecoveryListener(listener));
                if (channel instanceof AutorecoveringChannel) {
                    channel.addShutdownListener(shutdownListener);
                    recoveryListenerRemovals.add(() -> channel.removeShutdownListener(shutdownListener));
                }
            }
        }
    }

    private void removeRecoveryListeners() {
        List<Runnable> removals;
        synchronized (recoveryListenerRemovals) {
            removals = new ArrayList<>(recoveryListenerRemovals);
            recoveryListenerRemovals.clear();
        }
        // Every removal runs, since the list is already cleared and a later call would not find the ones left over.
        RabbitMqTeardown teardown = new RabbitMqTeardown(null);
        for (Runnable removal : removals) {
            teardown.run(removal);
        }
        teardown.finish();
    }

    private void discardUpTo(long deliveryTag) {
        fence.raiseCutoff(deliveryTag);
        int discarded = 0;
        // Removing through the queue itself, since the worker may take a task between reading it and removing it.
        for (Runnable task : executor.getQueue().toArray(new Runnable[0])) {
            if (((DeliveryTask) task).deliveryTag <= deliveryTag && executor.getQueue().remove(task)) {
                discarded++;
            }
        }
        unfinishedDeliveries.addAndGet(-discarded);
        if (discarded > 0) {
            log.debug("Dropped the deliveries on queue \"{}\" still waiting for the worker when their channel shut " +
                    "down. RabbitMQ delivers them again on the recovered channel.", queue);
        }
    }

    // The one read of the fence before the delivery starts, with nothing that can block between it and the work
    private void run(long deliveryTag, long shutdownsAtArrival, Runnable work) {
        if (fence.isFenced(deliveryTag, shutdownsAtArrival)) {
            return;
        }
        work.run();
    }

    /**
     * Whether every delivery submitted so far has finished or been dropped. RabbitMQ applies {@code prefetchCount} to
     * each consumer separately, so a source starts a new consumer only once this is true. Otherwise a consumer started
     * after a pause would add a second window of deliveries behind a handler that is still blocked.
     * <p>
     * This counts what has been submitted. A delivery the client has taken off the socket but not yet handed over is
     * not counted, so a consumer can start while such a delivery is still on its way here.
     */
    public boolean isIdle() {
        return unfinishedDeliveries.get() == 0;
    }

    /**
     * Whether the calling thread is this worker's own thread.
     */
    public boolean isWorkerThread() {
        return Thread.currentThread() == thread;
    }

    /**
     * Lets a delivery already running finish, starts no queued one, and returns without waiting. Safe to call from
     * the worker thread itself, which is where a source that stops for good calls it from. A failure removing the
     * recovery listener is thrown only after the worker has stopped accepting work.
     */
    public void stopAcceptingWork() {
        synchronized (recoveryListenerRemovals) {
            stopped = true;
        }
        fence.stop();
        executor.shutdown();
        removeRecoveryListeners();
    }

    /**
     * Starts no queued delivery and waits up to {@code timeout} for the one already running to finish.
     * <p>
     * Waits in nanoseconds rather than milliseconds, because the source computes {@code timeout} from its close
     * deadline and fences acknowledgements on that same deadline. Rounding the wait down to whole milliseconds ended
     * it up to a millisecond early, which was long enough for an interrupted handler to acknowledge or park while the
     * deadline the source checks had not passed yet.
     *
     * @return {@code false} when a delivery was still running after {@code timeout}, {@code true} otherwise. Always
     * {@code true} when called from the worker thread, which returns at once since waiting there would wait for the
     * caller itself.
     * @throws RuntimeException A failure removing the recovery listener, thrown only after the wait.
     */
    public boolean stop(Duration timeout) {
        boolean[] finished = {true};
        new RabbitMqTeardown(null)
                .run(this::stopAcceptingWork)
                .run(() -> finished[0] = isWorkerThread() || awaitTermination(timeout))
                .finish();
        return finished[0];
    }

    private boolean awaitTermination(Duration timeout) {
        try {
            return executor.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Interrupts a delivery still running after {@link #stop(Duration)} gave up waiting for it, and logs it at
     * {@code warn}. The source fences the acknowledgement on its close deadline, so nothing the handler starts after
     * it acknowledges or parks the delivery, and unless one of those was already under way the channel close puts the
     * delivery back on the queue.
     */
    public void interruptRunningWork(Duration timeout) {
        log.warn("A handler on queue \"{}\" was still running when the source stopped waiting for it, at most {} after " +
                "close() began. Closing anyway. Nothing it starts from here acknowledges or parks its delivery, so " +
                "unless one of those was already under way, RabbitMQ delivers that message again.", queue, timeout);
        executor.shutdownNow();
    }

    private final class DeliveryTask implements Runnable {
        private final long deliveryTag;
        private final long shutdownsAtArrival;
        private final Runnable work;
        private final boolean fenced;

        private DeliveryTask(long deliveryTag, long shutdownsAtArrival, Runnable work, boolean fenced) {
            this.deliveryTag = deliveryTag;
            this.shutdownsAtArrival = shutdownsAtArrival;
            this.work = work;
            this.fenced = fenced;
        }

        @Override
        public void run() {
            try {
                if (fenced) {
                    RabbitMqDeliveryWorker.this.run(deliveryTag, shutdownsAtArrival, work);
                } else {
                    work.run();
                }
            } finally {
                unfinishedDeliveries.decrementAndGet();
            }
        }
    }
}
