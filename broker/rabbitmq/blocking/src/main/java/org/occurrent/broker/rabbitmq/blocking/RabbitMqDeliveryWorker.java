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

import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConsumerShutdownSignalCallback;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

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
 * One thread per source keeps deliveries handled one at a time, in the order the broker sent them. A delivery the
 * source can't settle yet stays held at the head through {@link Intake#submit(Delivery, Attempt)}, and every later
 * one waits behind it, unacknowledged and unhandled, until {@link #retryHeld()} settles it or the shutdown of its
 * channel drops it, see {@link Settlement}. The broker sends no more than the source's {@code prefetchCount}
 * unacknowledged deliveries to one consumer, the source starts a new consumer only once {@link #isIdle()} and the
 * client has finished calling back the old one, and once the channel signals a shutdown,
 * {@link #discardOnShutdown(Channel)} makes sure no delivery the closed channel sent is started. So this worker holds
 * at most {@code prefetchCount} deliveries from the current channel, however many pauses or recoveries happen while a
 * handler is blocked or a delivery is held.
 * <p>
 * A delivery this worker never starts, because {@link #stopAcceptingWork()} or {@link #stop(Duration)} ran first or a
 * shutdown of its channel dropped it, is left unacknowledged. RabbitMQ puts every unacknowledged delivery on a closed
 * channel back on the queue, and the source closes its channel right after either call, so nothing is lost.
 */
public final class RabbitMqDeliveryWorker {

    private final String queue;
    private final Logger log;
    private final ThreadPoolExecutor executor;
    private final AtomicInteger unfinishedDeliveries = new AtomicInteger();
    private final AtomicLong discardUpToDeliveryTag = new AtomicLong();
    // The channel instance deliveries arrive on now. Each shutdown ends it and moves on to the next. Written under
    // incarnationLock.
    private volatile Incarnation incarnation = new Incarnation();
    private final Object incarnationLock = new Object();
    private volatile @Nullable Thread thread;
    private volatile boolean stopped;
    private final List<Runnable> shutdownListenerRemovals = new ArrayList<>();
    // Deliveries from Intake.submit(Delivery, Attempt) not yet settled, in the order they were submitted. When held is set,
    // the first one was attempted and kept, and the rest wait for retryHeld(). Worker thread only.
    private final Deque<Pending> inOrder = new ArrayDeque<>();
    private @Nullable Settlement held;
    private final AtomicBoolean retryQueued = new AtomicBoolean();

    /**
     * @param threadName The name of the worker thread, so a thread dump shows which source a stuck handler belongs to.
     * @param queue      The queue the source consumes from, only used in log messages.
     * @param log        The source's own logger.
     */
    public RabbitMqDeliveryWorker(String threadName, String queue, Logger log) {
        requireNonNull(threadName, "threadName cannot be null");
        this.queue = requireNonNull(queue, "queue cannot be null");
        this.log = requireNonNull(log, "log cannot be null");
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
     * A delivery from a channel that has already shut down is dropped here rather than queued, see
     * {@link #discardOnShutdown(Channel)}, and so is one arriving after {@link #stopAcceptingWork()}. Both stay
     * unacknowledged, and the broker puts them back on the queue when their channel closes.
     * <p>
     * This counts a delivery toward the channel that is open when it reaches this worker. On any channel but the
     * client's own {@code AutorecoveringChannel}, a delivery the client calls back after the shutdown therefore counts
     * toward the next channel and is started. {@link Intake#submit(Delivery, Attempt)} drops it.
     * <p>
     * That drop is covered by {@code RabbitMqDomainEventSourceRecoveryDiscardTest}. The recheck after the queueing is
     * not, and that test passes without it. It covers only a shutdown between the two, which would otherwise hold one
     * delivery here until the handler ahead of it finishes. Nothing is acknowledged wrongly either way.
     *
     * @param deliveryTag The delivery {@code work} handles.
     * @param work        Handles the delivery, including acknowledging it, and deals with its own failures. Anything
     *                    escaping it ends this worker's thread, which the executor then replaces.
     */
    public void submit(long deliveryTag, Runnable work) {
        Incarnation arrivedOn = incarnation;
        if (arrivedOnShutDownChannel(deliveryTag)) {
            return;
        }
        unfinishedDeliveries.incrementAndGet();
        DeliveryTask task = new DeliveryTask(arrivedOn, work);
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            unfinishedDeliveries.decrementAndGet();
            // Throwing back into the client would make its exception handler close the channel.
            log.debug("Delivery tag {} on queue \"{}\" arrived after the source stopped. It stays unacknowledged, " +
                    "and closing the channel puts it back on the queue.", deliveryTag, queue);
            return;
        }
        // A shutdown between the check above and the queueing would otherwise keep the task here, so take it back.
        // One already running is dropped by run() instead. No test covers these three lines, see the javadoc.
        if (arrivedOn.ended && executor.getQueue().remove(task)) {
            unfinishedDeliveries.decrementAndGet();
        }
    }

    /**
     * Makes sure that no delivery is started once the channel instance that sent it has shut down, whatever the type
     * of {@code channel}. A shutdown drops every delivery from the closed channel that waits for the worker, is held at
     * the head or waits behind it, so a source consumes again once the channel is recovered.
     * <p>
     * RabbitMQ has already put every unacknowledged delivery from the closed channel back on the queue, and the
     * recovered channel delivers each of them again. Without this a handler blocked across several recoveries would
     * find a copy of the same message waiting for it from every one of them, and a delivery buffered behind one whose
     * acknowledgement was just sent would start while the broker can already have handed it to another consumer.
     * <p>
     * The client can call back a delivery it received before the shutdown after this listener has run. Which channel
     * such a delivery came from is decided by the {@link Intake} of the consumer it reaches, see
     * {@link #intake(Channel)}.
     * <p>
     * The listener stays on the channel until {@link #stopAcceptingWork()} or {@link #stop(Duration)} runs, which
     * removes it. After that this adds none.
     */
    public void discardOnShutdown(Channel channel) {
        requireNonNull(channel, "channel cannot be null");
        ShutdownListener listener = cause -> onShutdown(channel);
        synchronized (shutdownListenerRemovals) {
            if (stopped) {
                return;
            }
            channel.addShutdownListener(listener);
            shutdownListenerRemovals.add(() -> channel.removeShutdownListener(listener));
        }
    }

    /**
     * Does what {@link #discardOnShutdown(Channel)} does.
     *
     * @deprecated Use {@link #discardOnShutdown(Channel)}. This used to drop deliveries only when an automatic recovery
     * of the client's own {@code AutorecoveringChannel} started, and now drops them on every shutdown of any channel.
     */
    @Deprecated
    public void discardOnRecovery(Channel channel) {
        discardOnShutdown(channel);
    }

    // Runs on the client's thread that signals the shutdown
    private void onShutdown(Channel channel) {
        // Raises the tag before ending the incarnation, and an intake reads the incarnation before the tag, so a late
        // callback from the client's own closed channel either counts toward the ended incarnation or fails the tag check
        if (tagsNameTheChannel(channel)) {
            RecoveryAwareChannelN closed = (RecoveryAwareChannelN) ((AutorecoveringChannel) channel).getDelegate();
            discardUpToDeliveryTag.accumulateAndGet(closed.getActiveDeliveryTagOffset() + closed.getMaxSeenDeliveryTag(), Math::max);
        }
        synchronized (incarnationLock) {
            incarnation = incarnation.end();
        }
        int discarded = 0;
        // Removing through the queue itself, since the worker may take a task between reading it and removing it
        for (Runnable task : executor.getQueue().toArray(new Runnable[0])) {
            if (task instanceof DeliveryTask delivery && delivery.arrivedOn.ended && executor.getQueue().remove(task)) {
                discarded++;
            }
        }
        unfinishedDeliveries.addAndGet(-discarded);
        if (discarded > 0) {
            log.debug("Dropped the deliveries on queue \"{}\" still waiting for the worker when their channel shut " +
                    "down. RabbitMQ delivers them again once the channel is recovered.", queue);
        }
        // The deliveries held in order go now rather than at the next submit or retryHeld
        try {
            executor.execute(this::advanceAfterShutdown);
        } catch (RejectedExecutionException e) {
            // Stopped, and closing the channel puts every held delivery back on the queue
        }
    }

    // The client's own recovering channel numbers the deliveries of the channel that replaces a closed one after every
    // tag the closed one issued
    private static boolean tagsNameTheChannel(Channel channel) {
        return channel instanceof AutorecoveringChannel recovering && recovering.getDelegate() instanceof RecoveryAwareChannelN;
    }

    private boolean arrivedOnShutDownChannel(long deliveryTag) {
        if (deliveryTag > discardUpToDeliveryTag.get()) {
            return false;
        }
        log.debug("Dropping delivery tag {} on queue \"{}\", it came from a channel that has shut down. " +
                "RabbitMQ delivers it again once the channel is recovered.", deliveryTag, queue);
        return true;
    }

    private void removeShutdownListeners() {
        List<Runnable> removals;
        synchronized (shutdownListenerRemovals) {
            removals = new ArrayList<>(shutdownListenerRemovals);
            shutdownListenerRemovals.clear();
        }
        // Every removal runs, since the list is already cleared and a later call would not find the ones left over.
        RabbitMqTeardown teardown = new RabbitMqTeardown(null);
        for (Runnable removal : removals) {
            teardown.run(removal);
        }
        teardown.finish();
    }

    private void run(Incarnation arrivedOn, Runnable work) {
        if (stopped || arrivedOn.ended) {
            return;
        }
        work.run();
    }

    /**
     * A new {@link Intake} for one consumer on {@code channel}. A source makes one for every consumer it registers,
     * hands it every delivery the consumer gets, and calls {@link Intake#channelShutDown()} from the consumer's
     * {@code handleShutdownSignal}.
     * <p>
     * The client calls a consumer back with the deliveries of one channel in the order they arrived, and calls its
     * {@code handleShutdownSignal} after the last of them, also when the shutdown listener of
     * {@link #discardOnShutdown(Channel)} has already run. So an intake counts a delivery toward the channel its
     * consumer was registered on, or toward the next one after each {@code handleShutdownSignal}, and a delivery the
     * closed channel sent is dropped however late the client calls it back.
     * <p>
     * The client's own {@code AutorecoveringChannel} registers the same consumer again on the channel that replaces a
     * closed one, and the client may call it back from both channels at the same time. Its delivery tags tell the two
     * apart instead. The replacement numbers its deliveries after every tag the closed channel issued, so the shutdown
     * listener reads that last tag off the closed channel, and a delivery at or below it is dropped.
     * <p>
     * On any other channel that registers the same consumer again after a recovery, a delivery from the replacement
     * that reaches the consumer before the closed channel's {@code handleShutdownSignal} is dropped as well. It stays
     * unacknowledged until that channel closes.
     */
    public Intake intake(Channel channel) {
        requireNonNull(channel, "channel cannot be null");
        return new Intake(tagsNameTheChannel(channel));
    }

    /**
     * Hands the deliveries of one consumer to the worker, see {@link #intake(Channel)}.
     */
    public final class Intake {
        private final boolean tagsNameTheChannel;
        // The incarnation of the channel this consumer is called back from
        private volatile Incarnation consumingFrom;

        private Intake(boolean tagsNameTheChannel) {
            this.tagsNameTheChannel = tagsNameTheChannel;
            this.consumingFrom = incarnation;
        }

        /**
         * Handles {@code delivery} with {@code attempt} on the worker thread, in the order the deliveries were
         * submitted, and returns without waiting. Called from the RabbitMQ client's consumer callback.
         * <p>
         * A delivery {@code attempt} does not settle stays at the head. Every delivery submitted after it waits behind
         * it, unacknowledged and not handed to {@code attempt}, until {@link RabbitMqDeliveryWorker#retryHeld()} settles the head or the
         * shutdown of its channel drops it. The worker then hands the waiting deliveries to their attempts in order,
         * and stops again at the next one that is not settled.
         * Nothing here acknowledges, rejects or returns a delivery to the broker. {@code attempt} does all of that.
         * <p>
         * A delivery whose channel has shut down is dropped, whether it is waiting or held, see
         * {@link #intake(Channel)}. The broker has already put it back on the queue. The worker checks this before
         * every attempt, so a delivery is dropped even when the shutdown came while the attempt ahead of it ran.
         */
        public void submit(Delivery delivery, Attempt attempt) {
            requireNonNull(delivery, "delivery cannot be null");
            requireNonNull(attempt, "attempt cannot be null");
            Incarnation current = incarnation;
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            if (arrivedOnShutDownChannel(deliveryTag)) {
                return;
            }
            Incarnation arrivedOn = tagsNameTheChannel ? current : consumingFrom;
            if (arrivedOn.ended) {
                log.debug("Dropping delivery tag {} on queue \"{}\", it came from a channel that has shut down. " +
                        "RabbitMQ delivers it again once the channel is recovered.", deliveryTag, queue);
                return;
            }
            unfinishedDeliveries.incrementAndGet();
            try {
                executor.execute(new OrderedDeliveryTask(new Pending(delivery, attempt, arrivedOn)));
            } catch (RejectedExecutionException e) {
                unfinishedDeliveries.decrementAndGet();
                log.debug("Delivery tag {} on queue \"{}\" arrived after the source stopped. It stays unacknowledged, " +
                        "and closing the channel puts it back on the queue.", deliveryTag, queue);
            }
        }

        /**
         * Tells this intake that the channel its consumer was called back from has shut down. Call it from the
         * consumer's {@code handleShutdownSignal}, which the client calls after the last delivery of that channel.
         */
        public void channelShutDown() {
            consumingFrom = consumingFrom.end();
        }
    }

    /**
     * Tries the held head of {@link Intake#submit(Delivery, Attempt)} once more on the worker thread, and returns without
     * waiting. Settling it hands the deliveries waiting behind it to their attempts in order. Calls made while an
     * earlier one has not started yet are one call, so the head is tried at most once per call however long an
     * attempt takes. Does nothing when nothing is held, or when the head is held as {@link Settlement#UNCERTAIN}.
     */
    public void retryHeld() {
        if (stopped || isIdle() || !retryQueued.compareAndSet(false, true)) {
            return;
        }
        try {
            executor.execute(new RetryTask());
        } catch (RejectedExecutionException e) {
            retryQueued.set(false);
        }
    }

    // Worker thread only. retry tries a head held as HELD once more, never one held as UNCERTAIN. Otherwise a held head
    // keeps everything behind it waiting.
    private void advanceInOrder(boolean retry) {
        boolean retrying = retry;
        while (!stopped) {
            // Before every attempt rather than once per call, since a shutdown can come while an earlier attempt runs
            dropShutDownInOrder();
            Pending head = inOrder.peekFirst();
            if (head == null || (held != null && !(retrying && held == Settlement.HELD))) {
                return;
            }
            retrying = false;
            held = null;
            Settlement settlement;
            try {
                settlement = requireNonNull(head.attempt.settle(head.delivery), "settlement cannot be null");
            } catch (Throwable e) {
                held = Settlement.HELD;
                throw e;
            }
            if (settlement == Settlement.SETTLED) {
                inOrder.pollFirst();
                unfinishedDeliveries.decrementAndGet();
            } else {
                held = settlement;
            }
        }
    }

    // Worker thread only. Drops what a shutdown left in order and starts what arrived after it
    private void advanceAfterShutdown() {
        if (!stopped) {
            advanceInOrder(false);
        }
    }

    // Worker thread only. The broker put every delivery from a channel that shut down back on the queue
    private void dropShutDownInOrder() {
        Pending head = inOrder.peekFirst();
        if (head != null && head.arrivedOn.ended) {
            held = null;
        }
        int dropped = 0;
        for (Iterator<Pending> pending = inOrder.iterator(); pending.hasNext(); ) {
            if (pending.next().arrivedOn.ended) {
                pending.remove();
                dropped++;
            }
        }
        if (dropped > 0) {
            unfinishedDeliveries.addAndGet(-dropped);
            log.debug("Dropped {} held deliveries on queue \"{}\" from a channel that has shut down. RabbitMQ " +
                    "delivers them again once the channel is recovered.", dropped, queue);
        }
    }

    /**
     * Handles one delivery for {@link Intake#submit(Delivery, Attempt)} on the worker thread.
     */
    @FunctionalInterface
    public interface Attempt {
        /**
         * @return What the worker does with the delivery next, see {@link Settlement}.
         */
        Settlement settle(Delivery delivery);
    }

    /**
     * What an {@link Attempt} did with its delivery.
     */
    public enum Settlement {
        /**
         * The delivery is acknowledged or parked, so the worker moves on to the next one.
         */
        SETTLED,
        /**
         * The delivery stays unacknowledged at the head, ahead of every delivery after it, and {@link #retryHeld()}
         * tries it again.
         */
        HELD,
        /**
         * The acknowledgement for the delivery failed on a connection that is recovering, so the broker may have taken
         * it, or has put it back on the queue when the channel dropped. The delivery stays at the head like
         * {@link #HELD}, and nothing tries it again, since that would run the handler a second time for a delivery the
         * broker has either taken or sends again, and could acknowledge the same tag twice. Only the shutdown of the
         * channel it arrived on, or a stop, lets the deliveries behind it go on.
         */
        UNCERTAIN
    }

    /**
     * Whether every delivery submitted so far has finished or been dropped. A delivery held at the head by
     * {@link Intake#submit(Delivery, Attempt)}, and every one waiting behind it, has not finished. RabbitMQ applies
     * {@code prefetchCount} to each consumer separately, so a source starts a new consumer only once this is true.
     * Otherwise a consumer started after a pause would get another {@code prefetchCount} deliveries, queued behind a
     * handler that is still blocked or a delivery that is still held.
     * <p>
     * This counts what has been submitted. A delivery the client has taken off the socket but not yet handed over is
     * not counted, so a source also waits for the client to finish calling back a consumer it cancelled, see
     * {@link RabbitMqConsumerRecovery#consumer(DeliverCallback, CancelCallback, ConsumerShutdownSignalCallback)}.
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
     * shutdown listener is thrown only after the worker has stopped accepting work.
     */
    public void stopAcceptingWork() {
        synchronized (shutdownListenerRemovals) {
            stopped = true;
        }
        executor.shutdown();
        removeShutdownListeners();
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
     * @throws RuntimeException A failure removing the shutdown listener, thrown only after the wait.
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

    private class DeliveryTask implements Runnable {
        private final Incarnation arrivedOn;
        private final Runnable work;

        private DeliveryTask(Incarnation arrivedOn, Runnable work) {
            this.arrivedOn = arrivedOn;
            this.work = work;
        }

        @Override
        public void run() {
            try {
                RabbitMqDeliveryWorker.this.run(arrivedOn, work);
            } finally {
                unfinishedDeliveries.decrementAndGet();
            }
        }
    }

    // Counted as unfinished from submit until its delivery is settled or dropped, not until the task returns
    private final class OrderedDeliveryTask extends DeliveryTask {
        private final Pending pending;

        private OrderedDeliveryTask(Pending pending) {
            super(pending.arrivedOn, () -> { });
            this.pending = pending;
        }

        @Override
        public void run() {
            if (stopped) {
                return;
            }
            inOrder.addLast(pending);
            advanceInOrder(false);
        }
    }

    private final class RetryTask implements Runnable {
        @Override
        public void run() {
            retryQueued.set(false);
            if (stopped) {
                return;
            }
            advanceInOrder(true);
        }
    }

    private record Pending(Delivery delivery, Attempt attempt, Incarnation arrivedOn) {
    }

    // One channel instance, from when it opens until it shuts down
    private static final class Incarnation {
        private volatile boolean ended;
        private @Nullable Incarnation next;

        // Ends this incarnation, unless it has ended already, and returns the one after it
        synchronized Incarnation end() {
            ended = true;
            Incarnation after = next;
            if (after == null) {
                after = new Incarnation();
                next = after;
            }
            return after;
        }
    }
}
