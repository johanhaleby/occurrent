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

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.Objects.requireNonNull;

/**
 * The one thread a broker source handles its deliveries on. Shared between {@code RabbitMqCloudEventSource} and
 * {@code RabbitMqDomainEventSource} rather than written twice. Internal, not API. The public
 * {@code RabbitMqDeliveryWorker} keeps its 0.34.0 methods and runs them on one of these.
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
 * one waits behind it, unacknowledged and unhandled, until {@link #retryHeld()} settles it, or the shutdown of its
 * channel or {@link #consumerCancelled(Channel, boolean)} drops it, see {@link Settlement}. Once the worker thread has
 * exited after a stop, the worker holds none of them. The broker sends no more than the source's {@code prefetchCount}
 * unacknowledged deliveries to one consumer, the source starts a new consumer only once {@link #isIdle()} and
 * {@link #isDrained()}, and once the channel signals a shutdown, {@link #discardOnShutdown(Channel)} drops every
 * delivery the closed channel sent that waits or is held. So this worker holds at most {@code prefetchCount}
 * deliveries from the current channel, however many pauses or recoveries happen while a handler is blocked or a
 * delivery is held.
 * <p>
 * A delivery this worker never starts, because {@link #stopAcceptingWork()} or {@link #stop(Duration)} ran first or a
 * shutdown of its channel dropped it, is left unacknowledged. RabbitMQ puts every unacknowledged delivery on a closed
 * channel back on the queue, and the source closes its channel right after either call, so nothing is lost.
 */
public final class RabbitMqSourceWorker {

    private final String queue;
    private final Logger log;
    private final ThreadPoolExecutor executor;
    private final AtomicInteger unfinishedDeliveries = new AtomicInteger();
    // Raised by every shutdown of a channel passed to discardOnShutdown, for submit(long, Runnable), which has no intake
    private final AtomicLong shutdowns = new AtomicLong();
    // The highest delivery tag a native AutorecoveringChannel passed to discardOnShutdown had issued when it shut down.
    // Its replacement numbers its deliveries after it.
    private final AtomicLong discardUpToDeliveryTag = new AtomicLong();
    // The flag the intakes of each channel share until that channel shuts down. By identity, since a channel that wraps
    // another may answer equals for the one it wraps.
    private final Map<Channel, AtomicBoolean> openChannels = new IdentityHashMap<>();
    private volatile @Nullable Thread thread;
    private volatile boolean stopped;
    private final List<Runnable> shutdownListenerRemovals = new ArrayList<>();
    // Deliveries from Intake.submit(Delivery, Attempt) not yet settled, in the order they were submitted. When held is set,
    // the first one was attempted and kept, and the rest wait for retryHeld(). Worker thread only.
    private final Deque<Pending> inOrder = new ArrayDeque<>();
    private @Nullable Settlement held;
    private final AtomicBoolean retryQueued = new AtomicBoolean();
    // The highest delivery tag an intake was handed. An AutorecoveringChannel numbers its deliveries upwards across
    // recoveries, and a plain channel has a single numbering.
    private final AtomicLong handedOverUpTo = new AtomicLong();
    // The highest tag the channel had issued when the source's last cancel of a consumer returned, see isDrained()
    private final AtomicLong drainUpTo = new AtomicLong();
    // Deliveries at or below this tag came from a consumer the broker cancelled, which put them back on the queue
    private final AtomicLong cancelledUpTo = new AtomicLong();
    private volatile boolean suspended;
    // On a channel other than a native AutorecoveringChannel, which has no tag to read, the intake made last, and the
    // one of the consumer the source cancelled last
    private volatile @Nullable Intake latest;
    private volatile @Nullable Draining draining;

    /**
     * @param threadName The name of the worker thread, so a thread dump shows which source a stuck handler belongs to.
     * @param queue      The queue the source consumes from, only used in log messages.
     * @param log        The source's own logger.
     */
    public RabbitMqSourceWorker(String threadName, String queue, Logger log) {
        requireNonNull(threadName, "threadName cannot be null");
        this.queue = requireNonNull(queue, "queue cannot be null");
        this.log = requireNonNull(log, "log cannot be null");
        this.executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), runnable -> {
            Thread workerThread = new Thread(runnable, threadName);
            workerThread.setDaemon(true);
            thread = workerThread;
            return workerThread;
        }) {
            // Runs once the worker thread has exited, or on the stopping thread when there was none
            @Override
            protected void terminated() {
                dropInOrder();
            }
        };
    }

    /**
     * Queues {@code work} for the worker thread and returns without waiting for it. Called from the RabbitMQ client's
     * consumer callback.
     * <p>
     * A delivery queued here when a channel passed to {@link #discardOnShutdown(Channel)} shuts down is dropped before
     * it starts, and so is one arriving after {@link #stopAcceptingWork()}. Both stay unacknowledged, and the broker
     * puts them back on the queue when their channel closes.
     * <p>
     * When that channel is the client's own {@code AutorecoveringChannel}, a delivery the client calls back after the
     * shutdown is dropped too when {@code deliveryTag} is at or below the last tag the closed channel issued. The
     * channel that replaces it numbers its deliveries after that tag, so none of those is dropped. For any other
     * channel this method can't tell a late delivery from the closed channel from one the recovered channel sent, and
     * starts it.
     *
     * @param deliveryTag The delivery {@code work} handles.
     * @param work        Handles the delivery, including acknowledging it, and deals with its own failures. Anything
     *                    escaping it ends this worker's thread, which the executor then replaces.
     */
    public void submit(long deliveryTag, Runnable work) {
        // Read before the tag is compared, since a shutdown records the tag before it raises shutdowns
        UnorderedDeliveryTask task = new UnorderedDeliveryTask(shutdowns.get(), work);
        if (deliveryTag <= discardUpToDeliveryTag.get()) {
            log.debug("Dropping delivery tag {} on queue \"{}\", it came from a channel that has shut down. " +
                    "RabbitMQ delivers it again once the channel is recovered.", deliveryTag, queue);
            return;
        }
        unfinishedDeliveries.incrementAndGet();
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            unfinishedDeliveries.decrementAndGet();
            // Throwing back into the client would make its exception handler close the channel.
            log.debug("Delivery tag {} on queue \"{}\" arrived after the source stopped. It stays unacknowledged, " +
                    "and closing the channel puts it back on the queue.", deliveryTag, queue);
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
     * The client can call a consumer back with a delivery it received before the shutdown after this listener has run.
     * When {@code channel} is the client's own {@code AutorecoveringChannel}, the listener records the last delivery tag
     * the closed channel issued, and {@link #submit(long, Runnable)} and {@link Intake#submit(Delivery, Attempt)} drop
     * such a late delivery by its tag.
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

    // Runs on the client's thread that signals the shutdown
    private void onShutdown(Channel channel) {
        // The delegate is still the closed channel here, and the client reads no more deliveries for it
        if (channel instanceof AutorecoveringChannel recovering && recovering.getDelegate() instanceof RecoveryAwareChannelN closed) {
            discardUpToDeliveryTag.accumulateAndGet(closed.getActiveDeliveryTagOffset() + closed.getMaxSeenDeliveryTag(), Math::max);
        }
        shutdowns.incrementAndGet();
        AtomicBoolean channelShutDown;
        synchronized (openChannels) {
            channelShutDown = openChannels.remove(channel);
        }
        if (channelShutDown != null) {
            channelShutDown.set(true);
        }
        dropQueuedAndAdvance();
    }

    // Drops every queued delivery a shutdown or a cancel has marked, and has the worker drop the ones it holds
    private void dropQueuedAndAdvance() {
        int discarded = 0;
        // Removing through the queue itself, since the worker may take a task between reading it and removing it
        for (Runnable task : executor.getQueue().toArray(new Runnable[0])) {
            if (task instanceof DeliveryTask delivery && delivery.dropped() && executor.getQueue().remove(task)) {
                discarded++;
            }
        }
        unfinishedDeliveries.addAndGet(-discarded);
        if (discarded > 0) {
            log.debug("Dropped the deliveries on queue \"{}\" still waiting for the worker when their channel shut " +
                    "down or the broker cancelled their consumer. RabbitMQ delivers them again.", queue);
        }
        // The deliveries held in order go now rather than at the next submit or retryHeld
        try {
            executor.execute(this::advanceAfterShutdown);
        } catch (RejectedExecutionException e) {
            // Stopped, and closing the channel puts every held delivery back on the queue
        }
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

    /**
     * A new {@link Intake} for one consumer on {@code channel}. A source makes one for every consumer it registers and
     * hands it every delivery the consumer gets.
     * <p>
     * The intake lasts across shutdowns, since the client registers the same consumer again when a recovery runs
     * topology recovery. A shutdown drops the deliveries the intake handed over before it, and the intake goes on with
     * the deliveries the client calls back after it. On the client's own {@code AutorecoveringChannel} it drops a late
     * one from the closed channel by its tag, see {@link #submit(long, Runnable)}. On any other channel it can't tell a
     * late one from a delivery from the recovered channel, and handles both.
     */
    public Intake intake(Channel channel) {
        requireNonNull(channel, "channel cannot be null");
        Intake intake = new Intake(channel);
        latest = intake;
        return intake;
    }

    /**
     * Attempts no delivery until {@link #resume()}, and returns without waiting. An attempt already running finishes.
     * Call it from the consumer's {@code handleCancel} for a consumer the source still owns. The client does not say
     * whether a cancel comes from the channel open now or from one a recovery replaced, so the worker waits for the
     * source's own cancel to tell, see {@link #consumerCancelled(Channel, boolean)}.
     */
    public void suspend() {
        suspended = true;
    }

    /**
     * Attempts deliveries again after {@link #suspend()}. Does nothing when the worker is not suspended.
     */
    public void resume() {
        if (suspended) {
            suspended = false;
            dropQueuedAndAdvance();
        }
    }

    /**
     * Records that the source's cancel of its consumer on {@code channel} returned or failed, right after it did.
     * <p>
     * On the client's own {@code AutorecoveringChannel} this reads the highest delivery tag the channel has issued. The
     * broker sent every delivery for the consumer before the reply to the cancel, so {@link #isDrained()} is
     * {@code false} until an intake was handed that tag, or a shutdown of the channel recorded a tag at or above it.
     * With {@code unknownTag}, the broker has put the consumer's deliveries back on the queue, so every delivery at or
     * below that tag is dropped, whether it waits, is held, or is handed over later.
     * <p>
     * Any other channel has no tag to read. There {@link #isDrained()} is {@code false} until the client has ended
     * every registration of the last intake's consumer with {@code handleCancelOk}, {@code handleCancel} or
     * {@code handleShutdownSignal}, or until the channel open at this call shuts down. With {@code unknownTag}, every
     * delivery that intake handed over or hands over later is dropped.
     *
     * @param unknownTag Whether the cancel failed because the client has no consumer for the tag on the channel open
     *                   now.
     */
    public void consumerCancelled(Channel channel, boolean unknownTag) {
        requireNonNull(channel, "channel cannot be null");
        if (channel instanceof AutorecoveringChannel recovering && recovering.getDelegate() instanceof RecoveryAwareChannelN open) {
            long issued = open.getActiveDeliveryTagOffset() + open.getMaxSeenDeliveryTag();
            drainUpTo.accumulateAndGet(issued, Math::max);
            if (unknownTag) {
                cancelledUpTo.accumulateAndGet(issued, Math::max);
            }
        } else {
            Intake cancelled = latest;
            if (cancelled != null) {
                draining = new Draining(cancelled, channelShutDown(channel));
                if (unknownTag) {
                    cancelled.droppingAll = true;
                }
            }
        }
        if (unknownTag) {
            dropQueuedAndAdvance();
        }
    }

    /**
     * Whether the client has handed over every delivery for the consumers the source cancelled, see
     * {@link #consumerCancelled(Channel, boolean)}. A source starts a new consumer only once this is {@code true}, since
     * a delivery the client has not handed over yet would otherwise wait in memory while the new consumer gets a full
     * {@code prefetchCount} of its own.
     */
    public boolean isDrained() {
        Draining awaited = draining;
        if (awaited != null && !awaited.intake.isDone() && !awaited.channelShutDown.get()) {
            return false;
        }
        long upTo = drainUpTo.get();
        return handedOverUpTo.get() >= upTo || discardUpToDeliveryTag.get() >= upTo;
    }

    private AtomicBoolean channelShutDown(Channel channel) {
        synchronized (openChannels) {
            return openChannels.computeIfAbsent(channel, ignored -> new AtomicBoolean());
        }
    }

    /**
     * Hands the deliveries of one consumer to the worker, see {@link #intake(Channel)}.
     */
    public final class Intake {
        private final Channel channel;
        // Registrations the client has not yet ended with handleCancelOk, handleCancel or handleShutdownSignal. Starts
        // at one for the source's own basicConsume, whose handleConsumeOk can run after that call returns, and every
        // later handleConsumeOk is a recovery registering the consumer again
        private final AtomicInteger registrations = new AtomicInteger(1);
        private final AtomicBoolean consumeOkSeen = new AtomicBoolean();
        private volatile boolean droppingAll;

        private Intake(Channel channel) {
            this.channel = channel;
        }

        /**
         * The consumer to register, which hands each delivery to {@link #submit(Delivery, Attempt)} with
         * {@code attempt}, and a cancel from the broker to {@code onCancel}.
         */
        public Consumer consumer(Attempt attempt, CancelCallback onCancel) {
            requireNonNull(attempt, "attempt cannot be null");
            requireNonNull(onCancel, "onCancel cannot be null");
            return new Consumer() {
                @Override
                public void handleConsumeOk(String consumerTag) {
                    if (!consumeOkSeen.compareAndSet(false, true)) {
                        registrations.incrementAndGet();
                    }
                }

                @Override
                public void handleCancelOk(String consumerTag) {
                    registrations.decrementAndGet();
                }

                @Override
                public void handleCancel(String consumerTag) throws IOException {
                    try {
                        onCancel.handle(consumerTag);
                    } finally {
                        registrations.decrementAndGet();
                    }
                }

                @Override
                public void handleShutdownSignal(String consumerTag, ShutdownSignalException sig) {
                    registrations.decrementAndGet();
                }

                @Override
                public void handleRecoverOk(String consumerTag) {
                }

                @Override
                public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) {
                    submit(new Delivery(envelope, properties, body), attempt);
                }
            };
        }

        // Only read on a channel other than a native AutorecoveringChannel
        private boolean isDone() {
            return registrations.get() <= 0;
        }

        /**
         * Handles {@code delivery} with {@code attempt} on the worker thread, in the order the deliveries were
         * submitted, and returns without waiting. Called from the RabbitMQ client's consumer callback.
         * <p>
         * A delivery {@code attempt} does not settle stays at the head. Every delivery submitted after it waits behind
         * it, unacknowledged and not handed to {@code attempt}, until {@link RabbitMqSourceWorker#retryHeld()}
         * settles the head, or the shutdown of its channel or
         * {@link RabbitMqSourceWorker#consumerCancelled(Channel, boolean)} drops it. The worker then hands the waiting
         * deliveries to their attempts in order, and stops again at the next one that is not settled. Nothing here
         * acknowledges, rejects or returns a delivery to the broker. {@code attempt} does all of that.
         * <p>
         * A delivery submitted before its channel shut down is dropped, whether it is waiting or held. So is one the
         * client calls back after the shutdown with a tag at or below the one the shutdown recorded, see
         * {@link #intake(Channel)}, and one of a consumer the broker cancelled, see
         * {@link RabbitMqSourceWorker#consumerCancelled(Channel, boolean)}. The broker has already put it back on the
         * queue. The worker checks this before every attempt, so a delivery is dropped even when the shutdown or the
         * cancel came while the attempt ahead of it ran.
         */
        public void submit(Delivery delivery, Attempt attempt) {
            requireNonNull(delivery, "delivery cannot be null");
            requireNonNull(attempt, "attempt cannot be null");
            long deliveryTag = delivery.getEnvelope().getDeliveryTag();
            try {
                enqueue(delivery, attempt, deliveryTag);
            } finally {
                // After the delivery is counted, so isDrained() never reads true while isIdle() misses it
                handedOverUpTo.accumulateAndGet(deliveryTag, Math::max);
            }
        }

        private void enqueue(Delivery delivery, Attempt attempt, long deliveryTag) {
            // Read before the tag is compared, since a shutdown records the tag before it replaces the flag
            AtomicBoolean channelShutDown = channelShutDown(channel);
            if (channelShutDown.get() || deliveryTag <= discardUpToDeliveryTag.get()) {
                log.debug("Dropping delivery tag {} on queue \"{}\", it came from a channel that has shut down. " +
                        "RabbitMQ delivers it again once the channel is recovered.", deliveryTag, queue);
                return;
            }
            Pending pending = new Pending(delivery, attempt, channelShutDown, this);
            if (isDropped(pending)) {
                log.debug("Dropping delivery tag {} on queue \"{}\", the broker cancelled its consumer and put it back " +
                        "on the queue.", deliveryTag, queue);
                return;
            }
            unfinishedDeliveries.incrementAndGet();
            try {
                executor.execute(new OrderedDeliveryTask(pending));
            } catch (RejectedExecutionException e) {
                unfinishedDeliveries.decrementAndGet();
                log.debug("Delivery tag {} on queue \"{}\" arrived after the source stopped. It stays unacknowledged, " +
                        "and closing the channel puts it back on the queue.", deliveryTag, queue);
            }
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
            if (suspended || head == null || (held != null && !(retrying && held == Settlement.HELD))) {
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

    // Worker thread only. The broker put every delivery from a channel that shut down back on the queue, and RabbitMQ 4.3
    // does the same with the deliveries of a quorum queue consumer it cancels after consumer_timeout
    private void dropShutDownInOrder() {
        Pending head = inOrder.peekFirst();
        int dropped = 0;
        // One read of each flag, since a shutdown or a cancel can set it during the scan
        for (Iterator<Pending> pending = inOrder.iterator(); pending.hasNext(); ) {
            Pending next = pending.next();
            if (isDropped(next)) {
                pending.remove();
                dropped++;
                if (next == head) {
                    held = null;
                }
            }
        }
        if (dropped > 0) {
            unfinishedDeliveries.addAndGet(-dropped);
            log.debug("Dropped {} held deliveries on queue \"{}\" from a channel that has shut down or a consumer the " +
                    "broker cancelled. RabbitMQ delivers them again.", dropped, queue);
        }
    }

    // Once the worker thread has exited, so a stopped source kept as a singleton holds no delivery body
    private void dropInOrder() {
        unfinishedDeliveries.addAndGet(-inOrder.size());
        inOrder.clear();
        held = null;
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
         * channel it arrived on, a broker cancel of its consumer through {@link #consumerCancelled(Channel, boolean)},
         * or a stop, lets the deliveries behind it go on.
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
     * not counted, so a source also waits for {@link #isDrained()}.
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
        // The queued deliveries it removes never run, so nothing else counts them as finished
        long removed = executor.shutdownNow().stream().filter(DeliveryTask.class::isInstance).count();
        unfinishedDeliveries.addAndGet((int) -removed);
    }

    // A queued delivery, which the shutdown of its channel or a broker cancel of its consumer drops before it starts
    private interface DeliveryTask extends Runnable {
        boolean dropped();
    }

    private final class UnorderedDeliveryTask implements DeliveryTask {
        private final long shutdownsAtSubmit;
        private final Runnable work;

        private UnorderedDeliveryTask(long shutdownsAtSubmit, Runnable work) {
            this.shutdownsAtSubmit = shutdownsAtSubmit;
            this.work = work;
        }

        @Override
        public boolean dropped() {
            return shutdowns.get() != shutdownsAtSubmit;
        }

        @Override
        public void run() {
            try {
                if (!stopped && !dropped()) {
                    work.run();
                }
            } finally {
                unfinishedDeliveries.decrementAndGet();
            }
        }
    }

    // Counted as unfinished from submit until its delivery is settled or dropped, not until the task returns
    private final class OrderedDeliveryTask implements DeliveryTask {
        private final Pending pending;

        private OrderedDeliveryTask(Pending pending) {
            this.pending = pending;
        }

        @Override
        public boolean dropped() {
            return isDropped(pending);
        }

        @Override
        public void run() {
            if (stopped) {
                unfinishedDeliveries.decrementAndGet();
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

    // channelShutDown is the flag of the channel instance that was open when the source cancelled the intake's consumer
    private record Draining(Intake intake, AtomicBoolean channelShutDown) {
    }

    // channelShutDown is the flag of the channel instance that was open when the delivery was submitted
    private record Pending(Delivery delivery, Attempt attempt, AtomicBoolean channelShutDown, Intake intake) {
    }

    /**
     * Whether the delivery being attempted came from a consumer the broker cancelled, see
     * {@link #consumerCancelled(Channel, boolean)}. The broker has put it back on the queue, so the attempt must not
     * acknowledge it. Call it from the attempt, on the worker thread.
     */
    public boolean attemptCancelledByBroker() {
        Pending head = inOrder.peekFirst();
        return head != null && (head.intake.droppingAll || head.delivery.getEnvelope().getDeliveryTag() <= cancelledUpTo.get());
    }

    private boolean isDropped(Pending pending) {
        return pending.channelShutDown.get() || pending.intake.droppingAll
                || pending.delivery.getEnvelope().getDeliveryTag() <= cancelledUpTo.get();
    }
}
