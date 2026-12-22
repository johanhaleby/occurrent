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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Keeps a source's deliveries in the order the broker sent them while one of them is held. Shared between
 * {@code RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource}.
 * <p>
 * The invariant: while a delivery is held, no delivery the source receives after it, on the same consumer or a later
 * one, reaches the handler or is acknowledged. A delivery is held when the handler fails under
 * {@code DeliveryFailurePolicy.REDELIVER}, when a park fails, when the model answers with a hold, or when the outcome
 * of its acknowledgement or park is unknown. It stops being held once it is acknowledged.
 * <p>
 * The held delivery is the head of a window, and every later delivery waits behind it as it arrived, before it is
 * mapped. Each poll offers the head to the handler again, or to what the handler named through {@link #retryWith},
 * such as the park of a delivery whose handler already ran. When the head is acknowledged, the window is handled in
 * order on the same worker task, and a delivery that is held there becomes the new head with the rest still behind it.
 * <p>
 * The window goes back to the broker only once no consumer of the source is registered, so nothing returned can reach
 * a consumer of this source behind a later delivery. A consumer on the current channel ends with its
 * {@code handleCancelOk}, or with its {@code handleCancel} once a cancel of the poll's shows the client no longer has
 * it, and the client calls those after every delivery it sent that consumer before. Once a cancel of the poll's has
 * returned, only the {@code handleCancelOk} ends it, since the client queues that behind deliveries it has not yet
 * handed over, and a later cancel finding no such consumer says nothing about them. The end is handed to the worker
 * behind those deliveries, so when it runs, every delivery of that consumer is in the window or settled. With no
 * consumer left, the window becomes one batch in tag order, which the poll negatively acknowledges with requeue one at
 * a time. A new consumer is registered only after that.
 * <p>
 * A channel shutdown drops the window and the batch, since the broker has already put all of them back on the queue.
 * It also ends every consumer of that channel, by moving to the next {@link RabbitMqChannelGeneration} rather than
 * through {@code handleShutdownSignal}, which the client can call after a recovery registered the same tag again, or
 * not at all. On the client's own channels the generation comes from the channel, since the client can also call an
 * old channel's shutdown listener after a recovery replaced it.
 * A delivery held with an unknown outcome is never returned and never offered again. The source stops, or the
 * connection drops, and either one puts it back on the queue with everything behind it.
 * <p>
 * The worker thread changes the window and the poll reads it, so both go through this object's monitor. Nothing that
 * holds the monitor calls the broker, the handler or the consume lock.
 */
public final class RabbitMqHeldWindow {
    /**
     * Half of RabbitMQ's default {@code consumer_timeout} of 30 minutes.
     */
    public static final Duration DEFAULT_WINDOW = Duration.ofMinutes(15);
    /**
     * Five returns below a quorum queue's default delivery limit of 20, so a source that stops at it can be restarted
     * a few times before the broker deletes the delivery.
     */
    public static final int DEFAULT_STOP_AT_DELIVERY_COUNT = 15;
    static final String DELIVERY_COUNT_HEADER = "x-delivery-count";

    /**
     * What handling a delivery left it as.
     */
    public enum Outcome {
        /**
         * Acknowledged, or nothing more for this source to do with it.
         */
        TERMINAL,
        /**
         * Held after a handler, filter, mapper or park failure. Returning it logs a warning and counts as a redelivery.
         */
        FAILED,
        /**
         * Held because the model answered with a hold. Returning it logs nothing.
         */
        HELD,
        /**
         * Held because whether its acknowledgement or park happened is unknown. It's never offered again or returned,
         * and nothing behind it is handled.
         */
        UNCERTAIN
    }

    @FunctionalInterface
    public interface Handler {
        Outcome handle(ReceivedDelivery delivery);
    }

    @FunctionalInterface
    public interface DeliveryLimit {
        /**
         * Called on the worker thread with no lock held, when a held delivery's {@code x-delivery-count} reaches the
         * configured count.
         */
        void reached(ReceivedDelivery delivery, long deliveryCount);
    }

    public record ReceivedDelivery(String consumerTag, Delivery delivery, long channelGeneration, long receivedNanos) {
        public long tag() {
            return delivery.getEnvelope().getDeliveryTag();
        }

        /**
         * A copy of the delivered properties for one attempt. A mapper that changes a header value or the timestamp in
         * this copy doesn't change what the next attempt or a parked delivery gets.
         */
        public BasicProperties attemptProperties() {
            return RabbitMqDeliveredBytes.copyOf(delivery.getProperties());
        }

        /**
         * A copy of the delivered body for one attempt, for the same reason as {@link #attemptProperties()}.
         */
        public byte[] attemptBody() {
            return RabbitMqDeliveredBytes.copyOf(delivery.getBody());
        }

        long deliveryCount() {
            Map<String, Object> headers = delivery.getProperties().getHeaders();
            return headers != null && headers.get(DELIVERY_COUNT_HEADER) instanceof Number count ? count.longValue() : 0;
        }
    }

    private record Return(long tag, boolean failed, long channelGeneration) {
    }

    private static final class Head {
        final ReceivedDelivery delivery;
        Outcome outcome;
        // What the poll runs to offer it again, the handler unless the handler named something else through retryWith
        Handler retry;
        boolean submitted;

        private Head(ReceivedDelivery delivery, Outcome outcome, Handler retry) {
            this.delivery = delivery;
            this.outcome = outcome;
            this.retry = retry;
        }
    }

    private record OwedRetry(ReceivedDelivery delivery, Handler retry) {
    }

    // CANCELLED may be an old channel's cancel, so it ends only once a cancel shows the client has no such consumer.
    // RETIRING is one whose cancel of the poll's returned, and it ends only with its own handleCancelOk.
    private enum ConsumerState {LIVE, CANCELLED, RETIRING, ENDED}

    private record ConsumerEntry(ConsumerState state, long channelGeneration) {
    }

    private final RabbitMqDeliveryWorker worker;
    private final RabbitMqDeliveryFence fence;
    private final LongSupplier channelGeneration;
    private final long windowNanos;
    private final int stopAtDeliveryCount;
    private final LongSupplier nanoClock;
    private final Handler handler;
    private final DeliveryLimit deliveryLimit;

    private @Nullable Head head;
    private @Nullable OwedRetry owedRetry;
    private final ArrayDeque<ReceivedDelivery> behindHead = new ArrayDeque<>();
    private final ArrayDeque<Return> returning = new ArrayDeque<>();
    // Every callback keeps this true. A consumer that can still deliver on the current channel is LIVE, CANCELLED or
    // RETIRING in the current channel generation, and the window goes back and a consumer is registered only while
    // none is. Keeps
    // ended tags until the next registration, since the poll can record a tag after the worker has ended it.
    private final Map<String, ConsumerEntry> consumers = new HashMap<>();

    /**
     * @param window              How long a held delivery is offered again before the window goes back to the
     *                            broker, counted from when it arrived. {@link Duration#ZERO} never returns it.
     * @param stopAtDeliveryCount The {@code x-delivery-count} at which a held delivery calls {@code deliveryLimit}.
     */
    public RabbitMqHeldWindow(RabbitMqDeliveryWorker worker, RabbitMqDeliveryFence fence, LongSupplier channelGeneration,
                              Duration window, int stopAtDeliveryCount, LongSupplier nanoClock, Handler handler,
                              DeliveryLimit deliveryLimit) {
        this.worker = requireNonNull(worker, "worker cannot be null");
        this.fence = requireNonNull(fence, "fence cannot be null");
        this.channelGeneration = requireNonNull(channelGeneration, "channelGeneration cannot be null");
        this.windowNanos = requireNonNull(window, "window cannot be null").toNanos();
        this.stopAtDeliveryCount = stopAtDeliveryCount;
        this.nanoClock = requireNonNull(nanoClock, "nanoClock cannot be null");
        this.handler = requireNonNull(handler, "handler cannot be null");
        this.deliveryLimit = requireNonNull(deliveryLimit, "deliveryLimit cannot be null");
    }

    /**
     * The consumer to register on the source's channel. It hands each delivery to the worker, and each end of the
     * consumer to the worker behind them. {@code brokerCancelled} runs on the client's thread for a cancel the broker
     * sends.
     */
    public Consumer consumer(java.util.function.Consumer<String> brokerCancelled) {
        requireNonNull(brokerCancelled, "brokerCancelled cannot be null");
        return new Consumer() {
            // Keeps a RETIRING or CANCELLED consumer of the current channel, since an old channel's consume-ok can run
            // after a recovery registered the same tag again and the poll cancelled it
            @Override
            public void handleConsumeOk(String consumerTag) {
                synchronized (RabbitMqHeldWindow.this) {
                    long generation = channelGeneration.getAsLong();
                    ConsumerEntry entry = consumers.get(consumerTag);
                    if (entry != null && entry.channelGeneration() == generation
                            && (entry.state() == ConsumerState.RETIRING || entry.state() == ConsumerState.CANCELLED)) {
                        return;
                    }
                    consumers.put(consumerTag, new ConsumerEntry(ConsumerState.LIVE, generation));
                }
            }

            @Override
            public void handleCancelOk(String consumerTag) {
                ended(consumerTag);
            }

            // Ends nothing, since an old channel's cancel can run after a recovery registered the same tag again. A
            // RETIRING consumer stays RETIRING, since the poll's cancel has already returned
            @Override
            public void handleCancel(String consumerTag) {
                brokerCancelled.accept(consumerTag);
                synchronized (RabbitMqHeldWindow.this) {
                    ConsumerEntry entry = consumers.get(consumerTag);
                    if (entry != null && entry.state() == ConsumerState.LIVE) {
                        consumers.put(consumerTag, new ConsumerEntry(ConsumerState.CANCELLED, entry.channelGeneration()));
                    }
                }
            }

            // Ends nothing, since the client can call it after a recovery registered the same tag again, or never
            @Override
            public void handleShutdownSignal(String consumerTag, ShutdownSignalException sig) {
            }

            @Override
            public void handleRecoverOk(String consumerTag) {
            }

            @Override
            public void handleDelivery(String consumerTag, Envelope envelope, BasicProperties properties, byte[] body) {
                submit(consumerTag, new Delivery(envelope, properties, body));
            }
        };
    }

    // Runs on the client's consumer thread when the delivery arrives, so its age includes the wait for the worker
    public ReceivedDelivery received(String consumerTag, Delivery delivery) {
        return new ReceivedDelivery(consumerTag, delivery, channelGeneration.getAsLong(), nanoClock.getAsLong());
    }

    void submit(String consumerTag, Delivery delivery) {
        ReceivedDelivery received = received(consumerTag, delivery);
        worker.submit(received.tag(), () -> arrive(received));
    }

    /**
     * Records a consumer the poll has just registered, so no other consumer is registered until it has ended. The
     * client also reports it through {@code handleConsumeOk}, which covers a consumer a recovery registers. Forgets
     * the consumers that ended before it, since the poll registers one at a time.
     */
    public synchronized void registered(String consumerTag) {
        long generation = channelGeneration.getAsLong();
        consumers.entrySet().removeIf(e -> !e.getKey().equals(consumerTag) && !isLive(e.getValue(), generation));
        consumers.putIfAbsent(consumerTag, new ConsumerEntry(ConsumerState.LIVE, generation));
    }

    /**
     * The consumers that can still deliver on the current channel and that no cancel of the poll's has returned for,
     * for the poll to cancel the ones it holds no tag for, such as one whose {@code basicConsume} failed after the
     * client had registered it.
     */
    public synchronized Set<String> uncancelledConsumers() {
        long generation = channelGeneration.getAsLong();
        Set<String> uncancelled = new LinkedHashSet<>();
        consumers.forEach((tag, entry) -> {
            if (isLive(entry, generation) && entry.state() != ConsumerState.RETIRING) {
                uncancelled.add(tag);
            }
        });
        return uncancelled;
    }

    /**
     * Called by the poll when a cancel of this tag returned. The client has then queued its {@code handleCancelOk}
     * behind every delivery it sent that consumer before, and only that ends it.
     */
    public synchronized void cancelReturned(String consumerTag) {
        ConsumerEntry entry = consumers.get(consumerTag);
        if (entry != null && (entry.state() == ConsumerState.LIVE || entry.state() == ConsumerState.CANCELLED)) {
            consumers.put(consumerTag, new ConsumerEntry(ConsumerState.RETIRING, entry.channelGeneration()));
        }
    }

    /**
     * Called by the poll when a cancel showed the client has no consumer with this tag. Ends it only after its
     * {@code handleCancel} ran, since every delivery the client sent before that has reached the worker by then. A
     * consumer that is still LIVE has a {@code handleCancelOk} or {@code handleCancel} on its way, and a RETIRING one
     * its {@code handleCancelOk}.
     */
    public void unknownToClient(String consumerTag) {
        synchronized (this) {
            ConsumerEntry entry = consumers.get(consumerTag);
            if (entry == null || entry.state() != ConsumerState.CANCELLED) {
                return;
            }
        }
        ended(consumerTag);
    }

    private static boolean isLive(ConsumerEntry entry, long channelGeneration) {
        return entry.state() != ConsumerState.ENDED && entry.channelGeneration() == channelGeneration;
    }

    private boolean anyLive() {
        long generation = channelGeneration.getAsLong();
        return consumers.values().stream().anyMatch(entry -> isLive(entry, generation));
    }

    private void ended(String consumerTag) {
        worker.submitAfterDeliveries(() -> end(consumerTag));
    }

    // On the worker, after every delivery the client sent that consumer
    private synchronized void end(String consumerTag) {
        clearIfChannelClosed();
        consumers.put(consumerTag, new ConsumerEntry(ConsumerState.ENDED, channelGeneration.getAsLong()));
        if (head == null || head.outcome == Outcome.UNCERTAIN || anyLive()) {
            return;
        }
        long generation = channelGeneration.getAsLong();
        returning.addLast(new Return(head.delivery.tag(), head.outcome == Outcome.FAILED, generation));
        for (ReceivedDelivery waiting : behindHead) {
            returning.addLast(new Return(waiting.tag(), false, generation));
        }
        head = null;
        behindHead.clear();
    }

    // A head can only be missing while the window is drained, and that happens on this same thread, so behindHead is
    // empty here whenever head is null
    private void arrive(ReceivedDelivery delivery) {
        boolean behind;
        synchronized (this) {
            clearIfChannelClosed();
            if (channelHasClosed(delivery)) {
                return;
            }
            behind = head != null;
            if (behind) {
                behindHead.addLast(delivery);
            }
        }
        if (!behind) {
            handleInOrder(delivery);
        } else if (delivery.deliveryCount() >= stopAtDeliveryCount) {
            deliveryLimit.reached(delivery, delivery.deliveryCount());
        }
    }

    // Handles a delivery nothing is held in front of, then what waited behind it, until one of them is held
    private void handleInOrder(@Nullable ReceivedDelivery first) {
        ReceivedDelivery next = first;
        while (next != null && !settle(next, handler.handle(next))) {
            next = nextBehindHead();
        }
    }

    // Returns true when the delivery became the head
    private boolean settle(ReceivedDelivery delivery, Outcome outcome) {
        boolean limitReached;
        synchronized (this) {
            Handler owed = takeOwedRetry(delivery);
            if (outcome == Outcome.TERMINAL || channelHasClosed(delivery)) {
                return false;
            }
            head = new Head(delivery, outcome, owed != null ? owed : handler);
            limitReached = outcome != Outcome.UNCERTAIN && delivery.deliveryCount() >= stopAtDeliveryCount;
        }
        if (limitReached) {
            deliveryLimit.reached(delivery, delivery.deliveryCount());
        }
        return true;
    }

    /**
     * Called by the handler on the worker thread, before it returns {@link Outcome#FAILED} for {@code delivery}, when
     * what is owed is not the whole handling again, such as a park that left no copy after the subscription's handler
     * already ran. Every later retry of that delivery then runs {@code retry} instead of the handler, so the handler
     * runs once per delivery the broker sends.
     */
    public synchronized void retryWith(ReceivedDelivery delivery, Handler retry) {
        owedRetry = new OwedRetry(requireNonNull(delivery, "delivery cannot be null"),
                requireNonNull(retry, "retry cannot be null"));
    }

    // Under the monitor, right after the handling that may have called retryWith, on the same worker thread
    private @Nullable Handler takeOwedRetry(ReceivedDelivery delivery) {
        OwedRetry owed = owedRetry;
        owedRetry = null;
        return owed != null && owed.delivery() == delivery ? owed.retry() : null;
    }

    private synchronized @Nullable ReceivedDelivery nextBehindHead() {
        ReceivedDelivery next = behindHead.pollFirst();
        if (next == null) {
            return null;
        }
        // The source stopped or the channel shut down while the one before it was handled
        if (channelHasClosed(next) || fence.isFenced(next.tag(), fence.shutdownsSoFar())) {
            behindHead.clear();
            return null;
        }
        return next;
    }

    /**
     * Offers the head to the worker again, once per poll. Called by the poll.
     */
    public synchronized void reconcile() {
        clearIfChannelClosed();
        Head current = head;
        if (current == null || current.submitted || current.outcome == Outcome.UNCERTAIN) {
            return;
        }
        current.submitted = true;
        worker.submit(current.delivery.tag(), () -> retry(current));
    }

    private void retry(Head retried) {
        synchronized (this) {
            if (head != retried || channelHasClosed(retried.delivery)) {
                return;
            }
        }
        Outcome outcome = retried.retry.handle(retried.delivery);
        synchronized (this) {
            Handler owed = takeOwedRetry(retried.delivery);
            if (head != retried) {
                return;
            }
            if (outcome != Outcome.TERMINAL && !channelHasClosed(retried.delivery)) {
                retried.outcome = outcome;
                if (owed != null) {
                    retried.retry = owed;
                }
                retried.submitted = false;
                return;
            }
            head = null;
        }
        handleInOrder(nextBehindHead());
    }

    /**
     * Whether the head has been held for the whole window, so the poll should cancel the consumer and let the window
     * go back to the broker.
     */
    public synchronized boolean returnDue() {
        clearIfChannelClosed();
        return head != null && head.outcome != Outcome.UNCERTAIN && windowNanos > 0
                && nanoClock.getAsLong() - head.delivery.receivedNanos() >= windowNanos;
    }

    /**
     * Whether the poll may register a consumer: no consumer is left to end, nothing is held, and nothing is waiting to
     * go back to the broker.
     */
    public synchronized boolean mayRegister() {
        clearIfChannelClosed();
        return head == null && behindHead.isEmpty() && returning.isEmpty() && !anyLive();
    }

    /**
     * Returns a delivery to the broker on the next {@link #returnHeld}, for a source driven without a consumer.
     */
    public synchronized void returnLater(long deliveryTag, boolean failed) {
        returning.addLast(new Return(deliveryTag, failed, channelGeneration.getAsLong()));
    }

    /**
     * Negatively acknowledges with requeue what is waiting to go back to the broker, one at a time in tag order.
     * Called by the poll under the consume lock, the monitor is not held across a call. {@code afterSnapshot} runs
     * once before the first release. A nack that throws a {@link ShutdownSignalException} sent nothing, so its tag
     * goes back to the front. Any other failure may come after the frame was written, and a second nack for the same
     * tag makes the broker close the channel, so its tag is not put back.
     */
    public void returnHeld(Runnable afterSnapshot, LongConsumer redeliver, LongConsumer redeliverFailure) {
        int snapshot;
        synchronized (this) {
            clearIfChannelClosed();
            snapshot = returning.size();
        }
        afterSnapshot.run();
        for (int i = 0; i < snapshot; i++) {
            Return next;
            synchronized (this) {
                next = returning.pollFirst();
            }
            if (next == null) {
                return;
            }
            try {
                (next.failed ? redeliverFailure : redeliver).accept(next.tag);
            } catch (RuntimeException e) {
                if (e instanceof ShutdownSignalException) {
                    synchronized (this) {
                        returning.addFirst(next);
                    }
                }
                throw e;
            }
        }
    }

    /**
     * Forgets everything held, for a source that stops. Closing the channel puts it all back on the queue in order,
     * which a nack per tag before the close would not, once some of them went back and others did not.
     */
    public synchronized void discard() {
        head = null;
        behindHead.clear();
        returning.clear();
    }

    private void clearIfChannelClosed() {
        long generation = channelGeneration.getAsLong();
        if (head != null && head.delivery.channelGeneration() != generation) {
            head = null;
            behindHead.clear();
        }
        returning.removeIf(r -> r.channelGeneration != generation);
    }

    private boolean channelHasClosed(ReceivedDelivery delivery) {
        return delivery.channelGeneration() != channelGeneration.getAsLong();
    }
}
