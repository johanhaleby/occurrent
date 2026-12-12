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

import com.rabbitmq.client.Channel;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker;
import org.slf4j.Logger;

import java.time.Duration;

/**
 * One thread that runs deliveries one at a time, in the order they were submitted, so a handler that blocks keeps its
 * own thread rather than one of the RabbitMQ client's consumer threads.
 * <p>
 * The RabbitMQ client calls every consumer on a connection from one shared pool, sized by the number of available
 * processors unless the {@code ConnectionFactory} was given an executor of its own. A consumer that handled a delivery
 * on that pool's thread would keep it for as long as the handler ran, so a handler waiting on an unavailable database
 * would stop every other consumer on the same connection from receiving anything once the pool ran out of threads. A
 * consumer hands each delivery to one of these instead and returns at once.
 * <p>
 * A delivery this worker never starts, because {@link #stopAcceptingWork()} or {@link #stop(Duration)} ran first or a
 * shutdown of its channel dropped it, is left unacknowledged. RabbitMQ puts every unacknowledged delivery on a closed
 * channel back on the queue, so close the channel right after either call.
 * <p>
 * {@link RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} run their deliveries on an internal worker
 * that does the same and also holds a failed delivery at the head, so they don't use this class.
 */
public final class RabbitMqDeliveryWorker {

    private final RabbitMqSourceWorker worker;

    /**
     * @param threadName The name of the worker thread, so a thread dump shows which consumer a stuck handler belongs to.
     * @param queue      The queue the consumer consumes from, only used in log messages.
     * @param log        The logger to log to.
     */
    public RabbitMqDeliveryWorker(String threadName, String queue, Logger log) {
        this.worker = new RabbitMqSourceWorker(threadName, queue, log);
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
        worker.submit(deliveryTag, work);
    }

    /**
     * Makes sure that no delivery is started once the channel instance that sent it has shut down, whatever the type
     * of {@code channel}. A shutdown drops every delivery from the closed channel that waits for the worker.
     * <p>
     * RabbitMQ has already put every unacknowledged delivery from the closed channel back on the queue, and the
     * recovered channel delivers each of them again. Without this a handler blocked across several recoveries would
     * find a copy of the same message waiting for it from every one of them.
     * <p>
     * The client can call a consumer back with a delivery it received before the shutdown after this listener has run.
     * When {@code channel} is the client's own {@code AutorecoveringChannel}, the listener records the last delivery tag
     * the closed channel issued, and {@link #submit(long, Runnable)} drops such a late delivery by its tag.
     * <p>
     * The listener stays on the channel until {@link #stopAcceptingWork()} or {@link #stop(Duration)} runs, which
     * removes it. After that this adds none.
     */
    public void discardOnShutdown(Channel channel) {
        worker.discardOnShutdown(channel);
    }

    /**
     * Does what {@link #discardOnShutdown(Channel)} does.
     *
     * @deprecated Use {@link #discardOnShutdown(Channel)}. This used to drop deliveries only when an automatic recovery
     * of the client's own {@code AutorecoveringChannel} started, and now drops them on every shutdown of any channel.
     */
    @Deprecated
    public void discardOnRecovery(Channel channel) {
        worker.discardOnShutdown(channel);
    }

    /**
     * Whether every delivery submitted so far has finished or been dropped. RabbitMQ applies {@code prefetchCount} to
     * each consumer separately, so start a new consumer only once this is true. Otherwise a consumer started after a
     * pause would add up to {@code prefetchCount} more deliveries behind a handler that is still blocked.
     * <p>
     * This counts what has been submitted. A delivery the client has taken off the socket but not yet handed over is
     * not counted, so a consumer can start while such a delivery is still on its way here.
     */
    public boolean isIdle() {
        return worker.isIdle();
    }

    /**
     * Whether the calling thread is this worker's own thread.
     */
    public boolean isWorkerThread() {
        return worker.isWorkerThread();
    }

    /**
     * Lets a delivery already running finish, starts no queued one, and returns without waiting. Safe to call from
     * the worker thread itself. A failure removing the shutdown listener is thrown only after the worker has stopped
     * accepting work.
     */
    public void stopAcceptingWork() {
        worker.stopAcceptingWork();
    }

    /**
     * Starts no queued delivery and waits up to {@code timeout} for the one already running to finish. Waits in
     * nanoseconds, so a deadline computed from {@code System.nanoTime()} isn't rounded down to whole milliseconds.
     *
     * @return {@code false} when a delivery was still running after {@code timeout}, {@code true} otherwise. Always
     * {@code true} when called from the worker thread, which returns at once since waiting there would wait for the
     * caller itself.
     * @throws RuntimeException A failure removing the shutdown listener, thrown only after the wait.
     */
    public boolean stop(Duration timeout) {
        return worker.stop(timeout);
    }

    /**
     * Interrupts a delivery still running after {@link #stop(Duration)} gave up waiting for it, and logs it at
     * {@code warn}. Unless the handler had already acknowledged its delivery, closing the channel puts that delivery
     * back on the queue.
     */
    public void interruptRunningWork(Duration timeout) {
        worker.interruptRunningWork(timeout);
    }
}
