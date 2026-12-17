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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.impl.ChannelN;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Says whether a RabbitMQ source may still start handling a delivery. It may not once the source stopped or began to
 * close, or once the channel the delivery came on shut down, since RabbitMQ has then put the message back on the queue
 * and handling it too could apply it twice. Every input only ever moves one way, so a delivery this refuses stays
 * refused.
 * <p>
 * How a shut-down channel is told apart depends on the channel:
 * <ul>
 *     <li>The client's own channel of a connection with automatic recovery numbers the deliveries of every channel it
 *     opens after the ones it replaced. Its shutdown raises {@link #raiseCutoff(long)} to the last tag the dying
 *     channel issued, so a delivery at or below it is refused and one from the recovered channel never is.</li>
 *     <li>The client's own channel of a connection without automatic recovery never reopens, so
 *     {@link #channelClosedForGood()} refuses every delivery from then on.</li>
 *     <li>Any other channel, a wrapper around the client's own say, gives no guarantee about its tags and may be
 *     reopened underneath without the source being told. A delivery on one is refused when a shutdown was reported
 *     after it arrived. One whose callback ran after the shutdown is not, and RabbitMQ may deliver that message
 *     again.</li>
 * </ul>
 * <p>
 * Internal, not API.
 */
public final class RabbitMqDeliveryFence {

    private final boolean countsShutdowns;
    private final AtomicLong shutdowns = new AtomicLong();
    private final AtomicLong cutoff = new AtomicLong();
    private volatile boolean stopped;
    private volatile boolean closedForGood;

    private RabbitMqDeliveryFence(boolean countsShutdowns) {
        this.countsShutdowns = countsShutdowns;
    }

    /**
     * A fence for deliveries on {@code channel}. It counts shutdowns only when {@code channel} is neither the client's
     * own {@link AutorecoveringChannel} nor its own {@link ChannelN}.
     */
    public static RabbitMqDeliveryFence forChannel(Channel channel) {
        return new RabbitMqDeliveryFence(!(channel instanceof AutorecoveringChannel) && !(channel instanceof ChannelN));
    }

    /**
     * A fence that only {@link #stop()}, {@link #raiseCutoff(long)} and {@link #channelClosedForGood()} close, for a
     * worker built without a source's channel.
     */
    public static RabbitMqDeliveryFence withoutShutdownCount() {
        return new RabbitMqDeliveryFence(false);
    }

    /**
     * Refuses every delivery from now on. Called when the source stops for good or begins to close.
     */
    public void stop() {
        stopped = true;
    }

    /**
     * Records a shutdown of the source's channel. Called first thing from the source's shutdown listener, for every
     * shutdown signal.
     */
    public void channelShutDown() {
        shutdowns.incrementAndGet();
    }

    /**
     * Refuses every delivery from now on, since the source's channel closed and nothing reopens it.
     */
    public void channelClosedForGood() {
        closedForGood = true;
    }

    /**
     * Refuses every delivery tag at or below {@code deliveryTag}. A lower value than an earlier one changes nothing.
     */
    public void raiseCutoff(long deliveryTag) {
        cutoff.accumulateAndGet(deliveryTag, Math::max);
    }

    /**
     * What to pass to {@link #isFenced(long, long)} for a delivery whose callback runs now.
     */
    public long shutdownsSoFar() {
        return shutdowns.get();
    }

    /**
     * Whether no attempt may start on the delivery with {@code deliveryTag}.
     *
     * @param shutdownsAtArrival What {@link #shutdownsSoFar()} returned when the client called back with the delivery.
     */
    public boolean isFenced(long deliveryTag, long shutdownsAtArrival) {
        return stopped
                || closedForGood
                || deliveryTag <= cutoff.get()
                || (countsShutdowns && shutdowns.get() > shutdownsAtArrival);
    }
}
