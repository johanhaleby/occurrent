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
import org.jspecify.annotations.Nullable;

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
 * The client marks a channel closed before it calls the shutdown listeners that report the shutdown here, so on the
 * client's own two channel types this also asks the channel whether it is still open. The client's
 * {@code AutorecoveringChannel} answers for the channel it currently delegates to, which is the one the delivery came
 * on or one that replaced it, so a closed answer always means the delivery's own channel closed. A wrapper's answer
 * says nothing about the channel a delivery came on, so a wrapper is not asked, and a delivery that reaches the worker
 * between the close and the listeners can still start there.
 * <p>
 * Two client threads can close the channel at once, a read failure and a write failure say. One marks the channel
 * closed and has not yet called its shutdown listeners. The other reaches the final shutdown and starts the recovery,
 * which gives the {@code AutorecoveringChannel} an open replacement before the recovery-start listener raises the
 * cutoff. A delivery read in that gap sees an open channel and the old cutoff, so the worker can start it. Once both
 * listeners have run, the cutoff is at the highest tag the recovery copied from the old channel, so a delivery that
 * had its tag before that copy is refused. One that gets its tag after the copy is numbered like the replacement's
 * first delivery, and the fence cannot refuse it. Issue #1768 describes that order.
 * <p>
 * This is the last check before an attempt starts. A source runs its inbound mapper and then the handler after it,
 * and a shutdown while either is running does not stop them. RabbitMQ put the message back on the queue when the
 * channel closed, so it delivers it again and the handler can see it twice. That is the at-least-once delivery a
 * RabbitMQ source gives, and no check before the attempt can rule it out.
 * <p>
 * Internal, not API.
 */
public final class RabbitMqDeliveryFence {

    private final boolean countsShutdowns;
    // Null for a wrapper, whose open state says nothing about the channel a delivery came on
    private final @Nullable Channel clientChannel;
    private final AtomicLong shutdowns = new AtomicLong();
    private final AtomicLong cutoff = new AtomicLong();
    private volatile boolean stopped;
    private volatile boolean closedForGood;

    private RabbitMqDeliveryFence(boolean countsShutdowns, @Nullable Channel clientChannel) {
        this.countsShutdowns = countsShutdowns;
        this.clientChannel = clientChannel;
    }

    /**
     * A fence for deliveries on {@code channel}. When {@code channel} is the client's own {@link AutorecoveringChannel}
     * or {@link ChannelN}, it also refuses every delivery while the channel is closed. Otherwise it counts shutdowns.
     */
    public static RabbitMqDeliveryFence forChannel(Channel channel) {
        boolean clientsOwn = channel instanceof AutorecoveringChannel || channel instanceof ChannelN;
        return new RabbitMqDeliveryFence(!clientsOwn, clientsOwn ? channel : null);
    }

    /**
     * A fence that only {@link #stop()}, {@link #raiseCutoff(long)} and {@link #channelClosedForGood()} close, for a
     * worker built without a source's channel.
     */
    public static RabbitMqDeliveryFence withoutShutdownCount() {
        return new RabbitMqDeliveryFence(false, null);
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
        // The open state before the cutoff. A recovery that follows its own channel's shutdown swaps in an open
        // replacement only after that shutdown raised the cutoff, so an open answer from a replacement is followed by a
        // cutoff read that refuses the old tag. Two threads closing the channel at once can break that order, see above
        return stopped
                || closedForGood
                || (clientChannel != null && !clientChannel.isOpen())
                || deliveryTag <= cutoff.get()
                || (countsShutdowns && shutdowns.get() > shutdownsAtArrival);
    }
}
