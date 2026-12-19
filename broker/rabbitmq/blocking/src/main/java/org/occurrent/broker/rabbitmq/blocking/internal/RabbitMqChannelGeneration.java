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
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

/**
 * A number for the channel a source consumes on, which changes each time that channel closes or a recovery replaces
 * it. {@link RabbitMqHeldWindow} compares it to tell a consumer, a delivery or a return of the current channel from
 * one of a channel that is gone.
 * <p>
 * On the client's own channels it comes from the channel itself. An {@link AutorecoveringChannel} counts one more when
 * the channel it delegates to closes, and one more when a recovery gives it another, compared by identity. A
 * {@link ChannelN} counts one more when it closes. A shutdown listener is not used for those, since the client can call
 * an old channel's listener after a recovery has already given the {@code AutorecoveringChannel} an open replacement.
 * <p>
 * Any other channel, a wrapper around the client's own say, says nothing about the channel underneath, so the number
 * counts the shutdowns the source's listener reports, and a late listener moves it on.
 * <p>
 * Internal, not API.
 */
public final class RabbitMqChannelGeneration {

    private final @Nullable AutorecoveringChannel recovering;
    private final @Nullable Channel plain;
    private final AtomicLong reportedShutdowns = new AtomicLong();
    // Under this
    private @Nullable Channel seen;
    private boolean seenOpen;
    private long generation;

    private RabbitMqChannelGeneration(@Nullable AutorecoveringChannel recovering, @Nullable Channel plain) {
        this.recovering = recovering;
        this.plain = plain;
    }

    public static RabbitMqChannelGeneration of(Channel channel) {
        requireNonNull(channel, "channel cannot be null");
        if (channel instanceof AutorecoveringChannel recovering) {
            return new RabbitMqChannelGeneration(recovering, null);
        }
        return new RabbitMqChannelGeneration(null, channel instanceof ChannelN ? channel : null);
    }

    /**
     * Called from the source's shutdown listener. Moves the number on only for a channel that is not the client's own.
     */
    public void channelShutDown() {
        reportedShutdowns.incrementAndGet();
    }

    /**
     * Whether the client's {@link AutorecoveringChannel} now delegates to a channel that sends nothing for an
     * acknowledgement of {@code deliveryTag}, since the tag belongs to a channel a recovery replaced. The client
     * numbers a replacement's tags past its {@link RecoveryAwareChannelN#getActiveDeliveryTagOffset()} and ignores an
     * acknowledgement at or below it. A delivery from the replaced channel can still be handled after the replacement
     * opened, see {@link RabbitMqDeliveryFence}, so {@link #current()} alone doesn't tell. False for any other channel.
     */
    public boolean dropsAcknowledgementOf(long deliveryTag) {
        return recovering != null && recovering.getDelegate() instanceof RecoveryAwareChannelN delegate
                && deliveryTag <= delegate.getActiveDeliveryTagOffset();
    }

    /**
     * The number for the channel as it is now. Never lower than an earlier answer.
     */
    public long current() {
        if (recovering == null && plain == null) {
            return reportedShutdowns.get();
        }
        // Under the lock, so two readers can't record a replaced channel after its replacement
        synchronized (this) {
            // One with no delegate yet answers for itself
            Channel now = recovering != null ? requireNonNullElse(recovering.getDelegate(), recovering) : requireNonNull(plain);
            boolean open = now.isOpen();
            if (seen == null) {
                seen = now;
                seenOpen = open;
            } else if (now != seen) {
                generation++;
                seen = now;
                seenOpen = open;
            } else if (seenOpen && !open) {
                generation++;
                seenOpen = false;
            }
            return generation;
        }
    }
}
