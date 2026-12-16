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

import com.rabbitmq.client.Delivery;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Keeps failed deliveries for the next poll. The source's consume lock also protects the handoff
 * between submitting a retry and returning a delivery after cancellation.
 */
public final class RabbitMqLocalRetries {
    private final Lock consumeLock;
    private final RabbitMqDeliveryWorker worker;
    private final Supplier<@Nullable String> activeConsumer;
    private final LongSupplier channelShutdowns;
    private final LongConsumer release;
    private final Map<Long, Pending> waiting = new LinkedHashMap<>();

    public RabbitMqLocalRetries(Lock consumeLock, RabbitMqDeliveryWorker worker,
                                Supplier<@Nullable String> activeConsumer, LongSupplier channelShutdowns,
                                LongConsumer release) {
        this.consumeLock = consumeLock;
        this.worker = worker;
        this.activeConsumer = activeConsumer;
        this.channelShutdowns = channelShutdowns;
        this.release = release;
    }

    public record ReceivedDelivery(String consumerTag, Delivery delivery, long channelShutdowns) {
        public long tag() {
            return delivery.getEnvelope().getDeliveryTag();
        }
    }

    public void retain(ReceivedDelivery delivery, Runnable retry) {
        consumeLock.lock();
        try {
            if (channelHasClosed(delivery)) {
                return;
            }
            if (consumerIsActive(delivery)) {
                waiting.put(delivery.tag(), new Pending(delivery, retry));
            } else {
                release.accept(delivery.tag());
            }
        } finally {
            consumeLock.unlock();
        }
    }

    // Called with the consume lock held.
    public void reconcile() {
        var entries = waiting.values().iterator();
        while (entries.hasNext()) {
            Pending pending = entries.next();
            ReceivedDelivery delivery = pending.delivery;
            if (channelHasClosed(delivery)) {
                entries.remove();
            } else if (!consumerIsActive(delivery)) {
                entries.remove();
                release.accept(delivery.tag());
            } else if (!pending.submitted) {
                pending.submitted = true;
                worker.submit(delivery.tag(), () -> run(pending));
            }
        }
    }

    // Called with the consume lock held after the source stops accepting work.
    public void releaseAll() {
        for (Pending pending : waiting.values()) {
            if (!channelHasClosed(pending.delivery)) {
                release.accept(pending.delivery.tag());
            }
        }
        waiting.clear();
    }

    private void run(Pending pending) {
        ReceivedDelivery delivery = pending.delivery;
        consumeLock.lock();
        try {
            if (!waiting.remove(delivery.tag(), pending) || channelHasClosed(delivery)) {
                return;
            }
            if (!consumerIsActive(delivery)) {
                release.accept(delivery.tag());
                return;
            }
        } finally {
            consumeLock.unlock();
        }
        pending.retry.run();
    }

    private boolean consumerIsActive(ReceivedDelivery delivery) {
        return delivery.consumerTag().equals(activeConsumer.get());
    }

    private boolean channelHasClosed(ReceivedDelivery delivery) {
        return delivery.channelShutdowns() != channelShutdowns.getAsLong();
    }

    private static final class Pending {
        final ReceivedDelivery delivery;
        final Runnable retry;
        boolean submitted;

        private Pending(ReceivedDelivery delivery, Runnable retry) {
            this.delivery = delivery;
            this.retry = retry;
        }
    }
}
