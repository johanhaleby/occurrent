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
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.LongString;
import com.rabbitmq.client.impl.LongStringHelper;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.Lock;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Keeps failed deliveries for the next poll. The source's consume lock also protects the handoff
 * between submitting a retry and returning a delivery after cancellation.
 * <p>
 * A delivery is retried here until the window has passed since the source received it, time spent waiting for the
 * worker included. After that it is returned to the broker once, which issues a fresh delivery tag, so no tag outlives
 * the broker's acknowledgement timeout while the window stays below it.
 */
public final class RabbitMqLocalRetries {
    /**
     * Half of RabbitMQ's default {@code consumer_timeout} of 30 minutes.
     */
    public static final Duration DEFAULT_WINDOW = Duration.ofMinutes(15);

    private final Lock consumeLock;
    private final RabbitMqDeliveryWorker worker;
    private final Supplier<@Nullable String> activeConsumer;
    private final LongSupplier channelShutdowns;
    private final LongConsumer release;
    private final long windowNanos;
    private final LongSupplier nanoClock;
    private final Map<Long, Pending> waiting = new LinkedHashMap<>();

    public RabbitMqLocalRetries(Lock consumeLock, RabbitMqDeliveryWorker worker,
                                Supplier<@Nullable String> activeConsumer, LongSupplier channelShutdowns,
                                LongConsumer release, Duration window, LongSupplier nanoClock) {
        this.consumeLock = consumeLock;
        this.worker = worker;
        this.activeConsumer = activeConsumer;
        this.channelShutdowns = channelShutdowns;
        this.release = release;
        this.windowNanos = window.toNanos();
        this.nanoClock = nanoClock;
    }

    public record ReceivedDelivery(String consumerTag, Delivery delivery, long channelShutdowns, long receivedNanos) {
        public long tag() {
            return delivery.getEnvelope().getDeliveryTag();
        }

        /**
         * A copy of the delivered properties for one attempt. A mapper that changes a header value or the timestamp in
         * this copy doesn't change what the next attempt or a parked delivery gets.
         */
        public BasicProperties attemptProperties() {
            BasicProperties properties = delivery.getProperties();
            Date timestamp = properties.getTimestamp();
            Map<String, Object> headers = properties.getHeaders();
            return properties.builder()
                    .timestamp(timestamp == null ? null : new Date(timestamp.getTime()))
                    .headers(headers == null ? null : copyTable(headers))
                    .build();
        }

        /**
         * A copy of the delivered body for one attempt, for the same reason as {@link #attemptProperties()}.
         */
        public byte[] attemptBody() {
            return delivery.getBody().clone();
        }

        // The mutable types the client reads a header value as. Every other one it reads is immutable
        private static Map<String, Object> copyTable(Map<String, Object> table) {
            Map<String, Object> copy = new HashMap<>(table.size());
            table.forEach((name, value) -> copy.put(name, copyValue(value)));
            return copy;
        }

        @SuppressWarnings("unchecked")
        private static @Nullable Object copyValue(@Nullable Object value) {
            if (value instanceof LongString longString) {
                return LongStringHelper.asLongString(longString.getBytes().clone());
            } else if (value instanceof byte[] bytes) {
                return bytes.clone();
            } else if (value instanceof Date date) {
                return new Date(date.getTime());
            } else if (value instanceof Map<?, ?> table) {
                return copyTable((Map<String, Object>) table);
            } else if (value instanceof List<?> array) {
                List<@Nullable Object> copy = new ArrayList<>(array.size());
                array.forEach(element -> copy.add(copyValue(element)));
                return copy;
            }
            return value;
        }
    }

    // Runs on the client's consumer thread when the delivery arrives, so its age includes the wait for the worker
    public ReceivedDelivery received(String consumerTag, Delivery delivery) {
        return new ReceivedDelivery(consumerTag, delivery, channelShutdowns.getAsLong(), nanoClock.getAsLong());
    }

    public void retain(ReceivedDelivery delivery, Runnable retry) {
        consumeLock.lock();
        try {
            if (channelHasClosed(delivery)) {
                return;
            }
            if (consumerIsActive(delivery) && !windowExpired(delivery)) {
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
            } else if (!consumerIsActive(delivery) || windowExpired(delivery)) {
                // A retry already queued for the worker finds itself removed and doesn't run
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
            if (!consumerIsActive(delivery) || windowExpired(delivery)) {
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

    private boolean windowExpired(ReceivedDelivery delivery) {
        return nanoClock.getAsLong() - delivery.receivedNanos() >= windowNanos;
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
