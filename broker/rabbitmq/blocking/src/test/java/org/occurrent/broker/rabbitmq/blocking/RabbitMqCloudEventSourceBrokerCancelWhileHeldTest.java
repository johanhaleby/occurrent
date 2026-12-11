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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A broker cancel of the source's consumer on a channel that stays open puts the consumer's unacknowledged deliveries
 * back on the queue, so none the consumer handed over before the cancel may reach the handler after it.
 */
class RabbitMqCloudEventSourceBrokerCancelWhileHeldTest extends RabbitMqHeldHeadTestSupport {

    private static final int PREFETCH = 5;

    @Test
    void no_delivery_handed_over_before_a_broker_cancel_reaches_the_handler_after_it() throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        for (int i = 0; i < PREFETCH; i++) {
            publish("d" + i);
        }
        CountDownLatch cancelHandled = new CountDownLatch(1);
        CountDownLatch secondHeadAttemptEntered = new CountDownLatch(1);
        CountDownLatch secondHeadAttemptMayFinish = new CountDownLatch(1);
        AtomicBoolean d0Fails = new AtomicBoolean(true);
        AtomicInteger d0Attempts = new AtomicInteger();
        List<String> attemptedAfterTheCancel = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            String id = cloudEvent.getId();
            if (cancelHandled.getCount() == 0) {
                attemptedAfterTheCancel.add(id);
            }
            if (id.equals("d0") && d0Attempts.incrementAndGet() == 2) {
                // Keeps the attempt running across the cancel, so no attempt is between its drop check and the handler
                secondHeadAttemptEntered.countDown();
                awaitQuietly(secondHeadAttemptMayFinish);
            }
            if (id.equals("d0") && d0Fails.get()) {
                throw new IllegalStateException("d0 fails for now");
            }
        });
        RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(connection())
                .onChannelOpened(channel -> channel.wrappingConsumers(consumer -> new CountingDownOnCancel(consumer, cancelHandled)));

        try (RabbitMqCloudEventSource ignored = RabbitMqCloudEventSource.builder(instrumented.connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(PREFETCH)
                .build()) {
            assertThat(secondHeadAttemptEntered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("d0 tried a second time").isTrue();
            await().atMost(TIMEOUT).until(() -> ready(queue) == 0);

            // Deleting the queue makes the broker send basic.cancel to its consumer and leaves the channel open, the
            // same callback RabbitMQ 4.3 sends when a quorum queue consumer outlives consumer_timeout. RabbitMQ 4.1
            // closes the channel on consumer_timeout instead.
            adminChannel.queueDelete(queue);
            assertThat(cancelHandled.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the broker cancelled the consumer").isTrue();
            // Declared again, unbound, so the source's next consumer does not close the channel with a 404
            adminChannel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
            secondHeadAttemptMayFinish.countDown();
            sleepPolls(10);
            d0Fails.set(false);
            sleepPolls(10);

            assertThat(attemptedAfterTheCancel).as("deliveries handed over before the broker cancel that reached the handler after it").isEmpty();
        } finally {
            secondHeadAttemptMayFinish.countDown();
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private record CountingDownOnCancel(Consumer delegate, CountDownLatch cancelHandled) implements Consumer {

        @Override
        public void handleCancel(String consumerTag) throws IOException {
            try {
                delegate.handleCancel(consumerTag);
            } finally {
                cancelHandled.countDown();
            }
        }

        @Override
        public void handleConsumeOk(String consumerTag) {
            delegate.handleConsumeOk(consumerTag);
        }

        @Override
        public void handleCancelOk(String consumerTag) {
            delegate.handleCancelOk(consumerTag);
        }

        @Override
        public void handleShutdownSignal(String consumerTag, ShutdownSignalException sig) {
            delegate.handleShutdownSignal(consumerTag, sig);
        }

        @Override
        public void handleRecoverOk(String consumerTag) {
            delegate.handleRecoverOk(consumerTag);
        }

        @Override
        public void handleDelivery(String consumerTag, Envelope envelope, BasicProperties properties, byte[] body) throws IOException {
            delegate.handleDelivery(consumerTag, envelope, properties, body);
        }
    }
}
