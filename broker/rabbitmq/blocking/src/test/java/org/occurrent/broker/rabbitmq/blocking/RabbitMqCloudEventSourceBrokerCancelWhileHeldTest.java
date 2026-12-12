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
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A broker cancel of the source's consumer on a channel that stays open. The worker drops the delivery it holds
 * instead of trying it again, still handles the ones behind it, with no acknowledgement on that channel, and once it
 * has settled them the source closes the channel and registers a new consumer on a new one.
 * <p>
 * Deleting the queue makes RabbitMQ 4.1 send the cancel, and deletes the messages too, so the held delivery is lost
 * with it. RabbitMQ 4.3 sends the same cancel when a quorum queue consumer outlives {@code consumer_timeout}, puts the
 * delivery back on the queue and keeps the channel open, and 4.1 closes the channel instead.
 */
class RabbitMqCloudEventSourceBrokerCancelWhileHeldTest extends RabbitMqHeldHeadTestSupport {

    private static final int PREFETCH = 5;

    @Test
    void the_held_delivery_is_dropped_and_those_behind_it_are_handled_after_a_broker_cancel_and_a_new_consumer_handles_later_messages() throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        for (int i = 0; i < PREFETCH; i++) {
            publish("d" + i);
        }
        CountDownLatch cancelHandled = new CountDownLatch(1);
        CountDownLatch secondHeadAttemptEntered = new CountDownLatch(1);
        CountDownLatch secondHeadAttemptMayFinish = new CountDownLatch(1);
        AtomicInteger d0Attempts = new AtomicInteger();
        List<String> handled = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            String id = cloudEvent.getId();
            if (id.equals("d0") && d0Attempts.incrementAndGet() == 2) {
                // Keeps the attempt running across the cancel
                secondHeadAttemptEntered.countDown();
                awaitQuietly(secondHeadAttemptMayFinish);
            }
            if (id.equals("d0")) {
                throw new IllegalStateException("d0 keeps failing");
            }
            handled.add(id);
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

            adminChannel.queueDelete(queue);
            assertThat(cancelHandled.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the broker cancelled the consumer").isTrue();
            // Declared again, unbound, so the source's next consumer does not close the channel with a 404
            adminChannel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
            secondHeadAttemptMayFinish.countDown();
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(handled).as("messages handled")
                    .containsExactly("d1", "d2", "d3", "d4"));
            int d0AttemptsAtTheCancel = d0Attempts.get();
            sleepPolls(10);
            await("consumer registered on the declared queue").atMost(TIMEOUT).until(() -> consumers(queue) == 1);
            publishTo(queue, "after-the-cancel");

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(handled).as("messages handled")
                    .containsExactly("d1", "d2", "d3", "d4", "after-the-cancel"));
            assertAll(
                    () -> assertThat(d0Attempts).as("attempts of the dropped d0 after the cancel").hasValue(d0AttemptsAtTheCancel),
                    () -> assertThat(instrumented.channel(0).acknowledgedTags()).as("tags acknowledged on the cancelled consumer's channel").isEmpty(),
                    () -> assertThat(instrumented.channel(0).delegate().isOpen()).as("cancelled consumer's channel open").isFalse(),
                    () -> assertThat(instrumented.channel(0).calls("basicConsume")).as("basicConsume calls on the cancelled consumer's channel").isOne(),
                    () -> assertThat(instrumented.channel(1).calls("basicConsume")).as("basicConsume calls on the new channel").isOne()
            );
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
