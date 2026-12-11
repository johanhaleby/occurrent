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
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.Envelope;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Pausing the subscription while the head is held makes the poll retire and cancel the source's consumer, and resuming
 * it makes the source consume again once the head has succeeded. On a classic auto-delete queue, since a quorum queue
 * cannot be auto-delete.
 * <p>
 * The broker deletes an auto-delete queue as soon as its last consumer is cancelled, so an application consumer stays
 * on the queue throughout. It holds one message of its own unacknowledged with a prefetch of one, so the broker sends it
 * nothing else.
 */
class RabbitMqCloudEventSourcePauseResumeWhileHeldOnAutoDeleteQueueTest extends RabbitMqHeldHeadTestSupport {

    private static final List<String> MESSAGES = List.of("d0", "d1", "d2", "d3", "d4", "d5");
    private static final String KEEPER = "keeper";

    @Test
    void pause_and_resume_while_the_head_is_held_consumes_again_handles_every_message_in_order_and_leaves_no_orphan_consumer() throws Exception {
        // Given
        String queue = "held-head-classic-auto-delete-" + UUID.randomUUID();
        Channel application = connection().createChannel();
        application.queueDeclare(queue, true, false, true, Map.of("x-queue-type", "classic"));
        application.queueBind(queue, exchange, TYPE);
        publish(KEEPER);
        CountDownLatch keeperReceived = new CountDownLatch(1);
        application.basicQos(1);
        application.basicConsume(queue, false, new DefaultConsumer(application) {
            @Override
            public void handleDelivery(String consumerTag, Envelope envelope, BasicProperties properties, byte[] body) {
                keeperReceived.countDown();
            }
        });
        assertThat(keeperReceived.await(10, TimeUnit.SECONDS)).as("the application consumer holds its message").isTrue();
        for (String id : MESSAGES) {
            publish(id);
        }

        AtomicBoolean d0Fails = new AtomicBoolean(true);
        AtomicInteger d0Failures = new AtomicInteger();
        List<String> attempted = new CopyOnWriteArrayList<>();
        List<String> handled = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            attempted.add(cloudEvent.getId());
            if (cloudEvent.getId().equals("d0") && d0Fails.get()) {
                d0Failures.incrementAndGet();
                throw new IllegalStateException("expected, d0 fails until the subscription has been resumed");
            }
            handled.add(cloudEvent.getId());
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(2)
                .build()) {
            await().atMost(TIMEOUT).until(() -> d0Failures.get() >= 2);
            assertThat(consumerCount(queue)).as("consumers while the head is held").isEqualTo(2);

            // When
            model.pauseSubscription("sub");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(consumerCount(queue)).as("consumers while paused").isOne());
            model.resumeSubscription("sub");
            sleepPolls(3);
            d0Fails.set(false);

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(handled).as("messages handled").containsExactlyElementsOf(MESSAGES));
            await().during(Duration.ofSeconds(1)).atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(ready(queue)).as("ready messages").isZero();
                assertThat(consumerCount(queue)).as("the application's consumer and the source's one").isEqualTo(2);
                assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED);
            });
            assertThat(attempted).as("nothing after the head was attempted before the head succeeded")
                    .filteredOn(id -> !id.equals("d0")).containsExactly("d1", "d2", "d3", "d4", "d5");
            assertThat(attempted.lastIndexOf("d0")).as("last attempt of the head").isLessThan(attempted.indexOf("d1"));
        }
    }

    private long consumerCount(String queue) throws Exception {
        return adminChannel.queueDeclarePassive(queue).getConsumerCount();
    }
}
