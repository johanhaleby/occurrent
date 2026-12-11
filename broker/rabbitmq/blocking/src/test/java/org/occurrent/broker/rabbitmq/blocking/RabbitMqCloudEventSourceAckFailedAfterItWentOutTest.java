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
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.Recoverable;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * A {@code MetricsCollector} that throws after {@code basicAck} went out leaves the delivery acknowledged as far as
 * the broker knows. The poll queues a retry of the head while the handler is still running, before the
 * acknowledgement, and that retry must not run the handler again or acknowledge the tag a second time.
 */
class RabbitMqCloudEventSourceAckFailedAfterItWentOutTest {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(50);
    private static final long DELIVERY_TAG = 1L;

    private final Channel channel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
    private final AtomicReference<Consumer> consumer = new AtomicReference<>();
    private final AtomicInteger handlerRuns = new AtomicInteger();
    private final AtomicInteger acks = new AtomicInteger();
    private final CountDownLatch ackThrew = new CountDownLatch(1);

    @Test
    void a_retry_the_poll_queued_while_the_handler_was_running_does_not_run_the_handler_or_acknowledge_the_tag_again() throws Exception {
        Connection connection = mock(Connection.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
            consumer.set(invocation.getArgument(2));
            return "consumer-tag";
        });
        doAnswer(invocation -> {
            acks.incrementAndGet();
            ackThrew.countDown();
            throw new IOException("thrown by a MetricsCollector after basicAck");
        }).when(channel).basicAck(DELIVERY_TAG, false);
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            if (handlerRuns.incrementAndGet() == 1) {
                // Several polls pass while this runs, and the first queues a retry of the head, since the worker is not idle
                sleepQuietly(POLL_INTERVAL.multipliedBy(5));
            }
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection, model, "queue")
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .build()) {
            await().atMost(Duration.ofSeconds(5)).until(() -> consumer.get() != null);

            Delivery delivery = delivery();
            consumer.get().handleDelivery("consumer-tag", delivery.envelope(), delivery.properties(), delivery.body());
            assertThat(ackThrew.await(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(POLL_INTERVAL.multipliedBy(6).toMillis());

            assertThat(handlerRuns).as("handler runs").hasValue(1);
            assertThat(acks).as("acks of the tag").hasValue(1);
            verify(channel, times(1)).basicAck(DELIVERY_TAG, false);
        }
    }

    private static void sleepQuietly(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private record Delivery(Envelope envelope, BasicProperties properties, byte[] body) {
    }

    private static Delivery delivery() {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId("id-1")
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        return new Delivery(new Envelope(DELIVERY_TAG, false, "exchange", "routingKey"),
                RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
    }
}
