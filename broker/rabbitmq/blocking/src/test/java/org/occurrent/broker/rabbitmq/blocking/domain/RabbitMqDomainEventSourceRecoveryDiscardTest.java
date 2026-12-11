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

package org.occurrent.broker.rabbitmq.blocking.domain;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * On the client's own {@code AutorecoveringChannel} the source cancels its consumer at a shutdown and registers a new
 * one once the channel is open again.
 * <p>
 * Drives the shutdown listeners of the source and its worker by hand over a mocked channel, since a real broker gives
 * no way to hold a projection blocked while deciding exactly which deliveries arrive before and after a shutdown.
 * Real recoveries are covered for the CloudEvent-level source in {@code RabbitMqCloudEventSourceConnectionRecoveryTest}.
 */
class RabbitMqDomainEventSourceRecoveryDiscardTest {

    /**
     * The shutdown drops what was waiting for the worker and what the closed channel's consumer is called back with
     * later. A delivery on the consumer the source registers after the shutdown is handled, also when it reuses a tag.
     */
    @SuppressWarnings("unchecked")
    @Test
    void a_shutdown_drops_what_the_closed_channel_sent_and_a_delivery_on_the_new_consumer_that_reuses_a_tag_is_handled() throws Exception {
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        Channel underneath = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.isOpen()).thenReturn(true);
        when(channel.getDelegate()).thenReturn(underneath);
        AtomicReference<DeliverCallback> deliverCallback = new AtomicReference<>();
        AtomicReference<Consumer> consumer = new AtomicReference<>();
        when(underneath.basicConsume(anyString(), anyBoolean(), any(Consumer.class)))
                .thenAnswer(invocation -> {
                    Consumer registered = invocation.getArgument(2);
                    deliverCallback.set((tag, delivery) -> registered.handleDelivery(tag, delivery.getEnvelope(), delivery.getProperties(), delivery.getBody()));
                    consumer.set(registered);
                    return "consumer-tag";
                });

        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        CountDownLatch firstCallEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstCall = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            CloudEvent cloudEvent = invocation.getArgument(0);
            handled.add(cloudEvent.getId());
            if (handled.size() == 1) {
                firstCallEntered.countDown();
                releaseFirstCall.await(10, TimeUnit.SECONDS);
            }
            return RoutingOutcome.DELIVERED;
        });

        RabbitMqDomainEventSource<String> source = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .pollInterval(Duration.ofMillis(20))
                .build();
        try {
            ArgumentCaptor<ShutdownListener> shutdownListeners = ArgumentCaptor.forClass(ShutdownListener.class);
            verify(channel, atLeastOnce()).addShutdownListener(shutdownListeners.capture());
            verify(underneath, timeout(2000)).basicConsume(anyString(), anyBoolean(), any(Consumer.class));
            // Mockito records the call before the stub's answer runs, so the callback is not necessarily stored yet.
            await().atMost(Duration.ofSeconds(2)).until(() -> deliverCallback.get() != null);

            deliverCallback.get().handle("consumer-tag", delivery(1, "blocked"));
            assertThat(firstCallEntered.await(5, TimeUnit.SECONDS)).isTrue();
            deliverCallback.get().handle("consumer-tag", delivery(2, "queued-before-the-shutdown"));

            Consumer first = consumer.get();
            shutDown(shutdownListeners.getAllValues());
            deliverCallback.get().handle("consumer-tag", delivery(3, "late-from-the-closed-channel"));
            // The client signals the consumer after the closed channel's last delivery
            first.handleShutdownSignal("consumer-tag", new ShutdownSignalException(true, false, null, mock(Connection.class)));
            releaseFirstCall.countDown();
            await().atMost(Duration.ofSeconds(5)).until(() -> consumer.get() != first);
            // Numbered from 1 again, the way a recovered channel may number them
            deliverCallback.get().handle("consumer-tag", delivery(1, "from-the-recovered-channel"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled)
                    .containsExactly("blocked", "from-the-recovered-channel"));
        } finally {
            releaseFirstCall.countDown();
            source.close();
        }
    }

    // The source registers a listener of its own besides the worker's, and the client calls both
    private static void shutDown(List<ShutdownListener> listeners) {
        ShutdownSignalException connectionDropped = new ShutdownSignalException(true, false, null, mock(Connection.class));
        listeners.forEach(listener -> listener.shutdownCompleted(connectionDropped));
    }

    private static Delivery delivery(long deliveryTag, String id) {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"), properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }
}
