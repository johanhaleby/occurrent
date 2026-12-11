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
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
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
import static org.mockito.Mockito.withSettings;

/**
 * Drives the shutdown listeners of the source and its worker by hand over a mocked channel, since a real broker gives
 * no way to hold a projection blocked while deciding exactly which deliveries arrive before and after a shutdown.
 * Real recoveries are covered for the CloudEvent-level source in {@code RabbitMqCloudEventSourceConnectionRecoveryTest}.
 */
class RabbitMqDomainEventSourceRecoveryDiscardTest {

    /**
     * A channel that is not the client's own recovering channel says nothing about how it numbers deliveries after a
     * recovery. The shutdown drops what was waiting for the worker, and a delivery that arrives after it is handled
     * even when it reuses a tag.
     */
    @SuppressWarnings("unchecked")
    @Test
    void a_shutdown_of_a_channel_that_does_not_expose_its_delivery_tags_drops_only_what_was_waiting_and_not_a_later_delivery_that_reuses_a_tag() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        AtomicReference<DeliverCallback> deliverCallback = new AtomicReference<>();
        AtomicReference<Consumer> consumer = new AtomicReference<>();
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class)))
                .thenAnswer(invocation -> {
                    Consumer registered = invocation.getArgument(2);
                    consumer.set(registered);
                    deliverCallback.set((tag, delivery) -> registered.handleDelivery(tag, delivery.getEnvelope(), delivery.getProperties(), delivery.getBody()));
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
            verify(channel, timeout(2000)).basicConsume(anyString(), anyBoolean(), any(Consumer.class));
            // Mockito records the call before the stub's answer runs, so the callback is not necessarily stored yet.
            await().atMost(Duration.ofSeconds(2)).until(() -> deliverCallback.get() != null);

            deliverCallback.get().handle("consumer-tag", delivery(1, "blocked"));
            assertThat(firstCallEntered.await(5, TimeUnit.SECONDS)).isTrue();
            deliverCallback.get().handle("consumer-tag", delivery(2, "queued-before-the-shutdown"));

            shutDown(shutdownListeners.getAllValues());
            // The client signals the consumer after the closed channel's last delivery
            consumer.get().handleShutdownSignal("consumer-tag", new ShutdownSignalException(true, false, null, mock(Connection.class)));
            // Numbered from 1 again, the way a channel with no offset of its own might number them.
            deliverCallback.get().handle("consumer-tag", delivery(1, "from-the-recovered-channel"));
            releaseFirstCall.countDown();

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled)
                    .containsExactly("blocked", "from-the-recovered-channel"));
        } finally {
            releaseFirstCall.countDown();
            source.close();
        }
    }

    /**
     * The client can still run a callback from the closed channel after the shutdown. The closed channel's tags say
     * which ones it issued, so that late delivery is dropped too.
     */
    @SuppressWarnings("unchecked")
    @Test
    void a_delivery_from_the_closed_channel_that_reaches_the_source_after_the_shutdown_is_dropped() throws Exception {
        Connection connection = mock(Connection.class);
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        RecoveryAwareChannelN closed = mock(RecoveryAwareChannelN.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.getDelegate()).thenReturn(closed);
        // The closed channel issued tags 1 to 3, so the channel replacing it numbers its deliveries from 4.
        when(closed.getActiveDeliveryTagOffset()).thenReturn(0L);
        when(closed.getMaxSeenDeliveryTag()).thenReturn(3L);
        AtomicReference<DeliverCallback> deliverCallback = new AtomicReference<>();
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class)))
                .thenAnswer(invocation -> {
                    Consumer registered = invocation.getArgument(2);
                    deliverCallback.set((tag, delivery) -> registered.handleDelivery(tag, delivery.getEnvelope(), delivery.getProperties(), delivery.getBody()));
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
            verify(channel, timeout(2000)).basicConsume(anyString(), anyBoolean(), any(Consumer.class));
            // Mockito records the call before the stub's answer runs, so the callback is not necessarily stored yet.
            await().atMost(Duration.ofSeconds(2)).until(() -> deliverCallback.get() != null);

            deliverCallback.get().handle("consumer-tag", delivery(1, "blocked"));
            assertThat(firstCallEntered.await(5, TimeUnit.SECONDS)).isTrue();
            deliverCallback.get().handle("consumer-tag", delivery(2, "queued-on-the-closed-channel"));

            shutDown(shutdownListeners.getAllValues());
            deliverCallback.get().handle("consumer-tag", delivery(3, "late-from-the-closed-channel"));
            deliverCallback.get().handle("consumer-tag", delivery(4, "from-the-recovered-channel"));
            releaseFirstCall.countDown();

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).hasSize(2));
            Thread.sleep(200);
            assertThat(handled).containsExactly("blocked", "from-the-recovered-channel");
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
