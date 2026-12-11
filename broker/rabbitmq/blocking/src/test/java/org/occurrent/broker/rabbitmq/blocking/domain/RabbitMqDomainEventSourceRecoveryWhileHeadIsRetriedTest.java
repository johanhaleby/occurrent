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
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A shutdown of the channel while the worker retries the held head must drop the delivery buffered behind it, since it
 * belongs to the closed channel and the broker puts it back on the queue.
 */
class RabbitMqDomainEventSourceRecoveryWhileHeadIsRetriedTest {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(50);

    private final AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
    private final AtomicReference<Consumer> consumer = new AtomicReference<>();
    private final AtomicReference<List<ShutdownListener>> shutdownListeners = new AtomicReference<>();
    private final AtomicInteger headAttempts = new AtomicInteger();
    private final List<String> handled = new CopyOnWriteArrayList<>();

    @SuppressWarnings("unchecked")
    @Test
    void a_delivery_buffered_behind_the_head_is_not_handled_when_the_channel_shuts_down_during_the_retry_of_the_head() throws Exception {
        Connection connection = mock(Connection.class);
        RecoveryAwareChannelN closed = mock(RecoveryAwareChannelN.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.getDelegate()).thenReturn(closed);
        // The closed channel issued tags 1 and 2, so the channel replacing it numbers its deliveries from 3
        when(closed.getActiveDeliveryTagOffset()).thenReturn(0L);
        when(closed.getMaxSeenDeliveryTag()).thenReturn(2L);
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
            consumer.set(invocation.getArgument(2));
            return "consumer-tag";
        });
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            CloudEvent cloudEvent = invocation.getArgument(0);
            handled.add(cloudEvent.getId());
            if (cloudEvent.getId().equals("head")) {
                int attempt = headAttempts.incrementAndGet();
                if (attempt == 1) {
                    throw new IllegalStateException("the head fails on its first attempt");
                }
                ShutdownSignalException connectionDropped = new ShutdownSignalException(true, false, null, mock(Connection.class));
                shutdownListeners.get().forEach(listener -> listener.shutdownCompleted(connectionDropped));
            }
            return RoutingOutcome.DELIVERED;
        });

        try (RabbitMqDomainEventSource<String> source = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .build()) {
            // The source registers a listener of its own besides the worker's, and the client calls both
            ArgumentCaptor<ShutdownListener> captor = ArgumentCaptor.forClass(ShutdownListener.class);
            verify(channel, atLeastOnce()).addShutdownListener(captor.capture());
            shutdownListeners.set(captor.getAllValues());
            await().atMost(Duration.ofSeconds(5)).until(() -> consumer.get() != null);

            deliver(1L, "head");
            deliver(2L, "buffered-behind-the-head");
            await().atMost(Duration.ofSeconds(5)).until(() -> headAttempts.get() == 2);
            Thread.sleep(POLL_INTERVAL.multipliedBy(6).toMillis());

            assertThat(handled).containsExactly("head", "head");
        }
    }

    private void deliver(long deliveryTag, String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        consumer.get().handleDelivery("consumer-tag", new Envelope(deliveryTag, false, "exchange", "routingKey"), properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }
}
