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
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.io.IOException;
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
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * Whatever the type of the channel, its shutdown drops the deliveries the worker held or buffered for it, since the
 * broker puts them back on the queue. The source keeps its consumer across the shutdown. On a {@code Recoverable}
 * wrapper a delivery that arrives after the shutdown on that consumer is handled. On the client's own
 * {@code AutorecoveringChannel} a delivery the closed channel sent, which the client calls back after the shutdown, is
 * dropped by its tag.
 */
@DisplayName("RabbitMqDomainEventSourceChannelShutdown")
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceChannelShutdownTest {

    private static final Duration POLL_INTERVAL = Duration.ofSeconds(1);
    private static final long HEAD_TAG = 1L;
    private static final long LATER_TAG = 2L;
    private static final long BEHIND_TAG = 2L;
    private static final long AFTER_TAG = 3L;

    private final Channel channel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
    private final Connection connection = mock(Connection.class, withSettings().extraInterfaces(Recoverable.class));
    private final AtomicReference<Consumer> consumer = new AtomicReference<>();
    private final List<ShutdownListener> shutdownListeners = new CopyOnWriteArrayList<>();
    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final List<Long> acknowledged = new CopyOnWriteArrayList<>();

    @Test
    void a_delivery_that_arrives_after_the_shutdown_and_recovery_of_a_plain_recoverable_channel_is_handled_although_the_head_before_it_was_held_as_uncertain() throws Exception {
        // Given
        CountDownLatch headAckThrew = new CountDownLatch(1);
        CountDownLatch laterHandled = new CountDownLatch(1);
        CountDownLatch laterAcknowledged = new CountDownLatch(1);
        stubChannel();
        doAnswer(invocation -> {
            long tag = invocation.getArgument(0);
            if (tag == HEAD_TAG) {
                headAckThrew.countDown();
                throw new IOException("the connection dropped during basicAck");
            }
            acknowledged.add(tag);
            laterAcknowledged.countDown();
            return null;
        }).when(channel).basicAck(anyLong(), anyBoolean());
        DomainEventFeed<String> feed = feed(cloudEvent -> {
            handled.add(cloudEvent.getId());
            if (cloudEvent.getId().equals("later")) {
                laterHandled.countDown();
            }
        });

        try (RabbitMqDomainEventSource<String> ignored = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .build()) {
            await().atMost(Duration.ofSeconds(5)).until(() -> consumer.get() != null);
            shutdownListeners.addAll(capturedShutdownListeners(channel));
            deliver(HEAD_TAG, "head");
            assertThat(headAckThrew.await(5, TimeUnit.SECONDS)).isTrue();

            // When
            shutDown();
            // The client signals the consumer after the closed channel's last delivery
            consumer.get().handleShutdownSignal("consumer-tag", connectionDropped());
            recover();
            // The source keeps its consumer across the shutdown, and the client calls it back with the next delivery
            deliver(LATER_TAG, "later");

            // Then
            assertThat(laterHandled.await(5, TimeUnit.SECONDS)).as("the delivery after the shutdown reached the handler").isTrue();
            assertThat(laterAcknowledged.await(5, TimeUnit.SECONDS)).as("the delivery after the shutdown was acknowledged").isTrue();
            assertAll(
                    () -> assertThat(handled).containsExactly("head", "later"),
                    () -> assertThat(acknowledged).containsExactly(LATER_TAG),
                    () -> verify(channel, times(1)).basicConsume(anyString(), anyBoolean(), any(Consumer.class))
            );
        }
    }

    @Test
    void a_delivery_waiting_behind_the_one_during_whose_acknowledgement_the_channel_shut_down_is_not_handled() throws Exception {
        // Given
        CountDownLatch headEntered = new CountDownLatch(1);
        CountDownLatch releaseHead = new CountDownLatch(1);
        CountDownLatch headAckReturned = new CountDownLatch(1);
        CountDownLatch afterHandled = new CountDownLatch(1);
        stubChannel();
        doAnswer(invocation -> {
            long tag = invocation.getArgument(0);
            acknowledged.add(tag);
            if (tag == HEAD_TAG) {
                // The channel shuts down while the head's acknowledgement is still running, and no replacement exists yet
                shutdownListeners.forEach(listener -> listener.shutdownCompleted(connectionDropped()));
                headAckReturned.countDown();
            }
            return null;
        }).when(channel).basicAck(anyLong(), anyBoolean());
        DomainEventFeed<String> feed = feed(cloudEvent -> {
            handled.add(cloudEvent.getId());
            if (cloudEvent.getId().equals("head")) {
                headEntered.countDown();
                awaitQuietly(releaseHead);
            }
            if (cloudEvent.getId().equals("after")) {
                afterHandled.countDown();
            }
        });

        try (RabbitMqDomainEventSource<String> ignored = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .build()) {
            await().atMost(Duration.ofSeconds(5)).until(() -> consumer.get() != null);
            shutdownListeners.addAll(capturedShutdownListeners(channel));
            deliver(HEAD_TAG, "head");
            assertThat(headEntered.await(5, TimeUnit.SECONDS)).isTrue();
            deliver(BEHIND_TAG, "behind");

            // When
            releaseHead.countDown();
            assertThat(headAckReturned.await(5, TimeUnit.SECONDS)).isTrue();
            // The client signals the consumer after the closed channel's last delivery
            consumer.get().handleShutdownSignal("consumer-tag", connectionDropped());
            // The source keeps its consumer across the shutdown, and the client calls it back with the next delivery
            deliver(AFTER_TAG, "after");

            // Then
            // The worker handles in order, so once the delivery after the shutdown is handled, the one behind the head has been handled or dropped
            assertThat(afterHandled.await(5, TimeUnit.SECONDS)).as("the delivery after the shutdown reached the handler").isTrue();
            assertAll(
                    () -> assertThat(handled).containsExactly("head", "after"),
                    () -> assertThat(acknowledged).containsExactly(HEAD_TAG, AFTER_TAG),
                    () -> verify(channel, times(1)).basicConsume(anyString(), anyBoolean(), any(Consumer.class))
            );
        }
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<String> feed(Handler projection) {
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            projection.accept(invocation.getArgument(0));
            return RoutingOutcome.DELIVERED;
        });
        return feed;
    }

    @Test
    void a_delivery_the_client_had_buffered_before_its_own_channel_shut_down_and_calls_back_after_it_is_neither_handled_nor_acknowledged() throws Exception {
        // Given
        AutorecoveringConnection recovering = mock(AutorecoveringConnection.class);
        AutorecoveringChannel clientsOwn = mock(AutorecoveringChannel.class);
        RecoveryAwareChannelN closed = mock(RecoveryAwareChannelN.class);
        when(closed.getMaxSeenDeliveryTag()).thenReturn(HEAD_TAG);
        when(recovering.openChannel()).thenReturn(Optional.of(clientsOwn));
        when(clientsOwn.isOpen()).thenReturn(true);
        when(clientsOwn.getDelegate()).thenReturn(closed);
        when(clientsOwn.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
            consumer.set(invocation.getArgument(2));
            return "consumer-tag";
        });
        DomainEventFeed<String> feed = feed(cloudEvent -> handled.add(cloudEvent.getId()));

        try (RabbitMqDomainEventSource<String> ignored = RabbitMqDomainEventSource.builder(recovering, feed, "queue")
                .declareTopology(false)
                .pollInterval(Duration.ofSeconds(10))
                .build()) {
            await().atMost(Duration.ofSeconds(5)).until(() -> consumer.get() != null);
            shutdownListeners.addAll(capturedShutdownListeners(clientsOwn));

            // When
            shutDown();
            // The client calls back what it had buffered before the shutdown, then signals the consumer
            deliver(HEAD_TAG, "buffered-before-the-shutdown");
            consumer.get().handleShutdownSignal("consumer-tag", connectionDropped());

            // Then
            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(handled).isEmpty());
            assertAll(
                    () -> verify(clientsOwn, never()).basicAck(anyLong(), anyBoolean()),
                    () -> verify(clientsOwn, never()).basicNack(anyLong(), anyBoolean(), anyBoolean()),
                    () -> verify(clientsOwn, never()).basicReject(anyLong(), anyBoolean())
            );
        }
    }

    private void stubChannel() throws Exception {
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
            consumer.set(invocation.getArgument(2));
            return "consumer-tag";
        });
    }

    // The source registers a listener of its own besides the worker's, and the client calls every one of them
    private static List<ShutdownListener> capturedShutdownListeners(Channel channel) {
        ArgumentCaptor<ShutdownListener> captor = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel, atLeastOnce()).addShutdownListener(captor.capture());
        return captor.getAllValues();
    }

    private void shutDown() {
        ShutdownSignalException connectionDropped = connectionDropped();
        shutdownListeners.forEach(listener -> listener.shutdownCompleted(connectionDropped));
    }

    private void recover() {
        Recoverable recoverable = (Recoverable) channel;
        ArgumentCaptor<RecoveryListener> captor = ArgumentCaptor.forClass(RecoveryListener.class);
        verify(recoverable, atLeast(0)).addRecoveryListener(captor.capture());
        captor.getAllValues().forEach(listener -> {
            listener.handleRecoveryStarted(recoverable);
            listener.handleRecovery(recoverable);
        });
    }

    private static ShutdownSignalException connectionDropped() {
        return new ShutdownSignalException(true, false, null, mock(Connection.class));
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

    private interface Handler {
        void accept(CloudEvent cloudEvent);
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
