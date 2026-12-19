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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.ChannelN;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqHeldWindow;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * No attempt starts on a delivery whose channel shut down, since RabbitMQ has already put that message back on the
 * queue and its acknowledgement can no longer reach the broker. Driven against a mocked {@link Channel}, with the
 * shutdown reported to the source's own shutdown listener the way the client reports it, or with the channel only
 * marked closed, the way the client marks it before it calls that listener.
 */
class RabbitMqDomainEventSourceShutChannelDeliveryTest {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqDomainEventSourceShutChannelDeliveryTest.class);
    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);
    private static final String CONSUMER_TAG = "consumer-tag-1";

    @SuppressWarnings("unchecked")
    private final DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
    private final List<String> attempted = new CopyOnWriteArrayList<>();
    private final CountDownLatch firstAttemptStarted = new CountDownLatch(1);
    private final CountDownLatch firstAttemptMayFinish = new CountDownLatch(1);
    private RabbitMqDomainEventSource<Object> source;
    private Consumer consumer;

    @BeforeEach
    void registerAProjectionThatRecordsEveryAttempt() {
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            attempted.add(invocation.<CloudEvent>getArgument(0).getId());
            firstAttemptStarted.countDown();
            awaitOrFail(firstAttemptMayFinish);
            return RoutingOutcome.DELIVERED;
        });
    }

    @AfterEach
    void closeSource() {
        firstAttemptMayFinish.countDown();
        if (source != null) {
            source.close();
        }
    }

    /**
     * A plain {@link ChannelN} belongs to a connection without automatic recovery, so nothing reopens it and the
     * message goes to the next consumer. Handling it here as well would apply it twice. The channel keeps answering
     * open, so only the reported close for good can refuse the second delivery.
     */
    @Test
    void a_delivery_the_client_hands_over_after_its_own_channel_closed_for_good_starts_no_attempt() throws Exception {
        ChannelN channel = mock(ChannelN.class);
        when(channel.isOpen()).thenReturn(true);
        firstAttemptMayFinish.countDown();
        source = sourceOn(channel);
        deliver(1L);
        await().atMost(FIVE_SECONDS).until(() -> worker().isIdle());

        channelShutDown(channel, new ShutdownSignalException(false, false, null, channel));
        deliver(2L);
        await().atMost(FIVE_SECONDS).until(() -> worker().isIdle());

        assertThat(attempted).containsExactly("id-1");
    }

    /**
     * The client marks its channel closed before it calls the shutdown listeners, so the source has heard nothing yet
     * when the worker reaches the second delivery. RabbitMQ has put that message back on the queue all the same.
     */
    @ParameterizedTest
    @ValueSource(classes = {AutorecoveringChannel.class, ChannelN.class})
    void a_delivery_waiting_for_the_worker_when_the_clients_own_channel_is_marked_closed_starts_no_attempt_and_is_not_acked(
            Class<? extends Channel> channelType) throws Exception {
        Channel channel = mock(channelType);
        when(channel.isOpen()).thenReturn(true);
        source = sourceOn(channel);
        deliver(1L);
        assertThat(firstAttemptStarted.await(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        deliver(2L);

        when(channel.isOpen()).thenReturn(false);
        firstAttemptMayFinish.countDown();
        await().atMost(FIVE_SECONDS).until(() -> worker().isIdle());

        assertThat(attempted).containsExactly("id-1");
        verify(channel, never()).basicAck(eq(2L), anyBoolean());
    }

    /**
     * A wrapper channel says nothing about its delivery tags, so the source counts the shutdowns reported to it. The
     * second delivery was waiting for the worker when a connection close the client recovers from shut the channel,
     * which put the message back on the queue, so the recovered channel delivers it again.
     */
    @Test
    void a_delivery_waiting_for_the_worker_when_a_wrapper_channel_shuts_down_starts_no_attempt() throws Exception {
        Channel channel = mock(Channel.class);
        source = sourceOn(channel);
        deliver(1L);
        assertThat(firstAttemptStarted.await(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        deliver(2L);

        channelShutDown(channel, new ShutdownSignalException(true, false, null, mock(Connection.class)));
        firstAttemptMayFinish.countDown();
        await().atMost(FIVE_SECONDS).until(() -> worker().isIdle());

        assertThat(attempted).containsExactly("id-1");
    }

    private RabbitMqDomainEventSource<Object> sourceOn(Channel channel) {
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null, log);
        return new RabbitMqDomainEventSource<>(feed, channel, "queue", 5, Duration.ofMinutes(1), failureAction, Duration.ofSeconds(1));
    }

    // What the client's consumer callback hands the source
    private void deliver(long deliveryTag) throws Exception {
        if (consumer == null) {
            Field heldWindow = RabbitMqDomainEventSource.class.getDeclaredField("heldWindow");
            heldWindow.setAccessible(true);
            consumer = ((RabbitMqHeldWindow) heldWindow.get(source)).consumer(tag -> {
            });
        }
        Delivery delivery = delivery(deliveryTag);
        consumer.handleDelivery(CONSUMER_TAG, delivery.getEnvelope(), delivery.getProperties(), delivery.getBody());
    }

    private RabbitMqDeliveryWorker worker() throws ReflectiveOperationException {
        Field worker = RabbitMqDomainEventSource.class.getDeclaredField("worker");
        worker.setAccessible(true);
        return (RabbitMqDeliveryWorker) worker.get(source);
    }

    // Calls every shutdown listener the source added to the channel, the way the client does when the channel closes
    private static void channelShutDown(Channel channel, ShutdownSignalException cause) {
        ArgumentCaptor<ShutdownListener> listeners = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel, atLeastOnce()).addShutdownListener(listeners.capture());
        listeners.getAllValues().forEach(listener -> listener.shutdownCompleted(cause));
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            if (!latch.await(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("Timed out waiting for the test to open the latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Delivery delivery(long deliveryTag) {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId("id-" + deliveryTag)
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"),
                RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
    }
}
