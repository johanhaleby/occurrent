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
import com.rabbitmq.client.Envelope;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RabbitMqDomainEventSourceLocalRetryTest {
    private static final String TAG = "consumer-1";
    private final Channel channel = mock(Channel.class);
    private final AtomicInteger handled = new AtomicInteger();
    private final AtomicInteger failures = new AtomicInteger();
    private final CountDownLatch handlerEntered = new CountDownLatch(1);
    private final CountDownLatch allowHandlerToFinish = new CountDownLatch(1);
    private final Set<String> cancelledByBroker = ConcurrentHashMap.newKeySet();
    private Consumer consumer;
    private RabbitMqDomainEventSource<Object> source;
    private boolean cancelInsideFirstRegistration;

    @BeforeEach
    void createSource() throws Exception {
        when(channel.isOpen()).thenReturn(true);
        // ChannelN removes a consumer on the broker's cancel, so cancelling its tag again fails
        doAnswer(call -> {
            if (cancelledByBroker.contains(call.<String>getArgument(0))) {
                throw new IOException("Unknown consumerTag");
            }
            return null;
        }).when(channel).basicCancel(anyString());
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class)))
                .thenAnswer(call -> register(call.getArgument(2)));
        var failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(getClass()));
        @SuppressWarnings("unchecked")
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(call -> {
            handle(call.<io.cloudevents.CloudEvent>getArgument(0).getId());
            return RoutingOutcome.DELIVERED;
        });
        source = new RabbitMqDomainEventSource<>(feed, channel, "queue", 1001, Duration.ofSeconds(1),
                failureAction, Duration.ofSeconds(1));
    }

    private String register(Consumer registered) throws Exception {
        boolean first = consumer == null;
        consumer = registered;
        String tag = first ? TAG : "consumer-2";
        // The client dispatches ConsumeOk before basicConsume returns, and a cancel can only follow it
        consumer.handleConsumeOk(tag);
        if (first && cancelInsideFirstRegistration) {
            brokerCancels(TAG);
        }
        return tag;
    }

    private void brokerCancels(String tag) throws IOException {
        cancelledByBroker.add(tag);
        consumer.handleCancel(tag);
    }

    @AfterEach
    void closeSource() {
        allowHandlerToFinish.countDown();
        source.close();
    }

    @Test
    void a_cancel_during_registration_retires_the_tag_and_the_poll_registers_again_on_the_same_channel() throws Exception {
        cancelInsideFirstRegistration = true;
        poll();
        poll();

        verify(channel).basicCancel(TAG);
        verify(channel, times(1)).basicConsume(anyString(), anyBoolean(), any(Consumer.class));

        // The next poll registers nothing until the worker has run the cancelled consumer's end
        await().atMost(5, TimeUnit.SECONDS).until(worker()::isIdle);
        poll();

        verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(Consumer.class));
        verify(channel, never()).close();
    }

    @Test
    void the_broker_cancel_returns_the_failed_delivery_and_those_behind_it_in_tag_order_unhandled() throws Exception {
        poll();
        deliver("fails", 1);
        for (int tag = 2; tag <= 1001; tag++) {
            deliver("ok-" + tag, tag);
        }
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(failures.get()).isPositive());
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        assertThat(handled.get()).isZero();

        brokerCancels(TAG);
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            poll();
            verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(Consumer.class));
        });

        InOrder inOrder = inOrder(channel);
        for (long tag = 1; tag <= 1001; tag++) {
            inOrder.verify(channel).basicNack(tag, false, true);
        }
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
        assertThat(handled.get()).isZero();
        verify(channel, never()).close();
    }

    @Test
    void a_cancel_does_not_withhold_acks_for_an_in_flight_handler_or_a_late_callback() throws Exception {
        poll();
        deliver("in-flight", 1);
        assertThat(handlerEntered.await(5, TimeUnit.SECONDS)).isTrue();

        brokerCancels(TAG);
        deliver("late", 2);
        allowHandlerToFinish.countDown();

        verify(channel, timeout(5000)).basicAck(1L, false);
        verify(channel, timeout(5000)).basicAck(2L, false);
        poll();
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(channel).basicCancel(TAG);
    }

    private void handle(String id) {
        if (id.equals("fails")) {
            failures.incrementAndGet();
            throw new IllegalStateException("handler failed");
        }
        if (id.equals("in-flight")) {
            handlerEntered.countDown();
            try {
                assertThat(allowHandlerToFinish.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        }
        handled.incrementAndGet();
    }

    private void deliver(String id, long tag) throws Exception {
        var event = CloudEventBuilder.v1().withId(id).withType("test").withSource(URI.create("urn:test")).build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(event, java.util.Map.of());
        consumer.handleDelivery(TAG, new Envelope(tag, false, "", ""), properties, RabbitMqCloudEventMapper.toBody(event));
    }

    private RabbitMqDeliveryWorker worker() throws ReflectiveOperationException {
        Field field = source.getClass().getDeclaredField("worker");
        field.setAccessible(true);
        return (RabbitMqDeliveryWorker) field.get(source);
    }

    private void poll() throws ReflectiveOperationException {
        Method method = source.getClass().getDeclaredMethod("reconcileConsumption");
        method.setAccessible(true);
        method.invoke(source);
    }
}
