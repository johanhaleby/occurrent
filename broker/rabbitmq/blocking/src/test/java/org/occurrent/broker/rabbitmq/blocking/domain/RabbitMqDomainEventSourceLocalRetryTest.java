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
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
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
    private DeliverCallback deliver;
    private CancelCallback cancel;
    private RabbitMqDomainEventSource<Object> source;
    private boolean cancelInsideFirstRegistration;

    @BeforeEach
    void createSource() throws Exception {
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class)))
                .thenAnswer(call -> register(call.getArgument(2), call.getArgument(3)));
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(call -> {
            Consumer consumer = call.getArgument(2);
            return register((tag, delivery) -> consumer.handleDelivery(tag, delivery.getEnvelope(),
                    delivery.getProperties(), delivery.getBody()), consumer::handleCancel);
        });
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

    private String register(DeliverCallback callback, CancelCallback cancellation) throws Exception {
        boolean first = deliver == null;
        deliver = callback;
        cancel = cancellation;
        if (first && cancelInsideFirstRegistration) {
            cancel.handle(TAG);
        }
        return first ? TAG : "consumer-2";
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
        verify(channel, times(1)).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));

        poll();

        verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));
        verify(channel, never()).close();
    }

    @Test
    void the_broker_cancel_returns_only_failed_work_while_healthy_deliveries_are_acknowledged() throws Exception {
        poll();
        deliver("fails", 1);
        for (int tag = 2; tag <= 1001; tag++) {
            deliver("ok-" + tag, tag);
        }
        verify(channel, timeout(5000)).basicAck(1001L, false);
        assertThat(handled.get()).isEqualTo(1000);
        assertThat(failures.get()).isOne();
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());

        cancel.handle(TAG);
        poll();

        verify(channel).basicNack(1L, false, true);
        verify(channel, never()).close();
    }

    @Test
    void a_cancel_does_not_withhold_acks_for_an_in_flight_handler_or_a_late_callback() throws Exception {
        poll();
        deliver("in-flight", 1);
        assertThat(handlerEntered.await(5, TimeUnit.SECONDS)).isTrue();

        cancel.handle(TAG);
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
        deliver.handle(TAG, new Delivery(new Envelope(tag, false, "", ""), properties, RabbitMqCloudEventMapper.toBody(event)));
    }

    private void poll() throws ReflectiveOperationException {
        Method method = source.getClass().getDeclaredMethod("reconcileConsumption");
        method.setAccessible(true);
        method.invoke(source);
    }
}
