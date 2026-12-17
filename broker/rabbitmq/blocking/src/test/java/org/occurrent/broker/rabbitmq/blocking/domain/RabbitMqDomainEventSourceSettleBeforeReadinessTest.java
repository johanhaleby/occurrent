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
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.invocation.Invocation;
import org.mockito.invocation.InvocationOnMock;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInboundMapper;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFence;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The lifecycle poll returns every delivery the source holds unacknowledged before it reads the feed, so a feed that
 * keeps throwing can't leave one unanswered until the broker's {@code consumer_timeout} closes the channel. Before it
 * starts a consumer it reads whether the worker is idle and then releases again, a poll that cancelled a consumer
 * starts none, and a release that stops the source ends the poll before anything else reaches the channel. The poll is
 * driven directly against a mocked {@link Channel}, since nothing schedules it on a source built this way.
 */
class RabbitMqDomainEventSourceSettleBeforeReadinessTest {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqDomainEventSourceSettleBeforeReadinessTest.class);
    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);
    private static final String CONSUMER_TAG = "consumer-tag-1";

    private final Channel channel = mock(Channel.class);
    @SuppressWarnings("unchecked")
    private final DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
    private final AtomicBoolean registered = new AtomicBoolean(true);
    private final RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null, log);
    private final RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.withoutShutdownCount();
    private final RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("rabbitmq-domainevent-source-worker-queue", "queue", log, fence);
    private final AtomicBoolean brokerRedelivers = new AtomicBoolean();
    private RabbitMqDomainEventSource<Object> source;

    @BeforeEach
    void registerAProjection() {
        when(feed.hasProjection()).thenAnswer(invocation -> registered.get());
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
    }

    @AfterEach
    void closeSource() {
        brokerRedelivers.set(false);
        if (source != null) {
            source.close();
        }
    }

    @Test
    void a_delivery_held_after_its_handler_failed_is_returned_by_the_next_poll_while_the_feed_keeps_throwing() throws Exception {
        when(feed.acceptOrDeferCloudEvent(any())).thenThrow(new IllegalStateException("handler failed"));
        when(feed.isReadyForLiveDelivery()).thenThrow(new IllegalStateException("feed failed"));
        source = sourceWith(worker);
        deliver(1L);
        await().atMost(FIVE_SECONDS).until(worker::isIdle);

        poll();

        verify(channel).basicNack(1L, false, true);
        verify(feed).isReadyForLiveDelivery();
    }

    @Test
    void a_deferred_delivery_is_returned_by_the_next_poll_while_the_feed_keeps_throwing() throws Exception {
        when(feed.isReadyForLiveDelivery()).thenThrow(new IllegalStateException("feed failed"));
        source = sourceWith(worker);
        source.route(RoutingOutcome.DEFERRED, 1L, new BasicProperties(), new byte[0]);

        poll();

        verify(channel).basicNack(1L, false, true);
        verify(feed).isReadyForLiveDelivery();
    }

    @Test
    void a_delivery_held_while_the_poll_reads_the_feed_is_returned_before_a_consumer_starts() throws Exception {
        CountDownLatch handlerMayFinish = new CountDownLatch(1);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            awaitOrFail(handlerMayFinish);
            return RoutingOutcome.DEFERRED;
        });
        when(feed.isReadyForLiveDelivery()).thenAnswer(invocation -> {
            handlerMayFinish.countDown();
            await().atMost(FIVE_SECONDS).until(worker::isIdle);
            return true;
        });
        source = sourceWith(worker);
        deliver(1L);

        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).basicNack(1L, false, true);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));
    }

    /**
     * The worker stops counting a delivery in its task's {@code finally}, after the feed has deferred it and the
     * source has held it. The spied read lets the handler finish and waits for that {@code finally} by waiting for the
     * real read to answer true.
     */
    @Test
    void a_delivery_held_while_the_poll_reads_whether_the_worker_is_idle_is_returned_before_a_consumer_starts() throws Exception {
        CountDownLatch handlerMayFinish = new CountDownLatch(1);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            awaitOrFail(handlerMayFinish);
            return RoutingOutcome.DEFERRED;
        });
        RabbitMqDeliveryWorker spiedWorker = spy(worker);
        doAnswer(invocation -> {
            handlerMayFinish.countDown();
            await().atMost(FIVE_SECONDS).until(() -> realIsIdle(invocation));
            return invocation.callRealMethod();
        }).when(spiedWorker).isIdle();
        source = sourceWith(spiedWorker);
        deliver(1L);

        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).basicNack(1L, false, true);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));
    }

    /**
     * A delivery sent to the cancelled consumer can still reach the worker after {@code basicCancel} returns. The
     * unregistered projection makes the first cancel, whose reply times out, and registering it again makes the
     * consume condition hold in the poll that cancels again.
     */
    @Test
    void a_poll_that_cancelled_a_consumer_starts_none_and_the_next_poll_does() throws Exception {
        when(channel.basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class))).thenReturn(CONSUMER_TAG);
        doThrow(new ChannelContinuationTimeoutException(new TimeoutException("no reply"), channel, 1, null))
                .doNothing().when(channel).basicCancel(CONSUMER_TAG);
        source = sourceWith(worker);
        poll();
        registered.set(false);
        poll();
        registered.set(true);

        poll();

        verify(channel, times(2)).basicCancel(CONSUMER_TAG);
        verify(channel, times(1)).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));

        poll();

        verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));
    }

    /**
     * The failed release stops the source from inside the poll's own lock section. Nothing the rest of the poll would
     * do may follow the close of the channel the stop makes, and the feed is not read for a source that has stopped.
     */
    @Test
    void a_first_release_whose_nack_fails_with_a_channel_error_ends_the_poll_at_the_stop() throws Exception {
        doThrow(channelError()).when(channel).basicNack(anyLong(), anyBoolean(), anyBoolean());
        source = sourceWith(worker);
        source.route(RoutingOutcome.DEFERRED, 1L, new BasicProperties(), new byte[0]);

        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel, atLeastOnce()).basicNack(1L, false, true);
        inOrder.verify(channel).close();
        assertThat(channelCallsAfterClose()).isEmpty();
        verify(channel, never()).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));
        verify(channel, never()).basicCancel(anyString());
        verify(feed, never()).isReadyForLiveDelivery();
    }

    @Test
    void a_second_release_whose_nack_fails_with_a_channel_error_ends_the_poll_before_a_consumer_starts() throws Exception {
        CountDownLatch handlerMayFinish = new CountDownLatch(1);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            awaitOrFail(handlerMayFinish);
            return RoutingOutcome.DEFERRED;
        });
        when(feed.isReadyForLiveDelivery()).thenAnswer(invocation -> {
            handlerMayFinish.countDown();
            await().atMost(FIVE_SECONDS).until(worker::isIdle);
            return true;
        });
        doThrow(channelError()).when(channel).basicNack(eq(2L), anyBoolean(), anyBoolean());
        source = sourceWith(worker);
        source.route(RoutingOutcome.DEFERRED, 1L, new BasicProperties(), new byte[0]);
        deliver(2L);

        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).basicNack(1L, false, true);
        inOrder.verify(channel, atLeastOnce()).basicNack(2L, false, true);
        inOrder.verify(channel).close();
        assertThat(channelCallsAfterClose()).isEmpty();
        verify(channel, never()).basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class));
        verify(channel, never()).basicCancel(anyString());
    }

    /**
     * The consumer is still live while its cancel keeps failing, so the feed gets the returned delivery back under a
     * new tag and defers it again. That delivery waits for the next poll, which releases it once.
     */
    @Test
    void a_delivery_that_comes_back_while_the_cancel_keeps_failing_is_not_returned_again_in_the_same_poll() throws Exception {
        when(channel.basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class))).thenReturn(CONSUMER_TAG);
        source = sourceWith(worker);
        poll();
        doThrow(new IllegalStateException("thrown by a TrafficListener")).when(channel).basicCancel(CONSUMER_TAG);
        doAnswer(invocation -> {
            source.route(RoutingOutcome.DEFERRED, 2L, new BasicProperties(), new byte[0]);
            return null;
        }).when(channel).basicNack(1L, false, true);
        source.route(RoutingOutcome.DEFERRED, 1L, new BasicProperties(), new byte[0]);
        registered.set(false);

        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        verify(channel).basicNack(1L, false, true);
        verify(channel, never()).basicNack(eq(2L), anyBoolean(), anyBoolean());

        poll();

        verify(channel).basicNack(2L, false, true);
    }

    /**
     * The mocked broker sends the delivery straight back on the live consumer the moment it is nacked, and the feed
     * defers it again, so the source is holding it again before the nack returns.
     */
    @Test
    void a_delivery_that_comes_straight_back_to_a_live_consumer_is_returned_once_per_poll() throws Exception {
        when(feed.acceptOrDeferCloudEvent(any())).thenReturn(RoutingOutcome.DEFERRED);
        AtomicReference<DeliverCallback> consumer = new AtomicReference<>();
        when(channel.basicConsume(anyString(), anyBoolean(), any(DeliverCallback.class), any(CancelCallback.class))).thenAnswer(invocation -> {
            consumer.set(invocation.getArgument(2));
            return CONSUMER_TAG;
        });
        AtomicLong lastTag = new AtomicLong(1);
        doAnswer(invocation -> {
            if (brokerRedelivers.get()) {
                consumer.get().handle(CONSUMER_TAG, delivery(lastTag.incrementAndGet()));
                await().atMost(FIVE_SECONDS).until(worker::isIdle);
            }
            return null;
        }).when(channel).basicNack(anyLong(), anyBoolean(), anyBoolean());
        source = sourceWith(worker);
        poll();
        brokerRedelivers.set(true);
        consumer.get().handle(CONSUMER_TAG, delivery(lastTag.get()));
        await().atMost(FIVE_SECONDS).until(worker::isIdle);

        poll();

        brokerRedelivers.set(false);
        verify(channel, times(1)).basicNack(anyLong(), anyBoolean(), anyBoolean());
    }

    private RabbitMqDomainEventSource<Object> sourceWith(RabbitMqDeliveryWorker worker) {
        return new RabbitMqDomainEventSource<>(feed, channel, "queue", 1, Duration.ofSeconds(1), failureAction, Duration.ofSeconds(1),
                RabbitMqInboundMapper.cloudEventHeaders(), RabbitMqSourceListenerCalls.none(), fence, worker);
    }

    private void poll() throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqDomainEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(source);
    }

    // What the consumer callback of a consumer since cancelled hands the source
    private void deliver(long deliveryTag) throws ReflectiveOperationException {
        Method submitDelivery = RabbitMqDomainEventSource.class.getDeclaredMethod("submitDelivery", String.class, Delivery.class);
        submitDelivery.setAccessible(true);
        submitDelivery.invoke(source, CONSUMER_TAG, delivery(deliveryTag));
    }

    private ShutdownSignalException channelError() {
        return new ShutdownSignalException(false, false, null, channel);
    }

    private List<String> channelCallsAfterClose() {
        List<String> after = new ArrayList<>();
        boolean closed = false;
        for (Invocation invocation : mockingDetails(channel).getInvocations()) {
            if (closed) {
                after.add(invocation.getMethod().getName());
            } else if (invocation.getMethod().getName().equals("close") && invocation.getArguments().length == 0) {
                closed = true;
            }
        }
        return after;
    }

    private static boolean realIsIdle(InvocationOnMock invocation) {
        try {
            return (Boolean) invocation.callRealMethod();
        } catch (Throwable e) {
            throw new IllegalStateException(e);
        }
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
