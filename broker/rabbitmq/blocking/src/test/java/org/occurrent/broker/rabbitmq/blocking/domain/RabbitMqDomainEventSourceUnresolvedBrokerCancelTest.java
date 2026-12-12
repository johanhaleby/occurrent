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
import com.rabbitmq.client.Envelope;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A broker cancel of the source's consumer may come with the broker putting the consumer's unacknowledged deliveries
 * back on the queue, or from a channel a recovery replaced. Only the poll's own cancel of the tag tells the two apart,
 * and until it has, no delivery of that consumer starts an attempt or is acknowledged. A cancel the channel answers
 * with {@code Unknown consumerTag} drops them, and one it answers normally lets them through. The poll is driven
 * directly against a mocked {@link Channel}, since a broker can't be made to send its cancel at a given step of the
 * poll.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceUnresolvedBrokerCancelTest {

    private static final String CONSUMER_TAG = "consumer-tag-1";
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final Channel channel = mock(Channel.class);
    private final AtomicReference<com.rabbitmq.client.Consumer> registered = new AtomicReference<>();
    private final AtomicInteger registrations = new AtomicInteger();
    // Runs once, from the poll's first isOpen() after it is set, which comes after the poll's checks for a reason to stop
    private final AtomicReference<Runnable> duringThePoll = new AtomicReference<>();
    private volatile Consumer<CloudEvent> handler = cloudEvent -> { };
    private RabbitMqDomainEventSource<Object> source;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void startConsuming() throws Exception {
        doAnswer(invocation -> {
            Runnable step = duringThePoll.getAndSet(null);
            if (step != null) {
                step.run();
            }
            return true;
        }).when(channel).isOpen();
        when(channel.basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))).thenAnswer(invocation -> {
            String tag = "consumer-tag-" + registrations.incrementAndGet();
            com.rabbitmq.client.Consumer consumer = invocation.getArgument(2);
            registered.compareAndSet(null, consumer);
            consumer.handleConsumeOk(tag);
            return tag;
        });
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            handler.accept(invocation.getArgument(0));
            return RoutingOutcome.DELIVERED;
        });
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqDomainEventSourceUnresolvedBrokerCancelTest.class));
        source = new RabbitMqDomainEventSource<>(feed, channel, "queue", 5, Duration.ofSeconds(1), failureAction, Duration.ofSeconds(1));
        poll();
        verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @AfterEach
    void closeSource() {
        source.close();
    }

    /**
     * The head's first attempt runs across the cancel and fails, so the poll queues a retry of it. The delivery behind
     * the head stalls the poll thread the first time the poll reads its tag after the cancel, so a retry the poll lets
     * start before it has cancelled the tag runs while the poll still holds its lock.
     */
    @Test
    void a_broker_cancel_during_the_poll_starts_no_attempt_and_acknowledges_nothing_before_the_poll_has_cancelled_the_tag() throws Exception {
        // Given
        CountDownLatch headAttemptEntered = new CountDownLatch(1);
        CountDownLatch headAttemptMayFail = new CountDownLatch(1);
        CountDownLatch attemptAfterTheCancel = new CountDownLatch(1);
        AtomicBoolean cancelHandled = new AtomicBoolean();
        AtomicInteger headAttempts = new AtomicInteger();
        List<String> attemptedAfterTheCancel = new CopyOnWriteArrayList<>();
        handler = cloudEvent -> {
            if (cancelHandled.get()) {
                attemptedAfterTheCancel.add(cloudEvent.getId());
                attemptAfterTheCancel.countDown();
            }
            if (cloudEvent.getId().equals("head") && headAttempts.incrementAndGet() == 1) {
                headAttemptEntered.countDown();
                awaitQuietly(headAttemptMayFail);
                throw new IllegalStateException("the head fails on its first attempt");
            }
        };
        // What ChannelN throws once the client has handled the broker's cancel
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);
        deliver(new Envelope(1L, false, "exchange", "routingKey"), "head");
        assertThat(headAttemptEntered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the head's first attempt started").isTrue();
        AtomicReference<Thread> pollThread = new AtomicReference<>();
        AtomicBoolean stalled = new AtomicBoolean();
        deliver(new Envelope(2L, false, "exchange", "routingKey") {
            @Override
            public long getDeliveryTag() {
                if (Thread.currentThread() == pollThread.get() && stalled.compareAndSet(false, true)) {
                    headAttemptMayFail.countDown();
                    awaitQuietly(attemptAfterTheCancel);
                }
                return super.getDeliveryTag();
            }
        }, "behind-the-head");
        duringThePoll.set(() -> {
            brokerCancelsOnAnotherThread(CONSUMER_TAG);
            cancelHandled.set(true);
            pollThread.set(Thread.currentThread());
        });

        // When
        poll();
        headAttemptMayFail.countDown();
        poll();

        // Then
        await().atMost(TIMEOUT).until(() -> worker().isIdle());
        assertAll(
                () -> assertThat(cancelHandled).as("the broker cancelled during the poll").isTrue(),
                () -> assertThat(attemptedAfterTheCancel).as("deliveries attempted after the broker cancel").isEmpty(),
                () -> verify(channel, never()).basicAck(anyLong(), anyBoolean())
        );
    }

    @Test
    void a_delivery_whose_handler_ran_across_a_broker_cancel_the_poll_finds_the_channel_no_longer_has_is_not_acknowledged() throws Exception {
        // Given
        CountDownLatch attemptEntered = new CountDownLatch(1);
        CountDownLatch attemptMayFinish = new CountDownLatch(1);
        handler = cloudEvent -> {
            attemptEntered.countDown();
            awaitQuietly(attemptMayFinish);
        };
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);
        deliver(new Envelope(1L, false, "exchange", "routingKey"), "d1");
        assertThat(attemptEntered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the attempt started").isTrue();

        // When
        registered.get().handleCancel(CONSUMER_TAG);
        attemptMayFinish.countDown();
        poll();

        // Then
        await().atMost(TIMEOUT).until(() -> worker().isIdle());
        verify(channel, never()).basicAck(anyLong(), anyBoolean());
    }

    @Test
    void a_delivery_whose_handler_ran_across_a_stale_broker_cancel_is_acknowledged_once() throws Exception {
        // Given
        CountDownLatch attemptEntered = new CountDownLatch(1);
        CountDownLatch attemptMayFinish = new CountDownLatch(1);
        handler = cloudEvent -> {
            attemptEntered.countDown();
            awaitQuietly(attemptMayFinish);
        };
        deliver(new Envelope(1L, false, "exchange", "routingKey"), "d1");
        assertThat(attemptEntered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("the attempt started").isTrue();

        // When
        registered.get().handleCancel(CONSUMER_TAG);
        attemptMayFinish.countDown();
        poll();

        // Then
        await().atMost(TIMEOUT).until(() -> worker().isIdle());
        verify(channel, times(1)).basicAck(1L, false);
    }

    // The client calls handleCancel on its consumer thread, never on the one holding the poll's lock
    private void brokerCancelsOnAnotherThread(String tag) {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread consumerThread = new Thread(() -> {
            try {
                registered.get().handleCancel(tag);
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        consumerThread.start();
        try {
            consumerThread.join(TIMEOUT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        assertThat(consumerThread.isAlive()).as("handleCancel still running").isFalse();
        assertThat(failure.get()).as("handleCancel failure").isNull();
    }

    private void deliver(Envelope envelope, String id) throws IOException {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        registered.get().handleDelivery(CONSUMER_TAG, envelope, properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void poll() throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqDomainEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(source);
    }

    private RabbitMqSourceWorker worker() throws ReflectiveOperationException {
        Field worker = RabbitMqDomainEventSource.class.getDeclaredField("worker");
        worker.setAccessible(true);
        return (RabbitMqSourceWorker) worker.get(source);
    }
}
