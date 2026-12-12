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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.stubbing.Answer;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumeReturnGate;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumerRecovery;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * What the lifecycle poll believes about its consumer after a cancel that threw. A cancel that fails with the
 * connection recovered underneath it throws for a consumer the client no longer has, and a source that kept the tag
 * would think it was still consuming and never register another. A cancel that failed in a way that says nothing about
 * the consumer, or whose reply timed out, stops the source and closes its channel, since the consumer may still be
 * registered, or the client may have forgotten it without the broker putting its deliveries back. A cancel made while a recovery runs could race the recovery's own registrations, so it waits for the
 * recovery to finish. The poll is driven directly against a mocked {@link Channel}, since nothing schedules it on a
 * source built this way. A cancel that fails while the source stops for good is logged at debug when the channel is
 * already closed, since it has no consumer left, and as a warning otherwise.
 */
class RabbitMqDomainEventSourceCancelConsumerTest {

    private static final String CONSUMER_TAG = "consumer-tag-1";

    private final Channel channel = mock(Channel.class);
    // The consumer each tag was registered with, so the mocked channel calls it back the way the client does
    private final Map<String, com.rabbitmq.client.Consumer> consumers = new ConcurrentHashMap<>();
    private final Answer<Void> cancelOk = invocation -> {
        String tag = invocation.getArgument(0);
        consumers.get(tag).handleCancelOk(tag);
        return null;
    };
    private final AtomicBoolean ready = new AtomicBoolean(true);
    private final ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqDomainEventSource.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private RabbitMqDomainEventSource<Object> source;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void startConsuming() throws Exception {
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))).thenAnswer(invocation -> {
            com.rabbitmq.client.Consumer consumer = invocation.getArgument(2);
            consumers.put(CONSUMER_TAG, consumer);
            consumer.handleConsumeOk(CONSUMER_TAG);
            return CONSUMER_TAG;
        });
        doAnswer(cancelOk).when(channel).basicCancel(anyString());
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenAnswer(invocation -> ready.get());
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqDomainEventSourceCancelConsumerTest.class));
        source = new RabbitMqDomainEventSource<>(feed, channel, "queue", 1, Duration.ofSeconds(1), failureAction, Duration.ofSeconds(1));
        poll();
        verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @BeforeEach
    void captureLog() {
        logged.start();
        sourceLog.addAppender(logged);
        sourceLog.setLevel(Level.DEBUG);
    }

    @AfterEach
    void releaseLog() {
        sourceLog.detachAppender(logged);
        sourceLog.setLevel(null);
    }

    @AfterEach
    void closeSource() {
        source.close();
    }

    @Test
    void a_successful_cancel_clears_the_consumer_so_the_next_poll_that_should_consume_registers_another() throws Exception {
        ready.set(false);
        poll();

        ready.set(true);
        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @Test
    void a_cancel_that_fails_with_an_io_exception_clears_the_consumer_so_the_next_poll_that_should_consume_registers_another() throws Exception {
        // The client drops its record of a consumer only on a broker cancel or a completed cancel, so a broker cancel came first
        doAnswer(invocation -> {
            consumers.get(CONSUMER_TAG).handleCancel(CONSUMER_TAG);
            throw new IOException("Unknown consumerTag");
        }).doAnswer(cancelOk).when(channel).basicCancel(CONSUMER_TAG);
        ready.set(false);
        poll();

        ready.set(true);
        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @Test
    void a_cancel_that_fails_with_a_runtime_exception_stops_the_source_and_closes_its_channel_instead_of_cancelling_again() throws Exception {
        // Given
        doThrow(new IllegalStateException("thrown by a TrafficListener")).doAnswer(cancelOk).when(channel).basicCancel(CONSUMER_TAG);
        ready.set(false);

        // When
        poll();
        ready.set(true);
        poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> verify(channel).close(),
                () -> verify(channel).basicCancel(CONSUMER_TAG),
                () -> verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))
        );
    }

    @Test
    void a_consumer_paused_while_a_recovery_runs_is_cancelled_once_the_recovery_has_ended_before_another_is_registered() throws Exception {
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        consumerRecovery().attachTo(connection, channel);
        RecoveryListener recoveryListener = captured(RecoveryListener.class, captor -> verify(connection).addRecoveryListener(captor.capture()));

        recoveryListener.handleRecoveryStarted(connection);
        ready.set(false);
        poll();
        verify(channel, never()).basicCancel(anyString());
        recoveryListener.handleRecovery(connection);
        poll();
        ready.set(true);
        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).basicCancel(CONSUMER_TAG);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @Test
    void a_cancel_whose_reply_timed_out_stops_the_source_and_closes_its_channel_instead_of_cancelling_again() throws Exception {
        // Given
        doThrow(new ChannelContinuationTimeoutException(new TimeoutException("no reply"), channel, 1, null))
                .doAnswer(cancelOk).when(channel).basicCancel(CONSUMER_TAG);
        ready.set(false);

        // When
        poll();
        poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> verify(channel).close(),
                () -> verify(channel).basicCancel(CONSUMER_TAG),
                () -> verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))
        );
    }

    /**
     * The client takes the broker's reply to a cancel after its wait gave up and forgets the consumer, while the broker
     * has not put the consumer's deliveries back. A second cancel of the tag then fails with the client's
     * {@code Unknown consumerTag}, which reads as a broker cancel and drops the held delivery on a channel that stays open.
     */
    @Test
    void a_cancel_whose_reply_the_client_took_after_its_wait_gave_up_stops_the_source_rather_than_dropping_a_held_delivery_on_an_open_channel() throws Exception {
        // Given
        AtomicInteger attempts = new AtomicInteger();
        worker().intake(channel).submit(new com.rabbitmq.client.Delivery(new com.rabbitmq.client.Envelope(1L, false, "exchange", "routingKey"),
                new BasicProperties(), new byte[0]), delivery -> {
            attempts.incrementAndGet();
            return RabbitMqSourceWorker.Settlement.HELD;
        });
        await().atMost(Duration.ofSeconds(5)).until(() -> attempts.get() >= 1);
        doAnswer(invocation -> {
            consumers.get(CONSUMER_TAG).handleCancelOk(CONSUMER_TAG);
            throw new ChannelContinuationTimeoutException(new TimeoutException("no reply"), channel, 1, null);
        }).doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);
        ready.set(false);

        // When
        poll();
        poll();

        // Then
        await().atMost(Duration.ofSeconds(5)).until(() -> !heldDrops().isEmpty() || source.status() == RabbitMqSourceStatus.STOPPED);
        assertAll(
                () -> assertThat(heldDrops()).as("held deliveries dropped with their channel open").isEmpty(),
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> verify(channel).close(),
                () -> verify(channel).basicCancel(CONSUMER_TAG)
        );
    }

    /**
     * The client decodes the tag of a {@code basic.cancel} from the broker's own frame, so it is a separate
     * {@code String} from the one {@code basicConsume} returned. The client also keeps its record of the consumer,
     * which a recovery with topology recovery on would register again, so the next poll cancels it before registering
     * another.
     */
    @Test
    void a_consumer_the_broker_cancelled_is_cancelled_by_the_next_poll_which_then_registers_another() throws Exception {
        ArgumentCaptor<com.rabbitmq.client.Consumer> cancelCallback = ArgumentCaptor.forClass(com.rabbitmq.client.Consumer.class);
        verify(channel).basicConsume(anyString(), anyBoolean(), cancelCallback.capture());
        // The channel no longer has a consumer the broker cancelled
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);

        cancelCallback.getValue().handleCancel(new String(CONSUMER_TAG));
        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
        inOrder.verify(channel).basicCancel(CONSUMER_TAG);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    /**
     * The client can run {@code handleCancel} for the tag {@code basicConsume} returned as soon as the call has
     * returned, before the source holds the tag.
     */
    @Test
    void a_broker_cancel_right_after_basicConsume_returned_is_cancelled_by_the_next_poll_which_then_registers_another() throws Exception {
        // Given
        String cancelledTag = "consumer-tag-2";
        RabbitMqConsumeReturnGate gate = new RabbitMqConsumeReturnGate(consumerRecovery());
        ready.set(false);
        poll();
        ready.set(true);
        doAnswer(invocation -> {
            com.rabbitmq.client.Consumer consumer = invocation.getArgument(2);
            consumers.put(cancelledTag, consumer);
            consumer.handleConsumeOk(cancelledTag);
            gate.beforeReturn();
            return cancelledTag;
        }).doAnswer(invocation -> {
            com.rabbitmq.client.Consumer consumer = invocation.getArgument(2);
            consumer.handleConsumeOk("consumer-tag-3");
            return "consumer-tag-3";
        }).when(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
        // The channel no longer has a consumer the broker cancelled
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(cancelledTag);

        // When
        gate.run(this::poll, () -> consumers.get(cancelledTag).handleCancel(new String(cancelledTag)));
        poll();

        // Then
        assertAll(
                () -> verify(channel).basicCancel(cancelledTag),
                () -> verify(channel, times(3)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class)));
    }

    /**
     * At the default {@code prefetchCount} of one the broker sends nothing further until a held delivery is settled,
     * so a cancel that fails on every poll must not keep the poll from trying the held delivery again.
     */
    @Test
    void a_cancel_that_keeps_failing_still_retries_a_held_delivery() throws Exception {
        doThrow(new IllegalStateException("thrown by a TrafficListener")).when(channel).basicCancel(CONSUMER_TAG);
        when(channel.isOpen()).thenReturn(true);
        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        worker().intake(channel).submit(new com.rabbitmq.client.Delivery(new com.rabbitmq.client.Envelope(1L, false, "exchange", "routingKey"),
                new com.rabbitmq.client.AMQP.BasicProperties(), new byte[0]), delivery -> attempts.incrementAndGet() > 1 ? RabbitMqSourceWorker.Settlement.SETTLED : RabbitMqSourceWorker.Settlement.HELD);
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> attempts.get() == 1);
        ready.set(false);

        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> attempts.get() == 2);
    }

    @Test
    void a_cancel_on_a_permanent_stop_that_fails_because_the_channel_is_already_closed_is_logged_at_debug() throws Exception {
        doThrow(new AlreadyClosedException(new ShutdownSignalException(false, false, null, channel))).when(channel).basicCancel(CONSUMER_TAG);

        source.route(RoutingOutcome.REFUSED, 1L, new BasicProperties(), new byte[0]);

        assertThat(cancelLines()).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
            assertThat(event.getFormattedMessage()).contains("Didn't cancel the consumer", "\"queue\"");
        });
    }

    @Test
    void a_cancel_on_a_permanent_stop_that_fails_with_an_io_exception_is_logged_as_a_warning() throws Exception {
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);

        source.route(RoutingOutcome.REFUSED, 1L, new BasicProperties(), new byte[0]);

        assertThat(cancelLines()).singleElement().satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getFormattedMessage()).contains("Failed to cancel the consumer", "\"queue\"");
        });
    }

    // A copy taken under the appender's own lock, since the worker thread logs the drop
    private List<ILoggingEvent> heldDrops() {
        List<ILoggingEvent> events;
        synchronized (logged) {
            events = List.copyOf(logged.list);
        }
        return events.stream()
                .filter(event -> event.getFormattedMessage().startsWith("Dropped 1 held deliveries"))
                .toList();
    }

    private List<ILoggingEvent> cancelLines() {
        return logged.list.stream()
                .filter(event -> event.getFormattedMessage().contains("cancel the consumer"))
                .toList();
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

    private RabbitMqConsumerRecovery consumerRecovery() throws ReflectiveOperationException {
        Field consumerRecovery = RabbitMqDomainEventSource.class.getDeclaredField("consumerRecovery");
        consumerRecovery.setAccessible(true);
        return (RabbitMqConsumerRecovery) consumerRecovery.get(source);
    }

    private static <T> T captured(Class<T> type, Consumer<ArgumentCaptor<T>> verification) {
        ArgumentCaptor<T> captor = ArgumentCaptor.forClass(type);
        verification.accept(captor);
        return captor.getValue();
    }
}
