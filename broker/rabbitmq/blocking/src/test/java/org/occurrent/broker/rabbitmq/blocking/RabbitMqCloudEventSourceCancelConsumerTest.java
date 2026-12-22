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

package org.occurrent.broker.rabbitmq.blocking;

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFence;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.ConsumerRecoveryListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumerRecovery;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * What the lifecycle poll believes about its consumer after a cancel that threw. A cancel that fails with the
 * connection recovered underneath it throws for a consumer the client no longer has, and a source that kept the tag
 * would think it was still consuming and never register another. A cancel whose reply timed out, or that failed in a
 * way that says nothing about the consumer, may have left it registered, so the next poll cancels again. A cancel
 * made while a recovery runs could miss the consumer the recovery registers again, so it waits for the recovery to
 * finish and cancels that consumer under its new tag. The poll is driven directly
 * against a mocked {@link Channel}, since nothing schedules it on a source built this way. A source that stops for good
 * makes the client forget its consumer and closes the channel, and never cancels it.
 */
class RabbitMqCloudEventSourceCancelConsumerTest {

    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);
    private static final String CONSUMER_TAG = "consumer-tag-1";
    private static final String RECOVERED_CONSUMER_TAG = "consumer-tag-2";
    private static final String REGISTERED_AFTER_THE_RECOVERY_CONSUMER_TAG = "consumer-tag-3";

    private final Channel channel = mock(Channel.class);
    private final AtomicBoolean ready = new AtomicBoolean(true);
    private final RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.withoutShutdownCount();
    private final RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("rabbitmq-cloudevent-source-worker-queue", "queue",
            LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class), fence);
    private final ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqCloudEventSource.class);
    private final ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
    private RabbitMqCloudEventSource source;

    @BeforeEach
    void startConsuming() throws Exception {
        when(channel.basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))).thenReturn(CONSUMER_TAG);
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> { });
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class));
        source = new RabbitMqCloudEventSource(model, channel, "queue", 1, Duration.ofSeconds(1), failureAction, subscriptionId -> ready.get(),
                Duration.ofSeconds(1), RabbitMqInboundMapper.cloudEventHeaders(), RabbitMqSourceListenerCalls.none(), fence, worker);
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
        endConsumer(c -> c.handleCancelOk(CONSUMER_TAG));

        ready.set(true);
        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @Test
    void a_cancel_that_fails_with_an_io_exception_clears_the_consumer_so_the_next_poll_that_should_consume_registers_another() throws Exception {
        doThrow(new IOException("Unknown consumerTag")).doNothing().when(channel).basicCancel(CONSUMER_TAG);
        ready.set(false);
        poll();
        // A consumer the channel no longer knows has already ended through the client's own callback
        channelShutDown();
        endConsumer(c -> c.handleShutdownSignal(CONSUMER_TAG,new ShutdownSignalException(false, false, null, channel)));

        ready.set(true);
        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        verify(channel, times(2)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @Test
    void a_cancel_that_fails_with_a_runtime_exception_is_made_again_by_the_next_poll_and_the_poll_after_registers_another() throws Exception {
        doThrow(new IllegalStateException("thrown by a TrafficListener")).doNothing().when(channel).basicCancel(CONSUMER_TAG);
        ready.set(false);
        poll();

        ready.set(true);
        poll();

        verify(channel, times(1)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
        endConsumer(c -> c.handleCancelOk(CONSUMER_TAG));

        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel, times(2)).basicCancel(CONSUMER_TAG);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @Test
    void a_consumer_paused_while_a_recovery_runs_is_cancelled_under_the_tag_the_recovery_registered_it_with_before_another_is_registered() throws Exception {
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        consumerRecovery().attachTo(connection, channel);
        RecoveryListener recoveryListener = captured(RecoveryListener.class, captor -> verify(connection).addRecoveryListener(captor.capture()));
        ConsumerRecoveryListener consumerListener = captured(ConsumerRecoveryListener.class, captor -> verify(connection).addConsumerRecoveryListener(captor.capture()));
        // The recovered channel has no consumer under the old tag until topology recovery registers it again
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);

        recoveryListener.handleRecoveryStarted(connection);
        ready.set(false);
        poll();
        // The lost channel ended the consumer under its old tag, and topology recovery registers the same consumer again
        channelShutDown();
        endConsumer(c -> c.handleShutdownSignal(CONSUMER_TAG,new ShutdownSignalException(false, false, null, channel)));
        consumerListener.consumerRecovered(CONSUMER_TAG, RECOVERED_CONSUMER_TAG);
        consumerOf(0).handleConsumeOk(RECOVERED_CONSUMER_TAG);
        recoveryListener.handleRecovery(connection);
        poll();
        endConsumer(c -> c.handleCancelOk(RECOVERED_CONSUMER_TAG));
        ready.set(true);
        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).basicCancel(RECOVERED_CONSUMER_TAG);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @Test
    void a_cancel_whose_reply_timed_out_keeps_the_consumer_so_the_next_poll_cancels_it_again_instead_of_registering_another() throws Exception {
        doThrow(new ChannelContinuationTimeoutException(new TimeoutException("no reply"), channel, 1, null))
                .doNothing().when(channel).basicCancel(CONSUMER_TAG);
        ready.set(false);
        poll();

        poll();

        verify(channel, times(2)).basicCancel(CONSUMER_TAG);
        verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    /**
     * The client decodes the tag of a {@code basic.cancel} from the broker's own frame, so it is a separate
     * {@code String} from the one {@code basicConsume} returned. The client also keeps its record of the consumer,
     * which a recovery with topology recovery on would register again, so the next poll cancels it before registering
     * another.
     */
    @Test
    void a_consumer_the_broker_cancelled_is_cancelled_by_the_next_poll_and_the_poll_after_registers_another() throws Exception {
        ArgumentCaptor<com.rabbitmq.client.Consumer> consumer = ArgumentCaptor.forClass(com.rabbitmq.client.Consumer.class);
        verify(channel).basicConsume(anyString(), anyBoolean(), consumer.capture());
        // The channel no longer has a consumer the broker cancelled
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);

        consumer.getValue().handleCancel(new String(CONSUMER_TAG));
        await().atMost(FIVE_SECONDS).until(worker::isIdle);
        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        verify(channel, times(1)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));

        poll();

        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
        inOrder.verify(channel).basicCancel(CONSUMER_TAG);
        inOrder.verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    /**
     * At the default {@code prefetchCount} of one the broker sends nothing further until a failed delivery is
     * answered, so a cancel that fails on every poll must not keep the release from running.
     */
    @Test
    void a_cancel_that_keeps_failing_still_returns_a_failed_delivery() throws Exception {
        doThrow(new IllegalStateException("thrown by a TrafficListener")).when(channel).basicCancel(CONSUMER_TAG);
        source.route(RoutingOutcome.NOT_DELIVERABLE, 1L, new BasicProperties(), new byte[0]);
        ready.set(false);

        poll();

        verify(channel).basicCancel(CONSUMER_TAG);
        verify(channel).basicNack(1L, false, true);
    }

    @Test
    void a_permanent_stop_forgets_the_consumer_of_a_consuming_source_and_then_closes_the_channel_without_cancelling_it() throws Exception {
        AutorecoveringChannel recording = mock(AutorecoveringChannel.class);
        when(recording.basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))).thenReturn(CONSUMER_TAG);
        RabbitMqDeliveryFence recordingFence = RabbitMqDeliveryFence.withoutShutdownCount();
        RabbitMqDeliveryWorker recordingWorker = new RabbitMqDeliveryWorker("rabbitmq-cloudevent-source-worker-queue-recording", "queue",
                LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class), recordingFence);
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> { });
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(recording, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class));
        RabbitMqCloudEventSource recordingSource = new RabbitMqCloudEventSource(model, recording, "queue", 1, Duration.ofSeconds(1), failureAction,
                subscriptionId -> true, Duration.ofSeconds(1), RabbitMqInboundMapper.cloudEventHeaders(), RabbitMqSourceListenerCalls.none(),
                recordingFence, recordingWorker);
        try {
            Method reconcileConsumption = RabbitMqCloudEventSource.class.getDeclaredMethod("reconcileConsumption");
            reconcileConsumption.setAccessible(true);
            reconcileConsumption.invoke(recordingSource);
            verify(recording).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));

            recordingSource.route(RoutingOutcome.REFUSED, 1L, new BasicProperties(), new byte[0]);

            InOrder inOrder = inOrder(recording);
            inOrder.verify(recording).deleteRecordedConsumer(CONSUMER_TAG);
            inOrder.verify(recording).close();
            verify(recording, never()).basicCancel(anyString());
            assertThat(cancelLines()).isEmpty();
        } finally {
            recordingSource.close();
        }
    }

    /**
     * The client installs the consumer and dispatches {@code ConsumeOk} before {@code basicConsume} returns, so a
     * reply that is processed but then fails to reach the caller leaves a consumer the source has no tag for.
     */
    @Test
    void a_consumer_whose_basic_consume_result_was_lost_to_the_source_is_cancelled_by_the_poll() throws Exception {
        Channel lostReply = mock(Channel.class);
        Map<String, com.rabbitmq.client.Consumer> installed = new ConcurrentHashMap<>();
        AtomicInteger consumes = new AtomicInteger();
        when(lostReply.basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))).thenAnswer(invocation -> {
            com.rabbitmq.client.Consumer consumer = invocation.getArgument(2);
            if (consumes.incrementAndGet() == 1) {
                installed.put("A", consumer);
                consumer.handleConsumeOk("A");
                throw new IOException("reply lost");
            }
            installed.put("B", consumer);
            consumer.handleConsumeOk("B");
            return "B";
        });
        doAnswer(invocation -> {
            String tag = invocation.getArgument(0);
            com.rabbitmq.client.Consumer consumer = installed.remove(tag);
            if (consumer == null) {
                throw new IOException("Unknown consumerTag");
            }
            consumer.handleCancelOk(tag);
            return null;
        }).when(lostReply).basicCancel(anyString());
        RabbitMqDeliveryFence lostReplyFence = RabbitMqDeliveryFence.withoutShutdownCount();
        RabbitMqDeliveryWorker lostReplyWorker = new RabbitMqDeliveryWorker("rabbitmq-cloudevent-source-worker-queue-lost-reply", "queue",
                LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class), lostReplyFence);
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> { });
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(lostReply, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class));
        RabbitMqCloudEventSource lostReplySource = new RabbitMqCloudEventSource(model, lostReply, "queue", 1, Duration.ofSeconds(1), failureAction,
                subscriptionId -> true, Duration.ofSeconds(1), RabbitMqInboundMapper.cloudEventHeaders(), RabbitMqSourceListenerCalls.none(),
                lostReplyFence, lostReplyWorker);
        try {
            Method reconcileConsumption = RabbitMqCloudEventSource.class.getDeclaredMethod("reconcileConsumption");
            reconcileConsumption.setAccessible(true);
            for (int i = 0; i < 4; i++) {
                try {
                    reconcileConsumption.invoke(lostReplySource);
                } catch (java.lang.reflect.InvocationTargetException pollFailure) {
                    // How the poll treats the lost reply is not what this test asserts
                }
                await().atMost(FIVE_SECONDS).until(lostReplyWorker::isIdle);
            }

            verify(lostReply).basicCancel("A");
        } finally {
            lostReplySource.close();
        }
    }

    /**
     * A recovery that started under a registration in flight could swap the channel under the call, so the new tag
     * ended up on the recovered channel, and topology recovery would register it a second time and have the broker close
     * the connection. The recovery does not wait for the registration, since the call can wait for a reply that never
     * comes. The tag the registration returns is retired instead, the next poll cancels it, and the source registers
     * one consumer on the recovered channel.
     */
    @Test
    void a_recovery_that_starts_while_the_poll_registers_the_consumer_does_not_wait_for_it_and_the_source_ends_with_one_consumer_on_the_recovered_channel() throws Exception {
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        Channel recoverableChannel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
        RabbitMqDeliveryFence registeringFence = RabbitMqDeliveryFence.withoutShutdownCount();
        RabbitMqDeliveryWorker registeringWorker = new RabbitMqDeliveryWorker("rabbitmq-cloudevent-source-worker-queue-registering", "queue",
                LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class), registeringFence);
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> { });
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(recoverableChannel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqCloudEventSourceCancelConsumerTest.class));
        RabbitMqCloudEventSource registeringSource = new RabbitMqCloudEventSource(model, recoverableChannel, "queue", 1, Duration.ofSeconds(1), failureAction,
                subscriptionId -> true, Duration.ofSeconds(1), RabbitMqInboundMapper.cloudEventHeaders(), RabbitMqSourceListenerCalls.none(),
                registeringFence, registeringWorker);
        try {
            consumerRecoveryOf(registeringSource).attachTo(connection, recoverableChannel);
            RecoveryListener recoveryListener = captured(RecoveryListener.class, captor -> verify(connection).addRecoveryListener(captor.capture()));
            ConsumerRecoveryListener consumerListener = captured(ConsumerRecoveryListener.class, captor -> verify(connection).addConsumerRecoveryListener(captor.capture()));
            AtomicReference<Boolean> recoveryStartCompletedDuringRegistration = new AtomicReference<>();
            AtomicReference<com.rabbitmq.client.Consumer> registeredConsumer = new AtomicReference<>();
            AtomicInteger registrations = new AtomicInteger();
            when(recoverableChannel.basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))).thenAnswer(invocation -> {
                registeredConsumer.set(invocation.getArgument(2));
                if (registrations.incrementAndGet() > 1) {
                    return REGISTERED_AFTER_THE_RECOVERY_CONSUMER_TAG;
                }
                Thread thread = new Thread(() -> recoveryListener.handleRecoveryStarted(connection));
                thread.start();
                thread.join(FIVE_SECONDS.toMillis());
                recoveryStartCompletedDuringRegistration.set(!thread.isAlive());
                return CONSUMER_TAG;
            });

            poll(registeringSource);
            // The lost channel ends the consumer under its old tag, and topology recovery registers the same consumer again
            ShutdownListener shutdownListener = captured(ShutdownListener.class, captor -> verify(recoverableChannel).addShutdownListener(captor.capture()));
            shutdownListener.shutdownCompleted(new ShutdownSignalException(true, false, null, mock(Connection.class)));
            registeredConsumer.get().handleShutdownSignal(CONSUMER_TAG, new ShutdownSignalException(false, false, null, recoverableChannel));
            consumerListener.consumerRecovered(CONSUMER_TAG, RECOVERED_CONSUMER_TAG);
            registeredConsumer.get().handleConsumeOk(RECOVERED_CONSUMER_TAG);
            recoveryListener.handleRecovery(connection);
            await().atMost(FIVE_SECONDS).until(registeringWorker::isIdle);
            // This poll cancels the retired consumer, and registers none since a delivery sent to it can still arrive
            poll(registeringSource);
            registeredConsumer.get().handleCancelOk(RECOVERED_CONSUMER_TAG);
            await().atMost(FIVE_SECONDS).until(registeringWorker::isIdle);
            poll(registeringSource);

            assertThat(recoveryStartCompletedDuringRegistration.get()).isTrue();
            verify(recoverableChannel, times(2)).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
            verify(recoverableChannel).basicCancel(RECOVERED_CONSUMER_TAG);
            verify(recoverableChannel, never()).basicCancel(CONSUMER_TAG);
            verify(recoverableChannel, never()).basicCancel(REGISTERED_AFTER_THE_RECOVERY_CONSUMER_TAG);
        } finally {
            registeringSource.close();
        }
    }

    private static void poll(RabbitMqCloudEventSource polled) throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqCloudEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(polled);
    }

    private static RabbitMqConsumerRecovery consumerRecoveryOf(RabbitMqCloudEventSource of) throws ReflectiveOperationException {
        Field consumerRecovery = RabbitMqCloudEventSource.class.getDeclaredField("consumerRecovery");
        consumerRecovery.setAccessible(true);
        return (RabbitMqConsumerRecovery) consumerRecovery.get(of);
    }

    private List<ILoggingEvent> cancelLines() {
        return logged.list.stream()
                .filter(event -> event.getFormattedMessage().contains("cancel the consumer"))
                .toList();
    }

    private com.rabbitmq.client.Consumer consumerOf(int registration) throws Exception {
        ArgumentCaptor<com.rabbitmq.client.Consumer> consumers = ArgumentCaptor.forClass(com.rabbitmq.client.Consumer.class);
        verify(channel, atLeastOnce()).basicConsume(anyString(), anyBoolean(), consumers.capture());
        return consumers.getAllValues().get(registration);
    }

    private void endConsumer(Consumer<com.rabbitmq.client.Consumer> ending) throws Exception {
        ending.accept(consumerOf(0));
        await().atMost(FIVE_SECONDS).until(worker::isIdle);
    }

    // The client calls the shutdown listeners of the channel, which count one more generation of it
    private void channelShutDown() {
        ShutdownListener listener = captured(ShutdownListener.class, captor -> verify(channel).addShutdownListener(captor.capture()));
        listener.shutdownCompleted(new ShutdownSignalException(true, false, null, mock(Connection.class)));
    }

    private void poll() throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqCloudEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(source);
    }

    private RabbitMqConsumerRecovery consumerRecovery() throws ReflectiveOperationException {
        Field consumerRecovery = RabbitMqCloudEventSource.class.getDeclaredField("consumerRecovery");
        consumerRecovery.setAccessible(true);
        return (RabbitMqConsumerRecovery) consumerRecovery.get(source);
    }

    private static <T> T captured(Class<T> type, Consumer<ArgumentCaptor<T>> verification) {
        ArgumentCaptor<T> captor = ArgumentCaptor.forClass(type);
        verification.accept(captor);
        return captor.getValue();
    }
}
