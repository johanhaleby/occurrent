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
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.ConsumerRecoveryListener;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumerRecovery;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A connection recovery with topology recovery on that ends without the client reporting the source's consumer
 * registered again stops the source and closes its channel, with no second consumer registered. One the client
 * reported registered again keeps the source consuming. The poll is driven directly against a mocked {@link Channel},
 * since nothing schedules it on a source built this way.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceUnconfirmedReplayTest {

    private static final String CONSUMER_TAG = "consumer-tag-1";

    private final AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
    private final AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
    private RabbitMqDomainEventSource<Object> source;
    private RecoveryListener recoveryListener;
    private ConsumerRecoveryListener consumerRecoveryListener;
    private final AtomicReference<com.rabbitmq.client.Consumer> registered = new AtomicReference<>();

    @BeforeEach
    void startConsuming() throws Exception {
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))).thenAnswer(invocation -> {
            com.rabbitmq.client.Consumer consumer = invocation.getArgument(2);
            registered.set(consumer);
            consumer.handleConsumeOk(CONSUMER_TAG);
            return CONSUMER_TAG;
        });
        startSource();
        poll();
        verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
    }

    @SuppressWarnings("unchecked")
    private void startSource() throws Exception {
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqDomainEventSourceUnconfirmedReplayTest.class));
        source = new RabbitMqDomainEventSource<>(feed, channel, "queue", 1, Duration.ofSeconds(1), failureAction, Duration.ofSeconds(1));
        consumerRecovery().attachTo(connection, channel);
        ArgumentCaptor<RecoveryListener> recoveryListenerCaptor = ArgumentCaptor.forClass(RecoveryListener.class);
        verify(connection).addRecoveryListener(recoveryListenerCaptor.capture());
        recoveryListener = recoveryListenerCaptor.getValue();
        ArgumentCaptor<ConsumerRecoveryListener> consumerRecoveryListenerCaptor = ArgumentCaptor.forClass(ConsumerRecoveryListener.class);
        verify(connection).addConsumerRecoveryListener(consumerRecoveryListenerCaptor.capture());
        consumerRecoveryListener = consumerRecoveryListenerCaptor.getValue();
    }

    @AfterEach
    void closeSource() {
        source.close();
    }

    @Test
    void a_recovery_whose_topology_recovery_did_not_report_the_consumer_registered_again_stops_the_source_without_registering_another() throws Exception {
        // Given
        when(connection.getRecordedConsumers()).thenReturn(recordedConsumers());
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        // When
        poll();
        poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> verify(channel).close(),
                () -> verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))
        );
    }

    @Test
    void a_recovery_whose_topology_recovery_reported_the_consumer_registered_again_keeps_the_source_consuming() throws Exception {
        // Given
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        consumerRecoveryListener.consumerRecovered(CONSUMER_TAG, "consumer-tag-2");
        recoveryListener.handleRecovery(connection);

        // When
        poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isNotEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> verify(channel, never()).close()
        );
    }

    /**
     * The recovery completes after the poll's check for an unconfirmed replay found none and before its cancel of a
     * consumer the broker cancelled. That cancel would fail with {@code Unknown consumerTag} whether or not the replay
     * left the consumer at the broker, so the poll neither cancels nor registers, and the next poll stops the source.
     */
    @Test
    void a_recovery_that_completes_during_the_poll_neither_cancels_the_consumer_it_did_not_confirm_nor_registers_another_and_the_next_poll_stops_the_source() throws Exception {
        // Given
        when(connection.getRecordedConsumers()).thenReturn(recordedConsumers());
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel(CONSUMER_TAG);
        registered.get().handleCancel(CONSUMER_TAG);
        AtomicBoolean recoveryDuringThePoll = new AtomicBoolean(true);
        doAnswer(invocation -> {
            if (recoveryDuringThePoll.compareAndSet(true, false)) {
                recoveryListener.handleRecoveryStarted(connection);
                recoveryListener.handleTopologyRecoveryStarted(connection);
                recoveryListener.handleRecovery(connection);
            }
            return true;
        }).when(channel).isOpen();

        // When
        poll();
        poll();

        // Then
        assertAll(
                () -> assertThat(recoveryDuringThePoll).as("recovery ran during the poll").isFalse(),
                () -> verify(channel, never()).basicCancel(anyString()),
                () -> verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class)),
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> verify(channel).close()
        );
    }

    @Test
    void a_recovery_that_started_and_ended_while_basicConsume_ran_stops_the_source_without_registering_another() throws Exception {
        // Given
        source.close();
        clearInvocations(channel, connection);
        doAnswer(invocation -> {
            com.rabbitmq.client.Consumer consumer = invocation.getArgument(2);
            consumer.handleConsumeOk(CONSUMER_TAG);
            when(connection.getRecordedConsumers()).thenReturn(recordedConsumers());
            recoveryListener.handleRecoveryStarted(connection);
            recoveryListener.handleTopologyRecoveryStarted(connection);
            recoveryListener.handleRecovery(connection);
            return CONSUMER_TAG;
        }).when(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class));
        startSource();

        // When
        poll();
        poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> verify(channel).close(),
                () -> verify(channel).basicConsume(anyString(), anyBoolean(), any(com.rabbitmq.client.Consumer.class))
        );
    }

    private Map<String, RecordedConsumer> recordedConsumers() {
        return new HashMap<>(Map.of(CONSUMER_TAG, new RecordedConsumer(channel, "queue").consumerTag(CONSUMER_TAG)));
    }

    private void poll() throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqDomainEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(source);
    }

    private RabbitMqConsumerRecovery consumerRecovery() throws ReflectiveOperationException {
        Field consumerRecovery = RabbitMqDomainEventSource.class.getDeclaredField("consumerRecovery");
        consumerRecovery.setAccessible(true);
        return (RabbitMqConsumerRecovery) consumerRecovery.get(source);
    }
}
