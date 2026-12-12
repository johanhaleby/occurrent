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

import com.rabbitmq.client.Consumer;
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
import org.occurrent.broker.rabbitmq.blocking.RabbitMqHandPolledConnection;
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
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A connection recovery with topology recovery on that ends without the client reporting the source's consumer
 * registered again makes the source stop trusting its channel. It closes that channel, which ends the replayed
 * consumer if the broker has it, and registers its consumer on a new one, with no second consumer on the old one. One
 * the client reported registered again keeps the source consuming. A source with no connection to open another
 * channel on stops instead. The source is built on a mocked {@code AutorecoveringConnection}, and its poll runs only
 * when the test calls it.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceUnconfirmedReplayTest {

    private final RabbitMqHandPolledConnection broker = new RabbitMqHandPolledConnection();
    private RabbitMqDomainEventSource<Object> source;
    private RecoveryListener recoveryListener;
    private ConsumerRecoveryListener consumerRecoveryListener;

    RabbitMqDomainEventSourceUnconfirmedReplayTest() throws IOException {
    }

    @BeforeEach
    void buildSource() {
        source = RabbitMqDomainEventSource.builder(broker.connection(), readyFeed(), "queue")
                .declareTopology(false)
                .pollScheduler(broker.pollScheduler())
                .build();
        recoveryListener = broker.recoveryListener();
        consumerRecoveryListener = broker.consumerRecoveryListener();
    }

    @AfterEach
    void closeSource() {
        source.close();
    }

    @Test
    void a_recovery_whose_topology_recovery_did_not_report_the_consumer_registered_again_has_the_source_register_it_on_a_new_channel_instead_of_a_second_on_the_old_one() {
        // Given
        broker.poll();
        unconfirmedRecovery();

        // When
        broker.poll();
        broker.poll();

        // Then
        assertAll(
                () -> verify(broker.channel(0)).basicConsume(anyString(), anyBoolean(), any(Consumer.class)),
                () -> verify(broker.channel(0)).close(),
                () -> verify(broker.channel(1)).basicConsume(anyString(), anyBoolean(), any(Consumer.class)),
                () -> assertThat(consumersAtTheBroker()).as("consumers the source has registered").isOne(),
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN)
        );
    }

    @Test
    void a_recovery_whose_topology_recovery_reported_the_consumer_registered_again_keeps_the_source_consuming() {
        // Given
        broker.poll();
        String tag = broker.consumerTagsOn(0).get(0);
        recoveryListener.handleRecoveryStarted(broker.connection());
        recoveryListener.handleTopologyRecoveryStarted(broker.connection());
        consumerRecoveryListener.consumerRecovered(tag, tag);
        recoveryListener.handleRecovery(broker.connection());

        // When
        broker.poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN),
                () -> verify(broker.channel(0), never()).close(),
                () -> assertThat(broker.channelsOpened()).as("channels opened").isOne()
        );
    }

    @Test
    void a_recovery_that_completes_during_the_poll_neither_cancels_the_consumer_it_did_not_confirm_nor_registers_another_on_its_channel_and_a_later_poll_registers_on_a_new_one() throws Exception {
        // Given
        broker.poll();
        AutorecoveringChannel channel = broker.channel(0);
        broker.brokerCancels(0);
        AtomicBoolean recoveryDuringThePoll = new AtomicBoolean(true);
        doAnswer(invocation -> {
            if (recoveryDuringThePoll.compareAndSet(true, false)) {
                unconfirmedRecovery();
            }
            return true;
        }).when(channel).isOpen();

        // When
        broker.poll();
        broker.poll();

        // Then
        assertAll(
                () -> assertThat(recoveryDuringThePoll).as("recovery ran during the poll").isFalse(),
                () -> verify(channel, never()).basicCancel(anyString()),
                () -> verify(channel).basicConsume(anyString(), anyBoolean(), any(Consumer.class)),
                () -> verify(channel).close(),
                () -> verify(broker.channel(1)).basicConsume(anyString(), anyBoolean(), any(Consumer.class)),
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN)
        );
    }

    @Test
    void a_recovery_that_started_and_ended_while_basicConsume_ran_has_the_source_register_its_consumer_on_a_new_channel_instead_of_a_second_on_the_old_one() {
        // Given
        broker.beforeConsumeReturns(0, this::unconfirmedRecovery);

        // When
        broker.poll();
        broker.poll();
        broker.poll();

        // Then
        assertAll(
                () -> verify(broker.channel(0)).basicConsume(anyString(), anyBoolean(), any(Consumer.class)),
                () -> verify(broker.channel(0)).close(),
                () -> verify(broker.channel(1)).basicConsume(anyString(), anyBoolean(), any(Consumer.class)),
                () -> assertThat(consumersAtTheBroker()).as("consumers the source has registered").isOne(),
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN)
        );
    }

    @Test
    void a_recovery_that_confirms_the_consumer_after_an_earlier_one_during_basicConsume_did_not_leaves_the_source_consuming_with_one_consumer() {
        // Given
        broker.beforeConsumeReturns(0, () -> {
            unconfirmedRecovery();
            confirmingRecovery();
        });

        // When
        broker.poll();
        broker.poll();
        broker.poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN),
                () -> assertThat(consumersAtTheBroker()).as("consumers the source has registered").isOne()
        );
    }

    @Test
    void a_recovery_that_confirms_the_consumer_after_basicConsume_returned_from_an_unconfirmed_one_leaves_the_source_consuming_with_one_consumer() {
        // Given
        broker.beforeConsumeReturns(0, this::unconfirmedRecovery);
        broker.poll();
        confirmingRecovery();

        // When
        broker.poll();
        broker.poll();

        // Then
        assertAll(
                () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN),
                () -> assertThat(consumersAtTheBroker()).as("consumers the source has registered").isOne()
        );
    }

    @Test
    void a_source_with_no_connection_to_open_another_channel_on_stops_after_a_recovery_that_did_not_report_its_consumer_registered_again() throws Exception {
        // Given
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        when(channel.isOpen()).thenReturn(true);
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
            invocation.<Consumer>getArgument(2).handleConsumeOk("consumer-tag-1");
            return "consumer-tag-1";
        });
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqDomainEventSourceUnconfirmedReplayTest.class));
        try (RabbitMqDomainEventSource<Object> overChannelAlone = new RabbitMqDomainEventSource<>(readyFeed(), channel, "queue", 1,
                Duration.ofSeconds(1), failureAction, Duration.ofSeconds(1))) {
            consumerRecovery(overChannelAlone).attachTo(connection, channel);
            RecoveryListener listener = captured(RecoveryListener.class, captor -> verify(connection).addRecoveryListener(captor.capture()));
            poll(overChannelAlone);
            when(connection.getRecordedConsumers()).thenReturn(new HashMap<>(Map.of("consumer-tag-1",
                    new RecordedConsumer(channel, "queue").consumerTag("consumer-tag-1"))));
            listener.handleRecoveryStarted(connection);
            listener.handleTopologyRecoveryStarted(connection);
            listener.handleRecovery(connection);

            // When
            poll(overChannelAlone);
            poll(overChannelAlone);

            // Then
            assertAll(
                    () -> assertThat(overChannelAlone.status()).isEqualTo(RabbitMqSourceStatus.STOPPED),
                    () -> verify(channel).close(),
                    () -> verify(channel).basicConsume(anyString(), anyBoolean(), any(Consumer.class))
            );
        }
    }

    // Ends without the client reporting any consumer registered again
    private void unconfirmedRecovery() {
        recoveryListener.handleRecoveryStarted(broker.connection());
        recoveryListener.handleTopologyRecoveryStarted(broker.connection());
        recoveryListener.handleRecovery(broker.connection());
    }

    // Reports every consumer the client records registered again under its own tag
    private void confirmingRecovery() {
        recoveryListener.handleRecoveryStarted(broker.connection());
        recoveryListener.handleTopologyRecoveryStarted(broker.connection());
        broker.recordedConsumers().keySet().forEach(tag -> consumerRecoveryListener.consumerRecovered(tag, tag));
        recoveryListener.handleRecovery(broker.connection());
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<Object> readyFeed() {
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        return feed;
    }

    private int consumersAtTheBroker() {
        return IntStream.range(0, broker.channelsOpened()).map(index -> broker.consumerTagsOn(index).size()).sum();
    }

    private static void poll(RabbitMqDomainEventSource<?> source) throws ReflectiveOperationException {
        Method reconcileConsumption = RabbitMqDomainEventSource.class.getDeclaredMethod("reconcileConsumption");
        reconcileConsumption.setAccessible(true);
        reconcileConsumption.invoke(source);
    }

    private static RabbitMqConsumerRecovery consumerRecovery(RabbitMqDomainEventSource<?> source) throws ReflectiveOperationException {
        Field consumerRecovery = RabbitMqDomainEventSource.class.getDeclaredField("consumerRecovery");
        consumerRecovery.setAccessible(true);
        return (RabbitMqConsumerRecovery) consumerRecovery.get(source);
    }

    private static <T> T captured(Class<T> type, java.util.function.Consumer<ArgumentCaptor<T>> verification) {
        ArgumentCaptor<T> captor = ArgumentCaptor.forClass(type);
        verification.accept(captor);
        return captor.getValue();
    }
}
