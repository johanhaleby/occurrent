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

package org.occurrent.broker.rabbitmq.blocking.internal;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceWorker.Settlement.SETTLED;

/**
 * Delivery tags count per channel, so a channel the source opened to replace one it closed starts again at tag 1. What
 * the old channel's shutdown or cancel recorded says nothing about the new channel's deliveries.
 */
@DisplayName("RabbitMqSourceWorkerPerChannelTags")
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqSourceWorkerPerChannelTagsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private final RabbitMqSourceWorker worker = new RabbitMqSourceWorker("per-channel-tags-worker", "queue", LoggerFactory.getLogger(RabbitMqSourceWorkerPerChannelTagsTest.class));
    private final AtomicLong oldChannelIssued = new AtomicLong();
    private final AtomicLong newChannelIssued = new AtomicLong();
    private final AutorecoveringChannel oldChannel = clientsOwnChannel(oldChannelIssued);
    private final AutorecoveringChannel newChannel = clientsOwnChannel(newChannelIssued);

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(2));
    }

    @Test
    void a_delivery_on_a_new_channel_is_handled_although_the_old_channels_shutdown_recorded_a_higher_tag() {
        // Given
        worker.discardOnShutdown(oldChannel);
        worker.discardOnShutdown(newChannel);
        oldChannelIssued.set(5);
        shutDown(oldChannel);
        List<Long> attempted = new CopyOnWriteArrayList<>();

        // When
        worker.intake(newChannel).submit(delivery(1), delivery -> {
            attempted.add(delivery.getEnvelope().getDeliveryTag());
            return SETTLED;
        });

        // Then
        await().atMost(TIMEOUT).until(worker::isIdle);
        assertThat(attempted).as("tags attempted on the new channel").containsExactly(1L);
    }

    @Test
    void a_late_delivery_on_the_old_channel_is_still_dropped_by_the_tag_its_shutdown_recorded() {
        // Given
        worker.discardOnShutdown(oldChannel);
        RabbitMqSourceWorker.Intake intake = worker.intake(oldChannel);
        oldChannelIssued.set(5);
        shutDown(oldChannel);
        List<Long> attempted = new CopyOnWriteArrayList<>();

        // When
        intake.submit(delivery(5), delivery -> {
            attempted.add(delivery.getEnvelope().getDeliveryTag());
            return SETTLED;
        });

        // Then
        await().atMost(TIMEOUT).until(worker::isIdle);
        assertThat(attempted).as("tags attempted on the old channel").isEmpty();
    }

    @Test
    void the_new_channel_is_not_drained_until_it_handed_over_the_tag_its_cancel_recorded_although_the_old_channels_shutdown_recorded_a_higher_one() {
        // Given
        worker.discardOnShutdown(oldChannel);
        oldChannelIssued.set(5);
        shutDown(oldChannel);
        RabbitMqSourceWorker.Intake intake = worker.intake(newChannel);
        intake.submit(delivery(1), delivery -> SETTLED);
        newChannelIssued.set(2);

        // When
        worker.consumerCancelled(newChannel);

        // Then
        boolean drainedBeforeTheLastHandOver = worker.isDrained();
        intake.submit(delivery(2), delivery -> SETTLED);
        assertThat(drainedBeforeTheLastHandOver).as("drained before tag 2 was handed over").isFalse();
        assertThat(worker.isDrained()).as("drained once tag 2 was handed over").isTrue();
    }

    private void shutDown(AutorecoveringChannel channel) {
        ArgumentCaptor<ShutdownListener> listener = ArgumentCaptor.forClass(ShutdownListener.class);
        verify(channel).addShutdownListener(listener.capture());
        listener.getValue().shutdownCompleted(new ShutdownSignalException(false, false, null, channel));
    }

    // The client's own channel, whose delegate reports the highest tag it has issued
    private static AutorecoveringChannel clientsOwnChannel(AtomicLong issued) {
        RecoveryAwareChannelN delegate = mock(RecoveryAwareChannelN.class);
        when(delegate.getMaxSeenDeliveryTag()).thenAnswer(invocation -> issued.get());
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        when(channel.getDelegate()).thenReturn(delegate);
        return channel;
    }

    private static Delivery delivery(long tag) {
        return new Delivery(new Envelope(tag, false, "exchange", "routing-key"), new BasicProperties(), new byte[0]);
    }
}
