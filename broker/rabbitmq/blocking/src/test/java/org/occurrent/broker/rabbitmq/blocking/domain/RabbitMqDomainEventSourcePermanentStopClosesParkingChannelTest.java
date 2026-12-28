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

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDestination;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInstrumentedConnection;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A source that stops for good closes its parking channel, without waiting for the application to call {@code close()}.
 */
class RabbitMqDomainEventSourcePermanentStopClosesParkingChannelTest extends RabbitMqDomainHeldHeadTestSupport {

    @Test
    @Timeout(30)
    void a_source_stopped_for_good_has_closed_its_parking_channel_and_a_later_close_does_not_close_it_again() throws Exception {
        // Given
        String queue = declareQueue(QueueType.QUORUM);
        String parkingQueue = "parking-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(parkingQueue, true, false, false, Map.of("x-queue-type", "quorum"));
        adminChannel.queueBind(parkingQueue, exchange, "parked");
        AtomicBoolean sendsFail = new AtomicBoolean(true);
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(amqpUrl());
        factory.setAutomaticRecoveryEnabled(false);
        Connection sourceConnection = factory.newConnection();
        RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(sourceConnection)
                .onChannelOpened(channel -> {
                    // Only the parking publisher sends, and a send the client fails itself stops the source for good
                    if (sendsFail.get()) {
                        channel.failing("basicPublish", new IllegalStateException("expected, simulates a metrics hook that throws"));
                    }
                });

        try (sourceConnection; RabbitMqDomainEventSource<Placed> source = RabbitMqDomainEventSource.builder(instrumented.connection(), liveFeed(event -> {
                    throw new IllegalStateException("expected, the projection fails for every event");
                }), queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of(exchange, "parked"))
                .build()) {
            sendsFail.set(false);

            // When
            publish("failing");
            await().atMost(TIMEOUT).until(() -> source.status() == RabbitMqSourceStatus.STOPPED);
            List<RabbitMqInstrumentedConnection.RecordedChannel> parkingChannels = instrumented.channels().stream()
                    .filter(channel -> channel.calls("confirmSelect") > 0)
                    .toList();
            awaitQuietly(() -> parkingChannels.stream().noneMatch(channel -> channel.delegate().isOpen()));
            List<RabbitMqInstrumentedConnection.RecordedChannel> openAfterStop = parkingChannels.stream()
                    .filter(channel -> channel.delegate().isOpen())
                    .toList();
            source.close();

            // Then
            assertAll(
                    () -> assertThat(parkingChannels).as("parking channels the source opened").isNotEmpty(),
                    () -> assertThat(openAfterStop).as("parking channels still open after the source stopped for good").isEmpty(),
                    () -> assertThat(parkingChannels).as("parking channels closed more than once")
                            .allMatch(channel -> channel.calls("close") == 1));
        }
    }
}
