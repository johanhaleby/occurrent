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
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * When a parking confirm times out while the consume channel stays usable, the source can't tell whether the copy was
 * parked. It keeps consuming, so the events behind the failed one still reach the projection.
 */
class RabbitMqDomainEventSourceLostParkingConfirmDoesNotStopTest extends RabbitMqDomainHeldHeadTestSupport {

    @Test
    @Timeout(30)
    void a_parking_confirm_that_times_out_does_not_stop_the_source_and_the_event_behind_it_is_delivered() throws Exception {
        // Given
        String queue = declareQueue(QueueType.QUORUM);
        String parkingQueue = "parking-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(parkingQueue, true, false, false, Map.of("x-queue-type", "quorum"));
        adminChannel.queueBind(parkingQueue, exchange, "parked");
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        AtomicBoolean confirmsTimeOut = new AtomicBoolean(true);
        List<RabbitMqInstrumentedConnection.RecordedChannel> timingOut = new CopyOnWriteArrayList<>();
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(amqpUrl());
        factory.setAutomaticRecoveryEnabled(false);
        Connection sourceConnection = factory.newConnection();
        RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(sourceConnection)
                .onChannelOpened(channel -> {
                    // Only the parking publisher waits for confirms, and its replacement after the timeout gets real ones
                    if (confirmsTimeOut.get()) {
                        timingOut.add(channel.failing("waitForConfirms", new TimeoutException("expected, simulates a parking confirm that never came")));
                    }
                });

        try (sourceConnection; RabbitMqDomainEventSource<Placed> source =RabbitMqDomainEventSource.builder(instrumented.connection(), liveFeed(event -> {
                    if (event.id().equals("failing")) {
                        throw new IllegalStateException("expected, the projection fails for this event");
                    }
                    received.add(event.id());
                }), queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of(exchange, "parked"))
                .build()) {
            confirmsTimeOut.set(false);

            // When
            publish("failing");
            publish("behind");
            String delivered = received.poll(2, TimeUnit.SECONDS);

            // Then
            assertAll(
                    () -> assertThat(timingOut).as("a parking confirm was made to time out")
                            .anyMatch(channel -> channel.calls("waitForConfirms") > 0),
                    () -> assertThat(delivered).as("the event behind the one whose parking confirm timed out").isEqualTo("behind"),
                    () -> assertThat(source.status()).isNotEqualTo(RabbitMqSourceStatus.STOPPED),
                    () -> assertThat(ready(parkingQueue)).as("parked copies of the failed event").isPositive());
        }
    }
}
