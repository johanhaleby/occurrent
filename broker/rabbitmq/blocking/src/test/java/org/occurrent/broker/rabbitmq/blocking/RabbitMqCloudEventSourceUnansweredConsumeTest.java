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

import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A {@code basicConsume} whose {@code basic.consume-ok} comes after the channel's RPC timeout leaves a consumer at the
 * broker that the client doesn't know. A poll that registered another would have two consumers on the queue, so the
 * source stops and closes its channel, which removes the one the broker registered.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqCloudEventSourceUnansweredConsumeTest extends RabbitMqHeldHeadTestSupport {

    private final RabbitMqUnansweredConsume unanswered = new RabbitMqUnansweredConsume(RabbitMqCloudEventSource.class);

    @AfterEach
    void releaseReader() {
        unanswered.release();
    }

    @Test
    void a_consume_the_broker_answers_after_the_rpc_timeout_stops_the_source_instead_of_registering_a_second_consumer() throws Exception {
        // Given
        String queue = declareQueue(QueueType.QUORUM);
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> { });
        AtomicInteger consumes = unanswered.consumesWritten();

        try (Connection connection = unanswered.connection(amqpUrl());
             // When
             RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection, model, queue)
                     .declareTopology(false)
                     .pollInterval(POLL_INTERVAL)
                     .build()) {

            // Then
            await().atMost(TIMEOUT).until(() -> consumes.get() > 1 || source.status() == RabbitMqSourceStatus.STOPPED);
            assertAll(
                    () -> assertThat(consumes).as("basic.consume frames written").hasValue(1),
                    () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED)
            );
            await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(adminChannel.queueDeclarePassive(queue).getConsumerCount()).as("consumers at the broker").isZero());
        }
    }
}
