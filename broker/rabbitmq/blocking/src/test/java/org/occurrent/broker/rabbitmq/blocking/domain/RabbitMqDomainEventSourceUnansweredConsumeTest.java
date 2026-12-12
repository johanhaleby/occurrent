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
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInstrumentedConnection;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqUnansweredConsume;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A {@code basicConsume} whose {@code basic.consume-ok} comes after the channel's RPC timeout leaves a consumer at the
 * broker that the client doesn't know. A poll that registered another on that channel would have two consumers on the
 * queue, so the source closes the channel, which removes the one the broker registered, and registers its consumer on a
 * new channel.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceUnansweredConsumeTest extends RabbitMqHeldHeadTestSupport {

    private final RabbitMqUnansweredConsume unanswered = new RabbitMqUnansweredConsume(RabbitMqDomainEventSource.class);

    @AfterEach
    void releaseReader() {
        unanswered.release();
    }

    @Test
    void a_consume_the_broker_answers_after_the_rpc_timeout_has_its_channel_closed_and_the_consumer_registered_on_a_new_channel_instead_of_a_second_on_the_old_one() throws Exception {
        // Given
        String queue = declareQueue(QueueType.QUORUM);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        DomainEventFeed<String> feed = readyFeed(received);
        AtomicInteger consumes = unanswered.consumesWritten();

        try (Connection unansweredConnection = unanswered.connection(amqpUrl())) {
            RabbitMqInstrumentedConnection connection = RabbitMqInstrumentedConnection.around(unansweredConnection);
            // When
            try (RabbitMqDomainEventSource<String> source = RabbitMqDomainEventSource.builder(connection.connection(), feed, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {

                // Then
                await().atMost(TIMEOUT).until(() -> consumes.get() > 1 || source.status() == RabbitMqSourceStatus.STOPPED);
                assertAll(
                        () -> assertThat(connection.channel(0).calls("basicConsume")).as("basicConsume calls on the first channel").isOne(),
                        () -> assertThat(connection.channel(0).delegate().isOpen()).as("first channel open").isFalse(),
                        () -> assertThat(connection.channel(1).calls("basicConsume")).as("basicConsume calls on the second channel").isOne(),
                        () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN)
                );
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(consumers(queue)).as("consumers at the broker").isOne());
                publishTo(queue, "id-1");
                assertThat(received.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("handled").isEqualTo("id-1");
                assertThat(consumers(queue)).as("consumers at the broker").isOne();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<String> readyFeed(BlockingQueue<String> received) {
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            received.add(invocation.<CloudEvent>getArgument(0).getId());
            return RoutingOutcome.DELIVERED;
        });
        return feed;
    }
}
